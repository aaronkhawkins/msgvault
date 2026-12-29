package oauth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

var (
	ErrGmailDenied    = errors.New("primary Gmail operation unavailable")
	ErrGmailUncertain = errors.New("primary Gmail write unconfirmed; do not repeat")
	primaryAddress    = regexp.MustCompile(`^[a-z0-9]+(\.[a-z0-9]+)*@gmail\.com$`)
)

const gmailMe = "https://gmail.googleapis.com/gmail/v1/users/me"

// Owner-managed selection, never inferred from a message, an archive row,
// the first stored token or the account requested by an operation.
type primarySelection struct {
	Role       string    `json:"role"`
	Account    string    `json:"account"`
	Subject    string    `json:"subject"`
	ClientID   string    `json:"client_id"`
	Connection string    `json:"connection"`
	Expires    time.Time `json:"expires_at"`
	Actions    []string  `json:"actions"`
}

// PrimaryGmail is bound to a single private OAuth store and owner selection.
// It has no generic request method and never returns credentials.
type PrimaryGmail struct {
	manager   *Manager
	pin       [32]byte
	transport http.RoundTripper
	// No live resolver. Google OAuth v2 tokeninfo documents a query token
	// and no explicit activity/revocation evidence. Never fall back to it.
	grant func(context.Context, [32]byte) (grantEvidence, bool)
}

// OpenPrimaryGmail requires a separately provisioned, private primary binding.
// It never authorizes, refreshes, changes scopes, or selects another account.
func (m *Manager) OpenPrimaryGmail() (*PrimaryGmail, error) {
	_, pin, _, err := m.primarySelection()
	if err != nil {
		return nil, ErrGmailDenied
	}
	return &PrimaryGmail{manager: m, pin: pin, transport: gmailTransport()}, nil
}

// Preserve cancellation and deadlines without inheriting caller HTTP trace
// hooks, which can otherwise observe Authorization headers.
type credentialContext struct{ context.Context }

func (credentialContext) Value(any) any { return nil }

func gmailTransport() *http.Transport {
	return &http.Transport{
		Proxy: nil, DisableKeepAlives: true, DisableCompression: true, TLSHandshakeTimeout: 5 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second, MaxResponseHeaderBytes: 32 << 10,
	}
}

func privateFile(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0077 == 0 && info.Size() <= 64<<10
}

func (m *Manager) primarySelection() (primarySelection, [32]byte, *tokenFile, error) {
	var s primarySelection
	var empty [32]byte
	path := filepath.Join(m.tokensDir, ".gmail-primary")
	dir, err := os.Lstat(m.tokensDir)
	if err != nil || !dir.IsDir() || dir.Mode().Perm()&0077 != 0 || !privateFile(path) {
		return s, empty, nil, ErrGmailDenied
	}
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &s) != nil || s.Role != "primary-personal" ||
		!primaryAddress.MatchString(s.Account) || strings.TrimSpace(s.Subject) == "" ||
		strings.TrimSpace(s.Connection) == "" || s.ClientID == "" || s.ClientID != m.config.ClientID ||
		!s.Expires.After(time.Now()) || len(s.Actions) == 0 {
		return s, empty, nil, ErrGmailDenied
	}
	for _, action := range s.Actions {
		switch action {
		case "reply-draft", "archive", "restore":
		default:
			return s, empty, nil, ErrGmailDenied
		}
	}
	// Pin the stored connection across calls, including archive and restore.
	path = m.tokenPath(s.Account)
	if !privateFile(path) {
		return s, empty, nil, ErrGmailDenied
	}
	credential, err := m.loadTokenFile(s.Account)
	if err != nil {
		return s, empty, nil, ErrGmailDenied
	}
	binding := sha256.Sum256(raw)
	return s, sha256.Sum256(append(binding[:], credential.revision[:]...)), credential, nil
}

type gmailDispatch struct {
	primary *PrimaryGmail
	owner   primarySelection
	token   *tokenFile
	ctx     context.Context
}

func (p *PrimaryGmail) run(ctx context.Context, action, account string, fn func(*gmailDispatch) error) error {
	ctx, cancel := context.WithTimeout(credentialContext{ctx}, 25*time.Second)
	defer cancel()
	err := WithGmailCredentialLock(ctx, p.manager.tokensDir, func() error {
		owner, pin, _, err := p.manager.primarySelection()
		if err != nil || pin != p.pin || owner.Account != account || !slices.Contains(owner.Actions, action) {
			return ErrGmailDenied
		}
		d := &gmailDispatch{primary: p, owner: owner, ctx: ctx}
		if !d.current() || !d.authorized() {
			return ErrGmailDenied
		}
		return fn(d)
	})
	if err == nil || errors.Is(err, ErrGmailUncertain) {
		return err
	}
	return ErrGmailDenied
}

// Reload the exact stored credential, with no alias lookup or implicit refresh.
func (d *gmailDispatch) current() bool {
	m := d.primary.manager
	_, pin, t, err := m.primarySelection()
	if err != nil || pin != d.primary.pin || t.ClientID != d.owner.ClientID || t.TokenType != "Bearer" || t.Expiry.IsZero() ||
		!t.Valid() || !slices.Equal(t.Scopes, []string{ScopeGmailModify}) {
		return false
	}
	if d.token == nil {
		d.token = t
	}
	return d.token.AccessToken == t.AccessToken && d.token.RefreshToken == t.RefreshToken && d.token.Expiry.Equal(t.Expiry)
}

// grantEvidence is an internal requirement on a trusted in-place resolver,
// not a Google response schema. Status must be independently established
// for the exact stored credential revision on every call.
type grantEvidence struct {
	Subject, Client, Audience, Scope, Email string
	ExpiresAt                               time.Time
	Active, Revoked                         *bool
}

func (d *gmailDispatch) authorized() bool {
	var profile struct {
		Email string `json:"emailAddress"`
	}
	if d.primary.grant == nil || !d.get("/profile", &profile) || profile.Email != d.owner.Account || !d.current() {
		return false
	}
	info, ok := d.primary.grant(d.ctx, d.token.revision)
	return ok && info.Active != nil && *info.Active && info.Revoked != nil && !*info.Revoked &&
		info.ExpiresAt.After(time.Now().Add(10*time.Second)) &&
		info.Subject == d.owner.Subject && info.Client == d.owner.ClientID && info.Audience == d.owner.ClientID &&
		(info.Email == "" || info.Email == d.owner.Account) && info.Scope == ScopeGmailModify && d.current() && d.ctx.Err() == nil
}

func (d *gmailDispatch) get(path string, result any) bool {
	req, err := http.NewRequestWithContext(d.ctx, http.MethodGet, gmailMe+path, nil)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+d.token.AccessToken)
	return d.exchange(req, result)
}

func (d *gmailDispatch) write(path string, payload, result any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return ErrGmailDenied
	}
	req, err := http.NewRequestWithContext(d.ctx, http.MethodPost, gmailMe+path, bytes.NewReader(data))
	if err != nil || !d.current() || !d.authorized() || d.ctx.Err() != nil {
		return ErrGmailDenied
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+d.token.AccessToken)
	req.GetBody = nil
	// DNS and TLS can take time. Recheck under the same lock once the
	// connection is ready, before net/http writes the request headers.
	var blocked atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(c httptrace.GotConnInfo) {
		if d.ctx.Err() != nil || !d.current() || !d.authorized() || d.ctx.Err() != nil {
			blocked.Store(true)
			_ = c.Conn.Close()
		}
	}}
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), trace))
	ok := d.exchange(req, result)
	if blocked.Load() {
		return ErrGmailDenied
	}
	if !ok || !d.current() {
		return ErrGmailUncertain
	}
	return nil
}

// One bounded round trip, without redirect handling, proxy discovery,
// connection reuse, automatic retries, provider error bodies or URL logging.
func (d *gmailDispatch) exchange(req *http.Request, result any) bool {
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cache-Control", "no-store")
	resp, err := d.primary.transport.RoundTrip(req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	const limit = 1 << 20
	if resp.StatusCode != http.StatusOK || resp.ContentLength > limit || resp.Header.Get("Content-Encoding") != "" {
		return false
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	return err == nil && len(b) <= limit && json.Unmarshal(b, result) == nil
}
