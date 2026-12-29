package oauth

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gofrs/flock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
)

// Deliberately longer than a real consumer Gmail username.
const fixtureMailbox = "syntheticdispatchfixtureunregisterable" + "@gmail.com"
const fixtureProfile = `{"emailAddress":"` + fixtureMailbox + `"}`
const fixtureThread = `{"id":"aa","messages":[{"id":"bb","threadId":"aa","historyId":"10","labelIds":["INBOX","STARRED","Label_7"],"payload":{"headers":[{"name":"From","value":"sender@example.invalid"},{"name":"To","value":"` + fixtureMailbox + `"},{"name":"Subject","value":"Schedule"},{"name":"Message-Id","value":"<parent@example.invalid>"},{"name":"References","value":"<first@example.invalid>"}]}}]}`
const fixtureArchived = `{"id":"bb","threadId":"aa","historyId":"11","labelIds":["Label_7","STARRED"]}`
const fixtureRestored = `{"id":"bb","threadId":"aa","historyId":"12","labelIds":["Label_7","INBOX","STARRED"]}`

var testParent = GmailParent{Account: fixtureMailbox, MessageID: "bb", ThreadID: "aa", InternetID: "<parent@example.invalid>", Sender: "sender@example.invalid", HistoryID: 10}

type gmailStep struct {
	verb, path, body string
	status           int
	before           func()
	evidence         *grantEvidence
}

type fixtureTransport struct {
	t        *testing.T
	steps    []gmailStep
	writes   []string
	revision [32]byte
}

func (f *fixtureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	t := f.t
	require.NotEmpty(t, f.steps, "unexpected provider request")
	step := f.steps[0]
	f.steps = f.steps[1:]
	assert.Equal(t, "https", req.URL.Scheme)
	assert.Equal(t, step.verb, req.Method)
	assert.Equal(t, step.path, req.URL.Path)
	assert.Zero(t, strings.Count(req.URL.String(), "fixture-access"))
	_, bounded := req.Context().Deadline()
	assert.True(t, bounded)
	if req.Body != nil {
		defer func() { _ = req.Body.Close() }()
	}
	assert.Equal(t, "gmail.googleapis.com", req.URL.Host)
	assert.Zero(t, strings.Compare(req.Header.Get("Authorization"), "Bearer fixture-access"))
	if req.Method == http.MethodPost {
		b, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		f.writes = append(f.writes, string(b))
		assert.Nil(t, req.GetBody)
	}
	if step.before != nil {
		step.before()
	}
	if step.status < 0 {
		return nil, errors.New("synthetic private diagnostic")
	}
	if step.status == 0 {
		step.status = 200
	}
	return &http.Response{StatusCode: step.status, Header: http.Header{"Location": {"https://elsewhere.invalid/"}}, Body: io.NopCloser(strings.NewReader(step.body))}, nil
}

func fixtureSelection(t *testing.T, m *Manager, edit func(*primarySelection)) {
	t.Helper()
	s := primarySelection{Role: "primary-personal", Account: fixtureMailbox, ClientID: "app-1", Subject: "12345", Connection: "primary-1", Actions: []string{"archive", "restore", "reply-draft"}, Expires: time.Now().Add(time.Hour)}
	if edit != nil {
		edit(&s)
	}
	b, err := json.Marshal(s)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(m.tokensDir, ".gmail-primary"), b, 0600))
}

func dispatchFixture(t *testing.T) (*PrimaryGmail, *fixtureTransport) {
	t.Helper()
	m := setupTestManager(t, []string{ScopeGmailModify})
	m.config.ClientID = "app-1"
	fixtureSelection(t, m, nil)
	require.NoError(t, m.saveToken(fixtureMailbox, &oauth2.Token{AccessToken: "fixture-access", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)}, []string{ScopeGmailModify}))
	p, err := m.OpenPrimaryGmail()
	require.NoError(t, err)
	transport, ok := p.transport.(*http.Transport)
	require.True(t, ok)
	assert.Nil(t, transport.Proxy)
	assert.True(t, transport.DisableKeepAlives)
	f := &fixtureTransport{t: t}
	tf, err := m.loadTokenFile(fixtureMailbox)
	require.NoError(t, err)
	f.revision = tf.revision
	p.transport = f
	p.grant = f.resolve
	t.Cleanup(func() { assert.Empty(t, f.steps) })
	return p, f
}

// Synthetic local grant authority, separate from Gmail HTTP fixtures.
func (f *fixtureTransport) resolve(ctx context.Context, revision [32]byte) (grantEvidence, bool) {
	require.NoError(f.t, ctx.Err())
	require.NotEmpty(f.t, f.steps)
	step := f.steps[0]
	f.steps = f.steps[1:]
	require.Empty(f.t, step.verb)
	if step.before != nil {
		step.before()
	}
	if step.evidence == nil || revision != f.revision {
		return grantEvidence{}, false
	}
	return *step.evidence, true
}
func (f *fixtureTransport) auth() {
	active, revoked := true, false
	evidence := &grantEvidence{Subject: "12345", Client: "app-1", Audience: "app-1", Scope: "https://www.googleapis.com/auth/gmail.modify", ExpiresAt: time.Now().Add(10 * time.Minute), Active: &active, Revoked: &revoked}
	f.steps = append(f.steps, gmailStep{verb: "GET", path: "/gmail/v1/users/me/profile", body: fixtureProfile}, gmailStep{evidence: evidence})
}
func (f *fixtureTransport) thread(body string) {
	f.steps = append(f.steps, gmailStep{verb: "GET", path: "/gmail/v1/users/me/threads/aa", body: body})
}
func (f *fixtureTransport) prepare(thread string) { f.auth(); f.thread(thread); f.auth() }
func (f *fixtureTransport) modify(body string) {
	f.steps = append(f.steps, gmailStep{verb: "POST", path: "/gmail/v1/users/me/messages/bb/modify", body: body})
}

func TestPrimaryGmailArchiveRestore(t *testing.T) {
	p, f := dispatchFixture(t)
	archived := strings.ReplaceAll(strings.ReplaceAll(fixtureThread, `"10"`, `"11"`), `"INBOX",`, "")
	restored := strings.ReplaceAll(fixtureThread, `"10"`, `"12"`)
	f.prepare(fixtureThread)
	f.modify(fixtureArchived)
	f.thread(archived)
	f.auth()
	receipt, err := p.Archive(t.Context(), testParent)
	require.NoError(t, err)
	f.auth()
	f.thread(strings.ReplaceAll(archived, `"11"`, `"13"`))
	require.ErrorIs(t, p.Restore(t.Context(), receipt), ErrGmailDenied)
	f.prepare(archived)
	f.modify(fixtureRestored)
	f.thread(restored)
	f.auth()
	require.NoError(t, p.Restore(t.Context(), receipt))
	f.auth()
	f.thread(restored)
	require.ErrorIs(t, p.Restore(t.Context(), receipt), ErrGmailDenied)
	require.ErrorIs(t, p.Restore(t.Context(), GmailArchiveReceipt{}), ErrGmailDenied)
	assert.Equal(t, []string{`{"removeLabelIds":["INBOX"]}`, `{"addLabelIds":["INBOX"]}`}, f.writes)
}

func (f *fixtureTransport) draft() string {
	f.prepare(fixtureThread)
	raw := strings.Join([]string{"From: " + fixtureMailbox, "To: sender@example.invalid", "Subject: Schedule", "In-Reply-To: <parent@example.invalid>", "References: <first@example.invalid> <parent@example.invalid>", "MIME-Version: 1.0", "Content-Type: text/plain; charset=UTF-8", "Content-Transfer-Encoding: base64", "", "VGhhbmtzLg==", ""}, "\r\n")
	encoded := base64.RawURLEncoding.EncodeToString([]byte(raw))
	f.steps = append(f.steps, gmailStep{verb: "POST", path: "/gmail/v1/users/me/drafts", body: `{"id":"r1","message":{"id":"cc","threadId":"aa"}}`},
		gmailStep{verb: "GET", path: "/gmail/v1/users/me/drafts/r1", body: `{"id":"r1","message":{"id":"cc","threadId":"aa","labelIds":["DRAFT"],"raw":"` + encoded + `"}}`})
	f.auth()
	return encoded
}
func TestPrimaryGmailDraft(t *testing.T) {
	p, f := dispatchFixture(t)
	encoded := f.draft()
	id, err := p.ReplyDraft(t.Context(), testParent, "Thanks.")
	require.NoError(t, err)
	assert.Equal(t, "r1", id)
	require.Len(t, f.writes, 1)
	assert.JSONEq(t, `{"message":{"threadId":"aa","raw":"`+encoded+`"}}`, f.writes[0])
}

func TestPrimaryGmailDispatchRechecksAuthority(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*grantEvidence)
	}{
		{"unavailable", nil},
		{"missing active", func(g *grantEvidence) { g.Active = nil }},
		{"missing revoked", func(g *grantEvidence) { g.Revoked = nil }},
		{"inactive", func(g *grantEvidence) { *g.Active = false }},
		{"revoked flag", func(g *grantEvidence) { *g.Revoked = true }},
		{"wrong audience", func(g *grantEvidence) { g.Audience = "other" }},
		{"wrong account", func(g *grantEvidence) { g.Email = "other@example.invalid" }},
		{"expired", func(g *grantEvidence) { g.ExpiresAt = time.Now() }},
		{"missing subject", func(g *grantEvidence) { g.Subject = "" }},
		{"different subject", func(g *grantEvidence) { g.Subject = "other" }},
		{"different issuer client", func(g *grantEvidence) { g.Client = "other" }},
		{"readonly", func(g *grantEvidence) { g.Scope = ScopeGmailReadonly }},
		{"broader", func(g *grantEvidence) { g.Scope += " extra" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, f := dispatchFixture(t)
			f.prepare(fixtureThread)
			if tc.edit == nil {
				f.steps[4].evidence = nil
			} else {
				tc.edit(f.steps[4].evidence)
			}
			_, err := p.Archive(t.Context(), testParent)
			require.ErrorIs(t, err, ErrGmailDenied)
			assert.Empty(t, f.writes)
		})
	}
	t.Run("redirected profile", func(t *testing.T) {
		p, f := dispatchFixture(t)
		f.prepare(fixtureThread)
		f.steps = f.steps[:4]
		f.steps[3].status = http.StatusTemporaryRedirect
		_, err := p.Archive(t.Context(), testParent)
		require.ErrorIs(t, err, ErrGmailDenied)
		assert.Empty(t, f.writes)
	})
	t.Run("changed profile", func(t *testing.T) {
		p, f := dispatchFixture(t)
		f.prepare(fixtureThread)
		f.steps = f.steps[:4]
		f.steps[3].body = `{"emailAddress":"other@example.invalid"}`
		_, err := p.Archive(t.Context(), testParent)
		require.ErrorIs(t, err, ErrGmailDenied)
		assert.Empty(t, f.writes)
	})
	for _, tc := range []string{"binding", "credential"} {
		t.Run(tc, func(t *testing.T) {
			p, f := dispatchFixture(t)
			f.prepare(fixtureThread)
			f.steps[4].before = func() {
				if tc == "binding" {
					fixtureSelection(t, p.manager, func(s *primarySelection) { s.Connection = "other" })
					return
				}
				path := p.manager.tokenPath(fixtureMailbox)
				b, err := os.ReadFile(path)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, []byte(strings.Replace(string(b), "fixture-access", "rotated", 1)), 0600))
			}
			_, err := p.Archive(t.Context(), testParent)
			require.ErrorIs(t, err, ErrGmailDenied)
			assert.Empty(t, f.writes)
		})
	}
}

func TestPrimaryGmailLockAndAmbiguousWrites(t *testing.T) {
	for _, status := range []int{-1, 307, 500, 200} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			p, f := dispatchFixture(t)
			f.prepare(fixtureThread)
			f.modify(fixtureArchived)
			f.steps[5].status = status
			f.steps[5].before = func() {
				contender := flock.New(filepath.Join(p.manager.tokensDir, ".gmail-connection.lock"))
				locked, err := contender.TryLock()
				require.NoError(t, err)
				require.False(t, locked)
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				assert.Error(t, p.manager.RevokeToken(ctx, fixtureMailbox))
			}
			if status == 200 {
				f.thread(fixtureThread)
			}
			receipt, err := p.Archive(t.Context(), testParent)
			require.ErrorIs(t, err, ErrGmailUncertain)
			assert.NotContains(t, err.Error(), "private")
			require.ErrorIs(t, p.Restore(t.Context(), receipt), ErrGmailDenied)
			assert.Len(t, f.writes, 1)
			require.NoError(t, p.manager.DeleteToken(fixtureMailbox))
		})
	}
}

func TestPrimaryGmailSelectionAndParent(t *testing.T) {
	p, f := dispatchFixture(t)
	for _, edit := range []func(*primarySelection){
		func(s *primarySelection) { s.Role = "service" }, func(s *primarySelection) { s.Role = "employer" },
		func(s *primarySelection) { s.Expires = time.Now().Add(-time.Hour) }, func(s *primarySelection) { s.Account = "owner@work.invalid" },
		func(s *primarySelection) { s.Actions = []string{"send"} }, func(s *primarySelection) { s.Subject = "" },
	} {
		fixtureSelection(t, p.manager, edit)
		_, err := p.manager.OpenPrimaryGmail()
		require.ErrorIs(t, err, ErrGmailDenied)
	}
	require.NoError(t, os.Remove(filepath.Join(p.manager.tokensDir, ".gmail-primary")))
	_, err := p.manager.OpenPrimaryGmail()
	require.ErrorIs(t, err, ErrGmailDenied)
	assert.Empty(t, f.writes)
	for _, thread := range []string{
		strings.Replace(fixtureThread, `"10"`, `"9"`, 1),
		strings.Replace(fixtureThread, `"bb"`, `"cc"`, 1),
		strings.Replace(fixtureThread, "Schedule", `Hi\r\nBcc: other@example.invalid`, 1),
		strings.Replace(fixtureThread, `"From"`, `"Reply-To"`, 1),
		strings.Replace(fixtureThread, "STARRED", "TRASH", 1),
	} {
		other, wire := dispatchFixture(t)
		wire.auth()
		wire.thread(thread)
		_, err := other.ReplyDraft(t.Context(), testParent, "Thanks.")
		require.ErrorIs(t, err, ErrGmailDenied)
		assert.Empty(t, wire.writes)
	}
}

func TestPrimaryGmailLocalDenials(t *testing.T) {
	p, f := dispatchFixture(t)
	parent := testParent
	parent.Account = "other@example.invalid"
	_, err := p.Archive(t.Context(), parent)
	require.ErrorIs(t, err, ErrGmailDenied)
	fixtureSelection(t, p.manager, func(s *primarySelection) { s.Actions = []string{"reply-draft"} })
	restricted, err := p.manager.OpenPrimaryGmail()
	require.NoError(t, err)
	restricted.transport = f
	restricted.grant = f.resolve
	_, err = restricted.Archive(t.Context(), testParent)
	require.ErrorIs(t, err, ErrGmailDenied)
	require.NoError(t, p.manager.saveToken(fixtureMailbox, &oauth2.Token{AccessToken: "rotated", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)}, []string{ScopeGmailModify}))
	_, err = restricted.ReplyDraft(t.Context(), testParent, "Thanks.")
	require.ErrorIs(t, err, ErrGmailDenied)
	assert.Empty(t, f.writes)
}

func TestPrimaryGmailRefreshPublication(t *testing.T) {
	for _, force := range []bool{false, true} {
		for _, retire := range []bool{false, true} {
			t.Run(fmt.Sprintf("force=%t/retire=%t", force, retire), func(t *testing.T) {
				p, _ := dispatchFixture(t)
				m := p.manager
				scopes := []string{ScopeGmailModify}
				require.NoError(t, m.saveToken(fixtureMailbox, &oauth2.Token{AccessToken: "original", RefreshToken: "fixture-refresh", Expiry: time.Now().Add(-time.Hour)}, scopes))
				m.config.Endpoint = oauth2.Endpoint{TokenURL: "https://issuer.invalid/token", AuthStyle: oauth2.AuthStyleInParams}
				calls := 0
				transport := offlineRoundTrip(func(req *http.Request) (*http.Response, error) {
					defer func() { _ = req.Body.Close() }()
					calls++
					if retire {
						require.NoError(t, m.DeleteToken(fixtureMailbox))
					} else {
						require.NoError(t, m.saveToken(fixtureMailbox, &oauth2.Token{AccessToken: "newer"}, []string{ScopeGmailReadonly}))
					}
					return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(`{"access_token":"stale","expires_in":600,"token_type":"Bearer"}`))}, nil
				})
				ctx := context.WithValue(t.Context(), oauth2.HTTPClient, &http.Client{Transport: transport})
				var err error
				if force {
					err = m.ForceRefresh(ctx, fixtureMailbox)
				} else {
					_, err = m.TokenSource(ctx, fixtureMailbox)
				}
				require.Error(t, err)
				assert.Equal(t, 1, calls)
				current, err := m.loadTokenFile(fixtureMailbox)
				if retire {
					require.ErrorIs(t, err, os.ErrNotExist)
				} else {
					require.NoError(t, err)
					assert.Equal(t, []string{ScopeGmailReadonly}, current.Scopes)
				}
			})
		}
	}
}

func TestPrimaryGmailRetirement(t *testing.T) {
	p, _ := dispatchFixture(t)
	m := p.manager
	checkLocked := func() {
		contender := flock.New(filepath.Join(m.tokensDir, ".gmail-connection.lock"))
		ok, err := contender.TryLock()
		require.NoError(t, err)
		require.False(t, ok)
	}
	calls := 0
	m.revokeTransport = offlineRoundTrip(func(req *http.Request) (*http.Response, error) {
		defer func() { _ = req.Body.Close() }()
		calls++
		checkLocked()
		return nil, errors.New("fixture-access")
	})
	revokeErr, err := m.retire(t.Context(), fixtureMailbox, func() ([]string, bool, error) {
		checkLocked()
		return nil, true, nil
	})
	require.NoError(t, err)
	require.EqualError(t, revokeErr, "revocation request failed")
	assert.Equal(t, 1, calls)
	assert.NoFileExists(t, m.tokenPath(fixtureMailbox))
	_, err = p.Archive(t.Context(), testParent)
	require.ErrorIs(t, err, ErrGmailDenied)
}

func TestPrimaryGmailRevokeNeverFollowsOrLeaks(t *testing.T) {
	for _, status := range []int{307, 308, 400, 500} {
		p, _ := dispatchFixture(t)
		transport, requests := revokeFixture(t, status, `{"error":"fixture-access"}`)
		p.manager.revokeTransport = transport
		err := p.manager.RevokeToken(t.Context(), fixtureMailbox)
		require.EqualError(t, err, fmt.Sprintf("revocation endpoint returned HTTP %d", status))
		assert.Len(t, *requests, 1)
	}
}

func TestPrimaryGmailRestoreOnlyRenewal(t *testing.T) {
	p, f := dispatchFixture(t)
	reopen := func(action, connection string) *PrimaryGmail {
		fixtureSelection(t, p.manager, func(s *primarySelection) { s.Actions = []string{action}; s.Connection = connection })
		fresh, err := p.manager.OpenPrimaryGmail()
		require.NoError(t, err)
		fresh.transport = f
		fresh.grant = f.resolve
		return fresh
	}
	archive := reopen("archive", "primary-1")
	f.prepare(fixtureThread)
	f.modify(fixtureArchived)
	archived := strings.ReplaceAll(strings.ReplaceAll(fixtureThread, `"10"`, `"11"`), `"INBOX",`, "")
	f.thread(archived)
	f.auth()
	receipt, err := archive.Archive(t.Context(), testParent)
	require.NoError(t, err)
	require.ErrorIs(t, archive.Restore(t.Context(), receipt), ErrGmailDenied)
	other := reopen("restore", "other")
	f.auth()
	require.ErrorIs(t, other.Restore(t.Context(), receipt), ErrGmailDenied)
	restore := reopen("restore", "primary-1")
	_, err = restore.Archive(t.Context(), testParent)
	require.ErrorIs(t, err, ErrGmailDenied)
	f.prepare(archived)
	f.modify(fixtureRestored)
	f.thread(strings.ReplaceAll(fixtureThread, `"10"`, `"12"`))
	f.auth()
	require.NoError(t, restore.Restore(t.Context(), receipt))
	assert.Len(t, f.writes, 2)
}

// Exercise net/http's actual connection-ready event with a memory pipe.
// Replace authority after the final issuer response, before any HTTP bytes.
func TestPrimaryGmailConnectionBarrier(t *testing.T) {
	for _, change := range []string{"approval", "credential", "revocation", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			p, f := dispatchFixture(t)
			f.prepare(fixtureThread)
			client, server := net.Pipe()
			defer func() { _ = server.Close(); _ = client.Close() }()
			transport := gmailTransport()
			wire := make(chan int, 1)
			go func() {
				if change == "unchanged" {
					defer func() { _ = server.Close() }()
					req, err := http.ReadRequest(bufio.NewReader(server))
					if err != nil {
						wire <- 0
						return
					}
					body, err := io.ReadAll(req.Body)
					_ = req.Body.Close()
					if err != nil || string(body) != `{"removeLabelIds":["INBOX"]}` || req.Method != http.MethodPost || req.URL.RawQuery != "" {
						wire <- 0
						return
					}
					wire <- 1
					_, _ = fmt.Fprintf(server, "HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s", len(fixtureArchived), fixtureArchived)
					return
				}
				var buf [1]byte
				n, _ := server.Read(buf[:])
				wire <- n
				_ = server.Close()
			}()
			attempts := 0
			p.transport = offlineRoundTrip(func(req *http.Request) (*http.Response, error) {
				if len(f.steps) > 0 {
					return f.RoundTrip(req)
				}
				attempts++
				if change == "unchanged" {
					f.auth()
					f.thread(strings.ReplaceAll(strings.ReplaceAll(fixtureThread, `"10"`, `"11"`), `"INBOX",`, ""))
					f.auth()
				}
				if change == "revocation" {
					f.auth()
					*f.steps[1].evidence.Revoked = true
				}
				require.Equal(t, "/gmail/v1/users/me/messages/bb/modify", req.URL.Path)
				transport.DialTLSContext = func(context.Context, string, string) (net.Conn, error) {
					if change == "revocation" || change == "unchanged" {
						return client, nil
					}
					path := filepath.Join(p.manager.tokensDir, ".gmail-primary")
					if change == "credential" {
						path = p.manager.tokenPath(fixtureMailbox)
					}
					if err := os.Remove(path); err != nil {
						return nil, err
					}
					return client, nil
				}
				return transport.RoundTrip(req)
			})
			_, err := p.Archive(t.Context(), testParent)
			assert.Equal(t, 1, attempts)
			if change == "unchanged" {
				require.NoError(t, err)
				assert.Equal(t, 1, <-wire)
				return
			}
			require.ErrorIs(t, err, ErrGmailDenied)
			assert.Zero(t, <-wire)
		})
	}
}

func TestPrimaryGmailRetiredApprovalCannotReturn(t *testing.T) {
	for _, mode := range []string{"retire", "delete", "revoke", "expired alias"} {
		t.Run(mode, func(t *testing.T) {
			p, f := dispatchFixture(t)
			m := p.manager
			path := filepath.Join(m.tokensDir, ".gmail-primary")
			m.revokeTransport, _ = revokeFixture(t, http.StatusOK, "")
			switch mode {
			case "delete":
				require.NoError(t, m.DeleteToken(fixtureMailbox))
			case "revoke":
				require.NoError(t, m.RevokeToken(t.Context(), fixtureMailbox))
			default:
				email := fixtureMailbox
				if mode == "expired alias" {
					fixtureSelection(t, m, func(s *primarySelection) { s.Expires = time.Now().Add(-time.Hour) })
					email = strings.Replace(email, "@", "+retired@", 1)
				}
				revokeErr, err := m.retire(t.Context(), email, func() ([]string, bool, error) {
					require.NoFileExists(t, path)
					return nil, false, nil
				})
				require.NoError(t, err)
				require.NoError(t, revokeErr)
			}
			require.NoFileExists(t, path)
			require.NoError(t, m.saveToken(fixtureMailbox, &oauth2.Token{AccessToken: "replacement", TokenType: "Bearer", Expiry: time.Now().Add(time.Hour)}, []string{ScopeGmailModify}))
			_, err := m.OpenPrimaryGmail()
			require.ErrorIs(t, err, ErrGmailDenied)
			_, err = p.Archive(t.Context(), testParent)
			require.ErrorIs(t, err, ErrGmailDenied)
			assert.Empty(t, f.writes)
		})
	}
}

func TestPrimaryGmailRetirementIsolation(t *testing.T) {
	p, _ := dispatchFixture(t)
	m := p.manager
	revokeErr, err := m.retire(t.Context(), "unrelated@example.invalid", func() ([]string, bool, error) { return nil, false, nil })
	require.NoError(t, err)
	require.NoError(t, revokeErr)
	reopened, err := m.OpenPrimaryGmail()
	require.NoError(t, err)
	sameBinding := p.pin == reopened.pin
	assert.True(t, sameBinding)
	require.NoError(t, os.WriteFile(filepath.Join(m.tokensDir, ".gmail-primary"), []byte("{"), 0600))
	_, err = m.retire(t.Context(), fixtureMailbox, func() ([]string, bool, error) {
		require.FailNow(t, "cascade must not run without invalidation")
		return nil, false, nil
	})
	require.ErrorIs(t, err, ErrGmailDenied)
	assert.FileExists(t, m.tokenPath(fixtureMailbox))
}

func TestPrimaryGmailNoLiveGrantResolver(t *testing.T) {
	p, f := dispatchFixture(t)
	opened, err := p.manager.OpenPrimaryGmail()
	require.NoError(t, err)
	opened.transport = f
	_, err = opened.Archive(t.Context(), testParent)
	require.ErrorIs(t, err, ErrGmailDenied)
	assert.Empty(t, f.writes)
}

func TestPrimaryGmailAuthorityAfterReadback(t *testing.T) {
	for _, action := range []string{"archive", "restore", "draft"} {
		for _, loss := range []string{"unavailable", "revoked", "scope", "subject", "profile"} {
			t.Run(action+"/"+loss, func(t *testing.T) {
				p, f := dispatchFixture(t)
				var receipt GmailArchiveReceipt
				archived := strings.ReplaceAll(strings.ReplaceAll(fixtureThread, `"10"`, `"11"`), `"INBOX",`, "")
				if action == "draft" {
					f.draft()
				} else {
					f.prepare(fixtureThread)
					f.modify(fixtureArchived)
					f.thread(archived)
					f.auth()
					if action == "restore" {
						var err error
						receipt, err = p.Archive(t.Context(), testParent)
						require.NoError(t, err)
						f.prepare(archived)
						f.modify(fixtureRestored)
						f.thread(strings.ReplaceAll(fixtureThread, `"10"`, `"12"`))
						f.auth()
					}
				}
				last := len(f.steps) - 1
				switch loss {
				case "unavailable":
					f.steps[last].evidence = nil
				case "revoked":
					*f.steps[last].evidence.Revoked = true
				case "scope":
					f.steps[last].evidence.Scope = ScopeGmailReadonly
				case "subject":
					f.steps[last].evidence.Subject = "different"
				case "profile":
					f.steps[last-1].body = `{"emailAddress":"different@example.invalid"}`
					f.steps = f.steps[:last]
				}
				writes := len(f.writes)
				var err error
				switch action {
				case "archive":
					receipt, err = p.Archive(t.Context(), testParent)
					assert.Zero(t, receipt)
				case "restore":
					err = p.Restore(t.Context(), receipt)
				case "draft":
					var id string
					id, err = p.ReplyDraft(t.Context(), testParent, "Thanks.")
					assert.Empty(t, id)
				}
				require.ErrorIs(t, err, ErrGmailUncertain)
				assert.Len(t, f.writes, writes+1)
			})
		}
	}
}
