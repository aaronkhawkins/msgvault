package oauth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/gofrs/flock"
	"go.kenn.io/msgvault/internal/fileutil"
)

// WithGmailCredentialLock serializes token publication, retirement, and
// primary binding changes with dispatch, including across Manager instances.
// A single directory lock also covers alternate spellings of one account.
func WithGmailCredentialLock(ctx context.Context, dir string, fn func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	lock := flock.New(filepath.Join(dir, ".gmail-connection.lock"), flock.SetPermissions(0600))
	ok, err := lock.TryLockContext(ctx, 20*time.Millisecond)
	if err != nil {
		return fmt.Errorf("lock Gmail credentials: %w", err)
	}
	if !ok {
		return context.DeadlineExceeded
	}
	defer func() { _ = lock.Close() }()
	return fn()
}

// invalidateSelectionLocked must run before any irreversible retirement step.
// Look up the owner even for expired approvals and missing credentials.
// A failed retirement may require fresh approval, never the reverse.
func (m *Manager) invalidateSelectionLocked(email string) error {
	path := filepath.Join(m.tokensDir, ".gmail-primary")
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if !privateFile(path) {
		return ErrGmailDenied
	}
	raw, err := os.ReadFile(path)
	var owner struct {
		Account string `json:"account"`
	}
	if err != nil || json.Unmarshal(raw, &owner) != nil || owner.Account == "" {
		return ErrGmailDenied
	}
	if sameGoogleAccount(email, owner.Account) {
		if err := os.Remove(path); err != nil {
			return ErrGmailDenied
		}
	}
	return nil
}

// RetireGmailAccount holds the credential lock across the source cascade,
// shared grant decision, best-effort revocation and local removal. The
// callback reports whether the remaining account list is complete.
func RetireGmailAccount(ctx context.Context, dir, email string, cascade func() ([]string, bool, error)) (revokeErr, removeErr error) {
	if err := fileutil.SecureMkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	return (&Manager{tokensDir: dir}).retire(ctx, email, cascade)
}

func (m *Manager) retire(ctx context.Context, email string, cascade func() ([]string, bool, error)) (error, error) {
	var revokeErr error
	err := WithGmailCredentialLock(ctx, m.tokensDir, func() error {
		if err := m.invalidateSelectionLocked(email); err != nil {
			return err
		}
		remaining, known, err := cascade()
		if err != nil {
			return err
		}
		if known && !EquivalentStoredGrantInUse(m.tokensDir, email, remaining) {
			revokeErr = m.revokeLocked(ctx, email)
			if errors.Is(revokeErr, os.ErrNotExist) || errors.Is(revokeErr, ErrRevokeCredentialInvalid) {
				revokeErr = nil
			}
		}
		if err := os.Remove(m.tokenPath(email)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return errors.New("could not retire local Gmail credential")
		}
		return nil
	})
	return revokeErr, err
}
