package oauth

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// GmailParent identifies the reviewed, current incoming message. The receiver
// of a reply is taken only from the matching provider message.
type GmailParent struct {
	Account, MessageID, ThreadID, InternetID, Sender string
	HistoryID                                        uint64
}

// A renewed permission window can authorize reversal on a newly opened
// handle. Bind the receipt to the stable owner, store and grant instead of
// the old permission document or a short-lived access token.
type archiveBinding struct {
	store, subject, client, connection string
	grant                              [32]byte
}

func (d *gmailDispatch) archiveBinding() archiveBinding {
	key := d.token.RefreshToken
	if key == "" {
		key = d.token.AccessToken
	}
	return archiveBinding{d.primary.manager.tokensDir, d.owner.Subject, d.owner.ClientID, d.owner.Connection, sha256.Sum256([]byte(key))}
}

// GmailArchiveReceipt is opaque and process-local. Only an acknowledged,
// verified removal of INBOX can produce one. There is no restore-by-ID.
type GmailArchiveReceipt struct {
	binding archiveBinding
	parent  GmailParent
	prior   []string
}

type gmailMessage struct {
	ID      string   `json:"id"`
	Thread  string   `json:"threadId"`
	History uint64   `json:"historyId,string"`
	Labels  []string `json:"labelIds"`
	Raw     string   `json:"raw"`
	Payload struct {
		Headers []struct{ Name, Value string } `json:"headers"`
	} `json:"payload"`
}

var (
	gmailID       = regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`)
	singleAddress = regexp.MustCompile(`^[A-Za-z0-9._+-]+@[A-Za-z0-9.-]+$`)
	internetID    = regexp.MustCompile(`^<[A-Za-z0-9._+-]+@[A-Za-z0-9.-]+>$`)
	replySubject  = regexp.MustCompile(`^[ -~]{1,500}$`)
)

func (d *gmailDispatch) latest(p GmailParent) (gmailMessage, map[string]string, bool) {
	var thread struct {
		ID       string         `json:"id"`
		Messages []gmailMessage `json:"messages"`
	}
	var empty gmailMessage
	if p.Account != d.owner.Account || !gmailID.MatchString(p.MessageID) || !gmailID.MatchString(p.ThreadID) ||
		!internetID.MatchString(p.InternetID) || !singleAddress.MatchString(p.Sender) ||
		strings.EqualFold(p.Sender, p.Account) || p.HistoryID == 0 {
		return empty, nil, false
	}
	q := url.Values{"format": {"metadata"}, "metadataHeaders": {"From", "To", "Reply-To", "Message-ID", "Subject", "References"}}
	if !d.get("/threads/"+p.ThreadID+"?"+q.Encode(), &thread) || thread.ID != p.ThreadID || len(thread.Messages) == 0 {
		return empty, nil, false
	}
	for _, item := range thread.Messages {
		if item.Thread != p.ThreadID || slices.Contains(item.Labels, "DRAFT") {
			return empty, nil, false
		}
	}
	msg := thread.Messages[len(thread.Messages)-1]
	if msg.ID != p.MessageID || msg.History == 0 || slices.Contains(msg.Labels, "SENT") ||
		slices.Contains(msg.Labels, "TRASH") || slices.Contains(msg.Labels, "SPAM") {
		return empty, nil, false
	}
	slices.Sort(msg.Labels)
	if len(slices.Compact(msg.Labels)) != len(msg.Labels) {
		return empty, nil, false
	}
	headers := make(map[string]string)
	for _, h := range msg.Payload.Headers {
		name := strings.ToLower(h.Name)
		if _, ok := headers[name]; ok || strings.ContainsAny(h.Value, "\r\n\x00") {
			return empty, nil, false
		}
		headers[name] = h.Value
	}
	replyTo, present := headers["reply-to"]
	return msg, headers, headers["from"] == p.Sender && headers["to"] == p.Account &&
		headers["message-id"] == p.InternetID && (!present || replyTo == p.Sender)
}

// Archive removes only INBOX from one current message.
func (p *PrimaryGmail) Archive(ctx context.Context, parent GmailParent) (GmailArchiveReceipt, error) {
	var receipt GmailArchiveReceipt
	err := p.run(ctx, "archive", parent.Account, func(d *gmailDispatch) error {
		before, _, ok := d.latest(parent)
		if !ok || before.History != parent.HistoryID || !slices.Contains(before.Labels, "INBOX") {
			return ErrGmailDenied
		}
		target := withoutInbox(before.Labels)
		next, err := d.modify(parent, "removeLabelIds", target)
		if err != nil {
			return err
		}
		parent.HistoryID = next
		receipt = GmailArchiveReceipt{binding: d.archiveBinding(), parent: parent, prior: before.Labels}
		return nil
	})
	return receipt, err
}

func withoutInbox(labels []string) []string {
	return slices.DeleteFunc(slices.Clone(labels), func(v string) bool { return v == "INBOX" })
}

// Restore refuses changed revisions, threads, owners, or unrelated labels.
func (p *PrimaryGmail) Restore(ctx context.Context, receipt GmailArchiveReceipt) error {
	if !slices.Contains(receipt.prior, "INBOX") {
		return ErrGmailDenied
	}
	return p.run(ctx, "restore", receipt.parent.Account, func(d *gmailDispatch) error {
		if d.archiveBinding() != receipt.binding {
			return ErrGmailDenied
		}
		before, _, ok := d.latest(receipt.parent)
		if !ok || before.History != receipt.parent.HistoryID || !slices.Equal(before.Labels, withoutInbox(receipt.prior)) {
			return ErrGmailDenied
		}
		_, err := d.modify(receipt.parent, "addLabelIds", receipt.prior)
		return err
	})
}

func (d *gmailDispatch) modify(p GmailParent, field string, target []string) (uint64, error) {
	var ack gmailMessage
	if err := d.write("/messages/"+p.MessageID+"/modify", map[string][]string{field: {"INBOX"}}, &ack); err != nil {
		return 0, err
	}
	slices.Sort(ack.Labels)
	if ack.ID != p.MessageID || ack.Thread != p.ThreadID || ack.History <= p.HistoryID || !slices.Equal(ack.Labels, target) {
		return 0, ErrGmailUncertain
	}
	readback, _, ok := d.latest(p)
	if !ok || readback.History != ack.History || !slices.Equal(readback.Labels, target) || !d.current() || !d.authorized() {
		return 0, ErrGmailUncertain
	}
	return ack.History, nil
}

// ReplyDraft creates an unsent, single-recipient text reply. No caller MIME,
// arbitrary headers, recipient override or send operation is supported.
func (p *PrimaryGmail) ReplyDraft(ctx context.Context, parent GmailParent, text string) (string, error) {
	if len(text) > 32768 || strings.TrimSpace(text) == "" || !utf8.ValidString(text) || strings.ContainsRune(text, 0) {
		return "", ErrGmailDenied
	}
	var id string
	err := p.run(ctx, "reply-draft", parent.Account, func(d *gmailDispatch) error {
		msg, h, ok := d.latest(parent)
		if !ok || msg.History != parent.HistoryID || !replySubject.MatchString(h["subject"]) {
			return ErrGmailDenied
		}
		refs := strings.Fields(h["references"])
		for _, ref := range refs {
			if !internetID.MatchString(ref) {
				return ErrGmailDenied
			}
		}
		references := strings.Join(append(refs, parent.InternetID), " ")
		if len(references) > 950 || len(parent.Sender) > 254 {
			return ErrGmailDenied
		}
		body := base64.StdEncoding.EncodeToString([]byte(text))
		lines := []string{"From: " + parent.Account, "To: " + h["from"], "Subject: " + h["subject"],
			"In-Reply-To: " + parent.InternetID, "References: " + references, "MIME-Version: 1.0",
			"Content-Type: text/plain; charset=UTF-8", "Content-Transfer-Encoding: base64", ""}
		for len(body) > 76 {
			lines = append(lines, body[:76])
			body = body[76:]
		}
		raw := strings.Join(append(lines, body, ""), "\r\n")
		payload := map[string]map[string]string{"message": {"threadId": parent.ThreadID, "raw": base64.RawURLEncoding.EncodeToString([]byte(raw))}}
		type draft struct {
			ID      string       `json:"id"`
			Message gmailMessage `json:"message"`
		}
		var ack, read draft
		if err := d.write("/drafts", payload, &ack); err != nil {
			return err
		}
		if !gmailID.MatchString(ack.ID) || ack.Message.Thread != parent.ThreadID || !gmailID.MatchString(ack.Message.ID) ||
			!d.get("/drafts/"+ack.ID+"?format=raw", &read) || read.ID != ack.ID || read.Message.ID != ack.Message.ID ||
			read.Message.Thread != parent.ThreadID || !slices.Equal(read.Message.Labels, []string{"DRAFT"}) || !d.current() {
			return ErrGmailUncertain
		}
		decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimRight(read.Message.Raw, "="))
		if err != nil || string(decoded) != raw || !d.authorized() {
			return ErrGmailUncertain
		}
		id = ack.ID
		return nil
	})
	return id, err
}
