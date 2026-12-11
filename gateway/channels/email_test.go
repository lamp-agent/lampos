package channels

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func emailSigningHeader(body []byte) http.Header {
	mac := hmac.New(sha256.New, []byte("inbound-signing-key"))
	mac.Write(body)
	header := make(http.Header)
	header.Set("X-Lamp-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	return header
}

func testEmail(t *testing.T, endpoint string) Adapter {
	t.Helper()
	config := Config{ID: "mail", AgentID: "dot-default", AppID: "mail-app", Provider: "email",
		BaseURL: endpoint, SecretEnv: "SIGN", BotTokenEnv: "TOKEN"}
	env := map[string]string{"SIGN": "inbound-signing-key", "TOKEN": "outbound-token"}
	adapters, err := NewRegistry([]Config{config}, func(name string) string { return env[name] })
	if err != nil {
		t.Fatal(err)
	}
	return adapters["mail"]
}

func decodeEmail(t *testing.T, a Adapter, m inboundEmail) (*Message, error) {
	t.Helper()
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	incoming, err := a.Decode(emailSigningHeader(body), body, time.Now())
	return incoming.Message, err
}

func TestEmailThreadSelectionAndAttribution(t *testing.T) {
	a := testEmail(t, "https://example.com/replies")
	m := inboundEmail{MessageID: "<1@example.com>", From: "Ada <ada@EXAMPLE.com>", To: "inbox@example.org",
		Subject: "  Meeting   notes ", Text: "Line one\nLine two"}
	original, err := decodeEmail(t, a, m)
	if err != nil || original == nil || original.ActorID != "ada@example.com" || original.DisplayName != "Ada" ||
		original.Text != m.Text || !original.Direct || !original.Trigger || original.ID != m.MessageID ||
		original.Target.Room != original.Room || original.Target.Thread != original.Thread || original.Target.EmailTo != original.ActorID ||
		original.Target.Subject != "Meeting   notes" || original.Target.InReplyTo != m.MessageID || original.EmailParentID != "" {
		t.Fatalf("original = %+v, err = %v", original, err)
	}
	m.MessageID, m.Subject, m.FromName = "<2@example.com>", "Re: Fwd:  meeting notes", "Ada Lovelace"
	reply, err := decodeEmail(t, a, m)
	if err != nil || reply.Room != original.Room || reply.Thread != original.Thread || reply.DisplayName != m.FromName {
		t.Fatalf("normalized subject = %+v, err = %v", reply, err)
	}
	m.InReplyTo = original.ID
	reply, err = decodeEmail(t, a, m)
	if err != nil || reply.Thread != original.ID || reply.EmailParentID != original.ID {
		t.Fatalf("parent reference = %+v, err = %v", reply, err)
	}
	m.ThreadID = "thread-123"
	reply, err = decodeEmail(t, a, m)
	if err != nil || reply.Thread != m.ThreadID || reply.EmailParentID != "" || reply.Target.Thread != m.ThreadID {
		t.Fatalf("explicit thread = %+v, err = %v", reply, err)
	}
	m.To = "another-inbox@example.org"
	other, err := decodeEmail(t, a, m)
	if err != nil || other.Room == original.Room {
		t.Fatalf("second inbox = %+v, err = %v", other, err)
	}
	m.To, m.From = "inbox@example.org", "someone.else@example.org"
	other, err = decodeEmail(t, a, m)
	if err != nil || other.Room == original.Room {
		t.Fatalf("second sender = %+v, err = %v", other, err)
	}
}

func TestEmailDecodeRejectsInvalidRequests(t *testing.T) {
	a := testEmail(t, "https://example.com/replies")
	body := []byte(`{"message_id":"1"}`)
	missing := make(http.Header)
	duplicate := emailSigningHeader(body)
	duplicate.Add("X-Lamp-Signature-256", duplicate.Get("X-Lamp-Signature-256"))
	for _, header := range []http.Header{missing, emailSigningHeader([]byte("another body")), duplicate} {
		if _, err := a.Decode(header, body, time.Now()); !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("signature verification returned %v", err)
		}
	}
	for _, modify := range []func(*inboundEmail){
		func(m *inboundEmail) { m.From = "ada@example.org,other@example.org" },
		func(m *inboundEmail) { m.To = "" },
		func(m *inboundEmail) { m.Subject = "hey\r\nBcc: other@example.com" },
		func(m *inboundEmail) { m.MessageID = "" },
		func(m *inboundEmail) { m.InReplyTo = "bad\nreference" },
	} {
		m := inboundEmail{MessageID: "1", From: "ada@example.com", To: "inbox@example.com", Text: "hello"}
		modify(&m)
		if _, err := decodeEmail(t, a, m); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid email returned %v", err)
		}
	}
}

func TestEmailSignedReply(t *testing.T) {
	in := inboundEmail{MessageID: "<123@example.org>", From: "Ada <ada@example.org>", To: "inbox@example.com",
		Subject: "When do we meet?", ThreadID: "meeting", Text: "Tuesday?"}
	const answer = "Yes, at 3!"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPost || r.URL.Path != "/deliver/" || r.Header.Get("Authorization") != "Bearer outbound-token" ||
			r.Header.Get("Content-Type") != "application/json" || r.Header.Get("X-Lamp-Event-ID") != "event-1" ||
			r.Header.Get("X-Lamp-Signature-256") != emailSigningHeader(body).Get("X-Lamp-Signature-256") {
			t.Error("wrong endpoint, authentication, event ID or signature")
		}
		var got emailReply
		want := emailReply{To: "ada@example.org", Subject: "Re: " + in.Subject, ThreadID: in.ThreadID, InReplyTo: in.MessageID, Text: answer}
		if err := json.Unmarshal(body, &got); err != nil || got != want {
			t.Errorf("reply = %+v, want %+v, err = %v", got, want, err)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()
	a := testEmail(t, server.URL+"/deliver/")
	msg, err := decodeEmail(t, a, in)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Reply(t.Context(), server.Client(), msg.Target, "event-1", answer); err != nil {
		t.Fatal(err)
	}
}

func TestEmailReplyRefusesRedirect(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("email webhook credentials crossed a redirect")
	}))
	defer other.Close()
	relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer relay.Close()
	a := testEmail(t, relay.URL)
	target := Target{Room: "room", EmailTo: "ada@example.org", Subject: "Re: Topic", Thread: "thread", InReplyTo: "123"}
	if err := a.Reply(t.Context(), relay.Client(), target, "event-2", "text"); !errors.Is(err, ErrDelivery) {
		t.Fatalf("webhook redirect returned %v", err)
	}
}
