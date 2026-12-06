package channels

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf16"
)

func testTelegram(t *testing.T, baseURL string) Adapter {
	t.Helper()
	env := map[string]string{"WEBHOOK": "test-webhook", "BOT": "123456:test-token"}
	a, err := newTelegram(Config{BaseURL: baseURL, SecretEnv: "WEBHOOK", BotTokenEnv: "BOT", BotName: "LampBot"}, func(name string) string { return env[name] })
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestTelegramDecode(t *testing.T) {
	a := testTelegram(t, "")
	headers := http.Header{}
	if _, err := a.Decode(headers, []byte(`{}`), time.Now()); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("missing secret: %v", err)
	}
	headers.Set("X-Telegram-Bot-Api-Secret-Token", "test-webhoox")
	if _, err := a.Decode(headers, []byte(`{}`), time.Now()); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("wrong secret: %v", err)
	}
	headers.Set("X-Telegram-Bot-Api-Secret-Token", "test-webhook")
	for _, tc := range []struct {
		name, body      string
		ignore, trigger bool
		direct          bool
		thread          string
	}{
		{name: "direct", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"private"},"text":"Hello"}}`, trigger: true, direct: true},
		{name: "passive group", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"group"},"text":"Hello"}}`},
		{name: "group mention with UTF-16 offset", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"supergroup"},"message_thread_id":11,"text":"🤖 @lampbot","entities":[{"type":"mention","offset":3,"length":8}]}}`, trigger: true, thread: "11"},
		{name: "photo caption", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"supergroup"},"caption":"@LampBot describe this","caption_entities":[{"type":"mention","offset":0,"length":8}]}}`, trigger: true},
		{name: "different bot", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"group"},"text":"@LampBotOther","entities":[{"type":"mention","offset":0,"length":13}]}}`},
		{name: "invalid entity range", body: `{"message":{"message_id":43,"from":{"id":8,"first_name":"Ada","last_name":"Doe"},"chat":{"id":-60,"type":"group"},"text":"Hello","entities":[{"type":"mention","offset":999999,"length":8}]}}`},
		{name: "bot loop", body: `{"message":{"message_id":43,"from":{"id":8,"is_bot":true},"chat":{"id":-60,"type":"private"},"text":"Hello"}}`, ignore: true},
		{name: "anonymous channel sender", body: `{"message":{"message_id":43,"from":{"id":8},"sender_chat":{"id":-60},"chat":{"id":-60,"type":"group"},"text":"Hello"}}`, ignore: true},
		{name: "edited message", body: `{"edited_message":{"message_id":43}}`, ignore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := a.Decode(headers, []byte(tc.body), time.Now())
			if err != nil {
				t.Fatal(err)
			}
			m := result.Message
			if tc.ignore {
				if m != nil {
					t.Fatalf("ignored update produced a message: %+v", m)
				}
				return
			}
			if m == nil || m.ID != "43" || m.Room != "-60" || m.ActorID != "8" || m.DisplayName != "Ada Doe" || m.Target.Room != "-60" || m.Thread != tc.thread || m.Target.Thread != tc.thread || m.Trigger != tc.trigger || m.Direct != tc.direct {
				t.Fatalf("unexpected message: %+v", m)
			}
		})
	}
}

func TestTelegramReplyChunksUnicodeAndRoutesTopic(t *testing.T) {
	requests := make(chan telegramReply, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body telegramReply
		if r.Method != http.MethodPost || r.URL.Path != "/bot123456:test-token/sendMessage" || json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		requests <- body
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	a := testTelegram(t, server.URL)
	original := strings.Repeat("a", 4095) + "🤖" + strings.Repeat("界", 4095)
	if err := a.Reply(t.Context(), server.Client(), Target{Room: "-60", Thread: "12"}, "event", original); err != nil {
		t.Fatal(err)
	}
	if got := len(requests); got != 3 {
		t.Fatalf("reply chunks: %d", got)
	}
	var joined strings.Builder
	for range 3 {
		request := <-requests
		if request.Chat != -60 || request.Thread != 12 || len(utf16.Encode([]rune(request.Text))) > 4096 {
			t.Fatal("wrong topic or oversized chunk")
		}
		joined.WriteString(request.Text)
	}
	if joined.String() != original {
		t.Fatal("reply changed while chunking")
	}
}

func TestTelegramReplyFailureKeepsCredentialsPrivate(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":false,"description":"123456:test-token"}`))
	}))
	a := testTelegram(t, server.URL)
	if err := a.Reply(t.Context(), server.Client(), Target{Room: "-60"}, "event", "reply"); err == nil || strings.Contains(err.Error(), "test-token") {
		t.Fatal("provider reply failure was missing or exposed the bot credential")
	}
	server.Close()
	if err := a.Reply(t.Context(), server.Client(), Target{Room: "-60"}, "event", "reply"); err == nil || strings.Contains(err.Error(), "test-token") {
		t.Fatal("transport failure was missing or exposed the bot credential")
	}
}
