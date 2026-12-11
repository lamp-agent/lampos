package channels

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

var testApproval = ApprovalPrompt{
	RunID: "97185a11-e581-45b6-9319-d77bfc395e1f", InteractionID: "39ab5c08-8c51-800c-a7e6-d8e082f73c29",
	Text: "Approve sending the message?", AllowApprove: true, AllowReject: true,
}

func postedApproval(t *testing.T, factory func(string) Adapter, target Target, prompt ApprovalPrompt) (Adapter, []byte) {
	t.Helper()
	sent := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error("read outgoing prompt", err)
		}
		sent <- body
		fmt.Fprint(w, `{"ok":true,"code":0}`)
	}))
	defer server.Close()
	adapter := factory(server.URL)
	sender, ok := ApprovalDelivery(adapter)
	if !ok {
		t.Fatal("missing approval sender")
	}
	if err := sender.SendApproval(t.Context(), server.Client(), target, "event", prompt); err != nil {
		t.Fatal(err)
	}
	return adapter, <-sent
}

func requireAction(t *testing.T, result Ingress, err error, want ApprovalAction) {
	t.Helper()
	want.RunID, want.InteractionID = testApproval.RunID, testApproval.InteractionID
	if err != nil || result.Message != nil || result.Approval == nil || *result.Approval != want {
		t.Fatalf("approval = %+v, err %v, want %+v", result.Approval, err, want)
	}
}

func TestTelegramApprovalRoundTrip(t *testing.T) {
	adapter, sent := postedApproval(t, func(base string) Adapter {
		return testTelegram(t, base)
	}, Target{Room: "-60", Thread: "7"}, testApproval)
	var message telegramReply
	if err := json.Unmarshal(sent, &message); err != nil || message.Chat != -60 || message.Thread != 7 || message.Text != testApproval.Text ||
		message.Markup == nil || len(message.Markup.Keyboard) != 1 || len(message.Markup.Keyboard[0]) != 2 {
		t.Fatalf("invalid inline keyboard: %s", sent)
	}
	headers := http.Header{}
	headers.Set("X-Telegram-Bot-Api-Secret-Token", "test-webhook")
	now := time.Now()
	for i, label := range []string{"Approve", "Reject"} {
		b := message.Markup.Keyboard[0][i]
		value := b["callback_data"]
		if b["text"] != label || value == "" || len(value) > 64 {
			t.Fatal("invalid button", label)
		}
		body := []byte(fmt.Sprintf(`{"callback_query":{"id":"10","from":{"id":8},"message":{"message_id":32,"message_thread_id":7,"chat":{"id":-60,"type":"supergroup"}},"data":%q}}`, value))
		result, err := adapter.Decode(headers, body, now)
		requireAction(t, result, err, ApprovalAction{ActorID: "8", MessageID: "32", Room: "-60", Thread: "7", Decision: strings.ToUpper(label)})
		ack, ok := result.Response.(map[string]string)
		if !ok || ack["method"] != "answerCallbackQuery" || ack["callback_query_id"] != "10" {
			t.Fatal("missing callback acknowledgement")
		}
		if _, err := adapter.Decode(nil, body, now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("unsigned callback accepted", err)
		}
		tampered := strings.Replace(string(body), value, strings.Repeat("A", 64), 1)
		if _, err := adapter.Decode(headers, []byte(tampered), now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("user-generated callback data accepted", err)
		}
	}
}

func TestSlackApprovalRoundTrip(t *testing.T) {
	adapter, sent := postedApproval(t, func(base string) Adapter {
		return testSlack(t, base)
	}, Target{Room: "C1", Thread: "9.1234"}, testApproval)
	var message struct {
		Channel string
		Thread  string `json:"thread_ts"`
		Blocks  []struct {
			Type     string
			Text     struct{ Type, Text string }
			Elements []struct {
				Type, Value string
				ID          string `json:"action_id"`
				Text        struct{ Type, Text string }
			}
		}
	}
	if err := json.Unmarshal(sent, &message); err != nil || message.Channel != "C1" || message.Thread != "9.1234" ||
		len(message.Blocks) != 2 || message.Blocks[0].Text.Type != "plain_text" || message.Blocks[0].Text.Text != testApproval.Text ||
		message.Blocks[1].Type != "actions" || len(message.Blocks[1].Elements) != 2 {
		t.Fatalf("invalid Slack approval: %s", sent)
	}
	now := time.Now()
	decode := func(callback string, signedAt time.Time) (Ingress, error) {
		form := url.Values{"payload": {callback}}.Encode()
		headers := slackTestHeaders(form, signedAt)
		headers.Set("Content-Type", "application/x-www-form-urlencoded; charset=utf-8")
		return adapter.Decode(headers, []byte(form), now)
	}
	for i, label := range []string{"Approve", "Reject"} {
		b := message.Blocks[1].Elements[i]
		if b.Type != "button" || b.Text.Type != "plain_text" || b.Text.Text != label || b.ID != strings.ToLower(label) || b.Value == "" {
			t.Fatal("wrong Slack action", label)
		}
		callback := fmt.Sprintf(`{"type":"block_actions","team":{"id":"TWS"},"user":{"id":"U1"},"channel":{"id":"C1"},"message":{"thread_ts":"9.1234","ts":"10.1234"},"container":{"message_ts":"10.1234","channel_id":"C1"},"actions":[{"type":"button","action_id":%q,"value":%q}]}`, b.ID, b.Value)
		result, err := decode(callback, now)
		requireAction(t, result, err, ApprovalAction{ActorID: "U1", MessageID: "10.1234", Room: "C1", Thread: "9.1234", Decision: strings.ToUpper(label)})
		direct, err := adapter.Decode(slackTestHeaders(callback, now), []byte(callback), now)
		if err != nil || direct.Approval == nil || *direct.Approval != *result.Approval {
			t.Fatal("signed JSON callback changed action")
		}
		if _, err := decode(callback, now.Add(-6*time.Minute)); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("accepted expired callback", err)
		}
		if _, err := decode(strings.Replace(callback, "TWS", "TOTHER", 1), now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("accepted another workspace", err)
		}
		if _, err := decode(strings.Replace(callback, b.ID, "other", 1), now); !errors.Is(err, ErrInvalid) {
			t.Fatal("accepted substituted action ID", err)
		}
		form := []byte(url.Values{"payload": {callback}}.Encode())
		if _, err := adapter.Decode(slackTestHeaders(callback, now), form, now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("accepted signature over decoded form", err)
		}
	}
}

func TestFeishuApprovalRoundTrip(t *testing.T) {
	unsigned := feishuTestAdapter(t, "", false, true)
	if _, ok := ApprovalDelivery(unsigned); ok {
		t.Fatal("token-only Feishu binding advertised approvals")
	}
	prompt := testApproval
	prompt.AllowApprove = false
	adapter, sent := postedApproval(t, func(base string) Adapter {
		return feishuTestAdapter(t, base, true, true)
	}, Target{Room: "oc_chat"}, prompt)
	var message map[string]string
	var card struct {
		Elements []struct {
			Tag     string
			Text    struct{ Content string }
			Actions []struct {
				Tag   string
				Text  struct{ Content string }
				Value map[string]string
			}
		}
	}
	if json.Unmarshal(sent, &message) != nil || message["msg_type"] != "interactive" || message["receive_id"] != "oc_chat" ||
		json.Unmarshal([]byte(message["content"]), &card) != nil || len(card.Elements) != 2 ||
		card.Elements[0].Text.Content != prompt.Text || card.Elements[1].Tag != "action" || len(card.Elements[1].Actions) != 1 {
		t.Fatalf("invalid restricted Feishu card: %s", sent)
	}
	b := card.Elements[1].Actions[0]
	if b.Tag != "button" || b.Text.Content != "Reject" || b.Value["approval"] == "" {
		t.Fatal("wrong Feishu action")
	}
	body := []byte(fmt.Sprintf(`{"schema":"2.0","header":{"event_type":"card.action.trigger","token":"test_verify","app_id":"cli_test"},"event":{"operator":{"open_id":"ou_actor"},"action":{"tag":"button","value":{"approval":%q}},"context":{"open_chat_id":"oc_chat","open_message_id":"om_message"}}}`, b.Value["approval"]))
	now := time.Now()
	for _, payload := range [][]byte{body, feishuTestEncrypt(t, body)} {
		result, err := adapter.Decode(feishuTestSign(payload, now), payload, now)
		requireAction(t, result, err, ApprovalAction{ActorID: "ou_actor", MessageID: "om_message", Room: "oc_chat", Decision: "REJECT"})
		if _, err := adapter.Decode(nil, payload, now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("missing callback signature accepted", err)
		}
		if _, err := adapter.Decode(feishuTestSign(payload, now.Add(-6*time.Minute)), payload, now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("expired callback signature accepted", err)
		}
		if _, err := adapter.Decode(feishuTestSign(payload, now), append([]byte(" "), payload...), now); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("modified callback accepted", err)
		}
	}
	if _, err := unsigned.Decode(nil, body, now); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("token-only binding accepted an approval", err)
	}
}

func TestApprovalButtonBindingAndValidation(t *testing.T) {
	buttons, err := testApproval.buttons("channel-a", "key")
	if err != nil || len(buttons) != 2 {
		t.Fatal(err)
	}
	wrong := ApprovalAction{ChannelID: "channel-b"}
	if err := wrong.readButton("key", buttons[0].value); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("button accepted by another binding")
	}
	for _, p := range []ApprovalPrompt{{}, {RunID: "not-a-uuid", InteractionID: testApproval.InteractionID, Text: "Review", AllowApprove: true},
		{RunID: testApproval.RunID, InteractionID: testApproval.InteractionID, Text: "Review"}} {
		if _, err := p.buttons("channel-a", "key"); !errors.Is(err, ErrInvalid) {
			t.Fatal("issued invalid prompt")
		}
	}
}
