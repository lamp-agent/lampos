package api

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestInboxActionHash(t *testing.T) {
	owner := Scope{TenantID: "tenant", UserID: "owner"}
	item := ProactiveInboxItem{
		AgentID: "agent", ActionKind: "connector_action", TargetConnector: "mail",
		TargetAccountLabel: "work", ForegroundPrompt: "Reply",
		DraftPayload: json.RawMessage(`{"to":"Sam","ids":[9007199254740993,{"value":-0.0250,"n":100}]}`),
	}
	hash := func(o Scope, i ProactiveInboxItem) string {
		t.Helper()
		h, err := InboxActionHash(o, i)
		if err != nil || len(h) != 64 {
			t.Fatal(h, err)
		}
		return h
	}
	h := hash(owner, item)
	same := item
	same.ItemID, same.Title = "another", "Another title"
	same.DraftPayload = json.RawMessage(`{ "ids": [9007199254740993, {"n": 1e2, "value": -25E-3}], "to": "Sam" }`)
	if hash(owner, same) != h {
		t.Fatal("equivalent draft changed the action hash")
	}
	if hash(Scope{TenantID: "another", UserID: owner.UserID}, item) == h ||
		hash(Scope{TenantID: owner.TenantID, UserID: "another"}, item) == h {
		t.Fatal("hash did not bind the owner")
	}
	for _, change := range []func(*ProactiveInboxItem){
		func(i *ProactiveInboxItem) { i.AgentID += "x" },
		func(i *ProactiveInboxItem) { i.ActionKind += "x" },
		func(i *ProactiveInboxItem) { i.TargetConnector += "x" },
		func(i *ProactiveInboxItem) { i.TargetAccountLabel += "x" },
		func(i *ProactiveInboxItem) { i.ForegroundPrompt += "x" },
		func(i *ProactiveInboxItem) {
			i.DraftPayload = json.RawMessage(strings.Replace(string(i.DraftPayload), "993", "992", 1))
		},
	} {
		changed := item
		change(&changed)
		if hash(owner, changed) == h {
			t.Fatal("execution change preserved the action hash")
		}
	}
}

func TestInboxProposalValidation(t *testing.T) {
	i := ProactiveInboxItem{Title: "Title", Summary: "Summary", ActionKind: "foreground_task", ForegroundPrompt: "Plan"}
	if err := i.ValidateProposal(); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`null`, `[]`, `{}{}`, `{"data":"\u0000"}`, `{"data":1e999999}`} {
		i.DraftPayload = json.RawMessage(raw)
		if err := i.ValidateProposal(); err == nil {
			t.Fatalf("accepted invalid draft %q", raw)
		}
	}
	i.DraftPayload = nil
	i.ActionKind, i.TargetConnector = "connector_action", "mail"
	if err := i.ValidateProposal(); err == nil {
		t.Fatal("accepted a connector action without an account")
	}
}
