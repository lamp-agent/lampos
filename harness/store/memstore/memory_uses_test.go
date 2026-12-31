package memstore

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store/contracts"
)

func TestMemoryUsesAreBoundedAndVersioned(t *testing.T) {
	ctx := t.Context()
	m := NewMemory()
	owner := api.Scope{TenantID: "memory", UserID: "reader"}
	_, s, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	f := harness.Memory{ID: contracts.NewID(), Owner: owner, Scope: harness.UserGlobal, DotID: s.DotID, Fact: "First edition"}
	if err = m.Put(ctx, f); err != nil {
		t.Fatal(err)
	}
	m.runs = make(map[string]contracts.Run)
	now := time.Now().UTC()
	var seq uint64
	appendEvent := func(id string, role api.Role, text string, raw []byte) {
		t.Helper()
		if err := m.Append(ctx, harness.SessionEvent{ID: id, Owner: owner, DotID: s.DotID, SessionID: s.ID, Role: role, Modality: api.Text, Text: text, Tool: raw}, seq); err != nil {
			t.Fatal(err)
		}
		seq++
	}
	add := func(link bool) {
		t.Helper()
		appendEvent(contracts.NewID(), api.User, "Read?", nil)
		runID := contracts.NewID()
		var receipt []byte
		if link {
			receipt, _ = json.Marshal(map[string]any{"lamp_eval_origin_seq": seq, "lamp_feedback_run_id": runID,
				"lamp_memory_uses": []memory.AnswerReference{{ID: f.ID, Revision: memory.FactRevision(f.ID, f.Fact), Via: api.MemoryViaSearch}}})
		}
		appendEvent(harness.RunEventID(runID, 1, 0), api.Assistant, "Checked", receipt)
		m.runs[runID] = contracts.Run{ID: runID, Owner: owner, DotID: s.DotID, SessionID: s.ID,
			Origin: contracts.OriginUserTurn, Kind: contracts.KindTurn, Status: contracts.RunCompleted, CheckpointStep: 1, UpdatedAt: now.Add(time.Duration(seq) * time.Second)}
	}
	check := func(n int, latest uint64) {
		t.Helper()
		got, err := m.ListMemoryUses(ctx, owner, f.ID, false)
		if err != nil || len(got.Items) != n || got.Items == nil || got.RecentRunLimit != memory.RecentRunLimit {
			t.Fatalf("wanted %d got %+v %v", n, got, err)
		}
		for i, u := range got.Items {
			if u.AnswerSeq != latest-2*uint64(i) || u.SessionID != s.ID || u.AgentID != s.AgentID || u.Via != api.MemoryViaSearch {
				t.Fatalf("locator mismatch %+v", u)
			}
		}
	}
	check(0, 0)
	for range memory.MaxRecentUses + 2 {
		add(true)
	}
	check(memory.MaxRecentUses, seq)
	for _, peer := range []api.Scope{{TenantID: "other", UserID: owner.UserID}, {TenantID: owner.TenantID, UserID: "other"}} {
		if _, err := m.ListMemoryUses(ctx, peer, f.ID, true); !errors.Is(err, contracts.ErrNotFound) {
			t.Fatalf("peer visibility: %v", err)
		}
	}
	f.Fact = "Second edition"
	if err = m.Put(ctx, f); err != nil {
		t.Fatal(err)
	}
	check(0, 0)
	add(true)
	latest := seq
	for range memory.RecentRunLimit - 1 {
		add(false)
	}
	check(1, latest)
	add(false)
	check(0, 0)
	add(true)
	check(1, seq)
	if _, err = m.RewindSession(ctx, owner, s.ID, seq-2); err != nil {
		t.Fatal(err)
	}
	check(0, 0)
	if err = m.DeleteFact(ctx, owner, f.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = m.ListMemoryUses(ctx, owner, f.ID, true); !errors.Is(err, contracts.ErrNotFound) {
		t.Fatalf("forgotten version available: %v", err)
	}
}
