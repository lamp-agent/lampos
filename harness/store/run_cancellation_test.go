package store

import (
	"errors"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
)

func TestPostgresCancellationProbeTracksExistingJobAcrossEpochs(t *testing.T) {
	writer, observer := isolatedDispatchPools(t)
	ctx := t.Context()
	owner := api.Scope{TenantID: "cancellation", UserID: newID()}
	_, session, err := writer.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	created, err := writer.CreateRun(ctx, Run{Owner: owner, SessionID: session.ID, Input: []byte(`{"text":"active job"}`)})
	if err != nil {
		t.Fatal(err)
	}
	first, err := writer.ClaimRun(ctx, "original", time.Minute)
	if err != nil || first == nil || first.ID != created.ID {
		t.Fatal(first, err)
	}
	probe := func(o api.Scope, agent string, epoch uint64) error {
		return observer.CheckRunCancellation(ctx, o, first.ID, session.ID, agent, epoch)
	}
	if err := writer.ReleaseRunLease(ctx, *first); err != nil {
		t.Fatal(err)
	}
	reclaimed, err := observer.ClaimRun(ctx, "rescuer", time.Minute)
	if err != nil || reclaimed == nil || reclaimed.LeaseEpoch <= first.LeaseEpoch {
		t.Fatal(reclaimed, err)
	}
	if err := probe(owner, session.AgentID, first.LeaseEpoch); err != nil {
		t.Fatal("handoff killed live job", err)
	}
	if _, err := writer.CancelTurn(ctx, owner, first.ID, false); err != nil {
		t.Fatal(err)
	}
	if err := probe(owner, session.AgentID, first.LeaseEpoch); !errors.Is(err, api.ErrRunCanceled) {
		t.Fatal("original epoch failed to observe cancellation", err)
	}
	if err := writer.CheckRunLease(ctx, *reclaimed); !errors.Is(err, ErrStaleLeaseFence) {
		t.Fatal("new epoch authorized effects after cancellation", err)
	}
	foreign := api.Scope{TenantID: "other", UserID: owner.UserID}
	for _, err := range []error{probe(foreign, session.AgentID, first.LeaseEpoch), probe(owner, "other-agent", first.LeaseEpoch), probe(owner, session.AgentID, reclaimed.LeaseEpoch+10)} {
		if !errors.Is(err, api.ErrForbidden) {
			t.Fatal("mismatched identity observed cancellation", err)
		}
	}
}
