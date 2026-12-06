package guestd

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestSnapshotAbandonSerializesWithMutationAndRejectsLateWriters(t *testing.T) {
	for _, applied := range []bool{false, true} {
		name := "partial"
		if applied {
			name = "completed"
		}
		t.Run(name, func(t *testing.T) {
			state := t.TempDir()
			q := wire.SnapshotRequest{Action: "restore", OperationID: "stable", SessionID: "branch", SourceSessionID: "parent", AgentID: "speaker", AgentVersion: 1, TargetDigest: strings.Repeat("a", 64), SafetyDigest: strings.Repeat("b", 64)}
			abandon := q
			abandon.Action, abandon.AbandonAction, abandon.AgentVersion = "abandon", "restore", 2
			started, release := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				_, err := journalWorkspaceSnapshot(t.Context(), state, q, func(string, string) (wire.SnapshotResult, error) {
					close(started)
					<-release
					if !applied {
						return wire.SnapshotResult{}, api.ErrConflict
					}
					return wire.SnapshotResult{Digest: q.TargetDigest}, nil
				})
				done <- err
			}()
			select {
			case <-started:
			case err := <-done:
				t.Fatal("writer failed before mutation", err)
			}
			never := func(string, string) (wire.SnapshotResult, error) {
				t.Error("journal reopened fenced mutation")
				return wire.SnapshotResult{}, api.ErrInvalid
			}
			ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
			_, err := journalWorkspaceSnapshot(ctx, state, abandon, never)
			cancel()
			close(release)
			mutationErr := <-done
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("abandon raced the writer", err)
			}
			if applied && mutationErr != nil || !applied && !errors.Is(mutationErr, api.ErrConflict) {
				t.Fatal("mutation result", mutationErr)
			}
			wrong := abandon
			wrong.SafetyDigest = strings.Repeat("d", 64)
			if _, err := journalWorkspaceSnapshot(t.Context(), state, wrong, never); !errors.Is(err, api.ErrConflict) {
				t.Fatal("mismatched operation", err)
			}
			want := wire.SnapshotAbandoned
			if applied {
				want = wire.SnapshotApplied
			}
			for range 2 {
				fence, err := journalWorkspaceSnapshot(t.Context(), state, abandon, never)
				if err != nil || fence.FenceOutcome != want || applied && fence.Digest != q.TargetDigest {
					t.Fatal("fence outcome", fence, err)
				}
			}
			got, err := journalWorkspaceSnapshot(t.Context(), state, q, never)
			if applied && (err != nil || got.Digest != q.TargetDigest) || !applied && !errors.Is(err, api.ErrConflict) {
				t.Fatal("late duplicate", got, err)
			}
		})
	}
}

func TestSnapshotAbandonNeedsOnlyPrivateJournal(t *testing.T) {
	state := t.TempDir()
	sessions, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer sessions.Close()
	// A damaged CAS and missing physical source/destination cannot prevent
	// fencing a clone that has not arrived yet.
	if err := os.WriteFile(filepath.Join(state, "shadow-cas"), []byte("broken"), 0600); err != nil {
		t.Fatal(err)
	}
	q := wire.SnapshotRequest{Action: "abandon", AbandonAction: "clone", OperationID: "lost-clone", SessionID: "new", SourceSessionID: "old", TargetDigest: strings.Repeat("c", 64), AgentID: "agent", AgentVersion: 1}
	res, err := ApplyWorkspaceSnapshot(t.Context(), state, sessions, q, false)
	if err != nil || res.FenceOutcome != wire.SnapshotAbandoned {
		t.Fatal("abandon of missing clone", res, err)
	}
	q.Action, q.AbandonAction = "clone", ""
	if _, err := ApplyWorkspaceSnapshot(t.Context(), state, sessions, q, false); !errors.Is(err, api.ErrConflict) {
		t.Fatal("late clone admitted", err)
	}
	if _, err := os.Stat(filepath.Join(sessions.Name(), "new")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("fence created workspace", err)
	}
}
