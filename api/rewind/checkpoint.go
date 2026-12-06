// Package rewind defines owner-scoped conversation and workspace history.
package rewind

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
)

type CheckpointStore interface {
	SaveCheckpoint(ctx context.Context, owner api.Scope, checkpoint Checkpoint) error
	Checkpoints(ctx context.Context, owner api.Scope, sessionID string, before uint64, limit int) ([]Checkpoint, error)
	ResolveCheckpoint(ctx context.Context, owner api.Scope, sessionID string, seq uint64, checkpointID string) (Checkpoint, error)
}

type Checkpoint struct {
	ID                string    `json:"id"`
	SessionID         string    `json:"session_id"`
	SeqNo             uint64    `json:"seq_no"`
	RunID             string    `json:"run_id,omitempty"`
	StepNo            uint64    `json:"step_no"`
	TargetKind        string    `json:"target_kind"`
	TargetID          string    `json:"target_id"`
	Kind              string    `json:"kind"`
	ManifestDigest    string    `json:"manifest_digest"`
	FilesChangedCount int       `json:"files_changed_count"`
	LinesAdded        int       `json:"lines_added"`
	LinesDeleted      int       `json:"lines_deleted"`
	AddedPaths        []string  `json:"added_paths,omitempty"`
	ModifiedPaths     []string  `json:"modified_paths,omitempty"`
	DeletedPaths      []string  `json:"deleted_paths,omitempty"`
	Warnings          []string  `json:"warnings,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
}
