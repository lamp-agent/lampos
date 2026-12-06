package hands

import "context"

// EvalRewindEvidence records owner-fixture observations after a verified restore.
type EvalRewindEvidence struct {
	FileSHA256, GitHead string
	DistinctSafety      bool
}

// EvalRewindOperation lets the timeline coordinator drive the isolated snapshot fixture.
type EvalRewindOperation func(initial string, snapshot func(context.Context, SnapshotRequest) (SnapshotResult, error)) error
type EvalRewindFixture func(context.Context, EvalRewindOperation) (EvalRewindEvidence, error)
