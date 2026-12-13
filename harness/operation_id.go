package harness

import "github.com/lamp-agent/lampos/api"

// OperationID preserves the public harness helper for existing callers.
// The wire-independent derivation is also used by receipt readers.
func OperationID(parts ...string) string {
	return api.OperationID(parts...)
}

// RunEventID addresses the event at a zero-based index in a committed step.
func RunEventID(run string, step, index int) string {
	return api.RunEventID(run, step, index)
}
