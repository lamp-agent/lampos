package store

import (
	"bytes"
	"encoding/json"

	"github.com/lamp-agent/lampos/api"
)

// MaxRunCheckpointVersion is the highest general-purpose schema. The
// claim filter prevents a mixed fleet from repeatedly leasing and releasing
// future work or penalizing it as a crash. Absent versions are legacy v0.
// The v2 exception is scoped to restricted event batches only.
const MaxRunCheckpointVersion = 1

func futureCheckpoint(raw json.RawMessage, origin string, input json.RawMessage) bool {
	if !bytes.Contains(raw, []byte(`"checkpoint_version"`)) {
		return false
	}
	var header struct {
		Version uint64 `json:"checkpoint_version"`
	}
	if json.Unmarshal(raw, &header) != nil || header.Version <= MaxRunCheckpointVersion {
		return false
	}
	var run struct {
		AnalysisOnly bool `json:"analysis_only"`
	}
	return header.Version != api.BriefingCheckpointVersion || origin != OriginProactiveEventBatch ||
		json.Unmarshal(input, &run) != nil || !run.AnalysisOnly
}

// Cancellation and quarantine can bypass the model driver. Strip short-lived
// replay state in the same transition, retaining every other diagnostic field.
func clearReplayState(raw json.RawMessage) json.RawMessage {
	if !bytes.Contains(raw, []byte(`"opaque_reasoning"`)) {
		return raw
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields["opaque_reasoning"] == nil {
		return raw
	}
	delete(fields, "opaque_reasoning")
	cleaned, err := json.Marshal(fields)
	if err != nil {
		return raw
	}
	return cleaned
}

const pgClearReplay = `CASE WHEN jsonb_typeof(checkpoint)='object' THEN checkpoint - 'opaque_reasoning' ELSE checkpoint END`
