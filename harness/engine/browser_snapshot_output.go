package engine

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/lamp-agent/lampos/harness/artifacts"
)

// browserSnapshotPreview keeps whole ref records for large AX snapshots. The
// artifact contains the unchanged snapshot, including the full AX tree.
func browserSnapshotPreview(raw json.RawMessage, artifact artifacts.Reference, limit int) json.RawMessage {
	var snapshot struct {
		Nodes    []json.RawMessage          `json:"nodes"`
		Elements map[string]json.RawMessage `json:"elements"`
		Viewport json.RawMessage            `json:"viewport"`
	}
	if json.Unmarshal(raw, &snapshot) != nil || len(snapshot.Elements) == 0 || len(snapshot.Viewport) == 0 {
		return nil
	}
	type refRecord struct {
		id   string
		body json.RawMessage
	}
	refs := make([]refRecord, 0, len(snapshot.Elements))
	for i := 1; i <= len(snapshot.Elements); i++ {
		id := fmt.Sprintf("@e%d", i)
		value, ok := snapshot.Elements[id]
		if !ok {
			return nil
		}
		refs = append(refs, refRecord{id, value})
	}
	encode := func(n int) json.RawMessage {
		preview := struct {
			Status          string                     `json:"status"`
			ArtifactURI     string                     `json:"artifact_uri"`
			Bytes           int64                      `json:"size_bytes"`
			Viewport        json.RawMessage            `json:"viewport"`
			Elements        map[string]json.RawMessage `json:"elements"`
			OmittedElements int                        `json:"omitted_elements"`
			OmittedNodes    int                        `json:"omitted_nodes"`
		}{"ARTIFACT", artifact.URI, artifact.Size, snapshot.Viewport, make(map[string]json.RawMessage, n), len(refs) - n, len(snapshot.Nodes)}
		for _, ref := range refs[:n] {
			preview.Elements[ref.id] = ref.body
		}
		out, _ := json.Marshal(preview)
		return out
	}
	// Each additional complete record adds bytes even when the omitted count
	// loses a digit. Keep the largest numbered prefix that fits.
	n := sort.Search(len(refs)+1, func(n int) bool { return len(encode(n)) > limit }) - 1
	if n < 1 {
		return nil
	}
	return encode(n)
}
