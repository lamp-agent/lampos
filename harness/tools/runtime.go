package tools

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

// RuntimeTool includes immutable package provenance for durable dispatch.
// A manifest can only contribute a remote binding, never a kernel capability.
type RuntimeTool struct {
	Package, Version string
	extension.Tool
}

// RuntimeDigest omits unrelated non-tool contributions and orders bindings by
// name. Only the fingerprint, never headers or scripts, goes into a checkpoint.
func RuntimeDigest(bindings []RuntimeTool) (string, error) {
	if len(bindings) == 0 {
		return "", nil
	}
	if len(bindings) > 256 {
		return "", api.ErrInvalid
	}
	bindings = slices.Clone(bindings)
	slices.SortFunc(bindings, func(a, b RuntimeTool) int { return strings.Compare(a.Name, b.Name) })
	for i, t := range bindings {
		if ReservedName(t.Name) || (i > 0 && bindings[i-1].Name == t.Name) || t.Package == "" || t.Version == "" || api.ValidateRemoteToolSpec(t.RemoteToolSpec) != nil {
			return "", api.ErrInvalid
		}
	}
	data, err := json.Marshal(bindings)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}
