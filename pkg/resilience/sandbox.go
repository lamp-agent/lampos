package resilience

import (
	"context"
	"io/fs"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
)

type SandboxOperation struct {
	Op   string `json:"op"`
	File string `json:"file,omitempty"`
	Text string `json:"text,omitempty"`
}

type SandboxResult struct {
	Op    string   `json:"op"`
	File  string   `json:"file,omitempty"`
	Text  string   `json:"text,omitempty"`
	Files []string `json:"files,omitempty"`
}

// RunSandbox executes a bounded scratch-file job in a fresh, in-memory
// workspace. Only these typed operations can touch it. The worker owns no
// host handles, process launcher, disk image, route or device credentials.
func RunSandbox(ctx context.Context, owner api.Scope, ops []SandboxOperation) ([]SandboxResult, error) {
	c, ok := traffic.FromContext(ctx)
	if !ok || c.Class != traffic.DrillShadow || c.TenantID != owner.TenantID || c.UserID != owner.UserID || c.Validate() != nil {
		return nil, api.ErrForbidden
	}
	if len(ops) == 0 || len(ops) > 32 {
		return nil, api.ErrInvalid
	}
	if err := chaos.CheckFor(ctx, owner.TenantID, owner.UserID, chaos.SandboxWakeFail); err != nil {
		return nil, err
	}
	files := make(map[string]string)
	results := make([]SandboxResult, 0, len(ops))
	written, returned := 0, 0
	for _, op := range ops {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out := SandboxResult{Op: op.Op, File: op.File}
		if op.Op != "list" && (op.File == "" || len(op.File) > 128 || !fs.ValidPath(op.File) || op.File == "." || strings.ContainsAny(op.File, `/\:`) || strings.ContainsAny(op.File, "\x00\r\n")) {
			return nil, api.ErrInvalid
		}
		switch op.Op {
		case "write":
			if !utf8.ValidString(op.Text) || len(op.Text) > 8<<10 {
				return nil, api.ErrInvalid
			}
			written += len(op.Text)
			if written > 24<<10 {
				return nil, api.ErrInvalid
			}
			files[op.File] = op.Text
		case "read":
			if op.Text != "" {
				return nil, api.ErrInvalid
			}
			var found bool
			out.Text, found = files[op.File]
			if !found {
				return nil, fs.ErrNotExist
			}
			returned += len(out.Text)
		case "list":
			if op.Text != "" || op.File != "" {
				return nil, api.ErrInvalid
			}
			for name := range files {
				out.Files = append(out.Files, name)
				returned += len(name)
			}
			sort.Strings(out.Files)
		default:
			return nil, api.ErrInvalid
		}
		if returned > 32<<10 {
			return nil, api.ErrInvalid
		}
		results = append(results, out)
	}
	return results, nil
}
