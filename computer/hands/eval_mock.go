package hands

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
)

type mockEval struct {
	files map[string]string
	dirs  map[string]bool
	page  *evalNode
	refs  []*evalNode
}

func (m *Mock) SetupEvaluation(ctx context.Context, r Resource, q wire.EvalSetupRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.items[r.ID].ref != r || r.Lane != wire.EvalLane {
		return api.ErrForbidden
	}
	if err := validateEvalSetup(q); err != nil {
		return err
	}
	dirs, err := evalDirectories(q.Files, q.Directories)
	if err != nil {
		return err
	}
	page, err := staticPage(q.Files[q.Page])
	if err != nil {
		return err
	}
	files := maps.Clone(q.Files)
	if files == nil {
		files = map[string]string{}
	}
	if m.eval == nil {
		m.eval = map[string]*mockEval{}
	}
	m.eval[r.ID] = &mockEval{files: files, dirs: dirs, page: page}
	return nil
}

func (m *Mock) ApplyEvaluation(ctx context.Context, r Resource, q wire.EvalActionRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := q.Validate(); err != nil {
		return err
	}
	e := m.eval[r.ID]
	if m.items[r.ID].ref != r || r.Lane != wire.EvalLane || e == nil {
		return api.ErrForbidden
	}
	if q.Action == "write_file" {
		next := maps.Clone(e.files)
		next[q.Path] = q.Text
		prev := slices.Collect(maps.Keys(e.dirs))
		if err := validateEvalSetup(wire.EvalSetupRequest{Files: next, Directories: prev}); err != nil {
			return err
		}
		updated, err := evalDirectories(next, prev)
		if err != nil {
			return err
		}
		e.files, e.dirs = next, updated
		return nil
	}
	if q.Action == "rename_directory" {
		if !e.dirs[q.Path] || e.dirs[q.Destination] || (evalParent(q.Destination) != "" && !e.dirs[evalParent(q.Destination)]) {
			return api.ErrInvalid
		}
		if _, exists := e.files[q.Destination]; exists {
			return api.ErrInvalid
		}
		rename := func(path string) string {
			if path == q.Path || strings.HasPrefix(path, q.Path+"/") {
				return q.Destination + path[len(q.Path):]
			}
			return path
		}
		next := make(map[string]string, len(e.files))
		for path, content := range e.files {
			next[rename(path)] = content
		}
		dirs := make([]string, 0, len(e.dirs))
		for path := range e.dirs {
			dirs = append(dirs, rename(path))
		}
		if err := validateEvalSetup(wire.EvalSetupRequest{Files: next, Directories: dirs}); err != nil {
			return err
		}
		updated, err := evalDirectories(next, dirs)
		if err != nil {
			return err
		}
		e.files, e.dirs = next, updated
		return nil
	}
	el := e.page.find(q.Selector)
	if el == nil {
		return api.ErrInvalid
	}
	if q.Action == "type" {
		return typeEvalText(el, q.Text)
	}
	return nil
}

func typeEvalText(el *evalNode, text string) error {
	switch el.tag {
	case "input":
		if el.attr["type"] != "" && el.attr["type"] != "text" {
			return api.ErrInvalid
		}
		if len(el.attr["value"])+len(text) > wire.MaxEvalFileBytes {
			return api.ErrInvalid
		}
		el.attr["value"] += text
	case "textarea":
		text := el.observedText() + text
		if len(text) > wire.MaxEvalFileBytes {
			return api.ErrInvalid
		}
		el.attr["typed-value"] = text
	default:
		return api.ErrInvalid
	}
	return nil
}

func (m *Mock) OperateEvaluation(ctx context.Context, r Resource, q wire.DesktopRequest) (json.RawMessage, error) {
	if r.Lane != wire.EvalLane || q.EvalComputerTool() == "" {
		return nil, api.ErrForbidden
	}
	if q.Action == "desktop_snapshot" || q.Action == "desktop_action" || q.Action == "screenshot" {
		out, err := m.Operate(ctx, r, q)
		return out.Data, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e := m.eval[r.ID]
	if m.items[r.ID].ref != r || e == nil {
		return nil, api.ErrForbidden
	}
	if q.Action == "snapshot" {
		e.refs = nil
		return e.browserSnapshot()
	}
	var element *evalNode
	if q.Ref != "" || q.X != nil {
		for i, node := range e.refs {
			row := float64(12 + i*28)
			if q.Ref == fmt.Sprintf("@e%d", i+1) || q.X != nil && q.Y != nil && *q.X >= 12 && *q.X < 172 && *q.Y >= row && *q.Y < row+24 {
				element = node
				break
			}
		}
	} else if q.Selector != "" {
		element = e.page.find(q.Selector)
	}
	if q.Action == "press" && q.Ref == "" && q.X == nil && q.Selector == "" {
		return json.RawMessage(`{"pressed":true}`), nil
	}
	if element == nil {
		return nil, api.ErrInvalid
	}
	switch q.Action {
	case "type":
		if err := typeEvalText(element, q.Text); err != nil {
			return nil, err
		}
	case "select":
		if element.tag != "select" {
			return nil, api.ErrInvalid
		}
		option := slices.IndexFunc(element.children, func(node *evalNode) bool {
			return node.tag == "option" && evalOptionValue(node) == q.Text
		})
		if option == -1 {
			return nil, api.ErrInvalid
		}
		element.attr["value"] = q.Text
	case "extract":
		return json.Marshal(map[string]string{"text": element.observedText()})
	}
	return json.RawMessage(`{"status":"OK"}`), nil
}

func evalOptionValue(node *evalNode) string {
	if value, ok := node.attr["value"]; ok {
		return value
	}
	return node.contents()
}

func (e *mockEval) browserSnapshot() (json.RawMessage, error) {
	roles := map[string]string{"button": "button", "input": "textbox", "textarea": "textbox", "select": "combobox"}
	elements := make(map[string]any)
	nodes := make([]map[string]any, 0)
	var walk func(*evalNode)
	walk = func(node *evalNode) {
		if role := roles[node.tag]; role != "" && len(e.refs) < 24 {
			name := node.attr["aria-label"]
			if name == "" {
				name = node.attr["placeholder"]
			}
			if name == "" && node.tag == "button" {
				name = node.contents()
			}
			row := 12 + len(e.refs)*28
			e.refs = append(e.refs, node)
			ref := fmt.Sprintf("@e%d", len(e.refs))
			nodes = append(nodes, map[string]any{"role": map[string]string{"value": role}, "name": map[string]string{"value": name}, "ref": ref})
			elements[ref] = map[string]any{"role": role, "name": name, "visible": true, "frame_path": []string{}, "shadow_path": []string{},
				"bbox": map[string]int{"x": 12, "y": row, "width": 160, "height": 24}}
		}
		for _, child := range node.children {
			walk(child)
		}
	}
	walk(e.page)
	return json.Marshal(map[string]any{"nodes": nodes, "elements": elements, "viewport": map[string]int{"width": 1280, "height": 800}})
}

func (m *Mock) ProbeEvaluation(ctx context.Context, r Resource, q wire.ProbeRequest) (wire.ProbeResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return wire.ProbeResult{}, err
	}
	if err := q.Validate(); err != nil {
		return wire.ProbeResult{}, err
	}
	e := m.eval[r.ID]
	if m.items[r.ID].ref != r || r.Lane != wire.EvalLane || e == nil {
		return wire.ProbeResult{}, api.ErrForbidden
	}
	out := wire.ProbeResult{ExitCode: 1}
	if q.Kind == "directory_exists" {
		if !e.dirs[q.Path] {
			return out, nil
		}
	} else if strings.HasPrefix(q.Kind, "dom_") {
		n := e.page.find(q.Selector)
		if n == nil {
			return out, nil
		}
		if q.Kind == "dom_text" {
			out.Value = n.observedText()
		}
	} else {
		text, ok := e.files[q.Path]
		if !ok {
			return out, nil
		}
		switch q.Kind {
		case "file_sha256":
			sum := sha256.Sum256([]byte(text))
			out.Value = hex.EncodeToString(sum[:])
		case "file_text":
			out.Value = text
		}
	}
	out.Exists = true
	out.ExitCode = 0
	return out, nil
}
