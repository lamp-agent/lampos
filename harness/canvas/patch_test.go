package canvas

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/canvas"
)

func str(s string) *string { return &s }
func TestCanvasThreeWayHunkMerge(t *testing.T) {
	lines := make([]string, 20)
	for i := range lines {
		lines[i] = fmt.Sprintf("line %02d", i+1)
	}
	base := wire.Document{ID: "doc", Kind: "markdown", Content: strings.Join(lines, "\n"), CurrentRevision: 1}
	lines[1] = "human edit\nnew paragraph"
	current := base
	current.Content = strings.Join(lines, "\n")
	current.CurrentRevision = 2
	body, err := Patch(base, current, []wire.Operation{{StartLine: 18, EndLine: 18, Replacement: str("new agent text")}})
	if err != nil || !strings.Contains(body, "human edit\nnew paragraph") || !strings.Contains(body, "line 17\nnew agent text\nline 19") {
		t.Fatal(body, err)
	}
	base.Content, base.CurrentRevision = body, 3
	current.Content = strings.Replace(body, "line 10", "human actual", 1)
	current.CurrentRevision = 4
	input := []wire.Operation{{OldStr: str("line 10"), NewStr: str("new agent")}}
	_, err = Patch(base, current, input)
	var c *wire.Conflict
	if !errors.As(err, &c) || c.CurrentRevision != 4 || !strings.Contains(strings.Join(c.Lines, "\n"), "human actual") {
		t.Fatal(err, c)
	}
	input[0].OldStr = str("human actual")
	body, err = Patch(current, current, input)
	if err != nil || !strings.Contains(body, "new agent") {
		t.Fatal(body, err)
	}
}

func TestCanvasAmbiguityAndSelection(t *testing.T) {
	b := wire.Document{ID: "id", Content: "a\nb\nb\nz", CurrentRevision: 1}
	current := b
	current.Content = "a\nb\nz"
	current.CurrentRevision = 2
	for _, op := range []wire.Operation{{OldStr: str("b"), NewStr: str("x")}, {StartLine: 3, EndLine: 3, Replacement: str("x")}} {
		if _, err := Patch(b, current, []wire.Operation{op}); !errors.Is(err, api.ErrConflict) {
			t.Fatal(op, err)
		}
	}
	_, err := Patch(b, b, []wire.Operation{{StartLine: 2, EndLine: 3, Replacement: str("x")}, {StartLine: 2, EndLine: 3, Replacement: str("y")}})
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
	context, err := SelectionContext(b, wire.Selection{CanvasID: "id", BaseRevision: 1, StartLine: 2, EndLine: 3, SelectedText: "b\nb"})
	if err != nil || !strings.Contains(context, "2 | b") {
		t.Fatal(context, err)
	}
	_, err = SelectionContext(b, wire.Selection{CanvasID: "id", BaseRevision: 1, StartLine: 2, EndLine: 3, SelectedText: "forged"})
	if !errors.Is(err, api.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestCanvasDelimitersAndUnicode(t *testing.T) {
	for _, tc := range []struct {
		base, latest string
		op           wire.Operation
		want         string
	}{
		{"one\ntwo", "one\nchanged", wire.Operation{OldStr: str("one\n"), NewStr: str("hello\n")}, "hello\nchanged"},
		{"one\ntwo", "one\ntwo", wire.Operation{StartLine: 2, EndLine: 2, Replacement: str("")}, "one"},
		{"one\ntwo\nthree", "one\ntwo\nthree", wire.Operation{StartLine: 2, EndLine: 2, Replacement: str("")}, "one\nthree"},
		{"é🌍", "é🌍", wire.Operation{OldStr: str("🌍"), NewStr: str("世界")}, "é世界"},
	} {
		got, err := Patch(wire.Document{Content: tc.base}, wire.Document{Content: tc.latest}, []wire.Operation{tc.op})
		if err != nil || got != tc.want {
			t.Fatal(got, tc.want, err)
		}
	}
}

func TestCanvasAnchoredPatchAfterHumanEOFEdit(t *testing.T) {
	base := wire.Document{Content: "header\nlast\n", CurrentRevision: 1}
	current := wire.Document{Content: "header\nlast", CurrentRevision: 2}
	// The last line text is unchanged. The human removed only its final LF.
	// Include an earlier valid hunk to verify conflicts reject the entire batch.
	hunks := []wire.Operation{
		{OldStr: str("header"), NewStr: str("first")},
		{OldStr: str("last\n"), NewStr: str("changed\n")},
	}
	got, err := Patch(base, current, hunks)
	var conflict *wire.Conflict
	if got != "" || !errors.As(err, &conflict) || conflict.CurrentRevision != 2 || strings.Join(conflict.Lines, "\n") != current.Content {
		t.Fatalf("missing final LF must preserve the human revision and return fresh lines: %q, %v, %+v", got, err, conflict)
	}
	hunks[1] = wire.Operation{OldStr: str("last"), NewStr: str("changed")}
	got, err = Patch(base, current, hunks)
	if err != nil || got != "first\nchanged" {
		t.Fatalf("independent text edits must preserve the removed EOF delimiter: %q, %v", got, err)
	}
}

func TestHumanSaveHunksReconstructEachRevision(t *testing.T) {
	samples := []string{"", "\n", "\n\n", "a", "a\n", "a\n\n", "a\nb", "a\n\nb", "\na", "\n\na", "b\nb", "\na\nb", "a\nb\n", "久🌎"}
	for _, before := range samples {
		for _, after := range samples {
			if before == after {
				continue
			}
			doc := wire.Document{Content: before}
			hunks := SavedHunks(before, after)
			got, err := Patch(doc, doc, hunks)
			if err != nil || got != after {
				t.Fatalf("%q to %q via %+v: got %q, %v", before, after, hunks, got, err)
			}
		}
	}
}
