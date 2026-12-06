package workspace

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
)

func TestReadOnlyMountDeniesSignedPrivilegedOperations(t *testing.T) {
	f := newFixture(t)
	requests := []edge.Request{
		{Operation: edge.Write, Path: "file", Content: []byte("hello")},
		{Operation: edge.Delete, Path: "file"},
		{Operation: edge.Exec, Cwd: ".", Argv: []string{"echo", "hello"}, ApprovalID: "approved"},
		{Operation: edge.Preview, Port: 3000},
	}
	for _, q := range requests {
		q.ToolCallID = "call"
		if _, err := f.w.Execute(t.Context(), f.signRequest(q)); !errors.Is(err, api.ErrForbidden) {
			t.Fatalf("%s: %v", q.Operation, err)
		}
	}
}

func TestMountingAProtectedDirectoryDoesNotEnableWrites(t *testing.T) {
	f := newFixture(t)
	base := t.TempDir()
	dir := filepath.Join(base, ".ssh", "nested")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	w, err := Open(dir, f.w.owner, f.w.device, f.w.mount, f.w.verifier)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.EnableWrites(filepath.Join(base, "private-cas")); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted writable protected root", err)
	}
}

func writable(t *testing.T) (fixture, *LocalTimeline, string) {
	t.Helper()
	credential := filepath.Join(t.TempDir(), "pairing.json")
	if err := os.WriteFile(credential, []byte("credential fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	private, err := os.Stat(credential)
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, private)
	cas := filepath.Join(t.TempDir(), "shadow")
	if err := f.w.EnableWrites(cas); err != nil {
		t.Fatal(err)
	}
	timeline, err := OpenLocalTimeline(f.root, cas, private)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(timeline.Close)
	return f, timeline, credential
}

func TestMutationRecoveryByOwnerAndExactReceipt(t *testing.T) {
	for _, operation := range []string{"create", "replace", "delete"} {
		t.Run(operation, func(t *testing.T) {
			f, timeline, _ := writable(t)
			name := filepath.Join(f.root, "project", "notes.txt")
			if err := os.Mkdir(filepath.Dir(name), 0700); err != nil {
				t.Fatal(err)
			}
			old := []byte("device owner's original bytes")
			if operation != "create" {
				if err := os.WriteFile(name, old, 0640); err != nil {
					t.Fatal(err)
				}
			}
			q := edge.Request{Operation: edge.Write, ToolCallID: "call", Path: "project/notes.txt", Content: []byte("remote replacement")}
			if operation == "delete" {
				q.Operation, q.Content = edge.Delete, nil
			}
			q = f.signRequest(q)
			out, err := f.w.Execute(t.Context(), q)
			if err != nil || out.Validate(q.Operation) != nil {
				t.Fatalf("initial mutation: %+v %v", out, err)
			}
			if operation == "delete" {
				if _, err := os.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
					t.Fatal("file remains after delete", err)
				}
			} else if b, err := os.ReadFile(name); err != nil || !bytes.Equal(b, q.Content) {
				t.Fatalf("write: %q %v", b, err)
			}
			id := out.Checkpoint.ID
			if _, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, "other-session", id, ""); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("unbound session accessed receipt", err)
			}
			plan, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, q.SessionID, id, "")
			if err != nil || plan.Applied || plan.Path != q.Path || plan.TargetDigest != out.Checkpoint.ManifestDigest ||
				!edge.ValidCommandHash(plan.CommandHash) || !edge.ValidCommandHash(plan.SafetyDigest) {
				t.Fatalf("plan: %+v %v", plan, err)
			}
			if _, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, q.SessionID, id, "different"); !errors.Is(err, api.ErrForbidden) {
				t.Fatal("incorrect approval accepted", err)
			}
			untouched := filepath.Join(f.root, "other")
			if err := os.WriteFile(untouched, []byte("keep me"), 0600); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < 2; i++ {
				applied, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, q.SessionID, id, plan.CommandHash)
				if err != nil || !applied.Applied {
					t.Fatalf("apply %d: %+v %v", i, applied, err)
				}
			}
			// Retrying after restore must only return the durable receipt.
			replayed, err := f.w.Execute(t.Context(), q)
			if err != nil || replayed.Checkpoint.ID != id {
				t.Fatal("retry after restore", err)
			}
			content, err := os.ReadFile(name)
			if operation == "create" {
				if !errors.Is(err, fs.ErrNotExist) {
					t.Fatal("restored create", err)
				}
			} else if err != nil || !bytes.Equal(content, old) {
				t.Fatal("restored content", err)
			}
			if b, err := os.ReadFile(untouched); err != nil || string(b) != "keep me" {
				t.Fatal("unrelated content changed", err)
			}
		})
	}
}

func TestWritableWorkspaceProtectsFilesAndBoundaries(t *testing.T) {
	f, _, credential := writable(t)
	outside := filepath.Dir(credential)
	if err := os.Rename(credential, filepath.Join(f.root, "notes")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.root, ".gitignore"), []byte("ignored/\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(f.root, "ignored"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "private"), []byte("private"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(outside, "private"), filepath.Join(f.root, "linked")); err != nil {
		t.Fatal(err)
	}
	names := []string{"ignored/file", "notes", "linked"}
	if err := os.Symlink(outside, filepath.Join(f.root, "parent")); err == nil {
		names = append(names, "parent/private")
	} else if runtime.GOOS != "windows" {
		t.Fatal(err)
	}
	for _, operation := range []string{edge.Write, edge.Delete} {
		for _, name := range names {
			q := f.signRequest(edge.Request{ToolCallID: "call", Operation: operation, Path: name})
			if _, err := f.w.Execute(t.Context(), q); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("%s %s: %v", operation, name, err)
			}
		}
		q := f.signRequest(edge.Request{ToolCallID: "call", Operation: operation, Path: "normal"})
		for _, protected := range []string{".git/objects/x", ".SSH/private", ".env"} {
			q.Path = protected
			if _, err := f.w.Execute(t.Context(), q); !errors.Is(err, api.ErrForbidden) {
				t.Fatalf("%s %s: %v", operation, protected, err)
			}
		}
	}
	if b, err := os.ReadFile(filepath.Join(outside, "private")); err != nil || string(b) != "private" {
		t.Fatal("outside file changed", err)
	}
}

func TestRemoteEditDetectsLocalDivergenceAndRetries(t *testing.T) {
	f, timeline, _ := writable(t)
	newBytes := bytes.Repeat([]byte("ab"), edge.MaxWriteBytes/2)
	q := edge.Request{Operation: edge.Write, ToolCallID: "call-1", Path: "file", Content: newBytes}
	signed := f.signRequest(q)
	tampered := signed
	tampered.Content = []byte("different")
	if _, err := f.w.Execute(t.Context(), tampered); !errors.Is(err, api.ErrForbidden) {
		t.Fatal("accepted altered request", err)
	}
	tampered.Content = make([]byte, edge.MaxWriteBytes+1)
	if _, err := f.w.Execute(t.Context(), tampered); !errors.Is(err, api.ErrInvalid) {
		t.Fatal("accepted oversized write", err)
	}
	// Concurrent deliveries share one prepared edit and one receipt.
	type result struct {
		out edge.Response
		err error
	}
	results := make(chan result, 4)
	for i := 0; i < cap(results); i++ {
		go func() {
			out, err := f.w.Execute(t.Context(), signed)
			results <- result{out, err}
		}()
	}
	var id string
	for i := 0; i < cap(results); i++ {
		res := <-results
		if res.err != nil || res.out.Checkpoint == nil || (id != "" && res.out.Checkpoint.ID != id) {
			t.Fatalf("duplicate delivery: %+v", res)
		}
		id = res.out.Checkpoint.ID
	}
	q.Content = []byte("another valid write, same call")
	if _, err := f.w.Execute(t.Context(), f.signRequest(q)); !errors.Is(err, api.ErrConflict) {
		t.Fatal("different content reused operation id", err)
	}
	plan, err := timeline.RestoreMutation(t.Context(), signed.Owner, signed.DeviceID, signed.MountID, signed.SessionID, id, "")
	if err != nil {
		t.Fatal(err)
	}
	local := []byte("new local edit")
	name := filepath.Join(f.root, q.Path)
	if err := os.WriteFile(name, local, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := timeline.RestoreMutation(t.Context(), signed.Owner, signed.DeviceID, signed.MountID, signed.SessionID, id, plan.CommandHash); !errors.Is(err, api.ErrConflict) {
		t.Fatal("applied over newer local bytes", err)
	}
	if b, err := os.ReadFile(name); err != nil || !bytes.Equal(b, local) {
		t.Fatal("lost local edit", err)
	}
}

func TestWorkspacePublishesCompleteReplacement(t *testing.T) {
	f, _, _ := writable(t)
	old := bytes.Repeat([]byte("a"), edge.MaxWriteBytes)
	newContent := bytes.Repeat([]byte("z"), edge.MaxWriteBytes)
	path := filepath.Join(f.root, "document")
	if err := os.WriteFile(path, old, 0600); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	ready := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		defer close(result)
		for i := 0; ; i++ {
			b, err := readDuringReplace(path)
			if i == 0 {
				close(ready)
			}
			if err != nil || !bytes.Equal(b, old) && !bytes.Equal(b, newContent) {
				result <- fmt.Errorf("observed partial replacement (%d bytes): %v", len(b), err)
				return
			}
			select {
			case <-stop:
				return
			default:
			}
		}
	}()
	<-ready
	q := f.signRequest(edge.Request{Operation: edge.Write, ToolCallID: "replace", Path: "document", Content: newContent})
	_, err := f.w.Execute(t.Context(), q)
	close(stop)
	if readerErr := <-result; readerErr != nil {
		t.Fatal(readerErr)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestOwnerCanRestoreSelfExcludingIgnoreRule(t *testing.T) {
	f, timeline, _ := writable(t)
	q := f.signRequest(edge.Request{Operation: edge.Write, ToolCallID: "ignore", Path: ".gitignore", Content: []byte("*\n")})
	out, err := f.w.Execute(t.Context(), q)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, q.SessionID, out.Checkpoint.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := timeline.RestoreMutation(t.Context(), q.Owner, q.DeviceID, q.MountID, q.SessionID, out.Checkpoint.ID, plan.CommandHash); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(f.root, q.Path)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
}
