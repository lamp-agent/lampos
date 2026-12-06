// Package gaia loads an authorized offline GAIA JSONL split. Only question
// inputs and the associated file are passed across the episode boundary.
package gaia

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

//go:embed testdata/*
var samples embed.FS

// Turn stages the file inside a new owner-scoped model session. Synthetic is
// true only for the built-in sample, never for a mounted dataset.
type Turn func(ctx context.Context, req eval.EpisodeRequest, question, fileName string, contents []byte, synthetic bool) (eval.EpisodeResult, error)

type Suite struct {
	dir   string
	turn  Turn
	mu    sync.RWMutex
	split datasetSplit
	rows  map[string]input
}

func New(datasetDir string, turn Turn) *Suite { return &Suite{dir: datasetDir, turn: turn} }

type input struct {
	Question string `json:"question"`
	Name     string `json:"file_name,omitempty"`
	SHA256   string `json:"file_sha256,omitempty"`
}

func openRegular(root *os.Root, name string) (*os.File, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%w: expected a regular GAIA file", api.ErrInvalid)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(info, opened) {
		f.Close()
		return nil, fmt.Errorf("%w: GAIA file changed while opening", api.ErrConflict)
	}
	return f, nil
}

type datasetSplit struct{ dir, sub string }

func (s datasetSplit) open(name string) (*os.File, error) {
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openRegular(root, filepath.Join(s.sub, name))
}

func metadata(dir string) (io.ReadCloser, datasetSplit, error) {
	if dir == "" {
		f, err := samples.Open("testdata/metadata.jsonl")
		return f, datasetSplit{}, err
	}
	for _, sub := range []string{"", "2023/validation", "validation"} {
		split := datasetSplit{dir, filepath.FromSlash(sub)}
		f, err := split.open("metadata.jsonl")
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		return f, split, err
	}
	return nil, datasetSplit{}, fmt.Errorf("%w: GAIA metadata.jsonl missing; export a Parquet-only split to JSONL with the official column names", fs.ErrNotExist)
}

func validAttachment(name string) bool {
	if name == "" {
		return true
	}
	// Official attachment names usually start with task_id; some splits
	// instead use descriptive names. Only a single regular sibling can be read.
	return fs.ValidPath(name) && filepath.IsLocal(name) && !strings.ContainsAny(name, "/\\:\x00\r\n") && !strings.HasPrefix(name, ".") && !strings.HasSuffix(name, ".") && name == strings.TrimSpace(name) && !strings.HasPrefix(strings.ToLower(name), "metadata.")
}

func (s *Suite) Load(ctx context.Context, dir string) ([]eval.Case, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.dir != "" {
		if dir != "" && filepath.Clean(dir) != filepath.Clean(s.dir) {
			return nil, fmt.Errorf("%w: conflicting GAIA directories", api.ErrInvalid)
		}
		dir = s.dir
	}
	f, split, err := metadata(dir)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rows := map[string]input{}
	var cases []eval.Case
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 65536), 2<<20)
	for line := 1; scan.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var r struct {
			ID       string      `json:"task_id"`
			Question string      `json:"Question"`
			Level    json.Number `json:"Level"`
			Answer   string      `json:"Final answer"`
			Name     string      `json:"file_name"`
			Path     string      `json:"file_path"`
		}
		if len(strings.TrimSpace(scan.Text())) == 0 {
			continue
		}
		if err := json.Unmarshal(scan.Bytes(), &r); err != nil {
			return nil, fmt.Errorf("%w: malformed GAIA row %d", api.ErrInvalid, line)
		}
		level, err := r.Level.Int64()
		if err != nil || level < 1 || level > 3 || strings.TrimSpace(r.ID) == "" || strings.TrimSpace(r.Question) == "" || !validAttachment(r.Name) || (r.Path != "" && (r.Name == "" || !fs.ValidPath(r.Path) || strings.ContainsAny(r.Path, "\\:") || filepath.Base(r.Path) != r.Name)) {
			return nil, fmt.Errorf("%w: invalid GAIA row %d", api.ErrInvalid, line)
		}
		if a := strings.TrimSpace(r.Answer); a == "" || a == "?" {
			return nil, fmt.Errorf("%w: GAIA row %d has no public answer; use the validation split for scoring", api.ErrInvalid, line)
		}
		if _, exists := rows[r.ID]; exists {
			return nil, fmt.Errorf("%w: duplicate GAIA task at row %d", api.ErrConflict, line)
		}
		digest, err := copyAttachment(split, r.Name, io.Discard)
		if err != nil {
			return nil, fmt.Errorf("GAIA row %d attachment: %w", line, err)
		}
		in := input{Question: r.Question, Name: r.Name, SHA256: digest}
		rows[r.ID] = in
		data, _ := json.Marshal(in)
		gold, _ := json.Marshal(r.Answer)
		cases = append(cases, eval.Case{ID: r.ID, Revision: 1, Category: fmt.Sprintf("gaia_level_%d", level), Grader: "gaia", Input: data, Expected: gold})
	}
	if err := scan.Err(); err != nil {
		return nil, err
	}
	if len(cases) == 0 {
		return nil, fmt.Errorf("%w: empty GAIA split", api.ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows != nil && s.split != split {
		return nil, fmt.Errorf("%w: each GAIA suite instance is bound to one split", api.ErrConflict)
	}
	s.split, s.rows = split, rows
	return cases, nil
}

// Hash and stage the same byte stream. Loading hashes without buffering,
// while a trial retains only the bytes it verified for the model session.
func copyAttachment(split datasetSplit, name string, dst io.Writer) (string, error) {
	if name == "" {
		return "", nil
	}
	var f io.ReadCloser
	var err error
	if split.dir == "" {
		f, err = samples.Open("testdata/" + name)
	} else {
		f, err = split.open(name)
	}
	if err != nil {
		return "", err
	}
	defer f.Close()
	// The artifact API takes a byte slice. Bound each concurrent trial's
	// buffer, including files which grow after open.
	const maxBytes = 64 << 20
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(h, dst), io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", err
	}
	if n > maxBytes {
		return "", fmt.Errorf("%w: GAIA attachment exceeds 64 MiB", api.ErrInvalid)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Suite) RunEpisode(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if err := ctx.Err(); err != nil {
		return eval.EpisodeResult{}, err
	}
	s.mu.RLock()
	split := s.split
	in, ok := s.rows[r.CaseID]
	s.mu.RUnlock()
	var given input
	if !ok || json.Unmarshal(r.Input, &given) != nil || given != in || s.turn == nil {
		return eval.EpisodeResult{}, fmt.Errorf("%w: unknown or altered GAIA episode", api.ErrInvalid)
	}
	var contents bytes.Buffer
	digest, err := copyAttachment(split, in.Name, &contents)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	if digest != in.SHA256 {
		return eval.EpisodeResult{}, fmt.Errorf("%w: GAIA attachment content changed after loading", api.ErrConflict)
	}
	r.Input, _ = json.Marshal(in)
	return s.turn(ctx, r, in.Question, in.Name, contents.Bytes(), split.dir == "")
}
