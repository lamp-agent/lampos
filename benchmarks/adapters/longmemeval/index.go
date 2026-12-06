package longmemeval

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/eval"
)

const (
	maxRowBytes      = 64 << 20
	maxSplitBytes    = 32 << 30
	maxMetadataBytes = 64 << 20
)

func splitPath(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		entries, err := os.ReadDir(path)
		if err != nil {
			return "", err
		}
		var file string
		for _, entry := range entries {
			if !entry.Type().IsRegular() {
				continue
			}
			ext := strings.ToLower(filepath.Ext(entry.Name()))
			if ext != ".json" && ext != ".jsonl" {
				continue
			}
			if file != "" {
				return "", errors.New("LongMemEval directory contains multiple splits; pass the split filename")
			}
			file = entry.Name()
		}
		if file == "" {
			return "", errors.New("LongMemEval directory has no regular JSON or JSONL split")
		}
		path = filepath.Join(path, file)
	}
	return filepath.Abs(path)
}

func openSplit(path string) (*os.File, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > maxSplitBytes {
		return nil, errors.New("LongMemEval split must be a regular file up to 32 GiB")
	}
	return os.Open(path)
}

type budgetReader struct {
	ctx         context.Context
	src         io.Reader
	read, limit int64
}

func (b *budgetReader) Read(p []byte) (int, error) {
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if b.read >= b.limit {
		return 0, errors.New("LongMemEval row exceeds maximum size")
	}
	n, err := b.src.Read(p[:min(int64(len(p)), b.limit-b.read)])
	b.read += int64(n)
	return n, err
}

// Retain the opening whitespace in byte offsets. The decoder may prefetch,
// so reset the source read ceiling relative to its consumed input offset.
func (l Loader) visit(ctx context.Context, src io.Reader, maxRow int64, visit func(eval.Case, string, string, int64, []byte) error) error {
	b := &budgetReader{ctx: ctx, src: src, limit: maxRow + 1}
	r := bufio.NewReader(b)
	var leading int64
	for {
		p, err := r.Peek(1)
		if err != nil {
			return err
		}
		if !strings.ContainsRune(" \t\n\r", rune(p[0])) {
			break
		}
		if _, err := r.ReadByte(); err != nil {
			return err
		}
		leading++
	}
	p, _ := r.Peek(1)
	array := p[0] == '['
	d := json.NewDecoder(r)
	if array {
		if _, err := d.Token(); err != nil {
			return err
		}
	}
	seen := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.limit = leading + d.InputOffset() + maxRow + 1
		if array && !d.More() {
			break
		}
		var raw json.RawMessage
		err := d.Decode(&raw)
		if err == io.EOF && !array {
			break
		}
		if err != nil {
			return fmt.Errorf("read LongMemEval row %d: %w", len(seen)+1, err)
		}
		if int64(len(raw)) > maxRow || len(seen) >= 100000 {
			return errors.New("LongMemEval split exceeds row count or size limit")
		}
		var row record
		if err := json.Unmarshal(raw, &row); err != nil {
			return fmt.Errorf("decode LongMemEval row %d: %w", len(seen)+1, err)
		}
		c, err := l.convert(row)
		if err != nil {
			return fmt.Errorf("LongMemEval row %d: %w", len(seen)+1, err)
		}
		if seen[c.ID] {
			return errors.New("duplicate LongMemEval question ID")
		}
		seen[c.ID] = true
		offset := leading + d.InputOffset() - int64(len(raw))
		if err := visit(c, row.Question, row.Date, offset, raw); err != nil {
			return err
		}
	}
	if array {
		if _, err := d.Token(); err != nil {
			return err
		}
		if d.Decode(new(json.RawMessage)) != io.EOF {
			return errors.New("trailing LongMemEval data")
		}
	}
	if len(seen) == 0 {
		return errors.New("empty LongMemEval split")
	}
	return nil
}

type indexedRow struct {
	offset int64
	length int
	digest [32]byte
	marker [32]byte
}

// Suite retains metadata for a mounted split. Each trial reopens only its
// indexed row and checks the content captured at load time.
type Suite struct {
	loader Loader
	driver Driver
	mu     sync.RWMutex
	path   string
	rows   map[string]indexedRow
}

func New(runtime MemoryRuntime, useJudge bool) *Suite {
	return &Suite{loader: Loader{UseJudge: useJudge}, driver: Driver{Runtime: runtime}}
}

func (s *Suite) Load(ctx context.Context, path string) ([]eval.Case, error) {
	if path == "" {
		rows, err := s.loader.Load(ctx, "")
		if err == nil {
			s.mu.Lock()
			s.rows = nil
			s.path = ""
			s.mu.Unlock()
		}
		return rows, err
	}
	path, err := splitPath(path)
	if err != nil {
		return nil, err
	}
	f, err := openSplit(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	index := map[string]indexedRow{}
	var cases []eval.Case
	var metadata int
	err = s.loader.visit(ctx, f, maxRowBytes, func(c eval.Case, question, date string, offset int64, raw []byte) error {
		// The runner's portable dataset fingerprint covers the normalized
		// question and history plus its grading oracle. File paths, offsets
		// and presentation whitespace never enter the trial.
		hash := sha256.Sum256(c.Input)
		marker, err := json.Marshal(map[string]string{"question": question, "question_date": date, "history_sha256": fmt.Sprintf("%x", hash)})
		if err != nil {
			return err
		}
		metadata += len(c.ID) + len(marker) + len(c.Expected)
		if metadata > maxMetadataBytes {
			return errors.New("LongMemEval split grading metadata exceeds 64 MiB")
		}
		index[c.ID] = indexedRow{offset: offset, length: len(raw), digest: sha256.Sum256(raw), marker: sha256.Sum256(marker)}
		c.Input = marker
		cases = append(cases, c)
		return nil
	})
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.rows, s.path = index, path
	s.mu.Unlock()
	return cases, nil
}

func (s *Suite) RunEpisode(ctx context.Context, r eval.EpisodeRequest) (eval.EpisodeResult, error) {
	if err := ctx.Err(); err != nil {
		return eval.EpisodeResult{}, err
	}
	s.mu.RLock()
	path := s.path
	entry, ok := s.rows[r.CaseID]
	s.mu.RUnlock()
	if path == "" {
		return s.driver.RunEpisode(ctx, r)
	}
	if !ok || entry.marker != sha256.Sum256(r.Input) {
		return eval.EpisodeResult{}, errors.New("unknown LongMemEval history index")
	}
	f, err := openSplit(path)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	defer f.Close()
	raw := make([]byte, entry.length)
	if _, err := f.ReadAt(raw, entry.offset); err != nil {
		return eval.EpisodeResult{}, err
	}
	if entry.digest != sha256.Sum256(raw) {
		return eval.EpisodeResult{}, errors.New("LongMemEval row changed after indexing")
	}
	var data record
	if err := json.Unmarshal(raw, &data); err != nil {
		return eval.EpisodeResult{}, err
	}
	normalized, err := s.loader.convert(data)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	// Only the sanitized dialogue and question reach the answering runtime.
	r.Input = normalized.Input
	return s.driver.RunEpisode(ctx, r)
}
