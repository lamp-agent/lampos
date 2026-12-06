// Package replay records evaluation model responses at the provider contract.
package replay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/providers"
)

const (
	maxTape     = 128 << 20
	maxResponse = 4 << 20
	maxCalls    = 100000
	maxDeltas   = 32768
)

type entry struct {
	Method          string          `json:"method"`
	Request         string          `json:"request_sha256"`
	Response        json.RawMessage `json:"response"`
	validationError error
}
type diskTape struct {
	Version int                 `json:"version"`
	Lanes   map[string][]*entry `json:"lanes"`
}
type Cassette struct {
	mode, path     string
	mu             sync.Mutex
	tape           diskTape
	next           map[string]int
	count, bytes   int
	failed, closed bool
	mismatch       error
	secrets        []string
}

func Open(mode, directory string) (*Cassette, error) {
	if (mode != "record" && mode != "replay") || strings.TrimSpace(directory) == "" {
		return nil, errors.New("cassette requires record or replay and a directory")
	}
	c := &Cassette{mode: mode, path: filepath.Join(directory, "cassette.json"), tape: diskTape{Version: 1, Lanes: make(map[string][]*entry)}, next: make(map[string]int), secrets: configuredSecrets()}
	if mode == "record" {
		if _, err := os.Lstat(c.path); err == nil {
			return nil, errors.New("cassette already exists: choose a new recording directory")
		} else if !os.IsNotExist(err) {
			return nil, err
		}
		return c, os.MkdirAll(directory, 0700)
	}
	f, err := os.Open(c.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxTape {
		return nil, errors.New("invalid or oversized cassette file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxTape+1))
	if err != nil || len(raw) > maxTape {
		return nil, errors.New("failed to read bounded cassette")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var tape diskTape
	if d.Decode(&tape) != nil || d.Decode(&struct{}{}) != io.EOF || tape.Version != 1 || tape.Lanes == nil {
		return nil, errors.New("invalid cassette format")
	}
	for lane, entries := range tape.Lanes {
		if !digestValid(lane) || len(entries) == 0 || len(entries) > maxCalls-c.count {
			return nil, errors.New("invalid cassette lane")
		}
		c.count += len(entries)
		for _, v := range entries {
			if v == nil || !digestValid(v.Request) || len(v.Response) == 0 || len(v.Response) > maxResponse || validateResponse(v.Method, v.Response, c.secrets) != nil {
				return nil, errors.New("invalid or sensitive cassette response")
			}
		}
	}
	c.tape = tape
	return c, nil
}

type tapeKey struct{}
type trialKey struct{}

func WithCassette(ctx context.Context, c *Cassette) context.Context {
	return context.WithValue(ctx, tapeKey{}, c)
}
func FromContext(ctx context.Context) *Cassette { c, _ := ctx.Value(tapeKey{}).(*Cassette); return c }
func (c *Cassette) Replaying() bool             { return c != nil && c.mode == "replay" }

func WithTrial(ctx context.Context, r eval.EpisodeRequest) context.Context {
	if FromContext(ctx) == nil {
		return ctx
	}
	// A new matrix run has a new operational run ID. Case data, permissions,
	// experiment settings and the trial ordinal identify reproducible work.
	r.RunID, r.CassetteMode = "", ""
	raw, _ := json.Marshal(r)
	return context.WithValue(ctx, trialKey{}, digest(raw))
}
func digest(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }
func digestValid(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

func (c *Cassette) match(ctx context.Context, role providers.Role, model, method, key string) (*entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	scope, _ := ctx.Value(trialKey{}).(string)
	raw, _ := json.Marshal([]string{scope, string(role), model})
	lane := digest(raw)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("cassette is closed")
	}
	if c.mode == "record" {
		if c.count >= maxCalls {
			c.failed = true
			return nil, errors.New("cassette call limit exceeded")
		}
		e := &entry{Method: method, Request: key}
		c.tape.Lanes[lane] = append(c.tape.Lanes[lane], e)
		c.count++
		return e, nil
	}
	i := c.next[lane]
	entries := c.tape.Lanes[lane]
	if i >= len(entries) || entries[i].Method != method || entries[i].Request != key {
		c.failed = true
		c.mismatch = fmt.Errorf("cassette request mismatch at lane %s call %d (%s)", lane[:12], i+1, method)
		return nil, c.mismatch
	}
	c.next[lane]++
	return entries[i], nil
}

func (c *Cassette) save(e *entry, response []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || len(response) > maxResponse || len(response) > maxTape-c.bytes {
		c.failed = true
		return errors.New("cassette size or lifecycle limit exceeded")
	}
	e.Response = response
	c.bytes += len(response)
	return nil
}

// Finish publishes complete recordings atomically and verifies full replay consumption.
func (c *Cassette) Finish() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.failed {
		if c.mismatch != nil {
			return c.mismatch
		}
		return errors.New("cassette incomplete or already closed")
	}
	c.closed = true
	for lane, entries := range c.tape.Lanes {
		if c.mode == "replay" && c.next[lane] != len(entries) {
			return fmt.Errorf("unconsumed cassette calls in lane %s", lane[:12])
		}
		for i, e := range entries {
			if len(e.Response) == 0 {
				if e.validationError != nil {
					return fmt.Errorf("cassette lane %s call %d: %w", lane[:12], i+1, e.validationError)
				}
				return errors.New("cannot publish a partial provider exchange")
			}
		}
	}
	if c.mode == "replay" {
		return nil
	}
	raw, err := json.Marshal(c.tape)
	if err != nil {
		return err
	}
	if len(raw) > maxTape {
		return errors.New("cassette file size limit exceeded")
	}
	f, err := os.CreateTemp(filepath.Dir(c.path), ".lamp-cassette-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	// Link is atomic and fails if another recorder already published this name.
	return os.Link(f.Name(), c.path)
}

func (c *Cassette) validateEntry(e *entry, raw []byte) error {
	err := validateResponse(e.Method, raw, c.secrets)
	if err != nil {
		c.mu.Lock()
		e.validationError = err
		c.mu.Unlock()
	}
	return err
}

type chat struct {
	tape  *Cassette
	role  providers.Role
	model string
	live  providers.ChatProvider
}

func Wrap(c *Cassette, role providers.Role, model string, live providers.ChatProvider) providers.ChatProvider {
	if c == nil {
		return live
	}
	if v, ok := live.(*chat); ok && v.tape == c && v.role == role {
		return v
	}
	if c.Replaying() {
		live = nil
	}
	return &chat{tape: c, role: role, model: model, live: live}
}

func (p *chat) Complete(ctx context.Context, r providers.ChatRequest) (providers.ChatResult, error) {
	var zero providers.ChatResult
	key, links, err := requestKey(ctx, r)
	if err != nil {
		return zero, err
	}
	e, err := p.tape.match(ctx, p.role, p.model, "complete", key)
	if err != nil {
		return zero, err
	}
	if p.tape.Replaying() {
		var out providers.ChatResult
		err = json.Unmarshal(links.restore(e.Response), &out)
		return out, err
	}
	if p.live == nil {
		return zero, errors.New("recording needs a live chat provider")
	}
	out, err := p.live.Complete(ctx, r)
	if err != nil {
		return zero, err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, errors.New("invalid provider result")
	}
	raw = links.save(raw)
	if err = p.tape.validateEntry(e, raw); err != nil {
		return zero, err
	}
	if err = p.tape.save(e, raw); err != nil {
		return zero, err
	}
	return out, nil
}

func (p *chat) Stream(ctx context.Context, r providers.ChatRequest, emit func(providers.ChatDelta) error) error {
	if emit == nil {
		return errors.New("missing cassette stream consumer")
	}
	key, links, err := requestKey(ctx, r)
	if err != nil {
		return err
	}
	e, err := p.tape.match(ctx, p.role, p.model, "stream", key)
	if err != nil {
		return err
	}
	if p.tape.Replaying() {
		var events []providers.ChatDelta
		if err := json.Unmarshal(links.restore(e.Response), &events); err != nil {
			return errors.New("invalid cassette stream")
		}
		restoreFragments(events, links, false)
		for _, event := range events {
			if err = ctx.Err(); err != nil {
				return err
			}
			if err = emit(event); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	if p.live == nil {
		return errors.New("recording needs a live chat provider")
	}
	var events []providers.ChatDelta
	size := 0
	err = p.live.Stream(ctx, r, func(delta providers.ChatDelta) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		raw, err := json.Marshal(delta)
		if err != nil || len(events) >= maxDeltas || len(raw) > maxResponse-size {
			return errors.New("invalid or oversized cassette stream")
		}
		size += len(raw)
		// A provider or consumer can reuse slices and token-usage pointers.
		var saved providers.ChatDelta
		if err = json.Unmarshal(raw, &saved); err != nil {
			return errors.New("invalid provider delta")
		}
		events = append(events, saved)
		return emit(delta)
	})
	if err != nil {
		return err
	}
	restoreFragments(events, links, true)
	raw, err := json.Marshal(events)
	if err != nil {
		return errors.New("invalid provider stream")
	}
	raw = links.save(raw)
	if err = p.tape.validateEntry(e, raw); err != nil {
		return err
	}
	return p.tape.save(e, raw)
}
