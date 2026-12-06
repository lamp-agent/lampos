package snapshot

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"io/fs"
	"sync"

	"github.com/lamp-agent/lampos/api"
)

// Memory shares immutable objects across explicitly configured in-process nodes.
type Memory struct {
	mu   sync.RWMutex
	data map[string][]byte
}

func NewMemory() *Memory { return &Memory{data: make(map[string][]byte)} }

func (m *Memory) PutStream(ctx context.Context, key, _ string, body io.Reader, size int64, digest string) error {
	if body == nil || size < 1 || size > 5<<30 {
		return api.ErrInvalid
	}
	b, err := io.ReadAll(io.LimitReader(contextReader{ctx, body}, size+1))
	if err != nil {
		return err
	}
	if int64(len(b)) != size || fmt.Sprintf("%x", sha256.Sum256(b)) != digest {
		return api.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	m.data[key] = b
	return nil
}
func (m *Memory) OpenStream(ctx context.Context, key string, size int64) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	b, ok := m.data[key]
	m.mu.RUnlock()
	if !ok {
		return nil, fs.ErrNotExist
	}
	if int64(len(b)) != size {
		return nil, ErrObjectMismatch
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
