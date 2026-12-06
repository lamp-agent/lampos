package skillbundle

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"sync"
)

// Memory is the development CAS shared by a co-located publisher and computer.
type Memory struct {
	mu      sync.RWMutex
	objects map[string][]byte
}

func NewMemory() *Memory { return &Memory{objects: map[string][]byte{}} }

func (m *Memory) PutImmutable(ctx context.Context, key, mime string, data []byte) error {
	return m.Put(ctx, key, mime, data)
}

func (m *Memory) Put(ctx context.Context, key, mime string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) > MaxCompressed || mime != MediaType {
		return errInvalid
	}
	expected, _ := ObjectKey(Digest(data))
	if key != expected {
		return errInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.objects[key]; !ok {
		m.objects[key] = bytes.Clone(data)
	}
	return nil
}
func (m *Memory) OpenBundle(ctx context.Context, digest string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key, err := ObjectKey(digest)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	data, ok := m.objects[key]
	m.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("open skill bundle: %w", fs.ErrNotExist)
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}
