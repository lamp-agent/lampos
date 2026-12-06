package shadow

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"time"
)

// Independent Store instances for the same private CAS serialize operation
// publication. OS-owned locks are automatically dropped on process death.
func (s *Store) lock(ctx context.Context) (*os.File, error) {
	return LockJournal(ctx, s.root)
}

// LockJournal serializes durable operations in the same daemon-private
// directory, including across processes. Closing the file releases the lock.
func LockJournal(ctx context.Context, dir *os.Root) (*os.File, error) {
	f, _, e := regular(dir, "lock")
	if errors.Is(e, fs.ErrNotExist) {
		f, e = dir.OpenFile("lock", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if errors.Is(e, fs.ErrExist) {
			f, _, e = regular(dir, "lock")
		}
	}
	if e != nil {
		return nil, e
	}
	for {
		if err := ctx.Err(); err != nil {
			f.Close()
			return nil, err
		}
		ok, e := tryLock(f)
		if e != nil {
			f.Close()
			return nil, e
		}
		if ok {
			return f, nil
		}
		select {
		case <-ctx.Done():
			f.Close()
			return nil, ctx.Err()
		case <-time.After(15 * time.Millisecond):
		}
	}
}
