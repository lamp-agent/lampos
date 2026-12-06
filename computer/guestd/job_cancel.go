package guestd

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/lamp-agent/lampos/api"
)

type CancelJobRequest struct {
	ID          string `json:"id"`
	RequestHash string `json:"request_hash"`
}

// Cancel keys both the process group and the tombstone to the admitted input.
// A lost start acknowledgement can race cancellation on another HTTP stream.
func (s *jobStore) Cancel(ctx context.Context, req CancelJobRequest) (JobReceipt, error) {
	if !validJobDigest(req.ID) || !validJobDigest(req.RequestHash) {
		return JobReceipt{}, api.ErrInvalid
	}
	s.mu.Lock()
	j, err := s.lookupLocked(req.ID)
	if errors.Is(err, os.ErrNotExist) {
		defer s.mu.Unlock()
		if s.records >= maxJobRecords {
			return JobReceipt{}, ErrJobCapacity
		}
		f, err := os.OpenFile(filepath.Join(s.dir, req.ID+".jsonl"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return JobReceipt{}, err
		}
		s.records++
		r := JobReceipt{ID: req.ID, Status: "CANCELED", RequestHash: req.RequestHash}
		if _, err = io.WriteString(f, req.RequestHash+"\n"); err == nil {
			err = json.NewEncoder(f).Encode(Event{Seq: 1, Stream: "exit", Receipt: &r})
		}
		err = errors.Join(err, f.Sync(), f.Close(), syncJobDir(s.dir))
		return r, err
	}
	if err != nil || j.hash != req.RequestHash {
		s.mu.Unlock()
		if err == nil {
			err = api.ErrConflict
		}
		return JobReceipt{}, err
	}
	done := j.done
	if j.cancel != nil {
		j.cancel(api.ErrRunCanceled)
	}
	s.mu.Unlock()
	if done != nil {
		select {
		case <-ctx.Done():
			return JobReceipt{}, ctx.Err()
		case <-done:
		}
	}
	return s.Get(req.ID)
}
