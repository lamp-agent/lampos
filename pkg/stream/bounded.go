// Package stream bounds per-subscriber delivery. Network I/O never runs
// under a queue lock or on a publishing goroutine.
package stream

import (
	"errors"
	"fmt"
	"io"
)

const (
	maxFrames    = 128
	maxBytes     = 512 << 10
	maxCoalesced = 32 << 10
)

var ErrSlowConsumer = errors.New("stream subscriber exceeded delivery budget")

type frame struct {
	data  []byte
	delta bool
}

// ring owns each enqueued slice. Combine writes, preserving every wire frame
// and its original cursor so a disconnect inside a batch remains resumable.
type ring struct {
	frames             [maxFrames]frame
	head, count, bytes int
	budget             int
}

func (q *ring) byteLimit() int {
	if q.budget <= 0 || q.budget > maxBytes {
		return maxBytes
	}
	return q.budget
}

func (q *ring) push(data []byte, delta bool) bool {
	if len(data) > q.byteLimit()-q.bytes {
		return false
	}
	if delta && q.count != 0 {
		tail := &q.frames[(q.head+q.count-1)%maxFrames]
		if tail.delta && len(tail.data)+len(data) <= maxCoalesced {
			tail.data = append(tail.data, data...)
			q.bytes += len(data)
			return true
		}
	}
	if q.count == maxFrames {
		return false
	}
	q.frames[(q.head+q.count)%maxFrames] = frame{data, delta}
	q.count++
	q.bytes += len(data)
	return true
}

func (q *ring) pop() []byte {
	data := q.frames[q.head].data
	q.frames[q.head] = frame{}
	q.head = (q.head + 1) % maxFrames
	q.count--
	q.bytes -= len(data)
	return data
}

// Batch is for pull-based journal readers. A full ring drains only this
// subscriber's page. Publishing to the journal never waits for a reader.
type Batch struct{ queue ring }

func NewBatch(queueBytes int) *Batch { return &Batch{queue: ring{budget: queueBytes}} }

func (b *Batch) Event(w io.Writer, seq uint64, name string, payload []byte, delta bool) error {
	prefix := fmt.Appendf(nil, "id: %d\nevent: %s\ndata: ", seq, name)
	if len(payload) > b.queue.byteLimit()-len(prefix)-2 {
		// A single large receipt already belongs to the bounded source page.
		// Write its original bytes directly instead of allocating another copy.
		if err := b.Drain(w); err != nil {
			return err
		}
		if err := writeFrame(w, prefix); err != nil {
			return err
		}
		if err := writeFrame(w, payload); err != nil {
			return err
		}
		return writeFrame(w, []byte("\n\n"))
	}
	data := append(prefix, payload...)
	data = append(data, '\n', '\n')
	if !b.queue.push(data, delta) {
		if err := b.Drain(w); err != nil {
			return err
		}
		b.queue.push(data, delta) // An empty ring accommodates this complete frame.
	}
	return nil
}

func (b *Batch) Drain(w io.Writer) error {
	for b.queue.count != 0 {
		if err := writeFrame(w, b.queue.pop()); err != nil {
			return err
		}
	}
	return nil
}

func writeFrame(w io.Writer, data []byte) error {
	n, err := w.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}
