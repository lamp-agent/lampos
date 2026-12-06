package stream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
)

func TestRingWrapAndBudgets(t *testing.T) {
	var q ring
	for round := 0; round < 4; round++ {
		for q.count < maxFrames {
			if !q.push([]byte{byte(q.count + round*47)}, false) {
				t.Fatal("premature overflow")
			}
		}
		if q.push([]byte("overflow"), false) {
			t.Fatal("frame budget")
		}
		for i := 0; i < 47; i++ {
			if got := q.pop()[0]; got != byte(i+round*47) {
				t.Fatal("misordered wrap", got)
			}
		}
	}
	for q.count > 0 {
		q.pop()
	}
	if q.bytes != 0 {
		t.Fatal("retained bytes", q.bytes)
	}
	for _, slot := range q.frames {
		if slot.data != nil {
			t.Fatal("retained payload")
		}
	}
	if !q.push(make([]byte, maxBytes), true) || q.push([]byte("overflow"), true) {
		t.Fatal("byte budget")
	}
}

func TestStalledWriterDoesNotBlockPublisher(t *testing.T) {
	entered := make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	w := newWriter(ctx, maxBytes, func(ctx context.Context, data []byte) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	})
	defer w.Close()
	defer cancel()
	if err := w.Offer([]byte("first"), false); err != nil {
		t.Fatal(err)
	}
	<-entered
	var want bytes.Buffer
	for i := 0; i < 1000; i++ {
		p := fmt.Appendf(nil, "id: %d\ndata: x\n\n", i)
		want.Write(p)
		if err := w.Offer(p, true); err != nil {
			t.Fatal("coalescing failed", i, err)
		}
	}
	w.mu.Lock()
	groups := w.queue.count
	data := bytes.Clone(w.queue.frames[w.queue.head].data)
	w.mu.Unlock()
	if groups != 1 || !bytes.Equal(data, want.Bytes()) {
		t.Fatal("lost, reordered or unmerged deltas")
	}
	if err := w.Offer(make([]byte, maxBytes), false); !errors.Is(err, ErrSlowConsumer) {
		t.Fatal("missing slow-reader signal", err)
	}
	if err := w.Offer([]byte("late"), true); !errors.Is(err, ErrSlowConsumer) {
		t.Fatal("late write accepted", err)
	}
}

func TestAdmissionBudgetBoundsRingWithoutLosingResumableFrame(t *testing.T) {
	var q = ring{budget: 64 << 10}
	if !q.push(make([]byte, 64<<10), true) || q.push([]byte("x"), true) {
		t.Fatal("ring exceeded its admission budget")
	}
	b := NewBatch(32)
	var w bytes.Buffer
	if err := b.Event(&w, 17, "artifact", bytes.Repeat([]byte("x"), 128), false); err != nil {
		t.Fatal(err)
	}
	if b.queue.bytes != 0 || !bytes.HasPrefix(w.Bytes(), []byte("id: 17\nevent: artifact\n")) {
		t.Fatal("lost oversized single frame")
	}
}

func TestBatchKeepsCursorAndControlBoundaries(t *testing.T) {
	var b Batch
	var out bytes.Buffer
	for i, kind := range []string{"delta", "delta", "control", "delta"} {
		if err := b.Event(&out, uint64(i+1), kind, []byte("{}"), kind == "delta"); err != nil {
			t.Fatal(err)
		}
	}
	if b.queue.count != 3 {
		t.Fatal("incorrect coalescing across control frame", b.queue.count)
	}
	if err := b.Drain(&out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "id: 1\nevent: delta\ndata: {}\n\nid: 2\nevent: delta\ndata: {}\n\nid: 3\nevent: control\ndata: {}\n\nid: 4\nevent: delta\ndata: {}\n\n" {
		t.Fatal(out.String())
	}
}
