package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	bolt "go.etcd.io/bbolt"
)

const snapshotWindow = 128

// sealed pages are immutable. Every UI sequence belongs to exactly one page
// even when two processes ingest simultaneously or a card completes late.
type records struct {
	ctx       context.Context
	key       string
	local     *bolt.Bucket
	sql       *sql.Tx
	pageBytes int
}

func (r records) events(after uint64, limit int) ([]UIEvent, error) {
	out := make([]UIEvent, 0)
	size := 0
	fits := func(b []byte) bool {
		return r.pageBytes <= 0 || len(out) == 0 || size+len(b) <= r.pageBytes
	}
	add := func(b []byte) error {
		var e UIEvent
		if err := json.Unmarshal(b, &e); err != nil {
			return err
		}
		out = append(out, e)
		size += len(b)
		return nil
	}
	if r.local != nil {
		c := r.local.Cursor()
		for k, v := c.Seek(sequenceKey(after + 1)); len(k) == 8 && len(out) < limit; k, v = c.Next() {
			if !fits(v) {
				break
			}
			if err := add(v); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	rows, err := r.sql.QueryContext(r.ctx, "SELECT event FROM lamp_app.events WHERE scope_key=$1 AND seq>$2 ORDER BY seq LIMIT $3", r.key, after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var raw []byte
	for rows.Next() {
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if !fits(raw) {
			break
		}
		if err = add(raw); err != nil {
			return nil, err
		}
	}
	return out, rows.Err()
}

type textSegment struct {
	Text string `json:"text"`
	Step int    `json:"step"`
}

// Merge adjacent narrative from the same step. Slots, tools, run changes and
// public thinking form boundaries. Keep the last covered sequence for resume.
func compactEvents(events []UIEvent) []UIEvent {
	out := make([]UIEvent, 0, len(events))
	for pos := 0; pos < len(events); {
		e := events[pos]
		pos++
		if e.Type == "ui.text.delta" || e.Type == "ui.thinking.delta" {
			var segment textSegment
			if json.Unmarshal(e.Data, &segment) == nil {
				var text strings.Builder
				text.WriteString(segment.Text)
				for pos < len(events) {
					next := events[pos]
					var part textSegment
					if next.Run != e.Run || next.Type != e.Type || json.Unmarshal(next.Data, &part) != nil || part.Step != segment.Step || text.Len()+len(part.Text) > 64<<10 {
						break
					}
					text.WriteString(part.Text)
					e.Seq = next.Seq
					pos++
				}
				segment.Text = text.String()
				e.Data, _ = json.Marshal(segment)
			}
		}
		out = append(out, e)
	}
	return out
}

func blockKey(end uint64) []byte { return append([]byte{0xff}, sequenceKey(end)...) }

func (r records) seal(end uint64) error {
	rows, err := r.events(end-snapshotWindow, snapshotWindow)
	if err != nil {
		return err
	}
	if len(rows) != snapshotWindow || rows[len(rows)-1].Seq != end {
		return errors.New("incomplete presentation journal window")
	}
	b, err := json.Marshal(compactEvents(rows))
	if err != nil {
		return err
	}
	if r.local != nil {
		return r.local.Put(blockKey(end), b)
	}
	_, err = r.sql.ExecContext(r.ctx, "INSERT INTO lamp_app.snapshots(scope_key,end_seq,segments) VALUES ($1,$2,$3)", r.key, end, string(b))
	return err
}

func (r records) sealed(end uint64) ([]UIEvent, error) {
	var b []byte
	if r.local != nil {
		b = r.local.Get(blockKey(end))
	} else {
		if err := r.sql.QueryRowContext(r.ctx, "SELECT segments FROM lamp_app.snapshots WHERE scope_key=$1 AND end_seq=$2", r.key, end).Scan(&b); err != nil {
			return nil, err
		}
	}
	var out []UIEvent
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (r records) snapshot(after, head uint64, limit int) ([]UIEvent, error) {
	out := make([]UIEvent, 0)
	bytes := 0
	for windows := 0; after < head && len(out) < limit && bytes < 1<<20 && windows < 32; windows++ {
		end := after - after%snapshotWindow + snapshotWindow
		var segment []UIEvent
		var err error
		if after%snapshotWindow == 0 && end <= head {
			segment, err = r.sealed(end)
		} else {
			// The request may resume in the middle of a persisted text segment.
			// Read exactly its remaining suffix, or the latest unsealed tail.
			var rows []UIEvent
			rows, err = r.events(after, int(min(end, head)-after))
			if err == nil {
				segment = compactEvents(rows)
			}
		}
		if err != nil {
			return nil, err
		}
		if len(segment) == 0 {
			return nil, errors.New("empty presentation snapshot window")
		}
		for _, e := range segment {
			out = append(out, e)
			after = e.Seq
			bytes += len(e.Data)
			if len(out) >= limit || bytes >= 1<<20 {
				break
			}
		}
	}
	return out, nil
}
