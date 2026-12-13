package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	_ "embed"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	bolt "go.etcd.io/bbolt"
)

// UIEvent and its cursor belong to the presentation journal. One gateway event
// can produce many UI events and a subsequent enrichment can finish at any time.
type UIEvent struct {
	Seq     uint64          `json:"seq_no"`
	Type    string          `json:"type"`
	Session string          `json:"session_id"`
	Run     string          `json:"run_id,omitempty"`
	Data    json.RawMessage `json:"data"`
}

type pendingSlot struct {
	Run  string
	Step int
	Tag  stream.ParsedTag
}
type checkpoint struct {
	Source, Head uint64
	Run          string
	Step         int
	Lexer        []byte
	HasText      bool
	Pending      map[string]pendingSlot
}

type page struct {
	Cursor uint64    `json:"cursor"`
	More   bool      `json:"more"`
	Events []UIEvent `json:"events"`
}
type journal struct {
	local *bolt.DB
	pg    *sql.DB
}

//go:embed erasure.sql
var erasureDDL string

func openJournal(ctx context.Context, dir, dsn string) (*journal, error) {
	if dsn == "" {
		if dir == "" {
			return nil, errors.New("configure the presentation store")
		}
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		db, err := bolt.Open(filepath.Join(dir, "views.db"), 0600, &bolt.Options{Timeout: time.Second})
		if err != nil {
			return nil, err
		}
		return &journal{local: db}, nil
	}
	db, err := pgpool.Open(ctx, dsn, 16, os.Getenv)
	if err != nil {
		return nil, err
	}
	// The app owns only its projection tables. The gateway remains the sole
	// authority for principals, sessions, tool receipts and artifacts.
	tx, err := db.BeginTx(ctx, nil)
	if err == nil {
		defer tx.Rollback()
		_, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(428807022,11);
CREATE SCHEMA IF NOT EXISTS lamp_app;
CREATE TABLE IF NOT EXISTS lamp_app.schema_version (id smallint PRIMARY KEY CHECK (id=1), version integer NOT NULL);
INSERT INTO lamp_app.schema_version VALUES (1,1) ON CONFLICT (id) DO NOTHING;
DO $$BEGIN IF (SELECT version FROM lamp_app.schema_version WHERE id=1) IS DISTINCT FROM 1 THEN
 RAISE EXCEPTION 'unexpected app projection schema version'; END IF; END$$;
CREATE TABLE IF NOT EXISTS lamp_app.views (scope_key text PRIMARY KEY, checkpoint jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS lamp_app.events (scope_key text REFERENCES lamp_app.views ON DELETE CASCADE, seq bigint NOT NULL, event jsonb NOT NULL, PRIMARY KEY(scope_key,seq));
CREATE TABLE IF NOT EXISTS lamp_app.snapshots (scope_key text REFERENCES lamp_app.views ON DELETE CASCADE, end_seq bigint NOT NULL, segments jsonb NOT NULL, PRIMARY KEY(scope_key,end_seq));`+erasureDDL)
		if err == nil {
			err = tx.Commit()
		}
	}
	if err != nil {
		db.Close()
		return nil, errors.New("initialize app presentation schema")
	}
	return &journal{pg: db}, nil
}
func (j *journal) close() error {
	if j.pg != nil {
		return j.pg.Close()
	}
	return j.local.Close()
}
func scopeKey(tenant, user string, parts ...string) string {
	b, _ := json.Marshal(parts)
	sum := sha256.Sum256(b)
	return ownerkeys.Digest(api.Scope{TenantID: tenant, UserID: user}) + ":" + hex.EncodeToString(sum[:])
}
func sequenceKey(n uint64) []byte { b := make([]byte, 8); binary.BigEndian.PutUint64(b, n); return b }

var stateKey = []byte("state")

type change func(*checkpoint) ([]UIEvent, bool, error)

// update commits lexical state, neutral cursor, pending jobs and emitted
// presentation events together. The row lock also fences competing app replicas.
func (j *journal) update(ctx context.Context, key string, fn change) (checkpoint, error) {
	return j.commit(ctx, key, true, fn)
}

// IM writes complete messages, not deltas, and needs no second compact copy.
func (j *journal) commit(ctx context.Context, key string, seal bool, fn change) (checkpoint, error) {
	var s checkpoint
	apply := func(raw []byte, rows records, put func(uint64, []byte) error, save func([]byte) error) error {
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &s); err != nil {
				return err
			}
		}
		events, changed, err := fn(&s)
		if err != nil || !changed {
			return err
		}
		for _, e := range events {
			s.Head++
			e.Seq = s.Head
			b, err := json.Marshal(e)
			if err != nil {
				return err
			}
			if err = put(e.Seq, b); err != nil {
				return err
			}
			if seal && e.Seq%snapshotWindow == 0 {
				if err = rows.seal(e.Seq); err != nil {
					return err
				}
			}
		}
		b, err := json.Marshal(s)
		if err != nil {
			return err
		}
		return save(b)
	}
	if j.local != nil {
		err := j.local.Update(func(tx *bolt.Tx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			b, err := tx.CreateBucketIfNotExists([]byte(key))
			if err != nil {
				return err
			}
			return apply(b.Get(stateKey), records{ctx: ctx, key: key, local: b}, func(n uint64, v []byte) error { return b.Put(sequenceKey(n), v) }, func(v []byte) error { return b.Put(stateKey, v) })
		})
		return s, err
	}
	tx, err := j.pg.BeginTx(ctx, nil)
	if err != nil {
		return s, err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO lamp_app.views VALUES($1,'{}') ON CONFLICT DO NOTHING", key); err != nil {
		return s, err
	}
	var raw []byte
	if err = tx.QueryRowContext(ctx, "SELECT checkpoint FROM lamp_app.views WHERE scope_key=$1 FOR UPDATE", key).Scan(&raw); err != nil {
		return s, err
	}
	err = apply(raw, records{ctx: ctx, key: key, sql: tx}, func(n uint64, v []byte) error {
		_, err := tx.ExecContext(ctx, "INSERT INTO lamp_app.events VALUES($1,$2,$3)", key, n, string(v))
		return err
	}, func(v []byte) error {
		_, err := tx.ExecContext(ctx, "UPDATE lamp_app.views SET checkpoint=$2 WHERE scope_key=$1", key, string(v))
		return err
	})
	if err != nil {
		return s, err
	}
	return s, tx.Commit()
}

func (j *journal) read(ctx context.Context, key string, after uint64, limit int) (page, checkpoint, error) {
	return j.readPage(ctx, key, after, limit, false)
}
func (j *journal) readPage(ctx context.Context, key string, after uint64, limit int, compact bool) (page, checkpoint, error) {
	return j.readWindow(ctx, key, after, limit, compact, 0)
}

func (j *journal) readWindow(ctx context.Context, key string, after uint64, limit int, compact bool, pageBytes int) (page, checkpoint, error) {
	p := page{Cursor: after, Events: []UIEvent{}}
	var s checkpoint
	read := func(raw []byte, rows records) error {
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &s); err != nil {
				return err
			}
		}
		if limit == 0 {
			return nil // checkpoint only
		}
		var err error
		if compact {
			p.Events, err = rows.snapshot(after, s.Head, limit)
		} else {
			rows.pageBytes = pageBytes
			p.Events, err = rows.events(after, limit)
		}
		if len(p.Events) > 0 {
			p.Cursor = p.Events[len(p.Events)-1].Seq
		}
		p.More = p.Cursor < s.Head
		return err
	}
	if j.local != nil {
		err := j.local.View(func(tx *bolt.Tx) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			b := tx.Bucket([]byte(key))
			if b == nil {
				return nil
			}
			return read(b.Get(stateKey), records{ctx: ctx, key: key, local: b})
		})
		return p, s, err
	}
	tx, err := j.pg.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return p, s, err
	}
	defer tx.Rollback()
	var raw []byte
	err = tx.QueryRowContext(ctx, "SELECT checkpoint FROM lamp_app.views WHERE scope_key=$1", key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return p, s, nil
	}
	if err != nil {
		return p, s, err
	}
	err = read(raw, records{ctx: ctx, key: key, sql: tx})
	return p, s, err
}
