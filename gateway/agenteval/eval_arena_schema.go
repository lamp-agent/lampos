package agenteval

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/lib/pq"
)

var arenaNamespace = regexp.MustCompile("^lamp_arena_[0-9a-f]{32}$")

const arenaSchemas = ` FROM pg_namespace n
 WHERE n.nspowner=current_user::regrole AND n.nspname ~ '^lamp_arena_[0-9a-f]{32}$'
 AND obj_description(n.oid,'pg_namespace')='lamp:arena:v1:' || n.oid::text || ':' || n.nspname
 AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a WHERE a.datname=current_database() AND a.application_name=n.nspname)`

func createArenaSchema(ctx context.Context, admin *sql.DB, name string) (func(context.Context) error, error) {
	if !arenaNamespace.MatchString(name) {
		return nil, errors.New("invalid arena namespace")
	}
	if err := ReapArenaSchemas(ctx, admin); err != nil {
		return nil, err
	}
	// The guard holds no table locks or read snapshot. It stays assigned to a
	// single backend even behind a transaction-pooling proxy.
	admin.SetMaxIdleConns(0)
	conn, err := admin.Conn(ctx)
	if err != nil {
		return nil, err
	}
	guard, err := conn.BeginTx(context.WithoutCancel(ctx), &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		conn.Close()
		return nil, err
	}
	release := func() { guard.Rollback(); conn.Close() }
	ok := false
	defer func() {
		if !ok {
			release()
		}
	}()
	if _, err := guard.ExecContext(ctx, "SET LOCAL transaction_timeout=0; SET LOCAL idle_in_transaction_session_timeout=0"); err != nil {
		return nil, err
	}
	// Use the simple query protocol. An extended-query portal can retain
	// its snapshot until the guard ends, blocking concurrent index builds
	// in every trial schema in the same database.
	if _, err := guard.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended("+pq.QuoteLiteral(name)+",0))"); err != nil {
		return nil, err
	}

	makeSchema, err := admin.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer makeSchema.Rollback()
	if _, err = makeSchema.ExecContext(ctx, "CREATE SCHEMA "+pq.QuoteIdentifier(name)); err != nil {
		return nil, err
	}
	var oid int64
	if err = makeSchema.QueryRowContext(ctx, "SELECT oid FROM pg_namespace WHERE nspname=$1", name).Scan(&oid); err != nil {
		return nil, err
	}
	marker := fmt.Sprintf("lamp:arena:v1:%d:%s", oid, name)
	if _, err = makeSchema.ExecContext(ctx, "COMMENT ON SCHEMA "+pq.QuoteIdentifier(name)+" IS "+pq.QuoteLiteral(marker)); err != nil {
		return nil, err
	}
	if err = makeSchema.Commit(); err != nil {
		return nil, err
	}
	ok = true
	// The caller closes all episode pools before invoking this release.
	return func(cleanCtx context.Context) error {
		release()
		return dropOrphanArenaSchema(cleanCtx, admin, name, oid)
	}, nil
}

func ReapArenaSchemas(ctx context.Context, admin *sql.DB) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := admin.QueryContext(ctx, "SELECT n.nspname,n.oid"+arenaSchemas+" ORDER BY n.oid LIMIT 32")
	if err != nil {
		return err
	}
	type namespace struct {
		name string
		oid  int64
	}
	var namespaces []namespace
	for rows.Next() {
		var n namespace
		if err = rows.Scan(&n.name, &n.oid); err != nil {
			rows.Close()
			return err
		}
		namespaces = append(namespaces, n)
	}
	err = errors.Join(rows.Err(), rows.Close())
	if err != nil {
		return err
	}
	for _, n := range namespaces {
		if err = dropOrphanArenaSchema(ctx, admin, n.name, n.oid); err != nil {
			return err
		}
	}
	return nil
}

func dropOrphanArenaSchema(ctx context.Context, admin *sql.DB, name string, oid int64) error {
	if !arenaNamespace.MatchString(name) {
		return errors.New("invalid arena namespace")
	}
	tx, err := admin.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var available bool
	if err = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))", name).Scan(&available); err != nil || !available {
		return err
	}
	// Recheck the exact OID, creator role, creation marker and
	// remaining trial connections after serializing with creation/other reapers.
	var owned bool
	if err = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1"+arenaSchemas+" AND n.nspname=$1 AND n.oid=$2)", name, oid).Scan(&owned); err != nil || !owned {
		return err
	}
	if _, err = tx.ExecContext(ctx, "SET LOCAL lock_timeout='1s'"); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, "DROP SCHEMA "+pq.QuoteIdentifier(name)+" CASCADE"); err != nil {
		return err
	}
	return tx.Commit()
}
