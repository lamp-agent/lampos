package pgpool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
)

// ApplyMigration runs a trusted migration on a dedicated connection. A line
// containing only "-- lamp:next" starts a new PostgreSQL protocol message.
// This lets concurrent index builds run outside an implicit transaction while
// preserving the file's explicit transactions, dollar quoting and session settings.
func ApplyMigration(ctx context.Context, db *sql.DB, script []byte) error {
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	sqlText := strings.ReplaceAll(string(script), "\r\n", "\n")
	for batch := range strings.SplitSeq(sqlText, "\n-- lamp:next\n") {
		if _, err := conn.ExecContext(ctx, batch); err != nil {
			// A failed explicit transaction or session-level setting must not
			// escape to another borrower.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			return err
		}
	}
	return nil
}
