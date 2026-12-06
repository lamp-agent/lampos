package app

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"
)

func TestViewJournalConcurrentCommitRestartAndOwnerIsolation(t *testing.T) {
	for _, driver := range []string{"embedded", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			dir := t.TempDir()
			var dsn string
			if driver == "postgres" {
				dsn = os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("set LAMP_TEST_POSTGRES_DSN")
				}
			}
			j, err := openJournal(ctx, dir, dsn)
			if err != nil {
				t.Fatal(err)
			}
			id := fmt.Sprintf("view-test-%d", time.Now().UnixNano())
			key := scopeKey("t", "u", id)
			second := j
			if driver == "postgres" {
				second, err = openJournal(ctx, dir, dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer second.close()
			}
			var wg sync.WaitGroup
			for i := range 12 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					writer := j
					if i%2 == 1 {
						writer = second
					}
					_, err := writer.update(ctx, key, func(s *checkpoint) ([]UIEvent, bool, error) {
						if s.Source > 0 {
							return nil, false, nil
						}
						s.Source = 1
						return []UIEvent{uiEvent(id, "run", "ui.text.delta", map[string]string{"text": "saved"})}, true, nil
					})
					if err != nil {
						t.Errorf("commit: %v", err)
					}
				}()
			}
			wg.Wait()
			if err = j.close(); err != nil {
				t.Fatal(err)
			}
			j, err = openJournal(ctx, dir, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer j.close()
			p, s, err := j.read(ctx, key, 0, 10)
			if err != nil || len(p.Events) != 1 || s.Head != 1 || s.Source != 1 || p.Events[0].Run != "run" || p.Cursor != 1 {
				t.Fatal("unexpected replay", p, s, err)
			}
			for _, foreign := range []string{scopeKey("other", "u", id), scopeKey("t", "other", id), scopeKey("t", "u", "other-session")} {
				p, _, err = j.read(ctx, foreign, 0, 10)
				if err != nil || len(p.Events) != 0 {
					t.Fatal("owner scope mismatch", err, p)
				}
			}
			if driver == "postgres" {
				if _, err = j.pg.ExecContext(ctx, "DELETE FROM lamp_app.views WHERE scope_key=$1", key); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
