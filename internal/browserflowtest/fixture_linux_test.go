// Linux guest integration, isolated from any existing browser or workspace.
package browserflowtest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/computer/guestd"
	"github.com/lamp-agent/lampos/pkg/pgpool"
	_ "github.com/lib/pq"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Claimers and the scheduler must only see this test's runs, even when the
// supplied database is shared with concurrent integration tests.
func postgres(t *testing.T, dsn string) (*sql.DB, *sql.DB) {
	t.Helper()
	ctx := t.Context()
	open := func() *sql.DB {
		t.Helper()
		db, err := sql.Open("postgres", dsn)
		check(t, err)
		t.Cleanup(func() { db.Close() })
		return db
	}
	admin := open()
	schema := "lamp_workflow_" + strings.ToLower(rand.Text())
	_, err := admin.ExecContext(ctx, "CREATE SCHEMA "+schema)
	check(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.ExecContext(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			t.Fatal("invalid PostgreSQL test URL")
		}
		q := u.Query()
		q.Set("search_path", schema+",public")
		u.RawQuery = q.Encode()
		dsn = u.String()
	} else {
		dsn += " search_path=" + schema + ",public"
	}
	db := open()
	var current string
	check(t, db.QueryRowContext(ctx, "SELECT current_schema()").Scan(&current))
	if current != schema {
		t.Fatal("incorrect database schema")
	}
	names, err := filepath.Glob("../../deploy/postgres/migrations/*.up.sql")
	check(t, err)
	if len(names) == 0 {
		t.Fatal("no migrations found")
	}
	for _, name := range names {
		sql, err := os.ReadFile(name)
		check(t, err)
		if err = pgpool.ApplyMigration(ctx, db, sql); err != nil {
			t.Fatalf("%s: %v", filepath.Base(name), err)
		}
	}
	return db, open()
}

// Use fresh directories below /tmp. The browser and the sandbox script have
// different unprivileged uids and neither inherits the database credentials.
func temp(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "lamp-workflow-*")
	check(t, err)
	t.Cleanup(func() {
		// Chromium's utility processes can finish a final profile write
		// just after the main process has exited.
		until := time.Now().Add(3 * time.Second)
		for {
			err := os.RemoveAll(dir)
			if err == nil {
				return
			}
			if !errors.Is(err, syscall.ENOTEMPTY) || time.Now().After(until) {
				t.Error(err)
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	})
	return dir
}

func chromium(t *testing.T, bin string) string {
	t.Helper()
	profile := temp(t)
	check(t, os.Chown(profile, 65534, 65534))
	cmd := exec.CommandContext(t.Context(), bin, "--headless", "--disable-gpu", "--no-first-run", "--disable-sync",
		"--disable-background-networking", "--disable-component-update", "--no-proxy-server",
		"--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1", "--remote-debugging-address=127.0.0.1",
		"--remote-debugging-port=0", "--user-data-dir="+profile, "about:blank")
	cmd.Dir = profile
	cmd.Env = []string{"HOME=" + profile, "PATH=/usr/bin:/bin"}
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 3 * time.Second
	check(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	t.Cleanup(func() { <-done })
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case err := <-done:
			t.Fatalf("isolated Chromium failed to start: %v", err)
		case <-deadline.C:
			t.Fatal("timed out starting isolated Chromium")
		case <-time.After(30 * time.Millisecond):
			b, err := os.ReadFile(filepath.Join(profile, "DevToolsActivePort"))
			if err == nil {
				port, _, ok := strings.Cut(string(b), "\n")
				if _, err := net.LookupPort("tcp", port); ok && err == nil {
					return "http://127.0.0.1:" + port
				}
			}
		}
	}
}

func client(t *testing.T, origin string) (*guestd.Client, string) {
	t.Helper()
	root := temp(t)
	check(t, os.Chmod(root, 0711))
	cfg := guestd.Config{InstanceID: "workflow", Token: rand.Text() + rand.Text(), Workspace: filepath.Join(root, "workspace"),
		StateDir: filepath.Join(root, "state"), SkillDir: filepath.Join(root, "bundles"), BrowserURL: origin, AllowLoopbackWorkflow: true, EnableExec: true}
	g, err := guestd.New(t.Context(), cfg)
	check(t, err)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	check(t, err)
	done := make(chan error, 1)
	go func() { done <- g.Serve(l) }()
	t.Cleanup(func() {
		if err := g.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	c, err := guestd.NewClient(cfg.InstanceID, cfg.Token, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
	})
	check(t, err)
	t.Cleanup(c.Close)
	return c, cfg.SkillDir
}

// A completed export requires all three interactions, in the same document.
// Count requests on the server, independently of what the model and guest claim.
type portal struct {
	v2      atomic.Bool
	mu      sync.Mutex
	visits  int
	exports []string
}

func (p *portal) start(t *testing.T) string {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		switch r.URL.Path {
		case "/portal":
			p.mu.Lock()
			p.visits++
			p.mu.Unlock()
			// All of these values are inert canaries on the synthetic portal.
			http.SetCookie(w, &http.Cookie{Name: "sid", Value: "fixture-session", Path: "/", HttpOnly: true})
			button := `<button aria-label="Export report" data-testid="export-report" id="export" onclick="prepare()">Export report</button>`
			if p.v2.Load() {
				button = `<section><a href="#" role="button" id="prepare" aria-label="Prepare download" data-testid="prepare-download" onclick="prepare();return false">Prepare download</a></section>`
			}
			w.Header().Set("Content-Type", "text/html")
			fmt.Fprintf(w, `<!doctype html><title>Quarterly reports</title>
   <label for="quarter">Quarter</label><input id="quarter" aria-label="Quarter" data-testid="quarter">
   <div id="stage">%s</div><script>
   let edits=0;
   const field=document.querySelector('#quarter'),stage=document.querySelector('#stage');
   field.addEventListener('input',()=>{if (/^\d{4}-Q[1-4]$/.test(field.value)) edits++});
   function prepare(){
     if(edits!==1) return;
     stage.innerHTML='<button id="confirm" aria-label="Confirm report" onclick="commit()">Confirm report</button>';
   }
   async function commit(){
     const reply=await fetch('/complete?private=fixture-value',{method:'POST',body:field.value,
       headers:{Authorization:'Bearer fixture-bearer','X-CSRF-Token':'fixture-csrf'}});
     const value=await reply.text();
     stage.innerHTML='<output id="result" aria-label="Report status"></output>';
     stage.firstChild.textContent=value;
   }
   </script>`, button)
		case "/complete":
			cookie, err := r.Cookie("sid")
			if r.Method != http.MethodPost || err != nil || cookie.Value != "fixture-session" || r.Header.Get("Authorization") != "Bearer fixture-bearer" || r.Header.Get("X-CSRF-Token") != "fixture-csrf" {
				http.Error(w, "missing fixture markers", http.StatusBadRequest)
				return
			}
			b, err := io.ReadAll(io.LimitReader(r.Body, 16))
			if err != nil {
				http.Error(w, "read failed", 400)
				return
			}
			p.mu.Lock()
			p.exports = append(p.exports, string(b))
			p.mu.Unlock()
			w.Header().Set("Content-Type", "text/plain")
			io.WriteString(w, "Ready")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s.URL + "/portal"
}
func (p *portal) verify(t *testing.T, n int, quarter string) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.visits != n || len(p.exports) != n || p.exports[n-1] != quarter {
		t.Fatalf("unexpected portal effects: visits=%d exports=%v, expected %d visits and exports ending with %s", p.visits, p.exports, n, quarter)
	}
}
