package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/storage"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

type reportFlags struct{ backend, dir, gateway string }

func storageFlags(f *flag.FlagSet) *reportFlags {
	s := new(reportFlags)
	f.StringVar(&s.backend, "report-store", "file", "file or postgres (for an established, trusted database operator)")
	f.StringVar(&s.dir, "store-dir", "var/eval", "standalone private report directory")
	f.StringVar(&s.gateway, "gateway", "", "instead save/read as current authenticated Gateway user with LAMP_EVAL_TOKEN")
	return s
}

type reportAccess struct {
	save func(context.Context, eval.RunResult) error
	get  func(context.Context, string) (eval.RunResult, error)
}

func (s reportFlags) open(ctx context.Context) (reportAccess, func(), error) {
	var a reportAccess
	close := func() {}
	if s.gateway != "" {
		if s.backend != "file" {
			return a, close, errors.New("--gateway and --report-store postgres are mutually exclusive")
		}
		remote, err := gatewayClient(s.gateway)
		if err != nil {
			return a, close, err
		}
		a.save = func(ctx context.Context, r eval.RunResult) error {
			var ack struct {
				ID string `json:"id"`
			}
			if err := remote.do(ctx, "POST", "/runs", r, &ack); err != nil {
				return err
			}
			if ack.ID != r.ID {
				return errors.New("gateway did not acknowledge the submitted run ID")
			}
			return nil
		}
		a.get = func(ctx context.Context, id string) (eval.RunResult, error) {
			var v eval.RunResult
			if !validID(id) {
				return v, errors.New("invalid run ID")
			}
			err := remote.do(ctx, "GET", "/runs/"+id, nil, &v)
			return v, err
		}
		return a, remote.client.CloseIdleConnections, nil
	}
	var repo storage.Repository
	owner := api.Scope{TenantID: "standalone", UserID: "local"}
	switch s.backend {
	case "file":
		var err error
		repo, err = storage.NewFile(s.dir)
		if err != nil {
			return a, close, err
		}
	case "postgres":
		owner = api.Scope{TenantID: os.Getenv("LAMP_EVAL_TENANT_ID"), UserID: os.Getenv("LAMP_EVAL_USER_ID")}
		dsn := os.Getenv("LAMP_EVAL_REPORT_DSN")
		if dsn == "" || owner.Validate() != nil {
			return a, close, errors.New("configure LAMP_EVAL_REPORT_DSN, LAMP_EVAL_TENANT_ID and LAMP_EVAL_USER_ID for a provisioned owner")
		}
		db, err := sql.Open("postgres", dsn)
		if err != nil {
			return a, close, errors.New("invalid report database configuration")
		}
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err = lifecycle.CheckSchema(probe, db, "postgres"); err != nil {
			db.Close()
			return a, close, err
		}
		repo = storage.NewPostgres(db)
		close = func() { db.Close() }
	default:
		return a, close, errors.New("report-store must be file or postgres")
	}
	a.save = func(ctx context.Context, r eval.RunResult) error { return repo.Save(ctx, owner, r) }
	a.get = func(ctx context.Context, id string) (eval.RunResult, error) { return repo.Get(ctx, owner, id) }
	return a, close, nil
}
func validID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i, c := range id {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !(c >= 'a' && c <= 'f' || c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
func safeOrigin(s string) (string, error) {
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", errors.New("expected a gateway or Hands origin without a path or credentials")
	}
	host := u.Hostname()
	local := host == "localhost" || net.ParseIP(host).IsLoopback()
	if u.Scheme != "https" && !(u.Scheme == "http" && local) {
		return "", errors.New("remote origins require HTTPS")
	}
	return u.Scheme + "://" + u.Host, nil
}

type remoteReports struct {
	origin, token string
	client        *http.Client
}

func gatewayClient(base string) (remoteReports, error) {
	origin, err := safeOrigin(base)
	if err != nil {
		return remoteReports{}, err
	}
	token := os.Getenv("LAMP_EVAL_TOKEN")
	if token == "" {
		return remoteReports{}, errors.New("LAMP_EVAL_TOKEN is required for gateway access")
	}
	return remoteReports{origin, token, noRedirectClient()}, nil
}
func noRedirectClient() *http.Client {
	return &http.Client{Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}
func readBounded(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(b)) > limit {
		return nil, errors.New("input exceeds size limit")
	}
	return b, err
}
func (c remoteReports) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.origin+"/v1/eval"+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("gateway %s %s: HTTP %d", method, path, resp.StatusCode)
	}
	if out == nil {
		return nil
	}
	b, err := readBounded(resp.Body, storage.MaxReportBytes)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func harvest(ctx context.Context, args []string, out, log io.Writer) error {
	f := flags("harvest", log)
	id := f.String("session", "", "authorized session UUID")
	dir := f.String("out", "benchmarks/lamp-personal-bench/harvested", "directory for redacted native JSONL")
	origin := f.String("gateway", "http://127.0.0.1:8080", "authenticated Gateway origin")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || !validID(*id) {
		return errors.New("harvest requires --session with a valid UUID")
	}
	c, err := gatewayClient(*origin)
	if err != nil {
		return err
	}
	defer c.client.CloseIdleConnections()
	var item eval.Case
	if err := c.do(ctx, "POST", "/harvest", map[string]any{"session_id": *id, "redact_pii": true}, &item); err != nil {
		return err
	}
	if item.ID == "" || !json.Valid(item.Input) || !json.Valid(item.Expected) {
		return errors.New("gateway returned an incomplete case")
	}
	b, err := json.Marshal(item)
	if err != nil {
		return err
	}
	// A content-addressed name also makes repeated exports of the same case idempotent.
	digest := sha256.Sum256(b)
	name := filepath.Join(*dir, fmt.Sprintf("harvest-%x.jsonl", digest[:]))
	if err := export(name, io.Discard, func(w io.Writer) error { _, e := fmt.Fprintln(w, string(b)); return e }); err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, name)
	return err
}
