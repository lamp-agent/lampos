package main

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/internal/evalhost"
)

type leasedEvalHands struct {
	*wire.Client
	authority *evalhost.EvalHandsAuthority
}

func (c *leasedEvalHands) CloseEval(ctx context.Context, owner api.Scope, session, run string) error {
	return c.CloseEvalTarget(ctx, owner, wire.EvalCloseRequest{AgentID: api.DefaultAgentID, AgentVersion: 1, SessionID: session, RunID: run})
}

func (c *leasedEvalHands) CloseEvalTarget(ctx context.Context, owner api.Scope, q wire.EvalCloseRequest) error {
	finish, err := c.authority.BeginClose(owner, q)
	if err != nil {
		return err
	}
	if err := c.Client.CloseEvalTarget(ctx, owner, q); err != nil {
		return err
	}
	finish()
	return nil
}

func configureOSWorldHands(ctx context.Context, d *osworld.Driver) (func(), error) {
	base, token := os.Getenv("LAMP_EVAL_HANDS_URL"), os.Getenv("LAMP_EVAL_HANDS_TOKEN")
	mode := os.Getenv("LAMP_EVAL_HANDS_MODE")
	if mode != "" && mode != "signed" && mode != "fixture" {
		return nil, errors.New("LAMP_EVAL_HANDS_MODE must be signed or fixture")
	}
	leaseConfig := os.Getenv("LAMP_EVAL_HANDS_LEASE_LISTEN") != "" || os.Getenv("LAMP_EVAL_HANDS_TLS_CERT") != "" || os.Getenv("LAMP_EVAL_HANDS_TLS_KEY") != "" || os.Getenv("LAMP_EVAL_HANDS_IDLE_TTL") != "" || os.Getenv("LAMP_EVAL_HANDS_TRIAL_TTL") != ""
	if base == "" {
		if mode == "signed" || token != "" || leaseConfig {
			return nil, errors.New("configured evaluation Hands require LAMP_EVAL_HANDS_URL")
		}
		client, close, err := evalHands(ctx)
		if err == nil {
			d.Client = client
		}
		return close, err
	}
	origin, err := safeOrigin(base)
	if err != nil {
		return nil, err
	}
	if mode == "fixture" || mode == "" && token != "" {
		u, _ := url.Parse(origin)
		hasIdentity := os.Getenv("LAMP_RUNTIME_SIGNING_KEY_FILE") != "" || os.Getenv("LAMP_RUNTIME_ED25519_SEED") != "" || os.Getenv("LAMP_IDENTITY_JWKS") != "" || os.Getenv("LAMP_IDENTITY_JWKS_FILE") != ""
		if token == "" || !loopbackHost(u.Hostname()) || hasIdentity || leaseConfig {
			return nil, errors.New("the bearer fixture requires a loopback origin, a fixture token and no signing configuration")
		}
		transport := noRedirectClient()
		client, err := wire.NewClient(origin, token, transport)
		if err != nil {
			return nil, err
		}
		d.Client = client
		return transport.CloseIdleConnections, nil
	}
	if token != "" {
		return nil, errors.New("signed evaluation Hands cannot use a fixture bearer")
	}
	return configureSignedHands(d, origin)
}

func loopbackHost(name string) bool {
	return name == "localhost" || net.ParseIP(name).IsLoopback()
}

func evalLeaseDuration(name string, fallback time.Duration) (time.Duration, error) {
	if text := os.Getenv(name); text != "" {
		v, err := time.ParseDuration(text)
		if err != nil {
			return 0, errors.New("invalid duration in " + name)
		}
		return v, nil
	}
	return fallback, nil
}

func configureSignedHands(d *osworld.Driver, origin string) (func(), error) {
	idle, err := evalLeaseDuration("LAMP_EVAL_HANDS_IDLE_TTL", 5*time.Minute)
	if err != nil {
		return nil, err
	}
	maximum, err := evalLeaseDuration("LAMP_EVAL_HANDS_TRIAL_TTL", time.Hour)
	if err != nil {
		return nil, err
	}
	authority, err := evalhost.OpenEvalHandsAuthority(idle, maximum)
	if err != nil {
		return nil, err
	}
	transport := noRedirectClient()
	c, err := wire.NewSignedClient(origin, authority.Sign, transport)
	if err != nil {
		return nil, err
	}
	addr := os.Getenv("LAMP_EVAL_HANDS_LEASE_LISTEN")
	host, port, err := net.SplitHostPort(addr)
	number, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || portErr != nil || number == 0 {
		return nil, errors.New("set LAMP_EVAL_HANDS_LEASE_LISTEN to the fixed listener address used by the evaluation computerd lease callback")
	}
	certFile, keyFile := os.Getenv("LAMP_EVAL_HANDS_TLS_CERT"), os.Getenv("LAMP_EVAL_HANDS_TLS_KEY")
	var tlsConfig *tls.Config
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, errors.New("cannot load the evaluation lease TLS certificate and key")
		}
		tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	} else if !loopbackHost(host) {
		return nil, errors.New("non-loopback evaluation lease listener requires LAMP_EVAL_HANDS_TLS_CERT and LAMP_EVAL_HANDS_TLS_KEY")
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if tlsConfig != nil {
		ln = tls.NewListener(ln, tlsConfig)
	} else if !ln.Addr().(*net.TCPAddr).IP.IsLoopback() {
		ln.Close()
		return nil, errors.New("plaintext evaluation lease listener must bind loopback")
	}
	server := &http.Server{Handler: authority.Handler(), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 32 << 10}
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(ln); authority.Close() }()
	d.Client = &leasedEvalHands{Client: c, authority: authority}
	d.BindCandidate = authority.OpenAgentTrial
	d.Bind = func(ctx context.Context, _ eval.EpisodeRequest) (api.Scope, string, string, error) {
		return authority.OpenTrial(ctx)
	}
	// The runner cleans up with an independent context after cancellation.
	// Keep the callback available until the suite and its cleanups return.
	return sync.OnceFunc(func() {
		authority.Close()
		_ = server.Close()
		<-done
		transport.CloseIdleConnections()
	}), nil
}
