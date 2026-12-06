package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/lamp-agent/lampos/computer/security/egress"
	"github.com/lamp-agent/lampos/pkg/lifecycle"
)

func serveEgress(ctx context.Context) error {
	window, err := lifecycle.Window(0, os.Getenv)
	if err != nil {
		return err
	}
	var origins []string
	if err := json.Unmarshal([]byte(os.Getenv("LAMP_EGRESS_ORIGINS")), &origins); err != nil {
		return errors.New("invalid service-origin policy")
	}
	p, err := egress.NewWithPolicy(origins, []byte(os.Getenv("LAMP_EGRESS_ENVELOPE")))
	if err != nil {
		return err
	}
	defer p.Close()
	// Both sides use this one root-owned control volume. No key material
	// crosses into the guest, and the public certificate precedes readiness.
	if err := publishCertificate("/run/lamp/egress-roots.pem", p.TrustPEM()); err != nil {
		return err
	}
	var peerTLS *tls.Config
	switch os.Getenv("LAMP_EGRESS_TRANSPORT") {
	case "":
	case "tls-unix":
		cert, public, err := egress.NewGuardIdentity()
		if err != nil {
			return err
		}
		if err := publishCertificate("/run/lamp/egress-peer.pem", public); err != nil {
			return err
		}
		peerTLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
	default:
		return errors.New("unknown egress guard transport")
	}
	l, err := net.Listen("unix", "/run/lamp/.egress-pending.sock")
	if err != nil {
		return err
	}
	defer l.Close()
	if err = os.Chmod("/run/lamp/.egress-pending.sock", 0600); err != nil {
		return err
	}
	if err = os.Rename("/run/lamp/.egress-pending.sock", "/run/lamp/egress.sock"); err != nil {
		return err
	}
	defer os.Remove("/run/lamp/egress.sock")
	if peerTLS != nil {
		l = tls.NewListener(l, peerTLS)
	}
	s := &http.Server{Handler: p, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 32768}
	return lifecycle.Serve(ctx, s, l, lifecycle.Options{Window: window, DefaultProbes: true})
}

func publishCertificate(path string, certificate []byte) error {
	f, err := os.CreateTemp("/run/lamp", ".egress-cert-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(certificate)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
