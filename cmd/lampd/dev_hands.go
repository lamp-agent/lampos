package main

import (
	"context"
	"net"
	"net/http"
	"time"

	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/internal/host/allinone"
)

// Development uses the same service-authenticated HTTP interface as a remote
// computer host. Only this launcher links its in-process mock driver.
func startDevHands(ctx context.Context, authority *allinone.ServiceAuthority, check allinone.LeaseChecker, bundles allinone.BundleSource) (string, func(), error) {
	workers, err := hands.New(ctx, hands.Config{HostID: "local", BundleSource: bundles}, hands.NewMock())
	if err != nil {
		return "", nil, err
	}
	handler, err := workers.SignedHandler(authority, check)
	if err != nil {
		workers.Close()
		return "", nil, err
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		workers.Close()
		return "", nil, err
	}
	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	go server.Serve(listener)
	stop := func() {
		_ = server.Close()
		workers.Close()
	}
	return "http://" + listener.Addr().String(), stop, nil
}
