package openai

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/providers/internal/model"
)

func TestConnectBudgetBoundsDialAndEndsAtConnection(t *testing.T) {
	ep := model.Endpoint{Protocol: "openai-chat", Model: "test", MaxConcurrency: 1, BaseURL: "http://127.0.0.1", Timeout: 3 * time.Second, FirstTokenTimeout: time.Second, ConnectTimeout: 35 * time.Millisecond}
	waitForDial := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	defer waitForDial.CloseIdleConnections()
	client, err := New(ep, &http.Client{Transport: waitForDial}, nil)
	if err != nil {
		t.Fatal(err)
	}
	read := func(_ context.Context, r io.Reader) error { _, err := io.Copy(io.Discard, r); return err }
	err = client.request(t.Context(), "openai-chat", "/", struct{}{}, read)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dial returned %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(2 * ep.ConnectTimeout)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	ep.BaseURL = server.URL
	client, err = New(ep, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.request(t.Context(), "openai-chat", "/", struct{}{}, read); err != nil {
		t.Fatalf("established connection lost its response budget: %v", err)
	}
}
