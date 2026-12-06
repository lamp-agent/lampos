package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/pkg/identity"
	"github.com/lamp-agent/lampos/pkg/telemetry"
)

// RunMedia owns one bounded polling lane per scheduler replica. Slow uploads
// cannot consume turn workers or delay cron, timers, and outbox delivery.
func RunMedia(ctx context.Context, interval time.Duration, batch int, poll func(context.Context) (bool, error), log *slog.Logger) {
	if interval <= 0 {
		interval = time.Second
	}
	if batch < 1 {
		batch = 16
	}
	for ctx.Err() == nil {
		for range batch {
			if ctx.Err() != nil {
				return
			}
			work, done := context.WithTimeout(ctx, 80*time.Second)
			found, err := poll(work)
			done()
			if err != nil && ctx.Err() == nil {
				log.Warn("media poll unavailable", "error_type", "media_poll")
			}
			if !found || err != nil {
				break
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
func mediaRuntimePoll(origin string, auth *identity.Authority) (func(context.Context) (bool, error), error) {
	u, err := url.Parse(origin)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") || (u.Scheme != "http" && u.Scheme != "https") || auth == nil {
		return nil, errors.New("invalid scheduler media runtime origin")
	}
	endpoint := strings.TrimSuffix(origin, "/") + "/internal/lamp/runtime/v1/PollMedia"
	client := &http.Client{Transport: telemetry.Transport(http.DefaultTransport), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return func(ctx context.Context) (bool, error) {
		token, err := auth.MintWorkload(identity.Runtime)
		if err != nil {
			return false, err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
		if err != nil {
			return false, err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := client.Do(req)
		if err != nil {
			return false, errors.New("media runtime unavailable")
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return false, errors.New("media runtime rejected poll")
		}
		var v struct {
			Claimed bool `json:"claimed"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1024)).Decode(&v); err != nil {
			return false, err
		}
		return v.Claimed, nil
	}, nil
}
