package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestReplayableRealmSources(t *testing.T) {
	e := mustExecutor(t, Limits{})
	at := time.Date(2025, time.January, 1, 0, 7, 5, 123000000, time.UTC)
	const src = `return {
		times: [Date.now(), eval("Date.now()"), new Function("return new Date().getTime()")()],
		calendar: [Date(), new Date().toString(), new Date().getHours(), new Date().getTimezoneOffset()],
		parsed: [new Date(2025, 0, 1, 0, 7, 5, 123).getTime(), Date.parse("2025-01-01T00:07:05.123")],
		samples: [Math.random(), eval("Math.random()"), new Function("return Math.random()")()]
	};`
	run := func(seed string) Result {
		t.Helper()
		r, err := e.RunReplayable(context.Background(), src, nil, seed, at)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	one := run("first")
	if again := run("first"); string(again.Value) != string(one.Value) {
		t.Fatal("replay changed", string(one.Value), string(again.Value))
	}
	if other := run("second"); string(other.Value) == string(one.Value) {
		t.Fatal("different scripts share a random stream")
	}
	var actual struct {
		Times, Parsed []int64
		Calendar      []any
		Samples       []float64
	}
	if err := json.Unmarshal(one.Value, &actual); err != nil {
		t.Fatal(err)
	}
	for _, millis := range append(actual.Times, actual.Parsed...) {
		if millis != at.UnixMilli() {
			t.Fatalf("time %d differs from run time %d", millis, at.UnixMilli())
		}
	}
	if len(actual.Samples) != 3 || actual.Samples[0] == actual.Samples[1] || actual.Samples[1] == actual.Samples[2] {
		t.Fatal("random source did not advance", actual.Samples)
	}
	if len(actual.Calendar) != 4 || actual.Calendar[0] != actual.Calendar[1] || actual.Calendar[2] != float64(0) || actual.Calendar[3] != float64(0) {
		t.Fatal("calendar used host-local time", actual.Calendar)
	}
}

func TestReplayableHostErrorPreservesCauseAndRedactsMessage(t *testing.T) {
	e := mustExecutor(t, Limits{})
	sentinel := errors.New("private storage diagnostic")
	r, err := e.RunReplayable(context.Background(), `try { tools.fetch({}); } catch (e) { console.log(String(e)); }`, map[string]Tool{
		"fetch": fixture(func(context.Context, json.RawMessage) (json.RawMessage, error) { return nil, sentinel }),
	}, "call", time.Unix(1, 0))
	if !errors.Is(err, sentinel) || !errors.Is(err, ErrTool) || strings.Contains(err.Error()+strings.Join(r.Console, " "), sentinel.Error()) {
		t.Fatalf("cause preserved=%v, returned %v, console %v", errors.Is(err, sentinel), err, r.Console)
	}
}

func TestReplayableDateUsesRealmCreationIntrinsics(t *testing.T) {
	e := mustExecutor(t, Limits{})
	const script = `
		RegExp.prototype.exec = () => null;
		String.prototype.trim = () => "";
		globalThis.Number = () => NaN;
		return [new Date(100).getTime(), Date.parse("1970-01-01 00:00:01"), Date.parse("Jan 1 1970")];
	`
	result, err := e.RunReplayable(context.Background(), script, nil, "script", time.Unix(0, 0))
	if err != nil || string(result.Value) != "[100,1000,null]" {
		t.Fatalf("altered date policy: %s, %v", result.Value, err)
	}
}

func TestReplayableJoinsCanceledCallback(t *testing.T) {
	e := mustExecutor(t, Limits{})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := e.RunReplayable(ctx, `tools.wait({})`, map[string]Tool{
			"wait": fixture(func(toolCtx context.Context, _ json.RawMessage) (json.RawMessage, error) {
				close(started)
				<-toolCtx.Done()
				close(canceled)
				<-release
				return nil, toolCtx.Err()
			}),
		}, "call", time.Unix(1, 0))
		done <- err
	}()
	<-started
	cancel()
	<-canceled
	select {
	case err := <-done:
		close(release)
		t.Fatalf("returned before tool cleanup: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(release)
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback finished but script did not exit")
	}
}
