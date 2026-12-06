package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustExecutor(t *testing.T, l Limits) *Executor {
	t.Helper()
	e, err := New(l)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func fixture(f func(context.Context, json.RawMessage) (json.RawMessage, error)) Tool {
	return Tool{Description: "increment a number", Parameters: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`), Invoke: f}
}

func TestThreeCallsAndSignatures(t *testing.T) {
	e := mustExecutor(t, Limits{})
	var calls atomic.Int32
	allowed := map[string]Tool{"increment": fixture(func(_ context.Context, args json.RawMessage) (json.RawMessage, error) {
			calls.Add(1)
			var in struct {
				N int `json:"n"`
			}
			if err := json.Unmarshal(args, &in); err != nil {
				return nil, err
			}
			return json.Marshal(map[string]int{"n": in.N + 1})
		})}
	signatures, err := Signatures(allowed)
	if err != nil || !strings.Contains(signatures, "increment(args: { n: number; [key: string]: unknown; }): JSONValue;") {
		t.Fatal(signatures, err)
	}
	result, err := e.Run(context.Background(), `
let n = 0;
for (let i=0;i<3;i++){ n = tools.increment({n}).n; }
console.log("total", n);
return {total:n};
`, allowed)
	if err != nil || result.Calls != 3 || calls.Load() != 3 || string(result.Value) != `{"total":3}` || len(result.Console) != 1 || result.Console[0] != "total 3" {
		t.Fatalf("%+v calls=%d err=%v", result, calls.Load(), err)
	}
}

func TestRunBudgetsAndRecovery(t *testing.T) {
	e := mustExecutor(t, Limits{MaxOutputBytes: 128})
	grants := map[string]Tool{"increment": fixture(func(context.Context, json.RawMessage) (json.RawMessage, error) {
			return json.RawMessage("1"), nil
		})}
	for _, tc := range []struct {
		name, script string
		want error
	}{
		{"call count", "for(let i=0;i<26;i++) tools.increment({n:0});", ErrBudget},
		{"console bytes", `console.log("x".repeat(128))`, ErrBudget},
		{"result bytes", `"x".repeat(129)`, ErrBudget},
		{"ungranted", "tools.ungranted({});", ErrScript},
		{"wrong argument", "tools.increment(4);", ErrTool},
		{"missing host modules", `require("fs")`, ErrScript},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := e.Run(context.Background(), tc.script, grants)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v, want %v", err, tc.want)
			}
			if tc.name == "call count" && r.Calls != 25 {
				t.Fatalf("calls %d", r.Calls)
			}
		})
	}
	r, err := e.Run(context.Background(), `[typeof process,typeof require,typeof fetch,typeof tools.increment]`, nil)
	if err != nil || string(r.Value) != `["undefined","undefined","undefined","undefined"]` {
		t.Fatal(r, err)
	}
}

func TestInterruptBusyScript(t *testing.T) {
	e := mustExecutor(t, Limits{Timeout: 100 * time.Millisecond})
	if _, err := e.Run(context.Background(), "while(true){}", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want deadline exceeded", err)
	}
}

func TestCancellationDuringNativeTool(t *testing.T) {
	e := mustExecutor(t, Limits{Timeout: time.Second, MaxWorkers: 1})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	start, exited := make(chan struct{}), make(chan struct{})
	tool := fixture(func(ctx context.Context, _ json.RawMessage) (json.RawMessage, error) {
		close(start)
		<-ctx.Done()
		close(exited)
		return nil, ctx.Err()
	})
	done := make(chan error, 1)
	go func() {
		_, err := e.Run(ctx, "tools.block({})", map[string]Tool{"block": tool})
		done<-err
	}()
	select {
	case <-start:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case err:=<-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("run blocked")
	}
	select {
	case <-exited:
	case <-time.After(time.Second):
		t.Fatal("handler did not observe cancellation")
	}
}

func TestFreshConcurrentRealms(t *testing.T) {
	e := mustExecutor(t, Limits{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			script := fmt.Sprintf("if(globalThis.shared!==undefined) throw 1; globalThis.shared=%d; shared;", id)
			r, err := e.Run(context.Background(), script, nil)
			if err != nil || string(r.Value) != fmt.Sprint(id) {
				t.Errorf("id=%d value=%s err=%v", id, r.Value, err)
			}
		}(i)
	}
	wg.Wait()
}

func TestToolFailureDoesNotExposeGoError(t *testing.T) {
	e := mustExecutor(t, Limits{})
	const secret = "infrastructure diagnostic"
	r, err := e.Run(context.Background(), `try { tools.fail({}) } catch(e) { console.log(String(e)); }`, map[string]Tool{
		"fail": fixture(func(context.Context, json.RawMessage) (json.RawMessage, error) {
			return nil, errors.New(secret)
		}),
	})
	if !errors.Is(err, ErrTool) || strings.Contains(err.Error() + strings.Join(r.Console, "\n"), secret) {
		t.Fatal(r, err)
	}
}
