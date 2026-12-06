// Package codemode runs short, synchronous JavaScript computations with explicitly granted tools.
package codemode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/dop251/goja"
	"github.com/dop251/goja/parser"
)

const MaxToolCalls = 25

var (
	ErrBudget = errors.New("code-mode budget exceeded")
	ErrScript = errors.New("code-mode script failed")
	ErrTool   = errors.New("code-mode tool failed")
	nameRE    = regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_.-]{0,127}$")
)

// Tool.Invoke must be the caller's normal validated, authorized and traced dispatch
// path, already bound to this run's tenant and user. Handlers must honor cancellation.
type Tool struct {
	Description string
	Parameters  json.RawMessage
	Invoke      func(context.Context, json.RawMessage) (json.RawMessage, error)
}

type Limits struct {
	Timeout        time.Duration
	MaxCalls       int
	MaxSourceBytes int
	MaxOutputBytes int
	MaxWorkers     int
}

type Result struct {
	Value   json.RawMessage `json:"value"`
	Console []string        `json:"console"`
	Calls   int             `json:"calls"`
}

type Executor struct {
	limits  Limits
	workers chan struct{}
}

// New applies defaults for individual zero values. An Executor can be shared by concurrent runs.
func New(l Limits) (*Executor, error) {
	if l.Timeout == 0 {
		l.Timeout = 2 * time.Second
	}
	if l.MaxCalls == 0 {
		l.MaxCalls = MaxToolCalls
	}
	if l.MaxSourceBytes == 0 {
		l.MaxSourceBytes = 64 << 10
	}
	if l.MaxOutputBytes == 0 {
		l.MaxOutputBytes = 64 << 10
	}
	if l.MaxWorkers == 0 {
		l.MaxWorkers = 16
	}
	if l.MaxCalls < 1 || l.MaxCalls > MaxToolCalls || l.Timeout < 0 || l.MaxSourceBytes < 1 || l.MaxOutputBytes < 1 || l.MaxWorkers < 1 || l.MaxWorkers > 1024 {
		return nil, fmt.Errorf("%w: invalid limits", ErrBudget)
	}
	return &Executor{limits: l, workers: make(chan struct{}, l.MaxWorkers)}, nil
}

func toolNames(allowed map[string]Tool) ([]string, error) {
	names := make([]string, 0, len(allowed))
	for name, tool := range allowed {
		if !nameRE.MatchString(name) || tool.Invoke == nil || !json.Valid(tool.Parameters) {
			return nil, fmt.Errorf("%w: invalid tool definition", ErrTool)
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

type invocation struct {
	vm               *goja.Runtime
	ctx              context.Context
	executor         *Executor
	stringify, parse goja.Callable
	remaining        int
	result           Result
	err              error
	replay           bool
}

func compile(source string) (*goja.Program, error) {
	// Compile before executing so syntax fallback never replays tool side effects.
	for _, candidate := range []string{source, "(function(){\n" + source + "\n})()"} {
		ast, err := goja.Parse("agent.js", candidate, parser.WithDisableSourceMaps)
		if err != nil {
			continue
		}
		program, err := goja.CompileAST(ast, true)
		if err == nil {
			return program, nil
		}
	}
	return nil, ErrScript
}

func (e *Executor) Run(parent context.Context, script string, allowed map[string]Tool) (Result, error) {
	return e.run(parent, script, allowed, nil)
}

// RunReplayable uses the same seed and time on each attempt at one durable
// script. Its callbacks finish before RunReplayable returns, including when
// their context is canceled, so callers can safely retire the step's state.
func (e *Executor) RunReplayable(parent context.Context, script string, allowed map[string]Tool, seed string, clock time.Time) (Result, error) {
	return e.run(parent, script, allowed, &replaySources{seed, clock})
}

func (e *Executor) run(parent context.Context, script string, allowed map[string]Tool, replay *replaySources) (Result, error) {
	if err := parent.Err(); err != nil {
		return Result{}, err
	}
	if len(script) > e.limits.MaxSourceBytes {
		return Result{}, fmt.Errorf("%w: source size", ErrBudget)
	}
	names, err := toolNames(allowed)
	if err != nil {
		return Result{}, err
	}
	ctx, cancel := context.WithTimeout(parent, e.limits.Timeout)
	defer cancel()
	program, err := compile(script)
	if err != nil {
		return Result{}, err
	}
	if err = ctx.Err(); err != nil {
		return Result{}, err
	}

	vm := goja.New()
	vm.SetParserOptions(parser.WithDisableSourceMaps)
	vm.SetMaxCallStackSize(256)
	if replay != nil {
		if err := replay.install(vm); err != nil {
			return Result{}, err
		}
	}
	watchDone := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		vm.Interrupt("code-mode deadline")
		close(watchDone)
	})
	defer func() {
		if !stop() {
			<-watchDone
		}
	}()

	builtins := vm.Get("JSON").ToObject(vm)
	// Charge each visited value before JSON.stringify builds the complete string.
	// Its replacer also bounds traversals of sparse arrays.
	encoder, err := vm.RunString(`(function(stringify){
		const over = {};
		return function(value, limit) {
			let cost = 0;
			try {
				return stringify(value, function(key, item) {
					cost += key.length + 1;
					if (typeof item === "string") cost += item.length;
					if (cost > limit + 1) throw over;
					return item;
				});
			} catch (error) {
				if (error === over) return null;
				throw error;
			}
		};
	})(JSON.stringify)`)
	if err != nil {
		if ctx.Err() != nil {
			return Result{}, ctx.Err()
		}
		return Result{}, ErrScript
	}
	stringify, _ := goja.AssertFunction(encoder)
	parse, _ := goja.AssertFunction(builtins.Get("parse"))
	s := &invocation{vm: vm, ctx: ctx, executor: e, stringify: stringify, parse: parse, remaining: e.limits.MaxOutputBytes, replay: replay != nil}
	table := vm.NewObject()
	if err := table.SetPrototype(nil); err != nil {
		return Result{}, err
	}
	for _, name := range names {
		tool := allowed[name]
		err := table.DefineDataProperty(name, vm.ToValue(func(c goja.FunctionCall) goja.Value {
			return s.invoke(tool, c.Argument(0))
		}), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_TRUE)
		if err != nil {
			return Result{}, err
		}
	}
	console := vm.NewObject()
	if err := console.SetPrototype(nil); err != nil {
		return Result{}, err
	}
	if err := console.Set("log", s.log); err != nil {
		return Result{}, err
	}
	if err := vm.Set("console", console); err != nil {
		return Result{}, err
	}
	if err := vm.Set("tools", table); err != nil {
		return Result{}, err
	}

	value, runErr := vm.RunProgram(program)
	if runErr == nil && ctx.Err() == nil && s.err == nil {
		if goja.IsUndefined(value) {
			value = goja.Null()
		}
		raw, encodeErr := s.encode(value)
		runErr = encodeErr
		if runErr == nil {
			if len(raw) > s.remaining {
				s.err = fmt.Errorf("%w: result size", ErrBudget)
			} else {
				s.result.Value = raw
			}
		}
	}
	if err := ctx.Err(); err != nil {
		if replay != nil && s.err != nil {
			return s.result, errors.Join(err, s.err)
		}
		return s.result, err
	}
	if s.err != nil {
		return s.result, s.err
	}
	if errors.Is(runErr, ErrBudget) {
		return s.result, ErrBudget
	}
	if runErr != nil {
		return s.result, ErrScript
	}
	return s.result, nil
}

// All calls into the VM stay on the Run goroutine except its documented Interrupt method.
func (s *invocation) encode(value goja.Value) (json.RawMessage, error) {
	data, err := s.stringify(goja.Undefined(), value, s.vm.ToValue(s.executor.limits.MaxOutputBytes))
	if err != nil || goja.IsUndefined(data) {
		return nil, ErrScript
	}
	if goja.IsNull(data) {
		return nil, ErrBudget
	}
	str, ok := data.(goja.String)
	if !ok {
		return nil, ErrScript
	}
	if str.Length() > s.executor.limits.MaxOutputBytes {
		return nil, ErrBudget
	}
	raw := json.RawMessage(str.String())
	if len(raw) > s.executor.limits.MaxOutputBytes {
		return nil, ErrBudget
	}
	return raw, nil
}

func (s *invocation) abort(err error) goja.Value {
	if s.err == nil {
		s.err = err
	}
	// An interrupt cannot be suppressed with a JS catch block.
	s.vm.Interrupt("code-mode aborted")
	panic(s.vm.NewTypeError("code-mode operation rejected"))
}

func (s *invocation) log(c goja.FunctionCall) goja.Value {
	var line strings.Builder
	for i, v := range c.Arguments {
		if i > 0 {
			line.WriteByte(' ')
		}
		var txt string
		if str, ok := v.(goja.String); ok {
			if str.Length() > s.remaining {
				return s.abort(ErrBudget)
			}
			txt = str.String()
		} else {
			raw, err := s.encode(v)
			if err != nil {
				return s.abort(err)
			}
			txt = string(raw)
		}
		if len(txt) > s.remaining-line.Len()-1 {
			return s.abort(ErrBudget)
		}
		line.WriteString(txt)
	}
	if line.Len()+1 > s.remaining {
		return s.abort(ErrBudget)
	}
	s.remaining -= line.Len() + 1
	s.result.Console = append(s.result.Console, line.String())
	return goja.Undefined()
}

func (s *invocation) invoke(tool Tool, v goja.Value) goja.Value {
	if err := s.ctx.Err(); err != nil {
		return s.abort(err)
	}
	if s.result.Calls >= s.executor.limits.MaxCalls {
		return s.abort(ErrBudget)
	}
	s.result.Calls++
	raw, err := s.encode(v)
	if err != nil {
		return s.abort(err)
	}
	if len(raw) == 0 || raw[0] != '{' || !json.Valid(raw) {
		return s.abort(ErrTool)
	}
	result, err := s.executor.call(s.ctx, tool, raw, s.replay)
	if err != nil {
		if s.replay {
			return s.abort(replayToolError{err})
		}
		return s.abort(ErrTool)
	}
	if len(result) > s.remaining {
		return s.abort(ErrBudget)
	}
	if !json.Valid(result) {
		return s.abort(ErrTool)
	}
	s.remaining -= len(result)
	// Parse in the guest realm. Go maps, slices and errors never cross this boundary.
	value, err := s.parse(goja.Undefined(), s.vm.ToValue(string(result)))
	if err != nil {
		return s.abort(ErrTool)
	}
	return value
}

type reply struct {
	data json.RawMessage
	err  error
}

func (e *Executor) call(ctx context.Context, tool Tool, args json.RawMessage, join bool) (json.RawMessage, error) {
	select {
	case e.workers <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	// A misbehaving handler can retain at most one worker slot per invocation;
	// it never touches the VM after its caller times out.
	done := make(chan reply, 1)
	go func() {
		defer func() {
			<-e.workers
		}()
		defer func() {
			if recover() != nil {
				done <- reply{err: ErrTool}
			}
		}()
		if err := ctx.Err(); err != nil {
			done <- reply{err: err}
			return
		}
		data, err := tool.Invoke(ctx, args)
		done <- reply{data, err}
	}()
	if join {
		r := <-done
		return r.data, r.err
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case r := <-done:
		return r.data, r.err
	}
}
