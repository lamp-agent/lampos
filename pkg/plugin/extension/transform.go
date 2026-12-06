package extension

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/dop251/goja"
	"github.com/dop251/goja/ast"
	"github.com/dop251/goja/parser"
	"github.com/lamp-agent/lampos/api"
)

// The VM has no general heap governor. Admit only an acyclic projection with
// statically bounded work and fan-out, not arbitrary JS with just a timer.
const (
	MaxSourceBytes   = 2 << 10
	MaxPayloadBytes  = 32 << 10
	TransformTimeout = 100 * time.Millisecond
)

var (
	transformSlots = make(chan struct{}, 8)
	errTransform   = fmt.Errorf("%w: extension transform", api.ErrInvalid)
)

// A Program is immutable and may be shared between fresh goja runtimes.
// This cache holds neither input data nor execution state.
var programs = struct {
	sync.Mutex
	items map[string]*goja.Program
}{items: make(map[string]*goja.Program)}

func validOptionalTransform(src string) bool {
	if src == "" {
		return true
	}
	_, err := compile(src)
	return err == nil
}

func compile(src string) (p *goja.Program, err error) {
	// Compiler diagnostics may include source text. Do not propagate them.
	defer func() {
		if recover() != nil {
			p, err = nil, errTransform
		}
	}()
	if len(src) == 0 || len(src) > MaxSourceBytes || !utf8.ValidString(src) {
		return nil, errTransform
	}
	programs.Lock()
	p = programs.items[src]
	programs.Unlock()
	if p != nil {
		return p, nil
	}
	tree, err := parser.ParseFile(nil, "projection.js", "("+src+"\n)", 0, parser.WithDisableSourceMaps)
	if err != nil || len(tree.Body) != 1 {
		return nil, errTransform
	}
	stmt, ok := tree.Body[0].(*ast.ExpressionStatement)
	if !ok || !new(projection).accept(stmt.Expression, 1) {
		return nil, errTransform
	}
	p, err = goja.CompileAST(tree, true)
	if err != nil {
		return nil, errTransform
	}
	programs.Lock()
	if len(programs.items) >= 128 {
		clear(programs.items)
	}
	programs.items[src] = p
	programs.Unlock()
	return p, nil
}

type projection struct{ nodes, refs int }

func field(name string) bool {
	return name != "" && name != "__proto__" && name != "prototype" && name != "constructor"
}

// No calls, getters, spreads, assignments, functions, loops, computed keys,
// coercing arithmetic, template expansion or access to any global but input.
func (p *projection) accept(expr ast.Expression, depth int) bool {
	p.nodes++
	if p.nodes > 128 || depth > 12 {
		return false
	}
	next := func(e ast.Expression) bool { return p.accept(e, depth+1) }
	switch v := expr.(type) {
	case *ast.Identifier:
		p.refs++
		return v.Name.String() == "input" && p.refs <= 16
	case *ast.DotExpression:
		return field(v.Identifier.Name.String()) && next(v.Left)
	case *ast.BracketExpression:
		switch key := v.Member.(type) {
		case *ast.StringLiteral:
			return field(key.Value.String()) && next(v.Left)
		case *ast.NumberLiteral:
			_, err := strconv.ParseUint(key.Literal, 10, 16)
			return err == nil && next(v.Left)
		}
	case *ast.ConditionalExpression:
		return next(v.Test) && next(v.Consequent) && next(v.Alternate)
	case *ast.ObjectLiteral:
		seen := map[string]bool{}
		for _, raw := range v.Value {
			prop, ok := raw.(*ast.PropertyKeyed)
			if !ok || prop.Computed || prop.Kind != ast.PropertyKindValue {
				return false
			}
			key, ok := prop.Key.(*ast.StringLiteral)
			if !ok || !field(key.Value.String()) || seen[key.Value.String()] || !next(prop.Value) {
				return false
			}
			seen[key.Value.String()] = true
		}
		return true
	case *ast.ArrayLiteral:
		for _, entry := range v.Value {
			if !next(entry) {
				return false
			}
		}
		return true
	case *ast.NullLiteral, *ast.BooleanLiteral, *ast.StringLiteral:
		return true
	case *ast.NumberLiteral:
		n, err := strconv.ParseFloat(v.Literal, 64)
		return err == nil && math.Abs(n) < 1<<53
	}
	return false
}

// Transform evaluates an installed projection against JSON input in a fresh
// runtime. An absent projection preserves the exact payload and its numbers.
// Hosts apply this only to remote results or incoming event data, never grants.
func Transform(ctx context.Context, source string, payload json.RawMessage) (result json.RawMessage, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if source == "" {
		return bytes.Clone(payload), nil
	}
	if len(payload) > MaxPayloadBytes || !utf8.Valid(payload) || !json.Valid(payload) {
		return nil, errTransform
	}
	ctx, cancel := context.WithTimeout(ctx, TransformTimeout)
	defer cancel()
	select {
	case transformSlots <- struct{}{}:
		defer func() { <-transformSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() {
		if recover() != nil {
			result, err = nil, errTransform
		}
		if ctx.Err() != nil {
			result, err = nil, ctx.Err()
		}
	}()
	program, err := compile(source)
	if err != nil {
		return nil, err
	}
	// Validate depth, precision and duplicate keys before allocating VM data.
	if _, err := jsonTree(ctx, payload, 2048, 16); err != nil {
		return nil, errTransform
	}
	vm := goja.New()
	vm.SetMaxCallStackSize(32)
	stop := context.AfterFunc(ctx, func() { vm.Interrupt(ctx.Err()) })
	defer stop()
	// Build native JS data. No Go object, callback, module or I/O API is bound.
	parse, _ := goja.AssertFunction(vm.Get("JSON").ToObject(vm).Get("parse"))
	input, err := parse(goja.Undefined(), vm.ToValue(string(payload)))
	if err != nil || vm.Set("input", input) != nil {
		return nil, errTransform
	}
	value, err := vm.RunProgram(program)
	if err != nil || goja.IsUndefined(value) {
		return nil, errTransform
	}
	wire, err := json.Marshal(value.Export())
	if err != nil || len(wire) > MaxPayloadBytes {
		return nil, errTransform
	}
	return wire, nil
}

// jsonTree is called only for json.Valid documents. Bound the original tree
// before any unmarshal can discard duplicate object members or lose precision.
func jsonTree(ctx context.Context, raw []byte, left, depth int) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var read func(int) (any, error)
	read = func(d int) (any, error) {
		left--
		if d <= 0 || left < 0 || ctx.Err() != nil {
			return nil, api.ErrInvalid
		}
		token, err := dec.Token()
		if err != nil {
			return nil, api.ErrInvalid
		}
		switch token {
		case json.Delim('{'):
			obj := map[string]any{}
			for dec.More() {
				k, err := dec.Token()
				name, ok := k.(string)
				if _, found := obj[name]; found || !ok || err != nil {
					return nil, api.ErrInvalid
				}
				v, err := read(d - 1)
				if err != nil {
					return nil, err
				}
				obj[name] = v
			}
			_, err = dec.Token()
			return obj, err
		case json.Delim('['):
			items := []any{}
			for dec.More() {
				v, err := read(d - 1)
				if err != nil {
					return nil, err
				}
				items = append(items, v)
			}
			_, err = dec.Token()
			return items, err
		default:
			if number, ok := token.(json.Number); ok {
				f, err := number.Float64()
				if err != nil || math.Abs(f) >= 1<<53 {
					return nil, api.ErrInvalid
				}
			}
			return token, nil
		}
	}
	return read(depth)
}
