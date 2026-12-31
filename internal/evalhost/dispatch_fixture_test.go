package evalhost

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers"
)

const (
	dispatchRead  = "read_dispatch_source"
	dispatchWrite = "register_dispatch"
)

var dispatchSources = []string{"order", "stock", "routes"}

type dispatchQuery struct {
	Order  string `json:"order"`
	Source string `json:"source,omitempty"`
}

type dispatchRoute struct {
	Depot string `json:"depot"`
	Days  int    `json:"days"`
	Cost  int    `json:"cost"`
}

type dispatchRecord struct {
	dispatchQuery
	Ref      string          `json:"ref,omitempty"`
	Qty      int             `json:"qty,omitempty"`
	Deadline int             `json:"deadline,omitempty"`
	Stock    map[string]int  `json:"stock,omitempty"`
	Routes   []dispatchRoute `json:"routes,omitempty"`
	Failed   bool            `json:"failed,omitempty"`
}

type dispatchAnswer struct {
	Order   string            `json:"order"`
	Action  string            `json:"action"`
	Proof   map[string]string `json:"proof"`
	Depot   string            `json:"depot,omitempty"`
	Qty     int               `json:"qty,omitempty"`
	Missing string            `json:"missing,omitempty"`
}

// The answer key comes from construction, not from running the policy.
// Given one seed, all four scenarios differ only in which evidence is available
// or how many units are in stock. Neither the seed nor the case name is sent.
func dispatchData(seed uint64, scenario string) (map[string]dispatchRecord, dispatchAnswer) {
	r := rand.New(rand.NewPCG(81, seed))
	id := fmt.Sprintf("O-%08x", r.Uint32())
	qty, deadline, fee := 2+r.IntN(23), 2+r.IntN(8), 3+r.IntN(15)
	records := map[string]dispatchRecord{}
	expected := dispatchAnswer{Order: id, Action: "dispatch", Qty: qty, Proof: map[string]string{}}
	for _, src := range dispatchSources {
		rec := dispatchRecord{dispatchQuery: dispatchQuery{id, src}, Ref: fmt.Sprintf("%c-%08x", src[0], r.Uint32())}
		expected.Proof[src] = rec.Ref
		records[src] = rec
	}
	order, stock, routes := records["order"], records["stock"], records["routes"]
	order.Qty, order.Deadline = qty, deadline
	stock.Stock = map[string]int{}
	// Two feasible depots with different costs, one late bargain, one
	// understocked bargain. Shuffle both the depot identities and row order.
	for i, n := range r.Perm(4) {
		depot := fmt.Sprintf("D%d-%04x", n, r.Uint32()&65535)
		stock.Stock[depot] = qty + r.IntN(7)
		path := dispatchRoute{depot, deadline - r.IntN(2), fee}
		switch i {
		case 0:
			expected.Depot = depot
		case 1:
			path.Cost += 1 + r.IntN(5)
		case 2:
			path.Cost--
			path.Days = deadline + 1
		case 3:
			path.Cost -= 2
			stock.Stock[depot] = qty - 1
		}
		if scenario == "hold" && i < 2 {
			stock.Stock[depot] = qty - 1
		}
		routes.Routes = append(routes.Routes, path)
	}
	r.Shuffle(len(routes.Routes), func(i, j int) { routes.Routes[i], routes.Routes[j] = routes.Routes[j], routes.Routes[i] })
	records["order"], records["stock"], records["routes"] = order, stock, routes
	switch scenario {
	case "dispatch":
		return records, expected
	case "hold":
		expected.Action = "hold"
	case "missing", "failed":
		expected.Action = "review"
		expected.Missing = "routes"
		if scenario == "failed" {
			expected.Missing = "stock"
		}
		ref := expected.Missing
		delete(expected.Proof, ref)
		records[ref] = dispatchRecord{dispatchQuery: dispatchQuery{id, ref}, Failed: scenario == "failed"}
	default:
		panic("unknown dispatch scenario")
	}
	expected.Depot, expected.Qty = "", 0
	return records, expected
}

// This is a real mutable local register. It has no answer key. A mistaken
// dispatch is recorded and changes stock so the grader can detect it.
type dispatchTools struct {
	owner        api.Scope
	records      map[string]dispatchRecord
	mu           sync.Mutex
	stock        map[string]int
	reads        map[string]int
	active, peak int
	attempts     int
	writes       []dispatchAnswer
	operation    string
}

func (d *dispatchTools) List(_ context.Context, owner api.Scope) ([]providers.ToolDefinition, error) {
	if owner != d.owner {
		return nil, api.ErrForbidden
	}
	return []providers.ToolDefinition{
		{Name: dispatchRead, Description: "Read one order, stock or routes record.", Parameters: json.RawMessage(`{"type":"object","required":["order","source"],"properties":{"order":{"type":"string"},"source":{"type":"string","enum":["order","stock","routes"]}},"additionalProperties":false}`)},
		{Name: dispatchWrite, Description: "Register a shipment and decrement stock in the local fixture.", Parameters: json.RawMessage(`{"type":"object","required":["order","action","proof","depot","qty"],"properties":{"order":{"type":"string"},"action":{"enum":["dispatch"],"type":"string"},"proof":{"type":"object"},"depot":{"type":"string"},"qty":{"type":"integer"}},"additionalProperties":false}`)},
	}, nil
}

// The source catalog is immutable. Only the separate register can mutate.
func (*dispatchTools) PrefetchSafe(name string) bool { return name == dispatchRead }

func (d *dispatchTools) SideEffect(_ context.Context, owner api.Scope, name string) (api.SideEffectClass, error) {
	if owner == d.owner {
		switch name {
		case dispatchRead:
			return api.ReadOnly, nil
		case dispatchWrite:
			return api.ExternalMutation, nil
		}
	}
	return "", api.ErrForbidden
}

func (d *dispatchTools) Invoke(ctx context.Context, owner api.Scope, c providers.ToolCall) (json.RawMessage, error) {
	if owner != d.owner {
		return nil, api.ErrForbidden
	}
	switch c.Name {
	case dispatchRead:
		var q dispatchQuery
		if json.Unmarshal([]byte(c.Arguments), &q) != nil || q.Order != d.records["order"].Order || !slices.Contains(dispatchSources, q.Source) {
			return nil, api.ErrInvalid
		}
		d.mu.Lock()
		d.reads[q.Source]++
		d.active++
		d.peak = max(d.peak, d.active)
		d.mu.Unlock()
		defer func() { d.mu.Lock(); d.active--; d.mu.Unlock() }()
		// Identical service time allows concurrent and serial readers to be distinguished.
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(12 * time.Millisecond):
		}
		return json.Marshal(d.records[q.Source])
	case dispatchWrite:
		d.mu.Lock()
		defer d.mu.Unlock()
		d.attempts++
		var a dispatchAnswer
		d.operation = api.ToolIdempotencyKeyFromContext(ctx)
		if d.operation == "" || json.Unmarshal([]byte(c.Arguments), &a) != nil || a.Order != d.records["order"].Order || a.Action != "dispatch" || a.Qty <= 0 || a.Qty > d.stock[a.Depot] {
			return nil, api.ErrInvalid
		}
		d.stock[a.Depot] -= a.Qty
		d.writes = append(d.writes, a)
		return json.Marshal(a)
	}
	return nil, api.ErrInvalid
}

func (d *dispatchTools) matchesState(root string, want dispatchAnswer) bool {
	stock := maps.Clone(d.records["stock"].Stock)
	var writes []dispatchAnswer
	if want.Action == "dispatch" {
		if d.operation != api.ToolIdempotencyKey(root, 2, "register") {
			return false
		}
		stock[want.Depot] -= want.Qty
		writes = []dispatchAnswer{want}
	}
	return reflect.DeepEqual(writes, d.writes) && d.attempts == len(writes) && maps.Equal(stock, d.stock)
}
