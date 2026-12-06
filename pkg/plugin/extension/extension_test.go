package extension_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
)

const sample = `id: shop.orders
version: 1.2.3-rc.1
tools:
  - type: HTTP_WEBHOOK
    name: order_status
    description: Read order status
    parameters_schema:
      type: object
      properties: {id: {type: string}}
      required: [id]
      additionalProperties: false
    endpoint_url: https://orders.example/read
    signing_secret: ORDERS
    side_effect_class: READ_ONLY
    transform: '({title: input.name})'
enrichers:
  - tag: lamp-card
    card_type: order
    type: GRPC_DYNAMIC
    destination: orders
    transform: '({status: input.state})'
triggers:
  - source: github
    transform: '({event: input.action})'
`

func TestPackageRoundTrip(t *testing.T) {
	m, err := extension.Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "shop.orders" || m.Tools[0].Type != api.RemoteHTTP || m.Enrichers[0].Type != api.RemoteGRPC || m.Triggers[0].Source != "github" {
		t.Fatalf("manifest %#v", m)
	}
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	again, err := extension.Parse(raw)
	if err != nil || !reflect.DeepEqual(m, again) {
		t.Fatalf("round trip: %v %#v", err, again)
	}
	result, err := extension.Transform(t.Context(), again.Tools[0].Transform, []byte(`{"name":"ready","private":"omitted"}`))
	if err != nil || string(result) != `{"title":"ready"}` {
		t.Fatalf("tool result %s %v", result, err)
	}
}

func TestStrictManifest(t *testing.T) {
	const trigger = `{"id":"demo","version":"1.0.0","triggers":[{"source":"chat","transform":"input"}]}`
	change := func(old, repl string) string {
		if !strings.Contains(sample, old) {
			t.Fatalf("invalid test replacement %q", old)
		}
		return strings.Replace(sample, old, repl, 1)
	}
	for _, document := range []string{
		"", "{}", strings.Repeat(" ", extension.MaxManifestBytes+1), sample + "---\n{}",
		sample + "id: other", sample + "ID: other", sample + "agent_id: other", sample + "other: value", sample + "scope: null",
		change("shop.orders", "&a shop.orders"), change("shop.orders", "!!str shop.orders"),
		change("1.2.3-rc.1", "one"), change("lamp-card", "lamp-code"), change("card_type: order", "card_type: tool_result"),
		change("destination: orders", "destination: https://orders.example/read"), change("input.state", "process.env"),
		change("READ_ONLY", "UNKNOWN"), change("type: object", "type: object\n      $ref: https://other.invalid/schema"),
		change("type: object", "type: object\n      properties: {}"), change("type: string", "type: unknown"),
		change("name: order_status", "name: order_status\n    name: other"), change("input.name", "input.name.repeat(500)"),
		change("source: github", "source: bad value"), sample + "  - {source: github, transform: input}",
		strings.Replace(trigger, `"id":"demo"`, `"id":"demo","\u0069d":"other"`, 1),
		strings.Replace(trigger, `"source"`, `"ſource"`, 1), change("1.2.3-rc.1", "1.2.3-rc.01"),
		strings.Replace(trigger, `"source"`, `"source":"other","source"`, 1),
		strings.Replace(trigger, `"transform"`, `"Transform"`, 1), strings.Replace(trigger, `"input"`, `""`, 1),
	} {
		if _, err := extension.Parse([]byte(document)); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted invalid document %.160s: %v", document, err)
		}
	}
}

func TestScopeAndUniqueContributions(t *testing.T) {
	for _, s := range []extension.Scope{{TenantID: "tenant", AgentID: "research"}, {TenantID: "app.store", AppID: "store"}} {
		if err := s.Validate(); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []extension.Scope{{}, {TenantID: "tenant"}, {AgentID: "research"}, {TenantID: "app.other", AppID: "store"}, {TenantID: "app.store", AppID: "store", AgentID: "research"}, {TenantID: "tenant", AgentID: "../other"}} {
		if !errors.Is(s.Validate(), api.ErrInvalid) {
			t.Errorf("accepted scope %+v", s)
		}
	}
	m, err := extension.Parse([]byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*extension.Manifest){
		func(m *extension.Manifest) { m.Tools = append(m.Tools, m.Tools[0]) },
		func(m *extension.Manifest) { m.Enrichers = append(m.Enrichers, m.Enrichers[0]) },
		func(m *extension.Manifest) { m.Triggers = append(m.Triggers, m.Triggers[0]) },
		func(m *extension.Manifest) {
			for i := range 30 {
				m.Triggers = append(m.Triggers, extension.Trigger{Source: fmt.Sprint(i), Transform: "input"})
			}
		},
	} {
		copy := m
		edit(&copy)
		if copy.Validate() == nil {
			t.Fatal("accepted conflicting or oversized manifest")
		}
	}
}

func TestTransformLanguageAndLimits(t *testing.T) {
	payload := json.RawMessage(`{"items":[{"name":"lamp","ok":true}],"caption":"灯"}`)
	v, err := extension.Transform(t.Context(), `({name: input.items[0].name, tags: [input["caption"],input.items[0].ok ? "ok":"miss"], extra: null})`, payload)
	if err != nil || string(v) != `{"extra":null,"name":"lamp","tags":["灯","ok"]}` {
		t.Fatalf("result %s %v", v, err)
	}
	if copy, err := extension.Transform(t.Context(), "", payload); err != nil || !bytes.Equal(copy, payload) || &copy[0] == &payload[0] {
		t.Fatal("missing transform must preserve separate result bytes")
	}
	for _, src := range []string{
		"require('fs')", "fetch('https://example.invalid')", "globalThis", "eval('1')", "input.constructor", "input['__proto__']",
		"({get data(){return 1}})", "({[input.key]:1})", "({x:1,x:2})", "({...input})", "input.name = 'x'", "input[input.key]",
		"(() => {while(true){}})()", "new Array(1e9)", "'a'.repeat(1e9)", "[...input]", "input.x+input.x", "1e400", "input.missing.x",
		"input" + strings.Repeat(".deep", 13), "[" + strings.Repeat("input,", 17) + "]", "[" + strings.Repeat("1,", 128) + "]", strings.Repeat(" ", extension.MaxSourceBytes) + "input",
	} {
		got, err := extension.Transform(t.Context(), src, payload)
		if got != nil || !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted %.40s = %q, err %v", src, got, err)
		}
	}
	for _, raw := range []string{
		`{"x":1,"x":2}`, `{"n":9007199254740993}`, `{bad}`, strings.Repeat("[", 17) + "0" + strings.Repeat("]", 17),
		"[" + strings.Repeat("1,", 2047) + "1]", `"` + strings.Repeat("a", extension.MaxPayloadBytes) + `"`,
	} {
		if _, err := extension.Transform(t.Context(), "input", []byte(raw)); !errors.Is(err, api.ErrInvalid) {
			t.Errorf("accepted invalid payload %.40s: %v", raw, err)
		}
	}
	if _, err := extension.Transform(t.Context(), "[input,input]", []byte(`"`+strings.Repeat("x", 18000)+`"`)); !errors.Is(err, api.ErrInvalid) {
		t.Error("accepted oversized output")
	}
}

func TestTransformCancellationAndConcurrentIsolation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := extension.Transform(ctx, "input", []byte("{}")); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	ctx, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	if _, err := extension.Transform(ctx, "input", []byte("{}")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			in := fmt.Sprintf(`{"owner":%d}`, i)
			got, err := extension.Transform(t.Context(), "({owner:input.owner})", []byte(in))
			if err != nil || string(got) != in {
				t.Errorf("want %s got %s err %v", in, got, err)
			}
		}()
	}
	wg.Wait()
}
