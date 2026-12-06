package providers

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestTokenPricingReceipts(t *testing.T) {
	u := Usage{InputTokens: 10, CachedPromptTokens: 3, OutputTokens: 2}
	p := TokenPricing{Input: 1_000_000, Cached: 500_000, Output: 2_000_000}
	for _, tc := range []struct {
		name            string
		usage           Usage
		want            int64
		priced, invalid bool
	}{
		{"round once", u.WithPricing(&p), 13, true, false},
		{"free", u.WithPricing(&TokenPricing{}), 0, true, false},
		{"unknown", u, 0, false, false},
		{"no receipt", Usage{}.WithPricing(&p), 0, false, false},
		{"large intermediate", Usage{InputTokens: math.MaxInt64}.WithPricing(&p), math.MaxInt64, true, false},
		{"overflow", Usage{OutputTokens: math.MaxInt64}.WithPricing(&p), 0, false, true},
		{"invalid cache", Usage{InputTokens: 2, CachedPromptTokens: 3}.WithPricing(&p), 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, priced, err := tc.usage.CostMicros()
			if got != tc.want || priced != tc.priced || (err != nil) != tc.invalid {
				t.Fatalf("cost=%d priced=%t err=%v", got, priced, err)
			}
		})
	}
	b, err := json.Marshal(u.WithPricing(&p))
	if err != nil {
		t.Fatal(err)
	}
	var wire Usage
	if err := json.Unmarshal(b, &wire); err != nil || wire != u {
		t.Fatal("tariff leaked into receipt", string(b), err)
	}
}

func TestEndpointTokenPricingConfiguration(t *testing.T) {
	for _, tc := range []struct {
		rates string
		valid bool
	}{
		{"input_micros_per_million: 10, cached_micros_per_million: 0, output_micros_per_million: 25", true},
		{"input_micros_per_million: 10, output_micros_per_million: 25", false},
		{"input_micros_per_million: -1, cached_micros_per_million: 0, output_micros_per_million: 25", false},
		{"input_micros_per_million: 0.5, cached_micros_per_million: 0, output_micros_per_million: 25", false},
		{"input_micros_per_million: 1, cached_micros_per_million: 0, output_micros_per_million: 25, currency: usd", false},
	} {
		e := config().Endpoints["a"]
		err := yaml.Unmarshal([]byte("pricing: {"+tc.rates+"}"), &e)
		if err == nil {
			err = e.Validate()
		}
		if (err == nil) != tc.valid || tc.valid && (e.Pricing == nil || e.Pricing.Output != 25) {
			t.Fatal(tc.rates, err)
		}
	}
}

func TestReceiptUsesPhysicalFallbackTariff(t *testing.T) {
	c := config()
	for name, rate := range map[string]int64{"a": 9_000_000, "b": 2_000_000} {
		e := c.Endpoints[name]
		e.Pricing = &TokenPricing{Input: rate}
		c.Endpoints[name] = e
	}
	r, err := NewRegistry(c)
	if err != nil {
		t.Fatal(err)
	}
	c.Endpoints["b"].Pricing.Input = 0
	target, err := r.Resolve(DotChat, func(t Target) bool { return t.Name == "b" })
	if err != nil {
		t.Fatal(err)
	}
	target.Endpoint.Pricing.Input = 0
	u := Usage{InputTokens: 4}.WithPricing(&TokenPricing{Input: 1})
	p, err := r.ChatFor(DotChat, map[string]ChatProvider{
		"a": scriptedStream{stream: func(context.Context, func(ChatDelta) error) error { return context.DeadlineExceeded }},
		"b": scriptedStream{stream: func(_ context.Context, emit func(ChatDelta) error) error { return emit(ChatDelta{Usage: &u}) }},
	})
	if err != nil {
		t.Fatal(err)
	}
	var receipt Usage
	err = p.Stream(t.Context(), ChatRequest{}, func(d ChatDelta) error { receipt = *d.Usage; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if cost, priced, err := receipt.CostMicros(); err != nil || !priced || cost != 8 {
		t.Fatal(cost, priced, err)
	}
}
