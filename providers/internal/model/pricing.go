package model

import (
	"errors"
	"math/big"
)

// TokenPricing is an operator's tariff for one physical endpoint, in micro-USD
// per million tokens. A nil tariff means unknown. A zero tariff means free.
type TokenPricing struct {
	Input  int64 `yaml:"input_micros_per_million"`
	Cached int64 `yaml:"cached_micros_per_million"`
	Output int64 `yaml:"output_micros_per_million"`
}

func (p TokenPricing) valid() bool {
	return p.Input >= 0 && p.Cached >= 0 && p.Output >= 0
}

// Require explicit zeroes so a missing rate cannot silently underbill a run.
func (p *TokenPricing) UnmarshalYAML(decode func(any) error) error {
	// Decoding straight into int64 would truncate YAML floating-point values.
	var rates map[string]any
	if err := decode(&rates); err != nil {
		return err
	}
	rate := func(key string) (int64, bool) {
		switch v := rates[key].(type) {
		case int:
			return int64(v), v >= 0
		case int64:
			return v, v >= 0
		default:
			return 0, false
		}
	}
	in, okIn := rate("input_micros_per_million")
	cached, okCached := rate("cached_micros_per_million")
	out, okOut := rate("output_micros_per_million")
	if len(rates) != 3 || !okIn || !okCached || !okOut {
		return errors.New("token pricing requires explicit non-negative integer input, cached and output rates")
	}
	*p = TokenPricing{Input: in, Cached: cached, Output: out}
	return nil
}

func (p *TokenPricing) Clone() *TokenPricing {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// WithPricing applies the tariff of the endpoint that produced the receipt.
// Keep empty responses empty for the router's pre-commit retry check.
func (u Usage) WithPricing(p *TokenPricing) Usage {
	u.priced, u.pricing = false, TokenPricing{}
	if p != nil && (u.InputTokens > 0 || u.OutputTokens > 0) {
		u.priced, u.pricing = true, *p
	}
	return u
}

// CostMicros rounds half up once per physical receipt. Intermediates can
// exceed int64 even when the final price fits.
func (u Usage) CostMicros() (micros int64, priced bool, err error) {
	if err := u.ValidateAfter(Usage{}); err != nil {
		return 0, false, err
	}
	if !u.priced {
		return 0, false, nil
	}
	if !u.pricing.valid() {
		return 0, false, errors.New("negative token price")
	}
	var amount, subtotal big.Int
	add := func(tokens, rate int64) {
		subtotal.Mul(big.NewInt(tokens), big.NewInt(rate))
		amount.Add(&amount, &subtotal)
	}
	add(u.InputTokens-u.CachedPromptTokens, u.pricing.Input)
	add(u.CachedPromptTokens, u.pricing.Cached)
	add(u.OutputTokens, u.pricing.Output)
	amount.Add(&amount, big.NewInt(500_000))
	amount.Quo(&amount, big.NewInt(1_000_000))
	if !amount.IsInt64() {
		return 0, false, errors.New("token receipt cost exceeds int64")
	}
	return amount.Int64(), true, nil
}
