// Package search adapts deployment-configured web search services.
package search

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

type Endpoint struct {
	Protocol  string `yaml:"protocol"`
	PluginID  string `yaml:"plugin_id"`
	URL       string `yaml:"url"`
	APIKeyEnv string `yaml:"api_key_env"`
}

type Request struct {
	Query      string `json:"query"`
	MaxResults int    `json:"max_results"`
	TimeRange  string `json:"time_range,omitempty"`
	Topic      string `json:"topic,omitempty"`
}

// Normalize makes equivalent filters agree on the wire and in the cache.
func (r Request) Normalize() (Request, error) {
	r.Query = strings.TrimSpace(r.Query)
	if r.MaxResults == 0 {
		r.MaxResults = 5
	}
	if r.TimeRange == "" {
		r.TimeRange = "any"
	}
	if r.Topic == "" {
		r.Topic = "general"
	}
	if r.Query == "" || !utf8.ValidString(r.Query) || utf8.RuneCountInString(r.Query) > 512 ||
		strings.IndexFunc(r.Query, unicode.IsControl) >= 0 || r.MaxResults < 1 || r.MaxResults > 10 ||
		!slices.Contains([]string{"any", "day", "week", "month", "year"}, r.TimeRange) ||
		!slices.Contains([]string{"general", "news"}, r.Topic) {
		return Request{}, fmt.Errorf("%w: invalid web search query or filters", api.ErrInvalid)
	}
	return r, nil
}

type Result struct {
	Title       string  `json:"title"`
	URL         string  `json:"url"`
	Snippet     string  `json:"snippet"`
	PublishedAt string  `json:"published_at,omitempty"`
	Domain      string  `json:"domain,omitempty"`
	Score       float64 `json:"score,omitempty"`
}

type Provider interface {
	Search(context.Context, Request) ([]Result, error)
}

type ProviderPlugin interface {
	plugin.Plugin
	Provider
}

type searchAdapter struct {
	plugin.Base
	chain  *Chain
	config backend
}

func (a searchAdapter) Search(ctx context.Context, r Request) ([]Result, error) {
	return a.chain.call(ctx, a.config, r)
}

type route struct {
	protocol string
	id       string
	provider ProviderPlugin
}

type backend struct {
	protocol string
	url      *url.URL
	keyEnv   string
}

// Chain attempts only the endpoints declared by the deployment, in order.
type Chain struct {
	backends []route
	plugins  *plugin.Registry
	client   *http.Client
	getenv   func(string) string
	logger   *slog.Logger
}

var envName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func parseEndpoint(e Endpoint) (backend, error) {
	b := backend{protocol: e.Protocol, keyEnv: e.APIKeyEnv}
	if e.Protocol == "plugin-search" {
		if strings.TrimSpace(e.PluginID) == "" || e.URL != "" || e.APIKeyEnv != "" {
			return b, api.ErrInvalid
		}
		return b, nil
	}
	if e.PluginID != "" {
		return b, api.ErrInvalid
	}
	base, path := e.URL, "/search"
	switch e.Protocol {
	case "mock":
		if base != "" || b.keyEnv != "" {
			return b, api.ErrInvalid
		}
		return b, nil
	case "searxng":
		if base == "" || b.keyEnv != "" {
			return b, api.ErrInvalid
		}
	case "tavily", "brave":
		if !envName.MatchString(b.keyEnv) {
			return b, api.ErrInvalid
		}
		if e.Protocol == "brave" {
			path = "/res/v1/web/search"
			if base == "" {
				base = "https://api.search.brave.com"
			}
		} else if base == "" {
			base = "https://api.tavily.com"
		}
	default:
		return b, api.ErrInvalid
	}
	u, err := url.Parse(base)
	if err != nil || len(base) > 4096 || strings.ContainsAny(base, "?#\\") || u.Hostname() == "" || u.User != nil ||
		(u.Scheme != "https" && u.Scheme != "http") {
		return b, api.ErrInvalid
	}
	if u.Path == "" || u.Path == "/" {
		u.Path = path
	}
	if b.keyEnv != "" && u.Scheme != "https" {
		ip, err := netip.ParseAddr(u.Hostname())
		if err != nil || !ip.IsLoopback() {
			return b, api.ErrInvalid
		}
	}
	b.url = u
	return b, nil
}

func (e Endpoint) Validate() error { _, err := parseEndpoint(e); return err }

func NewChain(endpoints []Endpoint, client *http.Client, getenv func(string) string, logger *slog.Logger) (*Chain, error) {
	r := plugin.NewRegistry()
	chain, err := NewChainWithPlugins(endpoints, client, getenv, logger, r)
	if err != nil {
		return nil, err
	}
	return chain, r.Start(context.Background())
}

func NewChainWithPlugins(endpoints []Endpoint, client *http.Client, getenv func(string) string, logger *slog.Logger, plugins *plugin.Registry) (*Chain, error) {
	if plugins == nil {
		return nil, api.ErrInvalid
	}
	if len(endpoints) == 0 || len(endpoints) > 16 {
		return nil, fmt.Errorf("%w: search requires an ordered list of 1 to 16 providers", api.ErrInvalid)
	}
	c := http.Client{Timeout: 8 * time.Second}
	if client != nil {
		c = *client
	}
	c.Jar = nil
	c.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if getenv == nil {
		getenv = os.Getenv
	}
	if logger == nil {
		logger = slog.Default()
	}
	out := &Chain{client: &c, getenv: getenv, logger: logger, plugins: plugins}
	for i, ep := range endpoints {
		b, err := parseEndpoint(ep)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid search provider at position %d", err, i+1)
		}
		id := ep.PluginID
		if id == "" {
			a := searchAdapter{providers.BuiltinBase("search", ep.Protocol, fmt.Sprint(i)), out, b}
			if err := plugins.Register(a, nil, plugin.WithTimeout(8*time.Second)); err != nil {
				return nil, err
			}
			id = a.ID()
		}
		p, err := providers.ResolvePlugin[ProviderPlugin](plugins, id)
		if err != nil {
			return nil, err
		}
		out.backends = append(out.backends, route{ep.Protocol, id, p})
	}
	return out, nil
}

func (c *Chain) Search(ctx context.Context, r Request) ([]Result, error) {
	return c.SearchFiltered(ctx, r, nil)
}

// SearchFiltered lets the caller apply its link policy before filling the result limit.
func (c *Chain) SearchFiltered(ctx context.Context, r Request, filter func(Result) (Result, bool)) ([]Result, error) {
	if err := model.RequireLiveEndpoint(ctx); err != nil {
		return nil, err
	}
	r, err := r.Normalize()
	if err != nil {
		return nil, err
	}
	for i, b := range c.backends {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Reserve time for explicitly configured alternatives. An unresponsive
		// first endpoint cannot consume the caller's entire deadline.
		timeout := 8 * time.Second
		if dl, ok := ctx.Deadline(); ok {
			timeout = min(timeout, time.Until(dl)/time.Duration(len(c.backends)-i))
		}
		attempt, stop := context.WithTimeout(ctx, timeout)
		rows, err := plugin.Invoke(attempt, c.plugins, b.id, "search", func(ctx context.Context) ([]Result, error) {
			if b.protocol == "plugin-search" {
				ctx = model.PluginContext(ctx)
			}
			return b.provider.Search(ctx, r)
		})
		if errors.Is(err, context.DeadlineExceeded) || err == nil && errors.Is(attempt.Err(), context.DeadlineExceeded) {
			err = transportFailure(b.protocol, context.DeadlineExceeded)
		}
		stop()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			if fault.CanRetry(fault.Transport(err)) && i+1 < len(c.backends) {
				var f *providerFailure
				status := 0
				if errors.As(err, &f) {
					status = f.status
				}
				c.logger.WarnContext(ctx, "search provider fallback", "provider", b.protocol, "next_provider", c.backends[i+1].protocol, "status", status)
				if waitErr := fault.WaitForAlternate(ctx, i); waitErr != nil {
					return nil, waitErr
				}
				continue
			}
			return nil, err
		}
		accepted := make([]Result, 0, r.MaxResults)
		for _, row := range rows {
			u, err := url.Parse(row.URL)
			if err != nil || len(row.URL) > 4096 || u.Hostname() == "" || u.User != nil || (u.Scheme != "https" && u.Scheme != "http") {
				continue
			}
			row.Domain = strings.ToLower(u.Hostname())
			if filter != nil {
				var ok bool
				row, ok = filter(row)
				if !ok {
					continue
				}
			}
			accepted = append(accepted, row)
			if len(accepted) == r.MaxResults {
				break
			}
		}
		return accepted, nil
	}
	return nil, errors.New("no search provider available")
}

func fixture(r Request) []Result {
	key := sha256.Sum256([]byte(r.Query))
	return []Result{{Title: "lamp search fixture", URL: fmt.Sprintf("https://example.org/search-fixture/%x", key[:8]), Snippet: "Deterministic fixture result."}}
}
