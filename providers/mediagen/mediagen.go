// Package mediagen integrates external asset generation services. Returned
// streams belong to the caller. They must be closed even on partial ingestion.
package mediagen

import (
	"context"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/providers"
)

type Reference struct {
	Name, MIMEType string
	Body           io.Reader
}

type Request struct {
	Modality, Prompt, AspectRatio, Size, Quality, Voice, OperationID string
	DurationSec                                                      int
	References                                                       []Reference
}

func (q Request) Validate() error { return validateRequest(q, q.Modality) }

type Asset struct {
	MIMEType string
	Body     io.ReadCloser
}

const (
	Pending   = "PENDING"
	Succeeded = "SUCCEEDED"
	Failed    = "FAILED"
)

type VideoStatus struct {
	State string
	Asset *Asset
}

type MediaGenProvider interface {
	GenerateImage(context.Context, Request) (Asset, error)
	EditImage(context.Context, Request) (Asset, error)
	GenerateAudioClip(context.Context, Request) (Asset, error)
	SubmitVideoJob(context.Context, Request) (string, error)
	GetVideoJobStatus(context.Context, string) (VideoStatus, error)
}

type Router struct {
	registry   *providers.Registry
	clients    map[string]*guardedMedia
	videoNames []string
}

func NewRouter(cfg providers.Config, client *http.Client, getenv func(string) string) (*Router, error) {
	plugins := plugin.NewRegistry()
	router, err := NewRouterWithPlugins(cfg, client, getenv, plugins)
	if err != nil {
		return nil, err
	}
	return router, plugins.Start(context.Background())
}

func NewRouterWithPlugins(cfg providers.Config, client *http.Client, getenv func(string) string, plugins *plugin.Registry) (*Router, error) {
	if plugins == nil {
		return nil, api.ErrInvalid
	}
	reg, err := providers.NewRegistry(cfg)
	if err != nil {
		return nil, err
	}
	if getenv == nil {
		getenv = os.Getenv
	}
	r := &Router{registry: reg, clients: make(map[string]*guardedMedia), videoNames: slices.Clone(cfg.Routes[providers.MediaVideo])}
	for _, role := range []providers.Role{providers.MediaImage, providers.MediaAudio, providers.MediaVideo} {
		for _, name := range cfg.Routes[role] {
			if r.clients[name] != nil {
				continue
			}
			if !providerID.MatchString(name) {
				return nil, api.ErrInvalid
			}
			ep := cfg.Endpoints[name]
			var p MediaGenProvider
			switch ep.Protocol {
			case "media-mock":
				p = Mock{}
			case "plugin-media":
				// Resolve the deployment's pre-registered adapter below.
			default:
				p, err = newHTTP(ep, client, getenv)
				if err != nil {
					return nil, err
				}
			}
			id := ep.PluginID
			if p != nil {
				a := mediaAdapter{providers.BuiltinBase("media", ep.Protocol, name), p}
				if err := plugins.Register(a, nil, plugin.WithTimeout(ep.Timeout)); err != nil {
					return nil, err
				}
				id = a.ID()
			}
			a, err := providers.ResolvePlugin[ProviderPlugin](plugins, id)
			if err != nil {
				return nil, err
			}
			g := &guardedMedia{r: plugins, id: id, p: a}
			if h, ok := p.(*httpProvider); ok {
				g.http = h
			}
			if ep.PluginID != "" {
				g.slots = make(chan struct{}, ep.MaxConcurrency)
				g.timeout = ep.Timeout
			}
			r.clients[name] = g
		}
	}
	return r, nil
}

func (r *Router) Resolve(modality string) (string, MediaGenProvider, error) {
	role := providers.MediaImage
	switch modality {
	case "image", "image_edit":
	case "video":
		role = providers.MediaVideo
	case "audio":
		role = providers.MediaAudio
	default:
		return "", nil, api.ErrInvalid
	}
	t, err := r.registry.Resolve(role, func(t providers.Target) bool {
		p := r.clients[t.Name].http
		return p == nil || p.ep.APIKeyEnv == "" || strings.TrimSpace(p.getenv(p.ep.APIKeyEnv)) != ""
	})
	if err != nil {
		return "", nil, err
	}
	return t.Name, r.clients[t.Name], nil
}

// Video pins polling to the endpoint that accepted the submission.
func (r *Router) Video(name string) (MediaGenProvider, error) {
	if !slices.Contains(r.videoNames, name) {
		return nil, providers.ErrUnavailable
	}
	return r.clients[name], nil
}

var providerID = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
var operationID = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$")
var voiceID = regexp.MustCompile("^[A-Za-z0-9._:-]{1,64}$")

func validSize(s string) bool {
	if s == "" || s == "auto" {
		return true
	}
	w, h, ok := strings.Cut(s, "x")
	width, e := strconv.Atoi(w)
	height, f := strconv.Atoi(h)
	return ok && e == nil && f == nil && w == strconv.Itoa(width) && h == strconv.Itoa(height) && width >= 16 && width <= 4096 && height >= 16 && height <= 4096
}

func validateRequest(q Request, kind string) error {
	if (q.Modality != "" && q.Modality != kind) || strings.TrimSpace(q.Prompt) == "" || !utf8.ValidString(q.Prompt) || len(q.Prompt) > 32000 || !operationID.MatchString(q.OperationID) || !validSize(q.Size) || len(q.References) > 8 {
		return api.ErrInvalid
	}
	if !slices.Contains([]string{"", "1:1", "16:9", "9:16", "3:2", "2:3", "4:3", "3:4"}, q.AspectRatio) || !slices.Contains([]string{"", "auto", "low", "medium", "high", "xhigh", "max", "standard", "hd"}, q.Quality) || (q.Voice != "" && !voiceID.MatchString(q.Voice)) {
		return api.ErrInvalid
	}
	switch kind {
	case "image_edit":
		if len(q.References) == 0 || q.Voice != "" {
			return api.ErrInvalid
		}
	case "image":
		if len(q.References) > 0 || q.Voice != "" {
			return api.ErrInvalid
		}
	case "audio":
		if utf8.RuneCountInString(q.Prompt) > 4096 || len(q.References) > 0 || q.Size != "" || q.AspectRatio != "" {
			return api.ErrInvalid
		}
	case "video":
		if len(q.References) > 1 {
			return api.ErrInvalid
		}
	default:
		return api.ErrInvalid
	}
	if q.DurationSec < 0 || q.DurationSec > 180 || (kind != "video" && kind != "audio" && q.DurationSec != 0) {
		return api.ErrInvalid
	}
	for _, ref := range q.References {
		if ref.Body == nil || !slices.Contains([]string{"image/png", "image/jpeg", "image/webp"}, ref.MIMEType) {
			return api.ErrInvalid
		}
	}
	return nil
}
