package enrichers

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/app/stream"
	"github.com/lamp-agent/lampos/pkg/plugin"
	"github.com/lamp-agent/lampos/pkg/plugin/extension"
	"github.com/lamp-agent/lampos/pkg/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/structpb"
)

// Destination is a deployment grant. Installed manifests refer to its ID and
// transport, never to a URL, credentials or a gRPC method of their choosing.
// Use either an application ID or a tenant and Agent ID.
type Destination struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	URL      string `json:"url"`
	Method   string `json:"method,omitempty"`
	AppID    string `json:"app_id,omitempty"`
	TenantID string `json:"tenant_id,omitempty"`
	AgentID  string `json:"agent_id,omitempty"`
}

type destinationKey struct {
	scope extension.Scope
	id    string
}

type runtimeEnricher struct {
	gateway      gateway
	destinations map[destinationKey]Destination
	business     entry
	registry     *plugin.Registry
	client       *http.Client
}

func newRuntimeEnricher(g gateway, dests []Destination, r *Registry) (*runtimeEnricher, error) {
	// Separate from the gateway transport. No cookies, ambient proxy, service
	// credentials or propagated baggage travel to a remote card service.
	client := noRedirect(&http.Client{Transport: &http.Transport{DisableCompression: true, DisableKeepAlives: true, ResponseHeaderTimeout: 3 * time.Second, MaxResponseHeaderBytes: 32 << 10, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}})
	h := &runtimeEnricher{gateway: g, registry: r.plugins, business: r.entries["business"], destinations: map[destinationKey]Destination{}, client: client}
	for _, d := range dests {
		if d.AppID != "" && d.TenantID == "" {
			d.TenantID = "app." + d.AppID
		}
		key := destinationKey{scope: extension.Scope{TenantID: d.TenantID, AgentID: d.AgentID, AppID: d.AppID}, id: d.ID}
		if _, exists := h.destinations[key]; exists || !extension.ValidID(d.ID) || key.scope.Validate() != nil || !d.valid() {
			return nil, errors.New("invalid or duplicate scoped card destination")
		}
		h.destinations[key] = d
	}
	return h, nil
}

func (d Destination) valid() bool {
	u, err := fixedURL(d.URL)
	if err != nil || u.Scheme != "https" && !net.ParseIP(u.Hostname()).IsLoopback() {
		return false
	}
	switch d.Type {
	case api.RemoteHTTP:
		return d.Method == ""
	case api.RemoteGRPC:
		service, method, ok := strings.Cut(strings.TrimPrefix(d.Method, "/"), "/")
		return u.Path == "" && u.Port() != "" && strings.HasPrefix(d.Method, "/") && ok &&
			protoreflect.FullName(service).IsValid() && protoreflect.Name(method).IsValid()
	}
	return false
}

func (h *runtimeEnricher) Enrich(ctx context.Context, t stream.ParsedTag, s SessionContext) (*UICardPayload, error) {
	if !validCardType(t.Type) || !safeID.MatchString(t.Ref) || !validSession(s) {
		return nil, api.ErrInvalid
	}
	scope := extension.Scope{TenantID: s.TenantID, AgentID: s.AgentID}
	if s.AppID != "" {
		scope.AppID, scope.AgentID = s.AppID, ""
	}
	if scope.Validate() != nil {
		return nil, api.ErrForbidden
	}
	var list struct {
		Enrichers []extension.Enricher `json:"enrichers"`
	}
	// Read the routing rule for this session immediately before the RPC. A
	// later slot sees replacements or revocations without daemon reloads.
	if err := h.gateway.getLimit(ctx, s, "/v1/agent-api/plugins/cards?session_id="+url.QueryEscape(s.SessionID)+"&card_type="+url.QueryEscape(t.Type), &list, 16<<10); err != nil {
		return nil, err
	}
	var selected *extension.Enricher
	for i := range list.Enrichers {
		e := &list.Enrichers[i]
		if e.CardType != t.Type {
			continue
		}
		if selected != nil || e.Tag != "lamp-card" {
			return nil, api.ErrInvalid
		}
		selected = e
	}
	if selected == nil {
		// Keep the configured generic resolver only for unclaimed card types.
		if h.business.handler == nil {
			return nil, errors.New("unknown card type")
		}
		s.Authorization = ""
		return plugin.Invoke(ctx, h.registry, h.business.id, "enrich", func(ctx context.Context) (*UICardPayload, error) {
			return h.business.handler.Enrich(ctx, t, s)
		})
	}
	d, ok := h.destinations[destinationKey{scope, selected.Destination}]
	if !ok || d.Type != selected.Type {
		return nil, api.ErrForbidden
	}
	s.Authorization = ""
	return BusinessRPCEnricher{RPC: runtimeRPC{d, h.client, selected.Transform}}.Enrich(ctx, t, s)
}

type runtimeRPC struct {
	d         Destination
	client    *http.Client
	transform string
}

func (r runtimeRPC) Lookup(ctx context.Context, q BusinessQuery) (BusinessCard, error) {
	var card BusinessCard
	request, err := json.Marshal(q)
	if err != nil {
		return card, err
	}
	var response json.RawMessage
	switch r.d.Type {
	case api.RemoteHTTP:
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.d.URL, bytes.NewReader(request))
		if err != nil {
			return card, api.ErrInvalid
		}
		req.Header.Set("Content-Type", "application/json")
		telemetry.InjectTrace(ctx, req.Header)
		if err = readJSON(r.client, req, &response); err != nil {
			return card, err
		}
	case api.RemoteGRPC:
		response, err = r.grpc(ctx, request)
		if err != nil {
			return card, err
		}
	default:
		return card, api.ErrInvalid
	}
	if r.transform != "" {
		response, err = extension.Transform(ctx, r.transform, response)
		if err != nil {
			return card, err
		}
	}
	if len(response) > 256<<10 || json.Unmarshal(response, &card) != nil {
		return card, errors.New("invalid card RPC reply")
	}
	return card, nil
}

// Runtime gRPC card services implement a single operator-pinned unary method
// taking and returning google.protobuf.Struct, with the same fields as HTTP.
func (r runtimeRPC) grpc(ctx context.Context, request []byte) (json.RawMessage, error) {
	u, err := fixedURL(r.d.URL)
	if err != nil {
		return nil, err
	}
	var creds credentials.TransportCredentials = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if u.Scheme == "http" {
		creds = insecure.NewCredentials()
	} // validated literal loopback
	co, err := grpc.NewClient("passthrough:///"+u.Host, grpc.WithTransportCredentials(creds), grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithDisableServiceConfig(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(256<<10), grpc.MaxCallSendMsgSize(256<<10)))
	if err != nil {
		return nil, errors.New("card gRPC unavailable")
	}
	defer co.Close()
	var in, out structpb.Struct
	if protojson.Unmarshal(request, &in) != nil {
		return nil, api.ErrInvalid
	}
	parent, state := telemetry.Serialize(ctx)
	md := metadata.MD{}
	if parent != "" {
		md.Set("traceparent", parent)
	}
	if state != "" {
		md.Set("tracestate", state)
	}
	if err := co.Invoke(metadata.NewOutgoingContext(ctx, md), r.d.Method, &in, &out); err != nil {
		return nil, errors.New("card gRPC unavailable")
	}
	return protojson.Marshal(&out)
}
