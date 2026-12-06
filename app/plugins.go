package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/lamp-agent/lampos/app/enrichers"
	"github.com/lamp-agent/lampos/pkg/plugin"
)

func configuredDestinations(config []enrichers.Destination) ([]enrichers.Destination, error) {
	if config != nil {
		return config, nil
	}
	raw := os.Getenv("LAMP_APP_CARD_DESTINATIONS")
	if raw == "" {
		return nil, nil
	}
	d := json.NewDecoder(bytes.NewBufferString(raw))
	d.DisallowUnknownFields()
	if d.Decode(&config) != nil || config == nil || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid application card destinations")
	}
	return config, nil
}

func closeCards(cards *enrichers.Registry) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return cards.Close(ctx)
}

// PluginDescriptors describes the active BFF registry in this process.
func (a *Server) PluginDescriptors(ctx context.Context) []plugin.Descriptor {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return slices.DeleteFunc(a.cards.List(ctx), func(d plugin.Descriptor) bool { return d.Kind != plugin.SlotBFFEnricher })
}

const inventoryPath = "/internal/v1/plugins"

func (a *Server) pluginInventory(verify func(string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !hasBearer(r.Header) || slices.ContainsFunc(appCredentialHeaders[:], func(name string) bool { return len(r.Header.Values(name)) > 0 }) ||
			verify(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")) != nil {
			problem(w, http.StatusUnauthorized, "gateway_workload_required")
			return
		}
		if r.URL.RawQuery != "" || r.URL.ForceQuery {
			problem(w, http.StatusBadRequest, "invalid_inventory_request")
			return
		}
		writeJSON(w, map[string]any{"plugins": a.PluginDescriptors(r.Context())})
	}
}

// Only add the BFF inventory to an authenticated, successful gateway listing.
// A pass-through proxy must not grant access when the gateway rejected a scope.
func (a *Server) adaptPluginResponse(resp *http.Response) error {
	if resp.Request.URL.Path != "/v1/agent-api/plugins" || resp.Request.Method != http.MethodGet || resp.StatusCode != http.StatusOK {
		return adaptResponse(resp)
	}
	defer resp.Body.Close()
	const max = 8 << 20
	b, err := io.ReadAll(io.LimitReader(resp.Body, max+1))
	var obj map[string]json.RawMessage
	var descriptors []json.RawMessage
	if err != nil || len(b) > max || json.Unmarshal(b, &obj) != nil || json.Unmarshal(obj["plugins"], &descriptors) != nil {
		return errors.New("invalid gateway plugin inventory")
	}
	type key struct {
		Kind    plugin.Kind `json:"kind"`
		ID      string      `json:"id"`
		Version string      `json:"version"`
	}
	indices := make(map[key]int, len(descriptors))
	for i, raw := range descriptors {
		var d key
		if json.Unmarshal(raw, &d) != nil || d.ID == "" {
			return errors.New("invalid plugin descriptor")
		}
		indices[d] = i
	}
	for _, d := range a.PluginDescriptors(resp.Request.Context()) {
		k := key{d.Kind, d.ID, d.Version}
		i, ok := indices[k]
		if !ok {
			// Fill incomplete gateway inventory from the active local adapter.
			k.Version = ""
			i, ok = indices[k]
		}
		if ok {
			var upstream struct {
				Health string `json:"health"`
			}
			if json.Unmarshal(descriptors[i], &upstream) != nil {
				return errors.New("invalid plugin health")
			}
			if upstream.Health == "unhealthy" {
				d.Health = "unhealthy"
			}
		}
		raw, err := json.Marshal(d)
		if err != nil {
			return err
		}
		if ok {
			descriptors[i] = raw
		} else {
			descriptors = append(descriptors, raw)
		}
	}
	obj["plugins"], err = json.Marshal(descriptors)
	if err != nil {
		return err
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return err
	}
	resp.Body = io.NopCloser(bytes.NewReader(data))
	resp.ContentLength = int64(len(data))
	resp.Header.Del("Content-Length")
	resp.Header.Del("ETag")
	resp.Header.Set("Cache-Control", "private, no-store")
	return nil
}
