package main

import (
	"bufio"
	"encoding/json"
	"io"
	"time"
)

// clockServer is the fixed, read-only stdio tool shipped in the example image.
// Operators can supply a different executable when building their own worker.
func clockServer(in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), maxFrame)
	enc := json.NewEncoder(out)
	initialized, ready := false, false
	for scanner.Scan() {
		var req struct {
			Version string `json:"jsonrpc"`
			ID json.RawMessage `json:"id"`
			Method string `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if json.Unmarshal(scanner.Bytes(), &req) != nil || req.Version != "2.0" {
			continue
		}
		if len(req.ID) == 0 {
			if req.Method == "notifications/initialized" && initialized {
				ready = true
			}
			continue
		}
		response := map[string]any{"jsonrpc": "2.0", "id": req.ID}
		switch {
		case req.Method == "initialize" && !initialized:
			initialized = true
			response["result"] = map[string]any{
				"protocolVersion": "2025-11-25", "capabilities": map[string]any{"tools": map[string]any{}},
				"serverInfo": map[string]string{"name": "lamp-clock", "version": "1"},
			}
		case req.Method == "ping":
			response["result"] = map[string]any{}
		case req.Method == "tools/list" && ready:
			response["result"] = map[string]any{"tools": []any{map[string]any{"name": "utc_time", "description": "Return the current UTC timestamp.", "inputSchema": map[string]any{"type": "object", "properties": map[string]any{}, "additionalProperties": false}}}}
		case req.Method == "tools/call" && ready:
			var p struct {
				Name string `json:"name"`
				Args map[string]any `json:"arguments"`
			}
			if json.Unmarshal(req.Params, &p) != nil || p.Name != "utc_time" || len(p.Args) != 0 {
				response["error"] = map[string]any{"code": -32602, "message": "invalid tool arguments"}
			} else {
				response["result"] = map[string]any{"content": []any{map[string]string{"type": "text", "text": time.Now().UTC().Format(time.RFC3339)}}}
			}
		default:
			response["error"] = map[string]any{"code": -32601, "message": "unsupported method"}
		}
		if err := enc.Encode(response); err != nil {
			return err
		}
	}
	return scanner.Err()
}
