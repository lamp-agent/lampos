package connectors

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/harness/mcp"
)

// Parameter mirroring is an explicit deployment decision because intermediary
// header visibility can differ from the visibility of a request body.
type mcpHeader struct {
	name, kind string
	path       []string
}

var mcpHeaderName = regexp.MustCompile("^[!#$%&'*+.^_`|~0-9a-zA-Z-]{1,128}$")

func (h *mcpHTTP) AcceptSchema(name string, raw json.RawMessage) bool {
	var schema map[string]any
	if json.Unmarshal(raw, &schema) != nil {
		return false
	}
	var fields []mcpHeader
	seen := map[string]bool{}
	// Visit the entire schema to reject hidden annotations, including annotations
	// beneath arrays or alternative branches that cannot be resolved statically.
	var walk func(any, []string, bool, int) bool
	walk = func(node any, path []string, reachable bool, depth int) bool {
		if depth > 64 {
			return false
		}
		switch value := node.(type) {
		case []any:
			for _, child := range value {
				if !walk(child, nil, false, depth+1) {
					return false
				}
			}
		case map[string]any:
			for key, child := range value {
				switch key {
				case "x-mcp-header":
					label, _ := child.(string)
					kind, _ := value["type"].(string)
					if !h.mirrorParams || !reachable || len(path) == 0 || len(fields) >= 32 || !mcpHeaderName.MatchString(label) ||
						seen[strings.ToLower(label)] || (kind != "string" && kind != "integer" && kind != "boolean") {
						return false
					}
					seen[strings.ToLower(label)] = true
					fields = append(fields, mcpHeader{name: label, kind: kind, path: path})
				case "properties":
					props, ok := child.(map[string]any)
					if !ok {
						return false
					}
					for prop, sub := range props {
						if !walk(sub, append(path[:len(path):len(path)], prop), reachable, depth+1) {
							return false
						}
					}
				default:
					if !walk(child, nil, false, depth+1) {
						return false
					}
				}
			}
		}
		return true
	}
	delete(h.headers, name)
	if !walk(schema, nil, true, 0) {
		return false
	}
	if h.headers == nil {
		h.headers = make(map[string][]mcpHeader)
	}
	h.headers[name] = fields
	return true
}

func mcpHeaderValue(value string) string {
	if strings.TrimSpace(value) != value || strings.HasPrefix(value, "=?base64?") && strings.HasSuffix(value, "?=") ||
		strings.IndexFunc(value, func(c rune) bool { return c < 0x20 && c != '\t' || c > 0x7e }) >= 0 {
		return "=?base64?" + base64.StdEncoding.EncodeToString([]byte(value)) + "?="
	}
	return value
}

func (h *mcpHTTP) setHeaders(headers http.Header, msg mcp.Message) error {
	headers.Set("MCP-Protocol-Version", mcp.StatelessVersion)
	headers.Set("Mcp-Method", msg.Method)
	if msg.Method != "tools/call" {
		return nil
	}
	var params struct {
		Name      string         `json:"name"`
		Arguments map[string]any `json:"arguments"`
	}
	d := json.NewDecoder(bytes.NewReader(msg.Params))
	d.UseNumber()
	if d.Decode(&params) != nil {
		return errors.New("invalid MCP tool call")
	}
	fields, ok := h.headers[params.Name]
	if !ok {
		return errors.New("missing MCP routing schema")
	}
	headers.Set("Mcp-Name", mcpHeaderValue(params.Name))
	total := 0
	for _, field := range fields {
		var value any = params.Arguments
		for _, part := range field.path {
			obj, _ := value.(map[string]any)
			value = obj[part]
		}
		if value == nil {
			continue
		}
		var s string
		var valid bool
		switch field.kind {
		case "string":
			s, valid = value.(string)
		case "boolean":
			b, ok := value.(bool)
			s, valid = strconv.FormatBool(b), ok
		case "integer":
			num, ok := value.(json.Number)
			n, err := num.Int64()
			valid = ok && err == nil && n > -(1<<53) && n < 1<<53
			s = strconv.FormatInt(n, 10)
		}
		if !valid {
			return errors.New("invalid MCP routing parameter")
		}
		encoded := mcpHeaderValue(s)
		total += len(field.name) + len(encoded)
		if total > 8192 {
			return errors.New("MCP routing headers exceed budget")
		}
		headers.Set("Mcp-Param-"+field.name, encoded)
	}
	return nil
}
