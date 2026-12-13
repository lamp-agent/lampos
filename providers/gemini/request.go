package gemini

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/providers/internal/model"
)

const syntheticCallPrefix = "gemini_call_"

type content struct {
	Role  string `json:"role,omitempty"`
	Parts []part `json:"parts"`
}

type part struct {
	Text             *string           `json:"text,omitempty"`
	InlineData       *inlineData       `json:"inlineData,omitempty"`
	FileData         *fileData         `json:"fileData,omitempty"`
	FunctionCall     *functionCall     `json:"functionCall,omitempty"`
	FunctionResponse *functionResponse `json:"functionResponse,omitempty"`
	Thought          bool              `json:"thought,omitempty"`
	ThoughtSignature string            `json:"thoughtSignature,omitempty"`
}

type inlineData struct {
	MIME string `json:"mimeType"`
	Data string `json:"data"`
}

type fileData struct {
	MIME string `json:"mimeType,omitempty"`
	URI  string `json:"fileUri"`
}

type functionCall struct {
	ID   string          `json:"id,omitempty"`
	Name string          `json:"name"`
	Args json.RawMessage `json:"args"`
}

type functionResponse struct {
	ID       string          `json:"id,omitempty"`
	Name     string          `json:"name"`
	Response json.RawMessage `json:"response"`
}

type declaration struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parametersJsonSchema"`
}

type wireTool struct {
	Declarations []declaration `json:"functionDeclarations"`
}

type callingConfig struct {
	Mode    string   `json:"mode"`
	Allowed []string `json:"allowedFunctionNames,omitempty"`
}

type toolConfig struct {
	Calling callingConfig `json:"functionCallingConfig"`
}

type thinkingConfig struct {
	IncludeThoughts bool `json:"includeThoughts"`
}

type generationConfig struct {
	MaxOutputTokens int64           `json:"maxOutputTokens,omitempty"`
	Thinking        *thinkingConfig `json:"thinkingConfig,omitempty"`
}

type generateRequest struct {
	Contents   []content         `json:"contents"`
	System     *content          `json:"systemInstruction,omitempty"`
	Tools      []wireTool        `json:"tools,omitempty"`
	ToolConfig *toolConfig       `json:"toolConfig,omitempty"`
	Generation *generationConfig `json:"generationConfig,omitempty"`
}

func (p *Client) chatRequest(req model.ChatRequest) (string, []byte, error) {
	if p.endpoint.Protocol == "gemini-embeddings" {
		return "", nil, errors.New("Gemini endpoint does not implement chat")
	}
	id := req.Model
	if id == "" {
		id = p.endpoint.Model
	}
	if !validModel(id) || req.MaxCompletionTokens < 0 {
		return "", nil, errors.New("invalid Gemini model or completion token limit")
	}
	body, err := historyRequest(id, req)
	if err != nil {
		return "", nil, err
	}
	if len(body.Contents) == 0 {
		return "", nil, errors.New("empty Gemini chat history")
	}
	body.Tools, body.ToolConfig, err = toolDefinitions(req.Tools, req.ToolChoice)
	if err != nil {
		return "", nil, err
	}
	if req.MaxCompletionTokens != 0 || p.endpoint.ExposeReasoningSummary {
		body.Generation = &generationConfig{MaxOutputTokens: req.MaxCompletionTokens}
		if p.endpoint.ExposeReasoningSummary {
			body.Generation.Thinking = &thinkingConfig{IncludeThoughts: true}
		}
	}
	data, err := json.Marshal(body)
	return id, data, err
}

func historyRequest(id string, req model.ChatRequest) (generateRequest, error) {
	var body generateRequest
	names := make(map[string]string)
	for _, m := range req.Messages {
		if m.Role == api.Tool {
			name, ok := names[m.ToolCallID]
			if !ok {
				return body, errors.New("Gemini tool response has no matching call")
			}
			delete(names, m.ToolCallID)
			result, err := toolOutput(m.Parts)
			if err != nil {
				return body, err
			}
			x := part{FunctionResponse: &functionResponse{ID: originalCallID(m.ToolCallID), Name: name, Response: result}}
			if n := len(body.Contents); n > 0 && body.Contents[n-1].Parts[0].FunctionResponse != nil {
				body.Contents[n-1].Parts = append(body.Contents[n-1].Parts, x)
			} else {
				body.Contents = append(body.Contents, content{Role: "user", Parts: []part{x}})
			}
			continue
		}
		parts, err := messageParts(m, id, names)
		if err != nil {
			return body, err
		}
		if len(parts) == 0 {
			continue
		}
		switch m.Role {
		case api.System:
			if body.System == nil {
				body.System = new(content)
			}
			body.System.Parts = append(body.System.Parts, parts...)
		case api.User:
			body.Contents = append(body.Contents, content{Role: "user", Parts: parts})
		case api.Assistant:
			if m.Continuation != nil {
				parts = restoreParts(req, m, parts)
			}
			body.Contents = append(body.Contents, content{Role: "model", Parts: parts})
		default:
			return body, errors.New("unknown Gemini message role")
		}
	}
	return body, nil
}

func messageParts(m model.Message, modelID string, calls map[string]string) ([]part, error) {
	parts := make([]part, 0, len(m.Parts)+len(m.ToolCalls))
	for _, p := range m.Parts {
		if p.ImageURL == "" {
			parts = append(parts, part{Text: &p.Text})
			continue
		}
		if m.Role == api.System || p.Text != "" {
			return nil, errors.New("invalid Gemini image part")
		}
		x, err := imagePart(p.ImageURL)
		if err != nil {
			return nil, err
		}
		parts = append(parts, x)
	}
	for i, call := range m.ToolCalls {
		if m.Role != api.Assistant || call.ID == "" || call.Name == "" || calls[call.ID] != "" {
			return nil, errors.New("invalid Gemini tool call history")
		}
		args, err := objectArguments(json.RawMessage(call.Arguments))
		if err != nil {
			return nil, err
		}
		calls[call.ID] = call.Name
		x := part{FunctionCall: &functionCall{ID: originalCallID(call.ID), Name: call.Name, Args: args}}
		if i == 0 && needsThoughtSignature(modelID) {
			// Shared history carries function calls without Gemini's private
			// reasoning state. Google supports this value for migrated history.
			// https://ai.google.dev/gemini-api/docs/generate-content/thought-signatures
			x.ThoughtSignature = migratedSignature
		}
		parts = append(parts, x)
	}
	return parts, nil
}

func originalCallID(id string) string {
	if strings.HasPrefix(id, syntheticCallPrefix) {
		return ""
	}
	return id
}

func needsThoughtSignature(id string) bool {
	version, ok := strings.CutPrefix(strings.TrimPrefix(id, "models/"), "gemini-")
	if !ok {
		return false
	}
	major := strings.FieldsFunc(version, func(r rune) bool { return r == '-' || r == '.' })
	if len(major) == 0 {
		return false
	}
	n, err := strconv.Atoi(major[0])
	return err == nil && n >= 3
}

func objectArguments(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}
	if trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, errors.New("Gemini function arguments must be an object")
	}
	return trimmed, nil
}

func toolOutput(parts []model.Part) (json.RawMessage, error) {
	var text strings.Builder
	for _, p := range parts {
		if p.ImageURL != "" {
			return nil, errors.New("Gemini tool result must be text")
		}
		text.WriteString(p.Text)
	}
	raw := []byte(strings.TrimSpace(text.String()))
	if len(raw) > 0 && json.Valid(raw) {
		if raw[0] == '{' {
			return raw, nil
		}
		return json.Marshal(map[string]json.RawMessage{"output": raw})
	}
	return json.Marshal(map[string]string{"output": text.String()})
}

func imagePart(raw string) (part, error) {
	if source, ok := strings.CutPrefix(raw, "data:"); ok {
		header, data, present := strings.Cut(source, ",")
		mime, base64Encoded := strings.CutSuffix(header, ";base64")
		if !present || !base64Encoded || !strings.HasPrefix(mime, "image/") || data == "" || strings.ContainsAny(mime, " \t\r\n;") {
			return part{}, errors.New("invalid Gemini image data URL")
		}
		if _, err := io.Copy(io.Discard, base64.NewDecoder(base64.StdEncoding, strings.NewReader(data))); err != nil {
			return part{}, errors.New("invalid Gemini image base64 data")
		}
		return part{InlineData: &inlineData{MIME: mime, Data: data}}, nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || (u.Scheme != "https" && u.Scheme != "gs") {
		return part{}, errors.New("Gemini image URL must use HTTPS, Cloud Storage or image data")
	}
	var mime string
	switch strings.ToLower(path.Ext(u.Path)) {
	case ".jpg", ".jpeg":
		mime = "image/jpeg"
	case ".png":
		mime = "image/png"
	case ".webp":
		mime = "image/webp"
	case ".heic":
		mime = "image/heic"
	case ".heif":
		mime = "image/heif"
	case ".gif":
		mime = "image/gif"
	case ".avif":
		mime = "image/avif"
	}
	return part{FileData: &fileData{URI: raw, MIME: mime}}, nil
}

func toolDefinitions(tools []model.ToolDefinition, choice *model.ToolChoice) ([]wireTool, *toolConfig, error) {
	ordered, err := model.CanonicalTools(tools)
	if err != nil {
		return nil, nil, err
	}
	var definitions []wireTool
	if len(ordered) > 0 {
		defs := make([]declaration, 0, len(ordered))
		for _, tool := range ordered {
			if tool.Parameters[0] != '{' {
				return nil, nil, errors.New("Gemini function schema must be an object")
			}
			defs = append(defs, declaration{Name: tool.Name, Description: tool.Description, Parameters: tool.Parameters})
		}
		definitions = []wireTool{{Declarations: defs}}
	}
	if choice == nil {
		return definitions, nil, nil
	}
	var cfg callingConfig
	switch choice.Mode {
	case "auto":
		cfg.Mode = "AUTO"
	case "required", "any":
		cfg.Mode = "ANY"
	case "none":
		cfg.Mode = "NONE"
	case "function", "tool":
		for _, tool := range ordered {
			if tool.Name == choice.Name {
				cfg = callingConfig{Mode: "ANY", Allowed: []string{choice.Name}}
				break
			}
		}
	default:
		return nil, nil, errors.New("unsupported Gemini tool choice")
	}
	if cfg.Mode == "" || (choice.Name != "" && len(cfg.Allowed) == 0) || (cfg.Mode == "ANY" && len(ordered) == 0) {
		return nil, nil, errors.New("invalid Gemini tool choice")
	}
	return definitions, &toolConfig{Calling: cfg}, nil
}
