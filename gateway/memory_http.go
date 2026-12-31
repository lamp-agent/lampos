package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/memory"
	"github.com/lamp-agent/lampos/harness/store"
)

const (
	memoryStudioPrefix    = agentAPIPrefix + "/memory"
	studioCoreMaxBytes    = 4096
	studioImportMaxBytes  = 16 << 10
	studioRequestMaxBytes = 100 << 10 // Allows fully escaped 16 KiB Markdown.
)

type studioCoreSlots struct {
	Identity           string `json:"identity"`
	Preferences        string `json:"preferences"`
	ActiveProjects     string `json:"active_projects"`
	CommunicationStyle string `json:"communication_style"`
	Constraints        string `json:"constraints"`
}

type studioCoreInput struct {
	AgentID         string           `json:"agent_id"`
	Content         string           `json:"content"`
	ExpectedVersion *int             `json:"expected_version"`
	Slots           *studioCoreSlots `json:"core_slots"`
}

type studioCore struct {
	Scope      string          `json:"scope"`
	AgentID    string          `json:"agent_id"`
	Content    string          `json:"content"`
	Version    int             `json:"version"`
	TokenCount int             `json:"token_count"`
	MaxTokens  int             `json:"max_tokens"`
	Slots      studioCoreSlots `json:"core_slots"`
}

type studioExport struct {
	Format   string `json:"format"`
	Filename string `json:"filename"`
	Markdown string `json:"markdown"`
	Version  int    `json:"version"`
}

type studioItemInput struct {
	Fact     string `json:"fact"`
	Kind     string `json:"kind"`
	Scope    string `json:"scope"`
	AgentID  string `json:"agent_id"`
	Salience int    `json:"salience"`
}

type studioItem struct {
	ID             string          `json:"id"`
	Scope          string          `json:"scope"`
	AgentID        string          `json:"agent_id"`
	Kind           string          `json:"kind"`
	Fact           string          `json:"fact"`
	Salience       float64         `json:"salience"`
	ValidFrom      time.Time       `json:"valid_from"`
	IngestedAt     *time.Time      `json:"ingested_at"`
	SupersededAt   *time.Time      `json:"superseded_at,omitempty"`
	Merged         bool            `json:"merged,omitempty"`
	Revision       string          `json:"revision,omitempty"`
	Corrected      bool            `json:"corrected,omitempty"`
	SupersededByID string          `json:"superseded_by_id,omitempty"`
	Evidence       *studioEvidence `json:"evidence,omitempty"`
	EvidenceCount  int             `json:"evidence_count,omitempty"`
}

type studioEvidence struct {
	SessionID string `json:"session_id"`
	Start     uint64 `json:"start_seq"`
	End       uint64 `json:"end_seq"`
}

type studioPage struct {
	Items                 []studioItem `json:"items"`
	EvidenceTimeAvailable bool         `json:"evidence_time_available"`
}

type studioGraph struct {
	Entities []store.MemoryGraphEntity `json:"entities"`
	Edges    []store.MemoryGraphEdge   `json:"edges"`
}

type memoryStudioRequest struct {
	Owner       api.Scope
	Action      string
	Core        studioCoreInput
	Item        studioItemInput
	Correction  *api.MemoryCorrection            `json:",omitempty"`
	Anchor      *api.CreateMemoryEvidenceRequest `json:",omitempty"`
	Format      string
	Query       string
	Kind        string
	AgentID     string `json:",omitempty"`
	SourceTitle string `json:",omitempty"`
	ID          string
	Limit       int
	History     bool                 `json:",omitempty"`
	Window      *harness.MemoryRange `json:",omitempty"`
}

func (s *service) mountMemoryStudio(mux *http.ServeMux) {
	s.mountMemoryEvidence(mux)
	for route, action := range map[string]string{
		"GET /core":                       "read_core",
		"PUT /core":                       "write_core",
		"GET /core/export":                "export_core",
		"POST /core/import":               "import_core",
		"GET /items":                      "list_items",
		"POST /items":                     "create_item",
		"POST /items/{memory_id}/correct": "correct_item",
		"GET /items/{memory_id}/uses":     "list_uses",
		"DELETE /items/{memory_id}":       "delete_item",
		"GET /graph":                      "graph",
		"POST /consolidate":               "consolidate",
	} {
		method, path, _ := strings.Cut(route, " ")
		mux.HandleFunc(method+" "+memoryStudioPrefix+path, s.authenticated(func(w http.ResponseWriter, r *http.Request, owner api.Scope) {
			s.memoryStudioHTTP(w, r, owner, action)
		}))
	}
}

func (s *service) memoryStudioHTTP(w http.ResponseWriter, r *http.Request, owner api.Scope, action string) {
	q := memoryStudioRequest{Owner: owner, Action: action}
	// URL.Query silently drops malformed pairs, potentially widening a search.
	params, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	switch action {
	case "read_core", "export_core":
		q.Core.AgentID, q.Format = params.Get("agent_id"), params.Get("format")
	case "write_core":
		err = decodeStudioJSON(w, r, &q.Core)
	case "import_core":
		var in struct {
			Format  string `json:"format"`
			AgentID string `json:"agent_id"`
			Content string `json:"content"`
		}
		err = decodeStudioJSON(w, r, &in)
		q.Format, q.Core.AgentID, q.Core.Content = in.Format, in.AgentID, in.Content
	case "list_items", "graph":
		if action == "list_items" {
			if err = q.readFilters(params); err != nil {
				break
			}
			q.AgentID = params.Get("agent_id")
		}
		q.Query, q.Kind = params.Get("q"), params.Get("kind")
		if raw := params.Get("limit"); raw != "" {
			q.Limit, err = strconv.Atoi(raw)
			if q.Limit <= 0 {
				err = api.ErrInvalid
			}
		}
	case "create_item":
		err = decodeStudioJSON(w, r, &q.Item)
	case "correct_item":
		q.ID = r.PathValue("memory_id")
		q.Correction = &api.MemoryCorrection{}
		err = decodeStudioJSON(w, r, q.Correction)
		if len(params) > 0 {
			err = api.ErrInvalid
		}
	case "create_evidence", "list_evidence":
		err = q.readEvidence(w, r, params)
	case "delete_item", "list_uses":
		q.ID = r.PathValue("memory_id")
		if len(params) > 0 {
			if len(params) != 1 || len(params["history"]) != 1 || (params.Get("history") != "true" && params.Get("history") != "false") {
				err = api.ErrInvalid
			}
			q.History = params.Get("history") == "true"
		}
	}
	if err != nil {
		fail(w, api.ErrInvalid)
		return
	}
	if p, isApp := appCaller(r.Context()); isApp {
		if err = scopeAppMemoryRequest(&q, p); err != nil {
			fail(w, err)
			return
		}
	}

	var result any
	if !s.roles.Harness && s.brain != nil {
		result, err = s.brain.memory(r.Context(), q)
	} else {
		result, err = s.applyMemoryStudio(r.Context(), q)
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	switch action {
	case "delete_item":
		w.WriteHeader(http.StatusNoContent)
	case "create_item", "create_evidence":
		writeJSON(w, http.StatusCreated, result)
	default:
		writeJSON(w, http.StatusOK, result)
	}
}

func (q *memoryStudioRequest) readFilters(params url.Values) error {
	for key, values := range params {
		switch key {
		case "q", "kind", "limit", "history", "axis", "from", "until", "agent_id", "source_title":
		default:
			return api.ErrInvalid
		}
		if len(values) != 1 {
			return api.ErrInvalid
		}
	}
	if params.Has("agent_id") && !api.ValidAgentID(params.Get("agent_id")) {
		return api.ErrInvalid
	}
	if params.Has("source_title") {
		q.SourceTitle = strings.TrimSpace(params.Get("source_title"))
		if !validStudioText(q.SourceTitle, 256) {
			return api.ErrInvalid
		}
	}
	if params.Has("history") {
		if v := params.Get("history"); v != "true" && v != "false" {
			return api.ErrInvalid
		}
		q.History = params.Get("history") == "true"
	}
	if params.Has("axis") || params.Has("from") || params.Has("until") {
		from, err := time.Parse(time.RFC3339, params.Get("from"))
		if err != nil {
			return api.ErrInvalid
		}
		until, err := time.Parse(time.RFC3339, params.Get("until"))
		q.Window = &harness.MemoryRange{Axis: params.Get("axis"), From: from, Until: until}
		if err != nil || !q.Window.Valid() {
			return api.ErrInvalid
		}
	}
	return nil
}

func decodeStudioJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, studioRequestMaxBytes))
	if err != nil || !utf8.Valid(body) {
		return api.ErrInvalid
	}
	return decodeCallJSON(bytes.NewReader(body), dst)
}

func (s *service) rpcMemory(w http.ResponseWriter, r *http.Request) {
	var q memoryStudioRequest
	if err := decodeStudioJSON(w, r, &q); err != nil || q.Owner.Validate() != nil {
		fail(w, api.ErrInvalid)
		return
	}
	role := "member"
	switch q.Action {
	case "read_core", "export_core", "list_items", "list_uses", "list_evidence", "graph":
		role = "viewer"
	}
	if err := s.guardOrgRole(r.Context(), q.Owner, role); err != nil {
		fail(w, err)
		return
	}
	out, err := s.applyMemoryStudio(r.Context(), q)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (b *brainClient) memory(ctx context.Context, q memoryStudioRequest) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	body, err := b.post(ctx, "Memory", q)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	var out json.RawMessage
	// Older fact records and graph evidence may be larger than Studio writes.
	err = decodeCallJSON(io.LimitReader(body, 64<<20), &out)
	return out, err
}

func (s *service) applyMemoryStudio(ctx context.Context, q memoryStudioRequest) (any, error) {
	if err := q.Owner.Validate(); err != nil {
		return nil, err
	}
	mem, _ := s.repo.(*store.Memory)
	if s.db == nil && mem == nil {
		return nil, errWorkbenchUnavailable
	}
	switch q.Action {
	case "read_core", "export_core", "write_core", "import_core":
		return s.studioCore(ctx, mem, q)
	case "list_items":
		return s.studioList(ctx, mem, q)
	case "list_uses":
		if strings.HasPrefix(q.Owner.TenantID, "app.") {
			return nil, api.ErrForbidden
		}
		if s.db != nil {
			return store.NewPostgres(s.db).ListMemoryUses(ctx, q.Owner, q.ID, q.History)
		}
		return mem.ListMemoryUses(ctx, q.Owner, q.ID, q.History)
	case "create_item":
		return s.studioCreate(ctx, mem, q.Owner, q.Item)
	case "correct_item":
		if q.Correction == nil || !q.Correction.Valid() {
			return nil, api.ErrInvalid
		}
		if !validCallID(q.ID) {
			return nil, store.ErrNotFound
		}
		if s.db != nil {
			return s.pgStudioCorrect(ctx, q.Owner, q.ID, *q.Correction)
		}
		rec, err := mem.CorrectFact(ctx, q.Owner, q.ID, *q.Correction)
		return studioItemView(rec), err
	case "create_evidence", "list_evidence":
		return s.studioEvidence(ctx, mem, q)
	case "delete_item":
		if !validCallID(q.ID) {
			return nil, store.ErrNotFound
		}
		if s.db != nil {
			return nil, s.pgStudioDelete(ctx, q.Owner, q.ID, q.History)
		}
		if q.History {
			return nil, mem.DeleteCorrectedFact(ctx, q.Owner, q.ID)
		}
		return nil, mem.DeleteFact(ctx, q.Owner, q.ID)
	case "graph":
		return s.studioGraph(ctx, mem, q)
	case "consolidate":
		var count int
		var err error
		if s.db != nil {
			count, err = s.pgStudioConsolidate(ctx, q.Owner)
		} else {
			count, err = mem.ConsolidateStudio(ctx, q.Owner)
		}
		return struct {
			Status       string `json:"status"`
			Consolidated int    `json:"consolidated"`
		}{"completed", count}, err
	default:
		return nil, api.ErrInvalid
	}
}

func (s *service) studioCore(ctx context.Context, mem *store.Memory, q memoryStudioRequest) (any, error) {
	agent := q.Core.AgentID
	if agent != "" && !api.ValidAgentID(agent) {
		return nil, api.ErrInvalid
	}
	if (q.Action == "export_core" || q.Action == "import_core") && q.Format != "user_md" && q.Format != "soul_md" {
		return nil, api.ErrInvalid
	}
	var block store.MemoryCoreBlock
	var err error
	if q.Action == "read_core" || q.Action == "export_core" {
		if s.db != nil {
			block, err = s.pgStudioReadCore(ctx, q.Owner, agent)
		} else {
			block, err = mem.ReadMemoryCore(ctx, q.Owner, agent)
		}
	} else {
		content := q.Core.Content
		slots := q.Core.Slots
		if q.Action == "import_core" {
			if !validStudioText(content, studioImportMaxBytes) || strings.TrimSpace(content) == "" {
				return nil, api.ErrInvalid
			}
			parsed := parseStudioMarkdown(content)
			slots = &parsed
			q.Core.ExpectedVersion = nil
		}
		if slots != nil {
			slots.normalize()
			content, err = store.MarshalCoreSlotsJSON(slots)
			if err != nil {
				return nil, err
			}
		}
		if !validStudioText(content, studioCoreMaxBytes) || (q.Core.ExpectedVersion != nil && *q.Core.ExpectedVersion < 0) {
			return nil, api.ErrInvalid
		}
		dot, _, ensureErr := s.repo.EnsureDot(ctx, q.Owner)
		if ensureErr != nil {
			return nil, ensureErr
		}
		if s.db != nil {
			block, err = s.pgStudioWriteCore(ctx, q.Owner, dot.ID, agent, q.Core.ExpectedVersion, content)
		} else {
			block, err = mem.WriteMemoryCore(ctx, q.Owner, agent, q.Core.ExpectedVersion, content)
		}
	}
	if err != nil {
		return nil, err
	}
	slots := parseStudioCore(block.Content)
	if q.Action == "export_core" {
		filename := "USER.md"
		if q.Format == "soul_md" {
			filename = "SOUL.md"
		}
		return studioExport{Format: q.Format, Filename: filename, Markdown: slots.markdown(q.Format), Version: block.Version}, nil
	}
	return studioCore{
		Scope: block.Scope, AgentID: block.AgentID, Content: block.Content, Version: block.Version,
		TokenCount: block.TokenCount, MaxTokens: studioCoreMaxBytes, Slots: slots,
	}, nil
}

func validStudioText(text string, maxBytes int) bool {
	return len(text) >= 1 && len(text) <= maxBytes && utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

func studioScope(agent string) string {
	if agent != "" {
		return harness.AgentScoped
	}
	return harness.UserGlobal
}

func studioKind(kind string) string {
	switch strings.ToUpper(strings.TrimSpace(kind)) {
	case "", "ALL":
		return ""
	case "FACT", harness.MemorySemantic:
		return harness.MemorySemantic
	case harness.MemoryProcedural:
		return harness.MemoryProcedural
	default:
		return "invalid"
	}
}

func (s *service) studioList(ctx context.Context, mem *store.Memory, q memoryStudioRequest) (any, error) {
	kind := studioKind(q.Kind)
	limit, err := studioLimit(q, 50, 100)
	if err != nil || kind == "invalid" || !q.Window.Valid() {
		return nil, api.ErrInvalid
	}
	filter := store.StudioFilter{Query: strings.TrimSpace(q.Query), Kind: kind, AgentID: q.AgentID,
		SourceTitle: q.SourceTitle, Limit: limit, History: q.History, Window: q.Window}
	var items []studioItem
	if s.db != nil {
		items, err = s.pgStudioList(ctx, q.Owner, filter)
	} else {
		var records []store.StudioMemoryRecord
		records, err = mem.ListStudioFacts(ctx, q.Owner, filter)
		items = make([]studioItem, 0, len(records))
		for _, record := range records {
			items = append(items, studioItemView(record))
		}
	}
	return studioPage{Items: items, EvidenceTimeAvailable: s.db != nil}, err
}

func (s *service) studioCreate(ctx context.Context, mem *store.Memory, owner api.Scope, in studioItemInput) (studioItem, error) {
	kind := studioKind(in.Kind)
	if in.Kind == "" {
		kind = harness.MemorySemantic
	}
	if in.Scope == "" {
		in.Scope = studioScope(in.AgentID)
	}
	if kind == "" || kind == "invalid" || !validStudioText(in.Fact, 2048) || strings.TrimSpace(in.Fact) == "" ||
		in.Scope != studioScope(in.AgentID) || (in.AgentID != "" && !api.ValidAgentID(in.AgentID)) {
		return studioItem{}, api.ErrInvalid
	}
	dot, _, err := s.repo.EnsureDot(ctx, owner)
	if err != nil {
		return studioItem{}, err
	}
	f := harness.Memory{
		ID: newUUID(), Owner: owner, DotID: dot.ID, Scope: in.Scope, AgentID: in.AgentID, Kind: kind, Fact: in.Fact,
	}
	salience := min(max(in.Salience, 1), 10)
	if s.db != nil {
		return s.pgStudioCreate(ctx, f, salience)
	}
	record, err := mem.PutFactStudio(ctx, f, salience)
	return studioItemView(record), err
}

func studioItemView(record store.StudioMemoryRecord) studioItem {
	item := studioItem{
		ID: record.ID, Scope: record.Scope, AgentID: record.AgentID, Kind: record.Kind, Fact: record.Fact,
		Salience: float64(record.Salience), ValidFrom: record.ValidFrom, IngestedAt: record.IngestedAt,
		EvidenceCount: record.EvidenceCount,
		SupersededAt:  record.SupersededAt, Merged: record.SupersededAt != nil && record.RetractionReason == "duplicate",
	}
	if record.SourceSessionID != "" {
		item.Evidence = &studioEvidence{SessionID: record.SourceSessionID, Start: record.SourceStart, End: record.SourceEnd}
	}
	if item.SupersededAt == nil {
		item.Revision = memory.FactRevision(record.ID, record.Fact)
	} else if record.RetractionReason == "owner_correction" {
		item.Corrected = true
		item.SupersededByID = record.SupersededByID
	}
	return item
}

func studioLimit(q memoryStudioRequest, fallback, maxLimit int) (int, error) {
	if q.Limit < 0 || (q.Query != "" && !validStudioText(q.Query, 4096)) {
		return 0, api.ErrInvalid
	}
	if q.Limit == 0 {
		return fallback, nil
	}
	return min(q.Limit, maxLimit), nil
}

func (s *service) studioGraph(ctx context.Context, mem *store.Memory, q memoryStudioRequest) (studioGraph, error) {
	limit, err := studioLimit(q, 64, 256)
	if err != nil {
		return studioGraph{}, err
	}
	query := strings.TrimSpace(q.Query)
	if s.db != nil {
		return s.pgStudioGraph(ctx, q.Owner, query, limit)
	}
	entities, edges, err := mem.MemoryGraphSnapshot(ctx, q.Owner, query, limit)
	return studioGraph{Entities: entities, Edges: edges}, err
}

func (s *studioCoreSlots) fields() [5]*string {
	return [5]*string{&s.Identity, &s.Preferences, &s.ActiveProjects, &s.CommunicationStyle, &s.Constraints}
}

func (s *studioCoreSlots) normalize() {
	for _, field := range s.fields() {
		*field = strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(*field, "\r\n", "\n"), "\r", "\n"))
	}
}

func parseStudioCore(content string) studioCoreSlots {
	var slots studioCoreSlots
	if strings.HasPrefix(strings.TrimSpace(content), "{") && decodeCallJSON(strings.NewReader(content), &slots) == nil {
		slots.normalize()
		return slots
	}
	return parseStudioMarkdown(content)
}

func studioHeading(line string) (slot int, title bool) {
	line = strings.TrimSpace(line)
	text := strings.TrimLeft(line, "#")
	if text == line || !strings.HasPrefix(text, " ") {
		return -1, false
	}
	switch strings.ToLower(strings.TrimSpace(strings.TrimRight(strings.TrimSpace(text), "#"))) {
	case "identity", "core", "role", "persona":
		return 0, false
	case "preferences":
		return 1, false
	case "active projects":
		return 2, false
	case "communication style", "instructions":
		return 3, false
	case "constraints", "rules":
		return 4, false
	case "user", "user profile", "user.md", "soul", "soul.md":
		return -1, true
	default:
		return -1, false
	}
}

func parseStudioMarkdown(markdown string) studioCoreSlots {
	markdown = strings.ReplaceAll(strings.ReplaceAll(markdown, "\r\n", "\n"), "\r", "\n")
	var slots studioCoreSlots
	var blocks [5][]string
	active := 0
	fence := ""
	for _, line := range strings.Split(markdown, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			marker := trimmed[:3]
			if fence == "" {
				fence = marker
			} else if fence == marker {
				fence = ""
			}
		}
		if fence == "" {
			bare := strings.TrimLeft(line, "\\")
			slot, title := studioHeading(bare)
			if slot >= 0 || title {
				if bare != line {
					line = line[1:]
				} else {
					if !title {
						active = slot
					}
					continue
				}
			}
		}
		blocks[active] = append(blocks[active], line)
	}
	for i, field := range slots.fields() {
		*field = strings.TrimSpace(strings.Join(blocks[i], "\n"))
	}
	return slots
}

func (s studioCoreSlots) markdown(format string) string {
	headings := [5]string{"Identity", "Preferences", "Active Projects", "Communication Style", "Constraints"}
	if format == "soul_md" {
		headings[0], headings[3], headings[4] = "Role", "Instructions", "Rules"
	}
	var out strings.Builder
	for i, field := range s.fields() {
		if i > 0 {
			out.WriteByte('\n')
		}
		out.WriteString("# " + headings[i] + "\n")
		if *field == "" {
			continue
		}
		out.WriteByte('\n')
		fence := ""
		for _, line := range strings.Split(*field, "\n") {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
				marker := trimmed[:3]
				if fence == "" {
					fence = marker
				} else if fence == marker {
					fence = ""
				}
			}
			slot, title := studioHeading(strings.TrimLeft(line, "\\"))
			if fence == "" && (slot >= 0 || title) {
				out.WriteByte('\\')
			}
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	return out.String()
}
