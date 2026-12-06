package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/eval"
)

func evaluationDriver(mode string, d eval.EpisodeDriver) (eval.EpisodeDriver, error) {
	switch mode {
	case "agent-api", "":
		return d, nil
	case "bff":
		return viewTrialDriver{d}, nil
	}
	return nil, fmt.Errorf("unknown evaluation mode %q", mode)
}

type viewTrialDriver struct{ candidate eval.EpisodeDriver }
type scopedViewTrial struct {
	result eval.EpisodeResult
	err    error
}

// The case supplies the upstream Agent API environment. Messages enter the
// production BFF, including its own response directives. View frames are read
// from its authenticated stream and the actual canvas is resolved at its scoped URL.
func (v viewTrialDriver) RunEpisode(ctx context.Context, q eval.EpisodeRequest) (result eval.EpisodeResult, resultErr error) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return eval.EpisodeResult{}, err
	}
	bearer := "Bearer " + hex.EncodeToString(secret[:])
	dir, err := os.MkdirTemp("", "lamp-eval-view-")
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	defer os.RemoveAll(dir)
	var trial scopedViewTrial
	var admitOnce sync.Once
	admitted := make(chan eval.EpisodeRequest, 1)
	ready := make(chan struct{})
	workCtx, cancelWork := context.WithCancelCause(ctx)
	published := make(chan struct{})
	var publish sync.Once
	var journal *viewJournal
	q.OpenView = func(live eval.LiveView) {
		publish.Do(func() {
			journal = &viewJournal{LiveView: live, changed: make(chan struct{}), stopped: make(chan struct{})}
			go journal.collect(workCtx, cancelWork)
			close(published)
		})
	}
	awaitView := func(c context.Context) bool {
		select {
		case <-published:
			return true
		case <-ready:
			return true
		case <-c.Done():
			return false
		}
	}
	liveView := func() *viewJournal {
		select {
		case <-published:
			return journal
		default:
			return nil
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/agent-api/agents/{agent}/messages", func(w http.ResponseWriter, r *http.Request) {
		var message struct {
			Text       string
			Directives string `json:"response_directives"`
		}
		if json.NewDecoder(r.Body).Decode(&message) != nil || message.Directives == "" {
			http.Error(w, "missing BFF directives", 400)
			return
		}
		// Preserve the runner's trial and cassette context across the local wire.
		req := q
		req.ResponseDirectives = message.Directives
		admitOnce.Do(func() { admitted <- req })
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, "{}")
	})
	sid := func() string {
		if j := liveView(); j != nil {
			return j.SessionID
		}
		if trial.result.SessionID != "" {
			return trial.result.SessionID
		}
		return "fixture-session"
	}
	rid := func() string {
		if j := liveView(); j != nil {
			return j.RunID
		}
		if trial.result.RunID != "" {
			return trial.result.RunID
		}
		return "fixture-run"
	}
	mux.HandleFunc("GET /v1/agent-api/sessions/{sid}", func(w http.ResponseWriter, r *http.Request) {
		if !awaitView(r.Context()) {
			return
		}
		if r.PathValue("sid") != sid() {
			http.NotFound(w, r)
			return
		}
		var viewer api.SessionViewer
		if j := liveView(); j != nil {
			viewer = j.Viewer
		} else {
			owner := trial.result.Owner
			if owner.UserID == "" {
				owner = api.Scope{TenantID: "eval", UserID: "isolated-viewer"}
			}
			viewer = api.SessionViewer{TenantID: owner.TenantID, UserID: owner.UserID}
			if trial.result.Viewer != nil {
				viewer = *trial.result.Viewer
			}
		}
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		json.NewEncoder(w).Encode(map[string]any{"id": sid(), "app_id": viewer.AppID, "viewer": viewer})
	})
	mux.HandleFunc("GET /v1/agent-api/sessions/{sid}/artifacts/{id}", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		}
		var ref struct {
			ID string `json:"artifact_id"`
		}
		meta := trial.result.MediaMetadata
		if r.PathValue("sid") != sid() || json.Unmarshal(meta, &ref) != nil || ref.ID != r.PathValue("id") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(meta)
	})
	mux.HandleFunc("GET /v1/agent-api/canvases/{id}", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-ready:
		case <-r.Context().Done():
			return
		}
		doc := trial.result.Canvas
		if doc == nil || r.PathValue("id") != doc.ID || r.URL.Query().Get("session_id") != doc.SessionID {
			http.NotFound(w, r)
			return
		}
		if revision := r.URL.Query().Get("revision"); revision != "" && revision != strconv.Itoa(doc.CurrentRevision) {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(doc)
	})
	mux.HandleFunc("GET /v1/agent-api/sessions/{sid}/stream", func(w http.ResponseWriter, r *http.Request) {
		if !awaitView(r.Context()) {
			return
		}
		if r.PathValue("sid") != sid() {
			http.NotFound(w, r)
			return
		}
		w.Header().Set(api.AuthorizationTTLHeader, "unbounded")
		w.Header().Set("Content-Type", "text/event-stream")
		after, _ := strconv.Atoi(r.URL.Query().Get("after_seq"))
		seq := 0
		send := func(kind string, payload any) {
			seq++
			if seq <= after {
				return
			}
			b, _ := json.Marshal(map[string]any{"seq_no": seq, "type": kind, "session_id": sid(), "run_id": rid(), "data": payload})
			fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", seq, kind, b)
			_ = http.NewResponseController(w).Flush()
		}
		if j := liveView(); j != nil {
			_ = http.NewResponseController(w).Flush()
			seq = max(0, after)
			for {
				f, ok := j.next(r.Context(), seq)
				if !ok {
					break
				}
				send(f.Type, f.Data)
			}
			<-r.Context().Done()
			return
		}
		if frames := trial.result.PresentationFrames; len(frames) > 0 {
			for _, frame := range frames {
				send(frame.Type, frame.Data)
			}
			<-r.Context().Done()
			return
		}
		text := trial.result.PresentationText
		if text == "" && len(trial.result.Output) > 0 && trial.result.Output[0] == '"' {
			_ = json.Unmarshal(trial.result.Output, &text)
		}
		// Fragment UTF-8 on rune boundaries. This also exercises tags split between frames.
		chars := []rune(text)
		for len(chars) > 0 {
			n := min(7, len(chars))
			send("agent.message.delta", map[string]any{"step": 1, "text": string(chars[:n])})
			chars = chars[n:]
		}
		send("agent.run.completed", map[string]any{"step": 1, "text": text})
		<-r.Context().Done()
	})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != bearer {
			http.Error(w, "forbidden", 403)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	go func() {
		defer close(ready)
		select {
		case <-workCtx.Done():
			trial.err = workCtx.Err()
		case req := <-admitted:
			trial.result, trial.err = v.candidate.RunEpisode(workCtx, req)
		}
	}()
	transferred := false
	var firstSkeleton, elapsed *float64
	defer func() {
		workErr := context.Cause(workCtx)
		cancelWork(nil)
		<-ready
		// Preserve paid work and transfer cleanup ownership even if the
		// admission acknowledgement or the subsequent view request is lost.
		if !transferred {
			result = trial.result
		}
		if trial.err != nil && !errors.Is(resultErr, trial.err) {
			resultErr = errors.Join(resultErr, trial.err)
		}
		if workErr != nil && !errors.Is(resultErr, workErr) {
			resultErr = errors.Join(resultErr, workErr)
		}
		result.Metrics.BFFFirstSkeletonMS = nil
		if j := liveView(); j != nil {
			<-j.stopped
			result.Metrics.BFFFirstSkeletonMS = firstSkeleton
		}
		if elapsed != nil {
			result.Metrics.ElapsedMS = elapsed
		}
	}()
	origin, closeBFF, err := startEvaluationApp(ctx, upstream.URL, dir)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	defer closeBFF()
	client := upstream.Client()
	request := func(callctx context.Context, method, path string, body []byte) (*http.Response, error) {
		r, err := http.NewRequestWithContext(callctx, method, origin+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		r.Header.Set("Authorization", bearer)
		if body != nil {
			r.Header.Set("Content-Type", "application/json")
		}
		return client.Do(r)
	}
	aid := q.AgentID
	if aid == "" {
		aid = "dot-default"
	}
	var input struct {
		Prompt string `json:"prompt"`
	}
	_ = json.Unmarshal(q.Input, &input)
	if input.Prompt == "" {
		input.Prompt = q.CaseID
	}
	msg, _ := json.Marshal(map[string]string{"text": input.Prompt})
	start := time.Now()
	defer func() {
		ms := float64(time.Since(start)) / float64(time.Millisecond)
		elapsed = &ms
	}()
	admission, err := request(ctx, "POST", "/bff/v1/agents/"+url.PathEscape(aid)+"/messages", msg)
	if err != nil {
		return eval.EpisodeResult{}, err
	}
	admission.Body.Close()
	if admission.StatusCode != http.StatusAccepted {
		return eval.EpisodeResult{}, fmt.Errorf("BFF admission returned HTTP %d", admission.StatusCode)
	}
	if !awaitView(ctx) {
		return eval.EpisodeResult{}, ctx.Err()
	}
	live := liveView() != nil
	var out eval.EpisodeResult
	if !live {
		out = trial.result
		transferred = true
		if trial.err != nil {
			return out, trial.err
		}
	}
	projected, stop := context.WithCancel(workCtx)
	defer stop()
	go func() {
		select {
		case <-ready:
		case <-projected.Done():
			return
		}
		timer := time.NewTimer(12 * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
			stop()
		case <-projected.Done():
		}
	}()
	projectionStart := time.Now()
	resp, err := request(projected, "GET", "/bff/v1/sessions/"+url.PathEscape(sid())+"/stream", nil)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("BFF stream returned HTTP %d", resp.StatusCode)
	}
	pending := map[string]bool{}
	completed := false
	hydrated := 0
	canvasOK := false
	mediaOK := false
	type item struct {
		ID       string
		Revision int
	}
	canvasHits := map[item]bool{}
	mediaHits := map[string]bool{}
	var visible strings.Builder
	scan := bufio.NewScanner(resp.Body)
	scan.Buffer(make([]byte, 4096), 2<<20)
	var seq uint64
	for scan.Scan() {
		line := scan.Text()
		raw, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}
		var ev struct {
			Session string `json:"session_id"`
			Seq     uint64 `json:"seq_no"`
			Run     string `json:"run_id"`
			Type    string
			Data    json.RawMessage
		}
		if err = json.Unmarshal([]byte(raw), &ev); err != nil {
			return out, err
		}
		if ev.Session != sid() || ev.Seq != seq+1 || ev.Run != rid() {
			return out, errors.New("invalid BFF stream scope or cursor")
		}
		seq = ev.Seq
		var data struct {
			Text      string
			Slot      string `json:"slot_id"`
			Component string `json:"component_type"`
			Props     struct {
				ID       string `json:"canvas_id"`
				Artifact string `json:"artifact_id"`
				Revision int    `json:"revision"`
			}
		}
		if err = json.Unmarshal(ev.Data, &data); err != nil {
			return out, err
		}
		switch ev.Type {
		case "ui.text.delta":
			visible.WriteString(data.Text)
		case "ui.slot.skeleton":
			if data.Slot == "" || pending[data.Slot] {
				return out, errors.New("invalid BFF skeleton")
			}
			pending[data.Slot] = true
			if firstSkeleton == nil {
				since := projectionStart
				if live {
					since = start
				}
				ms := float64(time.Since(since)) / float64(time.Millisecond)
				firstSkeleton = &ms
			}
		case "ui.slot.ready", "ui.slot.degraded":
			if !pending[data.Slot] {
				return out, errors.New("BFF hydrated an unknown slot")
			}
			delete(pending, data.Slot)
			hydrated++
			if data.Component == "image" && data.Props.Artifact != "" {
				mediaHits[data.Props.Artifact] = true
			}
			if data.Component == "canvas" && data.Props.ID != "" {
				canvasHits[item{data.Props.ID, data.Props.Revision}] = true
			}
		case "ui.run.completed":
			completed = true
		}
		if completed && len(pending) == 0 {
			break
		}
	}
	if err = scan.Err(); err != nil {
		return out, err
	}
	if !completed {
		return out, errors.New("BFF presentation ended before completion")
	}
	if live {
		select {
		case <-ctx.Done():
			return out, ctx.Err()
		case <-ready:
		}
		out = trial.result
		transferred = true
		if trial.err != nil {
			return out, trial.err
		}
	}
	var wanted struct {
		ID string `json:"artifact_id"`
	}
	_ = json.Unmarshal(out.MediaMetadata, &wanted)
	mediaOK = mediaHits[wanted.ID]
	if doc := out.Canvas; doc != nil {
		canvasOK = canvasHits[item{doc.ID, doc.CurrentRevision}]
	}
	rendered := strings.ToLower(visible.String())
	leaks := strings.Count(rendered, "<lamp-") + strings.Count(rendered, "</lamp-")
	delivery := "fragmented_final_text"
	if len(out.PresentationFrames) > 0 {
		delivery = "completed_journal"
	}
	if live {
		delivery = "live_journal"
	}
	viewEvidence := map[string]any{"completed": completed, "tag_leaks": leaks, "hydrates": hydrated, "matched_canvas": canvasOK, "matched_media": mediaOK, "view_events": seq, "upstream_delivery": delivery}
	if !live && firstSkeleton != nil {
		viewEvidence["post_completion_subscription_to_skeleton_ms"] = *firstSkeleton
	}
	evidence, _ := json.Marshal(viewEvidence)
	out.Trace = append(out.Trace, eval.Observation{At: time.Now().UTC(), Type: "bff.view", Data: evidence})
	if leaks != 0 {
		return out, errors.New("BFF exposed a raw presentation tag in visible text")
	}
	if wanted.ID != "" && !mediaOK {
		return out, errors.New("BFF did not project a scoped image card")
	}
	return out, nil
}

// Launch the production BFF on its own loopback listener with private storage.
func startEvaluationApp(ctx context.Context, gateway, dir string) (string, func(), error) {
	binary := os.Getenv("LAMP_EVAL_APP_BIN")
	if binary == "" {
		executable, err := os.Executable()
		if err != nil {
			return "", nil, err
		}
		name := "lamp-app"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		binary = filepath.Join(filepath.Dir(executable), name)
		if _, err = os.Stat(binary); err != nil {
			binary, err = exec.LookPath(name)
			if err != nil {
				return "", nil, errors.New("BFF evaluation requires lamp-app beside lamp-eval, on PATH or in LAMP_EVAL_APP_BIN")
			}
		}
	}
	child, cancel := context.WithCancel(ctx)
	cmd := exec.CommandContext(child, binary, "--listen", "127.0.0.1:0", "--print-listen", "--gateway", gateway, "--view-dir", dir)
	// Each isolated BFF owns its security audit under the trial directory.
	// The child intentionally receives neither the operator home nor the host audit path.
	cmd.Env = []string{"LAMP_AUDIT_DIR=" + filepath.Join(dir, "audit")}
	for _, name := range []string{"SystemRoot", "TMP", "TEMP", "TMPDIR"} {
		if v, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+v)
		}
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		cancel()
		return "", nil, err
	}
	if err = cmd.Start(); err != nil {
		cancel()
		return "", nil, err
	}
	closeFn := func() { cancel(); _ = cmd.Wait() }
	address := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(io.LimitReader(stdout, 256)).ReadString('\n')
		address <- strings.TrimSpace(line)
	}()
	timer := time.NewTimer(10 * time.Second)
	defer timer.Stop()
	select {
	case a := <-address:
		h, p, e := net.SplitHostPort(a)
		if e != nil || h != "127.0.0.1" || p == "" {
			closeFn()
			return "", nil, errors.New("lamp-app did not report a loopback listener")
		}
		return "http://" + a, closeFn, nil
	case <-ctx.Done():
		closeFn()
		return "", nil, ctx.Err()
	case <-timer.C:
		closeFn()
		return "", nil, errors.New("lamp-app startup timed out")
	}
}
