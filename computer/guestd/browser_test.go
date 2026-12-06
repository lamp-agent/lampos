package guestd

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	wire "github.com/lamp-agent/lampos/api/hands"
)

func TestBrowserHTTP2AndPageSocket(t *testing.T) {
	var screenshot bytes.Buffer
	if err := png.Encode(&screenshot, image.NewRGBA(image.Rect(0, 0, 3, 2))); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	chrome := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/json/list":
			_ = json.NewEncoder(w).Encode([]any{
				map[string]string{"type": "browser", "id": "not-a-page", "webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/browser/not-a-page"},
				map[string]string{"type": "page", "id": "abc", "webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/page/abc"},
			})
		case "/json/new":
			_ = json.NewEncoder(w).Encode(map[string]string{"type": "page", "id": "scoped", "webSocketDebuggerUrl": "ws://" + r.Host + "/devtools/page/scoped"})
		case "/devtools/page/abc", "/devtools/page/scoped":
			ws, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer ws.CloseNow()
			for {
				var req cdpCommand
				if err := wsjson.Read(r.Context(), ws, &req); err != nil {
					return
				}
				calls.Add(1)
				result := map[string]any{}
				switch req.Method {
				case "Page.captureScreenshot":
					if string(req.Params) != `{"format":"png","captureBeyondViewport":false}` {
						t.Error("screenshot did not restrict capture to the viewport")
					}
					result["data"] = base64.StdEncoding.EncodeToString(screenshot.Bytes())
				case "Page.getLayoutMetrics":
					result["layoutViewport"] = map[string]int{"clientWidth": 1280}
				default:
					t.Errorf("unexpected forwarded method %q", req.Method)
					return
				}
				if wsjson.Write(r.Context(), ws, map[string]string{"method": "Page.loadEventFired"}) != nil ||
					wsjson.Write(r.Context(), ws, map[string]any{"id": req.ID, "result": result}) != nil {
					return
				}
			}
		default:
			t.Error("unexpected Chromium endpoint")
			http.NotFound(w, r)
		}
	}))
	defer chrome.Close()
	guest := &Server{cfg: Config{BrowserURL: chrome.URL}}
	h2 := httptest.NewUnstartedServer(http.HandlerFunc(guest.browser))
	h2.EnableHTTP2 = true
	h2.StartTLS()
	defer h2.Close()
	request := func(method, path, data string, status int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, h2.URL+path, strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		if path != "/v1/browser/health" {
			req.Header.Set(browserSessionHeader, "test-session")
			req.Header.Set("X-Lamp-Browser-Agent", "test-agent")
			req.Header.Set("X-Lamp-Browser-Agent-Version", "2")
		}
		resp, err := h2.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status || resp.ProtoMajor != 2 {
			t.Fatalf("%s: %d over %s", path, resp.StatusCode, resp.Proto)
		}
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if got := request("GET", "/v1/browser/health", "", 200); !bytes.Contains(got, []byte(`"ready":true`)) {
		t.Fatal("browser health did not establish a page connection")
	}
	if b := request("GET", "/v1/browser/screenshot", "", 200); !bytes.Equal(b, screenshot.Bytes()) {
		t.Fatal("incorrect PNG bytes")
	}
	const valid = `{"id":41,"method":"Page.getLayoutMetrics","params":{}}`
	if b := request("POST", "/v1/browser/cdp", valid, 200); !bytes.Contains(b, []byte("layoutViewport")) {
		t.Fatal("missing CDP result")
	}
	for _, cmd := range []string{
		`{"id":1,"method":"Browser.getVersion"}`,
		`{"id":2,"method":"Page.getLayoutMetrics","targetId":"abc"}`,
		`{"id":3,"method":"DOM.getDocument","params":{"depth":5000}}`,
	} {
		request("POST", "/v1/browser/cdp", cmd, 400)
	}
	request("GET", "/v1/browser/screenshot?targetId=abc", "", 400)
	h1 := httptest.NewServer(http.HandlerFunc(guest.browser))
	defer h1.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	header := http.Header{}
	header.Set(browserSessionHeader, "test-session")
	header.Set("X-Lamp-Browser-Agent", "test-agent")
	header.Set("X-Lamp-Browser-Agent-Version", "2")
	ws, _, err := websocket.Dial(ctx, h1.URL+"/v1/browser/cdp", &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	for i := 1; i <= 2; i++ {
		if err := wsjson.Write(ctx, ws, cdpCommand{ID: i, Method: "Page.getLayoutMetrics"}); err != nil {
			t.Fatal(err)
		}
		var out cdpResult
		if err := wsjson.Read(ctx, ws, &out); err != nil || out.ID != i || !bytes.Contains(out.Result, []byte("layoutViewport")) {
			t.Fatal(out, err)
		}
	}
	if err := wsjson.Write(ctx, ws, cdpCommand{ID: 3, Method: "Browser.getVersion"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ws.Read(ctx); websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Fatal(err)
	}
	if calls.Load() != 4 {
		t.Fatalf("forwarded %d commands", calls.Load())
	}
}

func TestBrowserActionsRequireScopedSessionAndAgent(t *testing.T) {
	s := &Server{}
	for _, tc := range []struct{ path, body, session, agent string }{
		{"/v1/browser/screenshot", "", "", "agent"},
		{"/v1/browser/screenshot", "", "session", ""},
		{"/v1/browser/cdp", `{"id":1,"method":"Page.getLayoutMetrics"}`, "", "agent"},
		{"/v1/browser/action", `{"action":"snapshot","agent_id":"agent","agent_version":1,"session_id":"one"}`, "two", "agent"},
	} {
		method := http.MethodGet
		if tc.body != "" {
			method = http.MethodPost
		}
		req := httptest.NewRequest(method, tc.path, strings.NewReader(tc.body))
		req.Header.Set(browserSessionHeader, tc.session)
		req.Header.Set("X-Lamp-Browser-Agent", tc.agent)
		req.Header.Set("X-Lamp-Browser-Agent-Version", "1")
		w := httptest.NewRecorder()
		s.browser(w, req)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("%s: got %d", tc.path, w.Code)
		}
	}
}

func TestBrowserIsolatedChromium(t *testing.T) {
	binary := os.Getenv("LAMP_TEST_GUEST_CHROMIUM")
	if binary == "" {
		t.Skip("set LAMP_TEST_GUEST_CHROMIUM to run a fresh headless Chromium")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	// The fixture owns its profile and only displays a synthetic local page.
	form := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		if r.URL.Path == "/same" || r.URL.Path == "/cross" {
			label := "Same frame"
			if r.URL.Path == "/cross" {
				label = "Cross frame"
			}
			io.WriteString(w, `<button onclick="if(event.isTrusted)this.textContent='Clicked `+label+`'">`+label+`</button>`)
			return
		}
		io.WriteString(w, `<title>Guest</title><button id=go onclick="if(event.isTrusted)this.textContent='Done'">Go</button><input id=entry>
		<select id=period onchange="document.querySelector('#note').innerText=this.value"><option>Q1</option><option>Q2</option></select>
		<button id=ready onkeydown="document.querySelector('#note').innerText+=' '+event.key">Ready</button>
		<button id=download onclick="document.querySelector('#note').innerText+=' requested'">Download</button>
		<span id=note></span><input type=password id=restricted><div id=host></div>
		<button id=point onmouseenter="if(event.isTrusted)document.querySelector('#note').textContent='Hovered'" onclick="if(event.isTrusted)this.textContent='Point clicked'">Point target</button>
		<iframe src="/same"></iframe><iframe src="http://`+strings.Replace(r.Host, "127.0.0.1", "localhost", 1)+`/cross"></iframe>
		<div style="height:2000px"></div><button id=offscreen onclick="if(event.isTrusted)this.textContent='Offscreen clicked'">Offscreen</button>
		<script>document.querySelector('#host').attachShadow({mode:'closed'}).innerHTML='<button onclick="if(event.isTrusted)this.textContent=\'Shadow clicked\'">Shadow button</button>';
		document.addEventListener('wheel', event=>{if(event.isTrusted)document.querySelector('#note').textContent='Scrolled';});</script>`)
	}))
	defer form.Close()
	cmd := exec.CommandContext(ctx, binary, "--headless", "--disable-gpu", "--no-first-run", "--disable-sync", "--disable-background-networking", "--disable-component-update", "--no-proxy-server", "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1, EXCLUDE localhost", "--site-per-process", "--remote-debugging-address=127.0.0.1", "--remote-debugging-port=0")
	profile := chromiumTestProfile(t, cmd)
	cmd.Args = append(cmd.Args, "--user-data-dir="+profile, "about:blank")
	// A hard kill can leave child processes writing the temporary profile
	// while testing.T cleans it up. Let Chromium stop its children first.
	cmd.Cancel = func() error {
		if err := cmd.Process.Signal(os.Interrupt); err != nil {
			return cmd.Process.Kill()
		}
		return nil
	}
	cmd.WaitDelay = 3 * time.Second
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { cancel(); _ = cmd.Wait() }()
	var origin string
	for ctx.Err() == nil {
		b, err := os.ReadFile(filepath.Join(profile, "DevToolsActivePort"))
		if err == nil {
			p, _, _ := strings.Cut(string(b), "\n")
			origin = "http://127.0.0.1:" + strings.TrimSpace(p)
			sock, err := dialBrowserPage(ctx, origin)
			if err == nil {
				sock.CloseNow()
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if ctx.Err() != nil {
		t.Fatal("isolated Chromium did not start")
	}
	guest := &Server{cfg: Config{BrowserURL: origin}}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(guest.browser))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()
	c := &Client{http: srv.Client()}
	// Preserve the real HTTP/2 test origin while exercising the same SDK method.
	transport := c.http.Transport
	c.http = &http.Client{Transport: browserRoundTrip(func(r *http.Request) (*http.Response, error) {
		target := srv.URL + r.URL.RequestURI()
		req, err := http.NewRequestWithContext(r.Context(), r.Method, target, r.Body)
		if err != nil {
			return nil, err
		}
		req.Header = r.Header
		return transport.RoundTrip(req)
	})}
	action := func(q wire.DesktopRequest) json.RawMessage {
		t.Helper()
		q.SessionID = "form"
		data, err := c.Browser(ctx, q)
		if err != nil {
			t.Fatal(q.Action, err)
		}
		return data
	}
	action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: form.URL})
	for !bytes.Contains(action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"}), []byte("Go")) {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(20 * time.Millisecond)
	}
	request := func(kind string) wire.DesktopRequest {
		return wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: kind}
	}
	var snapshot groundingSnapshot
	for {
		if err := json.Unmarshal(action(request("snapshot")), &snapshot); err != nil {
			t.Fatal(err)
		}
		crossReady := false
		for _, element := range snapshot.Elements {
			crossReady = crossReady || element.Name == "Cross frame"
		}
		if crossReady && len(snapshot.Elements) >= 10 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("missing iframe targets: %+v", snapshot.Elements)
		}
		time.Sleep(25 * time.Millisecond)
	}
	refFor := func(name string, frameDepth, shadowDepth int) string {
		t.Helper()
		for ref, element := range snapshot.Elements {
			if element.Name == name {
				if len(element.FramePath) != frameDepth || len(element.ShadowPath) != shadowDepth || !element.Visible {
					t.Fatalf("unexpected grounding for %q: %+v", name, element)
				}
				return ref
			}
		}
		t.Fatalf("missing target %q: %+v", name, snapshot.Elements)
		return ""
	}
	annotated := request("screenshot")
	annotated.AnnotateSoM = true
	raw := action(request("screenshot"))
	marked := action(annotated)
	_, markedBytes, err := screenshotData(marked)
	if err != nil {
		t.Fatal(err)
	}
	markedImage, err := png.Decode(bytes.NewReader(markedBytes))
	if err != nil {
		t.Fatal(err)
	}
	point := snapshot.Elements[refFor("Point target", 1, 0)].BBox
	r, g, b, _ := markedImage.At(int(point.X+1), int(point.Y+point.Height/2)).RGBA()
	if r>>8 != 255 || g>>8 != 229 || b != 0 || !bytes.Contains(marked, []byte(`"annotate_som":true`)) || !bytes.Equal(raw, action(request("screenshot"))) {
		t.Fatal("SoM did not change the PNG copy independently of the tab")
	}
	for _, target := range []struct {
		name          string
		frame, shadow int
	}{{"Go", 1, 0}, {"Shadow button", 1, 1}, {"Same frame", 2, 0}, {"Cross frame", 2, 0}} {
		click := request("click")
		click.Ref = refFor(target.name, target.frame, target.shadow)
		action(click)
	}
	x, y := point.X+point.Width/2, point.Y+point.Height/2
	hover := request("hover")
	hover.X, hover.Y = &x, &y
	action(hover)
	noteRequest := request("extract")
	noteRequest.Selector = "#note"
	if !bytes.Contains(action(noteRequest), []byte("Hovered")) {
		t.Fatal("coordinate hover wasn't trusted")
	}
	pointClick := request("click")
	pointClick.X, pointClick.Y = &x, &y
	action(pointClick)
	scroll := request("scroll")
	scroll.X, scroll.Y, scroll.DeltaY = &x, &y, 100
	action(scroll)
	for deadline := time.Now().Add(time.Second); !bytes.Contains(action(noteRequest), []byte("Scrolled")); {
		if time.Now().After(deadline) {
			t.Fatal("coordinate wheel wasn't trusted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "type", Selector: "#entry", Text: "Guest note"})
	tree := action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
	for _, effect := range []string{"Done", "Guest note", "Shadow clicked", "Clicked Same frame", "Clicked Cross frame", "Point clicked"} {
		if !bytes.Contains(tree, []byte(effect)) {
			t.Fatalf("missing trusted browser effect %q: %s", effect, tree)
		}
	}
	clickOffscreen := request("click")
	clickOffscreen.Selector = "#offscreen"
	action(clickOffscreen)
	if !bytes.Contains(action(request("snapshot")), []byte("Offscreen clicked")) {
		t.Fatal("offscreen CSS target did not scroll into view")
	}
	action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "select", Selector: "#period", Text: "Q2"})
	action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "press", Selector: "#ready", Text: "Enter"})
	action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "download", Selector: "#download"})
	note := action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "extract", Selector: "#note"})
	if !bytes.Contains(note, []byte("Q2 Enter requested")) {
		t.Fatal("missing select, key or download effect", string(note))
	}
	for _, q := range []wire.DesktopRequest{
		{Action: "type", Selector: "#restricted", Text: "blocked"},
		{Action: "extract", Selector: "#restricted"},
		{Action: "press", Selector: "#ready", Text: "F12"},
		{Action: "select", Selector: "#period", Text: "Q4"},
	} {
		q.SessionID, q.AgentID, q.AgentVersion = "form", "dot-default", 1
		if _, err := c.Browser(ctx, q); err == nil {
			t.Fatal("accepted invalid or sensitive action", q.Action)
		}
	}
	out := action(wire.DesktopRequest{AgentID: "dot-default", AgentVersion: 1, Action: "screenshot"})
	if !bytes.Contains(out, []byte("image/png")) {
		t.Fatal("missing viewport PNG")
	}
	if _, err := c.Browser(ctx, wire.DesktopRequest{SessionID: "form", AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: "file:///some/path"}); err == nil {
		t.Fatal("accepted unsupported scheme")
	}
	if _, err := c.Browser(ctx, wire.DesktopRequest{SessionID: "form", AgentID: "dot-default", AgentVersion: 1, Action: "cdp", Method: "Target.getTargets"}); err == nil {
		t.Fatal("accepted browser-level method")
	}
	t.Run("shared cookies and independent page actions", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			switch r.URL.Path {
			case "/first":
				http.SetCookie(w, &http.Cookie{Name: "shared", Value: "same-owner", Path: "/"})
				io.WriteString(w, "<body style='background:#f00'><button onclick=\"this.textContent='First clicked'\">First page</button>")
			case "/second":
				if cookie, err := r.Cookie("shared"); err == nil && cookie.Value == "same-owner" {
					io.WriteString(w, "<body style='background:#00f'><button onclick=\"this.textContent='Second clicked'\">Second page shares cookie</button>")
				}
			}
		}))
		t.Cleanup(server.Close)
		visit := func(session, path, want string) {
			t.Helper()
			if _, err := c.Browser(ctx, wire.DesktopRequest{SessionID: session, AgentID: "dot-default", AgentVersion: 1, Action: "navigate", URL: server.URL + path}); err != nil {
				t.Fatal(session, err)
			}
			for ctx.Err() == nil {
				tree, err := c.Browser(ctx, wire.DesktopRequest{SessionID: session, AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
				if err == nil && strings.Contains(string(tree), want) {
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			t.Fatal(session, "missing", want)
		}
		visit("ses_A", "/first", "First page")
		visit("ses_B", "/second", "Second page shares cookie")
		for session, want := range map[string]string{"ses_A": "First clicked", "ses_B": "Second clicked"} {
			t.Run(session, func(t *testing.T) {
				t.Parallel()
				if _, err := c.Browser(ctx, wire.DesktopRequest{SessionID: session, AgentID: "dot-default", AgentVersion: 1, Action: "click", Selector: "button"}); err != nil {
					t.Fatal(err)
				}
				tree, err := c.Browser(ctx, wire.DesktopRequest{SessionID: session, AgentID: "dot-default", AgentVersion: 1, Action: "snapshot"})
				if err != nil || !strings.Contains(string(tree), want) {
					t.Fatal("click targeted wrong tab", err)
				}
				data, err := c.Browser(ctx, wire.DesktopRequest{SessionID: session, AgentID: "dot-default", AgentVersion: 1, Action: "screenshot"})
				if err != nil || !bytes.Contains(data, []byte("image/png")) {
					t.Fatal("missing tab screenshot", err)
				}
				_, pngBytes, err := screenshotData(data)
				if err != nil {
					t.Fatal(err)
				}
				img, err := png.Decode(bytes.NewReader(pngBytes))
				if err != nil {
					t.Fatal(err)
				}
				r, _, b, _ := img.At(img.Bounds().Dx()/2, img.Bounds().Dy()/2).RGBA()
				if (session == "ses_A" && r <= b) || (session == "ses_B" && b <= r) {
					t.Fatal("captured another session's viewport")
				}
			})
		}
	})
}

type browserRoundTrip func(*http.Request) (*http.Response, error)

func (f browserRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBrowserDiscoveryStaysOnConfiguredOrigin(t *testing.T) {
	for _, address := range []string{"http://example.invalid:9222", "http://127.0.0.1:9222/debug", "http://someone@127.0.0.1:9222", "http://127.0.0.1:9222/?x=1", "http://127.0.0.1"} {
		if _, err := browserOrigin(address); err == nil {
			t.Fatalf("accepted %q", address)
		}
	}
	var touched atomic.Int64
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { touched.Add(1); w.WriteHeader(http.StatusOK) }))
	defer other.Close()
	for _, mode := range []string{"redirect discovery", "other page origin", "redirect websocket", "browser target path"} {
		t.Run(mode, func(t *testing.T) {
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "redirect discovery" || r.URL.Path == "/devtools/page/abc" {
					http.Redirect(w, r, other.URL, http.StatusFound)
					return
				}
				source := "ws://" + r.Host + "/devtools/page/abc"
				switch mode {
				case "other page origin":
					source = strings.Replace(other.URL, "http:", "ws:", 1) + "/devtools/page/abc"
				case "browser target path":
					source = "ws://" + r.Host + "/devtools/browser/abc"
				}
				_ = json.NewEncoder(w).Encode([]any{map[string]string{"type": "page", "id": "abc", "webSocketDebuggerUrl": source}})
			}))
			defer origin.Close()
			if c, err := dialBrowserPage(t.Context(), origin.URL); err == nil {
				c.CloseNow()
				t.Fatal("accepted unbound target")
			}
			if touched.Load() != 0 {
				t.Fatal("request reached another endpoint")
			}
		})
	}
}
