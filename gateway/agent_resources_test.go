package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/artifacts"
	"github.com/lamp-agent/lampos/harness/store"
)

type revokeDuringDownload struct {
	*artifacts.Repository
	revoke func()
}

func (r revokeDuringDownload) DownloadPart(ctx context.Context, o api.Scope, sid, id string, offset int64) (artifacts.Reference, []byte, error) {
	ref, part, err := r.Repository.DownloadPart(ctx, o, sid, id, offset)
	r.revoke()
	return ref, part, err
}

func TestDownloadRechecksGrantAfterFinalRead(t *testing.T) {
	ctx := t.Context()
	o := api.Scope{TenantID: "files", UserID: "owner"}
	db := store.NewMemory()
	_, session, err := db.EnsureDot(ctx, o)
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemoryWithSessions(db)
	ref, err := repo.Put(ctx, o, session.ID, "text/csv", []byte("sensitive,content\n"))
	if err != nil {
		t.Fatal(err)
	}
	s := &service{repo: db, agents: db.AgentRegistry(), access: &access{keys: []credentials{{o, sha256.Sum256([]byte("owner"))}}},
		artifacts: revokeDuringDownload{repo, func() {
			db.AgentRegistry().BindSessionReader(func(api.Scope, string, string) bool { return false })
		}},
	}
	mux := http.NewServeMux()
	s.mountAgentResources(mux)
	path := "/v1/agent-api/sessions/" + session.ID + "/artifacts/" + ref.ID + "/download"
	out := requestAPI(t, mux, "GET", path, "owner", "", "", 403)
	if strings.Contains(out.Body.String(), "sensitive") || out.Header().Get("Content-Disposition") != "" {
		t.Fatal("download outlived the current grant")
	}
}

func TestAgentResourceSplitScopeExpiryAndRange(t *testing.T) {
	ctx := t.Context()
	owner := api.Scope{TenantID: "resources", UserID: "one"}
	foreign := api.Scope{TenantID: "foreign", UserID: owner.UserID}
	m := store.NewMemory()
	dot, session, err := m.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	repo := artifacts.NewMemoryWithSessions(m)
	const pdf = "%PDF-1.7\nfixture\n%%EOF"
	ref, err := repo.Put(ctx, owner, session.ID, "application/pdf", []byte(pdf))
	if err != nil {
		t.Fatal(err)
	}
	r, err := m.CreateRun(ctx, store.Run{Owner: owner, SessionID: session.ID, Input: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := m.ClaimRun(ctx, "worker", time.Minute)
	if err != nil || claim == nil || claim.ID != r.ID {
		t.Fatal("claim", err)
	}
	data := json.RawMessage(`{"type":"tool.result","step":1,"call_id":"call_1","tool_name":"analytics","result":{"rows":4}}`)
	if err = m.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "tool.result", Data: data}); err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("r", 32)
	runtime := &service{roles: Roles{Harness: true}, repo: m, agents: m.AgentRegistry(), runs: m, artifacts: repo, internalToken: key}
	rmux := http.NewServeMux()
	runtime.mountBrain(rmux)
	rpc := httptest.NewServer(rmux)
	defer rpc.Close()
	brain, err := newBrainClient(rpc.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	edge := &service{brain: brain, access: &access{signingKey: []byte(strings.Repeat("s", 32)), keys: []credentials{
		{owner, sha256.Sum256([]byte("owner"))}, {foreign, sha256.Sum256([]byte("foreign"))},
	}}}
	mux := http.NewServeMux()
	edge.mountAgentResources(mux)
	get := func(path, bearer, byteRange string, status int) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		q := httptest.NewRequest(http.MethodGet, path, nil)
		if bearer != "" {
			q.Header.Set("Authorization", "Bearer "+bearer)
		}
		if byteRange != "" {
			q.Header.Set("Range", byteRange)
		}
		mux.ServeHTTP(w, q)
		if w.Code != status {
			t.Fatalf("resource request returned %d, want %d: %s", w.Code, status, w.Body)
		}
		return w
	}
	base := "/v1/agent-api/sessions/" + session.ID
	upload := func(token string, contentLength int64, status int) {
		t.Helper()
		r := httptest.NewRequest("POST", base+"/artifacts", strings.NewReader(pdf))
		r.ContentLength = contentLength
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/pdf")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("publication got %d, want %d", w.Code, status)
		}
		if status == 201 && !strings.Contains(w.Body.String(), ref.ID) {
			t.Fatal("publication ID changed")
		}
	}
	upload("owner", -1, 201)
	upload("owner", maxPublishedArtifactBytes+1, 413)
	upload("foreign", int64(len(pdf)), 404)
	upload("unknown", int64(len(pdf)), 401)
	path := base + "/artifacts/" + ref.ID
	sibling, err := harness.Manual(dot, newUUID(), harness.Task)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.CreateTask(ctx, sibling); err != nil {
		t.Fatal(err)
	}
	// A swarm report stored in its parent can be opened only through that session.
	siblingPath := strings.Replace(path, session.ID, sibling.ID, 1)
	get(siblingPath+"/access", "owner", "", 404)
	get(siblingPath+"/download", "owner", "", 404)
	get(path+"/download", "foreign", "", 404)
	get(path+"/download", "", "", 401)
	get(path+"/download", "owner", "bytes=0-4", 400)
	get(path+"/download?ticket=ignored", "owner", "", 400)
	w := get(path+"/download", "owner", "", 200)
	if w.Body.String() != pdf || w.Header().Get("Content-Type") != "application/pdf" ||
		w.Header().Get("Content-Disposition") != "attachment; filename=LampOS-"+ref.ID+".pdf" ||
		w.Header().Get("X-Lamp-Artifact-SHA256") != ref.SHA256 || w.Header().Get("Location") != "" {
		t.Fatal("owner attachment", w.Header())
	}
	get(path, "", "", 401)
	get(path, "foreign", "", 404)
	meta := get(path, "owner", "", 200)
	if !strings.Contains(meta.Body.String(), ref.SHA256) || strings.Contains(meta.Body.String(), "ObjectKey") {
		t.Fatal("metadata")
	}
	link := func() artifactLink {
		t.Helper()
		var a artifactLink
		w := get(path+"/access", "owner", "", 200)
		if json.Unmarshal(w.Body.Bytes(), &a) != nil || !strings.HasPrefix(a.URL, path+"/content?ticket=") || time.Until(a.Expires) <= 0 || time.Until(a.Expires) > artifactLinkTTL {
			t.Fatal("temporary access response")
		}
		return a
	}
	a := link()
	get(strings.Replace(a.URL, session.ID, sibling.ID, 1), "", "", 403)
	partial := get(a.URL, "", "bytes=0-3", 206)
	if partial.Body.String() != "%PDF" || partial.Header().Get("Content-Range") == "" || partial.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatal("partial", partial.Body, partial.Header())
	}
	get(strings.Replace(a.URL, session.ID, newUUID(), 1), "", "", 403)
	get(strings.Replace(a.URL, ref.ID, newUUID(), 1), "", "", 403)
	expired, err := edge.access.signArtifact(artifactPermit{artifactScope: artifactScope{Owner: owner, Session: session.ID}, ID: ref.ID, Exp: time.Now().Add(-time.Minute).Unix()})
	if err != nil {
		t.Fatal(err)
	}
	get(path+"/content?ticket="+expired, "", "", 403)
	if body := get(link().URL, "", "", 200).Body.String(); body != pdf {
		t.Fatal("freshly issued link", body)
	}

	result := base + "/tool-results/call_1?run_id=" + r.ID
	if body := get(result, "owner", "", 200).Body.String(); !strings.Contains(body, `"rows":4`) || strings.Contains(body, `"step"`) {
		t.Fatal("result", body)
	}
	get(result, "foreign", "", 404)
	get(strings.Replace(result, r.ID, newUUID(), 1), "owner", "", 404)
	get(strings.Replace(result, session.ID, newUUID(), 1), "owner", "", 404)
	get(base+"/tool-results/call_1", "owner", "", 400)
	original := []byte(`{"report":"` + strings.Repeat("result", 2000) + `","total":42}`)
	offload, err := repo.Put(ctx, owner, session.ID, "application/json", original)
	if err != nil {
		t.Fatal(err)
	}
	receipt, _ := json.Marshal(map[string]any{"call_id": "large", "tool_name": "analytics", "result": map[string]string{"status": "ARTIFACT", "artifact_uri": offload.URI, "head": "truncated"}})
	if err = m.AppendRunEvent(ctx, *claim, store.RunEvent{Type: "tool.result", Data: receipt}); err != nil {
		t.Fatal(err)
	}
	body := get(base+"/tool-results/large?run_id="+r.ID, "owner", "", 200).Body.Bytes()
	if !bytes.Contains(body, original) || bytes.Contains(body, []byte("truncated")) {
		t.Fatal("offloaded result was not expanded")
	}
	get(base+"/artifacts/"+offload.ID+"/download", "owner", "", 404)
	// A screenshot and a generated image can have the same stored MIME.
	// Only a generation receipt makes the image eligible for delivery.
	image := bytes.Repeat([]byte{10, 20, 30}, api.MaxDownloadPart)
	screen, err := repo.Put(ctx, owner, session.ID, "image/png", image)
	if err != nil {
		t.Fatal(err)
	}
	file := base + "/artifacts/" + screen.ID + "/download"
	get(file, "owner", "", 404)
	g := artifacts.Generation{OperationHash: strings.Repeat("a", 64), RequestHash: strings.Repeat("b", 64)}
	if _, err := repo.Put(artifacts.WithGeneration(ctx, g), owner, session.ID, "image/png", image); err != nil {
		t.Fatal(err)
	}
	if w := get(file, "owner", "", 200); !bytes.Equal(w.Body.Bytes(), image) || w.Header().Get("X-Lamp-Artifact-SHA256") != screen.SHA256 {
		t.Fatal("multi-part media download", w.Header())
	}
	// A card hydrated when the installation was valid grants no read after
	// the registry stops recognizing the session assignment.
	m.AgentRegistry().BindSessionReader(func(api.Scope, string, string) bool { return false })
	get(file, "owner", "", 403)
}

func TestAgentResourcePostgresMinIO(t *testing.T) {
	dsn, endpoint := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_S3_ENDPOINT")
	if dsn == "" || endpoint == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_S3_*")
	}
	ctx := t.Context()
	cfg := ObjectConfig{Endpoint: endpoint, Region: os.Getenv("LAMP_TEST_S3_REGION"), Bucket: os.Getenv("LAMP_TEST_S3_BUCKET"), AccessKeyEnv: "LAMP_TEST_S3_ACCESS_KEY", SecretKeyEnv: "LAMP_TEST_S3_SECRET_KEY", SessionTokenEnv: "LAMP_TEST_S3_SESSION_TOKEN"}
	blobs, err := cfg.client(os.Getenv)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pg := store.NewPostgres(db)
	repo, err := artifacts.NewPersistent(blobs, pg)
	if err != nil {
		t.Fatal(err)
	}
	owner := api.Scope{TenantID: "hydration-" + newUUID(), UserID: newUUID()}
	_, s, err := pg.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("s", 32)
	runtime := &service{roles: Roles{Harness: true}, repo: pg, agents: pg.AgentRegistry(), runs: pg, artifacts: repo, objects: blobs, internalToken: key}
	rmux := http.NewServeMux()
	runtime.mountBrain(rmux)
	rpc := httptest.NewServer(rmux)
	defer rpc.Close()
	brain, err := newBrainClient(rpc.URL, key)
	if err != nil {
		t.Fatal(err)
	}
	defer brain.HTTP().CloseIdleConnections()
	users := []credentials{{owner, sha256.Sum256([]byte("owner"))}, {api.Scope{TenantID: "foreign", UserID: owner.UserID}, sha256.Sum256([]byte("foreign"))}}
	edge := &service{access: &access{signingKey: []byte(key), keys: users}, brain: brain}
	public := http.NewServeMux()
	edge.mountAgentResources(public)
	base := "/v1/agent-api/sessions/" + s.ID + "/artifacts"
	req := func(method, path, typ string, b []byte, token string, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, bytes.NewReader(b))
		r.Header.Set("Authorization", "Bearer "+token)
		if typ != "" {
			r.Header.Set("Content-Type", typ)
		}
		w := httptest.NewRecorder()
		public.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s returned %d, want %d", method, w.Code, status)
		}
		return w
	}
	for _, tc := range []struct {
		mime string
		data []byte
	}{
		{"application/pdf", singlePagePDF()},
		{"text/csv", bytes.Repeat([]byte("Paris,105\n"), 65000)},
		{"audio/wav", callWAV(bytes.Repeat([]byte{0x12, 0x34}, 240))},
	} {
		t.Run(tc.mime, func(t *testing.T) {
			w := req("POST", base, tc.mime, tc.data, "owner", 201)
			var ref artifacts.Reference
			if json.Unmarshal(w.Body.Bytes(), &ref) != nil || ref.Size != int64(len(tc.data)) || ref.MIME != tc.mime {
				t.Fatal("metadata")
			}
			if again := req("POST", base, tc.mime, tc.data, "owner", 201); again.Body.String() != w.Body.String() {
				t.Fatal("duplicate publication")
			}
			req("POST", base, tc.mime, tc.data, "foreign", 404)
			req("GET", base+"/"+ref.ID, "", nil, "foreign", 404)
			req("GET", base+"/"+ref.ID+"/access", "", nil, "foreign", 404)
			download := base + "/" + ref.ID + "/download"
			req("GET", download, "", nil, "foreign", 404)
			if tc.mime == "audio/wav" {
				// An uploaded WAV has no generation or archived call receipt.
				req("GET", download, "", nil, "owner", 404)
			} else {
				w := req("GET", download, "", nil, "owner", 200)
				if !bytes.Equal(w.Body.Bytes(), tc.data) || w.Header().Get("X-Lamp-Artifact-SHA256") != ref.SHA256 {
					t.Fatal("owner download differs from the original")
				}
			}
			if meta := req("GET", base+"/"+ref.ID, "", nil, "owner", 200); meta.Body.String() != w.Body.String() {
				t.Fatal("read metadata differs")
			}
			access := req("GET", base+"/"+ref.ID+"/access", "", nil, "owner", 200)
			var link artifactLink
			if json.Unmarshal(access.Body.Bytes(), &link) != nil || time.Until(link.Expires) <= 0 {
				t.Fatal("preview grant")
			}
			if tc.mime == "text/csv" {
				if !strings.HasPrefix(link.URL, base+"/"+ref.ID+"/content?ticket=") {
					t.Fatal("CSV preview should use the scoped gateway")
				}
				if got := req("GET", link.URL, "", nil, "owner", 200); !bytes.Equal(got.Body.Bytes(), tc.data) {
					t.Fatal("CSV preview differs from the original")
				}
				return
			}
			if !strings.Contains(link.URL, "X-Amz-Signature=") {
				t.Fatal("MinIO access grant")
			}
			for _, partial := range []bool{false, true} {
				q, err := http.NewRequestWithContext(ctx, http.MethodGet, link.URL, nil)
				if err != nil {
					t.Fatal("invalid access grant")
				}
				want, status := tc.data, 200
				if partial {
					q.Header.Set("Range", "bytes=1-7")
					want, status = tc.data[1:8], 206
				}
				res, err := http.DefaultClient.Do(q)
				if err != nil {
					t.Fatal("object retrieval")
				}
				body, err := io.ReadAll(io.LimitReader(res.Body, 2048))
				res.Body.Close()
				if err != nil || res.StatusCode != status || !bytes.Equal(body, want) {
					t.Fatal("object bytes", res.StatusCode)
				}
			}
		})
	}
	req("POST", base, "image/svg+xml", []byte("<svg/>"), "owner", 415)
	req("POST", base, "application/pdf", []byte("<html/>"), "owner", 415)
	req("POST", base, "application/pdf", nil, "owner", 400)
}

func singlePagePDF() []byte {
	var b bytes.Buffer
	b.WriteString("%PDF-1.4\n")
	offsets := []int{0}
	for i, obj := range []string{"<</Type/Catalog/Pages 2 0 R>>", "<</Type/Pages/Count 1/Kids[3 0 R]>>", "<</Type/Page/Parent 2 0 R/MediaBox[0 0 100 100]/Resources<<>>>>"} {
		offsets = append(offsets, b.Len())
		fmt.Fprintf(&b, "%d 0 obj\n%s\nendobj\n", i+1, obj)
	}
	start := b.Len()
	fmt.Fprintf(&b, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, off := range offsets[1:] {
		fmt.Fprintf(&b, "%010d 00000 n \n", off)
	}
	fmt.Fprintf(&b, "trailer\n<</Size %d/Root 1 0 R>>\nstartxref\n%d\n%%%%EOF\n", len(offsets), start)
	return b.Bytes()
}
