package gateway

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/computer/edge/transport"
	"github.com/lamp-agent/lampos/computer/edge/workspace"
	"github.com/lamp-agent/lampos/pkg/identity"
)

// The model can return the success marker only after receiving the contents
// of a random file on the connected device. Runtime and ingress have separate
// listeners and signing keys. The client has only the public enrollment JWKS.
func TestPairedWorkspaceSplitRuntime(t *testing.T) {
	marker := newUUID()
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			Messages []struct{ Role, Content string }
			Tools    json.RawMessage
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			http.Error(w, "invalid model request", 400)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, m := range q.Messages {
			if m.Role == "tool" {
				answer := "missing receipt"
				if strings.Contains(m.Content, marker) || strings.Contains(m.Content, base64.StdEncoding.EncodeToString([]byte(marker))) {
					answer = "verified device read"
				} else {
					t.Errorf("paired workspace returned an unexpected tool receipt: %.350s", m.Content)
				}
				fmt.Fprintf(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":%q},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n", answer)
				return
			}
		}
		if !bytes.Contains(q.Tools, []byte(`"edge_read_file"`)) {
			http.Error(w, "edge read missing from model tools", 400)
			return
		}
		fmt.Fprintln(w, `data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"read-on-device","type":"function","function":{"name":"edge_read_file","arguments":"{\"path\":\"note.txt\"}"}}]},"finish_reason":"tool_calls"}]}`)
		fmt.Fprint(w, "\ndata: [DONE]\n\n")
	}))
	t.Cleanup(model.Close)
	base, ownerToken, foreignToken, deviceTLS := splitAgentServers(t, model.URL, true, nil)
	owner := splitAgentClient{t, base, ownerToken}
	foreign := splitAgentClient{t, base, foreignToken}
	client := splitAgentClient{t, base, ""}
	var capabilities Capabilities
	client.request("GET", "/v1/system/Capabilities", "", nil, &capabilities, 200)
	if capabilities.Phase < 16 || !slices.Contains(capabilities.Available, "edge_workspace_read") || !slices.Contains(capabilities.Available, "edge_local_workspace_rewind") {
		t.Fatal("enabled workspace tools missing from gateway capabilities")
	}
	owner.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	foreign.request("POST", "/v1/me/bootstrap", "", nil, nil, 200)
	const prefix = "/v1/agent-api/edge"
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	var ticket edge.PairTicket
	client.request("POST", prefix+"/pair/start", "", edge.PairStart{DeviceName: "workstation", OSArch: "linux/amd64", PublicKey: pub}, &ticket, 201)
	var info edge.PairInfo
	owner.request("POST", prefix+"/pair/lookup", "", map[string]string{"user_code": ticket.UserCode}, &info, 200)
	fp := sha256.Sum256(pub)
	if info.Fingerprint != hex.EncodeToString(fp[:]) || info.DeviceName != "workstation" {
		t.Fatal("unexpected device on approval screen")
	}
	owner.request("POST", prefix+"/pair/approve", "", map[string]string{"user_code": ticket.UserCode, "key_fingerprint": info.Fingerprint}, nil, 204)
	var paired edge.PairResult
	client.request("POST", prefix+"/pair/poll", "", edge.PairPoll{PairID: ticket.PairID, Signature: ed25519.Sign(private, edge.PairProofMessage(ticket.PairID))}, &paired, 200)
	verifier, err := identity.NewEdgeVerifierWithClock(paired.ServerJWKS, deviceTLS.now)
	if err != nil || paired.Status != edge.Approved {
		t.Fatal("invalid enrollment", err)
	}
	dir := t.TempDir()
	if err = os.WriteFile(filepath.Join(dir, "note.txt"), []byte(marker), 0600); err != nil {
		t.Fatal(err)
	}
	const alias = "test-repo"
	target := edge.Target{DeviceID: paired.DeviceID, MountID: edge.MountID(paired.DeviceID, alias)}
	fs, err := workspace.Open(dir, api.Scope{TenantID: paired.TenantID, UserID: paired.UserID}, target.DeviceID, target.MountID, verifier)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	serveDir := func(ctx context.Context) (http.Header, error) {
		data, _ := json.Marshal(edge.ChallengeRequest{DeviceID: paired.DeviceID})
		req, err := http.NewRequestWithContext(ctx, "POST", deviceTLS.URL+prefix+"/challenge", bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		res, err := deviceTLS.Client().Do(req)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		if res.StatusCode == 403 || res.StatusCode == 404 || res.StatusCode == 401 {
			return nil, api.ErrForbidden
		}
		var nonce edge.Challenge
		if res.StatusCode != 200 || json.NewDecoder(res.Body).Decode(&nonce) != nil {
			return nil, errors.New("invalid device challenge")
		}
		raw, _ := json.Marshal([]edge.MountSpec{{Alias: alias, RootPathDisplay: alias, ExecPolicy: edge.ReadOnly}})
		mounts := base64.RawURLEncoding.EncodeToString(raw)
		h := http.Header{}
		h.Set(edge.HeaderDevice, paired.DeviceID)
		h.Set(edge.HeaderNonce, nonce.Nonce)
		h.Set(edge.HeaderMounts, mounts)
		h.Set(edge.HeaderSignature, base64.RawURLEncoding.EncodeToString(ed25519.Sign(private, edge.ConnectProofMessage(paired.DeviceID, nonce.Nonce, mounts))))
		return h, nil
	}
	go func() {
		done <- transport.Connect(ctx, "wss"+strings.TrimPrefix(deviceTLS.URL, "https")+prefix+"/connect", deviceTLS.Client(), serveDir, fs.Execute)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(4 * time.Second):
			t.Error("device failed to stop")
		}
	})
	var list struct{ Items []edge.Device }
	deadline := time.Now().Add(10 * time.Second)
	for {
		owner.request("GET", prefix+"/devices", "", nil, &list, 200)
		if len(list.Items) == 1 && list.Items[0].Online && len(list.Items[0].Mounts) == 1 && list.Items[0].Mounts[0].MountID == target.MountID {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("paired device did not register the mounted workspace")
		}
		time.Sleep(25 * time.Millisecond)
	}
	foreign.request("GET", prefix+"/devices", "", nil, &list, 200)
	if len(list.Items) != 0 {
		t.Fatal("device visible to another tenant")
	}
	const agentPath = "/v1/agents/paired-reader"
	version := map[string]any{"system_prompt": "Inspect the paired file.", "sandbox_policy": "CLIENT_EDGE", "model_role_overrides": map[string]string{"chat": "subagent.worker"}, "tool_policy": map[string]any{"always_loaded_tools": []string{"edge_read_file"}, "allowed_tools": []string{"edge_read_file"}}}
	owner.request("POST", "/v1/agents", "", map[string]any{"agent_id": "paired-reader", "visibility": "PRIVATE", "archetype": "TASK_SPECIALIST", "version": version}, nil, 201)
	owner.request("POST", "/v1/me/agents/paired-reader/install", "", map[string]any{}, nil, 200)
	var session sessionInfo
	owner.request("POST", agentPath+"/sessions", "", map[string]string{"title": "read personal workspace"}, &session, 201)
	path := "/v1/agent-api/sessions/" + session.ID + "/edge-mount"
	foreign.request("PUT", path, "", target, nil, 403, 404)
	owner.request("PUT", path, "", target, nil, 200)
	run := owner.submit(agentPath+"/messages", "paired-read", "Read note.txt", session.ID)
	owner.verifyTurns(run, "verified device read")
	testEdgeWorkspaceRewind(t, owner, client, paired, private, target, session.ID, dir)
	owner.request("DELETE", prefix+"/devices/"+paired.DeviceID, "", nil, nil, 204)
	var bound edge.Target
	owner.request("GET", path, "", nil, &bound, 200)
	if bound != (edge.Target{}) {
		t.Fatal("revoked device still bound to session")
	}
	owner.request("PUT", path, "", target, nil, 403, 404, 409)
}
