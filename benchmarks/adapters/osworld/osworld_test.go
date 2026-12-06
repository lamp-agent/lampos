package osworld_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	wire "github.com/lamp-agent/lampos/api/hands"
	"github.com/lamp-agent/lampos/benchmarks/adapters/osworld"
	"github.com/lamp-agent/lampos/computer/hands"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
)

type finishWithoutAction struct{}

func (finishWithoutAction) Perform(context.Context, string, string, osworld.Workspace) (eval.TrialMetrics, error) {
	return eval.TrialMetrics{}, nil
}

type fileInsteadOfDirectory struct{}

func (fileInsteadOfDirectory) Perform(ctx context.Context, _, _ string, w osworld.Workspace) (eval.TrialMetrics, error) {
	return eval.TrialMetrics{}, w.Action(ctx, wire.EvalActionRequest{Action: "write_file", Path: "Desktop/todo_list_Jan_2"})
}

type wrongDirectoryName struct{}

func (wrongDirectoryName) Perform(ctx context.Context, _, _ string, w osworld.Workspace) (eval.TrialMetrics, error) {
	return eval.TrialMetrics{}, w.Action(ctx, wire.EvalActionRequest{Action: "rename_directory", Path: "Desktop/todo_list_Jan_1", Destination: "Desktop/other"})
}

func TestOSWorldGradesWorkspaceAfterActorFinishes(t *testing.T) {
	verifyOSWorld(t, hands.NewMock())
}

func TestOSWorldHybridOperationsUseIsolatedTrial(t *testing.T) {
	verifyHybrid(t, hands.NewMock())
}

func verifyHybrid(t *testing.T, backend hands.Driver) {
	t.Helper()
	ctx := t.Context()
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	svc, err := hands.New(ctx, hands.Config{HostID: "osworld-" + hex.EncodeToString(nonce[:]), Workers: 1, EnableEval: true}, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	handler, err := svc.Handler("explicit-fixture")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := wire.NewClient(server.URL, "explicit-fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	target := eval.AgentTarget{AgentID: "desktop-agent", AgentVersion: 4}
	b := eval.DesktopBinding{Owner: api.Scope{TenantID: "eval", UserID: "operator"}, AgentTarget: target, DotID: "dot", SessionID: "session", RunID: "run",
		Tools:        []string{"computer_browser_snapshot", "computer_browser_type", "computer_desktop_snapshot", "computer_desktop_action"},
		CheckCurrent: func(context.Context) error { return nil }}
	d := osworld.Driver{Client: client, Candidate: desktopCandidateFunc(func(ctx context.Context, q eval.EpisodeRequest, _ string, _ []string, prepare eval.PrepareDesktop) (eval.EpisodeResult, error) {
		r := eval.EpisodeResult{Owner: b.Owner, AgentTarget: q.AgentTarget, SessionID: b.SessionID, RunID: b.RunID}
		ws, err := prepare(ctx, b)
		if err != nil {
			return r, err
		}
		gui := ws.(eval.DesktopComputerWorkspace)
		if _, err := gui.Computer(ctx, wire.DesktopRequest{Action: "navigate", URL: "https://example.com"}); !errors.Is(err, api.ErrForbidden) {
			t.Fatal("ungranted action", err)
		}
		raw, err := gui.Computer(ctx, wire.DesktopRequest{Action: "snapshot", SessionID: "foreign", RunID: "foreign"})
		var snapshot struct {
			Elements map[string]wire.BrowserElement
		}
		if err != nil || json.Unmarshal(raw, &snapshot) != nil || snapshot.Elements["@e1"].Role != "textbox" {
			t.Fatalf("browser snapshot %s, %v", raw, err)
		}
		if _, err := gui.Computer(ctx, wire.DesktopRequest{Action: "type", Ref: "@e1", Text: "grounded"}); err != nil {
			return r, err
		}
		raw, err = gui.Computer(ctx, wire.DesktopRequest{Action: wire.DesktopSnapshotAction, DesktopSnapshot: &wire.DesktopSnapshotOptions{Width: 80}})
		var snapshotDesktop wire.DesktopSnapshotResult
		if err != nil || json.Unmarshal(raw, &snapshotDesktop) != nil || snapshotDesktop.Width != 80 || snapshotDesktop.Data == "" {
			t.Fatal("desktop screenshot missing", err)
		}
		x, y := 20, 30
		_, err = gui.Computer(ctx, wire.DesktopRequest{Action: wire.DesktopInputAction, DesktopAction: &wire.DesktopActionRequest{Action: "click", X: &x, Y: &y}})
		return r, err
	})}
	input := json.RawMessage(`{"instruction":"Complete the form.","files":{"form.html":"<html><body><input id=\"entry\"></body></html>"},"page":"form.html"}`)
	r, err := d.RunEpisode(ctx, eval.EpisodeRequest{AgentTarget: target, Input: input})
	if err != nil {
		t.Fatal(err)
	}
	c := eval.Case{Expected: json.RawMessage(`{"probes":[{"kind":"dom_text","selector":"#entry","value":"grounded"}]}`)}
	if grade, err := (graders.SandboxStateGrader{Client: client}).GradeEpisode(ctx, c, r); err != nil || !grade.Passed {
		t.Fatal(grade, err)
	}
	if err := r.Cleanup(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDockerOSWorldGradesChromiumAndFileFixtures(t *testing.T) {
	if os.Getenv("LAMP_TEST_HANDS_DOCKER") != "1" {
		t.Skip("requires local worker and desktop images")
	}
	worker := os.Getenv("LAMP_TEST_HANDS_WORKER_IMAGE")
	if worker == "" {
		worker = "lamp-worker:dev"
	}
	desktop := os.Getenv("LAMP_TEST_HANDS_DESKTOP_IMAGE")
	if desktop == "" {
		desktop = "lamp-desktop:dev"
	}
	driver, err := hands.NewDocker(hands.DockerConfig{WorkerImage: worker, DesktopImage: desktop})
	if err != nil {
		t.Fatal(err)
	}
	verifyOSWorld(t, driver)
	verifyHybrid(t, driver)
}

func verifyOSWorld(t *testing.T, backend hands.Driver) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	s, err := hands.New(ctx, hands.Config{HostID: "osworld-" + hex.EncodeToString(nonce[:]), Workers: 1, EnableEval: true}, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	handler, err := s.Handler("explicit-fixture")
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	client, err := wire.NewClient(server.URL, "explicit-fixture", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	pipeline := graders.Pipeline{Sandbox: &graders.SandboxStateGrader{Client: client}}
	cases, err := (osworld.Loader{}).Load(ctx, "")
	if err != nil || len(cases) != 2 {
		t.Fatalf("offline cases: %d, %v", len(cases), err)
	}
	upstream, err := (osworld.Loader{}).Load(ctx, "upstream_testdata")
	if err != nil || len(upstream) != 1 {
		t.Fatalf("upstream case: %d, %v", len(upstream), err)
	}
	cases = append(cases, upstream...)
	owner := api.Scope{TenantID: "eval-fixture", UserID: "actor"}
	used := map[string]bool{}
	for _, c := range cases {
		type scenario struct {
			name   string
			actor  osworld.Actor
			passed bool
		}
		controls := []scenario{
			{"acted", osworld.FixtureActor{}, true}, {"claimed completion", finishWithoutAction{}, false},
		}
		if c.ID == upstream[0].ID {
			controls = append(controls, scenario{"regular file at target", fileInsteadOfDirectory{}, false}, scenario{"only old directory gone", wrongDirectoryName{}, false})
			var calls int
			actor := osworld.ChatActor{Complete: func(_ context.Context, _ string, history []osworld.Message) (string, int64, int64, error) {
				calls++
				last := history[len(history)-1].Text
				switch calls {
				case 1:
					if !strings.Contains(last, "Desktop/todo_list_Jan_1") || strings.Contains(last, "todo_list_Jan_2") {
						return "", 0, 0, errors.New("unexpected initial directory listing")
					}
					return `{"action":"directory_exists","path":"Desktop/todo_list_Jan_1"}`, 1, 1, nil
				case 2:
					if !strings.Contains(last, `"exists":true`) {
						return "", 0, 0, errors.New("directory observation missing")
					}
					return `{"action":"rename_directory","path":"Desktop/todo_list_Jan_1","destination":"Desktop/todo_list_Jan_2"}`, 1, 1, nil
				default:
					return `{"action":"finish"}`, 1, 1, nil
				}
			}}
			controls = append(controls, scenario{"structured actor actions", actor, true})
		}
		for _, tc := range controls {
			t.Run(c.ID+"/"+tc.name, func(t *testing.T) {
				driver := osworld.Driver{Client: client, Owner: owner, Actor: tc.actor}
				r, err := driver.RunEpisode(ctx, eval.EpisodeRequest{RunID: "matrix", CaseID: c.ID, Input: c.Input, Trial: 1})
				if err != nil {
					t.Fatal(err)
				}
				if r.Cleanup == nil || r.SessionID == "" || used[r.RunID] || r.RunID == "" || r.Owner != owner {
					t.Fatal("missing or reused episode resource identity")
				}
				used[r.RunID] = true
				r.Output = json.RawMessage(`"Task complete."`)
				g, err := pipeline.GradeEpisode(ctx, c, r)
				if err != nil || g.Passed != tc.passed || g.Passed != (g.Score == 1) || !g.Passed && g.Score != 0 {
					t.Fatalf("state grade %+v, err %v", g, err)
				}
				if tc.name == "only old directory gone" && (g.Criteria["directory_exists.1"] != 0 || g.Criteria["directory_exists.2"] != 1) {
					t.Fatalf("missing partial observations: %+v", g)
				}
				if err = r.Cleanup(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = pipeline.GradeEpisode(ctx, c, r); !errors.Is(err, api.ErrForbidden) {
					t.Fatalf("grader still reads disposed resources: %v", err)
				}
			})
		}
	}
}
