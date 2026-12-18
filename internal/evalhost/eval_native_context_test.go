package evalhost

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	personalbench "github.com/lamp-agent/lampos/benchmarks/lamp-personal-bench"
	"github.com/lamp-agent/lampos/eval"
	"github.com/lamp-agent/lampos/eval/graders"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func TestNativeFirstAudioObservation(t *testing.T) {
	d := &contextEvalDevice{start: time.Now()}
	chunk := providers.RealtimeEvent{Kind: providers.AudioChunk}
	if err := d.Send(t.Context(), chunk); err != nil || d.firstAudioMS != nil {
		t.Fatal("empty audio produced a latency observation", err)
	}
	chunk.Data = []byte{0, 0}
	if err := d.Send(t.Context(), chunk); err != nil || d.firstAudioMS == nil || *d.firstAudioMS < 0 {
		t.Fatal("non-empty audio missing a latency observation", err)
	}
	// A coarse monotonic clock can put the first frame on the start tick.
	*d.firstAudioMS = 0
	observed := d.firstAudioMS
	if err := d.Send(t.Context(), chunk); err != nil || d.firstAudioMS != observed || *d.firstAudioMS != 0 {
		t.Fatal("later frame replaced a zero-millisecond sample", err)
	}
}

func TestNativeContextEpisodes(t *testing.T) {
	d, err := NewNativeEvalDriver(NativeEvalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"voice_recall", "video_recall", "private_call", "call_barge", "compact_recall", "cold_recall"} {
		t.Run(scenario, func(t *testing.T) {
			nativeContextCheck(t, d, scenario)
		})
	}
}

func TestNativePostgresValkeyColdRecall(t *testing.T) {
	nativeContextCheck(t, nativeEvalWithDataServices(t), "cold_recall")
}

// Exercise the actual PostgreSQL memory weaver, durable lease and lineage-aware
// retriever together. The backend creates and drops a trial-owned schema.
func TestNativePostgresMemoryEvolution(t *testing.T) {
	d := nativeEvalWithDataServices(t)
	d.Options.CrashPostgresDSN = os.Getenv("LAMP_TEST_POSTGRES_DSN")
	dir, err := filepath.Abs("../../deploy/postgres/migrations")
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LAMP_EVAL_MIGRATIONS_DIR", dir)
	cases, err := (personalbench.Loader{}).Load(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		if c.ID != "sleep-time-corrected-residence" {
			continue
		}
		result, err := d.RunEpisode(t.Context(), eval.EpisodeRequest{CaseID: c.ID, Input: c.Input})
		if err != nil {
			t.Fatal(err)
		}
		g, err := (graders.MemoryEvolutionGrader{}).GradeEpisode(t.Context(), c, result)
		if err != nil || !g.Passed {
			t.Fatalf("grade %+v, error %v", g, err)
		}
		return
	}
	t.Fatal("missing shipped memory evolution case")
}

func nativeEvalWithDataServices(t *testing.T) *NativeEvalDriver {
	t.Helper()
	dsn, addr := os.Getenv("LAMP_TEST_POSTGRES_DSN"), os.Getenv("LAMP_TEST_VALKEY_ADDR")
	if addr == "" {
		addr = os.Getenv("LAMP_TEST_REDIS_ADDR")
	}
	if dsn == "" || addr == "" {
		t.Skip("set LAMP_TEST_POSTGRES_DSN and LAMP_TEST_VALKEY_ADDR to run the real cold recall episode")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { client.Close() })
	d, err := NewNativeEvalDriver(NativeEvalOptions{Repository: store.NewPostgres(db), Redis: client})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func nativeContextCheck(t *testing.T, d *NativeEvalDriver, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	in := nativeInput{Scenario: scenario, Fact: "blue " + newUUID(), Spoken: "ABCDEFGHIJ", Prompt: "What information is available?", Rounds: 15}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	result, err := d.RunEpisode(ctx, eval.EpisodeRequest{Input: b})
	if err != nil {
		t.Fatal(err)
	}
	var actual struct {
		Answer    string
		Seeded    bool `json:"call_seeded"`
		Turns     int  `json:"call_turns"`
		Mode      providers.CallMode
		Cleared   bool
		Summary   bool `json:"summary_present"`
		Evicted   bool `json:"source_evicted"`
		ColdReads int  `json:"cold_reads"`
		Refilled  bool `json:"cache_refilled"`
	}
	if err := json.Unmarshal(result.Output, &actual); err != nil {
		t.Fatal(err)
	}
	if scenario == "compact_recall" || scenario == "cold_recall" {
		if actual.Answer != in.Fact || !actual.Summary || !actual.Evicted || actual.ColdReads != 1 || !actual.Refilled {
			t.Fatalf("cold recall %s", result.Output)
		}
		return
	}
	if result.Metrics.TTFAMS == nil || *result.Metrics.TTFAMS < 0 {
		t.Fatal("missing actual time to first audio")
	}
	want := in.Fact + " | " + in.Spoken
	count := 2
	if scenario == "call_barge" {
		want = "ABC [interrupted]"
	}
	if scenario == "private_call" {
		want = "unavailable"
		count = 0
	}
	mode := providers.Voice
	if scenario == "video_recall" {
		mode = providers.Video
	}
	if actual.Answer != want || actual.Mode != mode || actual.Seeded != (scenario != "private_call") || actual.Turns != count || actual.Cleared != (scenario == "call_barge") {
		t.Fatalf("call replay %s", result.Output)
	}
}
