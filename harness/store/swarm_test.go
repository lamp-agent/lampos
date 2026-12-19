package store

import (
	"context"
	"testing"
	"time"
)

type swarmRepository interface {
	runRepository
	RunTraceStore
	SwarmStore
	ExpireSwarms(context.Context, int) (int, error)
}

func TestAnalyzeSwarmFreezesAtJoin(t *testing.T) {
	start := time.Unix(1000, 0)
	join := start.Add(150 * time.Millisecond)
	got := AnalyzeSwarm(start, join, []SwarmMemberTiming{
		{Order: 1, AgentID: "worker-1", FinishedAt: start.Add(10 * time.Millisecond)},
		{Order: 3, AgentID: "worker-2", FinishedAt: start.Add(130 * time.Millisecond)},
		{Order: 2, AgentID: "worker-3", FinishedAt: start.Add(12 * time.Millisecond)},
		{Order: 0, AgentID: "late-after-quorum", FinishedAt: start.Add(141 * time.Millisecond)},
		{Order: 0, AgentID: "unfinished", FinishedAt: time.Time{}},
	})
	if got != (SwarmTiming{BarrierWaitMS: 150, FastestMemberMS: 10, SlowestStragglerMS: 130, StragglerAgentID: "worker-2"}) {
		t.Fatalf("timing includes a late result or omits a completed member: %+v", got)
	}
	if timeout := AnalyzeSwarm(start, join, nil); timeout != (SwarmTiming{BarrierWaitMS: 150}) {
		t.Fatalf("timeout invented a completed member: %+v", timeout)
	}
}

func TestAnalyzeSwarmClockRegression(t *testing.T) {
	start := time.Unix(200, 0)
	members := []SwarmMemberTiming{
		{Order: 2, AgentID: "last", FinishedAt: start.Add(-time.Second)},
		{Order: 1, AgentID: "first", FinishedAt: start.Add(10 * time.Millisecond)},
		{Order: 0, AgentID: "late-after-quorum", FinishedAt: start.Add(time.Millisecond)},
	}
	if got := AnalyzeSwarm(start, start.Add(-time.Second), members); got != (SwarmTiming{StragglerAgentID: "last"}) {
		t.Fatalf("clock jump lost committed straggler: %+v", got)
	}
	if got := AnalyzeSwarm(start, start.Add(20*time.Millisecond), members); got != (SwarmTiming{StragglerAgentID: "last", BarrierWaitMS: 20, FastestMemberMS: 10, SlowestStragglerMS: 10}) {
		t.Fatalf("member timestamp reversed completion order: %+v", got)
	}
}
