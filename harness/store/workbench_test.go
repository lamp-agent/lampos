package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/harness"
)

type workbenchRepo interface {
	Repository
	WorkbenchHistoryStore
	CreateRun(context.Context, Run) (Run, error)
	CancelRun(context.Context, api.Scope, string) (Run, error)
}

func TestWorkbenchArchivedHistory(t *testing.T) { exerciseWorkbench(t, NewMemory()) }

func TestPostgresWorkbenchArchivedHistory(t *testing.T) {
	exerciseWorkbench(t, NewPostgres(postgresTestPool(t)))
}

func exerciseWorkbench(t *testing.T, repo workbenchRepo) {
	t.Helper()
	ctx := context.Background()
	owner := api.Scope{TenantID: "workbench", UserID: newID()}
	foreign := api.Scope{TenantID: "workbench-other", UserID: owner.UserID}
	dot, _, err := repo.EnsureDot(ctx, owner)
	if err != nil {
		t.Fatal(err)
	}
	tasks := make([]harness.Session, 2)
	for i := range tasks {
		tasks[i], err = harness.Manual(dot, newID(), harness.Task)
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.CreateTask(ctx, tasks[i]); err != nil {
			t.Fatal(err)
		}
	}
	s := tasks[0]
	event := harness.SessionEvent{ID: newID(), Owner: owner, DotID: dot.ID, SessionID: s.ID,
		Role: api.User, Modality: api.Text, Text: "past session"}
	if err := repo.Append(ctx, event, 0); err != nil {
		t.Fatal(err)
	}
	var latest Run
	for range 2 {
		latest, err = repo.CreateRun(ctx, Run{Owner: owner, SessionID: s.ID, Input: json.RawMessage(`{"text":"next"}`)})
		if err != nil {
			t.Fatalf("create task run: %v", err)
		}
		if _, err := repo.CancelRun(ctx, owner, latest.ID); err != nil {
			t.Fatalf("cancel task run: %v", err)
		}
	}
	if err := repo.ArchiveTask(ctx, owner, s.ID); err != nil {
		t.Fatalf("archive task: %v", err)
	}
	var pages []TaskWindow
	cursor := ""
	for range 2 {
		page, err := repo.WorkbenchTasks(ctx, owner, cursor, 1)
		if err != nil || len(page) != 1 || page[0].Session.ID <= cursor {
			t.Fatalf("task page = %+v, %v", page, err)
		}
		pages = append(pages, page[0])
		cursor = page[0].Session.ID
	}
	for _, task := range pages {
		if task.Session.ID == s.ID {
			if !task.Archived || task.LatestRun == nil || task.LatestRun.ID != latest.ID || len(task.LatestRun.Input) != 0 {
				t.Fatalf("archived window = %+v", task)
			}
		} else if task.Archived || task.LatestRun != nil {
			t.Fatalf("untouched window = %+v", task)
		}
	}
	events, head, err := repo.WorkbenchHistory(ctx, owner, s.ID, 0, 1)
	if err != nil || len(events) != 1 || events[0].ID != event.ID || head < 2 {
		t.Fatalf("archived history = %+v, head %d, err %v", events, head, err)
	}
	if later, laterHead, err := repo.WorkbenchHistory(ctx, owner, s.ID, 1, 1); err != nil || len(later) != 0 || laterHead != head {
		t.Fatalf("next page = %+v, head %d, err %v", later, laterHead, err)
	}
	if page, err := repo.WorkbenchTasks(ctx, foreign, "", 10); err != nil || len(page) != 0 {
		t.Fatalf("foreign tasks = %+v, %v", page, err)
	}
	if _, head, err := repo.WorkbenchHistory(ctx, foreign, s.ID, 0, 1); !errors.Is(err, ErrNotFound) || head != 0 {
		t.Fatalf("foreign history head %d, err %v", head, err)
	}
}
