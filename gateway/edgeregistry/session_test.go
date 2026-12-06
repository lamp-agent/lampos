package edgeregistry

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/edge"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/store"
)

func TestBindingRequiresActiveNativeRootSession(t *testing.T) {
	for _, driver := range []string{"memory", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			ctx := t.Context()
			tenant := "edge-room-" + strings.ToLower(rand.Text())
			owner := api.Scope{TenantID: tenant, UserID: "owner"}
			var registry edge.Registry
			var sessions harness.SessionStore
			var db *sql.DB
			if driver == "memory" {
				sessions = store.NewMemory()
				registry = NewMemory(sessions.Get)
			} else {
				dsn := os.Getenv("LAMP_TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("database test DSN is unset")
				}
				var err error
				db, err = sql.Open("postgres", dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				sessions, registry = store.NewPostgres(db), NewPostgres(db)
			}
			check := func(principal api.Scope, id string, allowed bool) {
				t.Helper()
				for _, read := range []bool{false, true} {
					var err error
					if read {
						_, err = registry.Binding(ctx, principal, id)
					} else {
						err = registry.Bind(ctx, principal, id, edge.Target{})
					}
					if allowed && err != nil || !allowed && !errors.Is(err, api.ErrForbidden) {
						t.Fatalf("session %s read=%v allowed=%v: %v", id, read, allowed, err)
					}
				}
			}
			_, primary, err := sessions.EnsureDot(ctx, owner)
			if err != nil {
				t.Fatal(err)
			}
			check(owner, primary.ID, true)
			source := harness.SessionEvent{ID: edge.MountID(primary.ID, "origin"), DotID: primary.DotID, SessionID: primary.ID, Owner: owner, Role: api.User, Modality: api.Text, Text: "delegate"}
			if err = sessions.Append(ctx, source, primary.LastSeq); err != nil {
				t.Fatal(err)
			}
			task := harness.Session{Owner: owner, DotID: primary.DotID, Kind: harness.Task, AgentID: primary.AgentID, AgentVersion: primary.AgentVersion, ID: edge.MountID(primary.ID, "task")}
			if err = sessions.CreateTask(ctx, task); err != nil {
				t.Fatal(err)
			}
			check(owner, task.ID, true)
			if err = sessions.ArchiveTask(ctx, owner, task.ID); err != nil {
				t.Fatal(err)
			}
			check(owner, task.ID, false)
			task.ID, task.ParentSessionID, task.SpawnedFromEventID = edge.MountID(primary.ID, "derived"), primary.ID, source.ID
			if err = sessions.CreateTask(ctx, task); err != nil {
				t.Fatal(err)
			}
			check(owner, task.ID, false)
			appOwner := api.Scope{TenantID: "app." + tenant, UserID: owner.UserID}
			_, synthetic, err := sessions.EnsureDot(ctx, appOwner)
			if err != nil {
				t.Fatal(err)
			}
			check(appOwner, synthetic.ID, false)
			if ingress, ok := sessions.(store.ExternalIngress); ok {
				if db != nil {
					_, err = db.ExecContext(ctx, `INSERT INTO tenant_apps(id,name,api_key_hash,allowed_agent_ids,status) VALUES($1,$1,$2,'["dot-default"]','ACTIVE')`, tenant, digest(tenant))
					if err != nil {
						t.Fatal(err)
					}
				}
				receipt, err := ingress.Ingress(ctx, store.ExternalMessage{Owner: owner, AppID: tenant, AgentID: primary.AgentID, ExternalSessionKey: "room", ExternalMessageID: "message", UpsertSession: true, Topology: "DIRECT", DeliveryMode: store.IngestOnly, Text: "hello", Participant: api.Participant{ActorType: "HUMAN", ActorID: owner.UserID, DisplayName: "Owner"}})
				if err != nil {
					t.Fatal(err)
				}
				check(owner, receipt.SessionID, false)
			}
		})
	}
}
