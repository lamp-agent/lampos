package realtime

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

func testCallRoom(t *testing.T) Room {
	t.Helper()
	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	return Room{
		ID:    fmt.Sprintf("33583b15-48c2-4335-b9ad-%x", suffix),
		DotID: "81d4eb02-fcd5-4aa3-818f-27e51aa51b00", PrimarySessionID: "ab0f2c00-d598-4aa1-8595-ca5184a895d8",
		Owner: api.Scope{TenantID: "first", UserID: "alice"}, Mode: providers.Voice,
	}
}

func TestMemoryRoomAdmission(t *testing.T) {
	var rooms Rooms
	exerciseRoomAdmission(t, &rooms, &rooms, testCallRoom(t))
}

func exerciseRoomAdmission(t *testing.T, a, b *Rooms, room Room) {
	t.Helper()
	ctx := t.Context()
	if err := a.Create(ctx, room, "websocket"); err != nil {
		t.Fatal(err)
	}
	if err := b.Ready(ctx, room.Owner, room.ID); err != nil {
		t.Fatalf("pending room not visible to the second coordinator: %v", err)
	}
	foreign := room
	foreign.Owner.TenantID = "other"
	if err := b.Create(ctx, foreign, "websocket"); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("duplicate creation: %v", err)
	}
	if err := b.Ready(ctx, foreign.Owner, room.ID); !errors.Is(err, ErrRoomNotFound) {
		t.Fatalf("foreign readiness: %v", err)
	}
	if _, err := b.Join(ctx, foreign); !errors.Is(err, ErrRoomNotFound) {
		t.Fatalf("foreign join: %v", err)
	}
	if err := b.Leave(ctx, foreign.Owner, room.ID); !errors.Is(err, ErrRoomNotFound) {
		t.Fatalf("foreign end: %v", err)
	}
	otherSession := room
	otherSession.PrimarySessionID = "507af6f7-0156-4bdc-b23f-a4462b29633e"
	if _, err := b.Join(ctx, otherSession); !errors.Is(err, ErrRoomNotFound) {
		t.Fatalf("joining under a different primary: %v", err)
	}

	const attempts = 16
	start := make(chan struct{})
	results := make(chan error, attempts)
	for n := 0; n < attempts; n++ {
		replica := a
		if n%2 != 0 {
			replica = b
		}
		go func() {
			<-start
			id, err := replica.Join(ctx, room)
			if err == nil && id != room.ID {
				err = fmt.Errorf("joined %q, want %q", id, room.ID)
			}
			results <- err
		}()
	}
	close(start)
	winners := 0
	for range attempts {
		switch err := <-results; {
		case err == nil:
			winners++
		case errors.Is(err, api.ErrConflict):
		default:
			t.Errorf("competing join: %v", err)
		}
	}
	if winners != 1 {
		t.Fatalf("%d concurrent joins started a session", winners)
	}
	if err := a.Ready(ctx, room.Owner, room.ID); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("active room admitted another ticket: %v", err)
	}

	active, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Watch(active, cancel, room.Owner, room.ID)
	}()
	if err := a.Leave(ctx, room.Owner, room.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.Leave(ctx, room.Owner, room.ID); err != nil {
		t.Fatalf("duplicate end: %v", err)
	}
	select {
	case <-stopped:
		if active.Err() == nil {
			t.Fatal("watch returned without stopping media")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("media continued after the other coordinator ended the room")
	}
	if _, err := a.Join(ctx, room); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("ended room restarted: %v", err)
	}
}

func TestSharedRoomAdmission(t *testing.T) {
	for _, env := range []string{"LAMP_TEST_VALKEY_ADDR", "LAMP_TEST_REDIS_ADDR"} {
		t.Run(env, func(t *testing.T) {
			addr := os.Getenv(env)
			if addr == "" {
				t.Skip("set " + env + " for shared call room tests")
			}
			left := redis.NewClient(&redis.Options{Addr: addr})
			right := redis.NewClient(&redis.Options{Addr: addr})
			t.Cleanup(func() { left.Close(); right.Close() })
			a, b := NewRooms(left), NewRooms(right)
			room := testCallRoom(t)
			exerciseRoomAdmission(t, &a, &b, room)

			ctx := t.Context()
			key := ownerkeys.CallRoom(room.Owner, room.ID)
			checkTTL := func(limit time.Duration) {
				t.Helper()
				ttl, err := right.PTTL(ctx, key).Result()
				// Redis uses its host wall clock for expiry. Leave headroom for
				// clock correction while distinguishing a ticket from an active room.
				if err != nil || ttl < limit-time.Minute || ttl > limit+time.Minute {
					t.Fatalf("room TTL = %s, want approximately %s: %v", ttl, limit, err)
				}
			}
			checkTTL(2 * time.Minute)
			room = testCallRoom(t)
			key = ownerkeys.CallRoom(room.Owner, room.ID)
			if err := a.Create(ctx, room, "websocket"); err != nil {
				t.Fatal(err)
			}
			checkTTL(2 * time.Minute)
			if _, err := b.Join(ctx, room); err != nil {
				t.Fatal(err)
			}
			checkTTL(24 * time.Hour)
			if err := left.PExpireAt(ctx, key, time.Unix(1, 0)).Err(); err != nil {
				t.Fatal(err)
			}
			if _, err := a.Join(ctx, room); !errors.Is(err, ErrRoomNotFound) {
				t.Fatalf("expired room join: %v", err)
			}
			if err := b.Ready(ctx, room.Owner, room.ID); !errors.Is(err, ErrRoomNotFound) {
				t.Fatalf("expired room readiness: %v", err)
			}

			// Admission always requires the original primary session.
			room = testCallRoom(t)
			if err := a.Create(ctx, room, "websocket"); err != nil {
				t.Fatal(err)
			}
			if err := left.HDel(ctx, ownerkeys.CallRoom(room.Owner, room.ID), "primary").Err(); err != nil {
				t.Fatal(err)
			}
			if _, err := b.Join(ctx, room); !errors.Is(err, ErrRoomNotFound) {
				t.Fatalf("admitted a room without a primary: %v", err)
			}
			if err := a.Leave(ctx, room.Owner, room.ID); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLiveKitRoomAlreadyActive(t *testing.T) {
	var rooms Rooms
	room := testCallRoom(t)
	if err := rooms.Create(t.Context(), room, "livekit"); err != nil {
		t.Fatal(err)
	}
	if _, err := rooms.Join(t.Context(), room); !errors.Is(err, api.ErrConflict) {
		t.Fatalf("started direct media for a LiveKit room: %v", err)
	}
	if err := rooms.Leave(t.Context(), room.Owner, room.ID); err != nil {
		t.Fatal(err)
	}
}
