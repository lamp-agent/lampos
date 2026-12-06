package realtime

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/providers"
	"github.com/redis/go-redis/v9"
)

// Rooms coordinates single-use call admission. Its zero value keeps room state
// in memory. Replicas use NewRooms with a shared Valkey database.
type Rooms struct {
	cache     *redis.Client
	mu        sync.Mutex
	rooms     map[string]localCallRoom
	nextSweep time.Time
}
type localCallRoom struct {
	owner, state, primary string
	expires               time.Time
}

const JoinWindow = 2 * time.Minute
const MaxCallDuration = 24 * time.Hour

var ErrRoomNotFound = errors.New("call room not found")
var _ RoomCoordinator = (*Rooms)(nil)

// NewRooms uses the supplied Valkey client for distributed, single-use admission.
func NewRooms(client *redis.Client) Rooms { return Rooms{cache: client} }

func validateRoom(room Room) error {
	if err := room.Owner.Validate(); err != nil {
		return err
	}
	if room.ID == "" || room.PrimarySessionID == "" || (room.Mode != providers.Voice && room.Mode != providers.Video) {
		return api.ErrInvalid
	}
	return nil
}

func (m *Rooms) Create(ctx context.Context, room Room, transport string) error {
	if err := validateRoom(room); err != nil {
		return err
	}
	op := "create"
	switch transport {
	case "websocket":
	case "livekit":
		op = "create_livekit"
	default:
		return api.ErrInvalid
	}
	return m.change(ctx, room.Owner, room.ID, op, room.PrimarySessionID)
}

func (m *Rooms) Ready(ctx context.Context, owner api.Scope, id string) error {
	return m.change(ctx, owner, id, "ready", "")
}

// Join consumes the initial ticket exactly once. The scope and primary session
// must match the room created before media credentials were returned.
func (m *Rooms) Join(ctx context.Context, room Room) (string, error) {
	if err := validateRoom(room); err != nil {
		return "", err
	}
	if err := m.change(ctx, room.Owner, room.ID, "join", room.PrimarySessionID); err != nil {
		return "", err
	}
	return room.ID, nil
}

func (m *Rooms) JoinLiveKit(ctx context.Context, room Room) error {
	if err := validateRoom(room); err != nil {
		return err
	}
	return m.change(ctx, room.Owner, room.ID, "join_livekit", room.PrimarySessionID)
}

func (m *Rooms) Leave(ctx context.Context, owner api.Scope, id string) error {
	return m.change(ctx, owner, id, "end", "")
}

var changeCallRoom = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) ~= 0 then return -1 end
local own = redis.call('HGET', KEYS[1], 'owner')
local op, actor, ttl = ARGV[1], ARGV[2], ARGV[3]
if op == 'create' or op == 'create_livekit' then
  if own or redis.call('EXISTS', KEYS[3]) ~= 0 then return -2 end
  redis.call('HSET', KEYS[1], 'owner', actor, 'state', op == 'create' and 'ready' or 'livekit_ready', 'primary', ARGV[4])
else
  if own ~= actor then return -1 end
  local state = redis.call('HGET', KEYS[1], 'state')
  if op == 'join' or op == 'join_livekit' then
    local primary = redis.call('HGET', KEYS[1], 'primary')
    if primary ~= ARGV[4] then return -1 end
  end
  if op == 'ready' and state == 'ready' then return 1 end
  if (op == 'join' and state == 'ready') or (op == 'join_livekit' and state == 'livekit_ready') then redis.call('HSET', KEYS[1], 'state', 'active')
  elseif op == 'end' then
    if state == 'ended' then return 1 end
    redis.call('HSET', KEYS[1], 'state', 'ended')
  elseif op == 'active' and state == 'active' then return 1
  else return -2 end
end
redis.call('PEXPIRE', KEYS[1], ttl)
-- Retain only a collision guard with no participant or session identifier.
redis.call('SET', KEYS[3], '1', 'PX', ttl)
return 1`)

func (m *Rooms) change(ctx context.Context, o api.Scope, id, op, primary string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := traffic.RequireLive(ctx, o.TenantID, o.UserID); err != nil {
		return err
	}
	if id == "" || len(id) > 128 {
		return ErrRoomNotFound
	}
	ttl := JoinWindow
	if op == "join" || op == "join_livekit" {
		ttl = MaxCallDuration
	}
	key := ownerkeys.Digest(o)
	if m.cache != nil {
		value, err := changeCallRoom.Run(ctx, m.cache, []string{ownerkeys.CallRoom(o, id), ownerkeys.ErasureFence(o), ownerkeys.CallReservation(id)}, op, key, ttl.Milliseconds(), primary).Int()
		if err != nil {
			return err
		}
		switch value {
		case 1:
			return nil
		case -1:
			return ErrRoomNotFound
		default:
			return api.ErrConflict
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if m.rooms == nil {
		m.rooms = make(map[string]localCallRoom)
	}
	create := op == "create" || op == "create_livekit"
	if create && !now.Before(m.nextSweep) {
		for id, r := range m.rooms {
			if !now.Before(r.expires) {
				delete(m.rooms, id)
			}
		}
		m.nextSweep = now.Add(time.Minute)
	}
	r, exists := m.rooms[id]
	exists = exists && now.Before(r.expires)
	if create {
		if exists {
			return api.ErrConflict
		}
		r = localCallRoom{owner: key, state: "ready", primary: primary}
		if op == "create_livekit" {
			r.state = "livekit_ready"
		}
	} else {
		if !exists || r.owner != key || ((op == "join" || op == "join_livekit") && r.primary != primary) {
			return ErrRoomNotFound
		}
		switch {
		case op == "ready" && r.state == "ready":
			return nil
		case op == "join" && r.state == "ready", op == "join_livekit" && r.state == "livekit_ready":
			r.state = "active"
		case op == "active" && r.state == "active":
			return nil
		case op == "end" && r.state == "ended":
			return nil
		case op == "end":
			r.state = "ended"
		default:
			return api.ErrConflict
		}
	}
	r.expires = now.Add(ttl)
	m.rooms[id] = r
	return nil
}

// Watch cancels the media bridge when a peer leaves through another replica or the shared room expires.
func (m *Rooms) Watch(ctx context.Context, cancel context.CancelFunc, owner api.Scope, id string) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check, stop := context.WithTimeout(ctx, 2*time.Second)
			err := m.change(check, owner, id, "active", "")
			stop()
			if err != nil {
				cancel()
				return
			}
		}
	}
}
