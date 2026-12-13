package gateway

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/gateway/channels"
	"github.com/lamp-agent/lampos/pkg/crypto/envelope"
	"github.com/redis/go-redis/v9"
)

const channelReplyTTL = 7 * 24 * time.Hour

type channelState struct {
	redis *redis.Client
	keys  envelope.KeyWrapper
	mu    sync.Mutex
	local map[string]channelValue
}

type channelValue struct {
	raw     string
	expires time.Time
}

func channelStateKey(owner api.Scope, field string, parts ...string) string {
	return ownerkeys.CachePrefix(owner) + "channel:" + field + ":" + channelDigest(parts...)
}

var channelSetNX = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return -1 end
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then return 1 end
if ARGV[3] == '1' and redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], ARGV[2])
end
return 0`)

func (s *channelState) put(ctx context.Context, key, value string, now time.Time, ttl time.Duration) (bool, error) {
	return s.putOrRenew(ctx, key, value, now, ttl, false)
}

func (s *channelState) putOrRenew(ctx context.Context, key, value string, now time.Time, ttl time.Duration, renew bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if ttl < time.Millisecond {
		return false, api.ErrInvalid
	}
	if s.redis != nil {
		fence, err := ownerkeys.RequestFence(ctx, key)
		if err != nil {
			return false, err
		}
		result, err := channelSetNX.Run(ctx, s.redis, []string{key, fence}, value, ttl.Milliseconds(), renew).Int()
		if err == nil && result < 0 {
			err = api.ErrForbidden
		}
		return result == 1, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if val := s.local[key]; now.Before(val.expires) {
		if renew && val.raw == value {
			val.expires = now.Add(ttl)
			s.local[key] = val
			return true, nil
		}
		return false, nil
	}
	if s.local == nil {
		s.local = make(map[string]channelValue)
	}
	if len(s.local) >= 16384 {
		for name, stored := range s.local {
			if !now.Before(stored.expires) {
				delete(s.local, name)
			}
		}
		if len(s.local) >= 16384 {
			return false, errors.New("channel delivery state full")
		}
	}
	s.local[key] = channelValue{raw: value, expires: now.Add(ttl)}
	return true, nil
}

func (s *channelState) get(ctx context.Context, key string, now time.Time) (string, bool, error) {
	if s.redis != nil {
		value, err := s.redis.Get(ctx, key).Result()
		if errors.Is(err, redis.Nil) {
			return "", false, nil
		}
		return value, err == nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	value := s.local[key]
	return value.raw, now.Before(value.expires), nil
}

// Pin the parent's thread even if its reply arrives first. The same relay
// message must keep its original room on retry.
func (s *channelState) emailThread(ctx context.Context, owner api.Scope, m channels.Message, now time.Time) (string, error) {
	thread := m.Thread
	if m.EmailParentID != "" {
		var err error
		thread, err = s.assignEmailThread(ctx, owner, m.EmailParentID, thread, now)
		if err != nil {
			return "", err
		}
	}
	return s.assignEmailThread(ctx, owner, m.ID, thread, now)
}

func (s *channelState) assignEmailThread(ctx context.Context, owner api.Scope, id, thread string, now time.Time) (string, error) {
	key := channelStateKey(owner, "email-thread", id)
	stored, err := s.put(ctx, key, thread, now, channelReplyTTL)
	if err != nil || stored {
		return thread, err
	}
	thread, found, err := s.get(ctx, key, now)
	if !found && err == nil {
		return "", errors.New("email thread assignment expired")
	}
	return thread, err
}

func (s *channelState) recordTarget(ctx context.Context, owner api.Scope, room, message string, target channels.Target, now time.Time, ttl time.Duration) error {
	key := channelStateKey(owner, "target", room, message)
	raw, err := json.Marshal(target)
	if err != nil {
		return err
	}
	if s.redis != nil && target.Credential != "" {
		defer clear(raw)
		raw, err = envelope.Seal(ctx, s.keys, envelope.Context("channel-reply:v1", key), raw)
		if err != nil {
			return err
		}
	}
	_, err = s.put(ctx, key, string(raw), now, ttl)
	return err
}

// The empty message slot contains only a verified room and its canonical
// thread. A scheduled notification must never reuse a reply token, e-mail
// address, Slack reply timestamp or WhatsApp message ID from another turn.
func (s *channelState) rememberRoom(ctx context.Context, owner api.Scope, key, room, thread string, now time.Time) error {
	raw, err := json.Marshal(channels.Target{Room: room, Thread: thread})
	if err != nil {
		return err
	}
	ok, err := s.putOrRenew(ctx, channelStateKey(owner, "target", key, ""), string(raw), now, channelReplyTTL, true)
	if !ok && err == nil {
		return api.ErrConflict
	}
	return err
}

func (s *channelState) target(ctx context.Context, owner api.Scope, room, message string, now time.Time, credentialed bool) (channels.Target, bool, error) {
	var target channels.Target
	key := channelStateKey(owner, "target", room, message)
	value, found, err := s.get(ctx, key, now)
	if err != nil || !found {
		return target, found, err
	}
	raw := []byte(value)
	if s.redis != nil && credentialed {
		raw, err = envelope.Open(ctx, s.keys, envelope.Context("channel-reply:v1", key), raw)
		if err != nil {
			return target, false, err
		}
		defer clear(raw)
	}
	err = json.Unmarshal(raw, &target)
	if err == nil && credentialed != (target.Credential != "") {
		err = errors.New("invalid channel reply credential state")
	}
	return target, err == nil, err
}

var channelFinish = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return 0 end
if ARGV[2] == '1' then
    if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
    redis.call('SET', KEYS[1], 'done', 'PX', ARGV[3])
    return 1
end
redis.call('DEL', KEYS[1])
return 1`)

func (s *channelState) finish(ctx context.Context, key, claim string, now time.Time, delivered bool) error {
	if s.redis != nil {
		fence, err := ownerkeys.RequestFence(ctx, key)
		if err != nil {
			return err
		}
		changed, err := channelFinish.Run(ctx, s.redis, []string{key, fence}, claim, delivered, channelReplyTTL.Milliseconds()).Int()
		if err == nil && changed != 1 {
			return api.ErrConflict
		}
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.local[key]
	if v.raw != claim || !now.Before(v.expires) {
		return api.ErrConflict
	}
	if delivered {
		s.local[key] = channelValue{raw: "done", expires: now.Add(channelReplyTTL)}
	} else {
		delete(s.local, key)
	}
	return nil
}

func (s *channelState) deliver(ctx context.Context, owner api.Scope, eventID string, clock func() time.Time, send func() error) error {
	key := channelStateKey(owner, "event", eventID)
	claim := rand.Text()
	acquired, err := s.put(ctx, key, claim, clock(), 30*time.Second)
	if err != nil {
		return err
	}
	if !acquired {
		prior, _, err := s.get(ctx, key, clock())
		if err == nil && prior == "done" {
			return nil
		}
		return errors.New("channel reply delivery in progress")
	}
	err = send()
	// A provider may acknowledge the reply just as our request deadline ends.
	// Finalize under a fresh bounded context to preserve the receipt.
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	return errors.Join(err, s.finish(finish, key, claim, clock(), err == nil))
}

func (s *channelState) deliverPart(ctx context.Context, owner api.Scope, eventID string, part int, clock func() time.Time, send func() error) error {
	key := channelStateKey(owner, "part", eventID, strconv.Itoa(part))
	_, done, err := s.get(ctx, key, clock())
	if err != nil || done {
		return err
	}
	if s.redis != nil {
		fence, err := ownerkeys.RequestFence(ctx, key)
		if err != nil {
			return err
		}
		if erased, err := s.redis.Exists(ctx, fence).Result(); err != nil {
			return err
		} else if erased != 0 {
			return api.ErrForbidden
		}
	}
	if err := send(); err != nil {
		return err
	}
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), 500*time.Millisecond)
	defer cancel()
	_, err = s.put(finish, key, "done", clock(), channelReplyTTL)
	return err
}
