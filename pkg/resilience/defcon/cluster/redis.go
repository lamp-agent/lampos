// Package cluster implements the authoritative multi-replica DEFCON control register.
package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/pkg/resilience/defcon"
	"github.com/redis/go-redis/v9"
)

// Equal hash tags keep every key in one Valkey cluster slot. All timestamps in
// the shared state come from the writable primary. Votes expire after a crashed
// replica stops sampling. The manual override remains pinned during recovery.
const prefix = "lamp:{defcon}:"

func stateKeys(prefix string) []string {
	return []string{prefix + "state", prefix + "pressure", prefix + "brownout", prefix + "critical", prefix + "transitions", prefix + "changed"}
}

const retention = 7 * 24 * time.Hour

var update = redis.NewScript(`
local k=KEYS[1]
local now=redis.call('TIME')
local ms=now[1]*1000+math.floor(now[2]/1000)
local us=now[1]*1000000+now[2]
local born=redis.call('EXISTS',k)==0
if born then
    redis.call('HSET',k,'level',3,'auto',0,'manual',1,'revision',0,'recover',0,'profile',ARGV[7])
end
if redis.call('HGET',k,'profile')~=ARGV[7] then return redis.error_reply('DEFCON profile mismatch') end
local s=redis.call('HMGET',k,'level','auto','manual','revision','recover')
local level,auto,manual,rev,recover=tonumber(s[1]),tonumber(s[2]),tonumber(s[3]),tonumber(s[4]),tonumber(s[5])
local action=ARGV[1]
local value=tonumber(ARGV[2])
local ttl=tonumber(ARGV[6])
if action=='observe' then
    local wanted=0
    for i=1,3 do
        redis.call('ZREMRANGEBYSCORE',KEYS[i+1],'-inf',ms)
        if value>=i then
            redis.call('ZADD',KEYS[i+1],ms+tonumber(ARGV[4]),ARGV[3])
            redis.call('PEXPIRE',KEYS[i+1],ttl)
        else
            redis.call('ZREM',KEYS[i+1],ARGV[3])
        end
        if redis.call('ZCARD',KEYS[i+1])>0 then wanted=i end
    end
    if wanted>=auto then auto=wanted;recover=0
    elseif recover==0 or ms<recover then recover=ms
    elseif ms-recover>=tonumber(ARGV[5]) then auto=auto-1;recover=ms end
elseif action=='operator' then manual=1;level=value
elseif action=='automatic' then manual=0
end
if manual==0 then level=auto end
local changed=0
if born or level~=tonumber(s[1]) or auto~=tonumber(s[2]) or manual~=tonumber(s[3]) then
    changed=1;rev=math.max(rev+1,us)
    redis.call('XADD',KEYS[5],'MAXLEN','~',4096,'*','revision',rev,'level',level,'automatic',auto,'manual',manual,'action',action)
    redis.call('PEXPIRE',KEYS[5],ttl)
end
redis.call('HSET',k,'level',level,'auto',auto,'manual',manual,'revision',rev,'recover',recover)
redis.call('PEXPIRE',k,ttl)
if changed==1 then redis.call('PUBLISH',KEYS[6],rev) end
return {level,auto,manual,rev,changed}
`)

type Store struct {
	client  *redis.Client
	replica string
	cfg     defcon.Config
	keys    []string
}

func Open(url string, cfg defcon.Config) (*Store, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, errors.New("invalid DEFCON Valkey configuration")
	}
	opt.DialTimeout = time.Second
	opt.ReadTimeout = time.Second
	opt.WriteTimeout = time.Second
	opt.MaxRetries = -1
	opt.ContextTimeoutEnabled = true
	cfg, err = cfg.Normalized()
	if err != nil {
		return nil, err
	}
	return &Store{client: redis.NewClient(opt), replica: rand.Text(), cfg: cfg, keys: stateKeys(prefix)}, nil
}
func (s *Store) Close() error { return s.client.Close() }

// Check verifies an existing register with the same profile checks as the
// controller. A new deployment can initialize an absent register at startup.
func (s *Store) Check(ctx context.Context) error {
	found, err := s.client.Exists(ctx, s.keys[0]).Result()
	if err != nil || found == 0 {
		return err
	}
	_, err = s.Read(ctx)
	return err
}

func (s *Store) Read(ctx context.Context) (defcon.Snapshot, error) {
	vals, err := s.client.HMGet(ctx, s.keys[0], "level", "auto", "manual", "revision", "profile").Result()
	if err != nil || len(vals) != 5 || vals[0] == nil {
		return defcon.Snapshot{}, errors.New("DEFCON control state unavailable")
	}
	if vals[4] != s.profile() {
		return defcon.Snapshot{}, errors.New("inconsistent DEFCON deployment profile")
	}
	n := make([]int64, 4)
	for i := range n {
		str, ok := vals[i].(string)
		if !ok {
			return defcon.Snapshot{}, errors.New("invalid DEFCON state")
		}
		n[i], err = strconv.ParseInt(str, 10, 64)
		if err != nil {
			return defcon.Snapshot{}, errors.New("invalid DEFCON state")
		}
	}
	return decode(n)
}
func decode(n []int64) (defcon.Snapshot, error) {
	if len(n) < 4 || n[0] < 0 || n[0] > 3 || n[1] < 0 || n[1] > 3 || n[2] < 0 || n[2] > 1 || n[3] < 1 {
		return defcon.Snapshot{}, errors.New("invalid DEFCON state")
	}
	return defcon.Snapshot{Level: defcon.Level(n[0]), Automatic: defcon.Level(n[1]), Manual: n[2] == 1, Revision: uint64(n[3])}, nil
}
func (s *Store) profile() string {
	return fmt.Sprintf("%d/%d/%d/%d", s.cfg.Interval, s.cfg.EscalateAfter, s.cfg.Cooldown, s.cfg.SlowFirstToken)
}
func (s *Store) Apply(ctx context.Context, a defcon.Action, l defcon.Level) (defcon.Snapshot, bool, error) {
	if (a != defcon.Vote && a != defcon.Manual && a != defcon.Auto) || l > defcon.SafeReadonly {
		return defcon.Snapshot{}, false, errors.New("invalid DEFCON update")
	}
	n, err := update.Run(ctx, s.client, s.keys, string(a), int(l), s.replica, (4 * s.cfg.Interval).Milliseconds(), s.cfg.Cooldown.Milliseconds(), retention.Milliseconds(), s.profile()).Int64Slice()
	if err != nil || len(n) != 5 {
		return defcon.Snapshot{}, false, errors.New("DEFCON update unavailable or deployment profile differs")
	}
	v, err := decode(n)
	return v, n[4] == 1, err
}

// Watch notifications are hints. Every sampler tick also reads the primary
// inside its atomic update, handling reconnects and missed publications.
func (s *Store) Watch(ctx context.Context, notify func()) {
	sub := s.client.Subscribe(ctx, s.keys[5])
	defer sub.Close()
	ch := sub.Channel()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-ch:
			if !ok {
				return
			}
			notify()
		}
	}
}
