package quota

import (
	"context"
	"strconv"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

// MediaLedger charges one logical generation before its first dispatch. An
// uncertain provider submission and every poll of that job retain one charge.
type MediaLedger interface {
	ReserveMedia(context.Context, Scope, Limits, string, int64) error
}

type mediaAccount struct {
	root, run, app, user, receipt, fingerprint string
}

func mediaKeys(ctx context.Context, s Scope, l Limits, operation string, units int64) (mediaAccount, error) {
	if err := s.validateCompartment(ctx); err != nil {
		return mediaAccount{}, err
	}
	if s.Tenant == "" || s.User == "" || s.Agent == "" || s.Run == "" || s.CreatedAt.IsZero() || operation == "" || units < 1 || units > maximum {
		return mediaAccount{}, api.ErrInvalid
	}
	if err := l.Validate(); err != nil {
		return mediaAccount{}, err
	}
	// A tenant's applications share the authenticated user's daily budget.
	// All involved Valkey keys must share a slot for the atomic reservation.
	root := s.keyRoot() + "media:{" + hash(s.Tenant) + "}"
	return mediaAccount{root: root, run: root + ":run:" + hash(s.Run), app: "app:" + hash(s.App), user: "user:" + hash(s.User), receipt: "op:" + hash(operation), fingerprint: hash(s.Tenant, s.App, s.Agent, s.User, s.Run, s.CreatedAt.UTC().Format(time.RFC3339Nano), operation, strconv.FormatInt(units, 10))}, nil
}

func (k mediaAccount) dayKey(day int64) string { return k.root + ":day:" + strconv.FormatInt(day, 10) }

func (m *Memory) ReserveMedia(ctx context.Context, s Scope, l Limits, operation string, units int64) error {
	k, err := mediaKeys(ctx, s, l, operation, units)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.now()
	day := now.Unix() / 86400
	m.sweepExpired(now, day)
	r := m.runs[k.run]
	if r == nil || !r.expires.After(now) {
		if !s.CreatedAt.Add(retention).After(now) {
			return budgetError()
		}
		r = &runAccount{mediaReceipts: map[string]string{}}
	}
	if f, ok := r.mediaReceipts[k.receipt]; ok {
		if f != k.fingerprint {
			return errReceipt
		}
		return nil
	}
	dk := k.dayKey(day)
	d := m.days[dk]
	if d == nil {
		d = &dayAccount{day: day, used: map[string]int64{}}
	}
	if units > effective(l.AppDailyMediaUnits)-d.used[k.app] || units > effective(l.UserDailyMediaUnits)-d.used[k.user] || units > effective(l.MaxRunMediaUnits)-r.mediaUnits {
		return budgetError()
	}
	d.used[k.app] += units
	d.used[k.user] += units
	r.mediaUnits += units
	r.mediaReceipts[k.receipt] = k.fingerprint
	r.expires = now.Add(retention)
	m.runs[k.run], m.days[dk] = r, d
	return nil
}

var reserveMediaScript = redis.NewScript(`
local now=tonumber(redis.call("TIME")[1])
local day=math.floor(now/86400)
if day~=tonumber(ARGV[1]) then return -2 end
local prior=redis.call("HGET",KEYS[1],ARGV[2])
if prior then
 if prior~=ARGV[3] then return -1 end
 return 1
end
if redis.call("EXISTS",KEYS[1])==0 and tonumber(ARGV[4])+tonumber(ARGV[5])<=now then return 0 end
local function remaining(key,field,limit)
 return tonumber(limit)-tonumber(redis.call("HGET",key,field) or "0")
end
local units=tonumber(ARGV[6])
if units>remaining(KEYS[2],ARGV[7],ARGV[9])
 or units>remaining(KEYS[2],ARGV[8],ARGV[10])
 or units>remaining(KEYS[1],"units",ARGV[11]) then return 0 end
redis.call("HINCRBY",KEYS[2],ARGV[7],units)
redis.call("HINCRBY",KEYS[2],ARGV[8],units)
redis.call("HINCRBY",KEYS[1],"units",units)
redis.call("HSET",KEYS[1],ARGV[2],ARGV[3])
redis.call("EXPIRE",KEYS[1],ARGV[5])
redis.call("EXPIREAT",KEYS[2],(day+3)*86400)
return 1
`)

func (v *Valkey) ReserveMedia(ctx context.Context, s Scope, l Limits, operation string, units int64) error {
	k, err := mediaKeys(ctx, s, l, operation, units)
	if err != nil {
		return err
	}
	for range 2 {
		now, err := v.client.Time(ctx).Result()
		if err != nil {
			return err
		}
		day := now.Unix() / 86400
		n, err := reserveMediaScript.Run(ctx, v.client, []string{k.run, k.dayKey(day)}, day, k.receipt, k.fingerprint, s.CreatedAt.Unix(), int64(retention/time.Second), units, k.app, k.user, effective(l.AppDailyMediaUnits), effective(l.UserDailyMediaUnits), effective(l.MaxRunMediaUnits)).Int()
		if err != nil {
			return err
		}
		switch n {
		case 1:
			return nil
		case 0:
			return budgetError()
		case -2:
			continue
		default:
			return errReceipt
		}
	}
	return errReceipt
}
