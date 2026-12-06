package quota

import (
	"context"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

func validateCheck(ctx context.Context, s Scope, l Limits) error {
	if err := s.validateCompartment(ctx); err != nil {
		return err
	}
	if s.Tenant == "" || s.Agent == "" || s.User == "" || s.Run != "" && s.CreatedAt.IsZero() {
		return api.ErrInvalid
	}
	return l.Validate()
}

// Check never reserves a speculative inference. Reserve remains the final
// atomic gate, including when other workers spend after this snapshot.
func (m *Memory) Check(ctx context.Context, s Scope, l Limits) error {
	if err := validateCheck(ctx, s, l); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := m.now()
	var used map[string]int64
	if d := m.days[dayKey(s, now.Unix()/86400)]; d != nil {
		used = d.used
	}
	held := int64(0)
	if s.Run != "" {
		held = used[credit(s.Run)]
		r := m.runs[runKey(s)]
		if r == nil || !r.expires.After(now) {
			if !s.CreatedAt.Add(retention).After(now) {
				return budgetError()
			}
		} else if r.closed != nil || r.tokens >= effective(l.MaxRunTokens) || r.steps >= effective(l.MaxRunSteps) || r.tools >= effective(l.MaxRunToolCalls) {
			return budgetError()
		}
	}
	f := fields(s)
	if used[f[0]]-held >= effective(l.AppDailyTokens) || used[f[1]]-held >= effective(l.AgentDailyTokens) || used[f[2]]-held >= effective(l.UserDailyTokens) {
		return budgetError()
	}
	return nil
}

// One read-only script observes all four tiers in the same app hash slot.
// Use Valkey's clock for day boundaries, as in the reservation script.
var checkScript = redis.NewScript(`
local now = tonumber(redis.call("TIME")[1])
if math.floor(now/86400) ~= tonumber(ARGV[1]) then return -2 end
local function used(k,field) return tonumber(redis.call("HGET",k,field) or "0") end
local held=0
if #KEYS == 2 then
 if redis.call("HEXISTS",KEYS[2],"settled_into")==1 then return 0 end
 if redis.call("EXISTS",KEYS[2])==0 and tonumber(ARGV[11])<=now then return 0 end
 if used(KEYS[2],"tokens")>=tonumber(ARGV[7]) or used(KEYS[2],"steps")>=tonumber(ARGV[8])
  or used(KEYS[2],"tools")>=tonumber(ARGV[9]) then return 0 end
 held=used(KEYS[1],ARGV[10])
end
if used(KEYS[1],"app")-held>=tonumber(ARGV[2]) or used(KEYS[1],ARGV[5])-held>=tonumber(ARGV[3])
 or used(KEYS[1],ARGV[6])-held>=tonumber(ARGV[4]) then return 0 end
return 1
`)

func (v *Valkey) Check(ctx context.Context, s Scope, l Limits) error {
	if err := validateCheck(ctx, s, l); err != nil {
		return err
	}
	f := fields(s)
	for range 2 {
		clock, err := v.client.Time(ctx).Result()
		if err != nil {
			return err
		}
		day := clock.Unix() / 86400
		keys := []string{dayKey(s, day)}
		if s.Run != "" {
			keys = append(keys, runKey(s))
		}
		result, err := checkScript.Run(ctx, v.client, keys, day, effective(l.AppDailyTokens), effective(l.AgentDailyTokens), effective(l.UserDailyTokens), f[1], f[2], effective(l.MaxRunTokens), effective(l.MaxRunSteps), effective(l.MaxRunToolCalls), credit(s.Run), s.CreatedAt.Unix()+int64(retention/time.Second)).Int64()
		if err != nil {
			return err
		}
		switch result {
		case -2:
			continue
		case 0:
			return budgetError()
		case 1:
			return nil
		default:
			return errReceipt
		}
	}
	return errReceipt
}
