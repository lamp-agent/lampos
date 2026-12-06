package quota

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/redis/go-redis/v9"
)

// Allocation is a prepaid cap for a specific child run and destination Agent.
type Allocation struct {
	Run, Agent         string
	Tokens, AgentDaily int64
}

var ErrSwarmChildrenRunning = errors.New("nested swarm allocations are still outstanding")

type closedSwarm struct {
	parentKey, sourceAgent string
	day                    int64
}

type swarmAllocation struct {
	tokens, inherited, day int64
	sourceAgent            string
}

type SwarmLedger interface {
	ReserveSwarm(context.Context, Scope, Limits, string, []Allocation) error
	SettleSwarmChild(context.Context, Scope, string) error
	AbortSwarm(context.Context, Scope, string, []Allocation) error
}

func credit(run string) string { return "credit:" + hash(run) }
func validateAlloc(ctx context.Context, s Scope, l Limits, id string, children []Allocation) (int64, string, error) {
	if err := s.validateCompartment(ctx); err != nil {
		return 0, "", err
	}
	if s.CreatedAt.IsZero() || s.Tenant == "" || s.User == "" || s.Agent == "" || s.Run == "" || id == "" || len(children) == 0 || len(children) > 32 {
		return 0, "", api.ErrInvalid
	}
	if err := l.Validate(); err != nil {
		return 0, "", err
	}
	seen := map[string]bool{s.Run: true}
	var total int64
	for _, a := range children {
		if a.Run == "" || seen[a.Run] || a.Agent == "" || a.Tokens <= 0 || a.AgentDaily < 0 || a.AgentDaily > maximum || a.Tokens > maximum-total {
			return 0, "", api.ErrInvalid
		}
		seen[a.Run] = true
		total += a.Tokens
	}
	b, err := json.Marshal(children)
	if err != nil {
		return 0, "", err
	}
	return total, hash(s.Tenant, s.User, s.Agent, s.Run, id, string(b)), nil
}

func (m *Memory) ReserveSwarm(ctx context.Context, s Scope, l Limits, id string, children []Allocation) error {
	total, sig, err := validateAlloc(ctx, s, l, id, children)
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
	rk := runKey(s)
	r := m.runs[rk]
	if r == nil || !r.expires.After(now) {
		if !s.CreatedAt.Add(retention).After(now) {
			return budgetError()
		}
		r = &runAccount{bills: map[string]*bill{}}
	}
	key := "swarm:" + id
	if old := r.groups[key]; old != "" {
		if old == "aborted:"+sig {
			return api.ErrConflict
		}
		if old != sig {
			return errReceipt
		}
		return nil
	}
	if r.closed != nil {
		return budgetError()
	}
	dk := dayKey(s, day)
	d := m.days[dk]
	if d == nil {
		d = &dayAccount{day: day, used: map[string]int64{}}
	}
	f := fields(s)
	prior := min(total, d.used[credit(s.Run)])
	if total > effective(l.MaxRunTokens)-r.tokens || total-prior > effective(l.AppDailyTokens)-d.used[f[0]] || total-prior > effective(l.UserDailyTokens)-d.used[f[2]] {
		return budgetError()
	}
	changes := map[string]int64{f[1]: total - prior}
	limits := map[string]int64{f[1]: effective(l.AgentDailyTokens)}
	for _, a := range children {
		field := "agent:" + hash(a.Agent)
		if field != f[1] {
			changes[field] += a.Tokens
		}
		lim := effective(a.AgentDaily)
		if previous, ok := limits[field]; ok {
			lim = min(previous, lim)
		}
		limits[field] = lim
	}
	for k, lim := range limits {
		if d.used[k]+changes[k] > lim {
			return budgetError()
		}
	}
	for k, v := range changes {
		d.used[k] += v
	}
	d.used[f[0]] += total - prior
	d.used[f[2]] += total - prior
	d.used[credit(s.Run)] -= prior
	for _, a := range children {
		d.used[credit(a.Run)] += a.Tokens
		if r.allocations == nil {
			r.allocations = map[string]swarmAllocation{}
		}
		inherited := min(a.Tokens, prior)
		r.allocations[a.Run] = swarmAllocation{a.Tokens, inherited, day, s.Agent}
		prior -= inherited
	}
	if r.groups == nil {
		r.groups = make(map[string]string)
	}
	r.groups[key] = sig
	r.tokens += total
	r.expires = now.Add(retention)
	m.runs[rk], m.days[dk] = r, d
	return nil
}

// SettleSwarmChild releases only the unspent allocation after the child is terminal.
// Missing usage from an interrupted physical call stays charged in the child account.
func (m *Memory) SettleSwarmChild(ctx context.Context, child Scope, parentID string) error {
	if err := child.validateCompartment(ctx); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := child
	parent.Run = parentID
	r := m.runs[runKey(parent)]
	if r == nil {
		return nil
	}
	cap, ok := r.allocations[child.Run]
	if !ok {
		return nil
	}
	c := m.runs[runKey(child)]
	if c == nil {
		c = &runAccount{bills: map[string]*bill{}}
		m.runs[runKey(child)] = c
	}
	if len(c.allocations) > 0 {
		return ErrSwarmChildrenRunning
	}
	c.closed = &closedSwarm{runKey(parent), cap.sourceAgent, cap.day}
	c.expires = m.now().Add(retention)
	spent := c.tokens
	r.tokens += spent - cap.tokens
	delete(r.allocations, child.Run)
	d := m.days[dayKey(child, m.now().Unix()/86400)]
	if d != nil {
		releaseSwarmDay(d, child, parentID, cap, spent)
	}
	return nil
}

// Return unused daily reservations to the allocating run when the allocation
// came from its own prepaid balance. Both source and destination Agent budgets
// cover delegated work; a self-handoff charges the Agent once.
func releaseSwarmDay(d *dayAccount, child Scope, parent string, allocation swarmAllocation, spent int64) {
	if d.day != allocation.day {
		return
	}
	f := fields(child)
	k := credit(child.Run)
	held := d.used[k]
	returned := min(held, allocation.inherited)
	d.used[f[0]] -= held - returned
	d.used[f[2]] -= held - returned
	parentAgent := "agent:" + hash(allocation.sourceAgent)
	if parentAgent != f[1] {
		d.used[f[1]] -= held
		d.used[parentAgent] += max(spent-allocation.tokens, 0)
	}
	d.used[parentAgent] -= held - returned
	if returned > 0 {
		d.used[credit(parent)] += returned
	}
	delete(d.used, k)
}

// All transfers share the existing application hash slot with ordinary reservations.
// A nested swarm can transfer its unused allocation to its specialist children.
var allocateSwarm = redis.NewScript(`
local now=tonumber(redis.call('TIME')[1]);local day=tonumber(ARGV[1])
if math.floor(now/86400)~=day then return -2 end
local old=redis.call('HGET',KEYS[1],ARGV[2])
if old then if old==ARGV[3] then return 1 elseif old=="aborted:"..ARGV[3] then return -4 else return -1 end end
if redis.call('HEXISTS',KEYS[1],'settled_into')==1 then return 0 end
if redis.call('EXISTS',KEYS[1])==0 and tonumber(ARGV[4])+tonumber(ARGV[5])<=now then return 0 end
local function usage(k,f) return tonumber(redis.call('HGET',k,f) or '0') end
local r,d=KEYS[1],KEYS[2]
local total=tonumber(ARGV[6]);local prior=math.min(total,usage(d,ARGV[12]))
if usage(r,'tokens')+total>tonumber(ARGV[7]) or usage(d,'app')+total-prior>tonumber(ARGV[8]) or usage(d,ARGV[10])+total-prior>tonumber(ARGV[9]) then return 0 end
local changes={[ARGV[11]]=total-prior};local limits={[ARGV[11]]=tonumber(ARGV[13])}
for i=14,#ARGV,4 do
 local field=ARGV[i];if field~=ARGV[11] then changes[field]=(changes[field] or 0)+tonumber(ARGV[i+1]) end;limits[field]=math.min(limits[field] or tonumber(ARGV[i+2]),tonumber(ARGV[i+2]))
end
for f,limit in pairs(limits) do if usage(d,f)+changes[f]>limit then return 0 end end
redis.call('HINCRBY',r,'open_children',(#ARGV-13)/4)
redis.call('HINCRBY',r,'tokens',total)
redis.call('HSET',r,ARGV[2],ARGV[3]);redis.call('EXPIRE',r,ARGV[5])
redis.call('HINCRBY',d,'app',total-prior);redis.call('HINCRBY',d,ARGV[10],total-prior)
for f,n in pairs(changes) do redis.call('HINCRBY',d,f,n) end
redis.call('HINCRBY',d,ARGV[12],-prior)
for i=14,#ARGV,4 do
 local cap=tonumber(ARGV[i+1]);local inherited=math.min(cap,prior)
 redis.call('HINCRBY',d,ARGV[i+3],cap)
 redis.call('HSET',r,ARGV[i+3],cjson.encode({cap,inherited,ARGV[11],day}))
 prior=prior-inherited
end
redis.call('EXPIREAT',d,(day+3)*86400)
return 1
`)

func (v *Valkey) ReserveSwarm(ctx context.Context, s Scope, l Limits, id string, children []Allocation) error {
	total, sig, err := validateAlloc(ctx, s, l, id, children)
	if err != nil {
		return err
	}
	f := fields(s)
	for range 2 {
		now, err := v.client.Time(ctx).Result()
		if err != nil {
			return err
		}
		day := now.Unix() / 86400
		args := []any{day, "swarm:" + id, sig, s.CreatedAt.Unix(), int64(retention / time.Second), total, effective(l.MaxRunTokens), effective(l.AppDailyTokens), effective(l.UserDailyTokens), f[2], f[1], credit(s.Run), effective(l.AgentDailyTokens)}
		for _, a := range children {
			args = append(args, "agent:"+hash(a.Agent), a.Tokens, effective(a.AgentDaily), credit(a.Run))
		}
		n, err := allocateSwarm.Run(ctx, v.client, []string{runKey(s), dayKey(s, day)}, args...).Int()
		if err != nil {
			return err
		}
		switch n {
		case -2:
			continue
		case -4:
			return api.ErrConflict
		case 1:
			return nil
		case 0:
			return budgetError()
		default:
			return errReceipt
		}
	}
	return fmt.Errorf("%w: quota day changed", errReceipt)
}

const releaseSwarmDayLua = `
local function releaseDay(d,day,allocation,spent,k,agent,user,parentCredit)
 if day~=allocation[4] or redis.call('EXISTS',d)==0 then return end
 local held=tonumber(redis.call('HGET',d,k) or '0')
 local returned=math.min(held,allocation[2])
 for _,field in ipairs({'app',user,allocation[3]}) do redis.call('HINCRBY',d,field,returned-held) end
 if allocation[3]~=agent then
  redis.call('HINCRBY',d,agent,-held)
  redis.call('HINCRBY',d,allocation[3],math.max(spent-allocation[1],0))
 end
 if returned>0 then redis.call('HINCRBY',d,parentCredit,returned) end
 redis.call('HDEL',d,k)
end
`

var releaseCredit = redis.NewScript(releaseSwarmDayLua + `
local cap=redis.call('HGET',KEYS[2],ARGV[1])
if not cap then return 1 end
if tonumber(redis.call('HGET',KEYS[3],'open_children') or '0')>0 then return 0 end
redis.call('HINCRBY',KEYS[2],'open_children',-1)
local spent=tonumber(redis.call('HGET',KEYS[3],'tokens') or '0')
local allocation=cjson.decode(cap)
redis.call('HSET',KEYS[3],'settled_into',KEYS[2],'settled_agent',allocation[3],'settled_day',allocation[4])
redis.call('EXPIRE',KEYS[3],ARGV[7])
redis.call('HINCRBY',KEYS[2],'tokens',spent-allocation[1])
redis.call('HDEL',KEYS[2],ARGV[1])
releaseDay(KEYS[1],tonumber(ARGV[5]),allocation,spent,ARGV[1],ARGV[3],ARGV[4],ARGV[6])
return 1`)

func (v *Valkey) SettleSwarmChild(ctx context.Context, s Scope, parentID string) error {
	if err := s.validateCompartment(ctx); err != nil {
		return err
	}
	now, err := v.client.Time(ctx).Result()
	if err != nil {
		return err
	}
	f := fields(s)
	parent := s
	parent.Run = parentID
	result, err := releaseCredit.Run(ctx, v.client, []string{dayKey(s, now.Unix()/86400), runKey(parent), runKey(s)}, credit(s.Run), f[0], f[1], f[2], now.Unix()/86400, credit(parentID), int64(retention/time.Second)).Int()
	if err == nil && result == 0 {
		return ErrSwarmChildrenRunning
	}
	return err
}

// AbortSwarm is called only after a definite rejection from the run store.
// The rejected receipt remains terminal if committing the tool error is retried.
func (m *Memory) AbortSwarm(ctx context.Context, s Scope, id string, children []Allocation) error {
	_, sig, err := validateAlloc(ctx, s, Limits{}, id, children)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	r := m.runs[runKey(s)]
	k := "swarm:" + id
	if r == nil || !r.expires.After(m.now()) {
		if !s.CreatedAt.Add(retention).After(m.now()) {
			return nil
		}
		r = &runAccount{bills: map[string]*bill{}, expires: m.now().Add(retention)}
		m.runs[runKey(s)] = r
	}
	if r.groups == nil {
		r.groups = make(map[string]string)
	}
	if r.groups[k] == "" {
		r.groups[k] = "aborted:" + sig
		return nil
	}
	if r.groups[k] == "aborted:"+sig {
		return nil
	}
	if r.groups[k] != sig {
		return errReceipt
	}
	d := m.days[dayKey(s, m.now().Unix()/86400)]
	for _, c := range children {
		allocation, found := r.allocations[c.Run]
		if !found {
			continue
		}
		r.tokens -= allocation.tokens
		delete(r.allocations, c.Run)
		if d != nil {
			child := s
			child.Run, child.Agent = c.Run, c.Agent
			releaseSwarmDay(d, child, s.Run, allocation, 0)
		}
	}
	r.groups[k] = "aborted:" + sig
	return nil
}

var abortSwarm = redis.NewScript(releaseSwarmDayLua + `
local r,d=KEYS[1],KEYS[2];local sig=redis.call('HGET',r,ARGV[1])
if sig=="aborted:"..ARGV[2] then return 1 end
if not sig then
 if redis.call('EXISTS',r)==0 and tonumber(ARGV[5])+tonumber(ARGV[4])<=tonumber(redis.call('TIME')[1]) then return 1 end
 redis.call('HSET',r,ARGV[1],"aborted:"..ARGV[2]);redis.call('EXPIRE',r,ARGV[4]);return 1
end
if sig~=ARGV[2] then return -1 end
for i=8,#ARGV,2 do
 local k,agent=ARGV[i],ARGV[i+1]
 local raw=redis.call('HGET',r,k)
 if raw then
  local allocation=cjson.decode(raw)
  redis.call('HINCRBY',r,'open_children',-1)
  redis.call('HINCRBY',r,'tokens',-allocation[1]);redis.call('HDEL',r,k)
  releaseDay(d,tonumber(ARGV[6]),allocation,0,k,agent,ARGV[3],ARGV[7])
 end
end
redis.call('HSET',r,ARGV[1],"aborted:"..ARGV[2]);return 1`)

func (v *Valkey) AbortSwarm(ctx context.Context, s Scope, id string, children []Allocation) error {
	_, sig, err := validateAlloc(ctx, s, Limits{}, id, children)
	if err != nil {
		return err
	}
	now, err := v.client.Time(ctx).Result()
	if err != nil {
		return err
	}
	args := []any{"swarm:" + id, sig, fields(s)[2], int64(retention / time.Second), s.CreatedAt.Unix(), now.Unix() / 86400, credit(s.Run)}
	for _, c := range children {
		args = append(args, credit(c.Run), "agent:"+hash(c.Agent))
	}
	n, err := abortSwarm.Run(ctx, v.client, []string{runKey(s), dayKey(s, now.Unix()/86400)}, args...).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return errReceipt
	}
	return nil
}
