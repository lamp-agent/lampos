package quota

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

type Valkey struct{ client redis.UniversalClient }

func NewValkey(c redis.UniversalClient) *Valkey { return &Valkey{client: c} }

// All keys share one app hash tag for Redis Cluster. Each operation reserves
// every tier or none, and the receipt remains available for idempotent settlement.
var reserveScript = redis.NewScript(`
local now = tonumber(redis.call("TIME")[1])
local day = math.floor(now/86400)
if day ~= tonumber(ARGV[1]) then return {-2,0,0} end
local op = ARGV[2]
local receipt = redis.call("HGET", KEYS[1], op)
if receipt then
 local old = cjson.decode(receipt)
 if old[1] ~= ARGV[3] then return {-3,0,0} end
 return {1,old[2],old[3]}
end
if redis.call("HEXISTS",KEYS[1],"settled_into")==1 then return {0,0,0} end
if redis.call("EXISTS", KEYS[1]) == 0 and tonumber(ARGV[4]) + tonumber(ARGV[5]) <= now then return {0,0,0} end
local function value(key,field) return tonumber(redis.call("HGET",key,field) or "0") end
local held=value(KEYS[2],ARGV[17])
local balance=math.min(tonumber(ARGV[6])-value(KEYS[2],"app")+held,
 tonumber(ARGV[7])-value(KEYS[2],ARGV[12])+held, tonumber(ARGV[8])-value(KEYS[2],ARGV[13])+held,
 tonumber(ARGV[9])-value(KEYS[1],"tokens"))
local prompt,output=tonumber(ARGV[14]),tonumber(ARGV[15])
if ARGV[16]=="1" then
 if value(KEYS[1],"tools")>=tonumber(ARGV[11]) then return {0,0,0} end
 redis.call("HINCRBY",KEYS[1],"tools",1)
else
 local granted=math.min(output,balance-prompt)
 if value(KEYS[1],"steps")>=tonumber(ARGV[10]) or granted<0 or (output>0 and granted==0) then return {0,0,0} end
 output=granted
 redis.call("HINCRBY",KEYS[1],"steps",1)
end
local cost=prompt+output
local prepaid=math.min(cost,held)
if prepaid>0 then redis.call("HINCRBY",KEYS[2],ARGV[17],-prepaid) end
redis.call("HINCRBY",KEYS[1],"tokens",cost)
for _,field in ipairs({"app",ARGV[12],ARGV[13]}) do redis.call("HINCRBY",KEYS[2],field,cost-prepaid) end
redis.call("HSET",KEYS[1],op,cjson.encode({ARGV[3],day,output,prompt,-1,prepaid}))
redis.call("EXPIRE",KEYS[1],ARGV[5])
redis.call("EXPIREAT",KEYS[2],(day+3)*86400)
return {1,day,output}
`)

func fingerprint(s Scope, c Charge) string {
	return hash(s.Tenant, s.App, s.Agent, s.User, s.Run, strconv.FormatInt(s.CreatedAt.UnixNano(), 10), c.Operation, strconv.FormatInt(c.Prompt, 10), strconv.FormatInt(c.Output, 10), strconv.FormatBool(c.Tool), strconv.FormatBool(c.Embedding))
}
func (v *Valkey) Reserve(ctx context.Context, s Scope, l Limits, c Charge) (Reservation, error) {
	var none Reservation
	s.CreatedAt = s.CreatedAt.UTC()
	if err := validate(ctx, s, l, c); err != nil {
		return none, err
	}
	f := fields(s)
	for range 2 {
		clock, err := v.client.Time(ctx).Result()
		if err != nil {
			return none, err
		}
		day := clock.Unix() / 86400
		values, err := reserveScript.Run(ctx, v.client, []string{runKey(s), dayKey(s, day)}, day, "op:"+hash(c.Operation), fingerprint(s, c), s.CreatedAt.Unix(), int64(retention/time.Second), effective(l.AppDailyTokens), effective(l.AgentDailyTokens), effective(l.UserDailyTokens), effective(l.MaxRunTokens), effective(l.MaxRunSteps), effective(l.MaxRunToolCalls), f[1], f[2], c.Prompt, c.Output, c.Tool, credit(s.Run)).Int64Slice()
		if err != nil {
			return none, err
		}
		if len(values) != 3 {
			return none, errReceipt
		}
		switch values[0] {
		case -2:
			continue
		case 0:
			return none, budgetError()
		case 1:
			return Reservation{Scope: s, Charge: c, Day: values[1], Output: values[2]}, nil
		default:
			return none, errReceipt
		}
	}
	return none, errReceipt
}

var settleScript = redis.NewScript(`
local encoded=redis.call("HGET",KEYS[1],ARGV[1])
if not encoded then return -1 end
local r=cjson.decode(encoded)
if r[1]~=ARGV[2] or r[2]~=tonumber(ARGV[3]) or r[3]~=tonumber(ARGV[4]) then return -1 end
local actual=tonumber(ARGV[5])
local diff=actual-r[3]-r[4]
if r[5]>=0 then
 if r[5]~=actual then return -1 end
else
 local i=1
 local source=ARGV[6]
 local agents={}
 while true do
  local parent=redis.call("HGET",KEYS[i],"settled_into")
  if not parent then break end
  local parentAgent=redis.call("HGET",KEYS[i],"settled_agent")
  if parentAgent~=source and tonumber(redis.call("HGET",KEYS[i],"settled_day"))==r[2] then table.insert(agents,parentAgent) end
  source=parentAgent
  i=math.max(i+1,3)
  if KEYS[i]~=parent then return parent end
 end
 redis.call("HINCRBY",KEYS[1],"tokens",diff)
 for j=3,i do
  if redis.call("EXISTS",KEYS[j])==1 then redis.call("HINCRBY",KEYS[j],"tokens",diff) end
 end
 if redis.call("EXISTS",KEYS[2])==1 then
  for _,agent in ipairs(agents) do redis.call("HINCRBY",KEYS[2],agent,diff) end
  local dayDiff=diff
  local held=redis.call("HGET",KEYS[2],ARGV[8])
  if held then
   local change=math.max((r[6] or 0)-actual,0)-math.min(math.max(diff,0),tonumber(held))
   redis.call("HINCRBY",KEYS[2],ARGV[8],change)
   dayDiff=dayDiff+change
  end
  for _,field in ipairs({"app",ARGV[6],ARGV[7]}) do redis.call("HINCRBY",KEYS[2],field,dayDiff) end
 end
 r[5]=actual
 redis.call("HSET",KEYS[1],ARGV[1],cjson.encode(r))
end
if diff>0 then return 0 end
return 1
`)

func (v *Valkey) Settle(ctx context.Context, t Reservation, actual int64) error {
	if err := t.Scope.validateCompartment(ctx); err != nil {
		return err
	}
	if actual < 0 || actual > maximum || t.Charge.Tool {
		return errReceipt
	}
	f := fields(t.Scope)
	keys := []string{runKey(t.Scope), dayKey(t.Scope, t.Day)}
	// Discover closed ancestors only when cancellation races the receipt. Pass
	// each verified same-slot key to Lua explicitly to support Valkey Cluster.
	for len(keys) <= 34 {
		response, err := settleScript.Run(ctx, v.client, keys, "op:"+hash(t.Charge.Operation), fingerprint(t.Scope, t.Charge), t.Day, t.Output, actual, f[1], f[2], credit(t.Scope.Run)).Result()
		if err != nil {
			return err
		}
		switch result := response.(type) {
		case string:
			if !strings.HasPrefix(result, prefix(t.Scope)+":run:") {
				return errReceipt
			}
			keys = append(keys, result)
		case int64:
			switch result {
			case 0:
				return budgetError()
			case 1:
				return nil
			default:
				return errReceipt
			}
		default:
			return errReceipt
		}
	}
	return errReceipt
}
