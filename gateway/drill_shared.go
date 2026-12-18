package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"github.com/lamp-agent/lampos/api"
	"github.com/lamp-agent/lampos/api/ownerkeys"
	"github.com/lamp-agent/lampos/api/traffic"
	"github.com/lamp-agent/lampos/harness"
	"github.com/lamp-agent/lampos/harness/security/ifc"
	"github.com/lamp-agent/lampos/harness/store"
	"github.com/lamp-agent/lampos/pkg/admission"
	"github.com/lamp-agent/lampos/pkg/fault"
	"github.com/lamp-agent/lampos/pkg/resilience/chaos"
	"github.com/redis/go-redis/v9"
)

// The hash and both ephemeral coordination keys occupy the synthetic owner's
// slot. The hash has a fixed lifetime. Lease renewal never extends retention.
type sharedDrill struct {
	cache      *redis.Client
	scope      traffic.Compartment
	keys       []string // erasure fence, checkpoint, writer lease, active requests
	request    string
	generation string
}

const drillWriterLease = 3 * time.Second

var admitSharedDrill = redis.NewScript(`
if redis.call('EXISTS',KEYS[1]) ~= 0 then return {} end
if redis.call('EXISTS',KEYS[2]) == 0 then
 if ARGV[4] ~= '1' then return {} end
 redis.call('HSET',KEYS[2],'generation',ARGV[1],'calls',0)
 redis.call('PEXPIRE',KEYS[2],ARGV[2])
end
local ttl = redis.call('PTTL',KEYS[2])
if ttl <= 0 then return {} end
local now = redis.call('TIME')
local ms = now[1]*1000 + math.floor(now[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[4],'-inf',ms)
if redis.call('ZCARD',KEYS[4]) >= 4 or tonumber(redis.call('HGET',KEYS[2],'calls')) >= 256 then return {'busy'} end
redis.call('ZADD',KEYS[4],ms+math.min(ttl,tonumber(ARGV[3])),ARGV[1])
redis.call('PEXPIRE',KEYS[4],ttl)
redis.call('HINCRBY',KEYS[2],'calls',1)
return {redis.call('HGET',KEYS[2],'generation'),tostring(ttl)}
`)

var checkoutSharedDrill = redis.NewScript(`
if redis.call('EXISTS',KEYS[1]) ~= 0 or redis.call('HGET',KEYS[2],'generation') ~= ARGV[1] then return {} end
if redis.call('HSTRLEN',KEYS[2],'checkpoint') > tonumber(ARGV[5]) then return {} end
local write = ARGV[3] == '1'
local pending = redis.call('HGET',KEYS[2],'pending') == '1'
local lease = false
if write or pending then
 local ttl = math.min(redis.call('PTTL',KEYS[2]),tonumber(ARGV[4]))
 if ttl<=0 then return {} end
 lease = redis.call('SET',KEYS[3],ARGV[2],'PX',ttl,'NX')
end
if write and not lease then return {'busy'} end
return {lease and 'writer' or 'reader', redis.call('HGET',KEYS[2],'checkpoint') or ''}
`)

var readSharedDrill = redis.NewScript(`
if redis.call('EXISTS',KEYS[1]) ~= 0 or redis.call('HGET',KEYS[2],'generation') ~= ARGV[1] then return false end
if redis.call('HSTRLEN',KEYS[2],'checkpoint') > tonumber(ARGV[2]) then return false end
return redis.call('HGET',KEYS[2],'checkpoint') or ''
`)

var commitSharedDrill = redis.NewScript(`
if redis.call('EXISTS',KEYS[1]) ~= 0 or redis.call('HGET',KEYS[2],'generation') ~= ARGV[1]
 or redis.call('GET',KEYS[3]) ~= ARGV[2] then return 0 end
local ttl = math.min(redis.call('PTTL',KEYS[2]),tonumber(ARGV[3]))
if ttl <= 0 then return 0 end
if ARGV[4] ~= '' then redis.call('HSET',KEYS[2],'checkpoint',ARGV[4],'pending',ARGV[5]) end
redis.call('PEXPIRE',KEYS[3],ttl)
return 1
`)

var releaseSharedDrill = redis.NewScript(`
if ARGV[2] == 'writer' then
 if redis.call('GET',KEYS[3]) == ARGV[1] then redis.call('DEL',KEYS[3]) end
else redis.call('ZREM',KEYS[4],ARGV[1]) end
return 1
`)

func (s *sharedDrill) checkout(ctx context.Context, write bool) (*store.Memory, bool, error) {
	for {
		values, err := checkoutSharedDrill.Run(ctx, s.cache, s.keys, s.generation, s.request, write, drillWriterLease.Milliseconds(), store.MaxDrillCheckpointBytes).StringSlice()
		if err != nil {
			return nil, false, err
		}
		switch len(values) {
		case 0:
			return nil, false, api.ErrForbidden
		case 2:
			db, err := store.OpenDrillCheckpoint(ctx, s.scope, []byte(values[1]))
			return db, values[0] == "writer", err
		}
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (s *sharedDrill) commit(ctx context.Context, data []byte, pending bool) error {
	n, err := commitSharedDrill.Run(ctx, s.cache, s.keys, s.generation, s.request, drillWriterLease.Milliseconds(), data, pending).Int()
	if err != nil {
		return err
	}
	if n != 1 {
		return api.ErrForbidden
	}
	return nil
}

func (s *sharedDrill) release(part string) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	_ = releaseSharedDrill.Run(ctx, s.cache, s.keys, s.request, part).Err()
}

type drillWriter struct {
	*store.Memory
	session *sharedDrill
	mu      sync.Mutex
	failed  error
	stop    context.CancelFunc
}

// Serialize checkpoint capture with publication. Worker and HTTP commits may
// race, and an older snapshot must never replace a newer one.
func (d *drillWriter) save(ctx context.Context) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed != nil {
		return false, d.failed
	}
	data, idle, err := d.Memory.DrillCheckpoint(d.session.scope)
	if err == nil {
		err = d.session.commit(ctx, data, !idle)
	}
	d.failed = err
	if err != nil && d.stop != nil {
		d.stop()
	}
	return idle, err
}

// Publish admissions and private provenance at their storage boundary. An
// HTTP receipt, a resumed worker and a stream reader see the same commit.
func (d *drillWriter) EnsureDot(ctx context.Context, owner api.Scope) (harness.Dot, harness.Session, error) {
	dot, session, err := d.Memory.EnsureDot(ctx, owner)
	if err == nil {
		_, err = d.save(ctx)
	}
	return dot, session, err
}
func (d *drillWriter) Ingress(ctx context.Context, message store.ExternalMessage) (store.IngressReceipt, error) {
	receipt, err := d.Memory.Ingress(ctx, message)
	if err == nil {
		_, err = d.save(ctx)
	}
	return receipt, err
}
func (d *drillWriter) CreateRun(ctx context.Context, req store.Run) (store.Run, error) {
	r, err := d.Memory.CreateRun(ctx, req)
	if err == nil {
		_, err = d.save(ctx)
	}
	return r, err
}
func (d *drillWriter) SaveTaint(ctx context.Context, r store.Run, state ifc.State) error {
	if err := d.Memory.SaveTaint(ctx, r, state); err != nil {
		return err
	}
	_, err := d.save(ctx)
	return err
}
func (d *drillWriter) RecordDrillTool(ctx context.Context, r traffic.ToolReceipt, claim *store.Run) (json.RawMessage, error) {
	result, err := d.Memory.RecordDrillTool(ctx, r, claim)
	if err == nil {
		_, err = d.save(ctx)
	}
	return result, err
}

func (d *drillWriter) ClaimRun(ctx context.Context, worker string, ttl time.Duration) (*store.Run, error) {
	before, _ := d.Memory.DrillActivity()
	r, err := d.Memory.ClaimRun(ctx, worker, ttl)
	if err != nil {
		return nil, err
	}
	after, _ := d.Memory.DrillActivity()
	if r != nil || after != before {
		if _, err = d.save(ctx); err != nil {
			return nil, err
		}
	}
	return r, nil
}
func (d *drillWriter) RenewRunLease(ctx context.Context, r store.Run, ttl time.Duration) error {
	if err := d.Memory.RenewRunLease(ctx, r, ttl); err != nil {
		return err
	}
	_, err := d.save(ctx)
	return err
}
func (d *drillWriter) ReleaseRunLease(ctx context.Context, r store.Run) error {
	if err := d.Memory.ReleaseRunLease(ctx, r); err != nil {
		return err
	}
	_, err := d.save(ctx)
	return err
}
func (d *drillWriter) CommitRunStep(ctx context.Context, claim store.Run, step store.RunStep) (store.Run, error) {
	r, err := d.Memory.CommitRunStep(ctx, claim, step)
	if err == nil {
		_, err = d.save(ctx)
	}
	return r, err
}
func (d *drillWriter) AppendRunEvent(ctx context.Context, claim store.Run, event store.RunEvent) error {
	return d.AppendRunEvents(ctx, claim, []store.RunEvent{event})
}
func (d *drillWriter) AppendRunEvents(ctx context.Context, claim store.Run, events []store.RunEvent) error {
	if err := d.Memory.AppendRunEvents(ctx, claim, events); err != nil {
		return err
	}
	_, err := d.save(ctx)
	return err
}
func (d *drillWriter) CheckRunLease(ctx context.Context, claim store.Run) error {
	if err := d.Memory.CheckRunLease(ctx, claim); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.failed != nil {
		return d.failed
	}
	return d.session.commit(ctx, nil, false)
}

// A resumable SSE reader refreshes the checkpoint at every journal poll.
// Its first successful read grants no access after expiry or erasure.
type drillReader struct {
	*store.Memory
	session *sharedDrill
}

func (d *drillReader) ListRunEvents(ctx context.Context, owner api.Scope, id string, after uint64, limit int) ([]store.RunEvent, error) {
	data, err := readSharedDrill.Run(ctx, d.session.cache, d.session.keys, d.session.generation, store.MaxDrillCheckpointBytes).Text()
	if errors.Is(err, redis.Nil) {
		return nil, api.ErrForbidden
	}
	if err != nil {
		return nil, err
	}
	db, err := store.OpenDrillCheckpoint(ctx, d.session.scope, []byte(data))
	if err != nil {
		return nil, err
	}
	return db.ListRunEvents(ctx, owner, id, after, limit)
}

type drillSlot struct {
	active  int
	expires time.Time
}

// Preserve the per-process compartment limit for the full retention window,
// including idle owners whose conversation has moved to another replica.
func (d *drillRouter) reserveShared(c traffic.Compartment) (*drillSlot, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	now := time.Now()
	for id, slot := range d.sharedActive {
		if slot.active == 0 && !now.Before(slot.expires) {
			delete(d.sharedActive, id)
		}
	}
	slot := d.sharedActive[c]
	if d.closed || slot == nil && len(d.sharedActive) >= 16 || slot != nil && slot.active >= 4 {
		return nil, false
	}
	if slot == nil {
		slot = &drillSlot{}
		d.sharedActive[c] = slot
	}
	slot.active++
	d.workers.Add(1)
	return slot, true
}

func (d *drillRouter) serveShared(w http.ResponseWriter, r *http.Request, c traffic.Compartment, action drillAction) {
	deadline, ok := chaos.VerifiedDeadline(r.Context())
	if !ok || c.Validate() != nil || !time.Now().Before(deadline) {
		denyDrill(w)
		return
	}
	slot, ok := d.reserveShared(c)
	if !ok {
		fault.WriteHTTP(w, fault.Limit(time.Second, nil))
		return
	}
	defer func() {
		d.mu.Lock()
		slot.active--
		d.mu.Unlock()
		d.workers.Done()
	}()
	// Worker ownership can outlive an asynchronous POST, up to the verified
	// deadline of that admission or shutdown of this gateway.
	ctx, cancel := context.WithCancel(r.Context())
	stop := context.AfterFunc(d.end, cancel)
	defer func() { stop(); cancel() }()
	owner := api.Scope{TenantID: c.TenantID, UserID: c.UserID}
	prefix := ownerkeys.CachePrefix(owner) + "public-drill:v1"
	s := &sharedDrill{cache: d.cache, scope: c, keys: []string{ownerkeys.ErasureFence(owner), prefix, prefix + ":writer", prefix + ":active"}, request: newUUID()}
	if bound, ok := ctx.Deadline(); ok && bound.Before(deadline) {
		deadline = bound
	}
	start := time.Now()
	create := r.Method == "POST" && r.PathValue("session_id") == "" && r.PathValue("run_id") == ""
	values, err := admitSharedDrill.Run(ctx, s.cache, s.keys, s.request, max(int64(1), d.ttl.Milliseconds()), max(int64(1), time.Until(deadline).Milliseconds()), create).StringSlice()
	if err != nil || len(values) != 2 {
		if err != nil {
			fail(w, err)
		} else if len(values) == 1 {
			fault.WriteHTTP(w, fault.Limit(time.Second, nil))
		} else {
			denyDrill(w)
		}
		return
	}
	s.generation = values[0]
	defer s.release("request")
	ttl, err := time.ParseDuration(values[1] + "ms")
	if err != nil || ttl <= 0 {
		denyDrill(w)
		return
	}
	if end := start.Add(ttl); end.Before(deadline) {
		deadline = end
	}
	d.mu.Lock()
	slot.expires = start.Add(ttl)
	d.mu.Unlock()
	ctx, limit := context.WithDeadline(ctx, deadline)
	defer limit()
	db, writer, err := s.checkout(ctx, r.Method != "GET")
	if err != nil {
		s.release("writer")
		fail(w, err)
		return
	}
	if id := r.PathValue("session_id"); id != "" {
		if _, err = db.Get(ctx, owner, id); err != nil {
			if writer {
				s.release("writer")
			}
			denyDrill(w)
			return
		}
	}
	if writer {
		workerCtx, workerCancel := context.WithDeadline(d.end, deadline)
		writerDB := &drillWriter{Memory: db, session: s, stop: workerCancel}
		h, err := newDrillHost(c, d.gate, time.Until(deadline), d.config, writerDB)
		if err != nil {
			workerCancel()
			s.release("writer")
			fail(w, err)
			return
		}
		heartbeatDone := make(chan struct{})
		go renewDrillLease(workerCtx, workerCancel, s, heartbeatDone)
		d.workers.Add(1)
		finish := func() { finishDrillWriter(h, writerDB, workerCtx, workerCancel, heartbeatDone, d.workers.Done) }
		if r.Method != "GET" {
			stopWorker := context.AfterFunc(workerCtx, cancel)
			defer stopWorker()
			defer func() {
				if _, pending := db.DrillActivity(); pending {
					go finish()
				} else {
					finish()
				}
			}()
			// Follow committed events even on the replica executing the turn.
			h.service.runs = &drillReader{db, s}
			action(h.service, w, r.WithContext(ctx), owner)
			return
		}
		// A previously accepted worker lost its lease. Recover with only the
		// private loopback capabilities and the new host's verified authority.
		go finish()
	}
	reader := &drillReader{db, s}
	streams, err := admission.NewStreamGate(admission.StreamLimits{Process: 8, Tenant: 8, Owner: 4})
	if err != nil {
		fail(w, err)
		return
	}
	view := &service{shadowOnly: true, roles: Roles{Harness: true}, repo: reader, runs: reader, workbenchHistory: reader, agents: db.AgentRegistry(), streams: streams}
	action(view, w, r.WithContext(ctx), owner)
}

func renewDrillLease(ctx context.Context, cancel context.CancelFunc, s *sharedDrill, done chan struct{}) {
	defer close(done)
	ticker := time.NewTicker(drillWriterLease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.commit(ctx, nil, false); err != nil {
				cancel()
				return
			}
		}
	}
}

func finishDrillWriter(h *drillHost, db *drillWriter, ctx context.Context, cancel context.CancelFunc, heartbeatDone chan struct{}, done func()) {
	defer done()
	defer db.session.release("writer")
	defer func() { cancel(); <-heartbeatDone }()
	defer func() {
		h.retire()
		h.kernel.Close()
		h.webhookWorker.Wait()
		// The scheduler may have relinquished its epoch during a graceful drain.
		// A stale or erased host cannot replace a successor's state.
		flush, stop := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer stop()
		_, _ = db.save(flush)
	}()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, pending := db.Memory.DrillActivity()
		if !pending {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
