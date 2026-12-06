package plugin

import (
	"context"
	"errors"
	"time"

	"github.com/lamp-agent/lampos/pkg/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type execution int

const (
	isolated execution = iota
	cooperative
	connection
)

// Call bounds the caller's wait even for a plugin that ignores cancellation.
// The function owns any mutable inputs until it returns. Use Invoke for output
// values; never publish results by mutating captured caller-owned state.
func (r *Registry) Call(ctx context.Context, id, hook string, fn func(context.Context) error) error {
	_, err := r.call(ctx, id, hook, fn, isolated, false)
	return err
}

// CallSync is for trusted compiled adapters that borrow caller-owned buffers or
// synchronous callbacks. Their deadline is cooperative and the host retains the
// buffers until the callback has returned.
func (r *Registry) CallSync(ctx context.Context, id, hook string, fn func(context.Context) error) error {
	_, err := r.call(ctx, id, hook, fn, cooperative, false)
	return err
}

// Open keeps a trusted streaming adapter on its caller's lifetime. The host
// supplies the connection deadline and owns cancellation of the returned stream.
func (r *Registry) Open(ctx context.Context, id, hook string, fn func(context.Context) error) error {
	_, err := r.call(ctx, id, hook, fn, connection, false)
	return err
}

// Invoke publishes a result only after successful completion. A timed-out
// plugin cannot overwrite a caller's fallback, even if it finishes later.
func Invoke[T any](ctx context.Context, r *Registry, id, hook string, fn func(context.Context) (T, error)) (T, error) {
	var v T
	ok, err := r.call(ctx, id, hook, func(ctx context.Context) error {
		var err error
		v, err = fn(ctx)
		return err
	}, isolated, false)
	if ok {
		// Only the success path has synchronized with the callback. In all
		// other cases the callback may still be writing v.
		return v, nil
	}
	var zero T
	return zero, err
}

func (r *Registry) call(ctx context.Context, id, hook string, fn func(context.Context) error, mode execution, health bool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !validID(hook) || fn == nil {
		return false, ErrInvalid
	}
	r.mu.RLock()
	e := r.entries[id]
	if e == nil || r.state != running {
		r.mu.RUnlock()
		return false, ErrUnavailable
	}
	r.inflight.Add(1)
	r.mu.RUnlock()
	err := r.execute(ctx, e, hook, fn, mode)
	if err != nil && !health && e.desc.FailurePolicy == string(FailOpen) {
		return false, ctx.Err()
	}
	return err == nil, err
}

func (r *Registry) lifecycle(ctx context.Context, e *entry, hook string, fn func(context.Context) error) error {
	r.inflight.Add(1)
	return r.execute(ctx, e, hook, fn, isolated)
}

func recoverCall(ctx context.Context, fn func(context.Context) error) (err error) {
	defer func() {
		if recover() != nil {
			err = ErrPanic
		}
	}()
	if err = ctx.Err(); err != nil {
		return err
	}
	return fn(ctx)
}

func (e *entry) budget(hook string) time.Duration {
	if d, ok := e.hooks[hook]; ok {
		return d
	}
	return e.timeout
}

func (r *Registry) execute(ctx context.Context, e *entry, hook string, fn func(context.Context) error, mode execution) (err error) {
	if telemetry.Enabled() {
		start := time.Now()
		// Background registration and catalog probes have no request ancestor.
		// Keep their metrics without manufacturing disconnected root traces.
		var span trace.Span
		if trace.SpanContextFromContext(ctx).IsValid() || !administrative(hook) {
			ctx, span = telemetry.Start(ctx, "lamp.plugin.call",
				attribute.String("lamp.plugin.id", e.desc.ID),
				attribute.String("lamp.plugin.kind", string(e.desc.Kind)),
				attribute.String("lamp.plugin.hook", hook))
		}
		child := ctx
		defer func() {
			observe(child, e.desc, hook, time.Since(start), err)
			telemetry.End(span, err)
		}()
	}
	if mode != connection {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, e.budget(hook))
		defer cancel()
	}
	if mode != isolated {
		defer r.inflight.Done()
		if err := recoverCall(ctx, fn); err != nil {
			return err
		}
		return ctx.Err()
	}
	select {
	case e.permits <- struct{}{}:
	case <-ctx.Done():
		r.inflight.Done()
		return ctx.Err()
	}
	result := make(chan error, 1)
	go func() {
		defer r.inflight.Done()
		defer func() { <-e.permits }()
		result <- recoverCall(ctx, fn)
	}()
	select {
	case err := <-result:
		if err != nil {
			return err
		}
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func administrative(hook string) bool {
	switch hook {
	case "init", "start", "close", "health", "priority", "card_type", "tools":
		return true
	}
	return false
}

// Use the process's active MeterProvider. Registries can outlive a telemetry
// restart during tests, so no instrument is cached across service lifetimes.
func observe(ctx context.Context, d Descriptor, hook string, elapsed time.Duration, err error) {
	meter := otel.Meter("github.com/lamp-agent/lampos/pkg/plugin")
	attrs := []attribute.KeyValue{attribute.String("plugin_id", d.ID), attribute.String("kind", string(d.Kind)), attribute.String("hook", hook)}
	if latency, e := meter.Float64Histogram("lamp_plugin_duration_ms", metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(0.1, 0.5, 1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 5000, 30000)); e == nil {
		latency.Record(ctx, float64(elapsed)/float64(time.Millisecond), metric.WithAttributes(attrs...))
	}
	if err == nil {
		return
	}
	reason := "error"
	switch {
	case errors.Is(err, ErrPanic):
		reason = "panic"
	case errors.Is(err, context.DeadlineExceeded):
		reason = "timeout"
	case errors.Is(err, context.Canceled):
		reason = "cancelled"
	}
	if counter, e := meter.Int64Counter("lamp_plugin_failures_total"); e == nil {
		counter.Add(ctx, 1, metric.WithAttributes(append(attrs, attribute.String("reason", reason))...))
	}
}
