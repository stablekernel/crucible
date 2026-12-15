// SPDX-License-Identifier: Apache-2.0

package sink

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/stablekernel/crucible/telemetry"
)

// ReservoirOption configures a Reservoir. Options are additive with no-op
// defaults.
type ReservoirOption func(*reservoirConfig)

type reservoirConfig struct {
	size     int
	interval time.Duration
	now      func() time.Time
	meter    telemetry.Meter
	logger   *slog.Logger
	maxBuf   int // 0 = the default cap; < 0 = unbounded
}

func defaultReservoirConfig() reservoirConfig {
	return reservoirConfig{
		size:     100,
		interval: 5 * time.Second,
		now:      time.Now,
		meter:    telemetry.NopMeter(),
		logger:   slog.New(slog.DiscardHandler),
	}
}

// WithBatchSize sets the buffered-payload count that triggers a flush. A size
// <= 0 disables size-triggered flushing (interval only).
func WithBatchSize(n int) ReservoirOption { return func(c *reservoirConfig) { c.size = n } }

// WithBatchInterval sets the period of the background time-triggered flush. An
// interval <= 0 disables the background loop (size/manual flush only).
func WithBatchInterval(d time.Duration) ReservoirOption {
	return func(c *reservoirConfig) { c.interval = d }
}

// WithReservoirClock injects the clock the Reservoir reads to time flush
// latency, for deterministic tests. The default is time.Now. A nil clock is
// ignored.
func WithReservoirClock(now func() time.Time) ReservoirOption {
	return func(c *reservoirConfig) {
		if now != nil {
			c.now = now
		}
	}
}

// WithReservoirMeter sets the meter the Reservoir records batch-size, flush
// latency, flush-failure, and drop counts on. The default is telemetry.NopMeter(). A nil meter
// is ignored.
func WithReservoirMeter(m telemetry.Meter) ReservoirOption {
	return func(c *reservoirConfig) {
		if m != nil {
			c.meter = m
		}
	}
}

// WithReservoirLogger sets the structured logger the Reservoir writes a failed
// interval flush to, at ERROR. An interval flush runs on the background loop,
// so its error has no caller to return to; a failed Sink, Flush or Shutdown
// returns its error to the caller instead and is not logged. Every failure is
// counted on sink.flush_failed either way. The default discards all records,
// like the Manifold's WithLogger. A nil logger is ignored.
func WithReservoirLogger(l *slog.Logger) ReservoirOption {
	return func(c *reservoirConfig) {
		if l != nil {
			c.logger = l
		}
	}
}

// Unbounded is the WithMaxBuffered value that lets a Reservoir buffer without limit.
// One that flushes only on its interval then grows with its traffic between
// flushes; prefer a cap sized to the host.
const Unbounded = -1

// defaultMaxBuffered is the default buffer cap of a Reservoir that doesn't flush by
// size.
const defaultMaxBuffered = 10_000

// WithMaxBuffered caps the number of payloads held between flushes. Payloads
// arriving over the cap are dropped and counted on sink.dropped, and the
// Reservoir logger records a WARN when dropping starts and another when it
// stops. With n == 0, the default, a Reservoir that doesn't flush by size (batch
// size <= 0) caps at 10,000. One that flushes by size needs no default cap: every
// flush empties the buffer, even one that fails, so it never holds a full batch.
// Any n < 0, such as Unbounded, removes the cap.
//
// Size the cap above the peak rate times the interval: at the default 5s interval,
// 10,000 is reached at 2,000 payloads a second, even with a healthy outlet. Sink
// returns nil for a dropped payload and the default meter and logger discard, so
// wire WithReservoirMeter or WithReservoirLogger to see drops.
func WithMaxBuffered(n int) ReservoirOption { return func(c *reservoirConfig) { c.maxBuf = n } }

// bufferCap resolves the configured cap: a positive cap as given, and Unbounded for
// any negative value. For 0 it is defaultMaxBuffered without size-triggered
// flushing, and Unbounded with it, where the batch size already bounds the buffer.
func (c reservoirConfig) bufferCap() int {
	switch {
	case c.maxBuf > 0:
		return c.maxBuf
	case c.maxBuf < 0 || c.size > 0:
		return Unbounded
	default:
		return defaultMaxBuffered
	}
}

// reservoir buffers payloads and releases them to inner in batches, by size or
// on an interval. It is an Outlet, a Flusher, and a Shutdowner.
type reservoir struct {
	inner    Outlet
	size     int
	interval time.Duration
	now      func() time.Time
	maxBuf   int
	logger   *slog.Logger

	batchSize    telemetry.Histogram
	flushLatency telemetry.Histogram
	dropped      telemetry.Counter
	flushFailed  telemetry.Counter

	mu     sync.Mutex
	buf    []any
	closed bool // set by Shutdown; Sink passes through afterward

	// dropping is set while payloads are being dropped at the cap, and
	// burstDropped counts them, so a burst logs one WARN as it starts and one
	// as it ends rather than one per payload.
	dropping     bool
	burstDropped int

	cancel   context.CancelFunc // stops the loop: no new tick starts
	loopDone chan struct{}      // closed when the loop has exited; closed at once without one
	once     sync.Once          // guards stopping the loop in Shutdown

	// flushCtx is the context interval flushes dispatch on. Shutdown does not
	// cancel it, so a flush in flight finishes; abort cancels it when a
	// Shutdown gives up on its own ctx, so a hung outlet can be abandoned.
	flushCtx context.Context
	abort    context.CancelFunc
}

// Reservoir wraps inner so payloads are buffered and flushed in batches, by
// reaching the batch size or on the interval tick. The returned Outlet is also a
// Flusher and a Shutdowner; call Shutdown (or attach it to a Manifold) to stop
// the background loop and drain. Defaults: size 100, interval 5s, now = time.Now,
// meter = telemetry.NopMeter(), a discarding logger, and, with size-triggered
// flushing off, a buffer capped at 10,000 payloads (see WithMaxBuffered). A batch
// whose flush fails is not buffered again: its records are lost and counted on
// sink.flush_failed. When inner is a BatchOutlet, flushes use SinkBatch; otherwise
// each buffered payload is sunk in turn.
func Reservoir(inner Outlet, opts ...ReservoirOption) Outlet {
	cfg := defaultReservoirConfig()
	for _, o := range opts {
		o(&cfg)
	}
	r := &reservoir{
		inner:        inner,
		size:         cfg.size,
		interval:     cfg.interval,
		now:          cfg.now,
		maxBuf:       cfg.bufferCap(),
		logger:       cfg.logger,
		batchSize:    cfg.meter.Histogram("sink.batch_size", telemetry.WithUnit("{record}")),
		flushLatency: cfg.meter.Histogram("sink.flush_latency_ms", telemetry.WithUnit("ms")),
		dropped:      cfg.meter.Counter("sink.dropped", telemetry.WithUnit("{record}")),
		flushFailed:  cfg.meter.Counter("sink.flush_failed", telemetry.WithUnit("{record}")),
		loopDone:     make(chan struct{}),
	}
	r.flushCtx, r.abort = context.WithCancel(context.Background())
	if r.interval > 0 {
		loopCtx, cancel := context.WithCancel(context.Background())
		r.cancel = cancel
		go r.loop(loopCtx)
	} else {
		close(r.loopDone)
	}
	return r
}

// Sink buffers payload, flushing synchronously if the buffer reaches the batch
// size. An over-cap payload is dropped and counted, never blocking the caller.
// After Shutdown the background loop is gone, so a payload would otherwise be
// stranded in the buffer; once closed, Sink dispatches each payload synchronously
// to inner instead of buffering it.
func (r *reservoir) Sink(ctx context.Context, payload any) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_, err := r.dispatch(ctx, []any{payload})
		return err
	}
	if r.maxBuf > 0 && len(r.buf) >= r.maxBuf {
		started := !r.dropping
		r.dropping = true
		r.burstDropped++
		r.mu.Unlock()
		r.dropped.Add(ctx, 1)
		if started {
			r.logger.WarnContext(ctx, "sink: reservoir buffer full, dropping payloads",
				slog.Int("max_buffered", r.maxBuf))
		}
		return nil
	}
	ended, burst := r.dropping, r.burstDropped
	r.dropping, r.burstDropped = false, 0
	r.buf = append(r.buf, payload)
	full := r.size > 0 && len(r.buf) >= r.size
	batch := r.takeLocked(full)
	r.mu.Unlock()

	if ended {
		r.logger.WarnContext(ctx, "sink: reservoir buffer has room again, stopped dropping",
			slog.Int("dropped", burst))
	}
	if batch == nil {
		return nil
	}
	_, err := r.dispatch(ctx, batch)
	return err
}

// Flush releases all buffered payloads to inner synchronously.
func (r *reservoir) Flush(ctx context.Context) error {
	r.mu.Lock()
	batch := r.takeLocked(true)
	r.mu.Unlock()
	if batch == nil {
		return nil
	}
	_, err := r.dispatch(ctx, batch)
	return err
}

// Shutdown stops the background loop, waits for it to exit, and flushes any
// remaining buffered payloads. From the first call, Sink passes each payload
// straight through to inner instead of buffering it.
//
// An interval flush already in flight is not canceled: it runs to completion,
// so the batch it took from the buffer is delivered rather than lost, and the
// loop then drains anything still buffered before it exits. Shutdown waits
// for both. If ctx ends first, Shutdown aborts them and returns ctx's error;
// the records they were delivering fail, are counted on sink.flush_failed, and
// are logged. A ctx with no deadline, such as Manifold.Close's, waits as long
// as the outlet takes.
//
// Calling Shutdown again is safe; once the loop has exited it only flushes.
func (r *reservoir) Shutdown(ctx context.Context) error {
	r.once.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
		if r.cancel != nil {
			r.cancel()
		}
	})
	select {
	case <-r.loopDone:
	default:
		select {
		case <-r.loopDone:
		case <-ctx.Done():
			r.abort()
			return ctx.Err()
		}
	}
	return r.Flush(ctx)
}

// takeLocked returns the buffered payloads to dispatch and clears the buffer, or
// nil when there is nothing to flush. The caller must hold r.mu.
func (r *reservoir) takeLocked(release bool) []any {
	if !release || len(r.buf) == 0 {
		return nil
	}
	batch := r.buf
	r.buf = nil
	return batch
}

// flushFailure is what dispatch reports about the records it failed to deliver:
// how many, and the error for those alone. tick logs it.
type flushFailure struct {
	failed int
	err    error
}

// dispatch sends a batch to inner, via SinkBatch when supported, recording the
// batch size and flush latency on the injected clock. It returns the error for
// the caller unchanged, and the failure details tick logs.
//
// Failed records are counted on sink.flush_failed. A failed SinkBatch counts
// the whole batch: a BatchOutlet reports no per-record outcome, so for an
// outlet that delivers part of a batch the count is an upper bound. On the
// per-payload path each refused payload counts, except one inner skipped with
// ErrUnregistered, which the Manifold also treats as a skip rather than a
// failure.
func (r *reservoir) dispatch(ctx context.Context, batch []any) (flushFailure, error) {
	start := r.now()
	r.batchSize.Record(ctx, float64(len(batch)))

	var (
		err error
		f   flushFailure
	)
	if b, ok := r.inner.(BatchOutlet); ok {
		if err = b.SinkBatch(ctx, batch); err != nil {
			f = flushFailure{failed: len(batch), err: err}
		}
	} else {
		var errs, fails []error
		for _, p := range batch {
			e := r.inner.Sink(ctx, p)
			if e == nil {
				continue
			}
			errs = append(errs, e)
			if !errors.Is(e, ErrUnregistered) {
				fails = append(fails, e)
			}
		}
		err = errors.Join(errs...)
		f = flushFailure{failed: len(fails), err: errors.Join(fails...)}
	}
	r.flushLatency.Record(ctx, float64(r.now().Sub(start).Milliseconds()))
	if f.failed > 0 {
		r.flushFailed.Add(ctx, int64(f.failed))
	}
	return f, err
}

// loop drives interval-triggered flushes until ctx is canceled.
func (r *reservoir) loop(ctx context.Context) {
	defer close(r.loopDone)
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			// Shutdown has set closed, so nothing new is buffered: drain
			// what is left before signaling that the loop has exited.
			r.tick()
			return
		case <-ticker.C:
			r.tick()
		}
	}
}

// tick performs one interval-driven flush. It is the seam the background loop
// calls on each tick and the deterministic, sleep-free entry point tests use to
// drive an interval flush. The batch has already left the buffer and there is
// no caller to return an error to, so a failure is logged; dispatch has
// counted it.
//
// It dispatches on flushCtx, not the loop's context: Shutdown cancels the
// loop's context, and canceling a dispatch in flight would make the outlet
// abort a batch that is no longer in the buffer for Shutdown to drain (#297).
func (r *reservoir) tick() {
	ctx := r.flushCtx
	r.mu.Lock()
	batch := r.takeLocked(true)
	r.mu.Unlock()
	if batch == nil {
		return
	}
	if f, _ := r.dispatch(ctx, batch); f.failed > 0 {
		r.logger.ErrorContext(ctx, "sink: reservoir interval flush failed",
			slog.Int("failed", f.failed),
			slog.Int("batch_size", len(batch)),
			slog.Any("error", f.err))
	}
}

var (
	_ Outlet     = (*reservoir)(nil)
	_ Flusher    = (*reservoir)(nil)
	_ Shutdowner = (*reservoir)(nil)
)
