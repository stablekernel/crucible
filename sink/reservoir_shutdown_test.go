// SPDX-License-Identifier: Apache-2.0

package sink

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// gatedBatchOutlet is a context-aware BatchOutlet: its first SinkBatch
// signals entered, then blocks until release is closed or ctx is done,
// returning ctx's error in the second case, the way a network client does.
// Later calls return at once. It records every payload it delivered.
type gatedBatchOutlet struct {
	entered chan struct{}
	release chan struct{}

	mu        sync.Mutex
	first     bool
	delivered []any
}

func newGatedBatchOutlet() *gatedBatchOutlet {
	return &gatedBatchOutlet{entered: make(chan struct{}), release: make(chan struct{})}
}

func (o *gatedBatchOutlet) Sink(ctx context.Context, p any) error {
	return o.SinkBatch(ctx, []any{p})
}

func (o *gatedBatchOutlet) SinkBatch(ctx context.Context, batch []any) error {
	o.mu.Lock()
	gate := !o.first
	o.first = true
	o.mu.Unlock()
	if gate {
		close(o.entered)
		select {
		case <-o.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.delivered = append(o.delivered, batch...)
	return nil
}

func (o *gatedBatchOutlet) deliveredCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.delivered)
}

// TestReservoirShutdownDeliversAnInFlightTick pins #297: Shutdown used to
// cancel the loop's context under a tick that had already taken its batch
// from the buffer, so a context-aware outlet aborted and the batch was lost,
// with Shutdown returning nil. Now the tick finishes, Shutdown waits for it,
// and every payload is delivered.
func TestReservoirShutdownDeliversAnInFlightTick(t *testing.T) {
	t.Parallel()

	out := newGatedBatchOutlet()
	meter := newFakeMeter()
	r := Reservoir(out, WithBatchSize(0), WithBatchInterval(time.Millisecond),
		WithReservoirMeter(meter)).(*reservoir)

	ctx := context.Background()
	for _, p := range []string{"a", "b", "c"} {
		if err := r.Sink(ctx, p); err != nil {
			t.Fatalf("Sink(%q) error = %v", p, err)
		}
	}
	<-out.entered // a tick holds a batch and is blocked inside the outlet

	done := make(chan error, 1)
	go func() { done <- r.Shutdown(ctx) }()

	select {
	case err := <-done:
		t.Fatalf("Shutdown returned %v while a flush was still in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(out.release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown() error = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return after the in-flight flush finished")
	}
	if got := out.deliveredCount(); got != 3 {
		t.Errorf("delivered %d payloads, want 3", got)
	}
	if got := meter.counterValue("sink.flush_failed"); got != 0 {
		t.Errorf("sink.flush_failed = %d, want 0", got)
	}
}

// TestReservoirShutdownGivesUpWhenItsContextEnds checks the wait for an
// in-flight tick is bounded by Shutdown's own ctx: when it ends, Shutdown
// aborts the flush and returns ctx's error, so a hung outlet can't hang it or
// leak the loop. The aborted records are counted, not silently lost, and the
// Reservoir is fully shut down: a later payload passes straight through.
func TestReservoirShutdownGivesUpWhenItsContextEnds(t *testing.T) {
	t.Parallel()

	out := newGatedBatchOutlet()
	meter := newFakeMeter()
	r := Reservoir(out, WithBatchSize(0), WithBatchInterval(time.Millisecond),
		WithReservoirMeter(meter)).(*reservoir)

	bg := context.Background()
	if err := r.Sink(bg, "a"); err != nil {
		t.Fatalf("Sink error = %v", err)
	}
	<-out.entered       // the outlet never releases this flush on its own
	_ = r.Sink(bg, "x") // buffered behind it; the loop's final drain must send it

	ctx, cancel := context.WithCancel(bg)
	done := make(chan error, 1)
	go func() { done <- r.Shutdown(ctx) }()
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Shutdown() error = %v, want context.Canceled", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return when its context was canceled")
	}
	select {
	case <-r.loopDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the loop did not exit after Shutdown aborted its flush")
	}
	if got := meter.counterValue("sink.flush_failed"); got != 1 {
		t.Errorf("sink.flush_failed = %d, want 1 (the aborted record)", got)
	}

	if got := out.deliveredCount(); got != 1 {
		t.Errorf("delivered %d payloads after the loop exited, want 1 (the buffered payload)", got)
	}

	if err := r.Sink(bg, "b"); err != nil {
		t.Fatalf("Sink after Shutdown error = %v", err)
	}
	if got := out.deliveredCount(); got != 2 {
		t.Errorf("delivered %d payloads, want 2: a payload after Shutdown passes straight through", got)
	}
	if err := r.Shutdown(bg); err != nil {
		t.Errorf("second Shutdown() error = %v, want nil", err)
	}
}

// TestReservoirLoopDrainsTheBufferWhenItStops checks payloads buffered behind
// an in-flight tick are delivered by the loop's final drain, not stranded.
func TestReservoirLoopDrainsTheBufferWhenItStops(t *testing.T) {
	t.Parallel()

	out := newGatedBatchOutlet()
	r := Reservoir(out, WithBatchSize(0), WithBatchInterval(time.Millisecond)).(*reservoir)

	ctx := context.Background()
	_ = r.Sink(ctx, "a")
	<-out.entered
	_ = r.Sink(ctx, "b") // buffered while the tick holds "a"
	_ = r.Sink(ctx, "c")

	done := make(chan error, 1)
	go func() { done <- r.Shutdown(ctx) }()
	close(out.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Shutdown() error = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown did not return")
	}
	if got := out.deliveredCount(); got != 3 {
		t.Errorf("delivered %d payloads, want 3", got)
	}
}

// TestReservoirShutdownWithoutLoopDrains checks a Reservoir with no
// background loop (interval <= 0) shuts down at once and drains, even when
// Shutdown's ctx has already ended: there is nothing to wait for, so the
// result must not depend on which select case Go picks.
func TestReservoirShutdownWithoutLoopDrains(t *testing.T) {
	t.Parallel()

	for i := 0; i < 50; i++ {
		bucket := NewBucket()
		r := Reservoir(bucket, WithBatchSize(0), WithBatchInterval(0)).(*reservoir)
		_ = r.Sink(context.Background(), "a")

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := r.Shutdown(ctx); err != nil {
			t.Fatalf("run %d: Shutdown(ended ctx) error = %v, want nil", i, err)
		}
		if got := len(bucket.All()); got != 1 {
			t.Fatalf("run %d: drained %d payloads, want 1", i, got)
		}
	}
}
