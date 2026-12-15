// SPDX-License-Identifier: Apache-2.0

package sink

import (
	"context"
	"fmt"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

// benchOutletDelay is how long a slow outlet blocks per call, standing in for a
// network round trip. The sleep overshoots by an amount that depends on the
// platform's timers, so compare a slow result with its fast counterpart on the
// same machine rather than with this constant.
const benchOutletDelay = time.Millisecond

// emitLatencies collects how long individual emits took, from many goroutines.
// Its storage is allocated up front so recording adds nothing to allocs/op.
type emitLatencies struct {
	next    atomic.Int64
	samples []time.Duration
}

func newEmitLatencies(capacity int) *emitLatencies {
	return &emitLatencies{samples: make([]time.Duration, capacity)}
}

func (l *emitLatencies) add(d time.Duration) { l.samples[l.next.Add(1)-1] = d }

// report publishes the median and 99th-percentile (nearest rank) emit latency.
func (l *emitLatencies) report(b *testing.B) {
	b.Helper()
	got := l.samples[:l.next.Load()]
	slices.Sort(got)
	rank := func(pct int) float64 { return float64(got[(len(got)*pct+99)/100-1]) }
	b.ReportMetric(rank(50), "p50-ns/op")
	b.ReportMetric(rank(99), "p99-ns/op")
}

// BenchmarkManifoldSink measures the fan-out with GOMAXPROCS goroutines emitting
// as fast as they can, with every outlet instant and with one of them slow.
//
// Read what a slow outlet costs the caller from p50-ns/op and p99-ns/op, the
// time one Sink call takes. ns/op is wall time divided by emits across all
// goroutines, so it understates that wait by a factor of about GOMAXPROCS.
func BenchmarkManifoldSink(b *testing.B) {
	for _, outlets := range []int{1, 4, 8} {
		for _, slow := range []bool{false, true} {
			name := fmt.Sprintf("outlets=%d/slow=%d", outlets, map[bool]int{true: 1}[slow])
			b.Run(name, func(b *testing.B) { benchmarkManifoldSink(b, outlets, slow) })
		}
	}
}

func benchmarkManifoldSink(b *testing.B, outlets int, slow bool) {
	ctx := context.Background()
	m := NewManifold()
	for range outlets {
		m.Attach(OutletFunc(func(context.Context, any) error { return nil }))
	}
	// Reading the clock around every instant emit would add to ns/op and ease the
	// contention being measured, so time one in 64. A slow emit dwarfs the clock,
	// so time them all.
	every := 64
	if slow {
		every = 1
		m.outlets[0] = OutletFunc(func(context.Context, any) error {
			time.Sleep(benchOutletDelay)
			return nil
		})
	}
	var payload any = evt{N: 1}
	lat := newEmitLatencies(b.N/every + runtime.GOMAXPROCS(0))

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for i := 0; pb.Next(); i++ {
			if i%every != 0 {
				m.Sink(ctx, payload)
				continue
			}
			start := time.Now()
			m.Sink(ctx, payload)
			lat.add(time.Since(start))
		}
	})
	b.StopTimer()
	lat.report(b)
}

// benchBatchOutlet is a BatchOutlet that takes benchOutletDelay per batch and
// counts the payloads it receives.
type benchBatchOutlet struct{ delivered atomic.Int64 }

func (o *benchBatchOutlet) Sink(ctx context.Context, payload any) error {
	return o.SinkBatch(ctx, []any{payload})
}

func (o *benchBatchOutlet) SinkBatch(_ context.Context, payloads []any) error {
	time.Sleep(benchOutletDelay)
	o.delivered.Add(int64(len(payloads)))
	return nil
}

// BenchmarkReservoirSink measures a Reservoir in front of a batch outlet while
// GOMAXPROCS producers together emit at a fixed rate.
//
// The rate sets ns/op: 1,000,000 at 1,000 emits per second and 100,000 at
// 10,000. A higher figure means the producers fell behind the rate. The results
// to compare are p50-ns/op, an emit that only buffers, p99-ns/op, an emit that
// fills a batch and flushes it on the caller's goroutine, and allocs/op.
//
// Dropped payloads return early and would flatter the latencies, so the
// dropped metric reports how many there were, and the benchmark fails unless
// every payload was either delivered or counted as dropped.
func BenchmarkReservoirSink(b *testing.B) {
	for _, rate := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("rate=%d", rate), func(b *testing.B) { benchmarkReservoirSink(b, rate) })
	}
}

func benchmarkReservoirSink(b *testing.B, rate int) {
	ctx := context.Background()
	meter := newFakeMeter()
	outlet := &benchBatchOutlet{}
	// With the default batch size of 100, exactly 1% of emits flush, which puts
	// p99 on the edge between buffering and flushing. At 50 it is 2%, so p99
	// is always an emit that flushed. The buffer cap is left at its default, and
	// the interval flush is off so that every flush is paid for by an emit.
	r := Reservoir(outlet, WithBatchSize(50), WithBatchInterval(0), WithReservoirMeter(meter))
	var payload any = evt{N: 1}
	lat := newEmitLatencies(b.N)
	var tickets atomic.Int64

	b.ReportAllocs()
	b.ResetTimer()
	begin := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			// Each emit has its own due time on one shared schedule, so a producer
			// that wakes late or is held up in a flush does not lower the rate.
			due := time.Duration(tickets.Add(1)-1) * time.Second / time.Duration(rate)
			time.Sleep(due - time.Since(begin))
			start := time.Now()
			if err := r.Sink(ctx, payload); err != nil {
				b.Error(err)
			}
			lat.add(time.Since(start))
		}
	})
	b.StopTimer()

	if err := r.(Shutdowner).Shutdown(ctx); err != nil {
		b.Fatal(err)
	}
	dropped := meter.counterValue("sink.dropped")
	if got := outlet.delivered.Load() + dropped; got != int64(b.N) {
		b.Fatalf("delivered + dropped = %d, want %d", got, b.N)
	}
	lat.report(b)
	b.ReportMetric(float64(dropped), "dropped")
}
