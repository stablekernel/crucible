# sink

Fire-and-forget fan-out emitter for the Crucible suite. One `Manifold.Sink(ctx,
payload)` call fans a payload out to every attached destination (SQL, DynamoDB,
StatsD, a webhook, a log) without the call site knowing which are wired.

```go
m := sink.NewManifold(sink.WithLogger(log), sink.WithTracer(tr), sink.WithMeter(mt))
m.Attach(
    dynamo.New(client, dynRegistry),
    sink.Reservoir(s3.New(client, s3Registry), sink.WithBatchSize(100)),
)
m.Sink(ctx, payload)   // fire-and-forget fan-out; the only emit path
defer m.Shutdown(ctx)

// Need confirmation for one critical destination? Talk to it directly:
if err := auditOutlet.Sink(ctx, payload); err != nil { /* retry, 500, ... */ }
```

- **Fire-and-forget.** `Manifold.Sink` returns nothing; outlet failures go to the
  logger and the `sink.failed` metric. A destination held directly returns an
  honest per-call error.
- **Dependency-light core.** The core imports only the standard library and
  `crucible/telemetry`. Each destination is its own module, so you pull only the
  SDKs you use.
- **No globals.** Every `Registry` is constructed and injected; no `init` state.
- **Deterministic time.** `Reservoir` and `Poller` take an injected clock.
- **Conformance.** `sinktest.OutletConformance` validates any `Outlet` against
  the contract.

## Performance

Baseline medians of 10 runs (Apple Silicon dev machine, 18 goroutines); reproduce
from `sink/` with `go test -run='^$' -bench=. -benchmem -count=10 .`. The slow
outlet, and the batch outlet behind the `Reservoir`, sleep for 1 ms per call.

| Benchmark | ns/op | p50 emit | p99 emit | allocs/op |
| --- | ---: | ---: | ---: | ---: |
| `ManifoldSink`, 1 outlet, instant | ~73 | ~1.0 µs | ~2.4 µs | 1 |
| `ManifoldSink`, 1 outlet, slow | ~68,900 | ~1.26 ms | ~1.34 ms | 1 |
| `ManifoldSink`, 4 outlets, instant | ~72 | ~0.7 µs | ~2.3 µs | 1 |
| `ManifoldSink`, 4 outlets, one slow | ~68,000 | ~1.26 ms | ~1.31 ms | 1 |
| `ManifoldSink`, 8 outlets, instant | ~73 | ~1.1 µs | ~2.4 µs | 1 |
| `ManifoldSink`, 8 outlets, one slow | ~68,800 | ~1.26 ms | ~1.29 ms | 1 |
| `ReservoirSink`, 1,000 emits/s | paced | ~0.13 µs | ~1.02 ms | 0 |
| `ReservoirSink`, 10,000 emits/s | paced | ~0.06 µs | ~1.01 ms | 0 |

- **A slow outlet adds its whole delay to every emit.** `Manifold.Sink` calls the
  outlets in turn on the caller's goroutine, so one 1 ms outlet takes an emit from
  about 1 µs to about 1.26 ms (the sleep overshoots 1 ms), however many outlets
  are attached. `ns/op` is spread across the parallel goroutines; read the wait
  from p50 and p99.
- **A `Reservoir` moves that delay to the emit that fills a batch.** The benchmark
  flushes every 50 payloads, so 2% of emits wait for the batch outlet and the rest
  only append to the buffer. No payloads were dropped at either rate.
- **Noise.** Instant-outlet p50 moved by up to 60% between two sets of runs, and
  slow-outlet p99 rose as high as 2.4 ms on a busy machine.

## Stability

Experimental (pre-v1). Feature-complete and intended to become v1.0.0 after
cross-module review; until then the API may change.

## License

Apache-2.0. See [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
