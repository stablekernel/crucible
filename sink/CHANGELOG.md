# Changelog

All notable changes to `crucible/sink` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Requires Go 1.27.5.
- A `Reservoir` that flushes by size buffers at most ten batches, and at least
  1,000 payloads, by default, where it was unbounded. Payloads over the cap are
  dropped and counted on `sink.dropped`, and the Reservoir logger records a
  WARN when dropping starts and another when it stops, so an outage of the
  wrapped outlet no longer grows memory without limit. A Reservoir that
  flushes only on its interval stays unbounded by default; give it a cap with
  `WithMaxBuffered`. `WithMaxBuffered(sink.Unbounded)` removes any cap.

### Added

- Fire-and-forget fan-out `Manifold`: one `Sink(ctx, payload)` call fans a
  payload out to every attached `Outlet`. Failures route to the configured
  `slog` logger and metrics; there is no synchronous join.
- `Outlet` contract with optional `Flusher`, `BatchOutlet`, and `Shutdowner`
  capabilities detected by assertion, and an `OutletFunc` adapter.
- Type-keyed `Registry` (no package globals) with the free `Register` function,
  generic `Op`/`OpFunc` operations, and a generic `Emitter` for
  bring-your-own-client destinations.
- `Reservoir` batching wrapper and `Poller` periodic sampler, both with an
  injected clock for deterministic, sleep-free tests.
- `Bucket` test outlet and `RecordsOf` typed accessor.
- Typed error model (`Error`, `Phase`, `ErrUnregistered`) that is
  `errors.Is`/`errors.As` friendly.
- Observability seams (`WithLogger`, `WithTracer`, `WithMeter`) over
  `crucible/telemetry`, emitting a `sink.Sink` span and the `sink.sunk`,
  `sink.failed`, `sink.skipped`, `sink.dropped` counters plus the
  `sink.batch_size` and `sink.flush_latency_ms` histograms.
- `sinktest.OutletConformance` harness for validating any `Outlet`.
- Benchmarks for `Manifold.Sink` with 1, 4 and 8 outlets, with and without a slow
  one, and for a `Reservoir` at 1,000 and 10,000 emits per second, reporting p50
  and p99 emit latency. The README records a baseline.

### Fixed

- A `Reservoir` interval flush that fails no longer loses its batch without a
  trace (#217). The failure is logged at ERROR, with the failed count, the
  batch size and the error, through the new `WithReservoirLogger` option
  (default: a discarding logger, like the Manifold's `WithLogger`). Every
  record a flush fails to deliver, on the interval, `Flush`, size-triggered
  `Sink` and `Shutdown` paths, is counted on the new `sink.flush_failed`
  counter: each refused payload, or the whole batch when a `BatchOutlet`'s
  `SinkBatch` fails (an upper bound for an outlet that delivers part of a
  batch). A payload skipped with `ErrUnregistered` is a skip, as in the
  Manifold, so it is neither counted nor logged. A failed `Sink`, `Flush` or
  `Shutdown` still returns its error, unchanged, and is not also logged.
- `Reservoir.Shutdown` no longer loses a batch an interval flush is still
  delivering (#297). Shutdown canceled the loop's context under the flush, so
  a context-aware outlet aborted a batch that had already left the buffer, and
  Shutdown returned nil. Now an in-flight flush runs to completion, the loop
  drains anything still buffered as it exits, and Shutdown waits for both.
  From its first call, Shutdown also passes later payloads straight through.
  If Shutdown's ctx ends first, it aborts the flush and returns ctx's error;
  the aborted records are counted on `sink.flush_failed` and logged. A ctx
  with no deadline, such as `Manifold.Close`'s, waits as long as the outlet
  takes.

[Unreleased]: https://github.com/stablekernel/crucible/tree/main/sink
