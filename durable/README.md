# crucible/durable

The host-side **durable-execution runtime** for the
[Crucible](../README.md) [`state`](../state) kernel.

> **Status:** experimental, pre-1.0. The runtime is feature-complete and
> extensively tested; the API may still change before v1.

Import path: `github.com/stablekernel/crucible/durable`

## What it is

`state` is a pure statechart engine: firing an event is a deterministic function
of the instance's recorded inputs. `durable` makes a running instance survive a
process crash by recording every nondeterministic value the instance consumes
(clock readings, invoked-service results, actor outcomes) and persisting each
step before it is acknowledged. Recovery **replays** those recorded values back
through the same pure transition function, so a recovered instance reaches
exactly the configuration, context, and history of a run that never crashed,
without re-invoking any external source.

The runtime is **additive** over the kernel: it consumes seams the kernel
already reserves (`Snapshot.Journal`, the `EffectEnvelope.EffectID` correlation
slot, and the injectable `Clock` / `ServiceRunner` / `ActorSystem` drivers) and
requires no change to the kernel, which stays pure and stdlib-only. Heavy
dependencies (database drivers, cloud SDKs) never enter this module: persistent
backends implement the `Store` interface out of tree.

## Guarantees

- **Deterministic replay**: a recovered instance is byte-identical to one that
  never crashed, because recovery replays the recorded driving events and
  nondeterministic results rather than re-executing their sources.
- **Exactly-once effects**: a domain effect from a step, including a parent
  transition an actor drives (not an initial entry, which is at-least-once, or a
  parent transition driven by an actor that `Start` or `Recover` spawned, which is
  not dispatched yet: #269), is applied exactly once over the instance's lifetime
  (the live run plus any number of recoveries), even though
  the replay loop is at-least-once. The exception is a crash or failed mark after the
  handler returned, or a handoff between owners, where it can apply twice, so keep
  handlers idempotent on `EffectInstance` plus the `EffectID`. Each effect carries a
  deterministic `EffectID` and is deduplicated through the `Store`'s dispatch set.
  The handler needs a `Store` that implements `DispatchStore`, as `MemStore` and
  `FileStore` do: with any other `Store`, `Start`, `Recover` and the stateless
  `Runner.Fire` refuse the configuration with `ErrNoDispatchStore`, a permanent
  configuration error that doesn't match `ErrEffectDispatch`, so retrying doesn't help.
- **Durability across restart**: every `Fire` step is write-ahead appended to
  the `Store` before it is acknowledged, so a crash after a successful `Fire`
  never loses the step. Periodic checkpoints bound the tail recovery replays.

## Quick start

Wire a `Runner` around a machine and a `Store`. `Start` creates a fresh durable
instance; `Fire` drives it; `Recover` rebuilds it from the `Store` after a
crash.

```go
runner := durable.NewRunner(machine, durable.NewMemStore())

// Start a fresh instance: persists a baseline checkpoint.
h, err := runner.Start(ctx, "order-42", OrderInput{ /* ... */ })
if err != nil {
	return err
}

// Drive it. Each Fire write-ahead appends a Record before acknowledging.
if _, err := h.Fire(ctx, "submit"); err != nil {
	return err
}

// ...process crashes, comes back up...

// Recover purely from the Store: load the latest checkpoint, replay the tail.
h, err = durable.Recover(ctx, machine, store, "order-42")
if err != nil {
	return err
}
_, err = h.Fire(ctx, "confirm") // continues recording from the live tip
```

For a hot path firing many events in sequence, keep the `Handle` from `Start` or
`Recover` and call `Handle.Fire` directly to avoid a `Store` round-trip per step.
For a stateless handler that fires a single event per request, `Runner.Fire`
loads, replays, fires, and re-records in one call.

## The seams

Each source of nondeterminism is isolated behind an injectable driver, recorded
the first time, and replayed verbatim on recovery:

| Seam | Wire with | Recorded as |
| --- | --- | --- |
| **Clock** (timers) | `WithRunnerClock` | `JournalClockRead`, replayed so timers fire at the same recorded instants, wall-clock-independent; armed deadlines survive checkpoint compaction |
| **Invoked services** | `WithServiceRegistry` + `Handle.RunService` | `JournalServiceResult`; a recorded result replays through the kernel's settle seam without re-running the service, and an unrecorded one (a context canceled during the service or its settle, a crash, or a failed `Append` whose write didn't land) runs again when the host calls `RunService` |
| **Child-machine actors** | `WithActorPalette` + `Handle.DeliverToActor` | `JournalActorMessage`; recovery re-fires a recorded parent transition; a settled or stopped actor doesn't re-run; a running `InvokeActor` actor restarts from its initial state on any `Recover`, and a `Spawn` actor doesn't return |
| **Domain effects** | `WithEffectHandler` | dispatch set, a step's effects applied exactly once via deterministic `EffectID` dedup, with the exceptions under Exactly-once effects |

Use `WithCheckpointEvery(n)` to tune how often a full snapshot is written (a
shorter interval bounds recovery replay; a longer one cuts checkpoint cost).

## Stores

`Store` is the persistence seam: a durable instance is an ordered log of
`Record`s (one per `Fire` step) layered over periodic full-snapshot checkpoints.
Two stdlib-only reference implementations ship in-tree:

- **`MemStore`** (`NewMemStore`): in-memory, thread-safe, not durable across
  restarts. For tests, examples, and single-process development. `WithHistory`
  retains the full record history (enabling time-travel below).
- **`FileStore`** (`NewFileStore`): on-disk, a directory of per-instance
  subdirectories, each an append-only journal, an atomic checkpoint, an
  idempotency ledger, a dispatched-effect log and, once fenced, a `fence` file.
  `Append` refuses a Record over its journal-line limit — 16 MiB by default,
  configurable with `WithMaxLineBytes` — with `ErrRecordTooLarge`, refuses an
  idempotency-key ledger line over it the same way, and a reopen fails loudly on
  a line over the limit in the journal, the ledger or the dispatched log.
  Each append flushes to stable storage; each checkpoint uses
  write-temp-plus-rename for crash-safe atomicity.
  Use it for durability across restarts without a database.

A write can carry a fence token (`WithFence`, `WithCheckpointFence`). A `Store`
keeps the highest token it has seen for an instance and refuses a lower one with
`ErrFenced`, writing nothing, so an owner that lost an instance is refused once the
new owner has written. `FileStore` fencing holds only within one open store.
`WithOwnerFence` sets the token a `Runner` carries on every `Append` and
`Checkpoint`. `Append` also rejects a different record at a recorded step with
`ErrStepConflict`. An out-of-tree `Store` reads the token with `AppendFence` and
`CheckpointFence`. A `Store` with a size limit can say what it holds by implementing
`RecordLimiter`, as `FileStore` does from its line limit: a `Runner` then defaults
`WithMaxEventDataBytes` inside it and refuses, before the kernel runs, a Fire whose
event and payload can't fit.

Persistent database backends (PostgreSQL, DynamoDB, ...) implement `Store` out of
tree, so their drivers never burden this module's dependency or vulnerability
surface.

## Time-travel reader

`StateAt` reconstructs an instance's state as of any recorded step, read-only:
restoring the start baseline and replaying recorded events forward to the target
step, running no service, re-instantiating no actor, reading no wall clock, and
dispatching no effect:

```go
view, err := durable.StateAt(ctx, machine, store, "order-42", 3)
// view.Snapshot(), view.Instance(), view.Step(): detached and safe to read
```

Time-travel needs the full record history through the target step. A `Store`
opts in by implementing `HistoryStore` (the in-tree `MemStore` does so under
`WithHistory`); `StateAt` falls back to `Load` (latest checkpoint plus tail)
otherwise.

## Handles across goroutines

`Fire`, `Tick`, `RunService` and `DeliverToActor` are safe to call from different
goroutines: each holds the Handle's lock while it applies to the kernel and records the
step. Effects dispatch after the lock is released, so an effect handler can call back
into its Handle. A service, guard, action, reducer or actor behavior runs under the lock,
so it can't act on the Handle itself: to act on the Handle when a step happens, an action
returns an effect, whose handler runs after the lock. If one calls back during a live
step with the step's context, as a service gets and a guard, action or reducer finds in
its input's `Ctx`, the call returns `ErrReentrantStep` instead of waiting. A call back
without that context deadlocks, and so does one under middleware that passed down a
context not derived from the step's. A step waiting for the lock stops when its context
ends. Read the instance with `View`, which
takes the lock; `Instance()` is outside it.

A step that may not have been recorded fails the Handle with `ErrHandleFailed`. So does a
`RunService` or `DeliverToActor` whose context ended during the step, a `Tick` whose
context ended while its timers fired, and any of
the four, `Fire` included, that drove a Fire refused because a context ended, the caller's
or one middleware derived from it. A message to an actor that the actor refused because
the step's context ended doesn't fail a `Fire` or `Tick`: the message is lost, as actor
deliveries are across `Recover`. So does an effect handler
that returns an error or panics. Before `Recover`, call `Handle.Drain`, which waits until no
step of the failed Handle is still recording and no effect is still being sent, so the
recovered Handle loads every recorded step and can't send an effect twice. Give `Drain` a
context of its own, not the failed call's, and don't `Recover` until it returns nil: an
error means it didn't finish draining. A step that was recording when another goroutine
failed the Handle returns `ErrHandleFailed` saying it was recorded; `Recover` sends any of
its effects. To move a healthy Handle's instance to a new Handle, stop calling the old one
and let its calls return first: a step can start after `Drain` returns. `Recover` a new
Handle with the same options to continue, unless the cause is `ErrFenced`: then a newer
owner holds the instance, so stop. `Recover` retries an unapplied effect, and returns
`ErrEffectDispatch` while the handler still fails.

## Caveat: serialized payloads

Events, service done-data, actor done-data, and actor messages are recorded as their
JSON form. A service's result is decoded from its JSON form live as well as on replay,
so a reducer gets the same value both ways. When `WithEventDataDecoder` covers the
invocation's `onDone` event, the
result arrives as the decoder's type, for example `durable.DecodeAs[User]`. Otherwise it
arrives in JSON's generic form: a struct as a map and an integer as a `float64`, which
loses precision above 2^53. A decoder that fails, or that returns a type other than the
one the service returned, parks the result: `RunService` returns `ErrEventDataEncoding`
and no `onDone` or `onError` reducer runs, but the journal records the result as the
service returned it, and the Handle stays healthy. The service stays in flight and never
runs again. The decoder is part of the Runner's options, so the Handle that parked the
result never sees a fix: `Recover` with the fixed decoder, then call `RunService`, and it
settles the parked result. Until then `RunService` keeps returning
`ErrEventDataEncoding`. A checkpoint keeps a parked result, and a `Fire` or timer that
leaves the state that declares the service stops the service and discards it. A service error stays message-only, an error with the same message, which `errors.Is` no
longer matches. Register the decoder before you record results: replay decodes the journal
with the recovering Runner's decoder, so a decoder added or changed after results were
recorded changes what replay hands the reducer, and one that can't decode a settled result
fails `Recover` and `StateAt` with `ErrEventDataEncoding`; a parked one doesn't fail them. An
actor's done-data gets the same decode, live as on replay: when the decoder covers the
parent's `onDone` event it arrives as the decoder's type, and without one in JSON's
generic form, a struct as a map and an integer as a `float64`. An actor's error is
message-only too, any invalid UTF-8 replaced, and one whose `Error` method panics
settles with a message saying so. A done-data payload that won't decode, or that decodes
as a type other than the actor produced, is never parked: the settle fires nothing,
`DeliverToActor` fails the Handle with `ErrEventDataEncoding` wrapped in
`ErrHandleFailed`, nothing is recorded, and a `Recover` runs the actor again. A
type moved or renamed after its results — or an actor's done-data — were recorded
replays under its new name once
told to the Runner with `WithResultTypeAlias`. A
`WithEventData` payload is decoded from its JSON form live as well as on replay, so a
reducer gets the same value both ways. `WithEventDataDecoder` decodes it as the type the caller passed, chosen per
event, for example `durable.DecodeAs[Order]`. Without one, a payload decodes as JSON's own
form, so `Handle.Fire` refuses a struct or an integer rather than hand the reducer a map
or a `float64`. An error stays an error with the same message, with any invalid UTF-8
replaced. `Handle.Fire` refuses a payload that decodes as a different type, one it can't
record, or one over `WithMaxEventDataBytes` (8 MiB by default, or half the largest
Record the Store holds when that is smaller — a Store that implements `RecordLimiter`,
as `FileStore` does — a data payload counted as the base64 form a Record stores it as,
an error's message as its JSON form), with `ErrEventDataEncoding`, and nothing
applies. A Fire whose driving event and payload can't fit what such a Store holds —
both counted as the Record stores them, the event base64-encoded as its `Event`
field is — also refuses, with `ErrRecordTooLarge`, before the kernel runs: nothing
applies and the Handle stays usable, unlike the same error at `Append`, which comes
after the kernel moved. A `FileStore` host raising the cap raises the journal-line
limit to match, with `WithMaxLineBytes`.

A settled outcome — a service's result, an actor's done-data — is capped the same
way, by `WithMaxResultBytes`: measured as the journal holds the settle's entry —
the entry's marshaled payload, the outcome's JSON wrapped with its Go type and,
for an actor, the event the settle routes through, plus the entry's fixed shape —
an outcome over the cap settles as the service's or actor's own failure, so the
refusal is decided before it drives the parent. The declared `onError` routes an
error wrapping `ErrResultTooLarge` — escalating, as an unhandled actor failure
does, when none is declared — the Handle stays healthy, the journal records the
refusal's message rather than the outcome, and a replay re-settles the same
failure, so the service or actor never runs again. The cap defaults to the
largest Record the Store accepts less the Record's envelope (no cap for a Store
that reports none, and none when the limit can't hold a whole settle entry),
covers a live outcome only — a recorded one replays under whatever cap it was
recorded under — and never caps a failure's message. The correlation id's own
bytes, and any ids the actor sets add, are content the cap leaves to `Append`,
so an id long enough to use up the slack the reserves leave can still fail
there. An actor's message to its parent and the
Entries and Effects a step adds past the event and payload are still checked only
at `Append`.

## Performance

Indicative hot-path numbers (Apple Silicon dev machine, `go test -bench`):

| Benchmark | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| bare `Instance.Fire` | ~1070 | 1241 | 37 |
| durable `Handle.Fire` (MemStore) | ~2780 | 3719 | 74 |
| `MemStore.Append` | ~336 | 722 | 3 |

The durable wrapper adds roughly **2.6×** over a bare `Fire` for the minimal
two-state step, the cost of serializing and appending one `Record`. Reproduce
with `go test -bench=. -benchmem -run=^$ ./durable/`.

## Stability

Stability label: **experimental** (pre-1.0; the API may change). Each module is
independently versioned per-module SemVer.

## Design & docs

Design rationale and guides live on the
[documentation site](https://stablekernel.github.io/crucible/). For questions or
proposals, open a GitHub issue.

## License

Apache-2.0. See the repository [LICENSE](../LICENSE) and [NOTICE](../NOTICE).
