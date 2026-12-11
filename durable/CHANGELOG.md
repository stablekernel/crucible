# Changelog

All notable changes to `crucible/durable` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- **`WithMaxResultBytes`, and a settle-outcome cap that refuses before the parent
  moves.** Service results and actor done-data were journaled with no size cap, so a
  large settle passed through, the kernel moved, and `FileStore.Append` then refused
  the Record with `ErrRecordTooLarge` — the live instance out of step with the store
  (#290). The new option caps a settled outcome at its stored size, as the journal
  holds the settle's whole entry — the entry's marshaled payload, the outcome's
  JSON wrapped with its Go type and, for an actor, the event the settle routes
  through, plus the entry's fixed shape — and refuses an oversized one by settling
  it as the failure it can't escape
  being: the service's or actor's declared `onError` routes an error wrapping the new
  `ErrResultTooLarge` — escalating, as an unhandled actor failure does, when none is
  declared — before the outcome drives the parent, so the kernel moves only through
  the failure route, the Handle stays healthy, and the journal records the refusal's
  message, which a replay re-settles, so the service or actor never runs again. The
  cap rides the settle transform both drivers already apply (`WithResultTransform`,
  `WithSettleTransform`), so it covers every settle path — `RunService`,
  `DeliverToActor`, and the settles a `Fire`, `Tick`, `RunService`, `Start` or
  `Recover` drove — with no new seams. It defaults to the largest Record the Store
  accepts less the Record's envelope (a `RecordLimiter`'s `MaxRecordBytes`;
  FileStore's line limit less 256 bytes), or no cap when the Store reports none,
  and none when the limit can't hold a whole settle entry, so an outcome that fits
  what the Store holds settles exactly as before. The refusal is strictly over the
  cap — an outcome at it settles — and costs one extra marshal of the entry
  payload per live settle under a cap. The correlation id's own bytes, and any ids
  the actor sets add, stay content only `Append` checks, so an id long enough to
  use up the slack the reserves leave can still fail there. The refusal takes
  precedence over parking, because an oversized result can't be recorded even
  parked; a replayed outcome is never capped, so lowering the cap never fails a
  `Recover`; and a failure's message is recorded as-is, however long.
- **`RecordLimiter`, and a pre-kernel check against what the Store holds.**
  `WithMaxEventDataBytes` capped the payload alone, so a Record could still exceed
  a store's limit through its Event, and the refusal landed at `Append`, after the
  kernel had moved, failing the Handle (#289). A `Store` can now say what it holds
  by implementing the optional `RecordLimiter` interface — `FileStore` does, from
  its line limit — and the Runner consults it two ways: at `NewRunner` the
  event-data cap defaults to 8 MiB, or half the largest Record the Store holds when
  that is smaller, and an option-set cap above what the Store holds is not clamped
  but documented, because every `Fire` checks its driving event and payload against
  the limit before the kernel runs. A Fire that can't fit refuses with
  `ErrRecordTooLarge` — nothing applied, the Handle usable — which, unlike the same
  sentinel at `Append`, doesn't match `ErrHandleFailed`, so a caller can tell the
  two apart. The event is marshaled once before the kernel runs its own marshal,
  to size it as the Record holds it — base64-encoded, about 4/3 the JSON — and a
  Store that reports no limit pays nothing. The Entries and Effects a
  step adds past the event and payload exist only after the kernel runs, so they
  stay checked at `Append` alone, as before. `FileStore.MaxRecordBytes` is the new
  method; **for Store authors:** implementing `RecordLimiter` is optional, as
  `StepReporter` is.
- **`WithMaxLineBytes`** makes `FileStore`'s journal-line limit configurable. The
  limit was a fixed 16 MiB, so a host that raised `WithMaxEventDataBytes` couldn't
  raise the line budget to match, and one that wanted a tighter line couldn't
  lower it (#291). `Append` refuses a Record whose JSON line reaches the limit
  with `ErrRecordTooLarge`, as at the 16 MiB default, and refuses one whose
  idempotency-ledger line reaches it the same way, before anything is written, so
  a lowered limit can no longer journal an over-limit idempotency key its own
  reader would then refuse on every reopen. The reader caps its line buffer at
  the configured value for every file it reads — the journal, the applied ledger
  and the dispatched log alike — at a lowered limit as at a raised one, so a
  journal written under a raised limit reads back only from a store opened with
  at least that limit, and one opened with a smaller limit fails loudly reading a
  longer line rather than truncating it. The limit bounds the dispatched log's
  reads, not its writes: `MarkDispatched` appends an effect id whatever its
  length. A non-positive limit is ignored.
- **`WithResultTypeAlias`** tells the Runner that a service result type, or an actor
  done-data type, the journal recorded under one full Go type name now goes by another,
  so a result settled or parked under the old name, and an actor's done-data settled
  under it, still replay after a pure refactor moves or renames the type: `Recover`,
  `StateAt` and a `RunService` that settles a recorded result, and the replay of a
  recorded actor's done-data — from the journal, a checkpoint's tail or `StateAt` —
  accept the decoded value when its type is the one the alias names, and every other
  recorded name is held to strictly, exactly as before. A parked result the Handle itself holds
  is still held to its own type, as live. The option takes the recorded name and a
  value of the type the name now means, can be repeated for several renames, and maps
  one hop, never chaining through another alias. One recorded name given for two
  different types drops that name's alias entirely, whichever order the registrations
  arrive in, and a later registration, for any type, can't revive it, so the strict
  check stands for that name; an empty recorded name, a nil value or a name aliased to
  the type's own current name is ignored, like the other Runner options, leaving the
  strict check in place. A refusal names the recorded type and, when an alias covers
  the name, the aliased type to decode as.
- **`Record.EndedActors` and `ActorSet`** record the declared child-machine actors that
  ran and have ended, settled or stopped, so `Recover` doesn't spawn them again. A Store
  must keep an empty set distinct from nil.
- **`Record.UnstartedActors`** records the declared actors that aren't running and
  haven't ended, because their spawn failed with no onError declared, or its
  onError was refused because a context ended, so `Recover` can tell them
  from the actors that were running. A Store must keep an empty set distinct from nil.
- **`Record.Format`** records the journal format of the version that wrote the Record,
  which is 3 from this version. Replay arms the timers and services an actor-driven
  parent Fire's state declares only for a Record of format 1 or later. `Recover` sends a
  tick's and a service settle's effects, and replay hands a tick's timer transitions'
  effects to the service runner, only for a Record of format 2 or later.
  **For Store authors:** a Store must keep `Format`, `EndedActors` and
  `UnstartedActors`, and keep an empty set distinct from nil. A Store that drops them, or
  maps an empty set to nil as an SQL array column or a protobuf repeated field can,
  makes `Recover` spawn ended actors again, and replay arm nothing for a Record without
  its `Format`. MemStore and FileStore keep all three.

- **`EffectInstance`** reads the instance from the ctx an `EffectHandler` receives, because
  effect ids repeat across instances.
- **Fencing.** `WithFence` on `Store.Append` and `WithCheckpointFence` on
  `Store.Checkpoint` carry a caller-issued token, and a Store refuses a token lower
  than the highest it has seen for the instance with `ErrFenced`, writing nothing.
  `WithOwnerFence` sets the token a Runner carries on every Append and Checkpoint;
  `MarkDispatched` is not fenced. `AppendFence`,
  `CheckpointFence` and `AppendIdempotencyKey` let a backend outside this package
  read its options. `MemStore` and `FileStore` enforce fencing; `FileStore` persists the
  highest token in a `fence` file and holds its fencing within one open store. A
  Store first sees a token on that owner's first write, so `Recover` alone doesn't
  fence the old owner: a stale write before then is accepted, and the new owner's
  write at that step gets `ErrStepConflict`.

- **`WithMaxEventDataBytes`** caps a `WithEventData` payload. `ErrEventDataEncoding` reports
  a refused payload, and `ErrRecordTooLarge` a Record too large for a `FileStore` line.
  `Record.EventData` and `Record.EventDataError` hold the payload.

- **`ErrHandleFailed`** reports a Handle out of step with its journal.

- **`Handle.View`** reads the instance under the Handle's step lock.

- **`Handle.Drain`** waits until no step of the Handle is still recording and no effect
  is still being sent. Call it before `Recover` after `ErrHandleFailed`, with a context
  of its own, and don't `Recover` until it returns nil. On a healthy Handle it covers
  only work already under way.

- **`ErrReentrantStep`** reports a call back into a Handle that carries the context one
  of its steps passed to a callback: a service's context, or the `Ctx` a guard, action
  or reducer gets (#245). A call back without that context deadlocks instead.

- **`StepReporter`**, implemented by `MemStore` and `FileStore`, lets `Recover` number the
  next step past every recorded one after a checkpoint from before checkpoints carried
  it. Without it, such a checkpoint followed by tick barriers made every `Append`
  conflict.

- **`WithEventDataDecoder`** decodes a `WithEventData` payload as the caller's type,
  given the event it rode with. `DecodeAs[T]` is the usual body of each case.

### Changed

- **A `forwardTo` on a service settle's transition forwards the settle's event.**
  This is a behavior change. A parent transition that ran `forwardTo(child)` forwarded
  the event that drove it for a host `Fire` and a timer a `Tick` fires, but a service
  settle's own Fire went through the settle's absorb with no event, so the forward
  was skipped and the child got nothing. The settle's transform now records the event
  it routes its outcome through, and the settle's absorb hands it to the actor system,
  so the child gets it verbatim, live and across a `Recover` (the delivery itself is
  never replayed; the journal holds what it drove) (#260).
- **`Start` and `Recover` start a compound state's services and actors.** This is a
  behavior change. They started only the active leaves' invokes, while a `Fire` that
  entered a compound state started its declares, so an instance that started in, or
  recovered into, a compound state ran without that state's services and actors
  (#249). A compound state's service that settled into one of its children is
  recorded in the checkpoint's `EndedServices` as the leaves' are, and a compound
  state's ended actor in `EndedActors`, so `Recover` leaves them alone, and the
  unstarted/ended rule covers a compound state's actors as the leaves'.
- **A declared `onError` the parent has no transition for is done, not retried.**
  This is a behavior change. A spawn that couldn't start whose declared `onError` the
  parent's current state has no transition for fires and is refused with
  `state.ErrNoTransition`; the unstarted/ended rule now reads any refusal but a
  context ending — a failing guard or a missing transition alike — as handled, since
  the journal holds the refusal and a retry would run the behavior again, so `Recover`
  leaves the actor ended. On main the missing-transition refusal was read as
  "nothing caught the failure" and the spawn was retried, because before the
  declared-outcome flags an invocation with no `onError` fired the zero event, which
  the parent refused the same way, and the refusal was the only thing that told the
  two apart. A spawn with no `onError` declared now escalates instead of firing, so it
  stays unstarted and `Recover` still retries it, and one whose `onError` a context's
  ending refused does too (#250).
- **An effect handler needs a `DispatchStore`.** This is a behavior change. On main, a
  Runner with `WithEffectHandler` and a Store that doesn't implement `DispatchStore`
  silently skipped every effect: `Fire`'s, and `Recover`'s re-send, never reached the
  handler. Now `Start`, `Recover` and the stateless `Runner.Fire` refuse that
  configuration with the new `ErrNoDispatchStore`, before they read or write the Store
  or call the handler. A stateless `Runner.Fire` on a custom Store without
  `DispatchStore` used to succeed with its effects skipped; it now returns
  `ErrNoDispatchStore`. It is a permanent configuration error and doesn't match
  `ErrEffectDispatch`, so a caller that retries `Recover` on a dispatch failure doesn't
  loop on it. A Store with no handler wired is unaffected, and
  `MemStore` and `FileStore` implement `DispatchStore`. A Store author whose backend
  doesn't track dispatched effects either implements `Dispatched` and
  `MarkDispatched` or drops the handler.
- **A journal this version writes isn't for an older one.** An actor entry can now say
  its parent Fire was refused, which an older `durable` fails `Recover` on, or, for an
  entry with no event, replays as the zero event. An older `durable` also ignores the
  recorded ended actors and spawns them again, and replays a step that records actor
  entries as a delivery, skipping its event, settle or tick. It also spawns a running
  actor as new, so a message the actor sent its parent as it started applies twice. An
  older `durable`'s `Recover` re-arms a baseline's or checkpoint's timers only after the
  tail, so it misses one a tail tick fired, with no error, and its `StateAt` ignores a
  baseline's timers. Don't downgrade a Store this version has written to.
- **A journal an older version wrote replays as it did.** Its actor entries carry no
  refusal, so `Recover` still fails on one whose parent Fire was refused, and an output
  recorded with a delivery's last Fire still replays into that transition. Only steps
  this version records get the fixes below.
- Requires Go 1.27.5.
- **`Start` fails on a context refusal.** If a context's ending (ctx's, or one
  middleware derived from it) refuses a parent Fire an initial actor drove, such as a
  failed spawn's onError, `Start` returns an error wrapping the context's error and no
  Handle. It used to return a Handle whose state lacked that Fire, while `Recover`
  would apply it. The baseline is recorded, so `Recover` the instance. A ctx that ends
  with no Fire refused doesn't fail `Start`. `Recover` likewise fails when a context's
  ending refuses a parent Fire its own spawns drove, rather than returning a Handle the
  journal can't reach.
- **A Handle's steps are serialized across goroutines.** `Fire`, `Tick`, `RunService` and
  `DeliverToActor` hold a lock while they apply to the kernel and record the step, so a
  host's timer loop no longer loses acknowledged steps. Effects dispatch after the lock
  is released, so an effect handler can still call back into its Handle; a checkpoint
  waits for every earlier step's effects to dispatch. A service, guard, action, reducer
  or actor behavior runs under the lock, so it can't act on the Handle itself; an action
  reaches the Handle by returning an effect. A service, guard, action or reducer that
  calls back with the context its step passed gets the new `ErrReentrantStep`. A step
  waiting for the lock returns its context's error once the context ends, and changes
  nothing. The new `Handle.View` reads the instance under the lock; `Instance()` is
  outside it.
- **A failed effect dispatch fails the Handle**, and so does an effect handler that
  panics, which now returns `ErrEffectDispatch` instead of panicking out of `Fire`. The
  effect stays unmarked in the journal, so no later checkpoint compacts it away, and
  `Recover` dispatches it again, failing with `ErrEffectDispatch` while the handler still
  does. A handler that panics in `Start` or `Recover` returns `ErrEffectDispatch` too, and
  so does a `DispatchStore` whose `Dispatched` or `MarkDispatched` panics or returns an
  error, in a step, `Recover` or the stateless `Runner.Fire`, with the Store's error in
  the chain. A failed `MarkDispatched` fails the Handle too, and `Recover` applies that
  effect again. The handler's error now matches through `errors.Is`.
- **A `KindedEffect` that can't marshal no longer fails a step.** A step records it by
  its id and kind with no payload, as it records an effect that isn't a `KindedEffect`,
  and its `EffectEnvelope.Meta` holds the marshal error's message under
  `crucible.marshalError`; a `MarshalJSON` that panics is recorded the same way, with the
  panic's message there. Replay re-derives the effect's value, so it dispatches as any
  effect does: once live with a handler wired, once on the `Recover` that retries a
  failed dispatch, and once on a `Recover` whose handler was wired only then. This
  relaxes `Fire`, and the stateless `Runner.Fire`, which failed with the marshal error
  before; `Tick` and `RunService` now record such an effect too.
- **A service result reaches `Assign` decoded, live as well as on replay,** so a retried
  effect can't differ from the first attempt. The result is decoded through the
  `WithEventDataDecoder` decoder for the invocation's onDone event, as a `WithEventData`
  payload is: a decoder for that event, such as `DecodeAs[Order]`, hands `Assign` that
  type, and without one a struct arrives as a map and an integer as a `float64`, which
  loses precision above 2^53. A decoder may always return JSON's generic form, including
  a `json.Number` from one that decodes with `UseNumber`; a `WithEventData` payload
  must still come back as the type its caller passed. A decoder that fails, or returns a type other than the
  service returned, or a result whose JSON form won't decode, such as a number beyond
  `float64`, parks the result (see below). `Recover` and `StateAt` fail with
  `ErrEventDataEncoding`, running no `Assign`, on a settled result their decoder can't
  decode. Every successful settle records the Go type the service returned, with its
  import path, and replay holds the decoder to it as the live settle did: `Recover` and
  `StateAt` fail with `ErrEventDataEncoding`, running no `Assign`, when the decoder
  returns another type, such as a pointer to it. JSON's generic form, and nil, are always
  accepted. Replay decodes the journal with the recovering Runner's decoder, so register
  a decoder before results are recorded: changing the type a decoder returns for an event
  whose results are recorded fails `Recover` on them, unless it returns the generic form,
  and a decoder added later for the type the service returned changes what replay hands
  `Assign` from the generic form to that type. A typed nil result, such as a nil
  pointer, goes through the decoder as JSON's `null`, so `DecodeAs[*T]` hands `Assign` a
  nil `*T` live and on replay alike; on main, `Assign` saw the typed nil live and an
  untyped nil on replay. With no decoder it arrives as an untyped nil, and an untyped nil
  result never reaches the decoder. An error stays message-only:
  an error with the same message, any invalid UTF-8 replaced, which `errors.Is` and
  `errors.As` no longer match, live or on replay. So onError's `Assign` and the
  `ServiceRunner`'s `LastError` see a plain error even for an unbound service's
  `*state.UnboundRefError`. An `Error` method that panics settles with a message saying the service error
  panicked, its invalid UTF-8 replaced too. The journal records the JSON the live settle
  decoded, so replay decodes the same bytes, even for a decoder whose type doesn't
  survive a round trip through its own encoding. A result with no JSON form fails the
  Handle, as before, but now before any `Assign` runs.
- **A service result that won't decode is parked.** `RunService` returns
  `ErrEventDataEncoding`, not `ErrHandleFailed`, before any onDone or onError `Assign`
  runs. The decode aborts the settle through `ServiceRunner.WithResultTransform`'s abort
  return, so no event fires. The journal records the result as the service returned it,
  with its Go type and import path, in a Record of its own that settles nothing. The
  Handle stays healthy and the service stays in flight, but its `ServiceFn` never runs
  again. The Handle that parked it never sees a fixed decoder: `Recover` with the fixed
  decoder, then call `RunService`, and it settles the parked result, which the decoder
  must return as the type the service returned, or in JSON's generic form, as live.
  The type is matched by import path and name, so after the type is moved or renamed
  only a decoder that returns the generic form settles it: settle parked results before
  such a move. A
  ctx that ended during the service parks nothing: `RunService` fails the Handle and
  records nothing, as for a result that decodes, and the service runs again after
  `Recover`. Until then each `RunService` returns
  `ErrEventDataEncoding` and records nothing more. `Recover` and `StateAt` replay a
  parked result as parked, so they don't fail on it, and `StateAt` at that step shows
  the instance as it was before. A checkpoint carries the parked results in a new
  `parkedServices` field of its envelope, so compacting the Record that parked one
  doesn't lose it. A Fire or timer that leaves the state that declares the service stops
  it and discards the parked result; entering the state again runs the `ServiceFn` for
  the new activation. The Record that settles a parked result records its Go type too, and replay holds the decoder to it,
  as that settle did: `Recover` and `StateAt` fail with `ErrEventDataEncoding`, running no `Assign`, when the decoder returns another type. The
  type is the full name, with every named type's import path, also inside a struct
  literal, func or chan type, whose fields' tags are part of it. Moving or renaming the
  type after a park leaves the result parked under a decoder for its new name, and, once
  settled, fails replay under one; a decoder that returns JSON's generic form for that
  event settles or replays it. A parked Record or checkpoint is new to this version: an
  older `durable` replays a parked Record as a settled result.
- **An actor's done-data and error reach `Assign` as the live run delivered them,**
  through the same decode a service result and a `WithEventData` payload get, so a
  retried effect can't differ from the first attempt. This is a behavior change for
  callers that read the outcome from `AssignCtx.Event`: without a decoder, a live
  onDone `Assign` now sees JSON's generic form — a struct becomes a map, an integer a
  `float64` — where main handed it the actor's own Go value, and an error is
  message-only, so `errors.Is` and `errors.As` in an onError `Assign` stop matching
  what the actor returned. `WithEventDataDecoder` for the parent's onDone (and
  onError) event is the opt-out: it hands `Assign` the decoded type, live as the
  settle routes it and as replay re-fires it (#256). On main, `Assign` saw the actor's
  own Go value live and JSON's generic form on replay. The journal records the JSON the live settle decoded
  and the done-data's Go type, with its import path, and replay holds the decoder to the
  type as the live settle did, failing `Recover` and `StateAt` with `ErrEventDataEncoding`
  when the decoder returns another type; JSON's generic form, and nil, are always
  accepted. An actor's error is message-only live and on replay: an error with the same
  message, any invalid UTF-8 replaced, which `errors.Is` and `errors.As` no longer match.
  An error whose `Error` method panics, such as a typed nil, settles with a message
  saying the actor error panicked, its invalid UTF-8 replaced, rather than the panic
  failing the Handle or crashing the host, live and on replay alike.
- **There is no parking for an actor outcome.** A done-data payload that won't decode,
  or decodes as another type than the actor produced, aborts the settle through the new
  `ActorSystem.WithSettleTransform` before it fires anything, so no `Assign` runs, and
  `DeliverToActor` — and the `Fire` or `Tick` whose absorb drove the settle — fail the
  Handle with `ErrHandleFailed` wrapping `ErrEventDataEncoding` and record nothing, so
  a recovered Handle runs the actor from its initial state and the delivery again. A
  `RunService` whose settle's absorb drove such a settle fails the Handle the same
  way but records the service's own settle first — the ServiceFn ran and its result
  decoded, so the journal holds it before the actor's settle is attempted — keeping
  the parking design's "never runs again" promise: a recovered Handle re-settles the
  service from the journal and never runs its ServiceFn again across any number of
  Recover-and-retry rounds; only the actor re-runs. An actor outcome is never parked,
  as a service result that won't decode is, because the service already ran but the
  actor can run again. The
  transform runs only when the settle routes a completion — the actor's spawn wired
  the onDone an output settles through or the onError a failure does; a settle that
  routes nothing consults no decoder, journals nothing, and can't fail the step. On
  main such a settle fired the zero event its unset outcome leaves, which the parent
  refused; an invoked actor that declared no onDone now routes nothing at all (see
  `state`'s declared-outcome routing), so nothing is journaled for its settles where
  main journaled a refused fire. `Start` and
  `Recover` fail the same way when a settle their spawns drive aborts; no Handle
  exists yet, so their error wraps `ErrEventDataEncoding` directly. A done-data
  payload with no JSON form fails the Handle the same way, before any `Assign` runs.
- **A step that may not have been recorded fails the Handle.** That call and every later
  one return `ErrHandleFailed`, wrapping the cause. A step that was recorded while
  another goroutine failed the Handle also returns `ErrHandleFailed`, saying the step was
  recorded; `Recover` sends any of its effects. Call `Drain` before `Recover`, so a
  step another goroutine is still recording is loaded, and an effect it is still sending
  isn't sent twice. `Recover` a new Handle
  with the same options to continue. A service whose result wasn't recorded is in flight again, so
  `RunService` runs it a second time. An `InvokeActor` actor restarts from its initial
  state, and a `Spawn` actor doesn't return. If the cause is `ErrFenced`, a newer owner
  holds the instance: stop.
- **A `WithEventData` payload reaches `Assign` decoded, live as well as on replay.**
  `WithEventDataDecoder` decodes it as the caller's type, chosen per event, with
  `DecodeAs[T]`. A payload that decodes as a different type than the caller passed
  refuses the `Fire` with `ErrEventDataEncoding`, so without a decoder a struct or an
  integer is refused rather than reaching `Assign` as a map or a `float64`. An error
  arrives as an error with the same message, any invalid UTF-8 replaced, and `errors.Is`
  no longer matches it.
- **`Handle.Fire` can refuse a payload.** One with no JSON form that decodes again, or
  over `WithMaxEventDataBytes` (8 MiB by default), returns the new `ErrEventDataEncoding`
  before the kernel runs. Fires of that size used to pass, because the payload wasn't
  journaled.
- **`FileStore.Append` refuses a Record over its 16 MiB line limit** with the new
  `ErrRecordTooLarge`. It used to write a line `Load` couldn't read back unless a
  checkpoint compacted it away. An oversized line now drops its `Snapshot` first, which
  recovery never reads, so large checkpoints keep working.
- **A `Store` implementation has new work to do.** It must enforce fence tokens, return
  `ErrStepConflict` and keep `Record.EventData` and `Record.EventDataError`, or
  `WithOwnerFence` protects nothing and payloads are lost. Existing implementations
  still compile, so nothing flags this.
- **`MemStore.Append` without `WithIdempotencyKey` refuses a Record JSON can't encode,**
  as `FileStore` already did.

- **`Store.Append` rejects a different record for a recorded step.** It used to keep
  the first and report success, which acknowledged a step the journal didn't hold.
  It now returns `ErrStepConflict`, including for a step a checkpoint has compacted.
  The same record is still an idempotent no-op, and an Append with
  `WithIdempotencyKey` still dedups on the key alone. A `FileStore` ledger line from
  before this change has no digest, so its step keeps the old no-op behavior. A
  recovered instance that reuses a step number with a different record now fails with
  `ErrStepConflict` instead of silently dropping the step.

### Fixed

- **`WithMaxEventDataBytes` counts a payload's stored size.** The check counted the
  payload's JSON bytes, but a Record holds them in `EventData` base64-encoded — about
  4/3 larger — so with a raised cap a payload under it passed the check, the kernel
  transitioned, and `FileStore.Append` then refused the Record with `ErrRecordTooLarge`
  because it no longer fit the 16 MiB journal line: the live instance had moved and the
  store had not. The cap now bounds the size a Store holds the payload at — its JSON
  base64-encoded, in quotes; an error's message as its JSON form — so a payload that
  passes is one a store sized for the cap can write, and the refusal lands before the
  kernel runs, as every payload refusal does. The 8 MiB default, already inside
  FileStore's line, now bounds about 6 MiB of JSON (#242).
- **An actor stopped in the step that spawns it, or before it respawns, is recorded
  as ended.** An explicit `StopActor` that a step's own effects hold, or a parent
  `Fire` an earlier spawn drove, while the actor's state stays active, skipped the
  actor's spawn but noted nothing — not even an attempt — so the journal recorded the
  actor unstarted, and a `Recover` spawned it fresh and ran its behavior a second time.
  Now every skipped spawn is noted as stopped, so the journal records the actor ended
  and a `Recover` runs none of them. An explicit stop no longer counts as the actor's
  state being left: a stop followed by a re-entry of the same state later in the same
  step doesn't skip the new activation's spawn, whose actor runs, live and on
  `Recover`, as a stop the step absorbs between the two supersedes. And a stop a
  parent `Fire` notes while `Recover` respawns a batch of running actors, before its
  target respawns, now applies to the actors the batch respawned, so both the
  recovering `Handle` and a later `Recover` end the actor.
- **A parent transition an actor drives dispatches its domain effects.** A domain
  effect a parent `Fire` emitted, where an actor drove that Fire — a failed spawn's
  onError during a `Fire`, a `Tick`, or a service settle's transition, or a settle or
  message a `DeliverToActor` delivery drove — never reached the `EffectHandler`: the
  step that drove the Fire journaled it but named only its own effects, so the effect
  was never dispatched, live or on `Recover`, and an effect id re-derived by replay
  deduplicated nothing. Now every such step — `Fire`, `Tick`, `DeliverToActor` and
  `RunService` — names the driven Fires' effects after its own, in fire order, under
  the same deterministic ids live and on replay, so `Recover` re-dispatches one a
  crash kept from landing, exactly once. An actor delivery now dispatches after
  releasing the step lock, as `Fire` does, so an effect handler can call back into the
  same `Handle`. The parent Fires an actor spawned by `Start` or `Recover` drives run
  before any step and still dispatch none of their effects.
- **A settle a respawn drops runs no transform.** The drop a host's respawn replay
  makes (`AbsorbRespawn`) was decided after the settle transform ran, so a respawned
  nested child whose output differed from its first spawn's — a time, a random id,
  or any value with no JSON form — aborted the settle and failed `Recover`
  (`Start`'s spawns the same way) for a settle that is thrown away whole: nothing
  fires for it and nothing is journaled. The drop is now decided before the
  transform, so a dropped settle consults no decoder and can abort nothing, and
  `Recover` succeeds whatever the respawn's outcome encodes as.
- **The recorded data of an actor fire that was refused is never decoded.** A journal
  an older version wrote can hold a settle whose parent Fire was refused — the
  zero-event settle of an `InvokeActor` that declared no onDone — with its done-data
  recorded and no recorded type. Replay sent that data through the event-data decoder
  for the refused event before re-firing it, so a strict decoder failed `Recover` and
  `StateAt` on histories that recovered fine on main. The data of a fire whose replay
  will be refused is never read: replay now re-fires the recorded event plainly and
  meets the same refusal.
- **A timer transition starts and stops services and actors.** `Tick` handed a fired
  timer transition's effects only to the scheduler, so a timer that left a state left
  its service in flight and its actor running, and one that entered a state started no
  service and spawned no actor. A service left in flight could then settle after a
  checkpoint that no longer held it, journaling a settle replay couldn't apply, so every
  `Recover` failed with "no in-flight service to settle"; and a parked result the timer
  discarded made `RunService` run the `ServiceFn` again. Now `Tick` hands every fired
  transition's effects to the service runner, in fire order, and then to the actor
  system, as a `Fire` that produced them all does, live and on replay, so a parent Fire
  an actor spawned for one timer drives sees the services every timer of the tick
  started, and stops one it leaves rather than leave it in flight: a timer that leaves a
  state stops its service,
  discarding a parked result, and its actor, and one that enters a state starts its
  service and spawns its actor. The tick's Record journals the parent Fires an actor it
  spawned drove, replayed after its timers, and a parent Fire a context's ending refused
  fails the Handle and records nothing, as for `Fire`. Only such a parent Fire fails it
  once its timers have fired: a message to an actor that the actor refused because the
  tick's `ctx` ended is lost, as actor deliveries are across `Recover`, and the tick
  records. Replay does this for a tick of
  journal format 2 or later; an older version's tick replays as it ran, with its
  services left in flight. This is the Tick-driver fix #236 tracked. The services and
  actors a timer starts run under the tick's step context, as a `Fire`'s do, so an
  actor's behavior or a parent Fire's middleware that calls back into the same Handle
  gets `ErrReentrantStep` at once rather than deadlock on the step lock the `Tick` holds.
- **A parked settle holds the decoder to the result's own type on the Handle that
  parked it.** The live settle compares the decoder's type with the `ServiceFn`'s, but
  the parked settle compared only their names, so a decoder that returned another type of
  the same name and package, such as another function-local type, was refused live, and
  its result parked, then accepted by the next `RunService` on the same Handle. That
  `RunService` now refuses it too. After a `Recover` only the recorded name is left, so a
  result of a function-local type is told from another of the same name only until then.
- **A checkpoint without `WithServiceRegistry` keeps the services' parked and settled
  results.** A Handle recovered without a service registry restored them from its
  checkpoint but wrote its next checkpoint without them, so a later `Recover` with the
  registry found the service in flight with no parked result, or not settled, and
  `RunService` ran its `ServiceFn` again. A checkpoint now keeps them with or without a
  registry. `Recover` without a registry still refuses a journal tail that holds a
  service's settle or park.
- **`Recover` and `StateAt` fail when a Store loses `Record.Format`.** The Start baseline
  and every checkpoint record the journal format too, and a Record after one with a lower
  format fails replay, where it used to replay as an older journal's and silently skip
  the timers and services an actor-driven Fire armed.
- **A step that touches no actor doesn't recompute the actor sets.** Each append rebuilt
  the declared actors from every active state; it now reuses the last sets while the
  configuration, the running actors and the step's spawns are unchanged.
- **A running actor whose respawn fails isn't recorded as unstarted.** A failed `Recover`
  respawn with no onError to catch it made the next `Recover` spawn the actor as new, so
  its start message applied twice. It now stays out of both sets and respawns quietly.
- **A chained timer's deadline is the one the scheduler armed it at.** A `Tick` recorded
  the deadline of a timer its fired transition chained from the tick's last clock read,
  which is later than the read the scheduler armed it at. With a real clock, a checkpoint
  persisted the later deadline, so after `Recover` the timer fired late, and the drift
  grew along an `after` chain. `Tick` and its replay now take each chained timer's
  deadline from the scheduler, with `state`'s new `Scheduler.Due`, so a fired
  transition that reads the clock itself doesn't move it.
- **A failed checkpoint no longer makes the next step conflict.** `Tick`, `RunService`
  and `DeliverToActor` now advance the next step as soon as the append lands.
- **A deferred checkpoint survives an unrelated caller's cancel.** A checkpoint that
  waited for an earlier step's effects to dispatch, and was canceled by the context of
  the caller whose step finished last, isn't reported to that caller, since its own
  step succeeded, and the next step writes it; a failure of that retry is returned to
  the step that tried it. A retry the Store refuses as not advancing means the first
  write landed, and counts as written. Any other checkpoint failure is returned, and
  after that only the next step the policy makes due tries again.
- **`WithCheckpointEvery` now bounds the tail of a timer-driven instance.** A `Tick` that
  fires timers takes several step ordinals, so it could skip the interval forever and the
  tail grew without limit. A checkpoint now lands on the first step that reaches or passes
  a multiple of n. Such an instance now compacts, so on a Store without `HistoryStore`,
  `StateAt` can't reach the steps before its latest checkpoint: it returns the
  checkpoint's later state with a nil error. With an empty tail, any step after
  `BaselineStep` returns `ErrStepOutOfRange`.
- **Timers survive recovery.** `Start` now arms the initial state's timers, which it never
  did, so a new instance starting in a timed state fires a timer it didn't before. It
  carries them in the baseline; an instance started earlier keeps its initial timer
  unarmed. It arms them even when the initial entry failed, as it already starts that
  state's services and actors. Recovery re-arms checkpointed timers before the tail
  replays, so one fired in the tail isn't missed. `StateAt` re-arms baseline timers too,
  so its result changes when one fires in the window, and it fails if a timer's event won't decode with
  the options passed; `transport`'s time-travel view passes none, so it fails there for a
  machine whose timer events need a custom codec.
- **A replayed tick must fire what it recorded.** `Recover` and `StateAt` now fail when a
  tick of journal format 3 or later fires a different number of timers on replay than
  its Record says, rather than replaying the following steps in another state. An older
  Record isn't checked: an older version's recovery re-armed a checkpoint's timers after
  the tail, so a journal it continued can record a timer the tail had fired or canceled
  firing again. A canceled one it revived usually fired into a refusal, and replays to
  the same state. If the state it was in then takes the timer's event, or the timer
  fired twice, replay diverges from that run with no error, as that version's own replay
  did.
- **A tick that fires nothing records nothing.** It used to append a Record every time,
  so a timer loop grew the journal while a timer was pending. An idle `Tick` doesn't touch
  the Store, so it can't report `ErrFenced` or a Store failure: a stale owner finds out on
  its next real step. An idle tick also takes no step number and doesn't count toward
  `WithCheckpointEvery`. Replay reads an older journal's idle tick Record as nothing fired.
  A recorded reading no replayed step consumed is no longer returned to the first timer
  armed after `Recover`. An older journal whose settle put its clock read in the next
  Record can still arm a replayed timer at the wrong instant (#262).
- **Effects reach the handler from `Start`, `Tick` and `RunService`.** They were only
  dispatched from `Fire`. `Start` applies the initial entry's effects after encoding the
  baseline and before writing it, and only if the entry succeeded. Those effects are
  at-least-once: a handler failure, a failed baseline write or overlapping `Start` calls
  re-apply them, so key any dedupe on `EffectInstance` plus the effect id. Effects from a
  parent transition an actor drives, including during `Fire`, are still not dispatched.
  `Recover` re-dispatches what replaying a step produces, as it did for a `Fire`: for a
  `Tick` or service step, only in a Record of format 2 or later, so it doesn't send
  effects from an older version's `Tick` and service steps, which never dispatched
  them. It goes by the Record's format, not its `Effects` envelopes, so a Store that
  doesn't keep `Record.Effects` loses no effect a crash left unsent. As for a `Fire`'s,
  it loads the Store's dispatched set once for each Record with effects to send.
- **A Tick, RunService or DeliverToActor whose context ended partway isn't journaled.** A canceled `RunService`, `Tick`
  or `DeliverToActor` used to record a result the live instance never applied, which
  recovery then committed, or for an actor, failed on. Each now returns `ErrHandleFailed`
  wrapping the error and records nothing. One rule covers them: a step records nothing
  once its context ended by the end of the step, or a Fire it drove was refused with a
  context's error, which catches a context middleware derived from the caller's. A
  guard binding, action or middleware of that Fire that returns its own context error, such as
  an HTTP client's timeout, counts as a context ending too. A service function's error
  doesn't: a service that returns one settles through its onError, and the step
  journals.
  A Fire refused for another reason, such as a failing guard, is still recorded, and
  replay now meets the same refusal instead of failing Recover on it. After `Recover`
  the service stays in flight and must tolerate running again, the timer is re-armed, an
  `InvokeActor` actor restarts from its initial state, and a `Spawn` actor doesn't
  return. `Recover` and `StateAt` now fail on a context that ends before the journal is
  replayed, rather than returning state short of the journal. A context that ends once
  `Recover` has spawned its actors, with no parent Fire refused, doesn't fail it, as for
  `Start`, since their behaviors already ran. A `DeliverToActor` whose context ended by
  the end of the delivery records nothing, even when it drove no parent Fire: the
  ending may have made the kernel refuse the actor's own Fire, losing the event.
- **`Fire` follows the same rule for the actors it spawns.** When an actor a Fire's
  state spawned failed to start and a context's ending refused its onError, the Fire was
  recorded, and `Recover` then applied the onError live never applied. Now `Fire` returns
  `ErrHandleFailed` and records nothing, though its event applied: fire it again on the
  recovered Handle. Only a parent Fire a context refused fails it: a Fire that drove none
  still records, even when its context ends once the kernel has applied the event. A
  message to an actor, or an actor's start, that the actor refused because the context
  ended is lost, as actor deliveries are across `Recover`: failing the step would have
  the retry run the actors' behaviors, and their side effects, again.
- **A parent's `forwardTo` forwards its event.** A `forwardTo` on a transition a `Fire`
  or a `Tick`'s timer drove forwarded nothing, as the actor system was handed the
  effects without the event; this was already so on main for `Fire`. Now `Fire`
  forwards its event, and `Tick` each timer's event, rebuilt with the Runner's event
  codec. As for any actor delivery, the forwarded event isn't replayed: `Recover`
  starts the actor fresh. A `forwardTo` on a service settle's transition forwards
  nothing. One on a transition an actor's message to the parent drove still hands the
  child a nil event: the actor system absorbs that Fire's effects without its event
  (#260). `Tick` decodes a
  timer's event only for a `forwardTo` an actor system can carry. When the codec can't
  decode it, `Tick` forwards nothing and returns the codec's error with the timers'
  results. The tick is still recorded and its effects dispatched, and the Handle carries
  on, as when an actor can't take a message: failing it would only have `Recover` fire
  the timers again and meet the same error.
- **A step spawns no actor for a state it has already left.** When an actor a step
  spawned sent the parent a message that left another state the step had entered, such
  as a parallel region's, that state's actor still spawned after, and ran for a state
  that wasn't active, where `Recover` never spawned it. Now the step skips that spawn,
  for one `Fire` and for timers that fire in one `Tick`. `Start` and `Recover` skip it
  too, for an actor that starts when they do and sends such a message. When `Recover`
  respawns the actors that were running and one fails with an onError that leaves
  another of their states, it stops that state's actor. A `Tick` also skips the spawn
  of a state that a later timer of the same tick leaves.
- **An actor's output replays with the Fire that carried it.** When one delivery drove
  several parent Fires, such as an onDone entering a state whose actor then failed to
  start, the output was recorded with the last Fire, so replay gave it to the wrong
  transition. It's recorded with the settling Fire, which `state`'s new
  `ActorSystem.WithParentFireObserver` identifies.
- **`Recover` doesn't spawn an actor the live run had ended.** It spawned every actor
  the recovered state declared, so an actor that had settled or been stopped while its
  parent stayed in that state ran again: a settle the parent refused, one that applied
  without leaving the state, or an explicit stop. Each step now records the declared
  actors that ran and ended, in the new `Record.EndedActors`, and a checkpoint keeps the
  set, so `Recover` spawns the declared actors that aren't in it. An actor whose spawn
  failed with no onError declared never ran, so `Recover` tries it again, as before,
  and so does one whose onError a context's ending refused, since the step that drove
  it records nothing; one whose onError applied counts as ended, since the journal
  holds that onError, and, from the refused-onError fix below, so does one whose
  onError was refused for another reason replay meets again. A journal from before this
  records no set, and `Recover` spawns every declared actor, as before.
- **A failed spawn's onError, and a settle an absorb drove, are journaled.** When an
  actor a `Fire`, `RunService`, `Start` or `Recover` spawned couldn't start and its
  onError applied, nothing recorded the onError, so `Recover` either applied it again
  by retrying the spawn, or, once the spawn worked, never applied it. Likewise a settle
  a Fire's effects drove, such as one from a `SendTo` to a running actor, wasn't
  recorded, so `Recover` lost it. These are now recorded with their step, or, for
  `Start`'s and `Recover`'s spawns, with the step after, and replay re-fires each where
  it ran. An actor output that has no JSON form now fails the Handle here too, as it
  does for a delivery.
- **A spawn whose onError was refused deterministically isn't retried.** A failed
  spawn counted as handled only when its onError Fire applied, so one whose onError
  was refused for a reason other than a context ending — a guard returning false —
  landed in `UnstartedActors`, and every `Recover` spawned it again: the behavior,
  and any side effect it ran, re-executed each time, and each recovery journaled
  another refused onError. Such a refusal now counts as handled — the journal
  already records it, and replay meets it again — so the actor counts as ended and
  `Recover` leaves it alone. A spawn whose onError a context's ending refused still
  retries, since the step that drove it records nothing, as does one with no onError
  declared, as before: an invoked actor with no onError escalates rather than firing
  (see the Changed entry on declared-outcome routing), so it needs no refusal to tell
  it apart. A declared onError the parent has no
  transition for counts as caught the same way, since the journal holds that refusal
  too (see the Changed entry on a declared onError the parent has no transition for);
  a wildcard or a transition that takes the declared event counts as caught. A host
  refusal worded like the kernel's counts as handled.
- **A message an actor sends its parent as it spawns applies once.** A `Fire`,
  `RunService`, `Start` or `Recover` didn't journal it, and `Recover` spawned the actor
  again to send it again: it landed after the steps that followed it live, or never, if
  it had ended the actor. A delivery did journal it, for an actor its onDone or onError
  spawned, so `Recover` applied it twice. Every step now journals every parent Fire it
  drove, and `Start`'s and `Recover`'s go with the step after, so replay re-fires each
  where it ran. `Recover` spawns an actor that was running with `state`'s new
  `ActorSystem.AbsorbRespawn`, which keeps such messages from the parent, and the onDone
  or onError of a nested actor its start spawns, which the journal holds too. An actor whose
  spawn failed with no onError never ran, so its messages are new: they reach the parent
  and are journaled with the next step. A journal from before this records no unstarted
  actors, and `Recover` spawns every actor as new, as before.
- **A state an actor's onDone, onError or message enters runs its timers and services.**
  The actor system armed only that state's actors, so its service wasn't in flight, and
  `RunService` reported none, and its timer never fired; a checkpoint then recorded the
  service as settled, so `Recover` didn't start it either. Such a Fire now arms them,
  live, at `Start` and `Recover`, and on replay, as a host `Fire` does. Replay arms them
  only for a Record this version wrote, which records its `Format`: an older version
  took no clock read for them, and its Records replay as they did. A service's
  settle re-arms its state's timers on replay too, and `DeliverToActor` and `RunService`
  now journal the clock reads their step took, so a checkpoint on that step can't leave
  a read for the next to replay. `Recover` re-arms a checkpoint's timers before it
  spawns the running actors, so a Fire one of theirs drives can cancel one. A `Tick`
  drops from the timers a checkpoint records exactly the ones it fired, live and on
  replay: one that came due between its clock reads, and a chained one it armed and
  fired, used to stay, so a `Recover` from a later checkpoint fired it again.
- **A delivery journals each parent Fire under the actor that drove it,** where it used to
  record every one under the actor delivered to. It no longer copies the instance's
  history twice per delivery to do it.
- **`Recover` doesn't start a service that settled while its state stayed active.** A
  checkpoint taken after such a settle, on a state that stayed put, left the service in flight again on recovery, so
  `RunService` ran it a second time. A checkpoint now records the declared services that
  settled while their state stayed active, and `Recover` doesn't start them. One that
  never settled, such as one whose state a `Tick` entered or re-entered (a `Tick`
  starts no service), isn't recorded, so `Recover` starts it, as before. A checkpoint
  from before this records none, and `Recover` starts every declared service.
- **A parent Fire that middleware denied replays.** Denied before the kernel saw it, it
  is recorded as refused, and replay meets the same refusal instead of failing `Recover`.
- **A panic during a step fails the Handle.** A panic in host code under the step lock,
  such as an actor behavior a Fire's absorb started, left the Handle healthy but ahead of
  its journal, so the next step recorded on top of state the journal never held and
  `Recover` failed. The Handle now fails first, and the panic goes on to the caller.
- **The next step survives a checkpoint that compacts tick barriers.** A checkpoint
  now records the step that follows it, in a `nextStep` field of its envelope. Recovery
  used the Trace count, which runs low past a tick barrier, so the next Fire could reuse a
  recorded step, and high past a multi-Trace actor delivery, which skipped ordinals. A
  checkpoint written before this change can still reuse a step: a different record fails
  with `ErrStepConflict`, and an identical one is acknowledged without a new Record.
- **`WithEventData` survives recovery.** `Handle.Fire` records the payload in the new
  `Record.EventData` and `Record.EventDataError`, and `Recover` and `StateAt` supply it
  on replay. This needs `state.FireEventData` (and the observer above needs
  `state.ActorSystem.WithParentFireObserver`), so `durable` requires `state` v1.1.0 or
  later, and its `require` must move there before a `durable` tag.
- **Recording-clock buffer race.** Closing a step's `Record` (draining the
  recording clock) and the clock-read index reads used to mirror timer deadlines
  now take the recording clock's mutex, so they are safe against a `Now()` the
  scheduler reads from a host's timer goroutine — the concurrency the recording
  clock's documentation promises.
- **FileStore directory durability.** Atomic checkpoint writes now fsync the
  parent directory after the rename, so the rename itself survives a crash and the
  documented crash-durability holds, not only the file's bytes. The directory sync
  is split by build tag (`filestore_dirsync_other.go` for POSIX, a no-op
  `filestore_dirsync_windows.go` for Windows) because Windows does not permit
  opening a directory handle for sync — the file rename plus the file's own fsync
  are sufficient for Windows crash durability.
- **Actor replay error.** A recorded actor done-data payload that fails to decode
  is now surfaced as a replay error instead of being silently dropped, so a
  corrupt journal fails loudly rather than re-firing the parent with nil data.

### Removed

- **`WithRetainTail`.** The per-checkpoint option was inert: time-travel retention
  is a store-level capability (`NewMemStore` `WithHistory`, the `HistoryStore`
  seam), so the option changed nothing. The `CheckpointOption` seam itself is
  retained for additive per-checkpoint policy.

## [0.1.0]

The first release of the host-side durable-execution runtime for the
`crucible/state` kernel. The runtime is additive over the kernel: it consumes
the already-reserved `Snapshot.Journal`, `EffectEnvelope.EffectID`, and
injectable `Clock` / `ServiceRunner` / `ActorSystem` seams without changing the
kernel, which stays pure and stdlib-only.

### Added

- **Durable runtime.** `Runner` wraps a `state.Machine` and a `Store`. `Start`
  creates a fresh instance (persisting a baseline checkpoint); `Runner.Fire`
  drives an instance statelessly (load, replay, fire, re-record per call);
  `Handle.Fire` drives a held instance directly for hot paths. Every step is
  write-ahead appended before it is acknowledged.
- **Recovery.** `Recover` reconstructs an instance purely from the `Store`
  (loading the latest checkpoint and replaying the recorded tail through the pure
  transition function) and returns a `Handle` that continues recording.
- **Three nondeterministic seams.** A recording clock (`WithRunnerClock`)
  journals every `Now()` reading so timers fire at the same recorded instants on
  recovery, wall-clock-independent, with armed deadlines surviving checkpoint
  compaction; invoked services (`WithServiceRegistry`, `Handle.RunService`) run
  once and replay their recorded result; child-machine actors
  (`WithActorPalette`, `Handle.DeliverToActor`) run once and replay the recorded
  parent transition.
- **Exactly-once effect dispatch.** Domain effects routed through the kernel are
  applied through a caller-supplied `EffectHandler` (`WithEffectHandler`) exactly
  once over the instance's lifetime, deduplicated by a deterministic `EffectID`
  through the `Store`'s dispatch set.
- **Stores.** The `Store` interface plus two stdlib-only reference
  implementations: `MemStore` (in-memory, thread-safe, `WithHistory` for full
  record retention) and `FileStore` (on-disk, append-only journal with atomic
  checkpoints and crash-safe write-temp-plus-rename). Persistent database
  backends implement `Store` out of tree.
- **Time-travel reader.** `StateAt` reconstructs an instance's state as of any
  recorded step, read-only, running no service, actor, clock, or effect. Backed
  by the `HistoryStore` seam, falling back to `Load` otherwise.
- **Tuning options.** `WithCheckpointEvery` to bound recovery replay,
  `WithEventCodec` for event serialization, and a per-append idempotency key
  (`WithIdempotencyKey`).

[0.1.0]: https://github.com/stablekernel/crucible/releases/tag/durable/v0.1.0
