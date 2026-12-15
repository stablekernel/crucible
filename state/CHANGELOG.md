# Changelog

All notable changes to `crucible/state` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this module adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
A machine definition is treated as a schema: see the
[Evolution Guide](https://stablekernel.github.io/crucible/analysis/evolution/) for what
counts as an additive (minor) versus breaking (major) change. Use the
`state/evolution` package to classify a machine change and decide the bump.

## [Unreleased]

### Added

- **`SpawnActor.HasDone` / `HasError`, and `Invocation.HasOnDone` / `HasOnError`,**
  say whether a spawn's outcome events were declared (`WithInvokeOnDone` /
  `WithInvokeOnError`, `WithSpawnOnDone` / `WithSpawnOnError`), so a host routes an
  invoked actor's completion only through outcomes its invoke declared, rather than
  reading the zero event an unset outcome leaves as a routed one (see the Changed
  entry on declared-outcome routing). The invocation fields are additive `omitempty`
  wire fields, appended to the frozen shape; a serialized machine from before them
  decodes them as unset. It's additive, within v1.1.0.
- **`ErrNoTransition`** matches, with `errors.Is`, the `*InvalidTransitionError` a `Fire`
  returns when the active configuration declares no transition for the event, and no
  host-built error with the same `Reason`. It's additive, within v1.1.0.
- **`ActorSystem.WithParentFireObserver`** calls a function with each parent Fire the
  system drives (a `ParentFire`: its result, refused ones included, the actor it came
  from, whether it settled that actor, with its output or error, and whether it routed
  the onError of a spawn that couldn't start), so a host that records a delivery or spawn
  can tell a parent transition refused because its context ended from one that applied,
  and which Fire carried the actor's output. It's additive, within v1.1.0.
- **`Scheduler.Due`** reports when a pending timer is due, so a host that keeps its own
  record of armed timers' deadlines, as `durable` does for a checkpoint, reads the one
  the scheduler holds rather than working it out from a clock read of its own. It's
  additive, within v1.1.0.
- **`ActorSystem.AbsorbRespawn`** is `Absorb` for actors a host spawns again after
  rebuilding the parent from a record that already holds every parent Fire their
  earlier start drove: an actor it spawns starts as under `Absorb`, but its start
  doesn't reach the parent, neither a message sent to the parent nor the onDone or
  onError of a nested actor it spawns. The onError of a respawn that can't start, and
  the onDone or onError of a respawned actor that settles as the others start, still
  fire the parent, since that actor was running. A nested actor's failure with no
  onError doesn't escalate again, since its start already escalated it; a respawned
  actor's own failure with no onError does. The durable runner's `Recover` uses it for
  the actors that were running. It's additive, within v1.1.0.
- **`ServiceRunner.WithResultTransform`** rewrites every service outcome before it
  settles, whether `Tick`, `SettleDone` or `SettleError` settles it, so a host that records
  outcomes can give the live run and a replay the same value. The transform takes the
  invocation's onDone event for an incoming result and its onError event for an incoming
  error: `func(event E, result any, err error) (out any, outErr error, abort error)`.
  It runs before any event fires and before the service is dropped. A non-nil `abort`
  stops the settle: no event fires, the service stays in flight, `SettleDone` and
  `SettleError` return false with `abort` in `FireResult.Err`, and `Tick` returns that
  `FireResult` as its one element. An unbound service still settles through onError: a
  transform that returns no error for its `UnboundRefError` doesn't make it succeed.
- **`ActorSystem.WithSettleTransform`** is the actor seam's new counterpart: it rewrites
  every routed actor outcome before it settles, whether a delivery, a panic the actor raised
  while stepping, or `SettleError` settles it, so a host that records outcomes can give
  the live run and a replay the same value. The transform takes the event that will
  carry the outcome, the invocation's onDone for an output and its onError for an
  error: `func(event E, output any, err error) (out any, outErr error, abort error)`.
  It runs before any event fires and before the actor is marked done, and only when
  the settle routes a completion — the actor succeeded and its invocation wired an
  `onDone`, or failed and wired an `onError`. A settle that routes nothing runs no
  transform and can abort nothing, firing nothing: a host
  journaling outcomes records no entry for it, and `LastOutput` and `LastError`
  report the raw outcome. A non-nil `abort`
  stops the settle: no event fires, the actor stays running, the settle reports the
  abort as `ServiceRunner.WithResultTransform`'s does, and the system's `Tick` returns
  that `FireResult` as one element of its slice. An actor stopped or settled while the
  transform ran reports no abort, as a stale settle does. This is new API, additive
  within v1.1.0.
  An abort from a settle that a delivery drives isn't reported to
  `Deliver`'s caller: the actor stays running, and the abort reaches no return
  value. It's reported to the new `WithSettleAbortObserver` on every path that
  drives the settle; the durable Runner's `Handle` wires one. The actor a delivery
  or `Tick` later finds still running with its machine already final — the settle
  the transform aborted was its completion — isn't stepped: the delivery retries
  the settle (see the Fixed entry on the settle retry).
- **`ActorSystem.WithSettleAbortObserver`** calls a function once for every settle
  that aborts — every path that drives one: a delivery, `Deliver` and the
  `sendTo` / `sendParent` / `respond` / `forwardTo` sugar through it, a `Tick` the
  host drives, and `SettleError` — with a `SettleAbort`: the actor's id, the event
  the settle would have carried the outcome through (the invocation's `onDone` for
  an output, its `onError` for an error), and the abort itself, as given. It's the
  one channel an abort a delivery drives reaches: `Deliver` returns only whether it
  found the actor running, and the mailbox it drained is left empty, so the abort is
  in no return value a later call can recover. A settle whose actor was stopped,
  settled, or respawned under the same id while its transform ran reports no abort,
  as a stale settle does. It's additive, within v1.1.0.
- **`FireEventData`** reports the payload a `WithEventData` option carries, so a host
  that records a Fire can persist it. It's additive, so the next release is v1.1.0.
- **Callbacks get the step's context.** `GuardCtx`, `ActionCtx` and `AssignCtx` have a new
  `Ctx` field: the context the `Fire` was given, so a callback can pass it to any call it
  makes back into the host driving the instance. Outside a `Fire`, such as during
  `PlanPath`, it's `context.Background()`, never nil. Callbacks see the context as
  the middleware chain passes it down. The in-process bindings pass their `EvalGuard`,
  `EvalAction` and `EvalAssign` context through. Don't branch on the context: a
  replay runs the same callbacks under a different one.
- **`WithContext`** sets the context `Cast` gives the guards, actions and reducers that
  settle the initial state: its values, without its cancellation or deadline, since
  `Cast` settles to completion.
- **`ActorSystem.RegisterContext`** registers a `ContextActorBehavior`, an actor factory
  that gets the context of the step spawning or restoring the actor, so it can `Cast`
  its child `WithContext`. A child's own callbacks already get the context its
  delivery carries.

### Changed

- **A `forwardTo` on a parent Fire an actor drives forwards the driving event.** This
  is a behavior change. A parent transition that runs `forwardTo(child)` forwarded
  the event that drove it only when the host drove the parent Fire itself; one an
  actor drove — a message the actor sent the parent (from a delivery or its start),
  its own settle's `onDone` / `onError`, or a failed spawn's declared `onError` —
  ran inside the actor system, which absorbed the Fire's effects with no event, so
  the child got nil. Those Fires now absorb through `AbsorbFor` with the event that
  drove them, so the child gets it verbatim (#260). A service settle's transition is
  the host's to forward: a host combining a `ServiceRunner` with an actor system
  absorbs the settle's effects with `AbsorbFor`, giving the event its
  `WithResultTransform` function received (the durable runner does).
- **`StartEffects` includes a compound state's services and actors.** This is a
  behavior change. It covered the active leaves only, so a service or actor declared
  on a compound state started when a `Fire` entered that state — the kernel's entry
  path emits every entered state's invokes — but not when `Start` cast into it or a
  host resumed in it, and a durable instance that started in, or recovered into, a
  compound state ran without that state's services and actors. It now reports every
  state the active configuration makes active, each leaf and its compound and
  parallel ancestors, in entry order. `ResumeEffects` stays leaves-only: a snapshot
  can't say which of a compound state's invokes had already settled into one of its
  children, so a host that re-arms from `StartEffects` alone after a `Restore` may run
  one again — the durable runner records which settled and skips them (#249).
- Requires Go 1.27.5.
- **One settle owns an actor at a time.** Two concurrent settles on one actor —
  through the exported API, since a host driving the system and the parent from one
  goroutine can't produce them — both ran their `WithSettleTransform` functions
  against the same outcome, and the loser could report an abort for an actor the
  winner went on to settle, or clear the winner's recorded outcome between its
  transform and its journaling. A settle that finds the actor already settled, or
  owned by a settle still in flight — another goroutine's, or the transform's own
  reentrant call — now returns the zero result and false, firing nothing and running
  no transform; a `Tick` whose step produced the actor's completion waits the owner
  out, since the completion is the actor's own and must settle, and a delivery whose
  actor is owned leaves its envelope queued for a later `Tick`. `SettleError` on an
  already-settled, not-stopped actor is refused the same way — where it re-settled
  the actor through onError on main, moving the parent again — whether or not a
  transform is set, and a failure whose settle the transform rewrote into a success
  nothing routes (an invocation with an `onError` but no `onDone`) escalates the
  ORIGINAL error, as the failure does with no transform: a transform may rewrite the
  outcome, not erase the failure. A settle a host's respawn replay drops
  (`AbsorbRespawn`) now decides the drop before the transform runs, so an outcome
  that differs on the respawn — one that won't encode, say — can't abort a settle
  that is thrown away whole.
- **An invoked actor routes only the outcomes its invocation declared.** An
  `InvokeActor` with no `WithInvokeOnDone` fired the zero event on the child's
  success — which the parent refused as having no transition, but not before a host's
  settle transform and event-data decoder were consulted for the zero event — and one
  with no `WithInvokeOnError` fired it on failure the same way. A completion whose
  outcome event wasn't declared now routes nothing: a success settles as the
  fire-and-forget no-op a dynamic spawn's always was, and a failure escalates to the
  parent as a dynamic spawn's does, so a parent that declares a transition on the zero
  event never sees one from an unset outcome. `SpawnActor` carries `HasDone` /
  `HasError`, set from the invoke or spawn options, and the invocation IR records
  `HasOnDone` / `HasOnError` (additive, `omitempty` wire fields), so a host routes on
  what was declared rather than on the zero event an unset outcome leaves — which a
  spawn that declared the zero event itself still routes, as it always did. A
  serialized machine from before the flags exists decodes them as unset, but a
  load back-fills each flag for an outcome event that is present and non-zero — an
  older producer set the event only when it declared it — so a reloaded definition
  keeps the outcomes it declared (an unset outcome still decodes as unset: the zero
  event back-fills nothing), and a `SpawnActor` effect payload from an older
  producer back-fills its `HasDone` / `HasError` the same way. `Spawn`-action
  effects always carried the distinction, since an omitted option leaves the param
  absent.
- **A guard registered with `BindGuard` gets the Fire's context** in `EvalGuard`, where it
  used to get a background one. An error it returns after that context ended no longer
  counts as a false verdict: the Fire fails with the context's error at once. Before,
  another transition could be chosen and its actions and reducers run under the ended
  context, until the next cancellation check rolled the Fire back. The Fire's error
  names the guard and wraps the binding's own error, on event-driven and eventless
  transitions alike. A Fire whose context ended while its eventless
  transitions' guards ran now fails, whether or not one was chosen, where it could
  succeed before.

### Fixed

- **A spawn's int-enum or named-string outcome routes after a JSON round trip of its
  effect envelope.** `SpawnActor.OnDone` and `OnError` are type-erased, so decoding a
  journaled envelope left a number event as a `float64` and a named-string event as a
  plain `string`, neither the parent's event type. The `ActorSystem` dropped them: a
  spawn that couldn't start escalated instead of routing its declared onError, and a
  child's success settled as the fire-and-forget no-op instead of routing its onDone.
  When the type check fails, the system now decodes a decoded scalar (a number, string
  or bool) into the parent's event type, as `RestoreActors` does for its snapshot. The
  decode is strict: a value the event type can't hold, a number of 2^53 or more that
  may have been rounded, a composite, or a value of any other type still routes nothing.
  The system can't tell a decoded scalar from an in-process one, so a live spawn whose
  outcome is a plain string, number or bool that decodes into the event type (for
  example `WithSpawnOnError("childErr")` on a named-string parent) now routes it
  rather than escalating. (#281)
- **The same holds for a decoded service, timer or actor message.** After a JSON round
  trip of its envelope, a `StartService`, `ScheduleAfter`, `SendTo` or `SendParent`
  carrying an int-enum or named-string event was skipped with no error: the service
  never settled, the timer never fired, and the message was never delivered. The
  `ServiceRunner`, `Scheduler` and `ActorSystem` now decode the event by the rules
  above. As there, a live effect whose event is a plain string, number or bool that
  decodes into the receiving machine's event type now counts as one too, such as a
  string-event parent's `SendTo` to a child on a named-string type. A child with no
  transition for such an event still ignores it rather than failing. (#300)
- **`AbsorbRespawn` quiets only the actors it spawns.** Its quiet was one flag for the
  whole system, so a message another goroutine's delivery sent the parent while it ran
  was dropped. The quiet now rides the call chain that spawns each actor, and ends when
  `AbsorbRespawn` returns.
- **A delivery to an actor whose machine is already final retries the settle.** A
  delivery or `Tick` to a running actor whose machine had already reached its final
  state — an actor a settle's transform aborted left it that way — stepped the machine
  anyway, firing the delivered event into the final state, which failed as "state is
  final" and settled the actor as a FAILURE through onError (or escalated it): the
  actor's completed outcome was misrouted as a crash. It now retries settling the
  final outcome instead, through the same ownership path as any settle: the transform
  runs again, an abort is reported again to the `WithSettleAbortObserver`, and once
  the transform stops aborting a later delivery or `Tick` lands the good output
  through onDone. Nothing is misrouted through onError. The retry runs with an empty
  mailbox too, so a bare `Tick` of the actor settles an outcome a delivery's abort
  left unsettled. The durable runner is unaffected: the retry drives the same settle
  a delivery always did, so its journal records the same entries, and its replay
  never delivers to an actor.
- **A `ServiceRunner` settle can't settle a later activation of its service.** A
  `SettleDone` or `SettleError` whose result transform was running, or a `Tick` whose
  `ServiceFn` was running, while the service was stopped and armed again under the same
  invoke id, settled the new activation with the old outcome. It now returns false, or
  an empty slice from `Tick`, as for an id not in flight, fires nothing, and leaves the
  new activation in flight. That holds when the transform aborts too: a stale abort
  returns no `Err`, since the activation it ran for is gone, where it used to return the
  abort as if the service were still in flight. A `Tick` that returns a `FireResult` has
  fired its event, or been aborted with the service still in flight, whatever that
  `FireResult` holds.

- **`FakeClock.After`** now fires only once `Advance` moves the clock to or past
  its deadline, sending the deadline as before. It used to fire at once, so a
  test that selected on it saw every timeout elapse with no advance. A test that
  received from it without calling `Advance` now blocks: advance the clock to
  the deadline first. `After(d)` with `d` of zero or less still fires at once
  with the current instant, as `time.After` does; a negative `d` used to send an
  instant in the past.

## [1.0.0] — 2026-06-13

The first stable release. It freezes the data model, the serialized IR, the
context model, the effect envelope, and the emission-ordering contract: from
1.0.0 onward, new capabilities arrive as additive packages, modules, and options
rather than breaking changes. The parallel-region commit path matches the
documented semantics, the serialized IR round-trips losslessly, and the public
surface is locked. The `analysis`, `evolution`, `conformance`, and `verify`
subpackages ship as advisory and are not part of the frozen contract.

### Added

- `ForgeFor[C]` convenience constructor: the string-state, string-event form of
  `Forge`, inferring only the context type `C`. It forwards to
  `Forge[string, string, C]` and is behaviorally identical, so string-keyed machines
  no longer spell the redundant `Forge[string, string, C]`. Reach for `Forge[S, E, C]`
  directly when the state or event identifiers are typed (for example enum) values.
- Typed errors `ActionPanicError`, `RegionEscapeError`, `HistoryCrossRegionError`,
  and `NonQuiescentActorError`; `Quench` now rejects a region-escaping transition
  target and a cross-region history target at build time.
- `WithRestoreInspector` and `WithRestoreLogger` restore options to re-attach
  observability after `Restore`.
- `SchemaAny` schema kind; `Cause` field on `SnapshotError`.
- A v1.0 interface-surface freeze: `ContextView` is sealed (crucible-only) while
  `Clock`, `ContextCodec`, `Snapshotter`, and `ActorInstance` are documented as
  frozen, host-implementable interfaces grown post-v1 via optional interfaces, with
  compile-time conformance assertions.
- `analysis` finding kinds `KindUndefinedTarget` and `KindInternalError`.
- `conformance` `WithSnapshotSink` option and `AssertEffectsPayloads`.
- `verify` kind-specific `Finding` accessors (`IsReachable`, `Holds`, `Violated`,
  `Covered`).
- An advisory pointer-context determinism diagnostic surfaced through Temper/Assay.
- Palette completeness for builder UIs: `Descriptor.Category` (an optional grouping
  label such as "guards" or "side-effects"), `Descriptor.Examples` (optional example
  usages of a behavior), and `ParamSpec.Examples` (optional sample values for a single
  parameter). They are set through the new `Describe(...).Category(...)` and
  `Describe(...).Examples(...)` builder methods, and per-parameter examples ride
  `ParamSpec.Examples` via `ParamSpec`. All three are additive and `omitempty`: a
  descriptor or parameter that declares none serializes byte-identically to before.

- Versioned IR envelope. A definition's serialized form now carries an explicit
  `schemaVersion` (stamped by `ToJSON`, currently `"1.0"` via
  `CurrentSchemaVersion`), an optional machine `id` and `version`, opaque
  `input`/`output` slots, and a `meta` namespace (`map[string]any`) at the
  machine, state, transition, and ref granularity for layout, documentation,
  tags, binding descriptors, and other out-of-band annotation. `LoadFromJSON`
  preserves unknown fields on nested nodes (machine, state, transition, `Ref`,
  `GuardNode`) so a document written by a newer build round-trips losslessly
  through an older one, and rejects only a higher *major* schema version (the
  typed `*UnsupportedSchemaError`). IR encoding is deterministic (stable key order)
  so a definition hashes and diffs reproducibly.
- Closed-enum extension policy. Every IR enum that may grow (guard op, state
  kind, param type, descriptor kind, effect kind) has a documented
  unknown-variant rule: an unrecognized value is preserved verbatim on load and
  rejected only at evaluation/dispatch, never silently dropped or coerced.
- Context schema. A machine may declare a `ContextSchema` (reusing the palette
  `ParamType` vocabulary) describing its context shape; `SchemaOf[C]()` derives
  one from a Go type by reflection, and `Builder.WithContextSchema` attaches it.
  The schema type-checks Core guard expressions at authoring time and is the
  cross-stack data contract a Rich (`state/expr`) or polyglot binding evaluates
  against. It round-trips through the IR.
- Graduated guard expressions as logic-as-data. Guards are authored across three
  tiers that are all bindings of one frozen `Guard` data contract:
  - **Core.** A stdlib expression vocabulary (typed compare `eq`/`ne`/`lt`/...,
    field reference, literal, membership, and the boolean spine `And`/`Or`/`Not`
    plus `stateIn`) extending the existing `GuardNode` tree. It evaluates
    in-kernel with zero dependencies, type-checks against the `ContextSchema`,
    and stays fully transparent to analysis and visualization.
  - **Rich.** A CEL-backed tier in the opt-in `state/expr` module (see that
    module's changelog), surfaced to the kernel as an ordinary named-ref guard.
  - **Escape.** A plain Go func, always available, opaque to tooling.
  Core guards are structurally read-only (an expression cannot mutate context);
  Escape guards are read-only by contract.
- Assign reducers, the sole context-mutation site under the value-semantics
  context contract. An `AssignFn[C]` is a total pure reducer
  (`ctxView, event, params → C`) registered by `Registry.Reducer` (alias
  `Builder.Reducer`) and wired onto a transition by `Builder.Assign(name)`,
  splitting registration (the noun verb `Reducer`) from wiring (the verb `Assign`)
  to mirror Guard/When and Action/Do. The
  kernel folds the assigns declared on a transition's exit, transition, and entry
  phases (in that order, declaration order within each phase, each seeing the
  prior result), and the folded value becomes the instance's context at commit.
  An assign emits no effect and returns no error; the triggering event (or a
  service/actor result on an `onDone` transition) is in scope as `AssignCtx.Event`.
  The serializable `AssignBinding`/`AssignRequest`/`AssignResult` mirror the
  guard and action bindings so a reducer can run out-of-process in a future
  transport.
- Read-only context projection. Guards, actions, and services observe context
  through a `ContextView` (a read-only projection), keeping the write path
  exclusively in assigns. The view is the in-process seam a serialized,
  cross-stack context contract is built on.
- Snapshot version identity and journal seams. A snapshot carries a
  `CurrentSnapshotVersion`; restore applies a lenient version policy
  (accept-and-upgrade within a compatible range, reject across major, the typed
  `*SnapshotVersionError`). The trace records a structured event payload, and the
  snapshot reserves `Journal []JournalEntry` and in-flight service/mailbox slots
  for a future durable-execution/replay runtime, recorded as data, no behavior
  promised at v1.
- Actor escalation surface. An unhandled child-actor failure now escalates to the
  parent (see Changed/BREAKING below). The escalation is observable on the
  `ActorSystem` via `LastEscalation` and routable via `WithEscalationHandler`
  (the `EscalationHandler` callback receives the `*ActorEscalation`); an
  inspector also sees it.
- Typed effect envelope with a kind registry: every kernel-emitted effect now
  carries a stable, serializable `Kind()` discriminant (the new `KindedEffect`
  interface, implemented by `SpawnActor`, `StopActor`, `StartService`,
  `StopService`, `ScheduleAfter`, `CancelScheduled`, `SendTo`, `SendParent`,
  `RespondToSender`, and `ForwardEvent`), so effects can be journaled, deduped,
  rendered, and routed across a serialization boundary by kind rather than by Go
  type assertion. A new serializable `EffectEnvelope` (`kind` + `payload` +
  optional `meta`, with a reserved-but-not-yet-stable `effectId` slot) is the wire
  form; `MarshalEffect` produces it and an `EffectRegistry` (built-ins
  pre-registered, host kinds added through the `RegisterEffect` functional option
  on `NewEffectRegistry`) decodes it back to a concrete effect. Per the
  closed-enum extension policy, an unrecognized effect kind is preserved verbatim
  on load (surfaced as `UnknownEffect`) and rejected only at dispatch
  (`EffectRegistry.Dispatchable` returns the typed `*UnknownEffectKindError`), never
  silently dropped or applied. Effects remain data the host applies; the kernel
  does not execute them. The `Effect` alias stays `any`, so bare domain effects
  are unaffected.
- Registry descriptors and `Registry.Palette()`: registered guards, actions,
  services, and actor behaviors are now discoverable with metadata and a
  parameter schema, so a builder API or UI can enumerate the host's behavior and
  render a form for each ref. A new serializable `Descriptor`
  (`Kind`/`Name`/`Description`/`Params`/`Reads`/`Writes`) and `ParamSpec`
  (`Name`/`Type`/`Required`/`Description`/`Default`/`Enum`) over a minimal
  `ParamType` set (string, int, float, bool, duration, enum) JSON-serialize
  cleanly for transport. Registration gains a backward-compatible options tail,
  `reg.Guard(name, fn, state.Describe("...").Param("min", state.IntParam)...)`, and a
  new `reg.Actor(name, ...)` declares actor behaviors (which bind at the
  `ActorSystem`) in the palette; registering without a descriptor still works and
  yields a minimal descriptor with just kind and name. `Palette()` returns every
  consumer-registered entry sorted deterministically (by kind, then name);
  `Builder.Palette()` / `Machine.Palette()` surface the same set for a DSL- or
  `Provide`-built machine, and `Provide` carries descriptors over from the supplied
  registry. A separate `BuiltinPalette()` lists the language-level built-ins
  (`spawn`/`stopActor`/`sendTo`/`sendParent`/`respond`/`forwardTo`/`cancel`
  actions and the `stateIn` guard), which are intentionally excluded from
  `Palette()`. Descriptors are metadata only; they never affect binding, lint, or
  `Fire` semantics.
- End-to-end exemplar: a realistic connection-lifecycle machine
  (`Disconnected → Connecting → Backoff → Connected{ Live: Heartbeat ‖ Work } →
  Closing → Closed`) that exercises hierarchy, parallel regions, deep-history
  resume, guard combinators (`And`/`Or`/`Not`) with the `stateIn` built-in,
  eventless run-to-completion, a delayed (`after`) retry backoff, an invoked dial
  service, and a spawned worker actor. It is driven end-to-end through the wired
  host runtime (`ActorSystem` + `Scheduler`/`FakeClock` + `ServiceRunner`) in an
  e2e test (happy path, deep-history reconnect, and a snapshot/restore-mid-run
  identity check) and exposed as a runnable `Example`.
- Benchmarks: an end-to-end `BenchmarkE2E_ConnectionLifecycle` over the exemplar,
  plus micro-benchmarks for the previously-uncovered hot paths: guard-combinator
  and `stateIn` evaluation, hierarchical and deep-nested `Fire`, history
  record/restore, actor spawn + dispatch + message delivery, the `after`
  schedule + fire cycle, snapshot + restore, invoke start + settle, and
  `analysis.ShortestPaths`/`SimplePaths` over a branchy machine. All report
  allocations and join the existing benchstat gate.
- Inspection API: a live observer sink for an instance's runtime activity. An
  `Inspector` (or the `InspectorFunc` closure adapter) receives
  `InspectionEvent`s tagged by `InspectKind`: an event received, a transition taken (carrying the live `Trace`),
  a snapshot update, an actor spawned/stopped, and a message sent/delivered between
  actors. Registered with **`WithInspector`** at `Cast` for the kernel-owned
  event/transition/snapshot stream, and **`ActorSystem.WithActorInspector`** for the
  host-owned actor-lifecycle and inter-actor message stream. It is off by default:
  a nil inspector is never called, so an un-inspected instance pays nothing and
  `Fire` stays pure (the notification is an in-memory observer call gated on a
  registered inspector, never IO).
- **`WaitFor(ctx, inst, predicate, ...opts)`**: a host-side helper that drives an
  instance until a predicate over its `Snapshot` holds, or the context/`timeout`
  budget elapses. It
  checks the predicate immediately, then advances a host driver one step at a time.
  **`WithWaitScheduler`** ticks a `Scheduler` over a `FakeClock` so `after`-driven
  machines progress deterministically, or **`WithWaitStepFunc`** supplies a bespoke
  driver. Time is measured on the instance's clock (a `FakeClock` in tests), so the
  whole wait is deterministic with no real sleeping. Returns the matching snapshot,
  or the typed **`*WaitTimeoutError`** on budget exhaustion. Helpers
  **`WaitInState`** and **`WaitDone`** cover the common predicates.
- Path enumeration in `state/analysis`:
  **`ShortestPaths(m)`** returns the shortest event sequence from the initial state
  to every reachable state (the multi-target generalization of the kernel's
  `PlanPath`), and **`SimplePaths(m)`** enumerates every acyclic (simple) path to
  each state, terminating even on machines with cycles by refusing to re-enter a
  state already on the current path. Both walk the same flattened IR graph the
  reachability checks use and are guard-agnostic (a static pass cannot evaluate host
  guards, and a guard only ever prunes an edge at run time), so they report the full
  structural scenario set a conformance harness draws coverage from. Paths expose
  `Events()`, `States(initial)`, and ordered `Step`s.
- Deep persistence / snapshots: capture a running `Instance`'s full runtime state
  and restore it to resume from exactly that point. The IR's
  `ToJSON` / `LoadFromJSON` persist the machine DEFINITION; a snapshot persists the
  INSTANCE runtime state, a different thing.
  - **`Instance.Snapshot()`** returns a serializable `Snapshot[S, E, C]` capturing
    the active configuration (all active leaves + spine, parallel regions, nested),
    the recorded per-compound history (shallow and deep), the bound context `C`, the
    ordered `Fire` traces, the lifecycle `Status` (`StatusRunning` / `StatusDone`,
    derived from whether the whole configuration is final; `StatusError` plus an
    error/output is host-set), and a `Pending` inventory of the timer / service /
    actor IDs armed for the configuration. It is a pure read: it never fires,
    mutates, or consults a clock, so `Fire` stays pure.
  - **`Machine.Restore(snap, ...)`** rebuilds an `Instance` resuming at the
    snapshot's configuration, context, and history WITHOUT re-running entry actions
    (resume, not re-enter). It validates the snapshot's machine
    name and every configuration leaf, returning the typed `*SnapshotError` on a
    mismatch, unknown leaf, or empty configuration. Wire a clock with
    `WithRestoreClock`.
  - **`Instance.ResumeEffects()`** emits the re-arm effects a host absorbs after
    restore to re-establish pending children: a `ScheduleAfter` per pending `after`
    timer, a `StartService` per invoked service, and a `SpawnActor` per
    child-machine actor active in the restored configuration, routed through the
    same `Scheduler` / `ServiceRunner` / `ActorSystem` the host drives for `Fire`.
    It is the restore twin of `StartEffects` extended with delayed-timer re-arming;
    entry actions are never re-run.
  - **Context serialization.** A snapshot round-trips through JSON when `C` is
    JSON-marshalable (the default requirement, via the snapshot's own
    `MarshalJSON` / `UnmarshalJSON`). For a context that is not directly
    JSON-marshalable, supply a `ContextCodec[C]` through `WithContextCodec` and
    serialize with `MarshalSnapshot` / `UnmarshalSnapshot`.
  - **Recursive actor-tree persistence.** `ActorSystem.SnapshotActors()` captures
    every live child actor recursively (each actor's own spawned children beneath
    it) keyed by id, and `RestoreActors(ctx, snaps)` re-spawns them from the palette
    under their original ids and resumes each child in place via the `Snapshotter`
    interface (which the standard `actorAdapter` satisfies). Deferred depth: an
    actor whose `ActorInstance` does not implement `Snapshotter` is re-spawned fresh
    rather than resumed (flagged on the snapshot's `Resumed` field), and a snapshot
    is taken at a quiescent point so an undrained mailbox backlog is not persisted.
  - The `state` package stays stdlib-only; snapshot capture and restore perform no
    IO and keep `Fire` pure.

- Invoked services (`invoke`): state-scoped service invocation with `onDone` /
  `onError` routing, host-driven so `Fire` stays pure.
  - **Start/stop effects.** Entering a state that declares an `invoke` emits a
    `StartService{ID, Src, Input, OnDone, OnError, State}` effect; exiting it
    before the service completes emits a `StopService{ID}` effect
    (auto-stop-on-exit). The kernel never runs a service, never starts a goroutine,
    and performs no IO. It emits these as data alongside the transition's other
    effects, and a host runtime runs the service and feeds the result back through
    `Fire`. Invoke IDs are stable per `(machine, owning state, invoke index)` or
    set explicitly; derive one with `InvokeID`.
  - **Declarative invoke + service registry.** A state declares
    `Invocation{ID, Src, Input, OnDone, OnError}`; service implementations bind by
    name through `Registry.Service` / `Builder.Service`, parallel to guards and
    actions. An unbound service ref fails `Quench` with the typed `*UnboundRefError`
    (`Kind: "service"`), consistent with unbound guards/actions. Authored via the
    DSL `Invoke(src, ...InvokeOption)` whose outcomes are options —
    `WithInvokeOnDone` / `WithInvokeOnError` — alongside `WithInput`,
    `WithServiceParams`, and `WithInvokeID`, so completion routing is additive
    (matching `Spawn`) rather than positional.
  - **Host-driver harness.** A reusable, exported `ServiceRunner` driver consumes
    the start/stop effects, runs the bound `ServiceFn`, and re-fires each service's
    `onDone` (carrying the result) or `onError` (carrying the error) through the
    instance; `SettleDone` / `SettleError` settle a service by ID for a
    deterministic test driver with no real IO, while `Tick` resolves and executes a
    bound service for production. `LastResult` / `LastError` let an onDone/onError
    action read the routed payload, and `StartEffects` arms the services of the
    initial state entered at `Cast`.
  - **Trace & IR.** Service start/stop record microsteps; the `invoke` block (id,
    src ref + params, input, onDone/onError) round-trips losslessly through JSON.
- Actor model: child-machine actors, an actor system, mailboxes, delivery, and
  lifecycle, host-driven so `Fire` stays pure and the
  kernel stays stdlib-only.
  - **Spawn/stop effects.** Entering a state that invokes a child `Machine`
    (`InvokeActor`) emits a `SpawnActor{ID, Src, Input, OnDone, OnError, State,
    SystemID}` effect; exiting it before the child reaches its final state emits a
    `StopActor{ID}` effect (auto-stop-on-exit). A built-in `spawn` action emits a
    `SpawnActor` from a transition for dynamic, runtime-created actors, and a
    `stopActor` built-in emits a `StopActor`. The kernel never runs an actor, owns a
    mailbox, or routes a message. It emits these as data, and a host `ActorSystem`
    runs the child machine and routes its done/error back through the parent's
    `Fire`. Actor IDs are stable per `(machine, owning state, actor index)` or set
    explicitly; derive one with `ActorID`. The spawn/stop built-ins need no host
    registration, mirroring the `Cancel` built-in.
  - **Declarative actor invoke + runtime refs.** An `Invocation` gains a `Kind`
    (`ActorKindService` default vs `ActorKindMachine`) and a `SystemID`; the
    `InvokeActor(src, ...InvokeOption)` DSL (with `WithInvokeOnDone`,
    `WithInvokeOnError`, `WithInput`, `WithInvokeID`, `WithSystemID`) declares a
    child-machine actor whose `src` binds at the
    `ActorSystem` actor palette, not the service registry. Dynamic `Spawn(src, id,
    ...)` takes `WithSpawnInput`, `WithSpawnSystemID`, `WithSpawnOnDone`,
    `WithSpawnOnError`. An `ActorRef` is an opaque runtime handle a machine stores
    in its context to address an actor (id, optional systemId, src, and a `Node`
    locator that is empty for a local actor and names the owning host for a remote
    one); refs are runtime, never IR.
  - **Host-driver harness.** A reusable, exported `ActorSystem` driver consumes the
    spawn/stop effects, runs each child machine as an actor with its own mailbox via
    `NewActor`, and re-fires the parent's `onDone` (carrying the child's `output`) or
    `onError` when the child completes or fails. `Register` binds child behaviors;
    `Absorb` spawns/stops from effects; `Deliver` / `DeliverByID` route an event into
    an actor's mailbox and `Tick` drains it (the advance verb shared with
    `Scheduler.Tick` and `ServiceRunner.Tick`); `Ref` / `RefBySystemID` resolve refs;
    `Stop` / `SettleError` tear down or fail an actor; stopping a parent stops its
    children recursively. `LastOutput` / `LastError` let an `onDone` / `onError`
    action read the routed payload. The driver is synchronous and deterministic, so
    actor machines are fully testable without real concurrency. `InFinal` reports a
    child's completion. The message-send action sugar (`sendTo` / `sendParent` /
    `respond` / `forwardTo`) builds on this delivery mechanism and arrives next.
  - **Trace & IR.** Actor spawn/stop record microsteps; an `InvokeActor` block
    (kind, src ref + params, input, systemId, onDone/onError) round-trips losslessly
    through JSON, and a dynamic `Spawn` built-in's params survive too; actor refs are
    runtime and intentionally absent from the IR.
- Actor communication actions: the action-level send/stop sugar on top of the
  actor runtime. Built-in actions that emit data effects the
  `ActorSystem` routes, so `Fire` stays pure.
  - **Send/stop built-in actions.** `SendTo(targetID, event, ...)` emits a
    `SendTo{TargetID, SystemID, Event}` effect the system delivers to the addressed
    actor; `SendParent(event)` emits a `SendParent{Event}` a child routes to its
    parent; `Respond(event)` emits a `RespondToSender{Event}` routed back to the
    sender of the event the actor is currently handling (a no-op when there is no
    identifiable sender); `ForwardTo(targetID, ...)` emits a
    `ForwardEvent{TargetID, SystemID}` that forwards the current event verbatim. A
    single `StopActor(id)` verb stops a spawned or invoked-child actor from a
    transition (emitting `StopActor{ID}` via the one `crucible.stopActor` built-in).
    Address a target by registry id or, with `WithSendToSystemID`, by its
    system-scoped id. Like the
    spawn/stop/cancel built-ins, these need no host registration and are exempt from
    the unbound-ref lint.
  - **Sender-tracked routing in the `ActorSystem`.** Mailbox messages carry the
    origin actor; the system records it as the delivered event's sender, so a
    `RespondToSender` resolves the reply target, and parent/child routing resolves
    `SendParent` to the parent instance and `SendTo` / `ForwardTo` to the addressed
    actor. `Deliver` tags host-injected events with no origin; `AbsorbFor` lets a
    host's own forwardTo forward the event it just fired. The kernel emits the
    effects as data; it never delivers a message or owns the routing.
  - **Trace & IR.** Send/forward/stop actions record microsteps and round-trip
    losslessly through JSON (structural targets and the literal event serialize;
    refs stay runtime).
- Delayed-transition (`after`) scheduling: the runtime contract that makes the
  declarative `after` representation drivable, while keeping `Fire` pure.
  - **Schedule/cancel effects.** Entering a state that declares an `after`
    transition emits a `ScheduleAfter{ID, Delay, Event, State}` effect; exiting it
    before the delay elapses emits a `CancelScheduled{ID}` effect
    (auto-cancel-on-exit). The kernel never reads a clock and never sleeps. It
    emits these as data alongside the transition's other effects, and a host
    runtime owns the real timer and feeds the delayed event back through `Fire`.
    Schedule IDs are stable per `(machine, source state, delayed edge)`; derive
    one with `ScheduleID`.
  - **DSL.** `Transition(from).After(delay).On(event).GoTo(target)` declares a
    timed edge; `Cancel(id)` attaches the kernel Cancel built-in so a machine can
    explicitly drop a pending delayed event. The Cancel built-in needs no host
    registration, mirroring the `stateIn` guard built-in.
  - **Host-driver harness.** A reusable, exported `Scheduler` driver consumes the
    schedule/cancel effects and re-fires delayed events; `WithClock` injects the
    time seam (used only by the driver, never by `Fire`), with `SystemClock()` for
    production and a deterministic `FakeClock` for tests, so `after` machines are
    fully testable without real waiting.
  - **Trace & IR.** Schedule, cancel, and delayed fires record microsteps; the
    `after` delay + target round-trip losslessly through JSON, and visualization
    annotates a delayed edge with its delay.
- Guard combinators and the `stateIn` built-in.
  - **Combinators.** `And(...)`, `Or(...)`, and `Not(...)` compose guards into a
    serializable boolean expression tree whose leaves are named-ref guards
    (`Guard(name, params...)`) or the `stateIn` built-in, nested to any depth
    (e.g. `And(Or(g1, g2), Not(g3))`). Evaluation short-circuits exactly like a
    plain multi-guard transition: `And` stops at the first false, `Or` at the
    first true. A failing composite reports the failing leaf(s) when cheap, else
    the composite, preserving the typed `GuardFailedError`; a leaf panic still
    surfaces as `GuardPanicError`.
  - **`stateIn(state)`.** A first-class, config-aware built-in guard, true when
    the instance's active configuration includes the named state (its active
    leaves and their ancestor spine), so it is correct for atomic, compound, and
    parallel configurations. It needs no registration; the kernel evaluates it
    directly against the live configuration at Fire time.
  - **IR.** A transition carries an optional `GuardExpr *GuardNode[S]` alongside
    the plain `Guards` slice; the two are AND-composed (both must pass). The
    expression tree serializes and round-trips losslessly through JSON, leaf
    refs bind through `Provide` against the host registry exactly like plain
    guards, and a malformed tree or an unbound leaf fails at `Quench` with the
    same typed errors. The common single-named-guard case stays the plain
    `Guards` slice. Authored via the DSL `WhenExpr(expr)`. The `evolution` differ
    classifies composite-guard leaves (including `stateIn` targets) as guard
    requirements, and the `analysis` and visualization passes treat a transition
    with a `GuardExpr` as guarded.
- Transition semantics: wildcard, forbidden, `reenter`, and
  `raise`.
  - **Wildcard catch-all.** `Transition.Wildcard` (DSL `OnAny()`) matches any event
    no specific `On`-keyed transition of the state handles. It is the lowest-priority
    candidate (tried only after every specific match fails), and the event still
    bubbles to ancestors when no wildcard fires.
  - **Forbidden transitions.** `Transition.Forbidden` (DSL `Forbid(event)` /
    `ForbidAny()`) blocks an event at a state: the event is consumed and ignored and,
    unlike an unhandled event, does NOT bubble to ancestors.
  - **`reenter` / internal-by-default.** A self- or ancestor-targeted transition is
    now internal by default (its effects run with no exit/re-entry of the source).
    `Transition.Reenter` (DSL `Reenter()`) forces the external form,
    running the target's exit then entry. Existing transitions are unaffected:
    ordinary transitions to a distinct target keep their full cascade.
  - **`raise`.** `Transition.Raise` (DSL `Raise(events...)`) enqueues internal events
    processed within the same `Fire` macrostep. `Fire` now drives a run-to-completion
    loop that drains raised events (FIFO) and auto-fires enabled eventless ("always")
    transitions until the configuration is stable, recording each as a Trace
    microstep. The internal queue is macrostep-local, so `Fire` stays pure. An
    unhandled raised event is ignored; a non-settling raise/eventless cycle fails fast
    with the typed `MicrostepOverflowError`.
  - DSL also gains `Always()` to author eventless transitions directly (previously
    IR-only). The wildcard target, forbidden marker, reenter flag, and raised-event
    list serialize in the IR and round-trip losslessly through JSON; `raise` is
    carried structurally as part of the transition.
- Arbitrarily nested superstates in the builder DSL. A `SuperState` block may now
  contain another `SuperState` block (and so on, to any depth), so a deep
  hierarchy can be authored entirely through the chained DSL rather than only via
  the IR/`Provide` path. The entry cascade descends through every level to the
  deepest initial leaf, the exit cascade unwinds innermost-first across all
  levels, child-first event resolution bubbles up through every ancestor, and a
  nested compound's `done` event propagates upward as each level completes.
  Deep history authored via the DSL now restores the full nested leaf
  configuration, and the IR round-trips losslessly at arbitrary depth. The
  remaining superstate lints (a compound with substates needs an `Initial`,
  unclosed blocks, etc.) are unchanged.
- History pseudo-states (shallow and deep). A history pseudo-state belongs to a
  compound state and remembers that compound's last active configuration;
  transitioning to it re-enters the remembered configuration instead of the
  compound's initial child. Shallow restores the last active direct child; deep
  restores the full nested leaf configuration. With no recorded history the
  resolver falls back to the history state's declared default target, else the
  compound's initial. Declared via `Builder.History(name, HistoryShallow|
  HistoryDeep)` with optional `Builder.DefaultTo(target)`. The recorded
  per-compound configuration is per-instance runtime state threaded through
  `Fire` (which stays pure); the pseudo-states themselves serialize, so machines
  with history round-trip losslessly through the IR. A Quench lint flags a
  history state declared outside a compound state.
- `state/analysis` package: static model-checking over a machine's IR. `Analyze`
  returns a classified `Report` of `Finding`s covering reachability
  (unreachable/dead states), dead transitions, guardless nondeterminism,
  non-final dead ends, and liveness (states that can never reach a final state).
  Reachability reuses the kernel's breadth-first graph walk; checks are exact
  where the IR proves them and heuristic where opaque guards limit static
  certainty. Restrict the pass with the `Only`/`Without` options.
- `state/evolution` package: classifies the difference between two machine
  definitions as additive or breaking per the Evolution Guide, and maps the
  result onto a semantic-version bump (`Diff`, `DiffJSON`, `DiffMachines`,
  `Report.Breaking`, `Report.SemverBump`).

### Changed

- `WaitMode`, `HistoryType`, and `ActorKind` integer wire values are documented as
  frozen and append-only; `JournalRandom` is specified to ride
  `JournalEntry.Payload`.

- **BREAKING: context is now value-semantic; actions no longer mutate context.**
  The context model is frozen: a context value `C` flows through the step as data,
  guards and actions observe it through a read-only projection, and the *only*
  place context changes is an assign reducer. Actions emit effects; they cannot
  write context. A consumer that previously mutated the context through a pointer
  inside an action must move those writes into an `AssignFn` registered with
  `Registry.Reducer`/`Builder.Reducer` and wired with `Builder.Assign(name)`. This
  is the central change for clean serialization, deterministic replay, and
  cross-stack evaluation.
- **BREAKING: the reserved `ContextDelta` slot on the action result is removed.**
  Under the value-semantics contract, a context change is the value an assign
  reducer returns (`AssignResult.Context`), not a delta carried back from an
  action. Code referencing `ActionResult.ContextDelta` must drop it and move the
  write into an assign.
- **BREAKING: unhandled child-actor failure now escalates to the parent.** A
  child actor that fails with no `onError` route previously had its failure
  swallowed silently. It now escalates to the parent: the failure is recorded on
  the `ActorSystem` (`LastEscalation`), surfaced to a registered inspector, and
  delivered to a `WithEscalationHandler` callback if one is wired. Wire an
  `onError` route, an escalation handler, or read `LastEscalation` rather than
  relying on the old silent behavior.
- **BREAKING: the built-in effect structs serialize with stable lower-camel JSON
  keys, and the `Trace.EffectsEmitted` suffix is the stable effect `Kind`.** The
  built-in effect structs carry JSON field tags so their serialized form is
  lower-camel and stable (`{"id":...,"src":...}` rather than the Go field names), and
  a `Trace.EffectsEmitted` label records an effect's stable `Kind` in place of its
  Go type name (the `name:...` ref prefix is unchanged, so conformance ref-name
  assertions are unaffected). A host that serialized a built-in effect struct
  directly, or that parsed the type-name suffix of an `EffectsEmitted` label, must
  update; type-switching on the effect structs is unaffected (the structs only
  gained methods and tags).
- **BREAKING: the state trust-boundary check `Assay` is renamed `Verify`.** The
  method `Machine.Assay`, its error type `AssayError`, and its option type
  `AssayOption` become `Machine.Verify`, `VerifyError`, and `VerifyOption`. The
  rename trades the foundry metaphor for a plain, discoverable verb; the
  behavior and signatures are otherwise unchanged. Replace `Assay`, `AssayError`,
  and `AssayOption` at the call site.
- **BREAKING: the `Verify` option `WithAggregate` is renamed `Aggregate`.** The
  option that makes `Verify` collect all failing requirements in one pass instead
  of failing fast is now `Aggregate()`. Replace `WithAggregate()` with
  `Aggregate()` at the call site.
- **BREAKING: `ServiceRunner.Tick` now returns `[]FireResult[S]` instead of
  `(FireResult[S], bool)`.** The three host drivers now share one advance-verb
  shape: `Scheduler.Tick`, `ActorSystem.Tick`, and `ServiceRunner.Tick` all
  return `[]FireResult[S]`. `ServiceRunner.Tick` returns a one-element slice when
  the service settled and an empty slice when the id is not in flight. A caller
  that checked the old `ok` bool now checks `len(results) > 0` and reads
  `results[0]` for the routed result.
- **BREAKING: the struct error types are renamed from the `Err*` prefix to the
  idiomatic `*Error` suffix.** The `Err*` prefix is the Go convention for sentinel
  error values, not for struct types a caller inspects with `errors.As`; these are
  all struct types with no sentinel vars. `ErrInvalidTransition`, `ErrGuardFailed`,
  `ErrGuardPanic`, `ErrAssignPanic`, `ErrPolicyDenied`, `ErrUndeclaredState`,
  `ErrUnboundRef`, `ErrActionFailed`, `ErrMicrostepOverflow`, `ErrNoPath`,
  `ErrNoInitialState`, `ErrUnknownBuiltin`, `ErrUnboundActor`, `ErrActorPanic`,
  `ErrUnsupportedSchema`, `ErrUnknownEffectKind`, and `MultiRegionErr` become
  `InvalidTransitionError`,
  `GuardFailedError`, `GuardPanicError`, `AssignPanicError`, `PolicyDeniedError`,
  `UndeclaredStateError`, `UnboundRefError`, `ActionFailedError`,
  `MicrostepOverflowError`, `NoPathError`, `NoInitialStateError`,
  `UnknownBuiltinError`, `UnboundActorError`, `ActorPanicError`,
  `UnsupportedSchemaError`,
  `UnknownEffectKindError`, and `MultiRegionError`, matching the already-correct
  `WaitTimeoutError`, `SnapshotError`, `SnapshotVersionError`, and `VerifyError`.
  `ActorPanicError` also gains an `Unwrap()` returning the recovered panic value,
  so `errors.As`/`errors.Is` reach the underlying cause. Behavior and fields are
  otherwise unchanged; update the type name at each `errors.As` target, type
  switch, and struct literal.
- The determinism and ordering contract is now explicit and frozen: emission
  order is exit → transition → entry across the cascade, declaration order within
  a set, fixed parallel-region order, and the run-to-completion interleave for
  raised/eventless transitions. A golden-order regression test locks it so a
  journal or replay built on top stays stable.

### Fixed

- `Fire` now honors context cancellation at microstep boundaries. It checks the
  context before the triggering transition and between every run-to-completion
  microstep — the same granularity `WaitFor` polls at — but never mid-microstep, so
  a single in-flight cascade always settles before the next boundary check. A context
  that is canceled or past its deadline at a boundary aborts the macrostep and
  surfaces `context.Canceled` / `context.DeadlineExceeded` on `FireResult.Err`
  (matchable with `errors.Is`). The abort routes through the same transactional
  rollback as a failed `Fire`, so a canceled `Fire` is a clean no-op: the instance is
  left at its pre-Fire configuration and context, and `FireResult.Effects` is nil.
  Previously a canceled or expired context still ran the full macrostep.
- A failed `Fire` is now fully transactional on the instance's internal state: when
  an action or assign errors or panics partway through a macrostep, the active
  configuration, current leaf, context, and recorded history all roll back to their
  pre-Fire values, `FireResult.NewState` reports the original state rather than the
  abandoned target, and a snapshot taken afterward is identical to one never Fired.
  This extends the existing effect-emission transactionality to the configuration —
  previously a failed `Fire` left the configuration half-advanced. The successful
  path is unchanged: the configuration still advances in place during the macrostep
  so entry actions, the done cascade, and the run-to-completion loop observe it. A
  partial parallel-region commit (an earlier region committing before a later region
  fails) rolls back with the rest of the macrostep.
- A `Raise` declared on a region-internal transition is now delivered instead of
  silently dropped (kernel parallel-region commit path).
- A region-internal transition targeting a same-region history pseudostate now
  resolves history correctly instead of leaving the pseudostate permanently stuck as
  an active leaf.
- A compound nested inside a parallel region now emits its done event and fires
  `OnDone` when its leaf reaches final.
- Entering the initial configuration at Cast now runs full entry semantics —
  `OnEntry` actions and `OnEntryAssign` reducers, `after` arming, invoke/actor
  starts, eventless (`Always`) settling, and an enclosing compound's done /
  `OnDone` when initial descent lands on a final leaf — instead of only
  recomputing the invoke/actor starts. The effects are buffered and read once
  after Cast via `InitialEffects` (full stream) and `StartEffects` (invoke/actor
  subset), and `InitialErr()` surfaces any error raised while entering the initial
  configuration so a host can detect an initial-entry failure immediately after
  Cast.
- A parallel state that completes inside an enclosing compound now cascades that
  compound's `OnDone` (and any guarded completion transition) up the spine, instead
  of silently dropping it; the parallel's own `OnDone` still fires exactly once.
- Region transition and entry actions now observe the threaded, exit-assign-folded
  context, consistent with the main commit path.
- Eventless (`Always`) transitions now fire in every active parallel region and no
  longer collapse a sibling region's configuration.
- Exiting a parallel state now runs every active region leaf's `OnExit` actions
  innermost-first, in declaration order; an event handled only by a sibling region
  of an outer parallel is now delivered through nested parallels correctly.
- A panicking host action is recovered into a typed `ActionPanicError` instead of
  crashing `Fire`.
- An event matched by a guard-failed candidate inside a region now bubbles to the
  parallel-state-level handler instead of causing the fire to fail silently.
- The raised-event queue is reset when a macrostep errors, so a queued event no
  longer leaks into the next `Fire`.
- Effects are emitted only on a fully successful `Fire`; a failed fire emits no
  effects (transactional effect emission on the main commit path).
- `Snapshot`/`Restore` preserves bounded-history (`WithHistory(n)`) retention
  instead of reverting to unbounded.
- `SnapshotActors` refuses a non-quiesced actor tree with a typed
  `NonQuiescentActorError` instead of silently dropping queued messages.
- `Trace.AssignsApplied` is aggregated across all microsteps of a macrostep instead
  of reporting only the triggering microstep's assigns.
- `Region`, `Invocation`, and `IOSpec` IR nodes now preserve unknown JSON fields and
  `Meta` losslessly, making the lossless round-trip guarantee true for every
  IR-reachable node type.
- `GuardPanicError` and `AssignPanicError` now `Unwrap` to the recovered error, and
  `SnapshotError` exposes its cause, so `errors.As`/`errors.Is` can reach a wrapped
  sentinel through any of them.
- `SchemaOf` returns an honest `SchemaAny` for interface, func, chan, and complex
  types instead of coercing them to `SchemaString`.
- Builder cursor consumers (`When`, `Do`, `Assign`, `Raise`, `GoTo`, and friends)
  now panic with an actionable construction-time message when no transition is open,
  instead of silently dropping the call.
- `analysis` honors wildcard (`OnAny`) edges and excludes forbidden (`Forbid` /
  `ForbidAny`) edges from reachability and dead-end analysis, removing false
  unreachable and dead-end findings.
- `evolution` now detects transition order/priority, guard-operator structure,
  initial-child, history, context-schema, and eventless-edge changes, and classifies
  any unmodeled structural difference as breaking (fail-safe), closing silent
  under-reporting of behavior-changing edits.
- `conformance` compares effects order-sensitively and payload-aware, and captures
  trace and final context, so it no longer passes a reordering or wrong-payload
  regression.
- The pointer-context determinism diagnostic is advisory and is not rejected under
  `Quench(Strict())`; pointer context remains a supported escape hatch.

- `Cast` returns the typed `*InvalidTransitionError` consistently for an event that
  matches no transition, including inside parallel regions, so a caller can
  distinguish "no transition" from other failures uniformly.
- On-entry lifecycle effects (`after` / `invoke` / actor `spawn`) are now emitted
  for a state entered *inside* a parallel region. The region-entry path
  (`applyRegionTransition`) previously ran only transition effects, so a region
  substate declaring an `after` timeout, an invoked service, or an invoked actor
  silently never started it. The region path now emits the same
  `ScheduleAfter` / `StartService` / `SpawnActor` effects on entry (and the
  symmetric `CancelScheduled` / `StopService` / `StopActor` effects on exit), like
  the normal entry/exit cascade, for every state entered within a region
  (including nested compounds). `Fire` stays pure: the fix emits effect data, it
  does not run timers/services/actors in the kernel.

### Documentation

- Stability banners: `analysis`, `evolution`, `conformance`, `verify`, and
  `verify/symbolic` are documented as advisory (not part of the frozen contract);
  `expr` documents its guard-expression semantics and deterministic evaluation
  environment as part of the v1.0 contract.
- `verify` docs corrected to state that bounded simulation enumerates
  configurations (not traces), the covering suite is a structural guarantee, and
  only the holding verdict is exact.
- Documented that `Instance` is not safe for concurrent use; that timer absolute
  deadlines are a host concern (`ResumeEffects` re-arms at the full declared delay
  while `durable` persists deadlines); the guard eval-error asymmetry (eventless
  guards fail closed, event-driven guards fail loud); and the v1.0 stability scope.
  The initial configuration now runs full entry semantics at Cast, so entering a
  compound via initial descent onto a final leaf raises that compound's done
  event.
- `Trace.PoliciesEvaluated` documented as reserved (always empty in v1.0).

### Tests

- Exhaustive symbolic op-table regression tests over every guard operator (the only
  unsoundness-capable code path).
- Seeded property tests for snapshot resume-equivalence and parallel-region
  determinism.
- Regression tests porting the parallel-region kernel probes: Raise-in-region,
  history-into-region, interior-compound done, sibling-region eventless and exit,
  nested-parallel delivery, and a simultaneous-region-completion pin.
- A wire/API freeze guard that pins the serialized JSON shapes of the v1 IR and
  effect envelopes and the exported public API signatures, so an accidental change
  to a frozen wire form or surface fails the build.

### Performance baseline (v1.0.0)

Representative numbers from `go test -run=^$ -bench=. -benchmem ./...` on the
`state` module (Apple silicon, `-14`). These are a baseline for regression
tracking, not a tuning target; `Fire` allocates because every step returns a
fresh trace and effect set as data.

| Benchmark | ns/op | B/op | allocs/op | What it measures |
|-----------|------:|-----:|----------:|------------------|
| `Fire` | ~1,005 | 1,185 | 34 | flat hot-path step (event → next state, effects, trace) |
| `FireHierarchical/hierarchical` | ~2,483 | 2,819 | 81 | compound entry/exit cascade |
| `FireHierarchical/nested` | ~1,752 | 2,611 | 50 | deep-nested cascade |
| `Assign_ContextCopyPerStep` | ~1,312 | 2,335 | 29 | per-step context copy cost under value-semantic context |
| `GuardExpr/flat` | ~1,041 | 1,273 | 36 | single Core guard expression |
| `Cascade` | ~1,221 | 1,385 | 43 | entry/exit effect cascade |
| `SnapshotRestore` | ~28,550 | 15,108 | 121 | snapshot capture + restore |
| `E2E_ConnectionLifecycle` | ~46,187 | 59,856 | 657 | end-to-end exemplar over the wired host runtime |

### Deferred to a future release (with reason)

- The transactional-effects fix is scoped to the main commit path; the region
  commit path retains partial-emit-on-error behavior at the freeze.
- `verify.Finding.Reachable` polarity reshape (verify is advisory; additive
  kind-specific accessors are provided instead of a breaking field change).
- `conformance` `Assertion.Expected`/`Event` payload reshape and auto-derived effect
  assertions in generated goldens (advisory; needs a host entity/codec, which would
  be a breaking change).
- Snapshot-carried absolute timer deadlines (`Pending.TimerDeadlines`) — documented
  as a host concern in v1.0; additive in a later release.
- Post-v1.0 performance items: lazy hot-path trace-string construction, ref-slice
  copy-on-write, trace-history bounding, and random-IR fixpoint and
  eventless-termination fuzzing.

### Deferred additive API surface (post-1.0, non-breaking)

These are deliberate v1.0 boundaries, not oversights. Each lands later as a purely
additive change — a new builder method, a new option on an existing variadic tail,
or a new optional IR field — so adopting it never breaks a v1 caller. The freeze
locks today's surface precisely so these can be added without a major bump.

- Payload-carrying `Raise`: the raised internal-event queue is runtime-internal
  today, so a transition raises an event without data. A future builder method
  carries a payload, backed by an additive optional field on the IR transition;
  the existing `Raise []E` slice is unchanged.
- Multi-target transitions: a single transition targets one state via `To`. A
  future `.ToAll(...)` builder, backed by an optional `Targets` IR field, expresses
  a fan-out; `To` keeps its current single-target meaning.
- `context.Context` on `Verify` / `PlanPath` / `Cast` / `Restore` and the snapshot
  codecs: these take no `context.Context` at v1 for cancellation or deadlines. A
  future option threads them without changing a signature. (`RestoreActors` already
  takes a `context.Context`. Unreleased: `Cast`'s `WithContext` gives the callbacks that
  settle its initial state a context to pass on, but doesn't make `Cast` cancellable.)
- Relaxing `SnapshotActors`' non-quiesced refusal: it refuses to snapshot a
  non-quiesced actor system by design. A future `SnapshotActorsOption` lets a host
  opt into a defined non-quiesced capture; the strict refusal stays the default.
- Finer Inspector cadence: the Inspector fires once per macrostep — that
  once-per-macrostep cadence is the documented v1 contract. A future additive
  `InspectKind` exposes per-microstep events for callers that want them; existing
  inspectors keep their macrostep cadence.
- A metrics `Meter` seam: there is no metrics hook at v1. A future `WithMeter`
  option attaches a meter through the existing option tail, alongside the structured
  logger and inspector seams.

## [0.2.0] - 2026-05-30

### Added

- Inspection API: a live observer sink for an instance's runtime activity. An
  `Inspector` (or the `InspectorFunc` closure adapter) receives
  `InspectionEvent`s tagged by `InspectKind` — an event received, a transition taken (carrying the live `Trace`),
  a snapshot update, an actor spawned/stopped, and a message sent/delivered between
  actors. Registered with **`WithInspector`** at `Cast` for the kernel-owned
  event/transition/snapshot stream, and **`ActorSystem.WithActorInspector`** for the
  host-owned actor-lifecycle and inter-actor message stream. It is off by default —
  a nil inspector is never called, so an un-inspected instance pays nothing and
  `Fire` stays pure (the notification is an in-memory observer call gated on a
  registered inspector, never IO).
- **`WaitFor(ctx, inst, predicate, ...opts)`**: a host-side helper that drives an
  instance until a predicate over its `Snapshot` holds, or the context/`timeout`
  budget elapses. It
  checks the predicate immediately, then advances a host driver one step at a time —
  **`WithWaitScheduler`** ticks a `Scheduler` over a `FakeClock` so `after`-driven
  machines progress deterministically, or **`WithWaitStepFunc`** supplies a bespoke
  driver. Time is measured on the instance's clock (a `FakeClock` in tests), so the
  whole wait is deterministic with no real sleeping. Returns the matching snapshot,
  or the typed **`*WaitTimeoutError`** on budget exhaustion. Helpers
  **`WaitInState`** and **`WaitDone`** cover the common predicates.
- Path enumeration in `state/analysis`:
  **`ShortestPaths(m)`** returns the shortest event sequence from the initial state
  to every reachable state — the multi-target generalization of the kernel's
  `PlanPath` — and **`SimplePaths(m)`** enumerates every acyclic (simple) path to
  each state, terminating even on machines with cycles by refusing to re-enter a
  state already on the current path. Both walk the same flattened IR graph the
  reachability checks use and are guard-agnostic (a static pass cannot evaluate host
  guards, and a guard only ever prunes an edge at run time), so they report the full
  structural scenario set a conformance harness draws coverage from. Paths expose
  `Events()`, `States(initial)`, and ordered `Step`s.
- Deep persistence / snapshots: capture a running `Instance`'s full runtime state
  and restore it to resume from exactly that point. The IR's
  `ToJSON` / `LoadFromJSON` persist the machine DEFINITION; a snapshot persists the
  INSTANCE runtime state — a different thing.
  - **`Instance.Snapshot()`** returns a serializable `Snapshot[S, E, C]` capturing
    the active configuration (all active leaves + spine, parallel regions, nested),
    the recorded per-compound history (shallow and deep), the bound context `C`, the
    ordered `Fire` traces, the lifecycle `Status` (`StatusRunning` / `StatusDone`,
    derived from whether the whole configuration is final; `StatusError` plus an
    error/output is host-set), and a `Pending` inventory of the timer / service /
    actor IDs armed for the configuration. It is a pure read — it never fires,
    mutates, or consults a clock — so `Fire` stays pure.
  - **`Machine.Restore(snap, ...)`** rebuilds an `Instance` resuming at the
    snapshot's configuration, context, and history WITHOUT re-running entry actions
    (resume, not re-enter). It validates the snapshot's machine
    name and every configuration leaf, returning the typed `*SnapshotError` on a
    mismatch, unknown leaf, or empty configuration. Wire a clock with
    `WithRestoreClock`.
  - **`Instance.ResumeEffects()`** emits the re-arm effects a host absorbs after
    restore to re-establish pending children: a `ScheduleAfter` per pending `after`
    timer, a `StartService` per invoked service, and a `SpawnActor` per
    child-machine actor active in the restored configuration — routed through the
    same `Scheduler` / `ServiceRunner` / `ActorSystem` the host drives for `Fire`.
    It is the restore twin of `StartEffects` extended with delayed-timer re-arming;
    entry actions are never re-run.
  - **Context serialization.** A snapshot round-trips through JSON when `C` is
    JSON-marshalable (the default requirement, via the snapshot's own
    `MarshalJSON` / `UnmarshalJSON`). For a context that is not directly
    JSON-marshalable, supply a `ContextCodec[C]` through `WithContextCodec` and
    serialize with `MarshalSnapshot` / `UnmarshalSnapshot`.
  - **Recursive actor-tree persistence.** `ActorSystem.SnapshotActors()` captures
    every live child actor recursively (each actor's own spawned children beneath
    it) keyed by id, and `RestoreActors(ctx, snaps)` re-spawns them from the palette
    under their original ids and resumes each child in place via the `Snapshotter`
    interface (which the standard `actorAdapter` satisfies). Deferred depth: an
    actor whose `ActorInstance` does not implement `Snapshotter` is re-spawned fresh
    rather than resumed (flagged on the snapshot's `Resumed` field), and a snapshot
    is taken at a quiescent point so an undrained mailbox backlog is not persisted.
  - The `state` package stays stdlib-only; snapshot capture and restore perform no
    IO and keep `Fire` pure.

- Invoked services (`invoke`): state-scoped service invocation with `onDone` /
  `onError` routing, host-driven so `Fire` stays pure.
  - **Start/stop effects.** Entering a state that declares an `invoke` emits a
    `StartService{ID, Src, Input, OnDone, OnError, State}` effect; exiting it
    before the service completes emits a `StopService{ID}` effect
    (auto-stop-on-exit). The kernel never runs a service, never starts a goroutine,
    and performs no IO — it emits these as data alongside the transition's other
    effects, and a host runtime runs the service and feeds the result back through
    `Fire`. Invoke IDs are stable per `(machine, owning state, invoke index)` or
    set explicitly; derive one with `InvokeID`.
  - **Declarative invoke + service registry.** A state declares
    `Invocation{ID, Src, Input, OnDone, OnError}`; service implementations bind by
    name through `Registry.Service` / `Builder.Service`, parallel to guards and
    actions. An unbound service ref fails `Quench` with the typed `*ErrUnboundRef`
    (`Kind: "service"`), consistent with unbound guards/actions. Authored via the
    DSL `Invoke(src, onDone, onError, ...InvokeOption)` with `WithInput`,
    `WithServiceParams`, and `WithInvokeID`.
  - **Host-driver harness.** A reusable, exported `ServiceRunner` driver consumes
    the start/stop effects, runs the bound `ServiceFn`, and re-fires each service's
    `onDone` (carrying the result) or `onError` (carrying the error) through the
    instance; `SettleDone` / `SettleError` settle a service by ID for a
    deterministic test driver with no real IO, while `Run` resolves and executes a
    bound service for production. `LastResult` / `LastError` let an onDone/onError
    action read the routed payload, and `StartEffects` arms the services of the
    initial state entered at `Cast`.
  - **Trace & IR.** Service start/stop record microsteps; the `invoke` block (id,
    src ref + params, input, onDone/onError) round-trips losslessly through JSON.
- Actor model: child-machine actors, an actor system, mailboxes, delivery, and
  lifecycle, host-driven so `Fire` stays pure and the
  kernel stays stdlib-only.
  - **Spawn/stop effects.** Entering a state that invokes a child `Machine`
    (`InvokeActor`) emits a `SpawnActor{ID, Src, Input, OnDone, OnError, State,
    SystemID}` effect; exiting it before the child reaches its final state emits a
    `StopActor{ID}` effect (auto-stop-on-exit). A built-in `spawn` action emits a
    `SpawnActor` from a transition for dynamic, runtime-created actors, and a
    `stopActor` built-in emits a `StopActor`. The kernel never runs an actor, owns a
    mailbox, or routes a message — it emits these as data, and a host `ActorSystem`
    runs the child machine and routes its done/error back through the parent's
    `Fire`. Actor IDs are stable per `(machine, owning state, actor index)` or set
    explicitly; derive one with `ActorID`. The spawn/stop built-ins need no host
    registration, mirroring the `Cancel` built-in.
  - **Declarative actor invoke + runtime refs.** An `Invocation` gains a `Kind`
    (`ActorKindService` default vs `ActorKindMachine`) and a `SystemID`; the
    `InvokeActor(src, onDone, onError, ...)` DSL (with `WithInput`, `WithInvokeID`,
    `WithSystemID`) declares a child-machine actor whose `src` binds at the
    `ActorSystem` actor palette, not the service registry. Dynamic `Spawn(src, id,
    ...)` takes `WithSpawnInput`, `WithSpawnSystemID`, `WithSpawnOnDone`,
    `WithSpawnOnError`. An `ActorRef` (id + optional systemId) is a runtime handle a
    machine stores in its context to address an actor; refs are runtime, never IR.
  - **Host-driver harness.** A reusable, exported `ActorSystem` driver consumes the
    spawn/stop effects, runs each child machine as an actor with its own mailbox via
    `NewActor`, and re-fires the parent's `onDone` (carrying the child's `output`) or
    `onError` when the child completes or fails. `Register` binds child behaviors;
    `Absorb` spawns/stops from effects; `Deliver` / `DeliverByID` route an event into
    an actor's mailbox and `Step` drains it; `Ref` / `RefBySystemID` resolve refs;
    `Stop` / `SettleError` tear down or fail an actor; stopping a parent stops its
    children recursively. `LastOutput` / `LastError` let an `onDone` / `onError`
    action read the routed payload. The driver is synchronous and deterministic, so
    actor machines are fully testable without real concurrency. `InFinal` reports a
    child's completion. The message-send action sugar (`sendTo` / `sendParent` /
    `respond` / `forwardTo`) builds on this delivery mechanism and arrives next.
  - **Trace & IR.** Actor spawn/stop record microsteps; an `InvokeActor` block
    (kind, src ref + params, input, systemId, onDone/onError) round-trips losslessly
    through JSON, and a dynamic `Spawn` built-in's params survive too; actor refs are
    runtime and intentionally absent from the IR.
- Actor communication actions: the action-level send/stop sugar on top of the
  actor runtime — built-in actions that emit data effects the
  `ActorSystem` routes, so `Fire` stays pure.
  - **Send/stop built-in actions.** `SendTo(targetID, event, ...)` emits a
    `SendTo{TargetID, SystemID, Event}` effect the system delivers to the addressed
    actor; `SendParent(event)` emits a `SendParent{Event}` a child routes to its
    parent; `Respond(event)` emits a `RespondToSender{Event}` routed back to the
    sender of the event the actor is currently handling (a no-op when there is no
    identifiable sender); `ForwardTo(targetID, ...)` emits a
    `ForwardEvent{TargetID, SystemID}` that forwards the current event verbatim; and
    `StopChild(id)` emits a `StopActor{ID}` to stop a spawned actor. Address a target
    by registry id or, with `WithSendToSystemID`, by its system-scoped id. Like the
    spawn/stop/cancel built-ins, these need no host registration and are exempt from
    the unbound-ref lint.
  - **Sender-tracked routing in the `ActorSystem`.** Mailbox messages carry the
    origin actor; the system records it as the delivered event's sender, so a
    `RespondToSender` resolves the reply target, and parent/child routing resolves
    `SendParent` to the parent instance and `SendTo` / `ForwardTo` to the addressed
    actor. `Deliver` tags host-injected events with no origin; `AbsorbFor` lets a
    host's own forwardTo forward the event it just fired. The kernel emits the
    effects as data — it never delivers a message or owns the routing.
  - **Trace & IR.** Send/forward/stop actions record microsteps and round-trip
    losslessly through JSON (structural targets and the literal event serialize;
    refs stay runtime).
- Delayed-transition (`after`) scheduling: the runtime contract that makes the
  declarative `after` representation drivable, while keeping `Fire` pure.
  - **Schedule/cancel effects.** Entering a state that declares an `after`
    transition emits a `ScheduleAfter{ID, Delay, Event, State}` effect; exiting it
    before the delay elapses emits a `CancelScheduled{ID}` effect
    (auto-cancel-on-exit). The kernel never reads a clock and never sleeps — it
    emits these as data alongside the transition's other effects, and a host
    runtime owns the real timer and feeds the delayed event back through `Fire`.
    Schedule IDs are stable per `(machine, source state, delayed edge)`; derive
    one with `ScheduleID`.
  - **DSL.** `Transition(from).After(delay).On(event).GoTo(target)` declares a
    timed edge; `Cancel(id)` attaches the kernel Cancel built-in so a machine can
    explicitly drop a pending delayed event. The Cancel built-in needs no host
    registration, mirroring the `stateIn` guard built-in.
  - **Host-driver harness.** A reusable, exported `Scheduler` driver consumes the
    schedule/cancel effects and re-fires delayed events; `WithClock` injects the
    time seam (used only by the driver, never by `Fire`), with `SystemClock()` for
    production and a deterministic `FakeClock` for tests, so `after` machines are
    fully testable without real waiting.
  - **Trace & IR.** Schedule, cancel, and delayed fires record microsteps; the
    `after` delay + target round-trip losslessly through JSON, and visualization
    annotates a delayed edge with its delay.
- Guard combinators and the `stateIn` built-in.
  - **Combinators.** `And(...)`, `Or(...)`, and `Not(...)` compose guards into a
    serializable boolean expression tree whose leaves are named-ref guards
    (`Guard(name, params...)`) or the `stateIn` built-in, nested to any depth
    (e.g. `And(Or(g1, g2), Not(g3))`). Evaluation short-circuits exactly like a
    plain multi-guard transition: `And` stops at the first false, `Or` at the
    first true. A failing composite reports the failing leaf(s) when cheap, else
    the composite, preserving the typed `ErrGuardFailed`; a leaf panic still
    surfaces as `ErrGuardPanic`.
  - **`stateIn(state)`.** A first-class, config-aware built-in guard, true when
    the instance's active configuration includes the named state — its active
    leaves and their ancestor spine — so it is correct for atomic, compound, and
    parallel configurations. It needs no registration; the kernel evaluates it
    directly against the live configuration at Fire time.
  - **IR.** A transition carries an optional `GuardExpr *GuardNode[S]` alongside
    the plain `Guards` slice; the two are AND-composed (both must pass). The
    expression tree serializes and round-trips losslessly through JSON, leaf
    refs bind through `Provide` against the host registry exactly like plain
    guards, and a malformed tree or an unbound leaf fails at `Quench` with the
    same typed errors. The common single-named-guard case stays the plain
    `Guards` slice. Authored via the DSL `WhenExpr(expr)`. The `evolution` differ
    classifies composite-guard leaves (including `stateIn` targets) as guard
    requirements, and the `analysis` and visualization passes treat a transition
    with a `GuardExpr` as guarded.
- Transition semantics: wildcard, forbidden, `reenter`, and
  `raise`.
  - **Wildcard catch-all.** `Transition.Wildcard` (DSL `OnAny()`) matches any event
    no specific `On`-keyed transition of the state handles. It is the lowest-priority
    candidate — tried only after every specific match fails — and the event still
    bubbles to ancestors when no wildcard fires.
  - **Forbidden transitions.** `Transition.Forbidden` (DSL `Forbid(event)` /
    `ForbidAny()`) blocks an event at a state: the event is consumed and ignored and,
    unlike an unhandled event, does NOT bubble to ancestors.
  - **`reenter` / internal-by-default.** A self- or ancestor-targeted transition is
    now internal by default (its effects run with no exit/re-entry of the source).
    `Transition.Reenter` (DSL `Reenter()`) forces the external form,
    running the target's exit then entry. Existing transitions are unaffected:
    ordinary transitions to a distinct target keep their full cascade.
  - **`raise`.** `Transition.Raise` (DSL `Raise(events...)`) enqueues internal events
    processed within the same `Fire` macrostep. `Fire` now drives a run-to-completion
    loop that drains raised events (FIFO) and auto-fires enabled eventless ("always")
    transitions until the configuration is stable, recording each as a Trace
    microstep. The internal queue is macrostep-local, so `Fire` stays pure. An
    unhandled raised event is ignored; a non-settling raise/eventless cycle fails fast
    with the typed `ErrMicrostepOverflow`.
  - DSL also gains `Always()` to author eventless transitions directly (previously
    IR-only). The wildcard target, forbidden marker, reenter flag, and raised-event
    list serialize in the IR and round-trip losslessly through JSON; `raise` is
    carried structurally as part of the transition.
- Arbitrarily nested superstates in the builder DSL. A `SuperState` block may now
  contain another `SuperState` block (and so on, to any depth), so a deep
  hierarchy can be authored entirely through the chained DSL rather than only via
  the IR/`Provide` path. The entry cascade descends through every level to the
  deepest initial leaf, the exit cascade unwinds innermost-first across all
  levels, child-first event resolution bubbles up through every ancestor, and a
  nested compound's `done` event propagates upward as each level completes.
  Deep history authored via the DSL now restores the full nested leaf
  configuration, and the IR round-trips losslessly at arbitrary depth. The
  remaining superstate lints (a compound with substates needs an `Initial`,
  unclosed blocks, etc.) are unchanged.
- History pseudo-states (shallow and deep). A history pseudo-state belongs to a
  compound state and remembers that compound's last active configuration;
  transitioning to it re-enters the remembered configuration instead of the
  compound's initial child. Shallow restores the last active direct child; deep
  restores the full nested leaf configuration. With no recorded history the
  resolver falls back to the history state's declared default target, else the
  compound's initial. Declared via `Builder.History(name, HistoryShallow|
  HistoryDeep)` with optional `Builder.DefaultTo(target)`. The recorded
  per-compound configuration is per-instance runtime state threaded through
  `Fire` (which stays pure); the pseudo-states themselves serialize, so machines
  with history round-trip losslessly through the IR. A Quench lint flags a
  history state declared outside a compound state.
- `state/analysis` package: static model-checking over a machine's IR. `Analyze`
  returns a classified `Report` of `Finding`s covering reachability
  (unreachable/dead states), dead transitions, guardless nondeterminism,
  non-final dead ends, and liveness (states that can never reach a final state).
  Reachability reuses the kernel's breadth-first graph walk; checks are exact
  where the IR proves them and heuristic where opaque guards limit static
  certainty. Restrict the pass with the `Only`/`Without` options.
- `state/evolution` package: classifies the difference between two machine
  definitions as additive or breaking per the Evolution Guide, and maps the
  result onto a semantic-version bump (`Diff`, `DiffJSON`, `DiffMachines`,
  `Report.Breaking`, `Report.SemverBump`).

## [0.1.0]

Initial release of the pure state-machine kernel.

### Added

- Kernel core: `Forge`/`Temper`/`Quench`/`Cast`/`Fire`/`Verify` foundry API with
  pure-function step semantics. Firing an event returns `(newState, effects,
  trace)` with no IO.
- Serializable definition IR with lossless JSON round-trip; guards, actions, and
  effects are named references bound to a host-provided registry.
- Hierarchical (compound) and parallel (orthogonal-region) states.
- Path planning (`PlanPath`) over the machine graph, honoring guards.
- Mermaid and DOT export for state machines.
- Trace-first observability, functional options throughout, and injected
  clock/ID seams for determinism.
- Reusable conformance harness with golden scenarios.

[1.0.0]: https://github.com/stablekernel/crucible/compare/state/v0.3.0...state/v1.0.0
[0.2.0]: https://github.com/stablekernel/crucible/releases/tag/state/v0.2.0
[0.1.0]: https://github.com/stablekernel/crucible/releases/tag/state/v0.1.0
