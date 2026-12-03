package durable

import "github.com/stablekernel/crucible/state"

// This file defines the functional-options surface for the durable Runner.
// Required arguments (the machine, the Store, the instance id, the input/event)
// stay positional; every tunable arrives as an additive ...Option so the Runner
// signatures never have to break to grow. Options default to a working baseline:
// no periodic checkpoint (event-sourced from the start baseline) and JSON event
// encoding.

// Option configures a Runner (and, through Recover, a one-shot reconstruction).
// It is generic over the machine's state, event, and context types so an event
// codec can be type-safe.
type Option[S comparable, E comparable, C any] func(*runnerConfig[S, E, C])

// runnerConfig holds resolved Option state for a Runner.
type runnerConfig[S comparable, E comparable, C any] struct {
	// checkpointEvery is the checkpoint policy: persist a full Snapshot and compact the
	// journal tail after each step whose span crosses a multiple of N: the step starts
	// below it and the next ordinal reaches or passes it. Zero (the default) takes no
	// periodic checkpoint, so recovery replays from the start baseline.
	checkpointEvery int
	// eventCodec reconstructs a recorded event for replay; it defaults to JSON.
	eventCodec EventCodec[E]
	// maxEventData caps a WithEventData payload, in bytes, measured as a Record
	// stores it: a data payload's JSON form base64-encoded, an error's message
	// as its JSON form. Zero until NewRunner resolves the default against the
	// Store (see defaultMaxEventDataBytes); WithMaxEventDataBytes sets it.
	maxEventData int
	// maxResult caps a settled outcome at its stored size, in bytes: a service's
	// result or an actor's done-data, measured as the journal holds the settle's
	// entry — the entry's marshaled payload plus its fixed shape (see
	// settleEntryEnvelopeBytes). Zero means no cap until NewRunner derives one
	// from what the Store holds; WithMaxResultBytes sets it.
	maxResult int
	// eventDataDecoder rebuilds a recorded WithEventData payload; it defaults to
	// DecodeAs[any].
	eventDataDecoder EventDataDecoder[E]
	// resultAliases maps a recorded service result's Go type name, as typeName gives
	// it, to the full name of the type that name now means, so a result settled or
	// parked under a name a refactor moved or renamed still replays. It is nil by
	// default: every recorded name is held to strictly, exactly as recorded.
	// WithResultTypeAlias fills it.
	resultAliases map[string]string
	// resultAliasConflicts holds the recorded names WithResultTypeAlias has been
	// given for two different types, which drop the alias for that name entirely:
	// the strict check stands for them, and a later registration, for any type,
	// can't bring the alias back. It is nil by default; WithResultTypeAlias fills
	// it.
	resultAliasConflicts map[string]bool
	// clock is the real time seam wrapped by the recording clock on the live path
	// and replaced by the replay clock on recovery. It defaults to
	// state.SystemClock(); a test supplies a deterministic fake.
	clock state.Clock
	// serviceReg binds the invoked-service implementations (ServiceFn) the Runner
	// resolves and runs on the live path. It is nil by default: a purely
	// event-driven or timer-driven machine invokes no service and needs none. A
	// machine that declares `invoke` states supplies it with WithServiceRegistry.
	serviceReg *state.Registry[C]
	// actorPalette binds the child-machine actor behaviors (ActorBehavior) the
	// Runner spawns and runs on the live path, keyed by the actor src name. It is
	// nil by default: a machine that spawns no child actor needs none. A machine
	// that declares `InvokeActor` (or spawns actors dynamically) supplies it with
	// WithActorPalette.
	actorPalette map[string]state.ActorBehavior
	// effectHandler applies each emitted domain effect exactly once. It is nil by
	// default: without WithEffectHandler the Runner records effect ids but
	// dispatches nothing, so a purely event-driven user is unaffected. A machine
	// whose transitions emit side-effecting domain effects supplies it with
	// WithEffectHandler.
	effectHandler EffectHandler
	// fence is the owner's fence token, carried on every Append and Checkpoint. Zero
	// (the default) carries none.
	fence int64
}

// WithCheckpointEvery sets the checkpoint policy: the Runner persists a full
// Snapshot and compacts the journal tail after each step whose span crosses a multiple
// of n: the step starts below it and the next step ordinal reaches or passes it, so n=8
// lands on Step 7 for plain steps. This bounds both the stored tail and the replay length
// on recovery. Each recorded step takes one ordinal, except a Tick that fires timers,
// which takes one plus one per timer fired. An idle Tick records nothing and takes no
// ordinal. A non-positive n disables periodic checkpointing (the default), so recovery replays the
// whole run from the start baseline.
func WithCheckpointEvery[S comparable, E comparable, C any](n int) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if n > 0 {
			c.checkpointEvery = n
		}
	}
}

// WithEventCodec overrides the event codec the Runner uses to reconstruct a
// recorded event for replay, for events the default encoding/json codec cannot
// round-trip. The default codec decodes through encoding/json, the inverse of
// the kernel's Trace.EventPayload marshaling.
func WithEventCodec[S comparable, E comparable, C any](codec EventCodec[E]) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if codec != nil {
			c.eventCodec = codec
		}
	}
}

// WithRunnerClock injects the real time seam the Runner records on the live path
// and replays on recovery. A durable instance reads time only through its host
// scheduler (which arms and ticks delayed `after` transitions); the Runner wraps
// this clock in a recording clock so each recorded step's readings are journaled, and
// substitutes a replay clock on recovery so timers fire at their recorded instants
// independent of the wall clock at recovery time. It defaults to
// state.SystemClock(); supply a deterministic fake (state.NewFakeClock) in a test.
func WithRunnerClock[S comparable, E comparable, C any](c state.Clock) Option[S, E, C] {
	return func(cfg *runnerConfig[S, E, C]) {
		if c != nil {
			cfg.clock = c
		}
	}
}

// WithServiceRegistry binds the invoked-service implementations the Runner runs on
// the live path and resolves on recovery. A durable service runs live and its result is
// recorded; on recovery the recorded result is replayed through the same settle seam and
// that service is never re-invoked, so the registry is consulted only to execute a
// service whose result isn't recorded. Supply it for any machine
// that declares `invoke` states; a purely event-driven or timer-driven machine
// needs none. The registry binds the same ServiceFns the machine declares, by name
// (state.NewRegistry().Service(name, fn)).
func WithServiceRegistry[S comparable, E comparable, C any](reg *state.Registry[C]) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if reg != nil {
			c.serviceReg = reg
		}
	}
}

// WithActorPalette binds the child-machine actor behaviors the Runner spawns and
// runs on the live path and resolves on recovery, keyed by the actor src name (the
// name passed to InvokeActor or the Spawn built-in). A durable actor's behavior runs
// live and its done-data, error, or parent-driving message is recorded; on recovery the
// recorded result is replayed back through the same parent transition and that behavior
// is never re-instantiated, so the palette is consulted only to run an actor whose
// result isn't recorded. Supply it for any machine that spawns child
// actors; a machine that spawns none needs none. Each behavior is the actor-model
// analog of a ServiceFn, registered by the same src name the machine declares.
func WithActorPalette[S comparable, E comparable, C any](palette map[string]state.ActorBehavior) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if len(palette) > 0 {
			c.actorPalette = palette
		}
	}
}

// WithEffectHandler binds the seam the Runner calls to apply each emitted domain
// effect — an email, a charge, a published message: any side effect
// a transition emits as a domain Effect value. Effects from a parent transition an actor
// drives aren't dispatched. The handler needs a Store that is a DispatchStore, as
// MemStore and FileStore are: with any other Store, Start, Recover and the stateless
// Runner.Fire refuse the configuration with ErrNoDispatchStore before they write to the
// Store or call the handler. A
// durable effect from a step is applied
// exactly once over the whole lifetime of an instance (the live run plus any
// number of recoveries), except that it can apply twice after a crash or failed mark
// once the handler returned, or during a handoff, so keep the handler idempotent on
// EffectInstance plus the id. It is deduped by a deterministic EffectID: the Runner stamps
// each emitted effect, write-ahead persists the step Record carrying those ids,
// then invokes the handler for every id not already marked dispatched, marking
// each as it succeeds. A handler error or panic fails the Handle with ErrHandleFailed,
// wrapping ErrEffectDispatch, and leaves the effect un-marked, so Recover retries it
// (at-least-once until it succeeds; exactly-once once it does).
//
// The handler receives the stamped EffectID and the live effect value. It is nil
// by default: without it the Runner records effect ids but dispatches nothing, so
// an event-driven user is unaffected. Kernel driver effects (services, timers,
// actors) are NOT routed here — they are absorbed by the ServiceRunner,
// Scheduler, and ActorSystem; only domain effects reach the handler.
func WithEffectHandler[S comparable, E comparable, C any](h EffectHandler) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if h != nil {
			c.effectHandler = h
		}
	}
}

// defaultMaxEventDataBytes keeps a payload alone inside half of FileStore's 16 MiB
// journal line, counted as a Record stores it: its JSON form base64-encoded.
// NewRunner halves it for a Store whose RecordLimiter reports a smaller limit.
const defaultMaxEventDataBytes = 8 << 20

// WithMaxEventDataBytes sets the largest state.WithEventData payload Handle.Fire
// accepts, measured as a Record stores it: its JSON form base64-encoded, about
// 4/3 the JSON, in the quotes Record.EventData's encoding wraps it in; for an
// error, its message's JSON form. A larger one refuses the Fire with
// ErrEventDataEncoding before the kernel runs. It defaults to 8 MiB, or half the
// largest Record the Store holds when that is smaller — for a Store that says what
// it holds through RecordLimiter, as FileStore does — either way leaving a payload
// room in FileStore's journal line; raise it for a Store with no such limit, or
// raise FileStore's line limit to match with WithMaxLineBytes. A cap
// above what the Store holds is not clamped: each Fire's driving event and payload
// are still checked against what the Store holds — both counted as a Record stores
// them, the event base64-encoded — and a Fire that can't fit refuses with
// ErrRecordTooLarge before the kernel runs, nothing applied. The cap covers
// the payload only, so a Record can still exceed a line with its Entries or
// Effects, and FileStore then reports ErrRecordTooLarge after the kernel ran. A
// non-positive n is ignored.
func WithMaxEventDataBytes[S comparable, E comparable, C any](n int) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if n > 0 {
			c.maxEventData = n
		}
	}
}

// WithMaxResultBytes sets the largest stored size, in bytes, that a settled outcome
// may have and still drive the parent — a service's result, an actor's done-data —
// measured as the journal holds the settle's entry: the entry's marshaled payload
// (a service's wraps the outcome's JSON and its Go type; an actor's wraps the
// event the settle routes through with them) plus the entry's fixed shape, the
// step, kind, correlationId and payload keys and the actor-set shapes with empty
// ids. An outcome OVER the cap — one at it settles, as a payload at
// WithMaxEventDataBytes does — settles as the failure it can't escape being: the
// invocation's or the actor's declared onError routes an error wrapping
// ErrResultTooLarge — escalating as any unhandled actor failure does when none is
// declared — before the outcome drives the parent, so the kernel moves only
// through the failure route, the Handle stays healthy, and the refusal replays
// deterministically: the journal records the failure's message, not the outcome.
// Measuring the whole entry costs one extra marshal per live settle under a cap —
// the outcome's JSON embedded verbatim, an actor's event marshaled beside it —
// and nothing when no cap stands; settles are not the Fire hot path.
//
// It defaults to the largest Record the Store accepts less the Record's envelope
// (a RecordLimiter's MaxRecordBytes; FileStore's line limit less 256 bytes), or
// no cap when the Store reports none, and none when the limit can't hold that
// envelope beside even a settle entry's fixed shape — a cap every outcome would
// already measure over — so an outcome that fits what the Store holds settles
// exactly as before and only one that can't journal refuses. The cap applies to
// a live outcome only: a recorded one replays under whatever cap it was recorded
// under, so lowering the cap never fails a Recover. It covers a successful
// outcome's stored form; a failure's message is recorded as-is, however long,
// and a result that won't decode still parks, as long as it is under the cap —
// an oversized one is refused first. The correlation id's own bytes, and any ids
// the Record's actor sets add, are content the cap leaves to Append — the
// posture the Fire check takes toward the actor sets — so an id long enough to
// use up the slack the reserves leave can still fail there, under the
// failed-Append design held for #214 and #228. A non-positive n is ignored,
// leaving the default.
func WithMaxResultBytes[S comparable, E comparable, C any](n int) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if n > 0 {
			c.maxResult = n
		}
	}
}

// WithEventDataDecoder sets how a recorded state.WithEventData payload is decoded for
// the live Fire and every replay of it. Without one, a payload decodes with
// DecodeAs[any], so only a payload JSON already gives back as itself (a string, bool,
// float64, map[string]any or []any) is accepted; a struct, an int or a typed slice is
// refused with ErrEventDataEncoding until the decoder covers its event. A nil decoder is
// ignored.
//
// The decoder also decodes a service's result, for the invocation's onDone event, live
// in RunService and on every replay. A result whose onDone event the decoder covers
// arrives as the decoder's type; otherwise it arrives in JSON's generic form, a struct
// as a map[string]any and a number as a float64. A decoder that fails on a result, or
// returns a type other than the service returned, parks the result: RunService returns
// ErrEventDataEncoding before any onDone or onError Assign runs, records the result
// without settling it, and keeps the Handle healthy. Recover with the fixed decoder,
// then call RunService, to settle the parked result without running the service again;
// the Handle that parked it never sees the fix (see Handle.RunService). The settling
// decoder must return the type the service returned, by import path and name, or JSON's
// generic form, so a type moved or renamed after the park or a settle settles only
// through WithResultTypeAlias or a decoder that returns the generic form. A service
// error stays message-only and
// doesn't reach the decoder. Register the decoder before results are recorded: replay
// decodes the journal with the recovering Runner's decoder, so one added or changed
// after results were recorded changes what replay produces, and one that can't decode
// a settled result fails Recover and StateAt with ErrEventDataEncoding.
//
// The decoder also decodes an actor's done-data, for the parent's onDone event, live
// as the settle decodes it and on every replay, held to the Go type the live settle
// recorded, which WithResultTypeAlias renames as a service result's. A done-data
// payload that won't decode, or that decodes as another type than the actor produced,
// aborts the settle — nothing fires — and the step driving it fails the Handle,
// ErrHandleFailed wrapping ErrEventDataEncoding, recording nothing, so the actor runs
// again on Recover: an actor outcome is never parked, unlike a service result (see
// RunService). An actor's error stays message-only too and doesn't reach the decoder,
// and a settle that routes no completion consults no decoder at all.
func WithEventDataDecoder[S comparable, E comparable, C any](d EventDataDecoder[E]) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if d != nil {
			c.eventDataDecoder = d
		}
	}
}

// WithResultTypeAlias tells the Runner that a service result type, or an actor
// done-data type, the journal recorded under the full Go type name recorded now goes
// by current's type, so a result settled or parked under the old name, and an actor's
// done-data settled under it, still replay after the rename: Recover, StateAt and a
// RunService that settles a recorded result, and the replay of a recorded actor's
// done-data, accept the decoded value when its type is
// the one current is a value of, and every other recorded name is held to strictly,
// exactly as without the alias. recorded is the name as the journal records it, spelled
// exactly as the result's Go type does: an import path and name, as
// "example.com/app/model.Result", a pointer with a leading *, as
// "*example.com/app/model.Result", and a generic instantiation with its type
// arguments, as "example.com/app/pair.Pair[int]"; a refusal under ErrEventDataEncoding
// prints the exact recorded name, to copy into recorded. current is a value of the
// type the name now means, matched by its own full name. A rename is one hop: the
// alias maps the recorded name directly to current's type and never chains through
// another alias. The option can be repeated, for several renames and for the same
// rename twice; a recorded name given for two different types drops the alias for
// that name, whichever order the two arrive in, and a later registration, for any
// type, can't bring it back. An empty recorded, a nil current and a name aliased to
// the type's own current name are ignored too — as the other options, bad input
// changes nothing, and the strict check stands, so a result recorded under a name no
// alias covers still fails Recover and StateAt with ErrEventDataEncoding, naming the
// outcome — a service result or an actor's done-data — that wouldn't decode. The alias
// applies to a recorded result's name only: a result parked by this Handle stays held
// to its own type, exactly as live (see WithEventDataDecoder).
func WithResultTypeAlias[S comparable, E comparable, C any](recorded string, current any) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		var currentName string
		if current != nil {
			// The option runs before any Runner exists to own a cache, so the type is
			// spelled uncached (see typeNames): the spelling is pure in the type alone,
			// so it is the one the Runner's cache will return once built.
			currentName = (*typeNames)(nil).typeName(current)
		}
		if recorded == "" || current == nil || recorded == currentName {
			return
		}
		// A name two types have claimed is void: drop the alias, and keep the name
		// conflicted so no later registration, for any type, brings it back.
		if c.resultAliasConflicts[recorded] {
			return
		}
		if prev, ok := c.resultAliases[recorded]; ok && prev != currentName {
			delete(c.resultAliases, recorded)
			if c.resultAliasConflicts == nil {
				c.resultAliasConflicts = map[string]bool{}
			}
			c.resultAliasConflicts[recorded] = true
			return
		}
		if c.resultAliases == nil {
			c.resultAliases = map[string]string{}
		}
		c.resultAliases[recorded] = currentName
	}
}

// WithOwnerFence sets the fence token a Runner carries on every Append and
// Checkpoint, so a Handle that has lost the instance to a newer owner gets ErrFenced
// instead of committing. Pass the token the host's lease issued; a retry by the same
// owner keeps the same token. A non-positive token is the same as no token, which a
// fenced instance refuses. MarkDispatched is not fenced, so during a handoff an effect
// handler can run concurrently for one effect id.
//
// The token applies to every instance the Runner drives, so a host with a token per
// instance passes it to Recover, or builds a Runner per instance. No fence token is written
// at recovery: a Store first sees the token on the owner's first write, and a stale
// write that lands before that one surfaces to the owner as ErrStepConflict.
func WithOwnerFence[S comparable, E comparable, C any](token int64) Option[S, E, C] {
	return func(c *runnerConfig[S, E, C]) {
		if token > 0 {
			c.fence = token
		}
	}
}

// resolveRunner folds opts over the working-baseline defaults. maxEventData is the
// one default it leaves unresolved: it depends on what the Store holds, so
// NewRunner sets it (StateAt replays recorded steps and caps nothing); zero until
// then.
func resolveRunner[S comparable, E comparable, C any](opts ...Option[S, E, C]) runnerConfig[S, E, C] {
	c := runnerConfig[S, E, C]{
		eventCodec: jsonEventCodec[E]{},
		clock:      state.SystemClock(),
	}
	for _, opt := range opts {
		opt(&c)
	}
	if c.eventCodec == nil {
		c.eventCodec = jsonEventCodec[E]{}
	}
	if c.eventDataDecoder == nil {
		c.eventDataDecoder = decodeAny[E]
	}
	if c.clock == nil {
		c.clock = state.SystemClock()
	}
	return c
}
