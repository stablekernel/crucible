package durable

import "errors"

// Sentinel error text. The Err values below and ErrStepOutOfRange build on it.
const (
	errorPrefix = "durable: "

	errorInstanceNotFound       = "instance not found"
	errorStepOutOfOrder         = "record step out of order"
	errorStepConflict           = "step already recorded with a different record"
	errorFenced                 = "write fenced by a newer token"
	errorCheckpointNotAdvancing = "checkpoint does not advance"
	errorInstanceExists         = "instance already exists"
	errorEffectDispatch         = "effect dispatch failed"
	errorNoDispatchStore        = "effect handler needs a DispatchStore"
	errorStepOutOfRange         = "time-travel step out of range"
	errorEventDataEncoding      = "event data can't be recorded"
	errorRecordTooLarge         = "record too large for the journal"
	errorResultTooLarge         = "result too large to record"
	errorHandleFailed           = "handle is out of step with the journal"
	errorReentrantStep          = "step called from inside a step on the same handle"
)

// Sentinel errors a Store or a Handle reports. Callers match them with errors.Is.
var (
	// ErrInstanceNotFound is reported by Store.Load for an instance that has
	// never been written.
	ErrInstanceNotFound = errors.New(errorPrefix + errorInstanceNotFound)

	// ErrStepOutOfOrder is reported by Store.Append when a Record's Step does not
	// strictly follow the instance's highest recorded Step (and is not an
	// idempotent re-append of an already-recorded Step).
	ErrStepOutOfOrder = errors.New(errorPrefix + errorStepOutOfOrder)

	// ErrStepConflict is reported by Store.Append when a Step is already recorded
	// with a different Record: the writer's view of the instance has diverged from
	// the journal, usually because another writer got there first. The Record was
	// not written.
	ErrStepConflict = errors.New(errorPrefix + errorStepConflict)

	// ErrFenced is reported by Store.Append and Store.Checkpoint for a write whose
	// fence token is lower than the highest the Store has seen for the instance:
	// a newer owner has taken the instance over. Nothing is written.
	ErrFenced = errors.New(errorPrefix + errorFenced)

	// ErrEventDataEncoding wraps a Handle.Fire refused before the kernel ran, because
	// its state.WithEventData payload has no JSON form that decodes again, decodes as a
	// different type than the caller passed (see WithEventDataDecoder), panics while
	// encoding (such as an error that's a typed nil), or exceeds WithMaxEventDataBytes.
	// Nothing applied, so the Handle stays usable. RunService returns it, with the Handle
	// healthy, for a service result that won't decode for its onDone event, or decodes as
	// another type than the service returned: the result is parked, and a RunService
	// once the decoder decodes it settles it. Recover and StateAt return it for a settled
	// result that won't decode. No onDone or onError Assign runs for that result.
	ErrEventDataEncoding = errors.New(errorPrefix + errorEventDataEncoding)

	// ErrRecordTooLarge is reported by FileStore.Append for a Record whose journal line
	// exceeds the store's line limit, which a later Load could not read back, even
	// without its Snapshot, or for one whose idempotency-ledger line exceeds it.
	// Nothing is written, but a Handle's kernel has already applied the step, so
	// the Handle fails with ErrHandleFailed. Handle.Fire reports
	// it earlier, before the kernel runs, for a Store that says what it holds
	// (RecordLimiter) and a driving event plus payload that already can't fit,
	// counted as the Record stores them: nothing
	// applied, and the Handle stays usable. That earlier refusal doesn't match
	// ErrHandleFailed, so a caller can tell it from the Append report, which does.
	ErrRecordTooLarge = errors.New(errorPrefix + errorRecordTooLarge)

	// ErrResultTooLarge is the failure an oversized settled outcome routes in place
	// of the outcome itself: a service result or an actor's done-data whose stored
	// form is over WithMaxResultBytes can't be journaled, even parked, so the settle
	// routes it through the declared onError — escalating, as an unhandled actor
	// failure does, when none is declared — before the outcome drives the parent.
	// Nothing of the outcome applied; the Handle stays healthy; the journal records
	// the failure's message, which a replay re-settles. Live, the error the settle
	// routes wraps this sentinel, so errors.Is matches it through a ServiceRunner's
	// or ActorSystem's LastError; past the journal only the message survives, as for
	// any settle error.
	ErrResultTooLarge = errors.New(errorPrefix + errorResultTooLarge)

	// ErrHandleFailed is reported by a Handle's Fire, Tick, RunService, DeliverToActor
	// and View, on the call that failed the Handle and every later one. It wraps the
	// cause, which is one of:
	//   - a step applied to the live instance but may not have been recorded;
	//   - a Tick, RunService or DeliverToActor ran while its context ended, so a Fire it
	//     drove may have been refused: it had already consumed the timer, service or
	//     delivery, so it can't simply refuse the way Fire does;
	//   - a step, Fire included, drove a Fire that a context's ending refused, such as a
	//     spawned actor's onError: Recover restores the state from before the step, so a
	//     Fire's event must be fired again;
	//   - host code panicked during a step;
	//   - an effect handler failed.
	// Call Handle.Drain, then Recover a new Handle with the same options to continue,
	// unless the cause is ErrFenced: then a newer owner holds the instance, so stop.
	ErrHandleFailed = errors.New(errorPrefix + errorHandleFailed)

	// ErrReentrantStep is reported by a Handle's Fire, Tick, RunService, DeliverToActor
	// and View when called with the context a step passed to host code, such as a
	// service's context or the Ctx a guard, action or reducer gets: the step holds the
	// Handle's lock, so waiting would deadlock. Nothing applied. Effect handlers run
	// after the lock is released and may call back in. Drain reports it when called
	// from inside a step or an effect handler.
	ErrReentrantStep = errors.New(errorPrefix + errorReentrantStep)

	// ErrCheckpointNotAdvancing is reported by Store.Checkpoint when throughStep
	// does not advance beyond the instance's current checkpoint.
	ErrCheckpointNotAdvancing = errors.New(errorPrefix + errorCheckpointNotAdvancing)

	// ErrInstanceExists is reported by Runner.Start when the InstanceID is already
	// present in the Store, so a fresh Start does not clobber a recorded instance.
	ErrInstanceExists = errors.New(errorPrefix + errorInstanceExists)

	// ErrEffectDispatch wraps a failure returned by the caller-supplied effect
	// handler (WithEffectHandler) while applying an emitted effect, or a panic in it,
	// and an error or panic in the Store's dispatch tracking (DispatchStore's
	// Dispatched or MarkDispatched), with the cause in its chain. The effect was
	// persisted (write-ahead) but not marked dispatched, so the Handle fails with
	// ErrHandleFailed wrapping it, and Recover dispatches it again; a failure in
	// Runner.Start leaves no instance. Recover fails with this error while the handler,
	// or the dispatch tracking, still does, so retrying Recover can succeed once they
	// recover. An effect handler wired with a Store that isn't a DispatchStore is
	// refused with ErrNoDispatchStore instead, which this doesn't match. Callers match
	// this with errors.Is to tell a dispatch failure from a kernel transition or a
	// Record's persistence error.
	ErrEffectDispatch = errors.New(errorPrefix + errorEffectDispatch)

	// ErrNoDispatchStore is returned by Start, Recover and the stateless Runner.Fire,
	// before they read or write the Store or call the handler, for an effect handler
	// (WithEffectHandler) wired with a Store that doesn't implement DispatchStore,
	// which has no dispatch tracking. It is a permanent configuration error: retrying
	// doesn't help. Wire a Store that implements DispatchStore, as MemStore and
	// FileStore do, or drop WithEffectHandler. It doesn't match ErrEffectDispatch, so a
	// caller that retries Recover on a dispatch failure doesn't loop on it.
	ErrNoDispatchStore = errors.New(errorPrefix + errorNoDispatchStore)
)
