package durable

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/stablekernel/crucible/state"
)

// Runner is the durable wrapper around a state.Machine: it drives the kernel's
// pure transition function while recording each step to a Store, so an instance
// can be checkpointed, crash, and resume by replaying the recorded driving
// events rather than re-deriving them.
//
// A Runner is created with NewRunner and bound to one machine and one Store; it
// is safe to drive many instances (distinguished by InstanceID) through a single
// Runner. The recording model is write-ahead: every Fire persists its Record
// before returning, so a crash after a successful Fire never loses the step.
//
// # Record / replay model
//
// For an event-driven machine every transition is a pure function of
// (configuration, context, event payload, machine definition). The only input a
// Runner must record to reproduce a run is therefore the driving event and any
// payload it carried: each Fire appends a Record{Step, Event} where Step is the
// step's ordinal and Event is the kernel's structured Trace.EventPayload,
// plus the payload's JSON form for a state.WithEventData Fire. Periodically — governed by
// the checkpoint policy (WithCheckpointEvery) — the Runner also persists a full
// marshaled Snapshot and compacts the journal tail through that step, so recovery
// replays only the tail after the latest checkpoint rather than the whole run.
//
// The first nondeterministic source recorded as Record.Entries is the clock: a
// Runner owns each instance's delayed-transition scheduler and wraps the clock
// (WithRunnerClock) so the readings a recorded step's scheduler consumes — arming a
// timer's deadline or testing dueness — are journaled and returned verbatim on recovery,
// making timer-driven transitions durable and replay wall-clock-independent.
//
// Invoked services are the second recorded seam: a service runs on the live path
// (Handle.RunService, against the registry supplied with WithServiceRegistry) and its
// result is journaled as a JournalServiceResult; on recovery the recorded result is
// replayed back through the kernel's settle seam, so that service is never re-invoked
// and the same onDone / onError event re-fires with the same data. A result that wasn't
// recorded has nothing to replay, so the service runs again when the host calls
// RunService.
//
// Child-machine actors are the third recorded seam: an actor's behavior runs
// on the live path (Handle.DeliverToActor, against the palette
// supplied with WithActorPalette) and each parent transition the delivery drives —
// the actor's onDone / onError, or a message it sends — is journaled as a
// JournalActorMessage; on recovery the recorded transition is replayed by re-firing
// the parent directly with the recorded done-data, decoded for its onDone event as
// the live settle decoded it, so the actor behavior is never re-instantiated and the
// parent's Assign sees the same value. A Fire's or RunService's Record also journals
// the settles and failed spawns' onErrors its absorb drove, replayed after its own
// work, and the step after Start or Recover journals the ones their spawns drove,
// replayed first. A purely event-driven machine records no Entries.
type Runner[S comparable, E comparable, C any] struct {
	machine *state.Machine[S, E, C]
	store   Store
	cfg     runnerConfig[S, E, C]
	// names is this Runner's cache of each result type's full spelling (see
	// typeNames): every settle, park and replay type check a Handle of this Runner
	// asks — Start and Recover included — spells through it, and two Runners share
	// no entry. It is unexported state, built by NewRunner.
	names *typeNames
	// recordLimit is the largest Record, in bytes as the Store holds it, that the
	// Store's Append accepts, as a RecordLimiter reports it — zero when the Store
	// reports none. It is resolved once, at NewRunner, so the pre-kernel check Fire
	// makes costs no interface assertion per step (see refuseUnrecordable).
	recordLimit int
}

// NewRunner binds a machine and a Store into a durable Runner. Behavior is tuned
// with functional options — the checkpoint policy (WithCheckpointEvery) and the
// event codec (WithEventCodec) — each additive and defaulting to a working
// baseline (no periodic checkpoint, JSON event encoding). Each Runner owns its own
// cache of result types' full spellings (see typeNames), so no two Runners share
// state. A Store that says what it holds (RecordLimiter, as FileStore does) sets
// three defaults: the WithMaxEventDataBytes cap resolves inside what the Store holds
// when no option sets it, every Fire checks its event and payload against the limit
// before the kernel runs (see Handle.Fire), and the WithMaxResultBytes settle cap
// derives from it — none when the limit can't hold a whole settle entry — refusing
// an outcome that can't journal before it drives the parent (see
// replayableOutcome).
func NewRunner[S comparable, E comparable, C any](m *state.Machine[S, E, C], st Store, opts ...Option[S, E, C]) *Runner[S, E, C] {
	cfg := resolveRunner(opts...)
	limit := storeRecordLimit(st)
	if cfg.maxEventData <= 0 {
		// The default cap keeps a payload, at the size a Record stores it, inside
		// half of what the Store holds — 8 MiB under FileStore's 16 MiB default
		// line — so the halving leaves headroom, not a guarantee: the event must
		// still fit what the Store holds beside it, which every Fire checks, and
		// the Entries and Effects a step adds are checked only at Append. A Store
		// that reports no limit keeps the plain default. An option-set cap is never
		// clamped: each Fire's event and payload are checked against the limit
		// instead, precisely, before the kernel runs.
		cfg.maxEventData = defaultMaxEventDataBytes
		if half := limit / 2; half > 0 && half < cfg.maxEventData {
			cfg.maxEventData = half
		}
	}
	if cfg.maxResult <= 0 && limit > 0 {
		// The default settle cap keeps a whole settle entry — the outcome's JSON
		// in the entry's wire form, counted with the entry's fixed shape
		// (settleEntryEnvelopeBytes) — inside what the Store holds, with the
		// Record's envelope (recordEnvelopeBytes) beside it, so by default an
		// outcome that can't journal refuses before it drives the parent (see
		// replayableOutcome) rather than failing the Handle at Append after the
		// kernel moved. A limit that can't hold the Record's envelope beside
		// even a minimal settle entry — the entry's fixed shape and a byte of
		// payload — derives no cap, as a Store that reports no limit does:
		// every settle is then checked only at Append, the honest posture left,
		// where a cap derived from a floor that small would refuse every settle
		// there is.
		if room := limit - recordEnvelopeBytes; room > settleEntryEnvelopeBytes {
			cfg.maxResult = room
		}
	}
	return &Runner[S, E, C]{
		machine:     m,
		store:       st,
		cfg:         cfg,
		names:       newTypeNames(),
		recordLimit: limit,
	}
}

// storeRecordLimit returns the largest Record the Store's Append accepts, in bytes
// as the Store holds it, or zero when the Store reports none: a Store that isn't a
// RecordLimiter, or one whose MaxRecordBytes is non-positive.
func storeRecordLimit(st Store) int {
	if rl, ok := st.(RecordLimiter); ok {
		if n := rl.MaxRecordBytes(); n > 0 {
			return n
		}
	}
	return 0
}

// Handle is a live durable instance: the recovered or freshly started kernel
// Instance bound to its Runner and InstanceID, so subsequent Fires continue to
// record. It owns the instance's delayed-transition scheduler and the recording
// clock that journals the readings each recorded step consumes, so timer-driven
// transitions are durable and replay wall-clock-independent. Obtain a Handle from
// Runner.Start or Recover.
//
// Fire, Tick, RunService and DeliverToActor are safe to call from different
// goroutines: each holds the Handle's step lock while it applies to the kernel and
// writes its Record, including any service or actor it runs. A step's domain effects
// dispatch after it releases the lock, so an effect handler may call back into the
// Handle. Effects of steps on different goroutines can dispatch in either order. Steps
// fired one after another dispatch in order, except that a step fired from inside an
// effect handler dispatches before the rest of that handler's step. A checkpoint waits
// until every step at or before it has dispatched, so it never compacts an effect still
// being sent. An effect handler that panics fails the Handle like one that returns an
// error.
//
// Code that runs under the lock (a service, guard, action, reducer or actor behavior)
// can't act on the Handle itself; to act on the Handle when a step happens, an action
// returns an effect, and its handler runs after the lock and may call back. A call back
// during a live step that carries the step's context, as a service gets and a guard,
// action or reducer finds in its input's Ctx, returns ErrReentrantStep at once. One
// without that context deadlocks, and so does one under middleware that passed down a
// context not derived from the step's. A step waiting for the lock returns its context's
// error once the context ends, and changes nothing. View reads the instance under the
// lock; Instance returns it outside the lock. A stateless Runner.Fire builds its own
// Handle, so it isn't serialized with this one.
//
// A step that applied to the kernel but may not have been recorded leaves the Handle out
// of step with the journal, and so does one that panicked in host code; the panic
// reaches the caller after the Handle fails. So does a RunService or DeliverToActor whose
// context ended during the step, a Tick whose context ended while its timers fired, and
// any step, Fire included, that drove a Fire refused because a context ended, the
// caller's or one middleware derived from it. A message to an actor that the actor
// refused because the step's context ended doesn't fail it: the message is lost, as
// actor deliveries are across Recover. That call and every later one return ErrHandleFailed, wrapping the cause,
// which can be a context that ended during the Store write. Before recovering, call
// Drain: a step on another goroutine may still be recording, which a recovered Handle
// wouldn't load, or sending an effect, which it would send again. Recovering a healthy
// Handle's instance instead needs this Handle's calls to have returned first. Recover a
// new Handle with the same options to continue. A service
// whose result wasn't recorded is in flight again, so RunService runs it a second time.
// A running InvokeActor actor restarts from its initial state on any Recover, losing every
// delivery so far, and a Spawn actor doesn't return. If the cause is ErrFenced, a
// newer owner holds the instance: stop, because recovering won't help. A failed effect
// dispatch fails the Handle the same way, and Recover retries the effect.
type Handle[S comparable, E comparable, C any] struct {
	runner *Runner[S, E, C]
	id     InstanceID
	inst   *state.Instance[S, E, C]

	// lock is the step lock: a step holds its one slot while it applies to the instance
	// and records, and it guards the instance and every field below except out.
	lock     chan struct{}
	nextStep int

	sched    *state.Scheduler[S, E, C]
	recClock *recordingClock         // owns the clock-read accumulator and its mutex
	timers   map[string]pendingTimer // armed `after` timers with absolute deadlines, persisted per checkpoint

	svc    *state.ServiceRunner[S, E, C] // host driver for invoked services, nil when none wired
	svcBuf *[]state.JournalEntry         // recording service-result accumulator, flushed per step
	// svcJSON holds the JSON a successful settle decoded, which the step takes and
	// journals; it holds nothing between steps.
	svcJSON *settledJSON
	// settled holds the services that settled in the current activation of the state
	// that declares them, so a checkpoint records them and Recover doesn't start them.
	settled map[string]bool
	// parked holds the results recorded parked, by service id: each didn't decode for
	// its onDone event, so the service is still in flight, and RunService settles the
	// result rather than run the ServiceFn again. A checkpoint records them.
	parked map[string]recordedResult

	actors    *state.ActorSystem[S, E, C] // host driver for child-machine actors, nil when none wired
	ended     recordedSet                 // the ended actors the journal last recorded
	unstarted recordedSet                 // the unstarted actors the journal last recorded
	seen      map[string]bool             // declared actors seen running, so a stopped one counts as ended
	// respawnFailed holds the declared actors that aren't running because a respawn of
	// them failed: the journal holds their start, so they stay out of the unstarted set.
	respawnFailed map[string]bool
	sets          actorSetsCache[S] // the last actorSets result, reused while nothing it reads changed
	pending       []notedFire[S]    // parent Fires Start's or Recover's spawns drove, journaled with the next step
	actorFires    *parentFires[S]   // the parent Fires the actor system drove, taken per step

	out outbox // what a step leaves behind once it releases the step lock
}

// outbox holds what outlives a step's hold on the step lock: the failure latch, the
// steps whose domain effects are still being dispatched, and the checkpoint waiting on
// them. A step's effects dispatch after it releases the step lock, so the checkpoint
// policy can fall due while an earlier step's effect is still unmarked; compacting
// through that step would leave nothing for recovery to redispatch. So a due
// checkpoint waits until every step at or before it has dispatched, and the step that
// finishes last writes it. The mutex is taken inside the step lock, never around it. It
// is held across a pending checkpoint's Store write, so a slow Checkpoint delays the
// next step's registration, as it did when checkpoints ran under the step lock.
type outbox struct {
	mu           sync.Mutex
	failed       error            // why the Handle is out of step with the journal, nil until then
	dispatching  map[int]struct{} // steps whose effects are recorded but not yet dispatched
	pending      *dueCheckpoint   // the newest due checkpoint, waiting on dispatching
	checkpointed int              // the newest step this Handle checkpointed through
	idle         chan struct{}    // closed when dispatching empties; nil while it's empty
}

// dueCheckpoint is a checkpoint the policy made due at step, with the snapshot the
// step recorded.
type dueCheckpoint struct {
	step     int
	snapshot []byte
	retry    bool // an earlier write failed, so the Store may already hold it
	waitDue  bool // the Store refused it: wait for a step the policy makes due
}

// stepKey marks a context passed to host code during a step, so a call from that code
// back into the same Handle fails at once instead of waiting forever for the step lock.
type stepKey struct{}

// stepMark records the Handles whose steps a context is running inside.
type stepMark struct {
	handle any
	outer  *stepMark
}

// stepContext returns ctx marked as inside a step of h.
func (h *Handle[S, E, C]) stepContext(ctx context.Context) context.Context {
	outer, _ := ctx.Value(stepKey{}).(*stepMark)
	return context.WithValue(ctx, stepKey{}, &stepMark{handle: h, outer: outer})
}

// inStep reports whether ctx is running inside a step of h.
func (h *Handle[S, E, C]) inStep(ctx context.Context) bool {
	m, _ := ctx.Value(stepKey{}).(*stepMark)
	for ; m != nil; m = m.outer {
		if m.handle == any(h) {
			return true
		}
	}
	return false
}

// acquire takes the step lock, or returns ctx's error if ctx ends first, or
// ErrReentrantStep if ctx is already inside a step of h.
func (h *Handle[S, E, C]) acquire(ctx context.Context) error {
	if h.inStep(ctx) {
		return fmt.Errorf("%w: %q", ErrReentrantStep, h.id)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case h.lock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// release gives up the step lock.
func (h *Handle[S, E, C]) release() { <-h.lock }

// dispatchKey marks the context an effect handler gets, so a call it makes back into
// the Handle is known to come from inside a dispatch.
type dispatchKey struct{}

// dispatchContext returns ctx marked as dispatching h's effects.
func (h *Handle[S, E, C]) dispatchContext(ctx context.Context) context.Context {
	outer, _ := ctx.Value(dispatchKey{}).(*stepMark)
	return context.WithValue(ctx, dispatchKey{}, &stepMark{handle: h, outer: outer})
}

// inDispatch reports whether ctx is an effect handler's, dispatching h's effects.
func (h *Handle[S, E, C]) inDispatch(ctx context.Context) bool {
	m, _ := ctx.Value(dispatchKey{}).(*stepMark)
	for ; m != nil; m = m.outer {
		if m.handle == any(h) {
			return true
		}
	}
	return false
}

// Drain waits until no step of h is still recording and no domain effect of h is still
// being dispatched, or ctx ends. Call it after ErrHandleFailed and before Recover: a
// step on another goroutine may still be appending its Record, which a recovered
// Handle wouldn't load, or sending an effect it recorded, which a recovered Handle
// would send again because it isn't marked yet. Drain first waits for the step lock, so
// a step that was recording has finished, then for dispatch. Once the Handle has
// failed, no step can start, so Drain covers every step and effect. On a healthy Handle
// it covers only work already under way: a step can start after Drain returns, so
// before handing the instance to a new Handle, stop driving this one and let its calls
// return. It returns ctx's error if ctx ends first, at once if ctx has already ended:
// then nothing is drained, so don't Recover until Drain returns nil. Give it a context
// of its own, not the failed call's. It returns ErrReentrantStep, without waiting, when
// called from inside a step or an effect handler of h, whose own work it would wait on
// forever.
// A call from a goroutine an effect handler started, without the handler's context,
// can't be told apart and waits for that handler; one from a goroutine a service or a
// View callback started, without the step's context, waits for that step.
func (h *Handle[S, E, C]) Drain(ctx context.Context) error {
	if h.inStep(ctx) || h.inDispatch(ctx) {
		return fmt.Errorf("%w: %q: Drain from inside a step or an effect handler", ErrReentrantStep, h.id)
	}
	// A step that holds the lock may be partway through its Append. Wait it out, so
	// Recover loads its Record and any effect it registers is covered below.
	if err := h.acquire(ctx); err != nil {
		return err
	}
	h.release()
	h.out.mu.Lock()
	idle := h.out.idle
	h.out.mu.Unlock()
	if idle == nil {
		return nil
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// refuse reports why a step that holds the lock must not run: ErrHandleFailed once
// the Handle is out of step with the journal, or ctx's error if ctx ended as the lock
// was taken. Either way the step changes nothing. A Tick that ran on an ended context
// would consume a due timer whose Fire the kernel then refuses.
func (h *Handle[S, E, C]) refuse(ctx context.Context) error {
	h.out.mu.Lock()
	err := h.refuseLocked()
	h.out.mu.Unlock()
	if err != nil {
		return err
	}
	return ctx.Err()
}

// refuseLocked is refuse with h.out.mu held.
func (h *Handle[S, E, C]) refuseLocked() error {
	if h.out.failed == nil {
		return nil
	}
	return fmt.Errorf("%w: %q: %w", ErrHandleFailed, h.id, h.out.failed)
}

// fail records err as the reason the Handle is out of step with the journal, unless
// an earlier step already failed it, and returns the refusal every later step gets.
func (h *Handle[S, E, C]) fail(err error) error {
	h.out.mu.Lock()
	defer h.out.mu.Unlock()
	return h.failLocked(err)
}

// failLocked is fail with h.out.mu held. A failed Handle writes no more checkpoints.
func (h *Handle[S, E, C]) failLocked(err error) error {
	if h.out.failed == nil {
		h.out.failed = err
	}
	h.out.pending = nil
	return h.refuseLocked()
}

// drainClock returns and clears the clock readings accumulated since the last
// drain, so each recorded step carries exactly the readings consumed during it.
// The drain is taken under the recording clock's mutex, so closing a step's
// Record is safe against a Now() the scheduler's timer goroutine issues
// concurrently (the documented "Tick from its own timer loop" pattern).
func (h *Handle[S, E, C]) drainClock() []state.JournalEntry {
	if h.recClock == nil {
		return nil
	}
	return h.recClock.drain()
}

// armEffects is the one arming sequence every absorb path takes, live
// (absorbDrivers, absorbSettle, absorbParentFire) and replayed (replayArm), so no
// path can drift from the rest as a later change updates one and misses the others.
// The canonical order is forget, then timers, then services: forget drops from the
// settled services and parked results each service the effects start or stop, so a
// service a state re-enters runs its ServiceFn again and a stopped one's parked
// result is discarded; arm arms or cancels the delayed (`after`) timers, and runs
// only when the effects schedule or cancel one — the kernel Scheduler reads the
// clock unconditionally on Absorb, so skipping the call for a timer-free transition
// keeps a non-timer machine free of clock reads; absorb starts and stops the
// services, and a nil absorb is the settle path, where the ServiceRunner absorbed
// the effects itself as it settled, so handing them to it again would arm each
// service it starts a second time, where replay arms it once.
//
// Live and replay must share the sequence because a replay has to take the clock
// reads the live run took, with the same drivers in the same state around each one,
// for the readings a Record journals and the timer deadlines a checkpoint carries to
// come out as the live run's did: one path arming in another order could leave a
// recovered or reconstructed instance whose timers and services disagree with the
// journal the live run wrote. Actor absorption stays with the live callers, since a
// replay runs no actor: Recover spawns the actors of the states it ends in.
func armEffects(
	ctx context.Context,
	forget func([]state.Effect),
	arm func(context.Context, []state.Effect),
	absorb func(context.Context, []state.Effect),
	effects []state.Effect,
) {
	forget(effects)
	if hasTimerEffect(effects) {
		arm(ctx, effects)
	}
	if absorb != nil {
		absorb(ctx, effects)
	}
}

// absorbDrivers feeds a transition's effects into every wired host driver so the
// durable seams compose: the scheduler arms or cancels delayed (`after`) timers (and
// the Handle's timer table mirrors their deadlines for checkpointing), the service
// runner starts or stops invoked services, and the actor system spawns or stops
// child-machine actors. It is the absorb Fire calls for the effects its event produced,
// so a forwardTo forwards that event; a settle's go through absorbSettle. Absorbing a
// driver's effects is a no-op when that driver is not wired or the effects name none
// of its kind. Its timers and services go through armEffects, the sequence replay
// shares, and its actors follow, as a settle's do.
func (h *Handle[S, E, C]) absorbDrivers(ctx context.Context, event any, effects []state.Effect) {
	armEffects(ctx, h.forgetServices, h.absorbTimers, h.absorbIntoServices, effects)
	h.absorbActors(ctx, event, effects, nil)
}

// absorbSettle is absorbDrivers for the effects of a service settle's own Fire, so a
// state the settle enters arms whatever it declares, such as a service whose onDone
// spawns an actor. event is the event the settle routed its outcome through, so a
// forwardTo on the transition it drove forwards that event, not nil. The
// ServiceRunner absorbed those effects itself as it settled, so absorbSettle passes
// armEffects a nil services seam, which would otherwise arm each service it starts a
// second time, where replay arms it once: it forgets the settled services and parked
// results the effects start or stop, and arms the timers, then the actors, in
// armEffects' order.
func (h *Handle[S, E, C]) absorbSettle(ctx context.Context, event any, effects []state.Effect) {
	armEffects(ctx, h.forgetServices, h.absorbTimers, nil, effects)
	h.absorbActors(ctx, event, effects, nil)
}

// absorbIntoServices is the services seam armEffects takes: it hands the effects to
// the service runner, which starts and stops the services they name, when one is
// wired. absorbServices calls it, forgetting first, for the tick path, whose
// timers the scheduler armed itself.
func (h *Handle[S, E, C]) absorbIntoServices(ctx context.Context, effects []state.Effect) {
	if h.svc != nil {
		h.svc.Absorb(ctx, effects)
	}
}

// absorbServices feeds a transition's effects into the service runner, forgetting the
// settled services and parked results of each service the effects start or stop. Tick
// calls it for each timer transition it fired, whose timers the scheduler already
// armed, before absorbActors for any of them: a timer that leaves a state stops its
// services, and one that enters a state starts them, as a Fire does.
func (h *Handle[S, E, C]) absorbServices(ctx context.Context, effects []state.Effect) {
	h.forgetServices(effects)
	h.absorbIntoServices(ctx, effects)
}

// absorbActors feeds the effects event's transition produced into the actor system,
// which stops and spawns its actors and routes the parent's messages, so a forwardTo
// forwards event; a nil event, as a settle's absorb passes, forwards nothing. An actor
// it spawns can drive a parent Fire at once, so a caller absorbs every service of the
// step first (see absorbServices): the parent Fire then stops a service the step
// started, as it does after a Fire and on replay.
//
// absorbActors skips a state's spawn whose activation has ended by the time the system
// would take it: the actor would run for a state that isn't active, which Recover,
// spawning the actors of the configuration it ends in, never runs. That's so when a
// parent Fire an earlier spawn drove left the state, as when one region's actor sends
// the parent a message that exits another region's state (see parentFires.left), so
// absorbActors feeds the system one effect at a time. It's so too when a later effect
// of the step stops the actor (see stoppedLater): one in effects, or in later, the
// effects a later call of the same step absorbs, as when a later timer of a Tick
// leaves the state. And it's so when a parent Fire stopped the actor explicitly, while
// its state stayed active (see parentFires.fireStopped): a Recover replays the Fire
// before it respawns, so it ends the actor, and the live Handle must not run it. Every
// skipped spawn is noted as stopped (see actorLifecycle.stopped), so the journal
// records the actor ended rather than unstarted, and a Recover doesn't run its
// behavior fresh. A spawn the step's effects then make for a new activation of the
// state isn't skipped, unless a parent Fire left that one too: a StopActor for the
// actor that precedes it in the effects the step absorbs supersedes an explicit stop a
// Fire noted (see parentFires.spent).
func (h *Handle[S, E, C]) absorbActors(ctx context.Context, event any, effects, later []state.Effect) {
	if h.actors == nil {
		return
	}
	defer h.actorFires.driving(ctx)()
	for i := range effects {
		switch eff := effects[i].(type) {
		case state.SpawnActor:
			if h.actorFires.left(eff) || stoppedLater(eff, effects[i+1:], later) || h.actorFires.fireStopped(eff) {
				one := effects[i : i+1 : i+1]
				h.actorFires.attempt(one)
				h.actorFires.stoppedSpawn(one)
				continue
			}
		case state.ForwardEvent:
			// The actor system would deliver a nil event to the target.
			if event == nil {
				continue
			}
		case state.StopActor:
			// A stop the step absorbs for an actor supersedes one a parent Fire noted
			// for it: the activation that stop ended is over, and a spawn of the actor
			// that follows is for a new activation of its state.
			h.actorFires.spent(eff.ID)
		}
		one := effects[i : i+1 : i+1]
		h.actorFires.attempt(one)
		h.actors.AbsorbFor(ctx, event, one)
	}
}

// absorbParentFire arms or cancels the timers and services a parent Fire the actor
// system drove declares, which the system itself leaves alone: the state an actor's
// onDone, onError or message enters runs its timers and services, as one a Fire enters
// does. It takes armEffects' sequence, which replayArm takes for the same Fire, so
// the clock reads match. ctx is the context of the step that drove the system.
func (h *Handle[S, E, C]) absorbParentFire(ctx context.Context, effects []state.Effect) {
	armEffects(ctx, h.forgetServices, h.absorbTimers, h.absorbIntoServices, effects)
}

// absorbTimers arms or cancels the step's delayed (`after`) timers on the kernel
// scheduler and mirrors the same arming into the Handle's own timer table, so each
// armed timer's absolute deadline is available to persist at a checkpoint. It must
// be called only for a step that scheduled or canceled a timer (hasTimerEffect),
// matching the kernel Scheduler's own unconditional clock read.
//
// The kernel Scheduler.Absorb reads the recording clock exactly once — that
// reading is the `now` it computes every deadline against — and the reading lands
// in the recording clock's buffer. The Handle captures it by noting the buffer's
// length (markBuf) before the Absorb and reading the entry the Absorb appended
// (armReadingAt), both under the clock mutex, so the durable table mirrors the
// scheduler's deadlines with no extra clock read (an extra read would corrupt the
// recorded sequence) and stays correct against a concurrent timer-goroutine
// Now(). When no recording clock is wired the Handle falls back to a direct clock
// read, keeping the table correct off the recording path.
func (h *Handle[S, E, C]) absorbTimers(ctx context.Context, effects []state.Effect) {
	before := -1
	if h.recClock != nil {
		before = h.recClock.markBuf()
	}
	h.sched.Absorb(ctx, effects)
	now := h.armNow(before)
	for _, eff := range effects {
		switch e := eff.(type) {
		case state.ScheduleAfter:
			if h.timers == nil {
				h.timers = map[string]pendingTimer{}
			}
			h.timers[e.ID] = pendingTimer{id: e.ID, due: now.Add(e.Delay), event: e.Event}
		case state.CancelScheduled:
			delete(h.timers, e.ID)
		}
	}
}

// armNow returns the clock instant the just-completed Scheduler.Absorb computed its
// deadlines against: the clock read the Absorb appended to the recording clock's
// buffer at index before, captured under the clock mutex so the Handle's timer
// table mirrors the scheduler without a second clock read. It falls back to a
// fresh clock read only when no recording clock is wired (off the recording path).
func (h *Handle[S, E, C]) armNow(before int) time.Time {
	if before >= 0 && h.recClock != nil {
		if now, ok := h.recClock.armReadingAt(before); ok {
			return now
		}
	}
	return h.runner.cfg.clock.Now()
}

// dropUnscheduled removes from timers each one sched no longer holds.
func dropUnscheduled[S comparable, E comparable, C any](timers map[string]pendingTimer, sched *state.Scheduler[S, E, C]) {
	for id := range timers {
		if !sched.HasPending(id) {
			delete(timers, id)
		}
	}
}

// forgetServices drops from the settled services and the parked results each service
// effects start or stop (see forgetSettled).
func (h *Handle[S, E, C]) forgetServices(effects []state.Effect) {
	forgetSettled(h.settled, effects)
	forgetSettled(h.parked, effects)
}

// forgetSettled removes from settled each service effects start or stop: a state that
// declares it was entered or exited, so the service is new or gone. It forgets parked
// results the same way: a stopped service's parked result is discarded, and a service
// started again runs its ServiceFn. The Handle and the replay mirror call it for both
// maps at once, through forgetServices and armMirror.forget.
func forgetSettled[V any](settled map[string]V, effects []state.Effect) {
	if len(settled) == 0 {
		return
	}
	for _, eff := range effects {
		switch e := eff.(type) {
		case state.StartService:
			delete(settled, e.ID)
		case state.StopService:
			delete(settled, e.ID)
		}
	}
}

// Instance returns the underlying kernel Instance the Handle wraps, for reads
// such as Configuration, Snapshot, or Current. Drive it through the Handle's Fire
// (or the Runner's) so steps continue to be recorded; firing the bare Instance
// bypasses durability. It's outside the Handle's step lock, so read it only while no
// step is running, or use View. After ErrHandleFailed it shows state the journal may
// not hold.
func (h *Handle[S, E, C]) Instance() *state.Instance[S, E, C] { return h.inst }

// View runs fn with the live instance while it holds the Handle's step lock, so the
// read can't race a step on another goroutine. fn must not call back into the Handle,
// and must not keep the instance past its return. View returns ctx's error if ctx ends
// before the lock is free, ErrReentrantStep if ctx is a step's own context, and
// ErrHandleFailed once the Handle has failed, without running fn.
func (h *Handle[S, E, C]) View(ctx context.Context, fn func(*state.Instance[S, E, C])) error {
	if err := h.acquire(ctx); err != nil {
		return err
	}
	defer h.release()
	if err := h.refuse(ctx); err != nil {
		return err
	}
	fn(h.inst)
	return nil
}

// ID returns the InstanceID the Handle records under.
func (h *Handle[S, E, C]) ID() InstanceID { return h.id }

// Start creates and registers a fresh durable instance: it casts the machine on
// input, persists a baseline checkpoint so the instance is loadable from the
// first step, and returns a live Handle. Cast options (for example
// state.WithInitialState) configure the initial configuration. Starting an
// InstanceID that already exists in the Store reports ErrInstanceExists rather
// than clobbering its recorded baseline.
//
// Start arms the initial state's `after` timers and carries them in the baseline, so a
// Tick fires them and recovery re-arms them. It arms them even when the initial entry
// failed, as it already starts that state's services and actors.
//
// If a context ending (ctx's, or one middleware derived from it) refuses a parent Fire
// an initial actor drove, such as a failed spawn's onError, Start returns an error
// wrapping the context's error and no Handle. The baseline is recorded by then, so
// Recover the instance rather than Start it again. A ctx that ends with no Fire refused
// doesn't fail Start.
//
// Start applies the initial entry's domain effects before the baseline write, and only
// if the entry succeeded: a failed entry still returns a Handle and a nil error, and
// Instance().InitialErr reports it. They're at-least-once, unlike a step's: a handler failure or a
// failed baseline write leaves no instance, so calling Start again re-applies every
// effect, as does a crash before the baseline. Overlapping Starts on one id, including a
// stale owner's, each apply them before the Store refuses all but one. To dedupe, key on
// EffectInstance plus the effect id. A handler wired only at Recover never sees them.
// With an effect handler wired, Start refuses a Store that isn't a DispatchStore with
// ErrNoDispatchStore, before it reads or writes the Store or calls the handler.
func (r *Runner[S, E, C]) Start(ctx context.Context, id InstanceID, input C, opts ...state.CastOption[S]) (*Handle[S, E, C], error) {
	if err := r.checkDispatchStore(id); err != nil {
		return nil, err
	}
	if _, _, err := r.store.Load(ctx, id); err == nil {
		return nil, fmt.Errorf("%w: %q", ErrInstanceExists, id)
	} else if !errors.Is(err, ErrInstanceNotFound) {
		return nil, fmt.Errorf("durable: probing instance %q: %w", id, err)
	}

	// Install the recording clock so the readings the delayed-transition scheduler
	// takes during a step are journaled for replay. The clock seam is wired at Cast
	// (WithClock); the scheduler reads it when arming and ticking timers.
	buf := make([]state.JournalEntry, 0)
	recClock := newRecordingClock(r.cfg.clock, &buf)
	// Force unbounded full-trace history: the runner journals each step's Trace
	// (notably the EventPayload) and derives the checkpoint snapshots from the
	// instance's retained Trace history, so a recover can replay it
	// byte-identically. WithUnboundedHistory elevates to full trace and retains every
	// step; it is prepended so a caller's opts cannot downgrade it.
	castOpts := append([]state.CastOption[S]{state.WithClock[S](recClock), state.WithUnboundedHistory[S]()}, opts...)
	inst := r.machine.Cast(input, castOpts...)

	// Arm the timers of the state the instance starts in, and carry their deadlines in
	// the baseline, which is what a recovery re-arms them from. The arming clock read
	// belongs to no step, so it doesn't reach the first Record.
	initial := inst.InitialEffects()
	sched := state.NewScheduler(inst)
	timers := map[string]pendingTimer{}
	if hasTimerEffect(initial) {
		sched.Absorb(ctx, initial)
		reads := recClock.drain()
		if n := len(reads); n > 0 {
			mirrorArmed(timers, initial, time.Unix(0, reads[n-1].ClockUnixNano).UTC())
		}
	}

	// Encode a baseline checkpoint at baselineStep (below the first fired step), so the
	// instance is reconstructable from the Store before any event is fired. The baseline
	// is the cast snapshot; the tail then accumulates fired steps on top of it. Encoding
	// comes before the effects, so an instance that can't be encoded applies none.
	snap, err := state.MarshalSnapshot(inst.Snapshot())
	if err != nil {
		return nil, fmt.Errorf("durable: marshaling start snapshot for %q: %w", id, err)
	}
	// Wrap the baseline snapshot in a checkpoint envelope, with the timers Start armed, so
	// every checkpoint a recover loads carries the same durable envelope shape.
	baseEnv, err := marshalCheckpoint(checkpointEnvelope{Snapshot: snap, Format: journalFormat}, timers)
	if err != nil {
		return nil, fmt.Errorf("durable: marshaling start checkpoint envelope for %q: %w", id, err)
	}
	// Apply the initial entry's domain effects before the instance exists: a handler
	// failure then leaves nothing behind, so the caller can Start again. Nothing can
	// re-derive these effects after the baseline, so they're at-least-once. An entry that
	// failed applies none, as a failed Fire dispatches none.
	if inst.InitialErr() == nil {
		if err := r.applyStartEffects(ctx, id, dispatchableEffects(baselineStep, initial)); err != nil {
			return nil, err
		}
	}

	if err := r.store.Checkpoint(ctx, id, baseEnv, baselineStep, WithCheckpointFence(r.cfg.fence)); err != nil {
		return nil, fmt.Errorf("durable: checkpointing start baseline for %q: %w", id, err)
	}

	// Install the invoked-service host driver and arm the initial configuration's
	// services, so a service declared on the very first state is in flight before
	// the first RunService. The service buffer journals each settled outcome for
	// replay. A machine with no service registry wired runs no services and records
	// no service entries.
	starts := inst.StartEffects()
	svcBuf := make([]state.JournalEntry, 0)
	svc, svcJSON := r.newServiceRunner(inst)
	if svc != nil {
		svc.Absorb(ctx, starts)
	}

	// Install the child-machine actor host driver and spawn the initial
	// configuration's actors, so an actor declared on the very first state is running
	// before the first DeliverToActor. The actor buffer journals each parent
	// transition a delivery drives for replay. A machine with no actor palette wired
	// spawns no actor and records no actor entries. A parent Fire a starting actor
	// drives arms its state's timers and services on the Handle's drivers.
	actors, actorFires := r.newActorSystem(inst)
	h := &Handle[S, E, C]{
		runner:     r,
		id:         id,
		inst:       inst,
		nextStep:   0,
		sched:      sched,
		recClock:   recClock,
		timers:     timers,
		svc:        svc,
		svcBuf:     &svcBuf,
		svcJSON:    svcJSON,
		actors:     actors,
		actorFires: actorFires,
		lock:       make(chan struct{}, 1),
		out:        outbox{dispatching: map[int]struct{}{}, checkpointed: baselineStep},
	}
	// The spawns go through absorbActors, so an actor whose state a starting actor's
	// message left doesn't spawn, as for Fire: Recover, replaying that message, never
	// spawns it.
	if actors != nil {
		actorFires.arm = h.absorbParentFire
		h.absorbActors(ctx, nil, starts, nil)
	}
	// A parent Fire a starting actor drove (a message it sent as it started, or a failed
	// spawn's onError) applied to the instance after its baseline, so the first step
	// journals it, ahead of its own work. One a context's ending refused never applied,
	// and replaying it under a live context would apply it, so Start fails: Recover
	// starts from the baseline. A context that ended with no Fire refused cost nothing.
	startFires := actorFires.take()
	if refused := refusedByContext(parentFireErrs(startFires)...); refused != nil {
		return nil, fmt.Errorf("durable: starting %q: %w", id, refused)
	}
	// An actor a starting actor drove settled with an outcome that won't record: its
	// settle aborted, firing nothing, so the instance saw nothing for it. Start fails,
	// as for a refused Fire — but the baseline checkpoint is already written, so a
	// retry Start on the id returns ErrInstanceExists: the retry is a Recover from
	// the baseline, which re-runs the spawns and aborts the same way, until the
	// decoder is fixed.
	if abort := actorFires.takeAborts(); abort != nil {
		return nil, fmt.Errorf("durable: starting %q: %w", id, abort)
	}
	// The actors that started are seen running, so one later stopped counts as ended.
	h.seen = map[string]bool{}
	if actors != nil {
		for _, id := range actors.IDs() {
			h.seen[id] = true
		}
	}
	h.pending = startFires
	return h, nil
}

// newServiceRunner builds the kernel host driver for invoked services bound to
// inst, or nil when no service registry was wired (a purely event/timer-driven
// machine invokes none), and the holder of the JSON each settle decodes.
func (r *Runner[S, E, C]) newServiceRunner(inst *state.Instance[S, E, C]) (*state.ServiceRunner[S, E, C], *settledJSON) {
	if r.cfg.serviceReg == nil {
		return nil, nil
	}
	settled := &settledJSON{}
	return state.NewServiceRunner(inst, r.cfg.serviceReg).WithResultTransform(replayableOutcome(r.cfg.eventDataDecoder, r.cfg.resultAliases, r.cfg.maxResult, r.names, settled, serviceSettleEntry[E], "service result", "service error")), settled
}

// newActorSystem builds the kernel host driver for child-machine actors bound to
// inst, registering each behavior in the configured palette, and the collector of the
// parent Fires it drives. Both are nil when no actor palette was wired (a machine
// that spawns no actor needs none).
//
// The system settles through the same transform the ServiceRunner does (see
// replayableOutcome), so an actor's output reaches the parent decoded for its onDone
// event, live as a replay of the recorded JSON does, and an error arrives as an error
// with the message a Store keeps. The transform caps a live outcome at
// WithMaxResultBytes: done-data over it settles as the actor's failure — its onError
// routes an error wrapping ErrResultTooLarge, escalating when none is declared — so
// the refusal lands before the outcome drives the parent, not at Append after it.
// The transform runs only when the settle routes a
// completion (see WithSettleTransform), so one that routes nothing — a spawn with no
// onDone for its outcome — consults no decoder, aborts nothing and journals nothing.
// The wrapper hands the JSON the transform decoded to
// the collector — the Fire it is about to drive journals it — and the system's
// WithSettleAbortObserver notes every abort a settle reports, after the system's
// own staleness recheck, so the step driving the system fails the Handle and the
// actor runs again on Recover: an actor outcome is never parked, as a service
// result can be. A settle the system suppresses — one whose actor was stopped,
// settled or respawned under it while its transform ran — reports no abort, so it
// fails no Handle.
func (r *Runner[S, E, C]) newActorSystem(inst *state.Instance[S, E, C]) (*state.ActorSystem[S, E, C], *parentFires[S]) {
	if len(r.cfg.actorPalette) == 0 {
		return nil, nil
	}
	fires := &parentFires[S]{}
	sys := state.NewActorSystem(inst).WithParentFireObserver(fires.note).
		WithActorInspector(state.InspectorFunc(fires.inspect)).
		// The observer reports an abort only once the system has rechecked the actor
		// under its lock, so a settle the system suppressed — a stale one, or a loser
		// to the settle still in flight — notes no abort and fails no Handle.
		WithSettleAbortObserver(func(sa state.SettleAbort[E]) { fires.aborted(sa.Abort) })
	settleJSON := &settledJSON{}
	outcome := replayableOutcome(r.cfg.eventDataDecoder, r.cfg.resultAliases, r.cfg.maxResult, r.names, settleJSON, actorSettleEntry[E], "actor done-data", "actor error")
	sys.WithSettleTransform(func(event E, output any, err error) (any, error, error) {
		out, outErr, abort := outcome(event, output, err)
		if abort == nil {
			// An error outcome leaves nothing here, which clears whatever a settle that
			// fired nothing — one whose actor was respawned under it while its transform
			// ran — left. A settle that routes nothing runs no transform at all, so it
			// leaves nothing to clear.
			fires.settling(settleJSON.take())
		}
		return out, outErr, abort
	})
	for src, behavior := range r.cfg.actorPalette {
		sys.Register(src, behavior)
	}
	return sys, fires
}

// notedFire is one parent Fire the actor system drove, with the JSON and Go type the
// settle that drove it decoded (see replayableOutcome): set when the Fire settled its
// actor, so the journal records the bytes the live settle decoded. A Fire that carried
// no settle — a message an actor sent, a failed spawn's onError — holds none.
type notedFire[S comparable] struct {
	pf state.ParentFire[S]
	// settled is the outcome the settle decoded, its JSON and Go type, which the
	// journal records for the settle's onDone fire; empty for every other Fire.
	settled recordedResult
}

// parentFires collects the parent Fires an actor system drives, so the step that drove
// them can check and record them, and the actors it spawned, so an actor spawned and
// stopped inside one step still counts as having run. It also holds, per settle, the
// JSON the settle's transform decoded — the transform sets it (see newActorSystem)
// and note takes it, so each settled Fire journals the bytes its own settle decoded —
// and the aborts the transforms returned, which the driving step fails the Handle on.
type parentFires[S comparable] struct {
	// arm, when set, arms the timers and services a parent Fire's effects declare, as a
	// host Fire's absorb does: the actor system handles only their actors. It's set
	// before any spawn and runs on the goroutine driving the system, with the context
	// driving names.
	arm func(ctx context.Context, effects []state.Effect)

	mu        sync.Mutex
	ctx       context.Context // the context of the step driving the system, for arm
	fires     []notedFire[S]
	settled   recordedResult  // the JSON and Go type the settle routing the next Fire decoded
	aborts    []error         // the aborts the settles since the last takeAborts returned
	spawned   map[string]bool // actors whose latest spawn this step started
	attempted map[string]bool // actors the system was asked to spawn this step
	failed    map[string]bool // actors whose latest spawn failed and whose declared onError applied, or was refused for a reason other than a context ending
	respawned map[string]bool // actors whose latest spawn was a respawn of one running at the journal's end, whose start the journal holds
	stopped   map[string]bool // actors whose spawn this step skipped for a stop, so the journal records them ended rather than unstarted (see absorbActors)
	exited    map[string]bool // the states, by label, a parent Fire noted since the last take exited: a spawn one declares is for an activation that ended (see left)
	// stoppedByFire holds the actors a parent Fire's effects stopped since the last
	// take. A spawn of one the step hasn't absorbed yet is for an activation the stop
	// ended, so absorbActors skips it and notes it stopped, as a Recover, which replays
	// the Fire before it respawns, ends the actor. A StopActor the step absorbs for the
	// actor later supersedes the mark (see spent): the spawn after it is for a new
	// activation of its state, which the stop didn't end.
	stoppedByFire map[string]bool
}

// actorLifecycle is what a step did to the actors: the ones it asked the system to
// spawn, and of those, the ones that started, failed with an onError the journal holds,
// were respawned, so the journal already holds their start, or were stopped instead of
// started, so the journal records them ended.
type actorLifecycle struct {
	spawned, attempted, failed, respawned, stopped map[string]bool
}

// empty reports whether the step did nothing to the actors.
func (l actorLifecycle) empty() bool {
	return len(l.attempted) == 0 && len(l.spawned) == 0 && len(l.failed) == 0 && len(l.respawned) == 0 && len(l.stopped) == 0
}

// attempt notes the actors effects ask the system to spawn.
func (p *parentFires[S]) attempt(effects []state.Effect) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, eff := range effects {
		if sp, ok := eff.(state.SpawnActor); ok {
			if p.attempted == nil {
				p.attempted = map[string]bool{}
			}
			p.attempted[sp.ID] = true
			// The latest attempt decides: until it starts, the actor hasn't run again.
			delete(p.spawned, sp.ID)
			delete(p.failed, sp.ID)
			delete(p.respawned, sp.ID)
			delete(p.stopped, sp.ID)
		}
	}
}

// respawning notes the actors effects respawn: each was running at the journal's end,
// so the journal holds every parent Fire its start drove, even if this spawn fails.
// Call it after attempt, which forgets the mark. It's safe on a nil collector.
func (p *parentFires[S]) respawning(effects []state.Effect) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, eff := range effects {
		if sp, ok := eff.(state.SpawnActor); ok {
			if p.respawned == nil {
				p.respawned = map[string]bool{}
			}
			p.respawned[sp.ID] = true
		}
	}
}

// takeLifecycle returns what the steps since the last call did to the actors, and
// forgets it. It's safe on a nil collector, which has none.
func (p *parentFires[S]) takeLifecycle() actorLifecycle {
	if p == nil {
		return actorLifecycle{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	lc := actorLifecycle{spawned: p.spawned, attempted: p.attempted, failed: p.failed, respawned: p.respawned, stopped: p.stopped}
	p.spawned, p.attempted, p.failed, p.respawned, p.stopped = nil, nil, nil, nil, nil
	return lc
}

// inspect notes each actor the system spawned. The system reports a spawn only once
// the actor started, so a spawn that failed isn't noted.
func (p *parentFires[S]) inspect(ev state.InspectionEvent) {
	if ev.Kind != state.InspectActor || ev.ActorPhase != state.ActorSpawned {
		return
	}
	p.mu.Lock()
	if p.spawned == nil {
		p.spawned = map[string]bool{}
	}
	p.spawned[ev.ActorID] = true
	p.mu.Unlock()
}

func (p *parentFires[S]) note(pf state.ParentFire[S]) {
	p.mu.Lock()
	// The transform of the settle routing this Fire left the JSON it decoded (see
	// newActorSystem); take it, so the Fire journals the bytes its own settle decoded.
	// A Fire no settle drove leaves whatever a settle that fired nothing left — one
	// whose actor was respawned under it while its transform ran, since a settle that
	// routes nothing runs no transform — which the next settle's transform overwrites.
	nf := notedFire[S]{pf: pf, settled: p.settled}
	p.settled = recordedResult{}
	p.fires = append(p.fires, nf)
	// A spawn whose onError applied, or was refused for any reason other than a
	// context ending — a failing guard, or the parent's current state declaring no
	// transition for the onError — is handled: the journal holds the onError or its
	// refusal, and a retry would run the behavior again. One a context's ending refused
	// isn't: the step that drove it recorded nothing. A spawn that declared no onError
	// at all escalates rather than firing, which #268's has-onError flag made possible
	// and which let #250 drop the stopgap that once told the two apart by the refusal
	// alone; no Fire reports it, so it stays unstarted and a later Recover retries it.
	if pf.SpawnFailed && !isContextErr(pf.Result.Err) {
		if p.failed == nil {
			p.failed = map[string]bool{}
		}
		p.failed[pf.ActorID] = true
	}
	// A parent Fire that leaves a state stops its actors (see left): the states its
	// trace reports it exited, which a durable instance always records (see Start and
	// Recover), mark every spawn one declares as for an activation that ended. A failed
	// Fire marks none: its trace names the states its exit cascade began — recorded
	// before the exit actions ran — but the failure left the configuration unchanged, so
	// every state it names stayed active, and a spawn one declares isn't for an
	// activation that ended. Its effects can also stop an actor explicitly, while the
	// actor's state stays active (see stoppedByFire); a failed Fire emits no effects (the
	// kernel returns none on every failure path), so that scan needs no such guard.
	if nf.pf.Result.Err == nil {
		for _, s := range nf.pf.Result.Trace.ExitedStates {
			if p.exited == nil {
				p.exited = map[string]bool{}
			}
			p.exited[s] = true
		}
	}
	for _, eff := range nf.pf.Result.Effects {
		if e, ok := eff.(state.StopActor); ok {
			if p.stoppedByFire == nil {
				p.stoppedByFire = map[string]bool{}
			}
			p.stoppedByFire[e.ID] = true
		}
	}
	ctx := p.ctx
	p.mu.Unlock()
	if p.arm != nil {
		if ctx == nil {
			ctx = context.Background()
		}
		p.arm(ctx, nf.pf.Result.Effects)
	}
	// The system absorbs a parent Fire's effects next, which spawns what they declare.
	p.attempt(nf.pf.Result.Effects)
}

// settling records the JSON and Go type a settle decoded, which the Fire it is about
// to drive notes with itself. It's safe on a nil collector.
func (p *parentFires[S]) settling(r recordedResult) {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.settled = r
	p.mu.Unlock()
}

// aborted notes an abort the system's WithSettleAbortObserver reported: the settle
// that returned it fired nothing and left its actor running, and the system has
// already rechecked the actor under its lock, so the step driving the system fails
// the Handle and records nothing, and a
// recovered Handle runs the actor again. It's safe on a nil collector.
func (p *parentFires[S]) aborted(err error) {
	if p == nil || err == nil {
		return
	}
	p.mu.Lock()
	p.aborts = append(p.aborts, err)
	p.mu.Unlock()
}

// takeAborts returns the aborts the settles since the last call returned, joined, and
// forgets them; nil when none aborted. It's safe on a nil collector, which holds none.
func (p *parentFires[S]) takeAborts() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var err error
	if len(p.aborts) > 0 {
		err = errors.Join(p.aborts...)
		p.aborts = nil
	}
	return err
}

// driving notes ctx as the context of the step about to drive the system, so arm gets
// it, and returns the func that restores the one before. It's safe on a nil collector.
func (p *parentFires[S]) driving(ctx context.Context) (restore func()) {
	if p == nil {
		return func() {}
	}
	p.mu.Lock()
	prev := p.ctx
	p.ctx = ctx
	p.mu.Unlock()
	return func() {
		p.mu.Lock()
		p.ctx = prev
		p.mu.Unlock()
	}
}

// take returns the Fires noted since the last take, in fire order, and forgets them.
// It's safe on a nil collector, which has none.
func (p *parentFires[S]) take() []notedFire[S] {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	fires := p.fires
	p.fires, p.exited, p.stoppedByFire = nil, nil, nil
	return fires
}

// left reports whether a parent Fire noted since the last take left the state that
// declares sp, so sp, a spawn a step's own transitions produced before that Fire, is
// for an activation of the state that has ended: the Fire exited the state, stopping
// its actors. Spawning it would run an actor for a state that isn't active, or, if a
// later Fire entered the state again, a second time for one activation, when that Fire
// spawned its own. An explicit StopActor a Fire's effects holds doesn't mark the state
// left: the state stays active, and a spawn of it the step absorbs later, for a new
// activation the stop didn't end, runs — the stop ends only the spawns that were
// pending when the Fire noted it (see stoppedByFire). A dynamic spawn, which declares
// no state, is never left. It's safe on a nil collector.
func (p *parentFires[S]) left(sp state.SpawnActor) bool {
	if p == nil || sp.State == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exited[sp.State]
}

// fireStopped reports whether a parent Fire noted since the last take stopped sp's
// actor while its state stayed active, so sp, a spawn the step hasn't absorbed yet, is
// for an activation the stop ended: skipping it keeps the live Handle in step with a
// Recover, which replays the Fire before it respawns, and so ends the actor. A dynamic
// spawn, which declares no state, is never stopped this way, as for stoppedLater. It's
// safe on a nil collector.
func (p *parentFires[S]) fireStopped(sp state.SpawnActor) bool {
	if p == nil || sp.State == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stoppedByFire[sp.ID]
}

// spent forgets the mark a parent Fire's stop left on an actor: the step has absorbed
// a StopActor for it since, so the activation the stop ended is over, and a spawn of it
// that follows is for a new activation of its state, which the mark must not skip. It's
// safe on a nil collector.
func (p *parentFires[S]) spent(id string) {
	if p == nil {
		return
	}
	p.mu.Lock()
	delete(p.stoppedByFire, id)
	p.mu.Unlock()
}

// stoppedSpawn notes the actors effects ask the system to spawn as stopped instead of
// started: the step was asked for them, and stopped them, so the journal records them
// ended rather than unstarted, and a Recover doesn't run their behavior fresh. Call it
// after attempt, which forgets the mark. It's safe on a nil collector.
func (p *parentFires[S]) stoppedSpawn(effects []state.Effect) {
	if p == nil {
		return
	}
	p.mu.Lock()
	for _, eff := range effects {
		if sp, ok := eff.(state.SpawnActor); ok {
			if p.stopped == nil {
				p.stopped = map[string]bool{}
			}
			p.stopped[sp.ID] = true
		}
	}
	p.mu.Unlock()
}

// stoppedLater reports whether a StopActor for sp's actor follows sp in the effects a
// step absorbs after it, rest of them, then later: the activation of the state that
// spawns it ends within the step, so the actor would run for a state that isn't active
// once the step ends. A dynamic spawn, which declares no state, is never stopped this
// way: Recover doesn't spawn one either way.
func stoppedLater(sp state.SpawnActor, rest, later []state.Effect) bool {
	if sp.State == "" {
		return false
	}
	for _, effects := range [][]state.Effect{rest, later} {
		for _, eff := range effects {
			if stop, ok := eff.(state.StopActor); ok && stop.ID == sp.ID {
				return true
			}
		}
	}
	return false
}

// errsOf returns each item's error, nil ones included, as err names it, so the two
// error lists a step collects — its results' (resultErrs) and the parent Fires it
// drove (parentFireErrs) — share one loop over their two element types.
func errsOf[T any](items []T, err func(T) error) []error {
	errs := make([]error, len(items))
	for i := range items {
		errs[i] = err(items[i])
	}
	return errs
}

// parentFireErrs returns each parent Fire's error, nil ones included.
func parentFireErrs[S comparable](fires []notedFire[S]) []error {
	return errsOf(fires, func(f notedFire[S]) error { return f.pf.Result.Err })
}

// Fire drives one event through a durable instance identified by id, loading and
// replaying it from the Store first, then recording the step. Handle.Fire describes
// how a state.WithEventData payload is handled, and when it's refused. Loading can
// return ErrEffectDispatch before the event fires, as Recover can, or ErrNoDispatchStore
// for an effect handler with a Store that isn't a DispatchStore. It is the
// stateless entry point (no Handle required); for a hot path that fires many
// events in sequence, hold a Handle from Start or Recover and use Handle.Fire to
// avoid reloading between steps. Calls on one id aren't serialized, and must not overlap
// each other or a live Handle.
func (r *Runner[S, E, C]) Fire(ctx context.Context, id InstanceID, event E, opts ...state.FireOption) (state.FireResult[S], error) {
	h, err := r.recover(ctx, id)
	if err != nil {
		return state.FireResult[S]{}, err
	}
	return h.Fire(ctx, event, opts...)
}

// Fire drives one event through the Handle's live instance and records the step:
// it Fires the kernel, appends a Record carrying the driving event at the
// step's ordinal (write-ahead, before returning), and — when the
// checkpoint policy is due — persists a full Snapshot and compacts the tail. A
// kernel transition error journals nothing (no step was produced) and is
// returned to the caller. A failed checkpoint returns the result and that error: the
// step is recorded and its effects sent, the Handle carries on, and the next step the
// policy makes due checkpoints. A checkpoint this step wrote for an earlier one, which
// failed because ctx ended, isn't reported, since this step succeeded. If another
// goroutine failed the Handle while this step was recording, Fire returns
// ErrHandleFailed saying the step was recorded; Recover sends its effects. It applies
// the step's domain effects after the append and before any checkpoint; a failed
// dispatch fails the Handle with ErrHandleFailed.
//
// A Fire the kernel refuses, because ctx ended or for any other reason, returns that
// error, records nothing and leaves the Handle usable. When the event applies, an actor
// the step spawned can fail and route its onError through the instance; if a context
// ending, ctx or one derived from it, refuses that onError, Fire fails the Handle with
// ErrHandleFailed and records nothing, though the event applied. Recover restores the
// state from before the event, so fire it again on the recovered Handle, and don't act
// on the result Fire returned with that error. Only a parent Fire a context refused fails
// the step: a Fire that drove none records, even if ctx ends after the kernel applied
// it. A message to an actor, or an actor's start, that the actor refused because ctx
// ended is lost, as actor deliveries are across Recover; failing the step would have the
// retry run the actors' behaviors, and their side effects, again. A panic in host code
// during the step fails the Handle, then reaches the caller: recover it, then Drain and
// Recover as for ErrHandleFailed.
//
// A forwardTo on the event's transition forwards the event to the actor it names.
//
// A state.WithEventData payload reaches the transition's Assign as the Runner's
// EventDataDecoder rebuilds it from the payload's JSON form, live and on replay alike, so
// both see the same value. Decode it as the type the caller passed: a payload that
// decodes as another type refuses the Fire with ErrEventDataEncoding before the kernel
// runs. The default decoder gives JSON's own form, so it refuses a struct or an int
// until WithEventDataDecoder covers that event. An error arrives
// as an error with the same message, with any invalid UTF-8 replaced, though errors.Is
// no longer matches it. Keep its message, not the error, in context: a checkpoint turns
// an error into a map, and Recover fails on an error-typed field. A payload that can't
// take this form, an error whose Error panics (such as a typed nil), or one over
// WithMaxEventDataBytes, also refuses the Fire with ErrEventDataEncoding before the
// kernel runs. A Fire whose driving event and payload can't fit what the Store holds —
// a Store that implements RecordLimiter, as FileStore does; both counted as the
// Record stores them, the event and a data payload base64-encoded — refuses with
// ErrRecordTooLarge before the kernel runs: nothing applied and the Handle stays
// usable, unlike the same sentinel at Append, which fails the Handle after the kernel
// moved. The Entries and Effects a step adds past the event and payload exist only
// after the kernel runs, so the Store checks those at Append alone. The payload is
// read on the calling goroutine with no lock of its own, so
// don't mutate it concurrently with Fire.
func (h *Handle[S, E, C]) Fire(ctx context.Context, event E, opts ...state.FireOption) (state.FireResult[S], error) {
	if err := h.acquire(ctx); err != nil {
		return state.FireResult[S]{}, err
	}
	res, rec, des, err := h.lockedFireStep(ctx, event, opts)
	if err != nil {
		return res, err
	}
	// Dispatch after releasing the step lock, so an effect handler can call back into
	// this Handle. The Record already names every effect (write-ahead), so a crash here
	// leaves it for recovery to redispatch, deduped by id.
	return res, h.finishStep(ctx, rec, des)
}

// lockedFireStep runs fireStep and releases the step lock however it returns. A panic
// in host code fails the Handle first, since the kernel may have applied the event.
func (h *Handle[S, E, C]) lockedFireStep(ctx context.Context, event E, opts []state.FireOption) (state.FireResult[S], *Record, []dispatchableEffect, error) {
	defer h.release()
	defer h.failOnPanic()
	return h.fireStep(h.stepContext(ctx), event, opts)
}

// fireStep is the part of Fire that holds the step lock: it applies the event to the
// kernel and appends the step's Record, naming its domain effects, before any is
// dispatched. ctx is the step's marked context.
func (h *Handle[S, E, C]) fireStep(ctx context.Context, event E, opts []state.FireOption) (state.FireResult[S], *Record, []dispatchableEffect, error) {
	if err := h.refuse(ctx); err != nil {
		return state.FireResult[S]{}, nil, nil, err
	}
	// Encode the WithEventData payload before the kernel runs, so a payload that
	// can't be recorded refuses the Fire rather than applying a step it can't record.
	payload, opts, err := encodeEventData(event, opts, h.runner.cfg.maxEventData, h.runner.cfg.eventDataDecoder)
	if err != nil {
		return state.FireResult[S]{}, nil, nil, fmt.Errorf("durable: recording event data for %q: %w", h.id, err)
	}
	// Refuse what the Store can't hold before the kernel runs, so nothing applies
	// and the Handle stays usable, rather than failing it at Append after the
	// kernel moved.
	if err = h.refuseUnrecordable(event, payload); err != nil {
		return state.FireResult[S]{}, nil, nil, err
	}
	res := h.inst.Fire(ctx, event, opts...)
	if res.Err != nil {
		return res, nil, nil, res.Err
	}

	// Absorb the step's driver effects into every host driver — timers, services, and
	// actors — so a transition that enters a state declaring any combination of them
	// arms each for the seam method that settles it next. The seams compose: a Fire
	// may enter a state that both invokes a service and spawns an actor and arms a
	// timer, and each driver must see its effects.
	h.absorbDrivers(ctx, event, res.Effects)

	// A context that ended can refuse an onError an actor the absorb spawned routes
	// through the parent, or a message an actor sends the parent, so live never applied
	// that Fire: record nothing, as Start and Recover do. A message to an actor refused
	// because ctx ended is lost, as actor deliveries are across Recover, so the step
	// records: failing it would have the retry run the actors' behaviors again.
	fires := h.actorFires.take()
	if refused := refusedByContext(parentFireErrs(fires)...); refused != nil {
		return res, nil, nil, h.fail(fmt.Errorf("durable: firing %q: %w", h.id, refused))
	}
	// An actor the absorb drove settled with an outcome that won't record: the settle
	// aborted, firing nothing, and nothing was applied for it. Fail the Handle and
	// record nothing, so the host re-fires the event on a recovered Handle, which
	// restores the state before it: an actor the event's own transition spawned isn't
	// declared there, so it isn't respawned, while one that was already running is,
	// and runs again.
	if abort := h.actorFires.takeAborts(); abort != nil {
		return res, nil, nil, h.fail(fmt.Errorf("durable: firing %q: %w", h.id, abort))
	}
	// Every parent Fire the absorb drove (a message an actor sent as it spawned, a
	// settle, a failed spawn's onError) applied after the event, so the step journals
	// them, and replay re-fires them after it.
	driven, err := recordParentFires(fires, false)
	if err != nil {
		return res, nil, nil, h.fail(fmt.Errorf("durable: recording %q's parent Fires: %w", h.id, err))
	}

	rec := &Record{Step: h.nextStep, Event: []byte(res.Trace.EventPayload), EventData: payload.data, EventDataError: payload.errMsg, Entries: append(h.drainClock(), driven...)}
	// The driven Fires' effects follow the step's own, in fire order, so their stamped
	// ids and their dispatch order match replay's (see drivenFireEffects).
	des, err := h.recordStep(ctx, rec, drivenFireEffects(res.Effects, fires))
	if err != nil {
		return res, nil, nil, err
	}
	return res, rec, des, nil
}

// recordStep makes a step durable, in write-ahead order, under the step lock. It stamps
// the step's domain effects with their deterministic ids and carries them in rec, so the
// append durably names every effect that must be dispatched before any dispatch
// happens, then appends rec and advances the next step. A step with effects is marked
// dispatching, so no checkpoint compacts it until finishStep, which the caller runs
// after releasing the step lock, has dispatched them. The kernel has already
// applied the step, so a failed encode or append fails the Handle; a failed checkpoint
// doesn't, because the Record is durable. This relies on the Append running inline,
// under the step lock, before the step returns: an Append deferred off this goroutine
// would acknowledge a step whose outcome isn't known, and the Handle couldn't fail.
func (h *Handle[S, E, C]) recordStep(ctx context.Context, rec *Record, effects []state.Effect) ([]dispatchableEffect, error) {
	des := dispatchableEffects(rec.Step, effects)
	rec.Effects = recordEffects(des)
	if err := h.appendStep(ctx, rec.Step, rec); err != nil {
		return nil, h.fail(err)
	}
	h.nextStep = rec.followingStep()
	h.out.mu.Lock()
	defer h.out.mu.Unlock()
	// Another goroutine's dispatch may have failed the Handle while this step held the
	// lock, and its caller may already be recovering. Leave this step's effects unmarked
	// in the journal for that Recover to send, rather than race it.
	if err := h.recordedOnFailedLocked(rec.Step); err != nil {
		return nil, err
	}
	if len(des) > 0 {
		if len(h.out.dispatching) == 0 {
			h.out.idle = make(chan struct{})
		}
		h.out.dispatching[rec.Step] = struct{}{}
	}
	return des, nil
}

// finishStep dispatches a recorded step's domain effects, outside the step lock, then
// offers its checkpoint. A failed dispatch fails the Handle: the effect stays unmarked
// in the journal, and Recover dispatches it again. A handler that panics fails it the
// same way, rather than leave the step dispatching forever, which would stop every
// later checkpoint.
func (h *Handle[S, E, C]) finishStep(ctx context.Context, rec *Record, des []dispatchableEffect) error {
	var dispatchErr error
	if len(des) > 0 {
		dispatchErr = h.runner.dispatch(h.dispatchContext(ctx), h.id, des)
	}
	h.out.mu.Lock()
	defer h.out.mu.Unlock()
	if len(des) > 0 {
		delete(h.out.dispatching, rec.Step)
		if len(h.out.dispatching) == 0 && h.out.idle != nil {
			close(h.out.idle)
			h.out.idle = nil
		}
	}
	if dispatchErr != nil {
		return h.failLocked(dispatchErr)
	}
	return h.offerCheckpointLocked(ctx, rec)
}

// Tick advances the Handle's delayed-transition scheduler: it fires every timer
// whose recorded deadline is at or before the recording clock's current time, in
// due order, re-firing the delayed events through the durable instance and
// recording the clock readings the tick consumed. A host calls it from its own
// timer loop (with a real clock) or a test calls it after advancing a fake clock.
// When a timer fired it records one tick barrier — carrying the consumed clock readings
// and the count of timers fired — so recovery re-derives the same timers at their
// recorded instants. A tick that fires nothing records nothing and doesn't touch the
// Store. Each fired transition's effects go to the service runner and the
// actor system too, as a Fire's do: a timer that leaves a state stops its services,
// discarding a parked result, and its actors, and one that enters a state starts and
// spawns them. The tick journals the parent Fires an actor it spawned drove, and a
// context's ending that refuses one fails the Handle and records nothing, as for Fire.
// A message to an actor refused because ctx ended is lost, as for Fire. A forwardTo on
// a timer's transition forwards the timer's event, rebuilt with the Runner's event
// codec. If the codec can't rebuild it, Tick forwards nothing, records the tick and
// dispatches its effects as usual, and returns the results with the codec's error; the
// Handle carries on.
// It returns the FireResults of the timers it fired, in order. A
// failed checkpoint returns them with that error, and the Handle carries on. If another
// goroutine failed the Handle while this step was recording, it returns them with
// ErrHandleFailed saying the step was recorded. If ctx ends while the due timers fire,
// or a context derived from it (by middleware, say) refuses a timer's Fire, it fails the
// Handle with ErrHandleFailed and records nothing, even for timers that applied: the
// results it returns weren't recorded, so don't act on their effects; a recovered
// Handle re-arms those timers and fires them again. A timer's Fire refused for another
// reason, such as a failing guard, is recorded, and replay meets the same refusal; Tick
// reports it only in that timer's FireResult.Err, not in its own error. As Fire does, it
// dispatches the fired timers' domain effects once the tick is recorded; a failed
// dispatch fails the Handle with ErrHandleFailed, and Recover retries the effect.
func (h *Handle[S, E, C]) Tick(ctx context.Context) ([]state.FireResult[S], error) {
	if err := h.acquire(ctx); err != nil {
		return nil, err
	}
	results, rec, des, err := h.lockedTickStep(ctx)
	if rec == nil {
		return results, err
	}
	// Dispatch after releasing the step lock, as Fire does. An error that comes with a
	// Record didn't stop the tick recording: a timer's event the codec couldn't rebuild
	// to forward.
	return results, errors.Join(err, h.finishStep(ctx, rec, des))
}

// lockedTickStep runs tickStep and releases the step lock however it returns. A panic
// in host code fails the Handle first, since the kernel may have fired a timer.
func (h *Handle[S, E, C]) lockedTickStep(ctx context.Context) ([]state.FireResult[S], *Record, []dispatchableEffect, error) {
	defer h.release()
	defer h.failOnPanic()
	return h.tickStep(h.stepContext(ctx))
}

// tickStep is the part of Tick that holds the step lock: it fires the due timers and
// records the tick, naming their domain effects, before any is dispatched. It returns a
// nil Record when the tick recorded nothing. An error with a Record is the codec's for
// a timer's event it couldn't rebuild to forward (see firedEvent): the tick recorded.
// ctx is the step's marked context, as fireStep's is, so the timers' Fires and the
// services and actors their transitions start, with any parent Fire such an actor
// drives, run inside the step: one that calls back into the Handle gets
// ErrReentrantStep rather than wait on the step lock.
func (h *Handle[S, E, C]) tickStep(ctx context.Context) ([]state.FireResult[S], *Record, []dispatchableEffect, error) {
	if err := h.refuse(ctx); err != nil {
		return nil, nil, nil, err
	}
	mark := -1
	if h.recClock != nil {
		mark = h.recClock.markBuf()
	}
	results := h.sched.Tick(ctx)
	// A context that ended partway can make the kernel refuse a due timer's Fire after
	// the scheduler consumed it. Journaling that would commit on recovery what live never
	// applied, so record nothing: Recover re-arms the timers.
	// A tick that fired no timer consumed nothing, so an ended ctx can't have cost it
	// anything: it returns below as an idle tick.
	if err := consumedCanceled(ctx, len(results) > 0, append(resultErrs(results), parentFireErrs(h.actorFires.take())...)...); err != nil {
		return results, nil, nil, h.fail(fmt.Errorf("durable: ticking %q: %w", h.id, err))
	}
	// A tick that fired nothing changes nothing, so it records nothing. Its own clock
	// reads go too: recorded, they'd be readings no replayed step consumes. Reads taken
	// before it stay: they belong to a parent Fire that an actor spawned by Start or
	// Recover drove, which the next step records.
	if len(results) == 0 {
		if mark >= 0 {
			h.recClock.dropFrom(mark)
		}
		return results, nil, nil, nil
	}

	// Reconcile the Handle's timer table with the tick: arm any timer a chained
	// transition scheduled, then drop the ones the tick fired, by id, so a checkpoint
	// after the tick persists exactly the still-pending deadlines. A chained timer's
	// deadline is the one the scheduler holds, as replay's is.
	for i := range results {
		if h.timers == nil {
			h.timers = map[string]pendingTimer{}
		}
		mirrorScheduled(h.timers, h.sched, results[i].Effects)
	}
	// Drop from the table the timers the tick fired, the ones the scheduler no longer
	// holds: one that came due between the tick's reads, and a chained one it armed and
	// fired, so a checkpoint after the tick doesn't persist a fired timer.
	dropUnscheduled(h.timers, h.sched)
	// Hand each fired transition's effects to the service runner, in fire order, and only
	// then to the actor system, in fire order, as a Fire that produced every transition's
	// effects does: a timer that leaves a state stops its services and actors, and one
	// that enters a state starts and spawns them. The scheduler armed their timers itself.
	// An actor spawned for one timer can drive a parent Fire at once, which must see the
	// services every timer started, so it stops one a later timer started rather than
	// leave it in flight. Replay starts and stops the same services after the same
	// mirroring, then re-fires the recorded parent Fires, so the two agree.
	for i := range results {
		h.absorbServices(ctx, results[i].Effects)
	}
	// A spawn a later timer's effects stop, the activation of its state ended within
	// the tick, is skipped (see absorbActors), so each timer's absorb sees the effects of
	// the timers after it.
	var effects []state.Effect
	for i := range results {
		effects = append(effects, results[i].Effects...)
	}
	var forwardErrs []error
	for i, end := 0, 0; i < len(results); i++ {
		end += len(results[i].Effects)
		event, err := h.firedEvent(results[i])
		if err != nil {
			forwardErrs = append(forwardErrs, err)
		}
		h.absorbActors(ctx, event, results[i].Effects, effects[end:])
	}
	// A context that ended during the absorb can refuse a parent Fire an actor the absorb
	// spawned drove, as for Fire: record nothing. A message to an actor refused because
	// ctx ended is lost, as for Fire. Every other parent Fire it drove applied after the
	// tick's timers, so the tick journals them, and replay re-fires them after it.
	fires := h.actorFires.take()
	if refused := refusedByContext(parentFireErrs(fires)...); refused != nil {
		return results, nil, nil, h.fail(fmt.Errorf("durable: ticking %q: %w", h.id, refused))
	}
	// An actor the tick's absorb drove settled with an outcome that won't record: the
	// settle aborted, firing nothing, so nothing was applied for it. Fail the Handle and
	// record nothing, as for a refused parent Fire, so a recovered Handle runs the actor
	// again.
	if abort := h.actorFires.takeAborts(); abort != nil {
		return results, nil, nil, h.fail(fmt.Errorf("durable: ticking %q: %w", h.id, abort))
	}
	driven, err := recordParentFires(fires, false)
	if err != nil {
		return results, nil, nil, h.fail(fmt.Errorf("durable: recording %q's parent Fires: %w", h.id, err))
	}
	rec := &Record{Step: h.nextStep, Tick: true, TickSteps: len(results), Entries: append(h.drainClock(), driven...)}
	// The driven Fires' effects follow the tick's own, in fire order, so their stamped
	// ids and their dispatch order match replay's (see drivenFireEffects).
	des, err := h.recordStep(ctx, rec, drivenFireEffects(effects, fires))
	if err != nil {
		return results, nil, nil, err
	}
	// A timer's event the codec couldn't rebuild forwarded nothing. The tick is
	// recorded, as for a message an actor can't take, and Tick reports the error with a
	// Record, so the Handle carries on.
	return results, rec, des, errors.Join(forwardErrs...)
}

// recordedOnFailedLocked reports a step that was recorded while another goroutine failed
// the Handle: ErrHandleFailed, saying the step was recorded and Recover sends any of its
// effects. It returns nil on a healthy Handle. h.out.mu must be held.
func (h *Handle[S, E, C]) recordedOnFailedLocked(step int) error {
	if err := h.refuseLocked(); err != nil {
		return fmt.Errorf("%w (step %d was recorded; Recover sends any of its effects)", err, step)
	}
	return nil
}

// offerCheckpointLocked makes rec's checkpoint pending when the policy is due at its
// step, then writes the pending checkpoint if no step at or before it is still
// dispatching. Otherwise the step that finishes dispatching last writes it, with its
// context. When that write fails because the context of a step that didn't make it due
// ended, that caller isn't told, since its own step succeeded, and the next step writes
// it. Any other failure is returned to the caller, and the checkpoint waits for the next
// step the policy makes due, whose newer checkpoint replaces it. A retry the Store
// refuses as not advancing landed the first time, and counts as written. A failed
// Handle writes none. h.out.mu must be held.
func (h *Handle[S, E, C]) offerCheckpointLocked(ctx context.Context, rec *Record) error {
	if h.out.failed != nil {
		return nil
	}
	if h.checkpointDue(rec) && rec.Snapshot != nil && (h.out.pending == nil || rec.Step > h.out.pending.step) {
		h.out.pending = &dueCheckpoint{step: rec.Step, snapshot: rec.Snapshot}
	}
	cp := h.out.pending
	if cp == nil || (cp.waitDue && !h.checkpointDue(rec)) {
		return nil
	}
	for step := range h.out.dispatching {
		if step <= cp.step {
			return nil
		}
	}
	h.out.pending = nil
	if cp.step <= h.out.checkpointed {
		return nil
	}
	if err := h.runner.store.Checkpoint(ctx, h.id, cp.snapshot, cp.step, WithCheckpointFence(h.runner.cfg.fence)); err != nil {
		if cp.retry && errors.Is(err, ErrCheckpointNotAdvancing) {
			// The failed write landed after all: the Store holds this checkpoint.
			h.out.checkpointed = cp.step
			return nil
		}
		cp.retry = true
		h.out.pending = cp
		if cp.step != rec.Step && ctx.Err() != nil && isContextErr(err) {
			return nil // not this caller's checkpoint: the next step writes it
		}
		cp.waitDue = true
		return fmt.Errorf("durable: checkpointing step %d for %q: %w", cp.step, h.id, err)
	}
	h.out.checkpointed = cp.step
	return nil
}

// checkpointDue reports whether rec crosses a checkpoint boundary. It compares the
// ordinals rec spans rather than testing rec's own Step, because a tick barrier consumes
// several ordinals and can step over the one a fixed multiple would land on.
func (h *Handle[S, E, C]) checkpointDue(rec *Record) bool {
	every := h.runner.cfg.checkpointEvery
	return every > 0 && rec.followingStep()/every > rec.Step/every
}

// appendStep marshals the due checkpoint snapshot into rec (so the Record carries it)
// and write-ahead appends rec, WITHOUT compacting the tail yet. Splitting the append
// from the compaction lets a step's domain effects dispatch after the durable append
// but before any checkpoint compacts that step away — so a crash between append and
// dispatch leaves the effect recoverable from the still-present tail rather than
// orphaned behind the compaction.
func (h *Handle[S, E, C]) appendStep(ctx context.Context, step int, rec *Record) error {
	ended, unstarted := h.actorSets()
	held := len(h.pending)
	if held > 0 {
		before, err := recordParentFires(h.pending, true)
		if err != nil {
			return fmt.Errorf("durable: recording step %d for %q: %w", step, h.id, err)
		}
		// They ran before the step's own work, so they come first.
		rec.Entries = append(before, rec.Entries...)
	}
	if h.checkpointDue(rec) {
		snap, err := state.MarshalSnapshot(h.inst.Snapshot())
		if err != nil {
			return fmt.Errorf("durable: marshaling checkpoint at step %d for %q: %w", step, h.id, err)
		}
		// Wrap the kernel snapshot with the absolute deadlines of the timers armed at
		// this checkpoint, so a recovery whose compacted tail no longer carries their
		// arming ScheduleAfter can re-arm them at their recorded instants.
		env, err := marshalCheckpoint(checkpointEnvelope{
			Snapshot:        snap,
			NextStep:        rec.followingStep(),
			EndedActors:     ended,
			UnstartedActors: unstarted,
			EndedServices:   h.endedServices(),
			ParkedServices:  h.parkedServices(),
			Format:          journalFormat,
		}, h.timers)
		if err != nil {
			return fmt.Errorf("durable: marshaling checkpoint envelope at step %d for %q: %w", step, h.id, err)
		}
		rec.Snapshot = env
	}
	rec.Format = journalFormat
	if h.ended.changedBy(ended) {
		rec.EndedActors = ended
	}
	if h.unstarted.changedBy(unstarted) {
		rec.UnstartedActors = unstarted
	}
	if _, err := h.runner.store.Append(ctx, h.id, *rec, WithFence(h.runner.cfg.fence)); err != nil {
		return fmt.Errorf("durable: recording step %d for %q: %w", step, h.id, err)
	}
	h.ended.note(ended)
	h.unstarted.note(unstarted)
	h.pending = h.pending[held:]
	return nil
}

// recordedSet is an actor set the journal records when a step changes it.
type recordedSet struct {
	ids []string // the set the journal last recorded
	set bool     // whether ids holds a recorded set
}

// changedBy reports whether now differs from the set the journal last recorded, so the
// step records it. A nil now records nothing.
func (r *recordedSet) changedBy(now *ActorSet) bool {
	return now != nil && (!r.set || !slices.Equal(now.IDs, r.ids))
}

// note remembers now as recorded, once the step that carries it is appended.
func (r *recordedSet) note(now *ActorSet) {
	if now != nil {
		r.ids, r.set = now.IDs, true
	}
}

// actorSets returns the actors the instance's state declares that ran and have ended,
// and those that aren't running and haven't ended, and remembers them for the next
// step. A declared actor that isn't running has ended when it settled (the actor system
// keeps a settled actor), or when this step asked the system to spawn it and the latest
// of those spawns started it (then something stopped it) or was stopped instead of
// started, as when the same step that spawns it stops it while its state stays active,
// or, when this step didn't try to spawn it, when it was running or ended at the
// previous step. A spawn whose onError applied, or whose onError was refused for any
// reason other than a context ending, also counts as ended, since the journal holds
// that onError, or the refusal replay meets again. So an actor whose spawn failed
// with no onError declared, or whose onError a context's ending refused, which left
// the step that drove it recording nothing, hasn't ended: it's unstarted, and
// Recover tries it again. One whose
// respawn of a running actor failed is in neither set, as it was while running, until
// a later spawn of it: the journal holds its start, so Recover respawns it again. Both
// are nil with no actor palette.
func (h *Handle[S, E, C]) actorSets() (ended, unstarted *ActorSet) {
	if h.actors == nil {
		return nil, nil
	}
	lc := h.actorFires.takeLifecycle()
	running := h.actors.IDs()
	// The sets depend on the declared actors, so on the configuration, on which are
	// running, and on this step's spawns. A step that changed none of them, as most
	// steps that touch no actor don't, gets the last result back.
	config := h.inst.Configuration()
	if h.sets.valid && lc.empty() &&
		slices.Equal(config, h.sets.config) && slices.Equal(running, h.sets.running) {
		return h.sets.ended, h.sets.unstarted
	}
	defer func() {
		h.sets = actorSetsCache[S]{valid: true, config: config, running: running, ended: ended, unstarted: unstarted}
	}()
	endedIDs, unstartedIDs := []string{}, []string{}
	respawnFailed := map[string]bool{}
	for _, id := range declaredActors(h.inst.StartEffects()) {
		if slices.Contains(running, id) {
			continue
		}
		_, ran := h.actors.Ref(id)
		journaled := false // whether the journal holds its start though it isn't running
		switch {
		case ran:
		case lc.attempted[id]:
			ran = lc.spawned[id] || lc.failed[id] || lc.stopped[id]
			journaled = lc.respawned[id]
		default:
			ran = h.seen[id]
			journaled = h.respawnFailed[id]
		}
		switch {
		case ran:
			endedIDs = append(endedIDs, id)
		case journaled:
			// Its respawn failed, but the journal holds its start: it's in neither set,
			// as when it was running, so Recover respawns it again rather than as new.
			respawnFailed[id] = true
		default:
			unstartedIDs = append(unstartedIDs, id)
		}
	}
	h.respawnFailed = respawnFailed
	slices.Sort(endedIDs)
	endedIDs = slices.Compact(endedIDs)
	slices.Sort(unstartedIDs)
	unstartedIDs = slices.Compact(unstartedIDs)
	h.seen = map[string]bool{}
	for _, id := range append(running, endedIDs...) {
		h.seen[id] = true
	}
	return &ActorSet{IDs: endedIDs}, &ActorSet{IDs: unstartedIDs}
}

// actorSetsCache is the last result actorSets computed, with what it read: the
// configuration and the running actors.
type actorSetsCache[S comparable] struct {
	valid            bool
	config           []S
	running          []string
	ended, unstarted *ActorSet
}

// endedServices returns the invoked services the active states declare that settled
// while the state that declares them stayed active, sorted. A declared service that
// never settled isn't one: Recover starts it. A Handle with no service registry keeps
// the ones it recovered, so a later Recover with the registry doesn't run them again.
func (h *Handle[S, E, C]) endedServices() []string {
	if len(h.settled) == 0 {
		return nil
	}
	var ids []string
	for _, eff := range h.inst.StartEffects() {
		if sv, ok := eff.(state.StartService); ok && h.settled[sv.ID] {
			ids = append(ids, sv.ID)
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// parkedServices returns the parked results of the services the active states declare,
// sorted by service id, for a checkpoint. It is nil with none parked. A Handle with no
// service registry keeps the ones it recovered, so a later Recover with the registry
// settles them rather than run their ServiceFns again.
func (h *Handle[S, E, C]) parkedServices() []parkedServiceWire {
	if len(h.parked) == 0 {
		return nil
	}
	var ids []string
	for _, eff := range h.inst.StartEffects() {
		if sv, ok := eff.(state.StartService); ok {
			if _, parked := h.parked[sv.ID]; parked {
				ids = append(ids, sv.ID)
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	out := make([]parkedServiceWire, len(ids))
	for i, id := range ids {
		p := h.parked[id]
		out[i] = parkedServiceWire{ID: id, Result: p.raw, Type: p.typ}
	}
	return out
}

// declaredActors returns the ids of the actors effects spawn.
func declaredActors(effects []state.Effect) []string {
	var ids []string
	for _, eff := range effects {
		if sp, ok := eff.(state.SpawnActor); ok {
			ids = append(ids, sp.ID)
		}
	}
	return ids
}

// startsExcept returns effects without the starts of kind T (a SpawnActor or a
// StartService) whose id, as id reads it, ids holds. Recover uses it so it doesn't
// spawn an actor the live run had ended, or start a service that settled while its
// state stayed active. The kind matters: an explicit invoke id can name both an actor
// and a service. With no ids it returns effects unchanged.
func startsExcept[T state.Effect](effects []state.Effect, ids []string, id func(T) string) []state.Effect {
	if len(ids) == 0 {
		return effects
	}
	out := make([]state.Effect, 0, len(effects))
	for _, eff := range effects {
		if start, ok := eff.(T); ok && slices.Contains(ids, id(start)) {
			continue
		}
		out = append(out, eff)
	}
	return out
}

// respawn spawns the actors effects declare. With a recorded unstarted set, an actor it
// leaves out was running, and the journal holds every parent Fire its start drove, so it
// spawns without letting its start reach the parent. An unstarted actor, or any actor
// when the journal recorded no set, spawns as new. The running actors spawn first, in
// order, then the rest: a message a new actor sends the parent can enter a state that
// spawns a running actor, which must already be running, or its start would reach the
// parent a second time. It notes the running ones on the collector, so one whose spawn
// fails still counts as having started.
//
// A parent Fire a spawn drives can leave the state of an actor respawn hasn't spawned
// yet, as Start's can (see absorbActors): a new actor's message, or the onError of a
// running actor whose respawn fails. The new actors go through absorbActors, which
// skips such a spawn. The running ones respawn together, so one whose state such a Fire
// left respawns all the same; respawn then stops each whose state isn't active, as a
// Recover from the journal, replaying that Fire, never runs it. A Fire the batch drove
// can also stop one of them explicitly, before its respawn: the stop found nothing
// running and did nothing, though the journal holds it, so respawn applies it to the
// actors the batch respawned (see fireStopped), and both the recovering Handle and a
// Recover from its journal end the actor.
func (h *Handle[S, E, C]) respawn(ctx context.Context, effects []state.Effect, unstarted *ActorSet) {
	var running, fresh []state.Effect
	for _, eff := range effects {
		if sp, ok := eff.(state.SpawnActor); ok && unstarted != nil && !slices.Contains(unstarted.IDs, sp.ID) {
			running = append(running, eff)
			continue
		}
		fresh = append(fresh, eff)
	}
	func() {
		defer h.actorFires.driving(ctx)()
		h.actorFires.attempt(running)
		h.actorFires.respawning(running)
		h.actors.AbsorbRespawn(ctx, running)
	}()
	h.absorbActors(ctx, nil, fresh, nil)
	if len(running) == 0 {
		return
	}
	// Every one of them was declared by an active leaf before the spawns, so one whose
	// state isn't active now is one such a Fire left. One a Fire the batch drove stopped
	// explicitly, before its respawn and while its state stayed active, is one the stop
	// must end here. Stopping one that isn't running, as one whose state that Fire left
	// after it respawned, so the Fire stopped it, is a no-op.
	var stops []state.Effect
	active := declaredActors(h.inst.StartEffects())
	for _, eff := range running {
		sp := eff.(state.SpawnActor)
		if !slices.Contains(active, sp.ID) || (h.actorFires.fireStopped(sp) && !h.actorFires.left(sp)) {
			stops = append(stops, state.StopActor{ID: sp.ID})
		}
	}
	h.absorbActors(ctx, nil, stops, nil)
}

// Recover reconstructs a durable instance purely from the Store: it loads the
// latest checkpoint Snapshot and the journal/effect tail after it, Restores the
// snapshot (firing nothing, no IO), and replays the tail's recorded driving
// events through the kernel to reach the instance's live state. The returned
// Handle continues recording subsequent Fires. Recover reports ErrInstanceNotFound
// for an instance that was never started, and the context's error if ctx ends before
// the journal is replayed, or a context's ending refuses a parent Fire an actor it
// spawned drove. A ctx that ends once the actors are spawned, with no Fire refused,
// doesn't fail it, as for Start: their behaviors already ran. It applies any recorded
// effect not yet marked dispatched, so it returns ErrEffectDispatch and no Handle while
// the effect handler keeps failing. With an effect handler wired, it refuses a Store
// that isn't a DispatchStore with ErrNoDispatchStore before it loads anything, whether
// or not an effect is waiting. It re-arms the checkpoint's timers before replaying the
// tail, and fails when a tick of journal format 3 or later fires a different number of
// timers on replay than it recorded.
func Recover[S comparable, E comparable, C any](ctx context.Context, m *state.Machine[S, E, C], st Store, id InstanceID, opts ...Option[S, E, C]) (*Handle[S, E, C], error) {
	r := NewRunner(m, st, opts...)
	return r.recover(ctx, id)
}

// recover is the Runner-bound reconstruction shared by Recover and the stateless
// Fire: Load, Restore under the replay clock, replay the recorded tail by
// reproducing the live driver sequence (Fire+Absorb for external steps, Tick for
// scheduler barriers), then continue live against the recording clock.
func (r *Runner[S, E, C]) recover(ctx context.Context, id InstanceID) (*Handle[S, E, C], error) {
	if err := r.checkDispatchStore(id); err != nil {
		return nil, err
	}
	snapBytes, tail, err := r.store.Load(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("durable: loading instance %q: %w", id, err)
	}
	if snapBytes == nil {
		return nil, fmt.Errorf("durable: instance %q has no checkpoint to restore", id)
	}

	// Unwrap the durable checkpoint envelope: the kernel snapshot bytes, the absolute
	// deadlines of the timers armed at the checkpoint, and the next step ordinal. A bare
	// (pre-envelope) checkpoint yields the snapshot with no persisted timers.
	env := unmarshalCheckpoint(snapBytes)
	kernelSnap, persistedTimers, checkpointNext := env.Snapshot, env.Timers, env.NextStep

	snap, err := state.UnmarshalSnapshot[S, E, C](kernelSnap)
	if err != nil {
		return nil, fmt.Errorf("durable: unmarshaling checkpoint for %q: %w", id, err)
	}

	// The recovery clock replays the recorded readings in order while the cursor
	// is unexhausted, then falls through to a recording clock so live continuation
	// after replay keeps journaling. The Handle's recording buffer is that
	// fallback's buffer, so post-replay reads record durably.
	buf := make([]state.JournalEntry, 0)
	recClock := newRecordingClock(r.cfg.clock, &buf)
	repClock := newReplayClock(clockReadings(tail), recClock)

	inst, err := r.machine.Restore(snap, state.WithRestoreClock[S](repClock), state.WithRestoreUnboundedHistory[S]())
	if err != nil {
		return nil, fmt.Errorf("durable: restoring checkpoint for %q: %w", id, err)
	}
	sched := state.NewScheduler(inst)

	// Install the invoked-service host driver and arm the restored configuration's
	// services, so a service in flight at the checkpoint (or armed by a replayed
	// step) can be re-settled from its recorded outcome without re-running it. A
	// service that had settled by the checkpoint while its state stayed active isn't
	// armed: it would run again.
	restoredStarts := inst.StartEffects()
	endedServices := env.EndedServices
	svcBuf := make([]state.JournalEntry, 0)
	svc, svcJSON := r.newServiceRunner(inst)
	if svc != nil {
		svc.Absorb(ctx, startsExcept(restoredStarts, endedServices, func(sv state.StartService) string { return sv.ID }))
	}

	// Build the child-machine actor host driver, but DO NOT spawn the restored
	// configuration's actors yet: the recorded run's actors are reconstructed by
	// replaying their parent transitions directly (replayActor), not by re-running
	// behavior. Spawning here would re-instantiate an actor the recorded run already
	// settled. The live actors at the resume point are armed once, after replay,
	// from the final configuration's StartEffects.
	actors, actorFires := r.newActorSystem(inst)

	// armed mirrors the scheduler's pending timers, with their recorded deadlines: the
	// checkpoint's, re-armed before the tail, then as the tail arms, cancels and fires
	// them. It seeds the Handle's table with every still-pending timer's deadline for
	// the next checkpoint.
	armed := map[string]pendingTimer{}

	// mirror tracks, as replay walks the tail, the still-pending timers in armed and the
	// services that settled in their state's current activation, starting from the ones
	// the checkpoint recorded.
	mirror := &armMirror{armed: armed, clock: repClock}
	for _, sv := range endedServices {
		mirror.settle(sv)
	}
	// A result parked at the checkpoint is still parked: its service is armed above, in
	// flight, and RunService settles the result rather than run the ServiceFn again.
	for _, p := range env.ParkedServices {
		mirror.park(p.ID, recordedResult{raw: p.Result, typ: p.Type})
	}

	// Re-arm the timers pending at the checkpoint before the tail replays, because the
	// tail can fire them. Their deadlines are absolute, so any fixed instant works as the
	// arming clock read, and holding the replay clock on one keeps this read from
	// consuming a recorded reading. A tail step that re-arms one replaces it.
	armedAt := time.Unix(0, 0).UTC()
	reEffects, reSeeded, reErr := reArmEffects(r.cfg.eventCodec, persistedTimers, armedAt)
	if reErr != nil {
		return nil, fmt.Errorf("durable: re-arming pending timers for %q: %w", id, reErr)
	}
	if len(reEffects) > 0 {
		repClock.hold(armedAt)
		sched.Absorb(ctx, reEffects)
		repClock.release()
	}
	for id, pt := range reSeeded {
		armed[id] = pt
	}

	// ended is the latest recorded set of the declared actors the live run had ended:
	// the checkpoint's, then each tail Record's that records one. Nil means none was
	// recorded, so Recover spawns every actor the configuration declares.
	ended := env.EndedActors
	// unstarted is the latest recorded set of the declared actors that weren't running
	// and hadn't ended, recorded alongside ended. Nil means none was recorded.
	unstarted := env.UnstartedActors

	reads := 0 // clock readings through the current Record
	for i := range tail {
		// A canceled context can stop a replayed settle or tick with no error, leaving
		// state short of the journal, so check it before each Record.
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("durable: recovering %q: %w", id, err)
		}
		rec := &tail[i]
		// The mirror tracks the still-pending timers in armed as replay arms, cancels and
		// fires them, with deadlines drawn from the recorded clock reads, not the live
		// wall clock.
		if err := checkFormat(env.Format, rec); err != nil {
			return nil, fmt.Errorf("durable: recovering %q: %w", id, err)
		}
		reads += clockReadCount(rec)
		stepEffects, err := replayRecord(ctx, inst, &r.cfg, r.names, sched, svc, rec, mirror, armsActorFires(rec))
		if err != nil {
			return nil, fmt.Errorf("durable: recovering %q: %w", id, err)
		}
		// Leave none of the Record's readings for the next one. A Record this version
		// wrote replays exactly its own; an older one can leave some, such as a tick
		// whose recorded timer replay keeps canceled, or an idle tick's.
		repClock.skipTo(reads)
		if rec.EndedActors != nil {
			ended = rec.EndedActors
		}
		if rec.UnstartedActors != nil {
			unstarted = rec.UnstartedActors
		}
		// Re-dispatch this step's domain effects, a Fire's, a settlement's or a tick's:
		// dispatchableEffects re-stamps the re-emitted effects with the same
		// deterministic ids (step and emission order reproduce exactly), and dispatch
		// dedups them by the Store's dispatched set — an effect already marked (it
		// landed before the crash) is skipped; one recorded-but-un-marked (the crash
		// fell between append and dispatch) is applied now. This is the recovery half
		// of the exactly-once contract. Replay re-derives the effects, so this doesn't
		// depend on the Store keeping Record.Effects. A tick's or a settlement's Record
		// from a version that didn't dispatch them, of a format before
		// dispatchedStepsFormat, owes none: that run never applied them, so sending
		// them now would apply effects it never did.
		if sendsReplayedEffects(rec) {
			if err := r.dispatch(ctx, id, dispatchableEffects(rec.Step, stepEffects)); err != nil {
				return nil, err
			}
		}
	}

	// A canceled context can stop the last replayed settle or tick with no error too, so
	// check it once more, now that the walk is done, before any actor spawns.
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("durable: recovering %q: %w", id, err)
	}

	// Skip any reading no replayed step consumed, so live continuation reads the real
	// clock: an older journal can leave one, such as a settle's read it put in the next
	// Record.
	repClock.skipTo(reads)
	// The replayed settles left the JSON the last one decoded, which no step journals.
	svcJSON.take()

	// Drain any clock readings the replay re-recorded after the cursor exhausted
	// (none in the common case where replay consumes exactly the recorded
	// readings): they belong to no new step and must not leak into the next Fire.
	buf = buf[:0]

	// The next step ordinal continues past the highest assigned step. Step ordinals
	// are assigned monotonically: each Record consumes one ordinal regardless of how
	// many parent Traces it produced (an actor delivery can drive several), except a
	// scheduler-tick barrier, which consumed one ordinal per timer it fired plus the
	// barrier's own. The next ordinal is therefore the last tail Record's Step plus
	// its own span. When the tail is empty (a fresh checkpoint compacted every
	// Record), the checkpoint carries the next ordinal. A Start baseline carries none and
	// has no Traces, so its count of zero is right. A checkpoint from before this field
	// falls back to the Trace count, which can be off (see checkpointEnvelope.NextStep):
	// a Store that reports its last step raises it past every recorded step, so no
	// Append conflicts. A step number inside a compacted tick barrier's span carries
	// nothing, so skipping one is harmless.
	next := checkpointNext
	if n := len(tail); n > 0 {
		next = tail[n-1].followingStep()
	} else if next == 0 {
		next = len(inst.History())
		if sr, ok := r.store.(StepReporter); ok {
			last, found, err := sr.LastStep(ctx, id)
			if err != nil {
				return nil, fmt.Errorf("durable: reading the last step of %q: %w", id, err)
			}
			if found && last+1 > next {
				next = last + 1
			}
		}
	}
	// A parent Fire the actors Recover spawns drive arms its state's timers and services
	// on this Handle's drivers.
	h := &Handle[S, E, C]{
		runner:     r,
		id:         id,
		inst:       inst,
		nextStep:   next,
		sched:      sched,
		recClock:   recClock,
		timers:     armed,
		svc:        svc,
		svcBuf:     &svcBuf,
		svcJSON:    svcJSON,
		settled:    mirror.settled,
		parked:     mirror.parked,
		actors:     actors,
		actorFires: actorFires,
		lock:       make(chan struct{}, 1),
		out:        outbox{dispatching: map[int]struct{}{}, checkpointed: baselineStep},
	}

	// Arm the live actors at the resume point from the final configuration's
	// StartEffects: this spawns exactly the actors running where replay left the
	// parent (for example the next child in a chain, after the prior one settled),
	// so a subsequent DeliverToActor finds them — without re-instantiating an actor
	// the recorded run already settled, which replay reconstructed by re-firing the
	// parent rather than re-running behavior.
	//
	// An actor that was running sends the parent nothing as it spawns again: the journal
	// holds what its start drove.
	if actors != nil {
		// With no recorded ended set, Recover spawns every declared actor, as it did
		// before the set was recorded.
		var endedIDs []string
		if ended != nil {
			endedIDs = ended.IDs
		}
		spawns := startsExcept(inst.StartEffects(), endedIDs, func(sp state.SpawnActor) string { return sp.ID })
		actorFires.arm = h.absorbParentFire
		h.respawn(ctx, spawns, unstarted)
	}
	// A parent Fire a newly started actor drove (a message it sent as it started, or a
	// failed spawn's onError) applied to the instance past its journal, so the next step
	// journals it, ahead of its own work. One a context's ending refused never applied,
	// and the Handle would hold state the journal can't reach, so Recover fails.
	recoverFires := actorFires.take()
	if refused := refusedByContext(parentFireErrs(recoverFires)...); refused != nil {
		return nil, fmt.Errorf("durable: recovering %q: %w", id, refused)
	}
	// An actor the respawns drove settled with an outcome that won't record: its settle
	// aborted, firing nothing, so the restored instance saw nothing for it. Recover
	// fails, as for a refused Fire: the journal is intact, and a retry runs the actor
	// again.
	if abort := actorFires.takeAborts(); abort != nil {
		return nil, fmt.Errorf("durable: recovering %q: %w", id, abort)
	}
	// The journal's ended actors stay ended, and seen, so the next step records a set
	// only when it changes them.
	h.seen = map[string]bool{}
	if actors != nil {
		for _, id := range actors.IDs() {
			h.seen[id] = true
		}
		h.ended.note(ended)
		h.unstarted.note(unstarted)
		if ended != nil {
			for _, id := range ended.IDs {
				h.seen[id] = true
			}
		}
	}

	// A context that ended once the spawns ran fails nothing, as for Start: their
	// behaviors already ran, and failing would make a retry run them again.
	h.pending = recoverFires
	return h, nil
}

// eventPayload is the recorded form of a WithEventData payload.
type eventPayload struct {
	data   []byte  // the JSON form, nil for none or for an error payload
	errMsg *string // an error payload's message
	// stored is the size a Store holds the payload at, in bytes: its JSON form
	// base64-encoded in quotes, or an error message's JSON form. encodeEventData
	// computes it with the payload's cap, and the store-limit check counts it.
	stored int
}

// encodeEventData returns the recorded form of the WithEventData payload in opts and
// the options to Fire with, which carry the payload as replay will see it, so the live
// run and a replay can't differ. With no payload it returns opts unchanged, because
// adding one would replace the event in AssignCtx.Event. It copies opts rather than
// appending, which could write into the caller's slice.
//
// The live run gets the payload back through the Runner's EventDataDecoder, as replay
// does. A payload that comes back as a different type than the caller passed refuses
// the Fire, so a reducer can't be handed a map where its caller passed a struct.
func encodeEventData[E comparable](event E, opts []state.FireOption, maxBytes int, decode EventDataDecoder[E]) (eventPayload, []state.FireOption, error) {
	data, ok := state.FireEventData(opts...)
	if !ok {
		return eventPayload{}, opts, nil
	}
	var payload eventPayload
	encoded := data
	var msg string
	e, isErr := data.(error)
	if isErr {
		var err error
		if msg, err = normalizedErrorMessage(e, "error payload"); err != nil {
			return payload, nil, fmt.Errorf("%w: %w", ErrEventDataEncoding, err)
		}
		encoded = msg
	}
	b, err := marshalPayload(encoded)
	if err != nil {
		return payload, nil, fmt.Errorf("%w: %w", ErrEventDataEncoding, err)
	}
	// The size a Store holds the payload at: Record.EventData carries its JSON as
	// base64 text in quotes, about 4/3 the JSON (storedBytesSize); an error's
	// message is held as the JSON b already is. Counting that keeps the cap on
	// what a store must hold, so a payload that passes is one a store sized for
	// the cap can write, rather than one a raised cap lets by only for Append to
	// refuse once the kernel has moved.
	size := len(b)
	if !isErr {
		size = storedBytesSize(b)
	}
	if size > maxBytes {
		return payload, nil, eventDataTooLarge(size, maxBytes)
	}
	payload.stored = size
	if isErr {
		payload.errMsg = &msg
	} else {
		payload.data = b
	}
	value, err := decodePayload(payload, event, decode)
	if err != nil {
		return payload, nil, fmt.Errorf("%w: %w", ErrEventDataEncoding, err)
	}
	if !isErr {
		if err := decodedAsPassed(value, data, "payload", false); err != nil {
			return payload, nil, err
		}
	}
	live := make([]state.FireOption, 0, len(opts)+1)
	return payload, append(append(live, opts...), state.WithEventData(value)), nil
}

// errorMessage returns e.Error(), or an error if it panics, as a typed nil can. what
// names e in that error, such as "error payload".
func errorMessage(e error, what string) (msg string, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%s panicked: %v", what, p)
		}
	}()
	return e.Error(), nil
}

// normalizedErrorMessage returns e's message in the form a Store keeps it, so the live
// run and a replay can't differ: JSON replaces each byte of invalid UTF-8 with U+FFFD.
// It returns errorMessage's error if e's Error method panics.
func normalizedErrorMessage(e error, what string) (string, error) {
	msg, err := errorMessage(e, what)
	if err != nil {
		return "", err
	}
	return validUTF8(msg), nil
}

// validUTF8 returns s with each byte of invalid UTF-8 replaced by U+FFFD, as a round
// trip through JSON does. Converting to runes makes that replacement.
func validUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return string([]rune(s))
}

// marshalPayload returns v's JSON form, or an error if a custom marshaler panics, so
// a caller's payload can't panic out of Fire.
func marshalPayload(v any) (b []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("payload panicked while encoding: %v", p)
		}
	}()
	return json.Marshal(v)
}

// eventDataTooLarge reports a payload over the Runner's cap, at the size a Store
// holds it at.
func eventDataTooLarge(size, maxBytes int) error {
	return fmt.Errorf("%w: payload stores as %d bytes, over the %d byte limit", ErrEventDataEncoding, size, maxBytes)
}

// recordEnvelopeBytes reserves room for the Record's fixed fields — the keys, the
// step, the brackets, the actor-set shapes — everything a Record's JSON line
// holds besides its content, so a check that counts the content alone leaves the
// line inside what the Store holds. Two checks derive from it: the Fire check
// (refuseUnrecordable) counts an event and payload at the size the Record holds
// them at, and the settle cap (WithMaxResultBytes) counts a whole settle entry's
// payload plus the entry's own fixed shape (settleEntryEnvelopeBytes), actor-set
// shapes among it, so this reserve stands for the Record's remaining fixed
// fields there. It covers the fixed fields alone: the Entries and Effects a step
// adds exist only after the kernel runs, no pre-kernel check can size them, and
// a Store still refuses those at Append, after the kernel moved.
const recordEnvelopeBytes = 256

// refuseUnrecordable refuses a Fire whose driving event and payload — the parts of
// the Record known before the kernel runs — can't fit what the Store holds, as a
// RecordLimiter reports: ErrRecordTooLarge, with nothing applied and the Handle
// usable, where the Store's own refusal at Append comes after the kernel moved and
// fails the Handle. The event is marshaled here, before the kernel runs its own
// marshal, because its size — at the base64 the Record holds it (storedEventSize)
// — is part of what the check measures. It costs nothing on a Store that reports
// no limit, and one extra marshal of the event on one that does.
func (h *Handle[S, E, C]) refuseUnrecordable(event E, payload eventPayload) error {
	limit := h.runner.recordLimit
	if limit <= 0 {
		return nil
	}
	size := payload.stored + recordEnvelopeBytes + storedEventSize(event)
	if size < limit {
		return nil
	}
	return fmt.Errorf("%w: %q's event and payload store as about %d bytes with the record envelope, over the %d byte limit the Store reports",
		ErrRecordTooLarge, h.id, size, limit)
}

// storedBytesSize returns the size a Record holds a []byte field at: its bytes
// base64-encoded, in the quotes encoding/json wraps that form in — about 4/3
// the bytes. Both fields the pre-kernel check sizes, the event and the payload,
// count through this one helper, so their measures can't drift apart again; a
// field the kernel omits (see storedEventSize) is the caller's to hold at zero.
func storedBytesSize(b []byte) int {
	return base64.StdEncoding.EncodedLen(len(b)) + 2
}

// storedEventSize returns the size a Record holds the driving event at: its JSON
// form, which Trace.EventPayload records verbatim — the same bytes json.Marshal
// gives here, computed before the kernel runs its own marshal — held the way
// Record.Event's []byte stores it, base64-encoded in quotes (storedBytesSize).
// An event with no JSON form records none (the kernel's marshalEventPayload
// omits it), so its size is zero. A custom MarshalJSON that panics records none
// here too; the kernel's own marshal then surfaces the panic where it always
// has.
func storedEventSize[E comparable](event E) (size int) {
	defer func() {
		if recover() != nil {
			size = 0
		}
	}()
	b, err := json.Marshal(event)
	if err != nil {
		return 0
	}
	return storedBytesSize(b)
}

// decode returns the payload as a Fire sees it, live and when a replay re-Fires the
// step: an error payload as an error with its message, and data through decode.
func decodePayload[E comparable](p eventPayload, event E, decode EventDataDecoder[E]) (any, error) {
	if p.errMsg != nil {
		return errors.New(*p.errMsg), nil
	}
	if string(p.data) == "null" { // a nil payload stays nil, whatever the decoder
		return nil, nil
	}
	return decodeData(event, p.data, decode)
}

// decodeData returns data through decode, or an error if decode panics.
func decodeData[E comparable](event E, data []byte, decode EventDataDecoder[E]) (v any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("event data decoder panicked: %v", r)
		}
	}()
	return decode(event, data)
}

// EventDataDecoder rebuilds a state.WithEventData payload from its recorded JSON form,
// for the live Fire and for every replay of it. It gets the event the payload rode
// with, so one decoder serves a machine whose events carry different payload types.
// Return the payload as the same type the caller passed: a Fire whose payload decodes
// as another type is refused with ErrEventDataEncoding. Only the top-level type is
// checked, so a []any of structs still arrives as a []any of maps. An untyped nil
// payload arrives as nil without reaching the decoder; a typed nil, such as a nil
// pointer or map, encodes as null and is refused as a type mismatch. The default decodes with
// DecodeAs[any]. Supply one with WithEventDataDecoder.
type EventDataDecoder[E comparable] func(event E, data []byte) (any, error)

// DecodeAs decodes a recorded payload into a T, the usual body of an EventDataDecoder
// case: DecodeAs[Order] hands Assign an Order. DecodeAs[any] gives JSON's own form: a
// struct arrives as map[string]any and a number as float64.
func DecodeAs[T any](data []byte) (any, error) {
	var v T
	if err := json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	return v, nil
}

// decodeAny is the default EventDataDecoder.
func decodeAny[E comparable](_ E, data []byte) (any, error) { return DecodeAs[any](data) }

// replayFireOptions returns the options that re-Fire rec's event with the payload
// the live Fire carried, decoded the same way, or none when it carried none.
func replayFireOptions[E comparable](rec *Record, event E, decode EventDataDecoder[E]) ([]state.FireOption, error) {
	if len(rec.EventData) == 0 && rec.EventDataError == nil {
		return nil, nil
	}
	value, err := decodePayload(eventPayload{data: rec.EventData, errMsg: rec.EventDataError}, event, decode)
	if err != nil {
		return nil, err
	}
	return []state.FireOption{state.WithEventData(value)}, nil
}

// baselineStep is the Step of the start baseline checkpoint, recorded before any
// event so a freshly started instance is loadable. It sits below the first fired
// step (0).
const baselineStep = -1

// EventCodec encodes and decodes an event value E to and from its structured
// JSON form, the inverse of the kernel's Trace.EventPayload marshaling. It is the
// seam by which Recover reconstructs the exact event to re-Fire. The default
// codec uses encoding/json; supply a custom one with WithEventCodec for events
// the default cannot round-trip.
type EventCodec[E comparable] interface {
	// Decode reconstructs the event value from its recorded payload. An empty
	// payload decodes to the zero event.
	Decode(payload []byte) (E, error)
}

// jsonEventCodec is the default EventCodec: it decodes an event through
// encoding/json, the inverse of the kernel's marshalEventPayload.
type jsonEventCodec[E comparable] struct{}

func (jsonEventCodec[E]) Decode(payload []byte) (E, error) {
	var e E
	if len(payload) == 0 {
		return e, nil
	}
	err := json.Unmarshal(payload, &e)
	return e, err
}

// isContextErr reports whether err is a context's cancellation or deadline, which a
// Store may report for either when the caller's context ends.
func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// stepCanceled reports why a step that consumed something must record nothing: a
// context ended, so a Fire the step drove may have been refused, and live may not have
// applied what the step would journal. That's the caller's ctx having ended, or a Fire
// refused with a context's error (one middleware derived from ctx included) among errs,
// which hold the errors of the Fires the step drove, the parent Fires its actors drove
// among them. Such a step checks ctx itself because what it consumed can end on ctx
// without any Fire reporting it: a RunService's service, a DeliverToActor's delivery,
// and a Tick's due timers. Fire and Tick don't check ctx after their absorb: a message
// to an actor refused because ctx ended is lost, as actor deliveries are across
// Recover, and only a parent Fire refused by a context fails them. A refusal with any other
// cause, such as a failing guard, is deterministic: the step is journaled, and replay
// meets the same refusal.
func stepCanceled(ctx context.Context, errs ...error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return refusedByContext(errs...)
}

// consumedCanceled is stepCanceled for a step that consumed something (a timer it
// fired), and refusedByContext for one that didn't, which has nothing an ended ctx
// could have cost it.
func consumedCanceled(ctx context.Context, consumed bool, errs ...error) error {
	if consumed {
		return stepCanceled(ctx, errs...)
	}
	return refusedByContext(errs...)
}

// refusedByContext returns the first of errs that is a context's error: a Fire refused
// because the context it ran under ended.
func refusedByContext(errs ...error) error {
	for _, err := range errs {
		if err != nil && isContextErr(err) {
			return err
		}
	}
	return nil
}

// failOnPanic fails the Handle when host code panicked during a step, since the kernel
// may have applied what the step never recorded, then lets the panic go on. A step
// defers it after release, so it runs first, under the step lock.
func (h *Handle[S, E, C]) failOnPanic() {
	if p := recover(); p != nil {
		_ = h.fail(fmt.Errorf("durable: a step of %q panicked: %v", h.id, p))
		panic(p)
	}
}

// firedEvent returns the event a timer's Fire fired, which the scheduler doesn't
// report, rebuilt from res's trace with the Runner's event codec, as replay rebuilds a
// recorded event, so a forwardTo on the timer's transition forwards it. It decodes only
// when there's a forward to carry it, an actor system wired and a ForwardEvent among
// res's effects, and is nil otherwise. It's nil too, so a forwardTo forwards nothing,
// for an event with no JSON form, and for one the codec can't decode, with the codec's
// error. Tick records the tick and reports that error, the Handle carrying on: the
// timers applied, so failing it would have Recover fire them, and run the actors'
// behaviors, again, only to meet the same error. That's as a step does when an actor
// can't take a message it sends.
func (h *Handle[S, E, C]) firedEvent(res state.FireResult[S]) (any, error) {
	if h.actors == nil || len(res.Trace.EventPayload) == 0 || !slices.ContainsFunc(res.Effects, isForward) {
		return nil, nil
	}
	event, err := h.runner.cfg.eventCodec.Decode(res.Trace.EventPayload)
	if err != nil {
		return nil, fmt.Errorf("durable: ticking %q: decoding a timer's event to forward it: %w", h.id, err)
	}
	return event, nil
}

// isForward reports whether eff is a ForwardEvent.
func isForward(eff state.Effect) bool {
	_, ok := eff.(state.ForwardEvent)
	return ok
}

// resultErrs returns each result's error, nil ones included.
func resultErrs[S comparable](results []state.FireResult[S]) []error {
	return errsOf(results, func(r state.FireResult[S]) error { return r.Err })
}

// replayRecord re-applies one journaled Record to inst the way the live step applied
// it, running no service, actor or effect handler. Recover and StateAt both walk the
// journal with it; Recover adds its deadline table, which mirror tracks, and effect
// re-dispatch on top. A nil mirror tracks no deadlines. It returns the effects of the
// step's own work, a plain event's, a settlement's or a tick's timers', followed by
// the parent Fires an actor drove within the step, in fire order, as the live step
// named them among its own (see drivenFireEffects), so Recover can re-dispatch their
// domain effects under the ids live stamped; nil for any other Record.
//
//   - Parent Fires a Start's or Recover's spawns drove, recorded with the next step,
//     re-fire first, before the step's own work. Their effects are armed but not
//     returned: no live path dispatches them, so Recover sends none.
//   - An actor delivery re-fires each parent transition the delivery drove, in fire
//     order, with the recorded done-data or error, so the kernel re-derives the same
//     onDone / onError (or message) transition. A Fire's or settle's absorb-driven
//     parent Fires, such as a spawned actor's onError, re-fire after its own work. Each
//     re-arms the timers and services its state declares, as the live Fire did, when
//     actorArms says the version that wrote rec armed them.
//   - A service settlement re-settles each recorded outcome through the same settle
//     seam, in settle order; the settle absorbs its own follow-on StartService
//     effects, so a chained invoke arms its successor for the next entry, and its
//     timers are re-armed as RunService armed them. A parked result settles nothing:
//     its service stays in flight, and mirror keeps the result for RunService.
//   - A tick barrier ticks the replay clock, which returns the recorded readings, so
//     the same deadlines come due and the same timers fire at their recorded instants.
//     Each fired transition starts or stops its services, as the live Tick did, for a
//     Record of tickDriversFormat or later, and its recorded parent Fires re-fire after
//     the tick. For a Record of timersFirstFormat or later, a tick that fires a
//     different number of timers than the Record's TickSteps fails the replay.
//   - A tick Record with TickSteps zero, which only an older version wrote, fires
//     nothing. After every Record the caller skips any reading it left
//     (replayClock.skipTo).
//   - A plain event re-fires it with its recorded event data, then re-arms its timers
//     and services as the live Fire did.
//   - A checkpoint-only Record drives nothing.
func replayRecord[S comparable, E comparable, C any](
	ctx context.Context,
	inst *state.Instance[S, E, C],
	cfg *runnerConfig[S, E, C],
	names *typeNames,
	sched *state.Scheduler[S, E, C],
	svc *state.ServiceRunner[S, E, C],
	rec *Record,
	mirror *armMirror,
	actorArms bool,
) ([]state.Effect, error) {
	var stepEffects []state.Effect
	before, rest, err := splitActorEntries(rec)
	if err != nil {
		return stepEffects, fmt.Errorf("at step %d: %w", rec.Step, err)
	}
	// Parent Fires a Start's or Recover's spawns drove ran before the step's own work.
	// Their effects aren't returned: no live path dispatches them (see the
	// Start-spawned note above).
	if _, err := replayActors(ctx, inst, cfg, names, sched, svc, rec, before, mirror, actorArms); err != nil {
		return stepEffects, err
	}
	switch {
	case len(rec.Event) > 0:
		event, err := cfg.eventCodec.Decode(rec.Event)
		if err != nil {
			return stepEffects, fmt.Errorf("decoding recorded event at step %d: %w", rec.Step, err)
		}
		fireOpts, err := replayFireOptions(rec, event, cfg.eventDataDecoder)
		if err != nil {
			return stepEffects, fmt.Errorf("decoding recorded event data at step %d: %w", rec.Step, err)
		}
		res := inst.Fire(ctx, event, fireOpts...)
		if res.Err != nil {
			return stepEffects, fmt.Errorf("replaying step %d: %w", rec.Step, res.Err)
		}
		replayArm(ctx, sched, svc, res.Effects, mirror)
		stepEffects = res.Effects
	case hasServiceEntry(rec):
		for _, entry := range serviceEntries(rec) {
			sp, err := decodeServiceEntry(entry)
			if err != nil {
				return stepEffects, fmt.Errorf("at step %d: %w", rec.Step, err)
			}
			if sp.Parked {
				// Live, the result didn't decode, so nothing settled: park it again, for
				// RunService to settle. Its service stays in flight.
				if err = replayPark(svc, entry); err != nil {
					return stepEffects, fmt.Errorf("at step %d: %w", rec.Step, err)
				}
				mirror.park(entry.CorrelationID, recordedResult{raw: sp.Result, typ: sp.Type})
				continue
			}
			effects, err := replayService(ctx, svc, entry, sp)
			if err != nil {
				return stepEffects, fmt.Errorf("at step %d: %w", rec.Step, err)
			}
			mirror.settle(entry.CorrelationID)
			// The settle armed its own services; arm its timers, as RunService did.
			replayArm(ctx, sched, nil, effects, mirror)
			stepEffects = append(stepEffects, effects...)
		}
	case rec.Tick && rec.TickSteps == 0:
		// Only a version from before idle ticks stopped recording wrote a tick that fired
		// nothing. Don't tick: a timer re-armed from a checkpoint could be due by its
		// readings, and the Record says nothing fired. The caller skips the readings.
	case rec.Tick:
		ticked := sched.Tick(ctx)
		// A replayed tick of timersFirstFormat or later fires exactly the timers the live
		// one did, so a different count means the journal isn't one this replay can
		// reproduce: fail rather than replay the following steps in another state. An
		// older Record can legitimately differ (see timersFirstFormat), so it isn't
		// checked. A ctx that ended can stop the tick short, so its error comes first.
		if rec.Format >= timersFirstFormat && len(ticked) != rec.TickSteps {
			if err := ctx.Err(); err != nil {
				return stepEffects, err
			}
			return stepEffects, fmt.Errorf("replaying the tick at step %d: it fired %d timer(s), but the journal records %d", rec.Step, len(ticked), rec.TickSteps)
		}
		mirrorTick(mirror, sched, ticked)
		for i := range ticked {
			if rec.Format >= tickDriversFormat {
				// The live Tick handed the transition's effects to the service runner, as
				// replayArm does for a Fire's; its timers the scheduler armed itself.
				replayRunners(ctx, svc, ticked[i].Effects, mirror)
			} else {
				// An older version's Tick left services alone.
				mirror.forget(ticked[i].Effects)
			}
			stepEffects = append(stepEffects, ticked[i].Effects...)
		}
	}
	// The rest are a delivery's parent Fires, or the ones a Fire's or settle's absorb
	// drove after it, such as a spawned actor's onError. Their effects follow the
	// step's own, in fire order, as the live step named them, so Recover re-dispatches
	// a driven Fire's domain effects under the ids live stamped.
	driven, derr := replayActors(ctx, inst, cfg, names, sched, svc, rec, rest, mirror, actorArms)
	if derr != nil {
		return stepEffects, derr
	}
	return append(stepEffects, driven...), nil
}

// replayActors re-fires recorded parent transitions, in order, and returns the effects
// each re-fired transition produced, in fire order, for the caller to fold into the
// step's dispatchable effects after the step's own, as the live step named them.
// When actorArms, the version that wrote rec armed the timers and services an
// actor-driven Fire declares, so each one arms them, as the live run did. An older
// version armed none, and took no
// clock read for them, so they're left alone, as that run left them. names is the
// Runner's cache the re-fired transitions' recorded type checks spell through; the
// Runner-less StateAt passes nil and spells uncached (see typeNames).
func replayActors[S comparable, E comparable, C any](
	ctx context.Context,
	inst *state.Instance[S, E, C],
	cfg *runnerConfig[S, E, C],
	names *typeNames,
	sched *state.Scheduler[S, E, C],
	svc *state.ServiceRunner[S, E, C],
	rec *Record,
	entries []decodedActorEntry,
	mirror *armMirror,
	actorArms bool,
) ([]state.Effect, error) {
	var driven []state.Effect
	for _, entry := range entries {
		effects, err := replayActor(ctx, inst, cfg.eventCodec, cfg.eventDataDecoder, cfg.resultAliases, names, entry)
		if err != nil {
			return nil, fmt.Errorf("at step %d: %w", rec.Step, err)
		}
		if actorArms {
			replayArm(ctx, sched, svc, effects, mirror)
		} else {
			mirror.forget(effects)
		}
		driven = append(driven, effects...)
	}
	return driven, nil
}

// checkFormat fails when rec's journal Format is lower than the checkpoint's that replay
// started from: a version doesn't write an older format than it did, so the Store lost
// the field, and replaying the Record as an older format's would recover wrong.
func checkFormat(checkpoint int, rec *Record) error {
	if rec.Format < checkpoint {
		return fmt.Errorf("durable: step %d records journal format %d after a checkpoint of format %d: the Store didn't keep Record.Format", rec.Step, rec.Format, checkpoint)
	}
	return nil
}

// sendsReplayedEffects reports whether Recover sends the domain effects replaying rec
// produces: every version dispatched a Fire's, and a tick's or a service settle's since
// dispatchedStepsFormat. It reads the Record's format, not its effect envelopes, so a
// Store that doesn't keep Record.Effects loses no effect.
func sendsReplayedEffects(rec *Record) bool {
	return len(rec.Event) > 0 || rec.Format >= dispatchedStepsFormat
}

// armsActorFires reports whether rec was written by a version that arms the timers and
// services an actor-driven parent Fire declares, from the journal Format it records.
func armsActorFires(rec *Record) bool {
	return rec.Format >= actorArmsFormat
}

// journalFormat is the format this version writes in every Record and checkpoint. It is
// timersFirstFormat. actorArmsFormat is the first format that arms the timers and
// services an actor-driven parent Fire's state declares. dispatchedStepsFormat is the
// first that dispatches a tick's and a service settle's domain effects, so Recover sends
// them. tickDriversFormat is the first whose Tick hands its timer transitions' effects
// to the service runner and the actor system, so replay starts and stops their services
// as it did. timersFirstFormat is the first whose Recover re-arms a checkpoint's timers
// before the tail, so its replayed ticks fire exactly the timers they record. An older
// version's recovery re-armed them after the tail, so a journal it continued can record
// a tick replay can't reproduce: a timer the tail had fired or canceled, fired again.
const (
	actorArmsFormat       = 1
	dispatchedStepsFormat = 2
	tickDriversFormat     = 2
	timersFirstFormat     = 3
	journalFormat         = timersFirstFormat
)

// replayArm arms the timers and services a replayed Fire's effects declare, as the live
// step's absorb did, through armEffects, the one arming sequence live and replay share:
// the mirror stands in for the Handle's settled and parked tables, and the scheduler
// for its timers, so the deadlines a checkpoint carries match. It reads the clock only
// when they schedule or cancel a timer, as the live arm did. svc may be nil.
func replayArm[S comparable, E comparable, C any](ctx context.Context, sched *state.Scheduler[S, E, C], svc *state.ServiceRunner[S, E, C], effects []state.Effect, mirror *armMirror) {
	armTimers := func(c context.Context, effs []state.Effect) {
		sched.Absorb(c, effs)
		mirror.arm(effs)
	}
	armServices := func(c context.Context, effs []state.Effect) {
		if svc != nil {
			svc.Absorb(c, effs)
		}
	}
	armEffects(ctx, mirror.forget, armTimers, armServices, effects)
}

// replayRunners starts or stops the services a replayed transition's effects declare,
// and forgets the settles and parked results of each, as the live Tick's absorbServices
// does for the same transition. Replay runs no actor: Recover spawns the actors of the
// states it ends in. svc may be nil.
func replayRunners[S comparable, E comparable, C any](ctx context.Context, svc *state.ServiceRunner[S, E, C], effects []state.Effect, mirror *armMirror) {
	mirror.forget(effects)
	if svc != nil {
		svc.Absorb(ctx, effects)
	}
}

// armMirror tracks the timers a Recover's replay leaves pending, with the deadlines the
// scheduler computed from the recorded clock reads, so the Handle's timer table starts
// with them, and the services that settled in their state's current activation, so the
// Handle's next checkpoint records them. A nil mirror, as a time-travel read uses,
// tracks nothing.
type armMirror struct {
	armed   map[string]pendingTimer
	clock   *replayClock
	settled map[string]bool
	parked  map[string]recordedResult // the results parked and not yet settled, by service id
}

// park notes that the replayed journal parked the result of service id.
func (m *armMirror) park(id string, r recordedResult) {
	if m == nil {
		return
	}
	if m.parked == nil {
		m.parked = map[string]recordedResult{}
	}
	m.parked[id] = r
}

// settle notes that a replayed settle settled the service id, so no result of it is
// parked, as Handle.markSettled does live.
func (m *armMirror) settle(id string) {
	if m == nil {
		return
	}
	if m.settled == nil {
		m.settled = map[string]bool{}
	}
	m.settled[id] = true
	delete(m.parked, id)
}

// forget drops from the settled services and the parked results each one a replayed
// Fire's effects start or stop, as the live step did.
func (m *armMirror) forget(effects []state.Effect) {
	if m == nil {
		return
	}
	forgetSettled(m.settled, effects)
	forgetSettled(m.parked, effects)
}

// arm folds a replayed absorb's timer effects into the table, at the reading the
// scheduler's absorb just took.
func (m *armMirror) arm(effects []state.Effect) {
	if m == nil {
		return
	}
	mirrorArmed(m.armed, effects, m.clock.lastRead())
}

// mirrorTick arms in m any timer a replayed tick's chained transition scheduled, at the
// deadline the scheduler holds, as the live Tick does, then drops the timers the tick
// fired: the ones sched no longer holds. The caller then hands the transitions' effects
// to the service runner, which forgets their settles, as the live Tick does.
func mirrorTick[S comparable, E comparable, C any](m *armMirror, sched *state.Scheduler[S, E, C], results []state.FireResult[S]) {
	if m == nil {
		return
	}
	for i := range results {
		mirrorScheduled(m.armed, sched, results[i].Effects)
	}
	dropUnscheduled(m.armed, sched)
}

// mirrorScheduled folds a fired timer's ScheduleAfter and CancelScheduled effects into
// table, taking each scheduled timer's deadline from sched (Scheduler.Due), so the table
// holds what the scheduler armed whatever clock reads the tick and its transitions took.
// A timer scheduled and then fired or canceled within the tick isn't pending, and isn't
// kept.
func mirrorScheduled[S comparable, E comparable, C any](table map[string]pendingTimer, sched *state.Scheduler[S, E, C], effects []state.Effect) {
	for _, eff := range effects {
		switch e := eff.(type) {
		case state.ScheduleAfter:
			if due, ok := sched.Due(e.ID); ok {
				table[e.ID] = pendingTimer{id: e.ID, due: due, event: e.Event}
			} else {
				delete(table, e.ID)
			}
		case state.CancelScheduled:
			delete(table, e.ID)
		}
	}
}
