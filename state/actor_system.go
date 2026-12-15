package state

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
)

// This file ships the reusable host-driver harness for the actor model. The
// kernel emits SpawnActor / StopActor effects and stays pure; an ActorSystem is
// the small, documented runtime that turns those effects into running child
// machines (actors), owns each actor's mailbox, routes events into mailboxes,
// steps actors via Fire, and on a child actor's completion re-fires the parent's
// onDone / onError event back through the parent's Fire. A production host runs
// actors on real goroutines; the deterministic harness steps actors synchronously
// so actor machines are fully testable without real concurrency.
//
// # Host-driver contract
//
// A host that wants child-machine actors to actually run wraps its (parent)
// instance in an ActorSystem, registers the child-machine behaviors in the actor
// palette, and routes every Fire's effects through it:
//
//	sys := state.NewActorSystem(parent)
//	sys.Register("child", childBehavior)        // bind a child machine by name
//	sys.Absorb(ctx, parent.StartEffects())      // spawn the initial state's actors
//	res := parent.Fire(ctx, ev)
//	dispatch(res.Effects)                        // your own effect dispatch
//	sys.Absorb(ctx, res.Effects)                 // spawn/stop actors from the effects
//
// Absorb scans the effects for SpawnActor (create + run the named child actor) and
// StopActor (stop a running actor and its children). Deliver routes an event into
// a running actor's mailbox; Step drains an actor's mailbox, firing each event
// through that actor and — when the actor reaches its final state — re-firing the
// parent's onDone (carrying the child's output) back through the parent's Fire, or
// on the child's failure onError. A production system runs Step on the actor's own
// goroutine off its mailbox; the deterministic harness drains mailboxes only when
// the test drives it, so actor machines are exercised with no real concurrency.

// ActorBehavior creates a fresh child-machine actor instance bound to the given
// input. It is the actor-palette analog of a ServiceFn: a host registers one per
// child-machine src name, and the ActorSystem calls it to spawn an actor when it
// absorbs a SpawnActor effect for that src. The returned ActorInstance erases the
// child's own (S, E, C) generic parameters behind the ActorInstance interface, so
// a parent of any type can host children of any type. The input is the SpawnActor
// Input is the actor input; a behavior typically Casts its child machine with a
// WithInitialState derived from input.
type ActorBehavior func(input map[string]any) (ActorInstance, error)

// ContextActorBehavior is an ActorBehavior that also gets the context of the step
// spawning the actor (the parent's Fire, or the host call that absorbed the spawn), or
// of the RestoreActors call restoring it. A
// behavior that Casts its child passes it on with WithContext, so the callbacks that
// settle the child's initial state see it too. Register one with RegisterContext.
type ContextActorBehavior func(ctx context.Context, input map[string]any) (ActorInstance, error)

// ActorInstance is a running child actor as the ActorSystem sees it, with the
// child's own (S, E, C) generic parameters erased. A host obtains one by wrapping
// a Cast child *Instance with NewActor; the deterministic test driver and the
// production driver both drive actors purely through this interface.
//
// ActorInstance is a FROZEN, host-implementable interface: its method set is
// LOCKED at v1.0 and no method will be added to it. Post-v1 capabilities ship as a
// SEPARATE optional interface a system discovers by type-asserting an
// ActorInstance value (the io.Reader/io.ReaderAt idiom — Snapshotter already
// follows it), never by widening this one — so a host's bespoke actor keeps
// compiling across minor versions.
type ActorInstance interface {
	// DeliverFire fires one event through the actor, returning whether the actor
	// reached its final state and the output it exposes on completion. The event is
	// the actor's own event type, passed type-erased; an implementation type-asserts
	// it and ignores an event of the wrong type (a no-op, mirroring the kernel's
	// effect-type guards). A backing *Instance implementation also surfaces the
	// SpawnActor / StopActor effects the child itself emitted, so the system can run
	// nested actors — those are returned via ChildEffects.
	DeliverFire(ctx context.Context, event any) (done bool, output any)
	// ChildEffects returns the actor effects the actor emitted on its most recent
	// DeliverFire (and on its initial entry): the SpawnActor / StopActor lifecycle
	// effects so the ActorSystem can spawn or stop the actor's own children, and the
	// SendTo / SendParent / RespondToSender / ForwardEvent communication effects so
	// the system can route the actor's outbound messages. It returns a fresh slice
	// each call and drains the buffer.
	ChildEffects() []Effect
	// Output returns the actor's completion output once it has reached its final
	// state, or nil before then. It lets a host expose a snapshot's output.
	Output() any
}

// envelope is a queued message: the event plus the id of the actor that sent it
// (the sentinel parentActorID for the parent, empty for a host-injected event with
// no origin). The sender is what a RespondToSender resolves against.
type envelope struct {
	event  any
	sender string
}

// running is one running child actor tracked by an ActorSystem.
type runningActor[E comparable] struct {
	inst     ActorInstance
	mailbox  []envelope
	ref      ActorRef
	onDone   E
	onError  E
	hasDone  bool // onDone is a usable parent event (routes completion)
	hasError bool // onError is a usable parent event (routes failure)
	state    string
	done     bool // the actor has reached its final state and been settled
	children []string
	// sender records the id of the actor whose message this actor is currently
	// handling (the origin of the event most recently delivered into its mailbox), so
	// a RespondToSender this actor emits resolves back to that origin. Empty when the
	// current event was injected with no actor origin (then respond is a no-op). The
	// sentinel parentActorID identifies the parent instance as the origin.
	sender string
	// settling is set while one settle owns the actor: from the settle's entry,
	// under the system lock, until it returns. A second settle for the same actor —
	// from another goroutine, or reentrant from the transform itself — finds it set
	// and returns nothing, so two settles never run transforms against one actor
	// and a losing concurrent settle can't rewrite or abort the winner's outcome.
	// The mailbox is untouched: a delivery that finds the actor owned leaves its
	// envelope queued for a later Tick.
	settling bool
}

// parentActorID is the sentinel id the routing layer uses for the parent instance
// (which has no registry entry of its own). A SendParent routes to it, and it is
// recorded as the sender when the parent injects a message into a child, so a
// child's RespondToSender routes back to the parent.
const parentActorID = "\x00parent"

// ActorSystem is the reusable host-driver that turns the kernel's SpawnActor /
// StopActor effects into running child-machine actors, owns each actor's mailbox,
// routes delivered events into mailboxes, steps actors via Fire, and re-fires the
// parent's onDone / onError when a child completes or fails. Its own state is
// concurrency-safe, but settling a child Fires the parent Instance, which is not:
// drive the system and the parent from one goroutine at a time. Construct one per parent instance with NewActorSystem, then
// Register the child-machine behaviors that resolve SpawnActor Src refs; drive it
// by passing each Fire's effects (and the parent's StartEffects) to Absorb, and
// step actors with Deliver / Step.
//
// In the deterministic form the system records each spawned actor and steps it
// only when the test calls Deliver / Step, so actor machines are exercised with no
// real concurrency; a production host instead runs each actor's Step on its own
// goroutine fed by the mailbox.
type ActorSystem[S comparable, E comparable, C any] struct {
	parent *Instance[S, E, C]

	mu       sync.Mutex
	palette  map[string]ContextActorBehavior
	actors   map[string]*runningActor[E]
	bySystem map[string]string // systemId -> id

	// lastOutcome holds the most recently settled actor's output/error so the
	// parent action bound to the onDone / onError transition can read it. It is set
	// under mu immediately before the routing parent Fire and read by the
	// transition's action through LastOutput / LastError.
	lastOutcome actorOutcome

	// lastEscalation holds the most recent unhandled child-actor failure that
	// escalated to the parent because no onError was wired for it (the G3
	// escalate-to-parent default). It is the always-on observable record a failure
	// surfaces through even when no inspector and no handler are wired, so a crash is
	// never silently swallowed. Read through LastEscalation.
	lastEscalation *ActorEscalation

	// parentFireObserver, when set, is called with each parent Fire the system
	// drives. Set with WithParentFireObserver; guarded by mu.
	parentFireObserver func(ParentFire[S])

	// settleAbortObserver, when set, is called with each settle that aborts — every
	// path that drives one, a delivery and the sendTo / sendParent / forwardTo sugar
	// through it, a Tick, or SettleError. Set with WithSettleAbortObserver; guarded
	// by mu.
	settleAbortObserver func(SettleAbort[E])

	// escalationHandler is the optional host policy invoked for each escalation. It
	// is nil by default — the default escalation behavior (record + inspect) needs no
	// handler — and wired with WithEscalationHandler.
	escalationHandler EscalationHandler

	// parentSender records the id of the actor whose message the parent instance is
	// currently handling, so a RespondToSender the parent emits resolves back to that
	// actor. Empty when the parent is handling a host-injected event with no actor
	// origin (then respond is a no-op). It is the parent-side twin of
	// runningActor.sender.
	parentSender string

	// inspector is the optional live observer sink fed actor-lifecycle (spawned /
	// stopped) and inter-actor message (sent / delivered) inspection events. It is
	// nil by default — the system never calls one unless WithActorInspector wired it
	// — so actor inspection is zero-overhead off. It is the host-driver complement to
	// the per-instance Inspector wired with WithInspector: the ActorSystem owns
	// spawning, stopping, and message delivery, which the pure Fire step never sees.
	inspector Inspector

	// transform, when set, rewrites every outcome before it settles, given the event
	// that will carry it, or aborts the settle. It runs in settle before the actor is
	// marked done and before the routing Fire, so an abort, or a panic, leaves the
	// actor running. Set with WithSettleTransform.
	transform func(event E, output any, err error) (out any, outErr error, abort error)
}

// WithActorInspector wires a live observer sink fed the ActorSystem's
// actor-lifecycle and inter-actor message inspection events — actor spawned /
// stopped, and message sent / delivered (the actor-to-actor
// flavor of an event). Pass the same Inspector also wired to the parent
// instance (WithInspector) to observe the whole system on one sink. It is off by
// default; an un-inspected system pays nothing.
func (s *ActorSystem[S, E, C]) WithActorInspector(insp Inspector) *ActorSystem[S, E, C] {
	s.mu.Lock()
	s.inspector = insp
	s.mu.Unlock()
	return s
}

// inspectActor feeds one actor-lifecycle inspection event to the system's
// inspector when one is registered. The nil-inspector default short-circuits, so
// an un-inspected system never allocates or calls. It must be called without the
// system mutex held, since the inspector is host code that may re-enter the system.
func (s *ActorSystem[S, E, C]) inspectActor(id, src string, phase ActorPhase) {
	insp := s.inspectorRef()
	if insp == nil {
		return
	}
	insp.Inspect(InspectionEvent{
		Kind:       InspectActor,
		Machine:    s.parent.machine.name,
		ActorID:    id,
		ActorSrc:   src,
		ActorPhase: phase,
	})
}

// inspectMessage feeds one inter-actor message inspection event to the system's
// inspector when one is registered. Like inspectActor it must be called without the
// system mutex held.
func (s *ActorSystem[S, E, C]) inspectMessage(senderID, targetID string, phase MessagePhase, message any) {
	insp := s.inspectorRef()
	if insp == nil {
		return
	}
	insp.Inspect(InspectionEvent{
		Kind:         InspectMessage,
		Machine:      s.parent.machine.name,
		SenderID:     senderID,
		TargetID:     targetID,
		MessagePhase: phase,
		Message:      fmtState(message),
	})
}

// inspectorRef reads the registered inspector under the system mutex, so a
// concurrent WithActorInspector is observed safely.
func (s *ActorSystem[S, E, C]) inspectorRef() Inspector {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inspector
}

// NewActorSystem returns an ActorSystem driving parent: the instance whose
// SpawnActor / StopActor effects spawn and stop child actors, and through whose
// Fire a completed child's onDone / onError is routed. Register child-machine
// behaviors with Register before absorbing spawn effects.
func NewActorSystem[S comparable, E comparable, C any](parent *Instance[S, E, C]) *ActorSystem[S, E, C] {
	return &ActorSystem[S, E, C]{
		parent:   parent,
		palette:  map[string]ContextActorBehavior{},
		actors:   map[string]*runningActor[E]{},
		bySystem: map[string]string{},
	}
}

// Register binds a child-machine behavior under src in the system's actor palette,
// so a SpawnActor whose Src.Name is src resolves to behavior. It is the actor-model
// analog of Registry.Service: a host registers each child machine it can spawn.
// Registering returns the system for chaining.
func (s *ActorSystem[S, E, C]) Register(src string, behavior ActorBehavior) *ActorSystem[S, E, C] {
	return s.RegisterContext(src, func(_ context.Context, input map[string]any) (ActorInstance, error) {
		return behavior(input)
	})
}

// RegisterContext is Register for a behavior that gets the spawning step's context.
// Registering a src again, with either method, replaces its behavior.
func (s *ActorSystem[S, E, C]) RegisterContext(src string, behavior ContextActorBehavior) *ActorSystem[S, E, C] {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.palette[src] = behavior
	return s
}

// Absorb scans effects, spawning an actor for each SpawnActor (resolving its Src
// against the palette and running the child machine) and stopping the actor for
// each StopActor (auto-stop-on-exit, recursively stopping the actor's children).
// It is how a host wires Fire's output back into the system; call it with the
// effects of every Fire (and once with the parent's StartEffects for the initial
// state). A SpawnActor that declared no OnDone / OnError, or whose declared event is
// not the parent's event type, still spawns the actor (a fire-and-forget child) but
// routes no completion event. A declared scalar event decoded from a JSON effect
// envelope, such as a float64 for an int-enum event, counts as the parent's event
// type when it decodes into it (see envelopeEvent).
//
// A SpawnActor whose Src does not resolve against the palette is settled
// immediately as an error: its OnError (when usable) is fired through the parent so
// the parent routes onError rather than hanging, mirroring the ServiceRunner's
// unbound-service handling.
func (s *ActorSystem[S, E, C]) Absorb(ctx context.Context, effects []Effect) {
	s.absorb(ctx, effects, nil)
}

// AbsorbFor is Absorb for the effects of a parent Fire(event): it additionally lets
// a ForwardEvent the parent emits forward event verbatim to a child. Use it (rather
// than Absorb) when the parent ran forwardTo on the event — one a host injected, or
// one the system itself drove the parent with: a message an actor sent, a settle's
// routing event, a failed spawn's declared onError. Absorb suffices for sendTo /
// sendParent / respond and all lifecycle effects.
func (s *ActorSystem[S, E, C]) AbsorbFor(ctx context.Context, event any, effects []Effect) {
	s.absorb(ctx, effects, event)
}

// AbsorbRespawn is Absorb for actors a host spawns again after rebuilding the parent
// from a record that already holds every parent Fire their earlier start drove, as the
// durable runner's Recover does for the actors that were running. Each actor it spawns
// starts as under Absorb, but its start doesn't reach the parent again: no message it,
// or an actor it sends to or spawns, sends the parent while it starts, and no onDone or
// onError of a nested actor its start spawns, fires the parent. Such a Fire is dropped,
// so WithParentFireObserver doesn't see it. What the earlier start can't have driven
// still fires the parent, since each actor in effects was running: the onError of one
// whose spawn fails now, and the onDone or onError of one that settles as the others
// start. A nested actor's failure with no onError doesn't escalate again either, while
// one in effects that fails now does. The effects such a Fire drives absorb as under
// AbsorbFor, carrying the event that drove it: an actor its state spawns, or one it
// sends to or forwards to, reaches the parent or the target with the event intact.
// Its other effects absorb as under Absorb. The quiet rides the call chain that spawns each actor,
// so a delivery another goroutine makes while AbsorbRespawn runs reaches the parent as
// usual, and it ends when AbsorbRespawn returns.
func (s *ActorSystem[S, E, C]) AbsorbRespawn(ctx context.Context, effects []Effect) {
	respawned := map[string]bool{}
	for _, eff := range effects {
		if e, ok := eff.(SpawnActor); ok {
			respawned[e.ID] = true
		}
	}
	q := &respawnQuiet{respawned: respawned}
	// The quiet ends with AbsorbRespawn, even for a context an actor's behavior kept.
	defer q.ended.Store(true)
	for _, eff := range effects {
		if e, ok := eff.(SpawnActor); ok {
			s.respawnOne(ctx, q, e)
			continue
		}
		s.absorb(ctx, []Effect{eff}, nil)
	}
}

// respawnQuiet is the quiet of one AbsorbRespawn: it rides the context of the call
// chain that spawns each actor, so only that chain's messages to the parent are dropped,
// and a delivery another goroutine makes meanwhile is heard.
type respawnQuiet struct {
	// respawned holds the ids of the actors AbsorbRespawn was given, whose failed spawn
	// or settle fires the parent even while it's quiet.
	respawned map[string]bool
	// ended is set when AbsorbRespawn returns, ending the quiet.
	ended atomic.Bool
}

// quietKey is the context key a respawnQuiet rides under.
type quietKey struct{}

// quietOf returns the quiet ctx carries, or nil when ctx carries none or AbsorbRespawn
// has returned.
func quietOf(ctx context.Context) *respawnQuiet {
	q, _ := ctx.Value(quietKey{}).(*respawnQuiet)
	if q == nil || q.ended.Load() {
		return nil
	}
	return q
}

// heard returns ctx with the quiet lifted, for a parent Fire that's new and so is all
// it drives.
func heard(ctx context.Context) context.Context {
	if quietOf(ctx) == nil {
		return ctx
	}
	return context.WithValue(ctx, quietKey{}, (*respawnQuiet)(nil))
}

// respawnOne spawns e with the parent quiet on its call chain, so its start doesn't
// reach the parent.
func (s *ActorSystem[S, E, C]) respawnOne(ctx context.Context, q *respawnQuiet, e SpawnActor) {
	s.spawn(context.WithValue(ctx, quietKey{}, q), e)
}

// hearing reports how a parent Fire for actor id's failed spawn or settle goes on ctx's
// call chain: dropped, when it's part of the start AbsorbRespawn is repeating, or fired
// with the parent heard again, when id is an actor AbsorbRespawn was given, which was
// running, so the Fire is new and so is all it drives.
func hearing(ctx context.Context, id string) (drop, lift bool) {
	q := quietOf(ctx)
	if q == nil {
		return false, false
	}
	if q.respawned[id] {
		return false, true
	}
	return true, false
}

// absorb scans effects emitted by the parent instance while handling curEvent,
// spawning/stopping actors and routing the parent's outbound messages (the parent
// is the sender). curEvent is nil for the plain Absorb path (a parent ForwardEvent
// is then a no-op, as there is no event to forward).
func (s *ActorSystem[S, E, C]) absorb(ctx context.Context, effects []Effect, curEvent any) {
	for _, eff := range effects {
		switch e := eff.(type) {
		case SpawnActor:
			s.spawn(ctx, e)
		case StopActor:
			s.stop(e.ID)
		case SendTo, SendParent, RespondToSender, ForwardEvent:
			s.routeComm(ctx, parentActorID, curEvent, eff)
		}
	}
}

// spawn creates and registers a running actor from a SpawnActor effect. On an
// unbound Src it fires the parent's onError (when usable) so completion still
// routes.
// propagateTrace puts a freshly spawned or restored child actor into full trace
// mode when the parent instance runs in full mode, so the parent's observability
// choice (notably a journal/replay host such as the durable runner) reaches the
// whole actor subtree. It uses an optional-interface assertion so a host's own
// ActorInstance implementation is left untouched.
func (s *ActorSystem[S, E, C]) propagateTrace(inst ActorInstance) {
	if s.parent == nil || !s.parent.traceFull {
		return
	}
	if ft, ok := inst.(interface {
		inheritObservability(full, unbounded bool)
	}); ok {
		ft.inheritObservability(s.parent.traceFull, s.parent.histUnbounded)
	}
}

func (s *ActorSystem[S, E, C]) spawn(ctx context.Context, e SpawnActor) {
	s.mu.Lock()
	behavior, ok := s.palette[e.Src.Name]
	if _, exists := s.actors[e.ID]; exists {
		s.mu.Unlock()
		return // idempotent: a re-absorbed spawn is a no-op
	}
	s.mu.Unlock()

	if !ok {
		s.routeError(ctx, e, &UnboundActorError{Name: e.Src.Name})
		return
	}
	inst, err := behavior(ctx, e.Input)
	if err != nil {
		s.routeError(ctx, e, err)
		return
	}
	s.propagateTrace(inst)

	ra := &runningActor[E]{
		inst:  inst,
		ref:   ActorRef{ID: e.ID, SystemID: e.SystemID, Src: e.Src.Name},
		state: e.State,
	}
	// The spawn's own flags say whether an outcome event was declared, so an unset
	// one — the zero event an invoke's or spawn's omitted option leaves, which is
	// still the parent's event type — routes nothing: a success with no onDone
	// settles as a fire-and-forget no-op, a failure with no onError escalates, as a
	// spawn that declared neither always has.
	if e.HasDone {
		if d, ok := envelopeEvent[E](e.OnDone); ok {
			ra.onDone = d
			ra.hasDone = true
		}
	}
	if e.HasError {
		if er, ok := envelopeEvent[E](e.OnError); ok {
			ra.onError = er
			ra.hasError = true
		}
	}

	s.mu.Lock()
	s.actors[e.ID] = ra
	if e.SystemID != "" {
		s.bySystem[e.SystemID] = e.ID
	}
	s.mu.Unlock()

	s.inspectActor(e.ID, e.Src.Name, ActorSpawned)

	// Run the actor's own initial-entry child effects (nested actors), tracked
	// under this actor so stopping it cascades to them. There is no event in flight
	// on initial entry, so a ForwardEvent here has nothing to forward.
	s.absorbChildren(ctx, e.ID, nil, inst.ChildEffects())
}

// routeError fires the parent's onError for a spawn that could not start (an
// unbound Src or a behavior that returned an error). When the spawn declared a
// usable onError the failure routes there (unchanged); when it declared none, or
// one that isn't the parent's event type (after envelopeEvent's re-decode of a
// JSON-decoded envelope value), the spawn failure escalates to the parent
// as a typed ActorEscalation rather than being silently swallowed (the G3 default),
// so a spawn that cannot start is never lost.
func (s *ActorSystem[S, E, C]) routeError(ctx context.Context, e SpawnActor, err error) {
	drop, lift := hearing(ctx, e.ID)
	// A failure the start AbsorbRespawn is repeating was routed or escalated when it
	// first happened.
	if drop {
		return
	}
	// A spawn that declared no onError escalates the failure, as one whose declared
	// onError isn't the parent's event type does: the unset outcome leaves the zero
	// event, which must not route.
	if !e.HasError {
		s.escalate(ctx, &runningActor[E]{ref: ActorRef{ID: e.ID, SystemID: e.SystemID, Src: e.Src.Name}}, "", err)
		return
	}
	ev, ok := envelopeEvent[E](e.OnError)
	if !ok {
		s.escalate(ctx, &runningActor[E]{ref: ActorRef{ID: e.ID, SystemID: e.SystemID, Src: e.Src.Name}}, "", err)
		return
	}
	if lift {
		ctx = heard(ctx)
	}
	res := s.parent.Fire(ctx, ev)
	s.noteParentFire(ParentFire[S]{Result: res, ActorID: e.ID, SpawnFailed: true})
	// AbsorbFor carries the onError event, so a forwardTo on the transition it drove
	// forwards that event, not nil.
	s.AbsorbFor(ctx, ev, res.Effects)
}

// envelopeEvent returns a type-erased event an effect carries (a spawn's or
// service's declared outcome, a timer's event, a message to an actor) as the
// receiving machine's event type E. An event already of type E is returned as is.
// An event that came back from a JSON round trip of the effect envelope holds what
// encoding/json decodes a scalar into: a float64 for a number, a plain string or
// bool. Such a value is re-encoded and decoded into E, as RestoreActors decodes its
// snapshot's routing events, so an int-enum or named-string event routes after the
// round trip as it did before it.
//
// The decode is strict. A value E can't hold, such as 1.5 for an int enum, is not
// usable, and neither is a float64 of 2^53 or more in magnitude, which may already have
// been rounded on decode and would route as a different event. A composite (a map
// or slice) is never re-decoded: decoding ignores unknown keys and leaves missing
// fields at zero, so it could route the zero event an unset outcome leaves, and a
// host on composite events reloads declared outcomes from the typed IR, as
// SpawnActor.UnmarshalJSON documents. A value of any other type was never E and
// stays unusable.
//
// The re-decode can't tell a decoded value from an in-process one of the same
// kind, so a plain string, number or bool that decodes into E counts as E on the
// live path too, where it used to route nothing. It runs only when the type
// assertion fails, so an event already of type E costs nothing extra.
func envelopeEvent[E comparable](v any) (E, bool) {
	if ev, ok := v.(E); ok {
		return ev, true
	}
	var ev E
	switch x := v.(type) {
	case float64:
		if math.Abs(x) > maxExactFloatInt {
			return ev, false
		}
	case json.Number, string, bool:
	default:
		return ev, false
	}
	raw, err := json.Marshal(v)
	if err != nil {
		return ev, false
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		return ev, false
	}
	return ev, true
}

// maxExactFloatInt is 2^53-1, the largest integer magnitude a decoded float64 holds
// unambiguously: 2^53+1 rounds to 2^53, so a float64 of 2^53 may stand for either.
const maxExactFloatInt = 1<<53 - 1

// stop removes the actor under id and recursively stops its children. Stopping an
// unknown id is a no-op (auto-stop-on-exit safety).
func (s *ActorSystem[S, E, C]) stop(id string) {
	s.mu.Lock()
	ra, ok := s.actors[id]
	if !ok {
		s.mu.Unlock()
		return
	}
	delete(s.actors, id)
	if ra.ref.SystemID != "" {
		delete(s.bySystem, ra.ref.SystemID)
	}
	children := append([]string(nil), ra.children...)
	src := ra.ref.Src
	s.mu.Unlock()
	s.inspectActor(id, src, ActorStopped)
	for _, c := range children {
		s.stop(c)
	}
}

// Stop stops the actor identified by ref (and its children), so a machine that
// holds an ActorRef can explicitly tear an actor down. Stopping an unknown actor
// is a no-op.
func (s *ActorSystem[S, E, C]) Stop(ref ActorRef) { s.stop(ref.ID) }

// Ref returns the ActorRef for the running actor under id, and whether such an
// actor is running. The spawning machine stores the ref in its context (the host's
// spawn action reads it from the system after Absorb) to address the actor later.
func (s *ActorSystem[S, E, C]) Ref(id string) (ActorRef, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ra, ok := s.actors[id]
	if !ok {
		return ActorRef{}, false
	}
	return ra.ref, true
}

// RefBySystemID returns the ActorRef for the actor registered under the given
// its systemId, and whether one is running. It lets a sibling address an
// actor by its well-known system name rather than by spawn id.
func (s *ActorSystem[S, E, C]) RefBySystemID(systemID string) (ActorRef, bool) {
	s.mu.Lock()
	id, ok := s.bySystem[systemID]
	if !ok {
		s.mu.Unlock()
		return ActorRef{}, false
	}
	s.mu.Unlock()
	return s.Ref(id)
}

// Running reports the number of live (spawned, not-stopped, not-completed) actors.
// A test asserts on it to confirm an actor spawned or was auto-stopped on exit.
func (s *ActorSystem[S, E, C]) Running() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, ra := range s.actors {
		if !ra.done {
			n++
		}
	}
	return n
}

// IsRunning reports whether an actor with the given id is live.
func (s *ActorSystem[S, E, C]) IsRunning(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	ra, ok := s.actors[id]
	return ok && !ra.done
}

// Deliver routes event into the mailbox of the actor identified by ref, then
// drains the actor (Step) so the delivered event is processed and any resulting
// completion is routed to the parent. It returns whether the actor was found
// running. An abort a WithSettleTransform function returns for a settle the
// delivery drives isn't reported to Deliver's caller: the abort went to the
// delivery's Tick, whose results Deliver drops, so the actor stays running —
// with its machine already final, since the settle the transform aborted was the
// actor's completion. A later delivery or Tick doesn't step that final machine
// (its event has no transition left to fire): it retries settling the final
// outcome through the same ownership path as any settle, so the transform runs
// again, an abort is reported again to the observer, and once the transform
// stops aborting the good output lands through onDone — nothing is misrouted
// through onError. The abort itself is still reported, on this path as on every
// path that drives a settle, only to the WithSettleAbortObserver; a host that
// records aborts wires one. A delivery whose actor a concurrent
// settle still owns leaves its envelope queued (see Tick) and returns true: the
// actor was running. Deliver is the delivery mechanism the sendTo /
// sendParent / respond / forwardTo action sugar routes through; a host (or a test)
// may also call it directly to inject an event into an actor from outside.
func (s *ActorSystem[S, E, C]) Deliver(ctx context.Context, ref ActorRef, event any) bool {
	return s.deliver(ctx, ref.ID, event, "")
}

// deliver enqueues event into the actor under id, tagged with senderID (the origin
// the actor's RespondToSender resolves against), then drains the actor. It reports
// whether the actor was found running; delivering to an unknown or settled actor is
// a no-op returning false.
func (s *ActorSystem[S, E, C]) deliver(ctx context.Context, id string, event any, senderID string) bool {
	s.mu.Lock()
	ra, ok := s.actors[id]
	if !ok || ra.done {
		s.mu.Unlock()
		return false
	}
	ra.mailbox = append(ra.mailbox, envelope{event: event, sender: senderID})
	s.mu.Unlock()
	s.Tick(ctx, id)
	return true
}

// DeliverByID is Deliver keyed by raw actor id, for a host that tracks ids rather
// than refs.
func (s *ActorSystem[S, E, C]) DeliverByID(ctx context.Context, id string, event any) bool {
	return s.Deliver(ctx, ActorRef{ID: id}, event)
}

// finalActor is the optional interface a backing ActorInstance implements to
// report that its machine has already reached its final configuration, so a
// delivery or Tick to an actor a settle left running — a transform aborted
// before it could mark the actor done — retries settling the final outcome
// rather than stepping a machine that has no step left. The standard
// actorAdapter implements it; a host's own ActorInstance need not, in which case
// a delivery steps the actor as before. It follows the frozen-interface growth
// pattern: ActorInstance's method set stays locked at v1.0 and capabilities
// arrive as separate optional interfaces the system discovers by assertion.
type finalActor interface {
	// InFinal reports whether the actor's machine is in its final configuration.
	InFinal() bool
}

// eventHandler is the optional interface a backing ActorInstance implements to
// report the event its most recent DeliverFire handled, which a ForwardEvent
// forwards. The standard actorAdapter implements it; for a host's own ActorInstance
// that doesn't, the delivered event is forwarded as is.
type eventHandler interface {
	HandledEvent() any
}

// Tick drains the mailbox of the actor under id, firing each queued event through
// the actor in order. When the actor reaches its final state it is settled: the
// parent's onDone event (carrying the child's output) is fired through the parent
// and the resulting effects absorbed; nested-child effects the actor emits are
// absorbed too. It returns the parent FireResults produced by completion routing,
// in order (empty when the actor did not complete), and, when a WithSettleTransform
// function aborts the settle, one FireResult whose Err is the abort, as the
// ServiceRunner's Tick reports its abort: no event fired, and the actor stays
// running — and the abort is reported to the WithSettleAbortObserver, as every
// path's is. An actor whose machine is already final — a settle a transform
// aborted left it running — has no step left to run, so a Tick of it never steps
// the machine, a queued envelope or none: it retries settling the final outcome
// through the same ownership path as any settle, transform, abort report and
// all, so the good output lands once the transform stops aborting. A settle whose
// actor a concurrent settle still owns is waited out
// rather than dropped: Tick holds the actor's real completion, so it settles once
// the owner releases. An actor a settle still in flight owns is otherwise left
// alone, its queued envelope left for a later Tick, so no step runs against an
// outcome a concurrent settle is rewriting. Tick is the ActorSystem's
// advance verb — the host-driver counterpart of Scheduler.Tick and
// ServiceRunner.Tick — safe to call with an empty mailbox (a no-op) and is how the
// deterministic driver advances an actor; a production driver runs it from the
// actor's own goroutine.
func (s *ActorSystem[S, E, C]) Tick(ctx context.Context, id string) []FireResult[S] {
	var out []FireResult[S]
	for {
		s.mu.Lock()
		ra, ok := s.actors[id]
		// An actor a settle still in flight owns is left alone: its envelope stays
		// queued, for the settle's caller or a later Tick of the host's, rather than
		// stepped against an outcome a concurrent settle is rewriting.
		if !ok || ra.done || ra.settling {
			s.mu.Unlock()
			return out
		}
		inst := ra.inst
		// A running actor whose machine is already final — one a settle's transform
		// aborted left it, or a child Cast straight into its final state — has no
		// step left to run: firing the delivered event would fail as "state is
		// final" and settle the actor's completed outcome as a failure through
		// onError (or an escalation). Retry settling the final outcome instead,
		// through the same ownership path as any settle: the transform runs again,
		// an abort is reported again to the WithSettleAbortObserver, and once the
		// transform stops aborting the good output lands through onDone. Any queued
		// envelope goes with it: its event has no transition left to fire. The
		// retry runs with an empty mailbox too, so a host's bare Tick lands the
		// outcome a delivery's abort left unsettled.
		if fp, final := inst.(finalActor); final && fp.InFinal() {
			ra.mailbox = nil
			s.mu.Unlock()
			if res, ok := s.settleCompletion(ctx, id, ra, inst.Output(), nil); ok || res.Err != nil {
				out = append(out, res)
			}
			return out
		}
		if len(ra.mailbox) == 0 {
			s.mu.Unlock()
			return out
		}
		env := ra.mailbox[0]
		ra.mailbox = ra.mailbox[1:]
		ra.sender = env.sender
		s.mu.Unlock()

		done, output, panicErr := deliverFireGuarded(ctx, inst, env.event)
		if panicErr != nil {
			if p, ok := panicErr.(*ActorPanicError); ok {
				p.ActorID = id
			}
			// A child that panicked while stepping is a failure: settle it as an error
			// so its onError routes, or — with no onError — escalate to the parent. The
			// panic never crashes the host driver. A transform that aborts the settle
			// reports the abort here instead, leaving the actor running.
			if res, ok := s.settleCompletion(ctx, id, ra, nil, panicErr); ok || res.Err != nil {
				out = append(out, res)
			}
			return out
		}
		// Spawn/stop the actor's own children and route the messages it sent. The
		// actor is the sender for any message it emits, and the event it is handling
		// is what a ForwardEvent forwards verbatim.
		handled := env.event
		if h, ok := inst.(eventHandler); ok {
			handled = h.HandledEvent()
		}
		s.absorbChildren(ctx, id, handled, inst.ChildEffects())
		if done {
			if res, ok := s.settleCompletion(ctx, id, ra, output, nil); ok || res.Err != nil {
				out = append(out, res)
			}
			return out
		}
	}
}

// absorbChildren spawns/stops an actor's nested children (tracking the child ids
// under the actor so stopping it stops them) and routes the SendTo / SendParent /
// RespondToSender / ForwardEvent messages the actor emitted while handling
// curEvent. The emitting actor (selfID) is recorded as the sender of every message
// it sends; a ForwardEvent forwards curEvent verbatim.
func (s *ActorSystem[S, E, C]) absorbChildren(ctx context.Context, selfID string, curEvent any, effects []Effect) {
	for _, eff := range effects {
		switch e := eff.(type) {
		case SpawnActor:
			s.spawn(ctx, e)
			s.mu.Lock()
			if ra, ok := s.actors[selfID]; ok {
				if _, live := s.actors[e.ID]; live {
					ra.children = append(ra.children, e.ID)
				}
			}
			s.mu.Unlock()
		case StopActor:
			s.stop(e.ID)
		case SendTo, SendParent, RespondToSender, ForwardEvent:
			s.routeComm(ctx, selfID, curEvent, eff)
		}
	}
}

// routeComm delivers one actor-communication effect emitted by the actor selfID
// while it handled curEvent. SendTo / ForwardEvent address a target by id or
// systemId; SendParent routes to the parent instance; RespondToSender routes to the
// origin of curEvent (selfID's recorded sender). The emitting actor is the sender of
// every message it sends; an unresolved or absent target is a no-op.
func (s *ActorSystem[S, E, C]) routeComm(ctx context.Context, selfID string, curEvent any, eff Effect) {
	switch e := eff.(type) {
	case SendTo:
		if target, ok := s.resolveTarget(e.TargetID, e.SystemID); ok {
			s.dispatch(ctx, target, e.Event, selfID)
		}
	case ForwardEvent:
		if target, ok := s.resolveTarget(e.TargetID, e.SystemID); ok {
			s.dispatch(ctx, target, curEvent, selfID)
		}
	case SendParent:
		// The parent instance has no parent of its own: its sendParent is a no-op,
		// mirroring a top-level machine.
		if selfID == parentActorID {
			return
		}
		s.dispatch(ctx, parentActorID, e.Event, selfID)
	case RespondToSender:
		s.mu.Lock()
		var origin string
		if selfID == parentActorID {
			origin = s.parentSender
		} else if ra, ok := s.actors[selfID]; ok {
			origin = ra.sender
		}
		s.mu.Unlock()
		if origin != "" {
			s.dispatch(ctx, origin, e.Event, selfID)
		}
	}
}

// resolveTarget resolves a send target to a concrete actor id: targetID directly,
// or the actor registered under systemID when targetID is empty. It reports false
// when neither resolves to a known actor (the send is then a no-op). The parent
// sentinel addresses the parent instance.
func (s *ActorSystem[S, E, C]) resolveTarget(targetID, systemID string) (string, bool) {
	if targetID == parentActorID {
		return parentActorID, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if targetID != "" {
		if _, ok := s.actors[targetID]; ok {
			return targetID, true
		}
		return "", false
	}
	if systemID != "" {
		if id, ok := s.bySystem[systemID]; ok {
			return id, true
		}
	}
	return "", false
}

// dispatch delivers event to targetID on behalf of senderID. The parent sentinel
// routes the event into the parent instance's Fire (recording senderID so a parent
// RespondToSender resolves back); any other id routes into that actor's mailbox and
// drains it. This is the single path every routed message flows through, so parent
// and child delivery share their sender bookkeeping.
func (s *ActorSystem[S, E, C]) dispatch(ctx context.Context, targetID string, event any, senderID string) {
	if targetID == parentActorID && quietOf(ctx) != nil {
		return
	}
	s.inspectMessage(senderID, targetID, MessageSent, event)
	if targetID == parentActorID {
		s.fireParentFrom(ctx, event, senderID)
		s.inspectMessage(senderID, targetID, MessageDelivered, event)
		return
	}
	if s.deliver(ctx, targetID, event, senderID) {
		s.inspectMessage(senderID, targetID, MessageDelivered, event)
	}
}

// fireParentFrom fires event through the parent instance, recording senderID as the
// origin so a RespondToSender the parent emits resolves back to it, then absorbs the
// parent's resulting effects (spawns/stops and any messages the parent sends). The
// event must be the parent's event type, or decode into it from its JSON envelope
// (see envelopeEvent); any other event is a no-op.
func (s *ActorSystem[S, E, C]) fireParentFrom(ctx context.Context, event any, senderID string) {
	ev, ok := envelopeEvent[E](event)
	if !ok {
		return
	}
	s.mu.Lock()
	prev := s.parentSender
	s.parentSender = senderID
	s.mu.Unlock()

	res := s.parent.Fire(ctx, ev)
	s.noteParentFire(ParentFire[S]{Result: res, ActorID: senderID})
	// AbsorbFor carries the event the actor sent, so a forwardTo on the transition it
	// drove forwards that event, not nil.
	s.AbsorbFor(ctx, ev, res.Effects)

	s.mu.Lock()
	s.parentSender = prev
	s.mu.Unlock()
}

// settle routes the actor's completion through the parent: on success the
// parent's onDone fires (carrying output via LastOutput), on failure onError. A
// WithSettleTransform function runs first for a settle that routes a completion —
// before the actor is marked done and before the routing Fire — so one that aborts,
// or panics, leaves the actor running, with its machine already final when the
// settle was the actor's completion: a later delivery or Tick retries that settle
// rather than stepping the final machine (see WithSettleTransform). An abort is
// reported as the ServiceRunner's
// is (see WithSettleTransform), to the WithSettleAbortObserver on every path that
// drives the settle. A settle that routes nothing runs no transform, settling
// exactly as with none set. It returns the parent FireResult and true when
// a routing event fired, or false when the actor routes no completion or is unknown.
//
// One settle owns the actor at a time: a settle that finds the actor already
// settled, or owned by a settle still in flight — another goroutine's, or the
// transform's own reentrant call — returns the zero result and false, firing
// nothing and running no transform, so a losing concurrent settle can't rewrite
// or abort the winner's outcome.
//
// When the actor FAILED and no onError was wired, settle does not silently swallow
// the failure: it escalates to the parent as a typed, observable ActorEscalation
// (the G3 escalate-to-parent default), so an unhandled child crash always surfaces.
// A clean completion with no onDone remains a fire-and-forget no-op — except a
// failure the transform rewrote into such a completion, which escalates the
// ORIGINAL error: a transform may rewrite the outcome, not erase the failure.
func (s *ActorSystem[S, E, C]) settle(ctx context.Context, id string, output any, err error) (FireResult[S], bool) {
	s.mu.Lock()
	ra, ok := s.actors[id]
	if !ok || ra.done || ra.settling {
		s.mu.Unlock()
		return FireResult[S]{}, false
	}
	ra.settling = true
	s.mu.Unlock()
	defer s.releaseSettle(ra)
	// The transform runs only when the settle routes a completion: the actor
	// succeeded and its invocation wired an onDone (ra.hasDone), or failed and wired
	// an onError (ra.hasError). A settle that routes nothing — a success with no
	// onDone, a failure with no onError — runs no transform, exactly as with none
	// set: nothing consumes the outcome, so nothing may rewrite or abort it, and
	// LastOutput and LastError report the raw outcome. ra's routing fields are
	// written only at its spawn, before it is published under the lock, so reading
	// them here, outside it, is safe.
	routed := (err == nil && ra.hasDone) || (err != nil && ra.hasError)
	// The respawn drop is decided before the transform runs: a settle a host's
	// respawn replay drops (hearing) fires nothing and records nothing, so nothing
	// may rewrite or abort it either — an outcome that differs on the respawn, such
	// as one that won't encode, can't fail a settle that is thrown away.
	drop, lift := hearing(ctx, id)
	// origErr keeps the failure the actor produced, for the escalation below: the
	// transform may rewrite it into a success nothing routes.
	origErr := err
	if s.transform != nil && routed && !drop {
		ev := ra.onDone
		if err != nil {
			ev = ra.onError
		}
		// The transform runs outside the lock, before the actor is marked done, so an
		// abort, or a panic in the transform, leaves the actor running and settleable
		// again. It may stop the actor and spawn another under the same id while it
		// runs, so from here the settle holds to ra, the actor it began for: only that
		// actor, still running, settles or reports an abort.
		var abort error
		if output, err, abort = s.applySettleTransform(ev, ra, output, err); abort != nil {
			// An actor stopped, settled, or respawned under the same id while the
			// transform ran reports no abort, as the ServiceRunner's stale settle does:
			// the abort came from the actor the transform ran for, and nothing of that
			// actor is in flight to settle again. The done recheck runs under the
			// lock, so a settle that lost to the one settling the actor reports
			// nothing.
			if !s.sameActor(id, ra) {
				return FireResult[S]{}, false
			}
			s.noteSettleAbort(SettleAbort[E]{ActorID: id, Event: ev, Abort: abort})
			return FireResult[S]{Err: abort}, false
		}
	}
	s.mu.Lock()
	if cur, ok := s.actors[id]; !ok || cur != ra || cur.done {
		s.mu.Unlock()
		return FireResult[S]{}, false
	}
	ra.done = true
	children := append([]string(nil), ra.children...)
	parentID := s.parentOf(id)
	var ev E
	var route bool
	if err != nil {
		ev, route = ra.onError, ra.hasError
	} else {
		ev, route = ra.onDone, ra.hasDone
	}
	s.lastOutcome = actorOutcome{output: output, err: err, set: true}
	s.mu.Unlock()

	// A completed actor's children are torn down with it.
	for _, c := range children {
		s.stop(c)
	}
	if !route {
		// G3 default: an unhandled child FAILURE (no onError wired) escalates to the
		// parent as a typed, observable ActorEscalation rather than being silently
		// swallowed. A clean completion with no onDone is still a fire-and-forget
		// no-op — only a failure escalates. A failure the transform rewrote into
		// such a completion escalates the ORIGINAL error (origErr): a transform may
		// rewrite the outcome, not erase the failure. A failure the start
		// AbsorbRespawn is repeating escalated when it first happened.
		escErr := err
		if escErr == nil {
			escErr = origErr
		}
		if escErr != nil && !drop {
			s.escalate(ctx, ra, parentID, escErr)
		}
		return FireResult[S]{}, false
	}
	if drop {
		return FireResult[S]{}, false
	}
	if lift {
		ctx = heard(ctx)
	}
	// Deliver the child's output/error to the parent's onDone/onError transition's
	// Assign through the done-event payload (AssignCtx.Event), not a side channel:
	// the reducer reads it from AssignCtx.Event. LastOutput/LastError remain for
	// parent actions that still read the outcome read-only.
	var payload any
	if err != nil {
		payload = err
	} else {
		payload = output
	}
	res := s.parent.Fire(ctx, ev, WithEventData(payload))
	s.noteParentFire(ParentFire[S]{Result: res, ActorID: id, Settle: true, Output: output, Err: err})
	// AbsorbFor carries the settle's routing event, so a forwardTo on the transition
	// it drove forwards that event, not nil.
	s.AbsorbFor(ctx, ev, res.Effects)
	return res, true
}

// SettleError fails the running actor under id explicitly (e.g. a host-detected
// child crash), routing the parent's onError. It returns the parent FireResult and
// true, or false when id is not running or routes no onError. When a
// WithSettleTransform function aborts the settle, it returns false with the abort,
// as given, in FireResult.Err, fires nothing and leaves the actor running, as the
// ServiceRunner's settle does, and reports the abort to the WithSettleAbortObserver.
// It also returns the zero result and false when the actor has already settled —
// a previous settle's, not a stop's — or another settle still in flight owns it:
// one settle owns an actor at a time, so a host retrying after an abort wins the
// ownership once the first returns. When no onError was
// wired, the failure escalates to the parent as a typed ActorEscalation rather than
// being swallowed (the G3 default), so the returned false still means "no onError
// event fired" — not "the failure was lost".
func (s *ActorSystem[S, E, C]) SettleError(ctx context.Context, id string, err error) (FireResult[S], bool) {
	return s.settle(ctx, id, nil, err)
}

// actorOutcome is the output/error of the most recently settled actor, exposed
// through LastOutput / LastError for the parent's onDone / onError action to read.
// set distinguishes "no settlement yet" from a zero output.
type actorOutcome struct {
	output any
	err    error
	set    bool
}

// IDs returns the ids of all live actors, sorted, for deterministic host
// iteration (e.g. delivering to or stepping every actor in a stable order).
func (s *ActorSystem[S, E, C]) IDs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.actors))
	for id, ra := range s.actors {
		if !ra.done {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	return ids
}

// LastOutput returns the output the most recently settled actor produced, and true
// when that settlement was a success. The parent action bound to an actor's onDone
// transition reads it to consume the child's output; it is valid only during the
// synchronous parent Fire the settlement triggers. It returns false after a failure
// or before any settlement.
func (s *ActorSystem[S, E, C]) LastOutput() (any, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lastOutcome.err != nil {
		return nil, false
	}
	return s.lastOutcome.output, s.lastOutcome.set
}

// LastError returns the error the most recently settled actor produced, or nil
// when the last settlement was a success or none has occurred.
func (s *ActorSystem[S, E, C]) LastError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastOutcome.err
}

// ParentFire is one parent Fire an ActorSystem drove, as WithParentFireObserver
// reports it.
type ParentFire[S comparable] struct {
	// Result is the parent Fire's result. A refused Fire carries its error.
	Result FireResult[S]
	// ActorID is the actor the Fire came from: the one that settled, sent the message,
	// or couldn't start.
	ActorID string
	// SpawnFailed reports that the Fire routed the onError of a spawn that couldn't
	// start (an unbound Src, or a behavior that returned an error).
	SpawnFailed bool
	// Settle reports that the Fire routed a settled actor's onDone or onError, which
	// carried the actor's outcome as its event data (WithEventData): Err for an onError,
	// Output for an onDone. A message the actor sent the parent, or the onError of a
	// spawn that couldn't start, carries none.
	Settle bool
	// Output is the settled actor's output, when Settle is set and Err is nil.
	Output any
	// Err is the settled actor's failure, when Settle is set and it failed.
	Err error
}

// WithParentFireObserver calls observe with each parent Fire the system drives (an
// actor's onDone or onError, a message it sends the parent, a failed spawn's
// onError), in fire order, refused ones included, after the Fire returns and before
// its effects are absorbed. A host that records what a delivery or spawn drove uses
// it: a parent Fire refused because the context it ran under ended reports that
// context's error, so the host can tell a refusal it can't replay from one it can,
// and Settle, Output and Err say which Fire carried an actor's outcome, and what it
// was. observe runs on the goroutine that drove the Fire, with no lock of the system's
// held, so it may read the system but must not drive it. Calls from Fires driven on
// different goroutines can overlap, so observe must be safe for concurrent use.
// Setting it returns the system for chaining.
func (s *ActorSystem[S, E, C]) WithParentFireObserver(observe func(ParentFire[S])) *ActorSystem[S, E, C] {
	s.mu.Lock()
	s.parentFireObserver = observe
	s.mu.Unlock()
	return s
}

// SettleAbort is one aborted settle, as WithSettleAbortObserver reports it: a
// WithSettleTransform function returned a non-nil abort for the actor's outcome,
// so no event fired, no Assign ran and the actor stayed running.
type SettleAbort[E comparable] struct {
	// ActorID is the id of the actor whose settle aborted.
	ActorID string
	// Event is the event the settle would have carried the outcome through: the
	// invocation's onDone for an output, its onError for an error.
	Event E
	// Abort is the abort the WithSettleTransform function returned, as given.
	Abort error
}

// WithSettleAbortObserver calls observe once for every settle that aborts, on
// every path that drives one: a delivery — Deliver and the sendTo / sendParent /
// respond / forwardTo sugar, which route through the same delivery — a Tick the
// host drives, and SettleError. It is the one channel an abort a delivery drives
// reaches: Deliver reports only whether it found the actor running, and the
// mailbox it drained is left empty, so the abort is in no return value a later
// call can recover. A settle that found its actor stopped, settled, or respawned
// under the same id while its transform ran reports no abort, as a stale settle
// does, and neither does a settle that lost the actor to one still in flight.
// observe runs inside settle's abort branch, before the abort reaches any
// caller, on every path — the settle returns the abort to its caller only after
// observe has run — and while the settle still owns the actor: the ownership it
// takes at entry is released only when the settle returns. observe runs on the
// goroutine that drove the settle, with no lock of the system's held, so it may
// read the system but must not drive it. Calls from settles driven on different
// goroutines can overlap, so observe must be safe for concurrent use. Setting it
// returns the system for chaining.
func (s *ActorSystem[S, E, C]) WithSettleAbortObserver(observe func(SettleAbort[E])) *ActorSystem[S, E, C] {
	s.mu.Lock()
	s.settleAbortObserver = observe
	s.mu.Unlock()
	return s
}

// noteSettleAbort hands an aborted settle to the observer, if one is set. The
// caller has already rechecked the actor under the lock, so the report is only
// for a settle whose actor it still is.
func (s *ActorSystem[S, E, C]) noteSettleAbort(sa SettleAbort[E]) {
	s.mu.Lock()
	observe := s.settleAbortObserver
	s.mu.Unlock()
	if observe != nil {
		observe(sa)
	}
}

// WithSettleTransform sets a function that rewrites the outcome a settle routes
// before it settles, whether a delivery, a panic the actor raised while stepping, or
// SettleError settles it, and returns the system. f gets the event that will carry
// the outcome: the invocation's onDone for an output, its onError for an error. A
// host that records outcomes uses it to give the live run and a replay the same
// value, decoded for that event.
//
// The transform runs only when the settle routes a completion: the actor succeeded
// and its invocation wired an onDone, or failed and wired an onError. A settle that
// routes nothing — a success with no onDone, a failure with no onError — runs no
// transform and can abort nothing, exactly as with none set: nothing fires, a host
// journaling outcomes records no entry for it, and LastOutput and LastError report
// the raw outcome.
//
// f returns the outcome to settle with, out and outErr. A non-nil outErr settles
// through onError, and a nil one through onDone with out, except for an
// UnboundActorError: a nil outErr leaves the UnboundActorError, so a settle handed
// one still settles through onError. LastOutput and LastError report the rewritten
// outcome.
//
// A non-nil abort stops the settle instead: no event fires, so no Assign, middleware
// or inspector runs, and the actor stays running, so it can be settled again. The
// settle reports the abort as the ServiceRunner's does — SettleError returns false
// with the abort, as given, in FireResult.Err, and the system's Tick returns that
// FireResult as one element of its slice — and, on every path that drove the
// settle, to the WithSettleAbortObserver: a delivery's abort reaches no return
// value, since Deliver returns only whether it found the actor running and the
// mailbox it drained is left empty; the observer is the one channel that abort
// reaches, and a host that records aborts wires one. An actor stopped,
// settled, or respawned under the same id while the transform ran reports no abort,
// as a stale settle does, and neither does a settle that lost the actor to another
// still in flight: one settle owns an actor at a time, so a losing concurrent
// settle runs no transform, fires nothing, reports nothing, and can't rewrite the
// winner's outcome. LastOutput and LastError still report the previous settle.
//
// An abort leaves the actor running with its machine already final: the settle it
// aborted was the actor's completion, so there is no step left to run. A delivery
// or Tick to that actor doesn't step the final machine — firing its event would
// fail "state is final" and misroute the completed outcome through onError — it
// retries settling the final outcome through the same ownership path as any
// settle: the transform runs again, an abort is reported again, and once the
// transform stops aborting a later delivery or Tick lands the good output through
// onDone. The durable runner is unaffected by the retry: it drives the same
// settle a delivery always did, so its journal records the same entries, and its
// replay never delivers to an actor.
//
// f runs before the actor is marked done, outside the system's lock, so it may run
// for a settle that then finds the actor stopped, settled, or respawned under the
// same id — by another goroutine, or by f itself — which reports no abort and leaves
// the new actor running: the settle holds to the actor it began for. A panic in f
// goes on out of the settle, leaving the actor running. Set f before the first
// settle: the field isn't guarded.
func (s *ActorSystem[S, E, C]) WithSettleTransform(f func(event E, output any, err error) (out any, outErr error, abort error)) *ActorSystem[S, E, C] {
	s.transform = f
	return s
}

// sameActor reports whether the actor under id is still ra, the same *runningActor
// a settle began for, and still running, so a settle whose transform ran outside the
// lock reports its abort only for the actor it came from: one another goroutine
// stopped, settled, or respawned under the same id while the transform ran reports
// none.
func (s *ActorSystem[S, E, C]) sameActor(id string, ra *runningActor[E]) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.actors[id]
	return ok && cur == ra && !cur.done
}

// releaseSettle returns the actor a settle took ownership of, so the next settle
// — a retry after an abort, or a delivery once the settle returns — can take it.
// The settle's defer calls it on every exit, a panic's included, so ownership
// never outlives the settle that holds it.
func (s *ActorSystem[S, E, C]) releaseSettle(ra *runningActor[E]) {
	s.mu.Lock()
	ra.settling = false
	s.mu.Unlock()
}

// settleCompletion settles a completion Tick holds for ra — the outcome of the
// envelope it just stepped, or a panic the actor raised doing it. A settle that
// finds the actor owned by a concurrent settle's still in flight waits it out
// rather than dropping the completion: the outcome is the actor's own, not a
// host's request, so it must settle, once the owner — which will finish, settle
// the actor or leave it running — releases it. A refusal for any other reason
// (the actor gone, settled, or respawned under the id) returns as given: the
// completion's actor is no longer the one the registry holds.
func (s *ActorSystem[S, E, C]) settleCompletion(ctx context.Context, id string, ra *runningActor[E], output any, err error) (FireResult[S], bool) {
	for {
		res, ok := s.settle(ctx, id, output, err)
		if ok || res.Err != nil {
			return res, ok
		}
		s.mu.Lock()
		cur, alive := s.actors[id]
		ours := alive && cur == ra && !cur.done
		s.mu.Unlock()
		if !ours {
			// The completion's actor is gone, settled, or respawned under the id:
			// the refusal stands.
			return res, ok
		}
		// The actor is still the one this completion came from and still running,
		// so the refusal was the ownership of a concurrent settle: wait it out and
		// settle once it releases.
		runtime.Gosched()
	}
}

// applySettleTransform runs the transform, for an outcome of ra that ev will
// carry, on the event the settle computed for it. An UnboundActorError stays an
// error: a transform that returns no error for it can't turn it into a success.
func (s *ActorSystem[S, E, C]) applySettleTransform(ev E, ra *runningActor[E], output any, err error) (any, error, error) {
	out, terr, abort := s.transform(ev, output, err)
	if abort != nil {
		return nil, nil, abort
	}
	var unbound *UnboundActorError
	if terr == nil && errors.As(err, &unbound) {
		return nil, err, nil
	}
	return out, terr, nil
}

// noteParentFire hands a parent Fire to the observer, if one is set.
func (s *ActorSystem[S, E, C]) noteParentFire(pf ParentFire[S]) {
	s.mu.Lock()
	observe := s.parentFireObserver
	s.mu.Unlock()
	if observe != nil {
		observe(pf)
	}
}
