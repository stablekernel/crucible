package state_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/stablekernel/crucible/state"
)

// roundTripAll sends every effect through the effect envelope's JSON wire form and
// back, as a host that journals Fire's effects and re-absorbs them does.
func roundTripAll(t *testing.T, effects []state.Effect) []state.Effect {
	t.Helper()
	reg := state.NewEffectRegistry()
	out := make([]state.Effect, 0, len(effects))
	for _, eff := range effects {
		env, err := state.MarshalEffect(eff.(state.KindedEffect))
		if err != nil {
			t.Fatalf("MarshalEffect(%T) err = %v", eff, err)
		}
		raw, err := json.Marshal(env)
		if err != nil {
			t.Fatalf("marshal envelope err = %v", err)
		}
		var back state.EffectEnvelope
		if uerr := json.Unmarshal(raw, &back); uerr != nil {
			t.Fatalf("unmarshal envelope err = %v", uerr)
		}
		dec, err := reg.Unmarshal(back)
		if err != nil {
			t.Fatalf("registry Unmarshal err = %v", err)
		}
		// The registry decodes into a pointer; the drivers match the value.
		out = append(out, reflect.ValueOf(dec).Elem().Interface())
	}
	return out
}

// TestStartService_SettlesAfterAJSONRoundTrip proves a re-absorbed StartService is
// recorded and its settle routes onDone and onError, for an int-enum and a
// named-string machine.
func TestStartService_SettlesAfterAJSONRoundTrip(t *testing.T) {
	t.Run("int enum", func(t *testing.T) {
		checkServiceRoundTrip(t, nStart, nChildDone, nChildErr)
	})
	t.Run("named string", func(t *testing.T) {
		checkServiceRoundTrip[nameEvent](t, "start", "done", "err")
	})
}

func checkServiceRoundTrip[E comparable](t *testing.T, start, done, fail E) {
	t.Helper()
	m := state.Forge[string, E, *trec]("svcparent").
		Service("load", func(context.Context, state.ServiceCtx[*trec]) (any, error) { return nil, nil }).
		State("idle").
		State("loading").Invoke("load", state.WithInvokeOnDone(done), state.WithInvokeOnError(fail)).
		State("complete").
		State("failed").
		Initial("idle").
		Transition("idle").On(start).GoTo("loading").
		Transition("loading").On(done).GoTo("complete").
		Transition("loading").On(fail).GoTo("failed").
		Quench()
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"onDone", nil, "complete"},
		{"onError", errors.New("boom"), "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			inst := m.Cast(&trec{}, state.WithInitialState[string]("idle"))
			runner := state.NewServiceRunner(inst, nil)
			runner.Absorb(ctx, roundTripAll(t, inst.Fire(ctx, start).Effects))

			id := state.InvokeID(m.Name(), "loading", 0)
			if !runner.HasPending(id) {
				t.Fatalf("service %q is not in flight: the decoded StartService was skipped", id)
			}
			if tc.err != nil {
				runner.SettleError(ctx, id, tc.err)
			} else {
				runner.SettleDone(ctx, id, nil)
			}
			if got := inst.Current(); got != tc.want {
				t.Fatalf("state = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestScheduleAfter_FiresAfterAJSONRoundTrip proves a re-absorbed timer is armed
// and fires its event.
func TestScheduleAfter_FiresAfterAJSONRoundTrip(t *testing.T) {
	t.Run("int enum", func(t *testing.T) { checkTimerRoundTrip(t, nStart, nChildDone) })
	t.Run("named string", func(t *testing.T) { checkTimerRoundTrip[nameEvent](t, "start", "timeout") })
}

func checkTimerRoundTrip[E comparable](t *testing.T, start, timeout E) {
	t.Helper()
	ctx := context.Background()
	clock := state.NewFakeClock(time.Unix(0, 0))
	inst := state.Forge[string, E, *trec]("timer").
		State("idle").
		State("waiting").After(time.Second).On(timeout).GoTo("late").
		State("late").
		Initial("idle").
		Transition("idle").On(start).GoTo("waiting").
		Quench().
		Cast(&trec{}, state.WithInitialState[string]("idle"), state.WithClock[string](clock))
	sched := state.NewScheduler(inst)
	sched.Absorb(ctx, roundTripAll(t, inst.Fire(ctx, start).Effects))

	if got := sched.Pending(); got != 1 {
		t.Fatalf("pending timers = %d, want 1: the decoded ScheduleAfter was skipped", got)
	}
	clock.Advance(time.Second)
	sched.Tick(ctx)
	if got := inst.Current(); got != "late" {
		t.Fatalf("state = %q, want late", got)
	}
}

// emittingActor is a host-built actor that emits a fixed set of effects on each
// delivery, as one that replays its journaled effects does.
type emittingActor struct{ effects []state.Effect }

func (a *emittingActor) DeliverFire(context.Context, any) (bool, any) { return false, nil }
func (a *emittingActor) ChildEffects() []state.Effect                 { return a.effects }
func (a *emittingActor) Output() any                                  { return nil }

// sendParentFrom has a child of parent emit a SendParent carrying the event it is
// given, decoded or not, since a SendParent the parent itself emits is a no-op.
func sendParentFrom(ctx context.Context, parent *state.Instance[string, numEvent, *trec], eff state.Effect) {
	actor := &emittingActor{}
	sys := state.NewActorSystem(parent).Register("emitter", func(map[string]any) (state.ActorInstance, error) {
		return actor, nil
	})
	sys.Absorb(ctx, []state.Effect{state.SpawnActor{ID: "emitter", Src: state.Ref{Name: "emitter"}}})
	actor.effects = []state.Effect{eff}
	sys.DeliverByID(ctx, "emitter", "go")
}

// TestActorMessages_DeliverAfterAJSONRoundTrip proves a decoded SendTo reaches a
// child on an int-enum machine, and a decoded SendParent reaches its parent.
func TestActorMessages_DeliverAfterAJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	child := state.Forge[string, numEvent, *trec]("numchild").
		State("ready").
		State("told").
		Initial("ready").
		Transition("ready").On(nChildErr).GoTo("told").
		Quench()
	var childInst *state.Instance[string, numEvent, *trec]
	m := numParent()
	parent := m.Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", func(map[string]any) (state.ActorInstance, error) {
		childInst = child.Cast(&trec{}, state.WithInitialState[string]("ready"))
		return state.NewActor(childInst, nil), nil
	})
	sys.Absorb(ctx, parent.Fire(ctx, nStart).Effects)
	id := state.ActorID(m.Name(), "supervising", 0)

	sys.Absorb(ctx, roundTripAll(t, []state.Effect{state.SendTo{TargetID: id, Event: nChildErr}}))
	if got := childInst.Current(); got != "told" {
		t.Fatalf("child state = %q, want told: the decoded SendTo was dropped", got)
	}

	sendParentFrom(ctx, parent, roundTripAll(t, []state.Effect{state.SendParent{Event: nChildDone}})[0])
	if got := parent.Current(); got != "complete" {
		t.Fatalf("parent state = %q, want complete: the decoded SendParent was dropped", got)
	}
}

// TestEnvelopeEvents_AValueTheEventTypeCannotHoldIsStillSkipped proves the decode
// stays strict on each path.
func TestEnvelopeEvents_AValueTheEventTypeCannotHoldIsStillSkipped(t *testing.T) {
	for _, tc := range []struct {
		name  string
		event any
	}{
		{"a fractional number", 1.5},
		{"a string", "1"},
		{"an in-process event of another type", otherEnum(1)},
		{"a number beyond 2^53, which may have been rounded", float64(1<<53) * 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			inst := numParent().Cast(&trec{}, state.WithInitialState[string]("supervising"))

			runner := state.NewServiceRunner(inst, nil)
			runner.Absorb(ctx, []state.Effect{
				state.StartService{ID: "badDone", OnDone: tc.event, OnError: nChildErr},
				state.StartService{ID: "badError", OnDone: nChildDone, OnError: tc.event},
			})
			if got := runner.Pending(); got != 0 {
				t.Errorf("services in flight = %d, want 0", got)
			}

			sched := state.NewScheduler(inst)
			sched.Absorb(ctx, []state.Effect{state.ScheduleAfter{ID: "bad", Event: tc.event}})
			if got := sched.Pending(); got != 0 {
				t.Errorf("pending timers = %d, want 0", got)
			}

			sendParentFrom(ctx, inst, state.SendParent{Event: tc.event})
			if got := inst.Current(); got != "supervising" {
				t.Errorf("parent state = %q, want supervising", got)
			}

			childInst := numParent().Cast(&trec{}, state.WithInitialState[string]("supervising"))
			child := state.NewActor(childInst, nil)
			child.DeliverFire(ctx, tc.event)
			if got := childInst.Current(); got != "supervising" {
				t.Errorf("child state = %q, want supervising", got)
			}
		})
	}
}

// recordingActor is a host-built actor that records the events it is delivered.
type recordingActor struct{ got []any }

func (a *recordingActor) DeliverFire(_ context.Context, event any) (bool, any) {
	a.got = append(a.got, event)
	return false, nil
}
func (a *recordingActor) ChildEffects() []state.Effect { return nil }
func (a *recordingActor) Output() any                  { return nil }

// TestForwardEvent_ForwardsADecodedEventAsTheChildsType proves a child that
// forwards a decoded message forwards its own event type, as it did live.
func TestForwardEvent_ForwardsADecodedEventAsTheChildsType(t *testing.T) {
	ctx := context.Background()
	relay := state.Forge[string, numEvent, *trec]("relay").
		State("ready").
		Initial("ready").
		Transition("ready").On(nChildDone).GoTo("ready").ForwardTo("", state.WithSendToSystemID("peer")).
		Quench()
	peer := &recordingActor{}
	sys := state.NewActorSystem(numParent().Cast(&trec{}, state.WithInitialState[string]("supervising"))).
		Register("relay", func(map[string]any) (state.ActorInstance, error) {
			return state.NewActor(relay.Cast(&trec{}, state.WithInitialState[string]("ready")), nil), nil
		}).
		Register("peer", func(map[string]any) (state.ActorInstance, error) { return peer, nil })
	sys.Absorb(ctx, []state.Effect{
		state.SpawnActor{ID: "peer", SystemID: "peer", Src: state.Ref{Name: "peer"}},
		state.SpawnActor{ID: "relay", Src: state.Ref{Name: "relay"}},
	})

	sys.Absorb(ctx, roundTripAll(t, []state.Effect{state.SendTo{TargetID: "relay", Event: nChildDone}}))

	if len(peer.got) != 1 || peer.got[0] != nChildDone {
		t.Fatalf("peer received %#v, want [%#v]", peer.got, nChildDone)
	}
}

// TestDeliver_APlainValueAChildHasNoTransitionForIsIgnored proves a plain string
// that decodes into the child's event type doesn't fail a child with no transition
// for it, while the child's own event type still does.
func TestDeliver_APlainValueAChildHasNoTransitionForIsIgnored(t *testing.T) {
	child := state.Forge[string, nameEvent, *trec]("namechild").
		State("ready").
		State("told").
		Initial("ready").
		Transition("ready").On("tell").GoTo("told").
		Quench()
	for _, tc := range []struct {
		name  string
		event any
		want  int
	}{
		{"plain string", "refresh", 1},
		{"the child's event type", nameEvent("refresh"), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			sys := state.NewActorSystem(numParent().Cast(&trec{}, state.WithInitialState[string]("supervising"))).
				Register("child", func(map[string]any) (state.ActorInstance, error) {
					return state.NewActor(child.Cast(&trec{}, state.WithInitialState[string]("ready")), nil), nil
				})
			sys.Absorb(ctx, []state.Effect{state.SpawnActor{ID: "c", Src: state.Ref{Name: "child"}}})
			sys.DeliverByID(ctx, "c", tc.event)
			if got := sys.Running(); got != tc.want {
				t.Fatalf("running actors = %d, want %d", got, tc.want)
			}
		})
	}
}
