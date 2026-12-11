package state_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stablekernel/crucible/state"
)

// numEvent is an int-enum event type, the everyday non-string case: encoding/json
// decodes it into the SpawnActor's type-erased outcome fields as a float64.
type numEvent int

const (
	nStart numEvent = iota
	nChildDone
	nChildErr
)

// nameEvent is a named string event type: encoding/json decodes it as a plain
// string, which is not the named type either.
type nameEvent string

// roundTripEffects sends each SpawnActor in effects through the effect envelope's
// JSON wire form and back, as a host that journals Fire's effects and re-absorbs
// them after a restart does. Other effects pass through unchanged.
func roundTripEffects(t *testing.T, effects []state.Effect) []state.Effect {
	t.Helper()
	reg := state.NewEffectRegistry()
	out := make([]state.Effect, 0, len(effects))
	for _, eff := range effects {
		sp, ok := eff.(state.SpawnActor)
		if !ok {
			out = append(out, eff)
			continue
		}
		env, err := state.MarshalEffect(sp)
		if err != nil {
			t.Fatalf("MarshalEffect err = %v", err)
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
		out = append(out, *dec.(*state.SpawnActor))
	}
	return out
}

// numParent is a parent on numEvent that supervises one child actor with a
// declared onDone and onError.
func numParent() *state.Machine[string, numEvent, *trec] {
	return state.Forge[string, numEvent, *trec]("numparent").
		State("idle").
		State("supervising").InvokeActor("child",
		state.WithInvokeOnDone(nChildDone), state.WithInvokeOnError(nChildErr)).
		State("complete").
		State("failed").
		Initial("idle").
		Transition("idle").On(nStart).GoTo("supervising").
		Transition("supervising").On(nChildDone).GoTo("complete").
		Transition("supervising").On(nChildErr).GoTo("failed").
		Quench()
}

// TestSpawnActor_IntEnumOnErrorRoutesAfterAJSONRoundTrip proves a spawn failure
// routes through the declared int-enum onError after the SpawnActor went through
// its JSON envelope, as it does live, rather than escalating because the decoded
// float64 is not the parent's event type.
func TestSpawnActor_IntEnumOnErrorRoutesAfterAJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	parent := numParent().Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", failingChildBehavior())

	res := parent.Fire(ctx, nStart)
	sys.Absorb(ctx, roundTripEffects(t, res.Effects))

	if got := parent.Current(); got != "failed" {
		t.Fatalf("parent state = %q, want failed: the decoded onError must route", got)
	}
	if esc := sys.LastEscalation(); esc != nil {
		t.Fatalf("LastEscalation = %v, want none: a declared onError handles the failure", esc)
	}
}

// TestSpawnActor_IntEnumOnDoneRoutesAfterAJSONRoundTrip proves a child's success
// routes through the declared int-enum onDone after the round trip, rather than
// settling as the fire-and-forget no-op.
func TestSpawnActor_IntEnumOnDoneRoutesAfterAJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	m := numParent()
	parent := m.Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", settleChildBehavior())

	res := parent.Fire(ctx, nStart)
	sys.Absorb(ctx, roundTripEffects(t, res.Effects))
	if !sys.DeliverByID(ctx, state.ActorID(m.Name(), "supervising", 0), "finish") {
		t.Fatal("the child actor was not running")
	}

	if got := parent.Current(); got != "complete" {
		t.Fatalf("parent state = %q, want complete: the decoded onDone must route", got)
	}
}

// TestSpawnActor_NamedStringOnErrorRoutesAfterAJSONRoundTrip proves the same for a
// named string event type, which decodes as a plain string.
func TestSpawnActor_NamedStringOnErrorRoutesAfterAJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	parent := state.Forge[string, nameEvent, *trec]("nameparent").
		State("idle").
		State("supervising").InvokeActor("child", state.WithInvokeOnError(nameEvent("childErr"))).
		State("failed").
		Initial("idle").
		Transition("idle").On("start").GoTo("supervising").
		Transition("supervising").On("childErr").GoTo("failed").
		Quench().
		Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", failingChildBehavior())

	res := parent.Fire(ctx, "start")
	sys.Absorb(ctx, roundTripEffects(t, res.Effects))

	if got := parent.Current(); got != "failed" {
		t.Fatalf("parent state = %q, want failed", got)
	}
	if esc := sys.LastEscalation(); esc != nil {
		t.Fatalf("LastEscalation = %v, want none", esc)
	}
}

// TestSpawnActor_NamedStringOnDoneRoutesAfterAJSONRoundTrip proves a child's
// success routes through a named-string onDone after the round trip.
func TestSpawnActor_NamedStringOnDoneRoutesAfterAJSONRoundTrip(t *testing.T) {
	ctx := context.Background()
	m := state.Forge[string, nameEvent, *trec]("namedone").
		State("idle").
		State("supervising").InvokeActor("child", state.WithInvokeOnDone(nameEvent("childDone"))).
		State("complete").
		Initial("idle").
		Transition("idle").On("start").GoTo("supervising").
		Transition("supervising").On("childDone").GoTo("complete").
		Quench()
	parent := m.Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", settleChildBehavior())

	res := parent.Fire(ctx, "start")
	sys.Absorb(ctx, roundTripEffects(t, res.Effects))
	if !sys.DeliverByID(ctx, state.ActorID(m.Name(), "supervising", 0), "finish") {
		t.Fatal("the child actor was not running")
	}

	if got := parent.Current(); got != "complete" {
		t.Fatalf("parent state = %q, want complete", got)
	}
}

// otherEnum is an int-kind event type that is not the parent's.
type otherEnum int

// TestSpawnActor_OutcomeEventThatIsNotTheParentsTypeStillEscalates proves the
// re-decode is strict: a decoded number the event type cannot hold, and an
// in-process event of another type, are still not the parent's event type, so the
// failure escalates as before.
func TestSpawnActor_OutcomeEventThatIsNotTheParentsTypeStillEscalates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		onError any
	}{
		{"a fractional number for an int enum", 1.5},
		{"a string for an int enum", "2"},
		{"an in-process event of another type", otherEnum(2)},
		{"a number beyond 2^53, which may have been rounded", float64(1<<53) * 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			parent := numParent().Cast(&trec{}, state.WithInitialState[string]("supervising"))
			sys := state.NewActorSystem(parent).Register("child", failingChildBehavior())

			sys.Absorb(ctx, []state.Effect{state.SpawnActor{
				ID: "spawned", Src: state.Ref{Name: "child"}, OnError: tc.onError, HasError: true,
			}})

			if got := parent.Current(); got != "supervising" {
				t.Fatalf("parent state = %q, want supervising: nothing routes", got)
			}
			if esc := sys.LastEscalation(); esc == nil || esc.ActorID != "spawned" {
				t.Fatalf("LastEscalation = %v, want the failure escalated", esc)
			}
		})
	}
}
