package state_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/stablekernel/crucible/state"
)

// These tests pin the declared-outcome flags for a non-string event type: an
// iota enum whose first constant — its own zero value — is a real event an
// author can name, the everyday shape of a declared zero-valued onError. The
// string-event twin of the round-trip half lives in invoke_flags_test.go; a
// number on the wire is the form a non-string zero event takes, so the flag,
// not the event's value, is the only thing that tells a declared zero-valued
// onError from none, on the wire and after a reload alike.

// intEvent is the non-string event type these machines fire: an iota enum
// numbered from zero, so zeroEv is both the type's zero value and a nameable
// event a transition can be keyed on.
type intEvent int

const (
	zeroEv intEvent = iota // the zero event, a nameable event in its own right
	startEv
	childDoneEv
	childErrEv
)

// intFailingBehavior is this file's own failing-spawn behavior rather than the
// failingChildBehavior #268 added, so the pin compiles against the pre-#268
// baseline it claims to fail at: dropped onto that baseline the file builds and
// fails at the flag assertion, instead of failing to build and proving nothing.
func intFailingBehavior() state.ActorBehavior {
	return func(map[string]any) (state.ActorInstance, error) {
		return nil, errors.New("can't start")
	}
}

// intInvokeReg is the host palette for intInvokeParent's reducers, so a test
// can rehydrate the machine through Provide with its Assigns bound.
func intInvokeReg() *state.Registry[*trec] {
	return state.NewRegistry[*trec]().
		Reducer("recordDone", func(in state.AssignCtx[*trec]) *trec {
			e := in.Entity
			if o, ok := in.Event.(string); ok {
				e.notes = append(e.notes, "result:"+o)
			}
			return e
		}).
		Reducer("recordFail", func(in state.AssignCtx[*trec]) *trec {
			e := in.Entity
			if err, ok := in.Event.(error); ok {
				e.notes = append(e.notes, "error:"+err.Error())
			}
			return e
		})
}

// intInvokeParent builds a parent whose supervising state invokes a child-machine
// actor with the given outcome options. Its transition on the zero event catches
// any misroute of an unset or zero-valued outcome: a spawn whose onError was
// declared as the zero event routes there, and nothing that routes the zero event
// by accident — an unset outcome must never — can hide.
func intInvokeParent(name string, opts ...state.InvokeOption) *state.Machine[string, intEvent, *trec] {
	return state.Forge[string, intEvent, *trec](name).
		Reducer("recordDone", func(in state.AssignCtx[*trec]) *trec {
			e := in.Entity
			if o, ok := in.Event.(string); ok {
				e.notes = append(e.notes, "result:"+o)
			}
			return e
		}).
		Reducer("recordFail", func(in state.AssignCtx[*trec]) *trec {
			e := in.Entity
			if err, ok := in.Event.(error); ok {
				e.notes = append(e.notes, "error:"+err.Error())
			}
			return e
		}).
		State("idle").
		State("supervising").InvokeActor("child", opts...).
		State("complete").
		State("failed").
		State("oops").
		Initial("idle").
		CurrentStateFn(func(*trec) string { return "idle" }).
		Transition("idle").On(startEv).GoTo("supervising").
		Transition("supervising").On(childDoneEv).GoTo("complete").Assign("recordDone").
		Transition("supervising").On(childErrEv).GoTo("failed").Assign("recordFail").
		Transition("supervising").On(zeroEv).GoTo("oops").
		Quench()
}

// TestInvoke_NonStringZeroValuedOnErrorRoundTripsAsDeclared pins the flags for a
// non-string event type: an onError deliberately declared as the zero event — the
// first constant of an iota enum — serializes with its hasOnError flag set and the
// event's own numeric zero on the wire, and reloads as declared, distinct from an
// invocation that declared none, whose flag stays unset though its unset outcome
// serializes the same zero. The distinction holds on the wire and in behavior:
// the reloaded declared-zero onError routes the failure through the transition
// keyed on the zero event, while a reload that declared none escalates instead.
func TestInvoke_NonStringZeroValuedOnErrorRoundTripsAsDeclared(t *testing.T) {
	ctx := context.Background()
	m := intInvokeParent("intzero", state.WithInvokeOnError(zeroEv))
	raw1, err := m.ToJSON(state.WithoutSrcPos())
	if err != nil {
		t.Fatalf("ToJSON err = %v", err)
	}
	// The declared zero-valued onError is on the wire twice over: the event's own
	// numeric zero, which an unset outcome serializes too, and the flag, which
	// alone says it was declared.
	if !strings.Contains(string(raw1), `"onError":0`) {
		t.Fatalf("the serialized machine lost the zero-valued onError event: %s", raw1)
	}
	if !strings.Contains(string(raw1), `"hasOnError":true`) {
		t.Fatalf("the serialized machine lost the declared zero-valued onError's flag: %s", raw1)
	}
	ir, err := state.LoadFromJSON[string, intEvent, *trec](raw1)
	if err != nil {
		t.Fatalf("LoadFromJSON err = %v", err)
	}
	m2 := ir.Provide(intInvokeReg()).Quench()
	raw2, err := m2.ToJSON(state.WithoutSrcPos())
	if err != nil {
		t.Fatalf("ToJSON (round 2) err = %v", err)
	}
	if string(raw1) != string(raw2) {
		t.Fatalf("round-trip diverged:\n%s\n--- vs ---\n%s", raw1, raw2)
	}

	// The reloaded declaration still routes: a child that cannot start fails
	// through the declared zero event, which the parent's transition on it catches.
	parent := m2.Cast(&trec{}, state.WithInitialState[string]("idle"))
	sys := state.NewActorSystem(parent).Register("child", intFailingBehavior())
	res := parent.Fire(ctx, startEv)
	sys.Absorb(ctx, res.Effects)
	if parent.Current() != "oops" {
		t.Fatalf("parent = %q, want oops: the reloaded zero-valued onError stopped routing", parent.Current())
	}
	if esc := sys.LastEscalation(); esc != nil {
		t.Fatalf("a declared zero-valued onError escalated: %+v", esc)
	}

	// The control: an invocation that declared no onError escalates the same
	// failure instead, so the two remain distinct after a round trip — an unset
	// outcome serializes the same numeric zero, flagless.
	m3 := intInvokeParent("intzero-none")
	rawNone, err := m3.ToJSON(state.WithoutSrcPos())
	if err != nil {
		t.Fatalf("ToJSON (none) err = %v", err)
	}
	if strings.Contains(string(rawNone), "hasOnError") {
		t.Fatalf("a machine declaring no onError serialized the flag: %s", rawNone)
	}
	if !strings.Contains(string(rawNone), `"onError":0`) {
		t.Fatalf("an unset outcome must still serialize the zero event: %s", rawNone)
	}
	irNone, err := state.LoadFromJSON[string, intEvent, *trec](rawNone)
	if err != nil {
		t.Fatalf("LoadFromJSON (none) err = %v", err)
	}
	m4 := irNone.Provide(intInvokeReg()).Quench()
	parentNone := m4.Cast(&trec{}, state.WithInitialState[string]("idle"))
	sysNone := state.NewActorSystem(parentNone).Register("child", intFailingBehavior())
	resNone := parentNone.Fire(ctx, startEv)
	sysNone.Absorb(ctx, resNone.Effects)
	if parentNone.Current() != "supervising" {
		t.Fatalf("parent = %q, want supervising: an undeclared onError must route nothing", parentNone.Current())
	}
	if esc := sysNone.LastEscalation(); esc == nil {
		t.Fatal("an undeclared onError failed without escalating")
	}
}
