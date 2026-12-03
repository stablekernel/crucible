package durable_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stablekernel/crucible/durable"
	"github.com/stablekernel/crucible/state"
)

// This file pins the settle-outcome cap (#290): a service's result and an actor's
// done-data were journaled with no size cap, so a large settle passed through, the
// kernel moved, and FileStore.Append then refused the Record with ErrRecordTooLarge
// — the live instance out of step with the store. The cap, WithMaxResultBytes,
// measures an outcome as the journal stores it and refuses an oversized one by
// settling it as the failure it can't escape being: the declared onError routes an
// error wrapping ErrResultTooLarge (escalating as an unhandled actor failure does
// when none is declared), before the outcome drives the parent, and the journal
// records the refusal's message, so it replays deterministically.

// bigService returns s, counting its calls, so a test can tell a re-run on Recover
// from the recorded refusal replaying.
func bigService(calls *int64, s string) state.ServiceFn[svcCtx] {
	return func(context.Context, state.ServiceCtx[svcCtx]) (any, error) {
		atomic.AddInt64(calls, 1)
		return s, nil
	}
}

// bigChild builds an actor behavior whose completion output is output, counting its
// runs, so a test can tell a respawn on Recover from the recorded refusal
// replaying.
func bigChild(runs *int64, output string) state.ActorBehavior {
	return func(map[string]any) (state.ActorInstance, error) {
		child := state.ForgeFor[actorCtx]("child").
			State("working").
			State("done").Final().
			Initial("working").
			Transition("working").On("finish").GoTo("done").
			Quench()
		inst := child.Cast(actorCtx{}, state.WithInitialState[string]("working"))
		return state.NewActor(inst, func(*state.Instance[string, string, actorCtx]) any {
			atomic.AddInt64(runs, 1)
			return output
		}), nil
	}
}

// settleSnap returns a handle's marshaled snapshot, for comparing a live run with a
// recovery.
func settleSnap[C any](t *testing.T, h *durable.Handle[string, string, C]) string {
	t.Helper()
	b, err := state.MarshalSnapshot(h.Instance().Snapshot())
	if err != nil {
		t.Fatalf("MarshalSnapshot: %v", err)
	}
	return string(b)
}

// runBigService starts a fetch instance over st with fn's result and runs the
// service, returning the handle and the RunService error.
func runBigService(t *testing.T, st durable.Store, fn state.ServiceFn[svcCtx], opts ...durable.Option[string, string, svcCtx]) (*durable.Handle[string, string, svcCtx], error) {
	t.Helper()
	ctx := context.Background()
	o := append([]durable.Option[string, string, svcCtx]{
		durable.WithServiceRegistry[string, string, svcCtx](fetchRegistry(fn)),
	}, opts...)
	h, err := durable.NewRunner(fetchMachine(fn), st, o...).
		Start(ctx, "fetch-big", svcCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err = h.Fire(ctx, "start"); err != nil {
		t.Fatalf("Fire(start): %v", err)
	}
	_, _, err = h.RunService(ctx, state.InvokeID("fetch", "loading", 0))
	return h, err
}

// TestFileStore_ServiceResultOverTheCap_SettlesAsTheFailure proves a service result
// too large for what the store holds settles as the service's own failure — onError
// routes an error wrapping ErrResultTooLarge, the kernel moves only through the
// failure route, the Handle stays healthy and the refusal is journaled and replays
// — rather than onDone moving the kernel and Append refusing the Record after it
// (#290).
func TestFileStore_ServiceResultOverTheCap_SettlesAsTheFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	var calls int64
	// 20 MiB of JSON is over the 16 MiB line less the entry envelope.
	h, rerr := runBigService(t, st, bigService(&calls, strings.Repeat("r", 20<<20)))
	if rerr != nil {
		t.Fatalf("RunService: %v, want nil: a refused result settles as the service's failure, as a failing service does", rerr)
	}
	if got := h.Instance().Current(); got != "errored" {
		t.Fatalf("current = %q, want errored (onError routed the refusal)", got)
	}
	notes := h.Instance().Snapshot().Context.Notes
	if len(notes) != 1 || !strings.HasPrefix(notes[0], "error:durable: result too large to record: the service result stores as") {
		t.Fatalf("Notes = %v, want the refusal's message", notes)
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("ServiceFn ran %d times, want 1", n)
	}
	if n := tailLen(t, st, "fetch-big"); n != 2 {
		t.Fatalf("records = %d, want 2: the start Fire and the refusal are journaled", n)
	}
	_, tail, err := st.Load(ctx, "fetch-big")
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if e := tail[1].Entries[0]; !strings.Contains(string(e.Payload), `"error":"durable: result too large`) || strings.Contains(string(e.Payload), `"result"`) {
		t.Fatalf("entry = %s, want the failure's message and no result", e.Payload)
	}

	reopened, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(ctx, fetchMachine(nil), reopened, "fetch-big",
		durable.WithServiceRegistry[string, string, svcCtx](fetchRegistry(bigService(&calls, "again"))))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := settleSnap(t, h), settleSnap(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("ServiceFn ran %d times after Recover, want 1: the refusal replays, the service doesn't re-run", n)
	}
}

// TestFileStore_ActorDoneDataOverTheCap_SettlesAsTheFailure proves actor done-data
// too large for what the store holds settles as the actor's failure — onError routes
// the refusal, the parent moves only through the failure route, the Handle stays
// healthy and the refusal is journaled and replays without re-running the actor
// (#290).
func TestFileStore_ActorDoneDataOverTheCap_SettlesAsTheFailure(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	var runs int64
	palette := map[string]state.ActorBehavior{"spawnChild": bigChild(&runs, strings.Repeat("d", 20<<20))}
	h, err := durable.NewRunner(supervisorMachine(), st,
		durable.WithActorPalette[string, string, actorCtx](palette)).
		Start(ctx, "sup-big", actorCtx{}, state.WithInitialState("supervising"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	ref, ok := h.ActorRef(state.ActorID("supervisor", "supervising", 0))
	if !ok {
		t.Fatalf("no actor ref for spawned child")
	}
	delivered, derr := h.DeliverToActor(ctx, ref, "finish")
	if derr != nil {
		t.Fatalf("DeliverToActor: %v, want nil: a refused outcome settles as the actor's failure, as a failing actor does", derr)
	}
	if !delivered {
		t.Fatalf("DeliverToActor reported the actor was not running")
	}
	if got := h.Instance().Current(); got != "failed" {
		t.Fatalf("current = %q, want failed (onError routed the refusal)", got)
	}
	notes := h.Instance().Snapshot().Context.Notes
	if len(notes) != 1 || !strings.HasPrefix(notes[0], "fail:durable: result too large to record: the actor done-data stores as") {
		t.Fatalf("Notes = %v, want the refusal's message", notes)
	}
	if n := atomic.LoadInt64(&runs); n != 1 {
		t.Fatalf("actor ran %d times, want 1", n)
	}
	if n := tailLen(t, st, "sup-big"); n != 1 {
		t.Fatalf("records = %d, want 1: the refusal is journaled", n)
	}

	reopened, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(ctx, supervisorMachine(), reopened, "sup-big",
		durable.WithActorPalette[string, string, actorCtx](palette))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := settleSnap(t, h), settleSnap(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}
	if n := atomic.LoadInt64(&runs); n != 1 {
		t.Fatalf("actor ran %d times after Recover, want 1: the refusal replays, the actor doesn't re-run", n)
	}
}

// TestFileStore_ActorDoneDataOverTheCap_WithNoOnErrorEscalates proves a refused
// actor outcome escalates when no onError is declared, as any unhandled actor
// failure does: the parent stays where it was, the delivery reports the actor ran,
// and the journal records the actor ended, so a Recover doesn't re-run it (#290).
func TestFileStore_ActorDoneDataOverTheCap_WithNoOnErrorEscalates(t *testing.T) {
	ctx := context.Background()
	// The supervisor without an onError for the child: a failure escalates.
	m := state.ForgeFor[actorCtx]("supervisor-no-error").
		Reducer("recordChild", func(in state.AssignCtx[actorCtx]) actorCtx {
			c := in.Entity
			if o, ok := in.Event.(string); ok {
				c.Notes = append(c.Notes, "child:"+o)
			}
			return c
		}).
		Actor("spawnChild").
		State("supervising").InvokeActor("spawnChild", state.WithInvokeOnDone("childDone")).
		State("complete").Final().
		Initial("supervising").
		Transition("supervising").On("childDone").GoTo("complete").Assign("recordChild").
		Quench()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	var runs int64
	palette := map[string]state.ActorBehavior{"spawnChild": bigChild(&runs, strings.Repeat("d", 20<<20))}
	h, err := durable.NewRunner(m, st, durable.WithActorPalette[string, string, actorCtx](palette)).
		Start(ctx, "sup-esc", actorCtx{}, state.WithInitialState("supervising"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	ref, ok := h.ActorRef(state.ActorID("supervisor-no-error", "supervising", 0))
	if !ok {
		t.Fatalf("no actor ref for spawned child")
	}
	delivered, derr := h.DeliverToActor(ctx, ref, "finish")
	if derr != nil || !delivered {
		t.Fatalf("DeliverToActor = (%v, %v), want (true, nil)", delivered, derr)
	}
	if got := h.Instance().Current(); got != "supervising" {
		t.Fatalf("current = %q, want supervising: the escalation drives nothing", got)
	}
	if n := atomic.LoadInt64(&runs); n != 1 {
		t.Fatalf("actor ran %d times, want 1", n)
	}
	if n := tailLen(t, st, "sup-esc"); n != 1 {
		t.Fatalf("records = %d, want 1: the delivery records the ended actor", n)
	}
	reopened, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(ctx, m, reopened, "sup-esc",
		durable.WithActorPalette[string, string, actorCtx](palette))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := settleSnap(t, h), settleSnap(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}
	if n := atomic.LoadInt64(&runs); n != 1 {
		t.Fatalf("actor ran %d times after Recover, want 1: it is recorded ended, so it isn't respawned", n)
	}
}

// TestFileStore_ResultCapBoundary_AtTheEdge proves the cap's edge is exact, counted
// as the journal stores it: a result one byte under the derived cap settles through
// onDone and replays from a reopened store, and one at the cap settles through
// onError with the refusal.
func TestFileStore_ResultCapBoundary_AtTheEdge(t *testing.T) {
	ctx := context.Background()
	// A 8192-byte line leaves 8192 - 256 = 7936 for the outcome; a result's JSON is
	// its bytes plus two quotes.
	const cap = 7936
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(8192))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	var calls int64
	under := strings.Repeat("a", cap-1-2) // stores as cap-1
	h, rerr := runBigService(t, st, bigService(&calls, under))
	if rerr != nil {
		t.Fatalf("RunService one byte under the cap: %v", rerr)
	}
	if got := h.Instance().Current(); got != "ready" {
		t.Fatalf("current = %q, want ready", got)
	}
	if n := tailLen(t, st, "fetch-big"); n != 2 {
		t.Fatalf("records = %d, want 2: the start Fire and the settle are journaled", n)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(8192))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(ctx, fetchMachine(nil), reopened, "fetch-big",
		durable.WithServiceRegistry[string, string, svcCtx](fetchRegistry(bigService(&calls, "again"))))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := settleSnap(t, h), settleSnap(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}

	atCap := newFileStore(t, durable.WithMaxLineBytes(8192))
	h2, rerr := runBigService(t, atCap, bigService(&calls, strings.Repeat("a", cap-2)))
	if rerr != nil {
		t.Fatalf("RunService at the cap: %v", rerr)
	}
	if got := h2.Instance().Current(); got != "errored" {
		t.Fatalf("current = %q, want errored (the refusal settled)", got)
	}
	notes := h2.Instance().Snapshot().Context.Notes
	if len(notes) != 1 || !strings.HasPrefix(notes[0], "error:durable: result too large to record: the service result stores as") {
		t.Fatalf("Notes = %v, want the refusal's message", notes)
	}
}

// TestMemStore_ExplicitResultCap_RefusesAnOversizedResult proves WithMaxResultBytes
// stands on its own for a Store that reports no limit, and that a non-positive one
// is ignored.
func TestMemStore_ExplicitResultCap_RefusesAnOversizedResult(t *testing.T) {
	var calls int64
	big := strings.Repeat("a", 2048) // stores as 2050
	h, rerr := runBigService(t, durable.NewMemStore(), bigService(&calls, big),
		durable.WithMaxResultBytes[string, string, svcCtx](1024))
	if rerr != nil {
		t.Fatalf("RunService: %v", rerr)
	}
	if got := h.Instance().Current(); got != "errored" {
		t.Fatalf("current = %q, want errored under the explicit cap", got)
	}

	var calls2 int64
	h2, rerr := runBigService(t, durable.NewMemStore(), bigService(&calls2, strings.Repeat("a", 500)),
		durable.WithMaxResultBytes[string, string, svcCtx](1024))
	if rerr != nil {
		t.Fatalf("RunService under the cap: %v", rerr)
	}
	if got := h2.Instance().Current(); got != "ready" {
		t.Fatalf("current = %q, want ready under the explicit cap", got)
	}

	// A non-positive cap is ignored, and MemStore reports no limit: no cap stands.
	var calls3 int64
	h3, rerr := runBigService(t, durable.NewMemStore(), bigService(&calls3, big),
		durable.WithMaxResultBytes[string, string, svcCtx](0))
	if rerr != nil {
		t.Fatalf("RunService with no cap: %v", rerr)
	}
	if got := h3.Instance().Current(); got != "ready" {
		t.Fatalf("current = %q, want ready with no cap", got)
	}
}

// TestFileStore_ResultUnderTheDerivedCap_StillSettles is the regression guard: an
// outcome that fits what the store holds settles exactly as it did before the cap,
// journaled at full size and replayed byte-identically.
func TestFileStore_ResultUnderTheDerivedCap_StillSettles(t *testing.T) {
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	var calls int64
	// 15 MiB of JSON fits the 16 MiB line less the entry envelope, and the journal
	// holds it at full size.
	h, rerr := runBigService(t, st, bigService(&calls, strings.Repeat("a", 15<<20)))
	if rerr != nil {
		t.Fatalf("RunService: %v", rerr)
	}
	if got := h.Instance().Current(); got != "ready" {
		t.Fatalf("current = %q, want ready", got)
	}
	if n := tailLen(t, st, "fetch-big"); n != 2 {
		t.Fatalf("records = %d, want 2: the start Fire and the settle are journaled", n)
	}
	reopened, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(context.Background(), fetchMachine(nil), reopened, "fetch-big",
		durable.WithServiceRegistry[string, string, svcCtx](fetchRegistry(bigService(&calls, "again"))))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := settleSnap(t, h), settleSnap(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}
	if n := atomic.LoadInt64(&calls); n != 1 {
		t.Fatalf("ServiceFn ran %d times, want 1", n)
	}
}

// TestFileStore_OverCapTakesPrecedenceOverParking proves an oversized outcome
// settles as the failure rather than parking, where an outcome under the cap with a
// decoder that fails still parks: the outcome can't be recorded even parked, so the
// refusal comes first.
func TestFileStore_OverCapTakesPrecedenceOverParking(t *testing.T) {
	brokenDecoder := durable.WithEventDataDecoder[string, string, svcCtx](func(string, []byte) (any, error) {
		return nil, errors.New("no decode")
	})
	var calls int64
	// Under the cap, a result the decoder refuses parks, as before.
	h, rerr := runBigService(t, newFileStore(t), bigService(&calls, strings.Repeat("a", 1024)), brokenDecoder)
	if !errors.Is(rerr, durable.ErrEventDataEncoding) {
		t.Fatalf("RunService under the cap = %v, want ErrEventDataEncoding: the result parks", rerr)
	}
	if got := h.Instance().Current(); got != "loading" {
		t.Fatalf("current = %q, want loading: nothing settled for a parked result", got)
	}

	// Over the cap, the same broken decoder never sees the result: it settles as
	// the failure, and nothing parks.
	var calls2 int64
	h2, rerr := runBigService(t, newFileStore(t), bigService(&calls2, strings.Repeat("a", 20<<20)), brokenDecoder)
	if rerr != nil {
		t.Fatalf("RunService over the cap: %v, want nil: the refusal settles as the failure", rerr)
	}
	if got := h2.Instance().Current(); got != "errored" {
		t.Fatalf("current = %q, want errored", got)
	}
	notes := h2.Instance().Snapshot().Context.Notes
	if len(notes) != 1 || !strings.HasPrefix(notes[0], "error:durable: result too large to record: the service result stores as") {
		t.Fatalf("Notes = %v, want the refusal's message", notes)
	}
}
