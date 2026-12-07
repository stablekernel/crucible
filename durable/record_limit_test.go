package durable_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stablekernel/crucible/durable"
	"github.com/stablekernel/crucible/state"
)

// This file pins the Runner's pre-kernel check against what the Store holds (#289):
// WithMaxEventDataBytes caps the payload alone, so a Record could still exceed a
// store's limit through its Event, and the refusal then landed at Append, after the
// kernel had moved. A Store that says what it holds (RecordLimiter, as FileStore is)
// now tells the Runner, which checks the event and the payload before the kernel
// runs — nothing applies, and the Handle stays usable — and defaults the payload cap
// inside what the Store holds. Both count at the size a Record holds a []byte field
// at, base64-encoded in quotes, so an event can't slip under the check at its raw
// JSON size while the payload is held to its stored size.

// hugeEventMachine declares the given oversized event as its own label alongside
// "go", both leaving idle, so a Fire of either would apply — the kernel must have a
// transition to move through for a pre-kernel refusal to mean anything — and the
// Handle has a normal event to prove it stays usable after a refusal.
func hugeEventMachine(huge string) *state.Machine[string, string, *runCtx] {
	return state.ForgeFor[*runCtx]("huge-event").
		State("idle").
		State("active").
		Initial("idle").
		Transition("idle").On(huge).GoTo("active").
		Transition("idle").On("go").GoTo("active").
		Quench()
}

// TestFileStore_PayloadOverTheStoresLimit_RefusedBeforeTheKernelRuns proves a
// payload that passes an explicit cap above what FileStore holds still refuses
// before the kernel runs when its stored form plus the event can't fit the store's
// line: ErrRecordTooLarge without ErrHandleFailed, the instance unmoved, nothing
// journaled, and the Handle still usable — rather than the kernel moving and Append
// refusing the Record after it (#289).
func TestFileStore_PayloadOverTheStoresLimit_RefusedBeforeTheKernelRuns(t *testing.T) {
	ctx := context.Background()
	st, err := durable.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	r := durable.NewRunner(linearMachine(), st,
		durable.WithMaxEventDataBytes[string, string, *runCtx](24<<20))
	const id = durable.InstanceID("over")
	h, err := r.Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 14 MiB of JSON stores as about 18.7 MiB base64: under the explicit 24 MiB
	// payload cap, over the store's 16 MiB line.
	payload := strings.Repeat("a", 14<<20)
	_, err = h.Fire(ctx, "go", state.WithEventData(payload))
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire err = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if got := h.Instance().Snapshot().Current; got != "idle" {
		t.Fatalf("refused Fire moved the instance: current = %q, want idle", got)
	}
	if n := tailLen(t, st, id); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
	// The refusal leaves the Handle usable, as a payload refusal does.
	if _, err = h.Fire(ctx, "go", state.WithEventData("small")); err != nil {
		t.Fatalf("Fire after the refusal: %v", err)
	}
	if got := h.Instance().Snapshot().Current; got != "active" {
		t.Fatalf("current = %q, want active", got)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
}

// TestFileStore_EventAloneOverTheStoresLimit_RefusedBeforeTheKernelRuns proves the
// event alone can't exceed what the store holds either: a driving event whose JSON
// form is over the line refuses before the kernel runs, where it used to move the
// kernel and fail at Append (#289).
func TestFileStore_EventAloneOverTheStoresLimit_RefusedBeforeTheKernelRuns(t *testing.T) {
	ctx := context.Background()
	// The event must match a transition, so the kernel would apply it: the machine
	// declares the oversized event as its own label.
	huge := strings.Repeat("e", 16<<20)
	m := state.ForgeFor[*runCtx]("huge-event").
		State("idle").
		State("active").
		Initial("idle").
		Transition("idle").On(huge).GoTo("active").
		Quench()
	st, err := durable.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("big-event")
	h, err := durable.NewRunner(m, st).Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err = h.Fire(ctx, huge)
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire err = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if got := h.Instance().Snapshot().Current; got != "idle" {
		t.Fatalf("refused Fire moved the instance: current = %q, want idle", got)
	}
	if n := tailLen(t, st, id); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
}

// TestFileStore_EventOverTheStoresLimitAsStored_RefusedBeforeTheKernelRuns is the
// #289 regression for the measure itself: Record.Event is a []byte field, so a
// Record holds the event's JSON form base64-encoded — about 4/3 the JSON — and a
// check that counted the raw JSON undercounted it by that much. An event whose
// JSON sits between ¾ of a lowered line and the line itself passed the check,
// moved the kernel, and left Append to refuse the line after — the exact failure
// #289 exists to prevent. It must refuse before the kernel runs instead.
func TestFileStore_EventOverTheStoresLimitAsStored_RefusedBeforeTheKernelRuns(t *testing.T) {
	ctx := context.Background()
	// The event must match a transition, so the kernel would apply it: the machine
	// declares the oversized event as its own label, and a normal one for the
	// usable-after check.
	huge := strings.Repeat("e", 800000)
	st, err := durable.NewFileStore(t.TempDir(), durable.WithMaxLineBytes(1<<20))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("big-event-as-stored")
	h, err := durable.NewRunner(hugeEventMachine(huge), st).Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 800,000 'e's marshal to 800,002 JSON bytes — between ¾ of the 1 MiB line
	// (786,432) and the line itself, so counting the raw JSON passes the check —
	// which base64-encode to 1,066,672 text bytes, 1,066,674 in quotes: with the
	// envelope, a line Append refuses, so the check must refuse it first.
	_, err = h.Fire(ctx, huge)
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire err = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if got := h.Instance().Snapshot().Current; got != "idle" {
		t.Fatalf("refused Fire moved the instance: current = %q, want idle", got)
	}
	if n := tailLen(t, st, id); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
	// The refusal leaves the Handle usable, as a payload refusal does.
	if _, err = h.Fire(ctx, "go"); err != nil {
		t.Fatalf("Fire after the refusal: %v", err)
	}
	if got := h.Instance().Snapshot().Current; got != "active" {
		t.Fatalf("current = %q, want active", got)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
}

// TestFileStore_DefaultEventDataCap_FollowsTheStoresLimit proves the default
// payload cap fits what the Store holds: under a lowered line limit it halves,
// refusing a payload the plain 8 MiB default would have passed on to Append, while
// one under it still journals (#289).
func TestFileStore_DefaultEventDataCap_FollowsTheStoresLimit(t *testing.T) {
	ctx := context.Background()
	st, err := durable.NewFileStore(t.TempDir(), durable.WithMaxLineBytes(4<<20))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	r := durable.NewRunner(linearMachine(), st)
	const id = durable.InstanceID("small-line")
	h, err := r.Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 1,966,080 bytes of JSON store as 2,621,446 base64: over the 2 MiB half of the
	// 4 MiB line, under the 8 MiB plain default.
	big := strings.Repeat("a", 1966080)
	_, err = h.Fire(ctx, "go", state.WithEventData(big))
	if !errors.Is(err, durable.ErrEventDataEncoding) {
		t.Fatalf("Fire err = %v, want ErrEventDataEncoding under the derived cap", err)
	}
	if errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want the payload cap's refusal, not the store's", err)
	}
	if n := tailLen(t, st, id); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
	// A payload under the derived cap still fits the line and journals.
	small := strings.Repeat("a", 786432) // stores as 1,048,582, just under 1 MiB
	if _, err = h.Fire(ctx, "go", state.WithEventData(small)); err != nil {
		t.Fatalf("Fire under the derived cap: %v", err)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
}

// TestMemStore_NoStoreLimit_KeepsThePlainDefaultCap proves a Store that reports no
// limit (MemStore) keeps the plain 8 MiB default cap and refuses nothing a payload
// under it fires: the derivation changes nothing for unlimited stores.
func TestMemStore_NoStoreLimit_KeepsThePlainDefaultCap(t *testing.T) {
	ctx := context.Background()
	h, err := durable.NewRunner(linearMachine(), durable.NewMemStore()).
		Start(ctx, "mem", &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	big := strings.Repeat("a", 1966080) // stores as 2,621,446, under the 8 MiB default
	if _, err = h.Fire(ctx, "go", state.WithEventData(big)); err != nil {
		t.Fatalf("Fire under the default cap: %v", err)
	}
	if got := h.Instance().Snapshot().Current; got != "active" {
		t.Fatalf("current = %q, want active", got)
	}
}

// limitingStore is a Store that says what it holds without being a FileStore: a
// MemStore wrapped with a RecordLimiter's MaxRecordBytes, so the Runner's interface
// assertion and the defaults it drives can be pinned apart from FileStore's own
// implementation. Its Append is MemStore's, which holds anything, so an
// ErrRecordTooLarge out of it can only be the Runner's pre-kernel check reading the
// wrapper's reported limit.
type limitingStore struct {
	durable.Store
	limit int
}

// MaxRecordBytes makes the wrapper a RecordLimiter.
func (s *limitingStore) MaxRecordBytes() int { return s.limit }

// TestNonFileStoreRecordLimiter_Consulted proves the Runner consults any
// RecordLimiter, not FileStore alone: a wrapped MemStore's limit halves the default
// payload cap, as FileStore's does, and its pre-kernel check refuses a Fire whose
// event can't fit what the wrapper reports.
func TestNonFileStoreRecordLimiter_Consulted(t *testing.T) {
	ctx := context.Background()
	const limit = 4 << 20
	huge := strings.Repeat("e", 3200000) // stores as 4,266,674, over the 4 MiB limit
	st := &limitingStore{Store: durable.NewMemStore(), limit: limit}
	r := durable.NewRunner(hugeEventMachine(huge), st)
	h, err := r.Start(ctx, "wrapper", &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The default cap halves to 2 MiB, as it does for FileStore: 1,966,080 bytes
	// of JSON store as 2,621,446, over the half, under the plain 8 MiB default.
	big := strings.Repeat("a", 1966080)
	_, err = h.Fire(ctx, "go", state.WithEventData(big))
	if !errors.Is(err, durable.ErrEventDataEncoding) {
		t.Fatalf("Fire err = %v, want ErrEventDataEncoding under the derived cap", err)
	}
	if errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want the payload cap's refusal, not the store's", err)
	}
	// The type assertion drives the pre-kernel check too: an event whose stored
	// form can't fit the wrapper's reported limit refuses before the kernel runs,
	// nothing journaled — the wrapper's own Append would take it, so only the
	// Runner's check can be refusing.
	_, err = h.Fire(ctx, huge)
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire err = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if n := tailLen(t, st, "wrapper"); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
	// A Fire that fits still applies and journals through the wrapper.
	if _, err = h.Fire(ctx, "go"); err != nil {
		t.Fatalf("Fire after the refusals: %v", err)
	}
	if got := h.Instance().Snapshot().Current; got != "active" {
		t.Fatalf("current = %q, want active", got)
	}
	if n := tailLen(t, st, "wrapper"); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
}

// TestNonPositiveMaxRecordBytes_ReportsNoLimit proves a RecordLimiter reporting a
// non-positive limit reports none, as the interface documents: the Runner keeps the
// plain 8 MiB default cap — refusing nothing before the kernel, so implementing the
// interface with a zero or negative answer doesn't break every Fire — and a payload
// under that plain default still passes, where a halved cap would refuse it.
func TestNonPositiveMaxRecordBytes_ReportsNoLimit(t *testing.T) {
	ctx := context.Background()
	// An event storing as over 8 MiB (6,500,000 'e's marshal to 6,500,002 JSON
	// bytes, 8,666,674 base64 in quotes), one a positive limit of that size would
	// refuse; the payload cap never applies to an event.
	huge := strings.Repeat("e", 6500000)
	m := hugeEventMachine(huge)
	for _, limit := range []int{0, -1} {
		t.Run(fmt.Sprintf("limit %d", limit), func(t *testing.T) {
			st := &limitingStore{Store: durable.NewMemStore(), limit: limit}
			r := durable.NewRunner(m, st)
			h, err := r.Start(ctx, "event", &runCtx{}, state.WithInitialState("idle"))
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			if _, err = h.Fire(ctx, huge); err != nil {
				t.Fatalf("Fire an oversized event: %v", err)
			}
			if n := tailLen(t, st, "event"); n != 1 {
				t.Fatalf("records = %d, want 1", n)
			}
			// The default cap stays plain — not halved from a non-positive limit —
			// so a payload storing as 2,621,446 passes the 8 MiB default.
			h2, err := r.Start(ctx, "cap", &runCtx{}, state.WithInitialState("idle"))
			if err != nil {
				t.Fatalf("Start: %v", err)
			}
			if _, err = h2.Fire(ctx, "go", state.WithEventData(strings.Repeat("a", 1966080))); err != nil {
				t.Fatalf("Fire under the plain default cap: %v", err)
			}
			if n := tailLen(t, st, "cap"); n != 1 {
				t.Fatalf("records = %d, want 1", n)
			}
		})
	}
}

// TestRunnerFire_Stateless_OverTheStoresLimit_RefusedBeforeTheKernelRuns pins the
// pre-kernel refusal on the stateless entry point: Runner.Fire builds its own
// Handle, so the check must reach it there too — an event over what the Store
// holds refuses before the kernel runs, the instance stays where it was, nothing
// journaled, and the next stateless Fire still applies.
func TestRunnerFire_Stateless_OverTheStoresLimit_RefusedBeforeTheKernelRuns(t *testing.T) {
	ctx := context.Background()
	huge := strings.Repeat("e", 800000)
	st, err := durable.NewFileStore(t.TempDir(), durable.WithMaxLineBytes(1<<20))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("stateless")
	r := durable.NewRunner(hugeEventMachine(huge), st)
	// Start writes the baseline checkpoint the stateless Fire recovers from; the
	// Handle it returns takes no further step.
	if _, err = r.Start(ctx, id, &runCtx{}, state.WithInitialState("idle")); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err = r.Fire(ctx, id, huge)
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire err = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire err = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if n := tailLen(t, st, id); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
	// The refused Fire left the instance where it was.
	after, err := durable.Recover(ctx, hugeEventMachine(huge), st, id)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if got := after.Instance().Snapshot().Current; got != "idle" {
		t.Fatalf("current after the refusal = %q, want idle", got)
	}
	// The stateless path still works.
	res, err := r.Fire(ctx, id, "go")
	if err != nil {
		t.Fatalf("Fire after the refusal: %v", err)
	}
	if res.NewState != "active" {
		t.Fatalf("NewState = %q, want active", res.NewState)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
}

// TestFileStore_StoreLimitBoundary_AtTheEdge proves the store-limit check's edge is
// exact, counted as the Record stores it: an event and payload whose stored bytes
// plus the reserved envelope sit one byte under the limit journal and replay from a
// reopened store, and at the limit they refuse before the kernel runs.
func TestFileStore_StoreLimitBoundary_AtTheEdge(t *testing.T) {
	ctx := context.Background()
	// 61 'a's marshal to 63 JSON bytes, which base64-encode to 84 text bytes, 86
	// in quotes; "go" marshals to 4 JSON bytes, which the Record holds
	// base64-encoded too: "ImdvIg==" is 8 text bytes, 10 in quotes. With the
	// 256-byte envelope reserve the check counts 86 + 10 + 256 = 352.
	const (
		payloadStored = 86 // base64.StdEncoding.EncodedLen(63) + 2
		eventStored   = 10 // base64.StdEncoding.EncodedLen(len(`"go"`)) + 2
		reserved      = 352
	)
	if got := base64.StdEncoding.EncodedLen(len(`"`+strings.Repeat("a", 61)+`"`)) + 2; got != payloadStored {
		t.Fatalf("payload stores as %d, want %d", got, payloadStored)
	}
	eventJSON, err := json.Marshal("go")
	if err != nil || string(eventJSON) != `"go"` {
		t.Fatalf(`"go" marshals to %s, %v`, eventJSON, err)
	}
	if got := base64.StdEncoding.EncodedLen(len(eventJSON)) + 2; got != eventStored {
		t.Fatalf("event stores as %d, want %d", got, eventStored)
	}
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(reserved+1))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("edge")
	h, err := durable.NewRunner(linearMachine(), st).Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	payload := strings.Repeat("a", 61)
	if _, err = h.Fire(ctx, "go", state.WithEventData(payload)); err != nil {
		t.Fatalf("Fire one byte under the limit: %v", err)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}
	// The fired line confirms the reserve against the real envelope: what remains
	// of the line past the event and payload is the envelope the reserve stands
	// in for — 116 bytes for this shape — and it stays under the 256 reserved
	// (TestRecordEnvelopeBytes_CoversTheWorstCase pins the worst case there too).
	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	line, err := json.Marshal(tail[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if env := len(line) - payloadStored - eventStored; env >= 256 {
		t.Fatalf("fired line's envelope = %d bytes, over the 256-byte reserve", env)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(reserved+1))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recovered, err := durable.Recover(ctx, linearMachine(), reopened, id)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := handleSnapshot(t, h), handleSnapshot(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}

	// At the limit the same Fire refuses before the kernel runs.
	atLimit, err := durable.NewFileStore(t.TempDir(), durable.WithMaxLineBytes(reserved))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	h2, err := durable.NewRunner(linearMachine(), atLimit).Start(ctx, "edge", &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err = h2.Fire(ctx, "go", state.WithEventData(payload))
	if !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Fire at the limit = %v, want ErrRecordTooLarge", err)
	}
	if errors.Is(err, durable.ErrHandleFailed) {
		t.Fatalf("Fire at the limit = %v, want the Runner's refusal, not a failed Handle", err)
	}
	if got := h2.Instance().Snapshot().Current; got != "idle" {
		t.Fatalf("refused Fire moved the instance: current = %q, want idle", got)
	}
	if n := tailLen(t, atLimit, "edge"); n != 0 {
		t.Fatalf("records = %d, want 0", n)
	}
}
