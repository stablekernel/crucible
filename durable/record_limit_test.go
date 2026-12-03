package durable_test

import (
	"context"
	"encoding/base64"
	"errors"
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
// inside what the Store holds.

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

// TestFileStore_StoreLimitBoundary_AtTheEdge proves the store-limit check's edge is
// exact, counted as the Record stores it: an event and payload whose stored bytes
// plus the reserved envelope sit one byte under the limit journal and replay from a
// reopened store, and at the limit they refuse before the kernel runs.
func TestFileStore_StoreLimitBoundary_AtTheEdge(t *testing.T) {
	ctx := context.Background()
	// 61 'a's marshal to 63 JSON bytes, which base64-encode to 84 text bytes, 86 in
	// quotes; "go" marshals to 4. With the 256-byte envelope reserve the check
	// counts 86 + 4 + 256 = 346.
	const (
		payloadStored = 86 // base64.StdEncoding.EncodedLen(63) + 2
		eventStored   = 4  // len(`"go"`)
		reserved      = 346
	)
	if got := base64.StdEncoding.EncodedLen(len(`"`+strings.Repeat("a", 61)+`"`)) + 2; got != payloadStored {
		t.Fatalf("payload stores as %d, want %d", got, payloadStored)
	}
	if got := len(`"go"`); got != eventStored {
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
