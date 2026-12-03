package durable

import (
	"errors"
	"strings"
	"testing"
)

// This file pins the settle-outcome cap at the transform seam (see
// replayableOutcome): an oversized LIVE outcome settles as a failure wrapping
// ErrResultTooLarge — not an abort, which parks a service result — while a REPLAYED
// outcome is never capped, so a cap lowered after results were recorded never fails
// a Recover, and an error outcome's message is never capped.

// TestReplayableOutcome_OverCapSettlesAsTheFailure proves the transform's live
// branch refuses an oversized outcome by routing it as the failure: the error wraps
// ErrResultTooLarge (matchable live, through a driver's LastError), no abort fires
// (a park never happens), and the settled holder keeps neither JSON nor the event,
// so the refusal's transition forwards nothing.
func TestReplayableOutcome_OverCapSettlesAsTheFailure(t *testing.T) {
	settled := &settledJSON{}
	over := strings.Repeat("a", 1024) // stores as 1026
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, 1026, cacheRunner().names, settled, "service result", "service error")("done", over, nil)
	if value != nil || abort != nil {
		t.Fatalf("the transform returned (%v, abort %v), want (nil, nil)", value, abort)
	}
	if outErr == nil || !errors.Is(outErr, ErrResultTooLarge) {
		t.Fatalf("the transform settled with %v, want an error wrapping ErrResultTooLarge", outErr)
	}
	if !strings.Contains(outErr.Error(), "the service result stores as 1026 bytes, over the 1026 byte cap") {
		t.Fatalf("the refusal = %q, want it to name the outcome, its size and the cap", outErr)
	}
	if got := settled.take(); got.raw != nil || got.typ != "" {
		t.Fatalf("the settled holder kept %v, want nothing: the journal records the failure's message, not the outcome", got)
	}
	if ev := settled.takeEvent(); ev != nil {
		t.Fatalf("the settled holder kept the event %v, want none: a forwardTo on the refusal's transition forwards nothing", ev)
	}

	// One byte under the cap settles through onDone, as before.
	under := &settledJSON{}
	value, outErr, abort = replayableOutcome(decodeAny[string], nil, 1026, cacheRunner().names, under, "service result", "service error")("done", strings.Repeat("a", 1023), nil)
	if outErr != nil || abort != nil || value != strings.Repeat("a", 1023) {
		t.Fatalf("the transform returned (%v, %v, abort %v), want the outcome settled untouched", value, outErr, abort)
	}
}

// TestReplayableOutcome_ReplayedOutcomeIsNeverCapped proves the cap refuses a live
// outcome only: a recorded one replays under whatever cap it was recorded under, so
// lowering WithMaxResultBytes after results are recorded never fails a Recover.
func TestReplayableOutcome_ReplayedOutcomeIsNeverCapped(t *testing.T) {
	raw := []byte(`"` + strings.Repeat("a", 1024) + `"`) // 1026 bytes, over the cap below
	settled := &settledJSON{}
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, 100, cacheRunner().names, settled, "service result", "service error")("done", recordedResult{raw: raw, typ: "string"}, nil)
	if outErr != nil || abort != nil {
		t.Fatalf("the transform returned (%v, abort %v), want a replayed outcome settled untouched", outErr, abort)
	}
	if got, ok := value.(string); !ok || len(got) != 1024 {
		t.Fatalf("the replayed value = %v, want the recorded 1024-byte string", value)
	}
	if got := settled.take(); string(got.raw) != string(raw) {
		t.Fatalf("the settled holder kept %s, want the recorded bytes", got.raw)
	}
}

// TestReplayableOutcome_ErrorOutcomeIsNeverCapped proves a failure's message is
// never capped: it is normalized and settled as-is, however long, because the
// journal records the failure the host reported, and refusing it would only mask it.
func TestReplayableOutcome_ErrorOutcomeIsNeverCapped(t *testing.T) {
	long := errors.New(strings.Repeat("e", 4096))
	settled := &settledJSON{}
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, 100, cacheRunner().names, settled, "service result", "service error")("done", nil, long)
	if value != nil || abort != nil {
		t.Fatalf("the transform returned (%v, abort %v), want (nil, nil)", value, abort)
	}
	if outErr == nil || outErr.Error() != long.Error() || errors.Is(outErr, ErrResultTooLarge) {
		t.Fatalf("the failure settled as %v, want its own message, uncapped", outErr)
	}
}
