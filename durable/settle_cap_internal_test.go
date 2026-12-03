package durable

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/stablekernel/crucible/state"
)

// This file pins the settle-outcome cap at the transform seam (see
// replayableOutcome): an oversized LIVE outcome settles as a failure wrapping
// ErrResultTooLarge — not an abort, which parks a service result — while a
// REPLAYED outcome is never capped, so a cap lowered after results were
// recorded never fails a Recover, and an error outcome's message is never
// capped. It pins the measure's reserves too: the fixed shape a settle's Record
// wraps its outcome's entry payload in must stay under settleEntryEnvelopeBytes
// plus recordEnvelopeBytes, and the Record's fixed fields under
// recordEnvelopeBytes alone, for a service's settle Record and an actor's.

// TestReplayableOutcome_OverCapSettlesAsTheFailure proves the transform's live
// branch refuses an oversized outcome by routing it as the failure: the error
// wraps ErrResultTooLarge (matchable live, through a driver's LastError), no
// abort fires (a park never happens), and the settled holder keeps neither JSON
// nor the event, so the refusal's transition forwards nothing. The refusal is
// strictly over the cap: an outcome whose entry measures exactly at it settles
// through onDone, as WithMaxEventDataBytes takes a payload at its cap.
func TestReplayableOutcome_OverCapSettlesAsTheFailure(t *testing.T) {
	settled := &settledJSON{}
	// A 1025-'a' string stores as 1027 JSON bytes; its entry payload wraps them
	// with the type string at 1054, and the entry envelope adds 160: 1214, one
	// over the cap below.
	const cap = 1213
	over := strings.Repeat("a", 1025)
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, cap, cacheRunner().names, settled, serviceSettleEntry[string], "service result", "service error")("done", over, nil)
	if value != nil || abort != nil {
		t.Fatalf("the transform returned (%v, abort %v), want (nil, nil)", value, abort)
	}
	if outErr == nil || !errors.Is(outErr, ErrResultTooLarge) {
		t.Fatalf("the transform settled with %v, want an error wrapping ErrResultTooLarge", outErr)
	}
	if !strings.Contains(outErr.Error(), "the service result stores as 1214 bytes with its entry, over the 1213 byte cap") {
		t.Fatalf("the refusal = %q, want it to name the outcome, its stored size and the cap", outErr)
	}
	if got := settled.take(); got.raw != nil || got.typ != "" {
		t.Fatalf("the settled holder kept %v, want nothing: the journal records the failure's message, not the outcome", got)
	}
	if ev := settled.takeEvent(); ev != nil {
		t.Fatalf("the settled holder kept the event %v, want none: a forwardTo on the refusal's transition forwards nothing", ev)
	}

	// At the cap the outcome settles through onDone, and one byte under it does
	// too: the measure is the entry's, 1026 JSON bytes wrapped at 1053 plus the
	// 160-byte envelope, exactly the cap.
	atCap := &settledJSON{}
	value, outErr, abort = replayableOutcome(decodeAny[string], nil, cap, cacheRunner().names, atCap, serviceSettleEntry[string], "service result", "service error")("done", strings.Repeat("a", 1024), nil)
	if outErr != nil || abort != nil || value != strings.Repeat("a", 1024) {
		t.Fatalf("the transform returned (%v, %v, abort %v), want the outcome settled untouched at the cap", value, outErr, abort)
	}
}

// TestReplayableOutcome_ReplayedOutcomeIsNeverCapped proves the cap refuses a live
// outcome only: a recorded one replays under whatever cap it was recorded under, so
// lowering WithMaxResultBytes after results are recorded never fails a Recover.
func TestReplayableOutcome_ReplayedOutcomeIsNeverCapped(t *testing.T) {
	raw := []byte(`"` + strings.Repeat("a", 1024) + `"`) // 1026 bytes, over the cap below
	settled := &settledJSON{}
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, 100, cacheRunner().names, settled, serviceSettleEntry[string], "service result", "service error")("done", recordedResult{raw: raw, typ: "string"}, nil)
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
	value, outErr, abort := replayableOutcome(decodeAny[string], nil, 100, cacheRunner().names, settled, serviceSettleEntry[string], "service result", "service error")("done", nil, long)
	if value != nil || abort != nil {
		t.Fatalf("the transform returned (%v, abort %v), want (nil, nil)", value, abort)
	}
	if outErr == nil || outErr.Error() != long.Error() || errors.Is(outErr, ErrResultTooLarge) {
		t.Fatalf("the failure settled as %v, want its own message, uncapped", outErr)
	}
}

// TestSettleEnvelopes_CoverARealSettleRecord pins the settle cap's two reserves
// against the JSON a settle's Record wraps its outcome's entry payload in, for a
// service's entry and an actor's, as TestRecordEnvelopeBytes_CoversTheWorstCase
// does for a fired line: the worst case — every structural field at its largest
// fixed rendering, a 19-digit step in the Record and in the entry, the wider
// serviceResult kind, the correlationId key with its quotes but a one-byte id
// (its own bytes are content only Append checks), both actor sets held (nil IDs
// render the wider "ids":null) — must leave the entry's fixed fields and the
// actor-set shapes under settleEntryEnvelopeBytes, and the Record's fixed fields
// under recordEnvelopeBytes, so an outcome whose entry measures under the cap
// leaves room for every fixed byte the journal wraps it in.
func TestSettleEnvelopes_CoverARealSettleRecord(t *testing.T) {
	const (
		payload = 2 // "{}": the smallest entry payload, so the rest of the line is fixed shape
		oneID   = 1 // the correlation id's own bytes, content only Append checks
	)
	for _, tc := range []struct {
		name string
		kind state.JournalKind
	}{
		{"service", state.JournalServiceResult},
		{"actor", state.JournalActorMessage},
	} {
		worst := Record{
			Step: math.MaxInt, // 19 digits, the widest a step renders
			Entries: []state.JournalEntry{{
				Step:          math.MaxInt,
				Kind:          tc.kind,
				CorrelationID: "x",
				Payload:       json.RawMessage(`{}`),
			}},
			EndedActors:     &ActorSet{}, // nil IDs render the wider "ids":null
			UnstartedActors: &ActorSet{},
			Format:          journalFormat,
		}
		line, err := json.Marshal(worst)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		// The entry's own fixed bytes: its shape with a minimal payload, the step
		// at its widest, the correlation id one byte.
		entryLine, err := json.Marshal(worst.Entries[0])
		if err != nil {
			t.Fatalf("marshal entry: %v", err)
		}
		entryEnv := len(entryLine) - payload - oneID
		// The actor-set shapes: the bytes the two sets add to a Record's line.
		noSets := Record{Step: 1}
		withSets := Record{Step: 1, EndedActors: &ActorSet{}, UnstartedActors: &ActorSet{}}
		bare, err := json.Marshal(noSets)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		setsLine, err := json.Marshal(withSets)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		setsEnv := len(setsLine) - len(bare)
		if got := entryEnv + setsEnv; got >= settleEntryEnvelopeBytes {
			t.Fatalf("worst-case %s settle entry envelope = %d bytes (%s), over the %d-byte reserve",
				tc.name, got, entryLine, settleEntryEnvelopeBytes)
		}
		// The Record's fixed fields: the whole line minus the entry payload, the
		// id's byte, the entry's fixed bytes and the sets' shapes.
		if env := len(line) - payload - oneID - entryEnv - setsEnv; env >= recordEnvelopeBytes {
			t.Fatalf("worst-case %s settle Record envelope = %d bytes (%s), over the %d-byte reserve",
				tc.name, env, line, recordEnvelopeBytes)
		}
		// Both reserves together cover every fixed byte in the line.
		if env := len(line) - payload; env >= settleEntryEnvelopeBytes+recordEnvelopeBytes {
			t.Fatalf("worst-case %s settle envelope = %d bytes (%s), over the %d-byte reserves",
				tc.name, env, line, settleEntryEnvelopeBytes+recordEnvelopeBytes)
		}
	}
}
