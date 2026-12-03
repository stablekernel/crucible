package durable_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stablekernel/crucible/durable"
	"github.com/stablekernel/crucible/state"
)

// newFileStore builds a FileStore over a fresh temp directory cleaned up after
// the test, with optional construction options.
func newFileStore(t *testing.T, opts ...durable.FileStoreOption) *durable.FileStore {
	t.Helper()
	st, err := durable.NewFileStore(t.TempDir(), opts...)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	return st
}

func TestFileStore_AppendLoad_RoundTripsSnapshotAndJournal(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst-1")

	want := []durable.Record{recOf(0, "svc-a"), recOf(1, "svc-b"), recOf(2, "svc-c")}
	for _, rec := range want {
		if _, err := st.Append(ctx, id, rec); err != nil {
			t.Fatalf("Append(step %d): %v", rec.Step, err)
		}
	}

	snap, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if snap != nil {
		t.Fatalf("Load snapshot = %q, want nil (never checkpointed)", snap)
	}
	assertRecordsEqual(t, tail, want)
}

func TestFileStore_Append_PerStepIdempotency(t *testing.T) {
	tests := []struct {
		name    string
		appends []durable.Record
		wantLen int
	}{
		{
			name:    "double append same step is no-op",
			appends: []durable.Record{recOf(0, "a"), recOf(0, "a")},
			wantLen: 1,
		},
		{
			name:    "triple append same step is no-op",
			appends: []durable.Record{recOf(0, "a"), recOf(0, "a"), recOf(0, "a")},
			wantLen: 1,
		},
		{
			name:    "distinct steps all persist",
			appends: []durable.Record{recOf(0, "a"), recOf(1, "b")},
			wantLen: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			st := newFileStore(t)
			const id = durable.InstanceID("inst")

			var firstSeq int64
			for i, rec := range tt.appends {
				seq, err := st.Append(ctx, id, rec)
				if err != nil {
					t.Fatalf("Append %d: %v", i, err)
				}
				if i == 0 {
					firstSeq = seq
				}
			}

			if tt.appends[len(tt.appends)-1].Step == tt.appends[0].Step {
				reSeq, err := st.Append(ctx, id, tt.appends[0])
				if err != nil {
					t.Fatalf("re-Append: %v", err)
				}
				if reSeq != firstSeq {
					t.Fatalf("idempotent re-append seq = %d, want original %d", reSeq, firstSeq)
				}
			}

			_, tail, err := st.Load(ctx, id)
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(tail) != tt.wantLen {
				t.Fatalf("persisted records = %d, want %d", len(tail), tt.wantLen)
			}
		})
	}
}

func TestFileStore_Append_DifferentRecordConflicts(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	first := recOf(0, "original")
	if _, err := st.Append(ctx, id, first); err != nil {
		t.Fatalf("Append first: %v", err)
	}
	if _, err := st.Append(ctx, id, recOf(0, "usurper")); !errors.Is(err, durable.ErrStepConflict) {
		t.Fatalf("Append second: err = %v, want ErrStepConflict", err)
	}

	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	assertRecordsEqual(t, tail, []durable.Record{first})
}

func TestFileStore_Append_WithIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	seq1, err := st.Append(ctx, id, recOf(0, "a"), durable.WithIdempotencyKey("k1"))
	if err != nil {
		t.Fatalf("Append k1: %v", err)
	}
	seq2, err := st.Append(ctx, id, recOf(0, "a"), durable.WithIdempotencyKey("k1"))
	if err != nil {
		t.Fatalf("Append k1 again: %v", err)
	}
	if seq1 != seq2 {
		t.Fatalf("same-key seqs differ: %d vs %d", seq1, seq2)
	}

	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(tail) != 1 {
		t.Fatalf("records = %d, want 1", len(tail))
	}
}

func TestFileStore_Append_OutOfOrderRejected(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	if _, err := st.Append(ctx, id, recOf(5, "a")); err != nil {
		t.Fatalf("Append step 5: %v", err)
	}
	_, err := st.Append(ctx, id, recOf(3, "b"))
	if !errors.Is(err, durable.ErrStepOutOfOrder) {
		t.Fatalf("Append step 3 err = %v, want ErrStepOutOfOrder", err)
	}
}

func TestFileStore_Load_UnknownInstance(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)

	snap, tail, err := st.Load(ctx, "nope")
	if !errors.Is(err, durable.ErrInstanceNotFound) {
		t.Fatalf("Load err = %v, want ErrInstanceNotFound", err)
	}
	if snap != nil || tail != nil {
		t.Fatalf("Load returned snap=%v tail=%v, want nils", snap, tail)
	}
}

func TestFileStore_Checkpoint_AdvancesSnapshotAndCompactsTail(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	for i := range 4 {
		if _, err := st.Append(ctx, id, recOf(i, fmt.Sprintf("svc-%d", i))); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}

	cp := marshaledSnapshot(t, "checkpointed")
	if err := st.Checkpoint(ctx, id, cp, 2); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}

	snap, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if string(snap) != string(cp) {
		t.Fatalf("Load snapshot mismatch:\n got %s\nwant %s", snap, cp)
	}
	assertRecordsEqual(t, tail, []durable.Record{recOf(3, "svc-3")})

	got, err := state.UnmarshalSnapshot[string, string, map[string]any](snap)
	if err != nil {
		t.Fatalf("UnmarshalSnapshot: %v", err)
	}
	if got.Current != "checkpointed" {
		t.Fatalf("restored Current = %q, want checkpointed", got.Current)
	}
}

func TestFileStore_Checkpoint_NotAdvancingRejected(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	if _, err := st.Append(ctx, id, recOf(0, "a")); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := st.Checkpoint(ctx, id, marshaledSnapshot(t, "c1"), 0); err != nil {
		t.Fatalf("Checkpoint 0: %v", err)
	}
	err := st.Checkpoint(ctx, id, marshaledSnapshot(t, "c2"), 0)
	if !errors.Is(err, durable.ErrCheckpointNotAdvancing) {
		t.Fatalf("Checkpoint 0 again err = %v, want ErrCheckpointNotAdvancing", err)
	}
}

func TestFileStore_Checkpoint_AppendContinuesAfterCheckpoint(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	for i := range 3 {
		if _, err := st.Append(ctx, id, recOf(i, "a")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := st.Checkpoint(ctx, id, marshaledSnapshot(t, "cp"), 2); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if _, err := st.Append(ctx, id, recOf(3, "post")); err != nil {
		t.Fatalf("Append step 3: %v", err)
	}
	// A re-append of an already-recorded step compacted into the checkpoint stays
	// an idempotent no-op: its dedup key survives compaction.
	if _, err := st.Append(ctx, id, recOf(2, "a")); err != nil {
		t.Fatalf("idempotent re-append of compacted step 2: %v", err)
	}

	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	assertRecordsEqual(t, tail, []durable.Record{recOf(3, "post")})
}

func TestFileStore_JournalOrderingPreserved(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	rec := durable.Record{
		Step: 0,
		Entries: []state.JournalEntry{
			{Step: 0, Kind: state.JournalClockRead, ClockUnixNano: 100},
			{Step: 0, Kind: state.JournalServiceResult, CorrelationID: "svc", Payload: json.RawMessage(`1`)},
			{Step: 0, Kind: state.JournalRandom, Payload: json.RawMessage(`42`)},
		},
	}
	if _, err := st.Append(ctx, id, rec); err != nil {
		t.Fatalf("Append: %v", err)
	}
	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if len(tail) != 1 || len(tail[0].Entries) != 3 {
		t.Fatalf("unexpected tail shape: %+v", tail)
	}
	wantKinds := []state.JournalKind{state.JournalClockRead, state.JournalServiceResult, state.JournalRandom}
	for i, e := range tail[0].Entries {
		if e.Kind != wantKinds[i] {
			t.Fatalf("entry %d kind = %q, want %q", i, e.Kind, wantKinds[i])
		}
	}
}

// TestFileStore_Checkpoint_CompactsTail verifies a Checkpoint compacts the
// on-disk journal through the checkpointed step, so Load returns only the
// post-checkpoint tail. Time-travel retention is a store-level capability
// (HistoryStore / WithHistory), not a per-checkpoint flag.
func TestFileStore_Checkpoint_CompactsTail(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	for i := range 3 {
		if _, err := st.Append(ctx, id, recOf(i, "a")); err != nil {
			t.Fatalf("Append %d: %v", i, err)
		}
	}
	if err := st.Checkpoint(ctx, id, marshaledSnapshot(t, "cp"), 1); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	_, tail, err := st.Load(ctx, id)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	assertRecordsEqual(t, tail, []durable.Record{recOf(2, "a")})
}

// TestFileStore_Dispatched_RoundTrip exercises the DispatchStore seam: marking
// effect ids and reading the membership set back, idempotently.
func TestFileStore_Dispatched_RoundTrip(t *testing.T) {
	ctx := context.Background()
	st := newFileStore(t)
	const id = durable.InstanceID("inst")

	// An instance with nothing dispatched reports an empty (non-nil) set.
	got, err := st.Dispatched(ctx, id)
	if err != nil {
		t.Fatalf("Dispatched (empty): %v", err)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("empty Dispatched = %v, want empty non-nil map", got)
	}

	if err = st.MarkDispatched(ctx, id, "e1", "e2"); err != nil {
		t.Fatalf("MarkDispatched: %v", err)
	}
	// Re-marking an already-marked id is a no-op.
	if err = st.MarkDispatched(ctx, id, "e1"); err != nil {
		t.Fatalf("re-MarkDispatched: %v", err)
	}
	if err = st.MarkDispatched(ctx, id); err != nil {
		t.Fatalf("MarkDispatched empty: %v", err)
	}

	got, err = st.Dispatched(ctx, id)
	if err != nil {
		t.Fatalf("Dispatched: %v", err)
	}
	if !got["e1"] || !got["e2"] || len(got) != 2 {
		t.Fatalf("Dispatched = %v, want {e1,e2}", got)
	}
}

// TestFileStore_StaticInterfaces asserts FileStore satisfies both seams.
func TestFileStore_StaticInterfaces(t *testing.T) {
	var _ durable.Store = (*durable.FileStore)(nil)
	var _ durable.DispatchStore = (*durable.FileStore)(nil)
}

// TestNewFileStore_EmptyDirRejected guards the constructor's required-argument
// validation.
func TestNewFileStore_EmptyDirRejected(t *testing.T) {
	if _, err := durable.NewFileStore(""); err == nil {
		t.Fatal("NewFileStore(\"\") = nil error, want an error")
	}
}

// TestFileStore_UnsafeInstanceID round-trips an InstanceID containing path
// separators and non-safe bytes through both an Append and a fresh-store reopen,
// proving arbitrary ids map to a single collision-free on-disk directory and
// reconstruct intact.
func TestFileStore_UnsafeInstanceID(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	// Slashes, spaces, and a leading underscore all force per-byte escaping.
	ids := []durable.InstanceID{
		"tenant/abc-123",
		"with space",
		"_leading-underscore",
		"unsafe\x00byte",
		"emoji-🚀",
	}

	st, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	for _, id := range ids {
		if _, err = st.Append(ctx, id, recOf(0, "a")); err != nil {
			t.Fatalf("Append %q: %v", id, err)
		}
	}

	// A fresh store over the same dir reconstructs each escaped instance.
	st2, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("NewFileStore reopen: %v", err)
	}
	for _, id := range ids {
		_, tail, err := st2.Load(ctx, id)
		if err != nil {
			t.Fatalf("reopen Load %q: %v", id, err)
		}
		assertRecordsEqual(t, tail, []durable.Record{recOf(0, "a")})
	}
}

// TestFileStore_NewFileStore_WithNoOptions confirms construction with no option
// supplied resolves to a ready store at the defaults.
func TestFileStore_NewFileStore_WithNoOptions(t *testing.T) {
	if _, err := durable.NewFileStore(t.TempDir()); err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
}

// TestFileStore_WithMaxLineBytes_RaisedLimitJournalsAndReadsBack proves a host that
// raises the line limit gets both halves of it: Append journals a Record whose line
// passes the raised limit but not the 16 MiB default, and a store reopened with the
// same limit reads the line back, where one opened at the default fails loudly
// rather than truncating it (#291).
func TestFileStore_WithMaxLineBytes_RaisedLimitJournalsAndReadsBack(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(32<<20))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	r := durable.NewRunner(linearMachine(), st,
		durable.WithMaxEventDataBytes[string, string, *runCtx](24<<20))
	const id = durable.InstanceID("big")
	h, err := r.Start(ctx, id, &runCtx{}, state.WithInitialState("idle"))
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 14 MiB of JSON stores as about 18.7 MiB base64: under the 24 MiB payload cap
	// and the 32 MiB line, over the 16 MiB default line.
	payload := strings.Repeat("a", 14<<20)
	if _, err = h.Fire(ctx, "go", state.WithEventData(payload)); err != nil {
		t.Fatalf("Fire: %v", err)
	}
	if n := tailLen(t, st, id); n != 1 {
		t.Fatalf("records = %d, want 1", n)
	}

	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(32<<20))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	_, tail, err := reopened.Load(ctx, id)
	if err != nil || len(tail) != 1 {
		t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), err)
	}
	if want := `"` + payload + `"`; string(tail[0].EventData) != want {
		t.Fatal("journal holds a different payload than the one Fire accepted")
	}
	recovered, err := durable.Recover(ctx, linearMachine(), reopened, id,
		durable.WithMaxEventDataBytes[string, string, *runCtx](24<<20))
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	if live, got := handleSnapshot(t, h), handleSnapshot(t, recovered); got != live {
		t.Fatalf("recovered instance differs from live:\n live: %s\n got:  %s", live, got)
	}

	// The reader follows the configured limit too: at the default the same journal
	// fails loudly instead of handing back a truncated line.
	defaulted, err := durable.NewFileStore(dir)
	if err != nil {
		t.Fatalf("reopen at the default: %v", err)
	}
	if _, _, err = defaulted.Load(ctx, id); !errors.Is(err, bufio.ErrTooLong) {
		t.Fatalf("Load at the default limit = %v, want a too-long-line refusal", err)
	}
}

// TestFileStore_WithMaxLineBytes_BoundaryAtTheLimit proves the configured limit is
// exact: a Record whose JSON line is one byte under it appends and reads back, and
// one at it is refused, as the 16 MiB default refuses one at it.
func TestFileStore_WithMaxLineBytes_BoundaryAtTheLimit(t *testing.T) {
	ctx := context.Background()
	rec := durable.Record{Step: 0, Event: []byte(`"go"`), EventData: []byte(strings.Repeat("a", 64))}
	line, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshaling the record: %v", err)
	}
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(len(line)+1))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("p-1")
	if _, err = st.Append(ctx, id, rec); err != nil {
		t.Fatalf("Append one byte under the limit: %v", err)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(len(line)+1))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if _, tail, lerr := reopened.Load(ctx, id); lerr != nil || len(tail) != 1 {
		t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), lerr)
	}
	atLimit := newFileStore(t, durable.WithMaxLineBytes(len(line)))
	if _, err = atLimit.Append(ctx, id, rec); !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Append at the limit = %v, want ErrRecordTooLarge", err)
	}
}

// TestFileStore_WithMaxLineBytes_LoweredLimitRefuses proves a host can lower the
// line budget: a Record that fits the default is refused under it, and one that fits
// still journals and reads back.
func TestFileStore_WithMaxLineBytes_LoweredLimitRefuses(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(4096))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("p-1")
	if _, err = st.Append(ctx, id, durable.Record{Step: 0, EventData: make([]byte, 8192)}); !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Append over the lowered limit = %v, want ErrRecordTooLarge", err)
	}
	if _, err = st.Append(ctx, id, durable.Record{Step: 0, Event: []byte(`"go"`)}); err != nil {
		t.Fatalf("Append under the lowered limit: %v", err)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(4096))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if _, tail, lerr := reopened.Load(ctx, id); lerr != nil || len(tail) != 1 {
		t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), lerr)
	}
}

// TestFileStore_WithMaxLineBytes_NonPositiveKeepsTheDefault proves a non-positive
// limit is ignored, as WithMaxEventDataBytes ignores one: the 16 MiB default stands.
func TestFileStore_WithMaxLineBytes_NonPositiveKeepsTheDefault(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{0, -1} {
		st := newFileStore(t, durable.WithMaxLineBytes(n))
		const id = durable.InstanceID("p-1")
		if _, err := st.Append(ctx, id, durable.Record{Step: 0, EventData: make([]byte, 13<<20)}); !errors.Is(err, durable.ErrRecordTooLarge) {
			t.Fatalf("WithMaxLineBytes(%d): Append = %v, want ErrRecordTooLarge at the default", n, err)
		}
		if _, err := st.Append(ctx, id, durable.Record{Step: 0}); err != nil {
			t.Fatalf("WithMaxLineBytes(%d): small Append = %v, want nil", n, err)
		}
	}
}

// TestFileStore_WithMaxLineBytes_ReaderRefusesOverLimitLines pins the reader at a
// lowered limit: a hand-written line over the limit, but far under the 64 KiB a
// bufio.Scanner starts buffering at, is refused on reopen from each of the three
// line files, rather than read back as though the limit were still that default.
// Without the reader following a lowered limit, a store could open a journal no
// store at that limit could read.
func TestFileStore_WithMaxLineBytes_ReaderRefusesOverLimitLines(t *testing.T) {
	ctx := context.Background()
	for _, name := range []string{"journal.log", "applied.log", "dispatched.log"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			const id = durable.InstanceID("inst-over")
			// One byte over the longest line a 4096-limit writer accepts, and well
			// under the 64 KiB initial scanner buffer.
			line := strings.Repeat("a", 4096)
			instDir := filepath.Dir(durable.JournalPath(dir, id))
			if err := os.MkdirAll(instDir, 0o700); err != nil {
				t.Fatalf("MkdirAll instance dir: %v", err)
			}
			if err := os.WriteFile(filepath.Join(instDir, name), []byte(line+"\n"), 0o600); err != nil {
				t.Fatalf("writing %s: %v", name, err)
			}
			st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(4096))
			if err != nil {
				t.Fatalf("NewFileStore: %v", err)
			}
			if name == "dispatched.log" {
				if _, err = st.Dispatched(ctx, id); !errors.Is(err, bufio.ErrTooLong) {
					t.Fatalf("Dispatched = %v, want a too-long-line refusal", err)
				}
				return
			}
			if _, _, err = st.Load(ctx, id); !errors.Is(err, bufio.ErrTooLong) {
				t.Fatalf("Load = %v, want a too-long-line refusal", err)
			}
		})
	}
}

// TestFileStore_WithMaxLineBytes_ExactBoundaryBothSides proves the writer's and
// the reader's limits are the same byte count — the newline a written line
// carries is accounted for on both sides — at limits below the 64 KiB a
// bufio.Scanner starts buffering at (128, 4096) and above it (128 KiB): a Record
// whose JSON line is one byte under the limit appends and reads back from a
// reopened store, and the same Record one byte bigger is refused by Append and
// by a reader handed its line.
func TestFileStore_WithMaxLineBytes_ExactBoundaryBothSides(t *testing.T) {
	ctx := context.Background()
	for _, limit := range []int{128, 4096, 128 * 1024} {
		t.Run(fmt.Sprintf("limit%d", limit), func(t *testing.T) {
			// A Record's JSON line grows one byte per character of EventDataError's
			// message, so a message of n-len(baseLine) characters lands the line at
			// exactly n bytes.
			empty := ""
			baseLine, err := json.Marshal(durable.Record{Step: 0, EventDataError: &empty})
			if err != nil {
				t.Fatalf("marshaling the base record: %v", err)
			}
			recordOfLine := func(n int) durable.Record {
				msg := strings.Repeat("a", n-len(baseLine))
				return durable.Record{Step: 0, EventDataError: &msg}
			}
			under, over := recordOfLine(limit-1), recordOfLine(limit)
			underLine, err := json.Marshal(under)
			if err != nil || len(underLine) != limit-1 {
				t.Fatalf("the under record's line = (%d bytes, %v), want %d", len(underLine), err, limit-1)
			}
			overLine, err := json.Marshal(over)
			if err != nil || len(overLine) != limit {
				t.Fatalf("the over record's line = (%d bytes, %v), want %d", len(overLine), err, limit)
			}

			// The writer accepts the line one byte under the limit, and a reopened
			// store reads it back, newline included.
			dir := t.TempDir()
			st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(limit))
			if err != nil {
				t.Fatalf("NewFileStore: %v", err)
			}
			const id = durable.InstanceID("p-1")
			if _, err = st.Append(ctx, id, under); err != nil {
				t.Fatalf("Append one byte under the limit: %v", err)
			}
			reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(limit))
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			_, tail, lerr := reopened.Load(ctx, id)
			if lerr != nil || len(tail) != 1 {
				t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), lerr)
			}
			if tail[0].EventDataError == nil || *tail[0].EventDataError != *under.EventDataError {
				t.Fatal("the journal holds a different message than the one Append accepted")
			}

			// One byte over, the writer refuses, and so does a reader handed the
			// line: the newline would put it past the limit.
			atLimit := newFileStore(t, durable.WithMaxLineBytes(limit))
			if _, err = atLimit.Append(ctx, id, over); !errors.Is(err, durable.ErrRecordTooLarge) {
				t.Fatalf("Append at the limit = %v, want ErrRecordTooLarge", err)
			}
			rdir := t.TempDir()
			if err = os.MkdirAll(filepath.Dir(durable.JournalPath(rdir, id)), 0o700); err != nil {
				t.Fatalf("MkdirAll instance dir: %v", err)
			}
			if err = os.WriteFile(durable.JournalPath(rdir, id), append(overLine, '\n'), 0o600); err != nil {
				t.Fatalf("writing the at-limit line: %v", err)
			}
			handFed, err := durable.NewFileStore(rdir, durable.WithMaxLineBytes(limit))
			if err != nil {
				t.Fatalf("NewFileStore over the hand-fed journal: %v", err)
			}
			if _, _, err = handFed.Load(ctx, id); !errors.Is(err, bufio.ErrTooLong) {
				t.Fatalf("Load of the at-limit line = %v, want a too-long-line refusal", err)
			}
		})
	}
}

// TestFileStore_WithMaxLineBytes_RefusesOversizedLedgerLine proves the
// applied-ledger line is held to the limit too: an Append whose idempotency key
// makes a ledger line over the limit is refused with ErrRecordTooLarge before
// anything is written, so a lowered limit can't journal a key its own reader
// would then refuse on every reopen. The Record's journal line fits; only the
// ledger line is over.
func TestFileStore_WithMaxLineBytes_RefusesOversizedLedgerLine(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(4096))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const id = durable.InstanceID("inst-key")
	key := strings.Repeat("k", 4096)
	if _, err = st.Append(ctx, id, recOf(0, "a"), durable.WithIdempotencyKey(key)); !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Append with an over-limit ledger line = %v, want ErrRecordTooLarge", err)
	}
	// Nothing is half-written: the refusal landed before the instance directory
	// itself was created.
	if _, serr := os.Stat(filepath.Dir(durable.JournalPath(dir, id))); !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("instance dir after the refusal = %v, want absent", serr)
	}
	// The store stays usable for the instance, and a fitting Append journals and
	// reads back.
	if _, err = st.Append(ctx, id, recOf(0, "a")); err != nil {
		t.Fatalf("Append after the refusal: %v", err)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(4096))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if _, tail, lerr := reopened.Load(ctx, id); lerr != nil || len(tail) != 1 {
		t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), lerr)
	}
}

// TestFileStore_WithMaxLineBytes_LedgerLineBoundary proves the ledger line's own
// boundary is exact: a step's default ledger entry — key, seq and the 64-hex
// digest — lands the line at exactly the measured length, so a limit at it
// refuses even a tiny Record (its newline would put the line past the limit),
// and one more byte journals it and reads back.
func TestFileStore_WithMaxLineBytes_LedgerLineBoundary(t *testing.T) {
	ctx := context.Background()
	// Measure step 0's ledger line from a store that wrote it, so the boundary
	// below follows whatever the entry marshals to.
	pdir := t.TempDir()
	probe, err := durable.NewFileStore(pdir)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	const probeID = durable.InstanceID("inst-probe")
	if _, err = probe.Append(ctx, probeID, durable.Record{Step: 0}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	apath := filepath.Join(filepath.Dir(durable.JournalPath(pdir, probeID)), "applied.log")
	b, err := os.ReadFile(apath)
	if err != nil {
		t.Fatalf("reading the applied ledger: %v", err)
	}
	ledgerLine := len(strings.TrimSuffix(string(b), "\n"))

	atLimit := newFileStore(t, durable.WithMaxLineBytes(ledgerLine))
	const id = durable.InstanceID("inst-boundary")
	if _, err = atLimit.Append(ctx, id, durable.Record{Step: 0}); !errors.Is(err, durable.ErrRecordTooLarge) {
		t.Fatalf("Append with the ledger line at the limit = %v, want ErrRecordTooLarge", err)
	}
	dir := t.TempDir()
	st, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(ledgerLine+1))
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	if _, err = st.Append(ctx, id, durable.Record{Step: 0}); err != nil {
		t.Fatalf("Append with the ledger line one byte under: %v", err)
	}
	reopened, err := durable.NewFileStore(dir, durable.WithMaxLineBytes(ledgerLine+1))
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if _, tail, lerr := reopened.Load(ctx, id); lerr != nil || len(tail) != 1 {
		t.Fatalf("Load = (%d records, %v), want (1, nil)", len(tail), lerr)
	}
}
