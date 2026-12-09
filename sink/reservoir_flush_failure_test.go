// SPDX-License-Identifier: Apache-2.0

package sink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
)

// failingBatchOutlet is a BatchOutlet whose SinkBatch fails with err while err
// is set, recording every batch it was handed.
type failingBatchOutlet struct {
	mu      sync.Mutex
	err     error
	batches [][]any
}

func (o *failingBatchOutlet) Sink(ctx context.Context, p any) error {
	return o.SinkBatch(ctx, []any{p})
}

func (o *failingBatchOutlet) SinkBatch(_ context.Context, batch []any) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.batches = append(o.batches, batch)
	return o.err
}

// logRecords decodes the JSON lines a slog.JSONHandler wrote to buf.
func logRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		rec := map[string]any{}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q is not JSON: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

// TestReservoirTickFailureIsLoggedAndCounted pins #217: an interval flush
// takes the batch out of the buffer before dispatching it, so a failed
// dispatch used to lose the batch with no trace. The failure now reaches the
// logger at ERROR, with the batch size and the error, and every lost record is
// counted on sink.flush_failed.
func TestReservoirTickFailureIsLoggedAndCounted(t *testing.T) {
	t.Parallel()

	boom := errors.New("audit store unavailable")
	out := &failingBatchOutlet{err: boom}
	meter := newFakeMeter()
	var logs bytes.Buffer
	r := Reservoir(out,
		WithBatchSize(0), WithBatchInterval(0),
		WithReservoirMeter(meter),
		WithReservoirLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
	).(*reservoir)

	ctx := context.Background()
	for _, p := range []string{"a", "b", "c"} {
		if err := r.Sink(ctx, p); err != nil {
			t.Fatalf("Sink(%q) error = %v, want buffered", p, err)
		}
	}
	r.tick(ctx)

	if len(out.batches) != 1 || len(out.batches[0]) != 3 {
		t.Fatalf("inner received %v, want one batch of 3", out.batches)
	}
	if got := meter.counterValue("sink.flush_failed"); got != 3 {
		t.Errorf("sink.flush_failed = %d, want 3 (the whole failed batch)", got)
	}
	recs := logRecords(t, &logs)
	if len(recs) != 1 {
		t.Fatalf("logged %d records, want 1: %s", len(recs), logs.String())
	}
	rec := recs[0]
	if rec["level"] != "ERROR" {
		t.Errorf("level = %v, want ERROR", rec["level"])
	}
	if rec["msg"] != "sink: reservoir interval flush failed" {
		t.Errorf("msg = %v", rec["msg"])
	}
	if rec["failed"] != float64(3) {
		t.Errorf("failed = %v, want 3", rec["failed"])
	}
	if rec["batch_size"] != float64(3) {
		t.Errorf("batch_size = %v, want 3", rec["batch_size"])
	}
	if rec["error"] != boom.Error() {
		t.Errorf("error = %v, want %q", rec["error"], boom.Error())
	}
}

// TestReservoirFlushFailedCountsEveryPath checks sink.flush_failed counts the
// failed records of every dispatch path, and that a failure the caller
// receives as an error is not also logged.
func TestReservoirFlushFailedCountsEveryPath(t *testing.T) {
	t.Parallel()

	boom := errors.New("down")
	ctx := context.Background()

	cases := []struct {
		name  string
		drive func(r *reservoir) error
		want  int64
		// logged is whether the failure reaches the logger: only an interval
		// flush, which has no caller, is logged.
		logged bool
	}{
		{
			name: "interval tick",
			drive: func(r *reservoir) error {
				_ = r.Sink(ctx, "a")
				_ = r.Sink(ctx, "b")
				r.tick(ctx)
				return nil // tick has no caller; the log carries the error
			},
			want:   2,
			logged: true,
		},
		{
			name: "Flush",
			drive: func(r *reservoir) error {
				_ = r.Sink(ctx, "a")
				_ = r.Sink(ctx, "b")
				return r.Flush(ctx)
			},
			want: 2,
		},
		{
			name: "size-triggered Sink",
			drive: func(r *reservoir) error {
				r.size = 2
				_ = r.Sink(ctx, "a")
				return r.Sink(ctx, "b")
			},
			want: 2,
		},
		{
			name: "Shutdown drain",
			drive: func(r *reservoir) error {
				_ = r.Sink(ctx, "a")
				return r.Shutdown(ctx)
			},
			want: 1,
		},
		{
			name: "Sink after Shutdown",
			drive: func(r *reservoir) error {
				_ = r.Shutdown(ctx)
				return r.Sink(ctx, "late")
			},
			want: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			meter := newFakeMeter()
			var logs bytes.Buffer
			r := Reservoir(&failingBatchOutlet{err: boom},
				WithBatchSize(0), WithBatchInterval(0),
				WithReservoirMeter(meter),
				WithReservoirLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
			).(*reservoir)

			err := tc.drive(r)
			if !tc.logged && !errors.Is(err, boom) {
				t.Fatalf("error = %v, want %v returned to the caller", err, boom)
			}
			if got := meter.counterValue("sink.flush_failed"); got != tc.want {
				t.Errorf("sink.flush_failed = %d, want %d", got, tc.want)
			}
			if logged := logs.Len() > 0; logged != tc.logged {
				t.Errorf("logged = %v, want %v: %s", logged, tc.logged, logs.String())
			}
		})
	}
}

// TestReservoirFlushFailedCountsOnlyFailedPayloads checks the per-payload
// path counts each payload inner refused, not the whole batch, since the
// rest were delivered.
func TestReservoirFlushFailedCountsOnlyFailedPayloads(t *testing.T) {
	t.Parallel()

	out := &erroringOutlet{errs: []error{errors.New("first failed")}}
	meter := newFakeMeter()
	r := Reservoir(out, WithBatchSize(0), WithBatchInterval(0), WithReservoirMeter(meter)).(*reservoir)

	ctx := context.Background()
	_ = r.Sink(ctx, "a")
	_ = r.Sink(ctx, "b")
	_ = r.Sink(ctx, "c")
	if err := r.Flush(ctx); err == nil {
		t.Fatal("Flush() = nil, want the first payload's error")
	}
	if got := meter.counterValue("sink.flush_failed"); got != 1 {
		t.Errorf("sink.flush_failed = %d, want 1 (two of three payloads were delivered)", got)
	}
}

// TestReservoirUnregisteredIsASkipNotAFailure checks a payload inner skips
// with ErrUnregistered, as an Emitter does for a type with no transformer, is
// neither counted on sink.flush_failed nor logged, matching the Manifold,
// while a real failure in the same batch still is. The caller still receives
// the skip in the returned error, as before.
func TestReservoirUnregisteredIsASkipNotAFailure(t *testing.T) {
	t.Parallel()

	boom := errors.New("down")
	out := &erroringOutlet{errs: []error{ErrUnregistered, ErrUnregistered, boom}}
	meter := newFakeMeter()
	var logs bytes.Buffer
	r := Reservoir(out,
		WithBatchSize(0), WithBatchInterval(0),
		WithReservoirMeter(meter),
		WithReservoirLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
	).(*reservoir)

	ctx := context.Background()
	_ = r.Sink(ctx, "a")
	_ = r.Sink(ctx, "b")
	r.tick(ctx) // both skipped
	if got := meter.counterValue("sink.flush_failed"); got != 0 {
		t.Errorf("after skips only: sink.flush_failed = %d, want 0", got)
	}
	if logs.Len() != 0 {
		t.Errorf("after skips only: logged %s, want nothing", logs.String())
	}

	_ = r.Sink(ctx, "c")
	_ = r.Sink(ctx, "d")
	r.tick(ctx) // "c" fails, "d" is delivered
	if got := meter.counterValue("sink.flush_failed"); got != 1 {
		t.Errorf("sink.flush_failed = %d, want 1", got)
	}
	recs := logRecords(t, &logs)
	if len(recs) != 1 || recs[0]["failed"] != float64(1) || recs[0]["error"] != boom.Error() {
		t.Errorf("logged %v, want one record with failed=1 and error %q", recs, boom.Error())
	}

	skip := &erroringOutlet{errs: []error{ErrUnregistered}}
	r2 := Reservoir(skip, WithBatchSize(0), WithBatchInterval(0)).(*reservoir)
	_ = r2.Sink(ctx, "e")
	if err := r2.Flush(ctx); !errors.Is(err, ErrUnregistered) {
		t.Errorf("Flush() = %v, want ErrUnregistered returned as before", err)
	}
}

// TestReservoirSuccessfulFlushRecordsNoFailure checks a successful flush on
// every path leaves sink.flush_failed at zero and logs nothing.
func TestReservoirSuccessfulFlushRecordsNoFailure(t *testing.T) {
	t.Parallel()

	meter := newFakeMeter()
	var logs bytes.Buffer
	r := Reservoir(&failingBatchOutlet{},
		WithBatchSize(2), WithBatchInterval(0),
		WithReservoirMeter(meter),
		WithReservoirLogger(slog.New(slog.NewJSONHandler(&logs, nil))),
	).(*reservoir)

	ctx := context.Background()
	_ = r.Sink(ctx, "a")
	_ = r.Sink(ctx, "b") // size-triggered
	_ = r.Sink(ctx, "c")
	r.tick(ctx)
	_ = r.Sink(ctx, "d")
	if err := r.Flush(ctx); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}
	if err := r.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() error = %v", err)
	}

	if got := meter.counterValue("sink.flush_failed"); got != 0 {
		t.Errorf("sink.flush_failed = %d, want 0", got)
	}
	if logs.Len() != 0 {
		t.Errorf("logged on success: %s", logs.String())
	}
}

// TestWithReservoirLoggerIgnoresNil keeps the default discarding logger when
// given nil, so a failed interval flush cannot panic on a nil logger.
func TestWithReservoirLoggerIgnoresNil(t *testing.T) {
	t.Parallel()

	r := Reservoir(&failingBatchOutlet{err: errors.New("down")},
		WithBatchSize(0), WithBatchInterval(0), WithReservoirLogger(nil),
	).(*reservoir)
	_ = r.Sink(context.Background(), "a")
	r.tick(context.Background()) // must not panic
}
