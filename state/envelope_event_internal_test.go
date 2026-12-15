package state

import (
	"encoding/json"
	"testing"
)

type outcomeInt int

type outcomeName string

type outcomeFlag bool

type outcomeComposite struct{ Kind string }

// TestEnvelopeEvent pins which type-erased values envelopeEvent decodes
// into the event type, and which it refuses.
func TestEnvelopeEvent(t *testing.T) {
	t.Run("int enum", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			v      any
			want   outcomeInt
			wantOK bool
		}{
			{"already E", outcomeInt(2), 2, true},
			{"decoded number", float64(2), 2, true},
			{"json.Number", json.Number("2"), 2, true},
			{"largest unambiguous integer", float64(1<<53 - 1), 1<<53 - 1, true},
			{"2^53, which 2^53+1 rounds to", float64(1 << 53), 0, false},
			{"beyond 2^53", float64(1<<53) * 2, 0, false},
			{"negative beyond 2^53", -float64(1<<53) * 2, 0, false},
			{"fraction", 1.5, 0, false},
			{"string", "2", 0, false},
			{"another int type", int64(2), 0, false},
			{"nil", nil, 0, false},
			{"map", map[string]any{"x": 1.0}, 0, false},
		} {
			got, ok := envelopeEvent[outcomeInt](tc.v)
			if ok != tc.wantOK || got != tc.want {
				t.Errorf("%s: envelopeEvent(%#v) = (%v, %v), want (%v, %v)", tc.name, tc.v, got, ok, tc.want, tc.wantOK)
			}
		}
	})
	t.Run("named string", func(t *testing.T) {
		if got, ok := envelopeEvent[outcomeName]("done"); !ok || got != "done" {
			t.Errorf("plain string = (%q, %v), want (done, true)", got, ok)
		}
		if _, ok := envelopeEvent[outcomeName](float64(1)); ok {
			t.Error("a number must not decode into a string event")
		}
	})
	t.Run("named bool", func(t *testing.T) {
		if got, ok := envelopeEvent[outcomeFlag](true); !ok || !bool(got) {
			t.Errorf("plain bool = (%v, %v), want (true, true)", got, ok)
		}
	})
	t.Run("composite is never re-decoded", func(t *testing.T) {
		for _, v := range []any{
			map[string]any{"Kind": "done"},
			map[string]any{"foo": 1.0},
			map[string]any{"Kind": ""},
		} {
			if got, ok := envelopeEvent[outcomeComposite](v); ok {
				t.Errorf("envelopeEvent(%#v) = (%v, true), want refused", v, got)
			}
		}
		if got, ok := envelopeEvent[outcomeComposite](outcomeComposite{Kind: "done"}); !ok || got.Kind != "done" {
			t.Errorf("already E = (%v, %v), want routed", got, ok)
		}
	})
}
