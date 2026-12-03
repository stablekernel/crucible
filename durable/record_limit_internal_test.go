package durable

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

// TestRecordEnvelopeBytes_CoversTheWorstCase pins the envelope reserve against the
// JSON a Fire's Record wraps its event and payload in, now that the event counts at
// the base64 a Record holds a []byte field at: the fixed shape of a fired line
// measures 116 bytes (TestFileStore_StoreLimitBoundary_AtTheEdge asserts that on a
// real line), and the worst case — every structural field at its largest fixed
// rendering, a 19-digit step, both actor sets held (nil IDs render the wider
// "ids":null), an error payload's longer key — must stay under the reserve, so a
// Fire whose event and payload pass the pre-kernel check still journals. Entries
// and Effects are content, not envelope: they exist only after the kernel runs and
// stay checked at Append, as the reserve's own contract says.
func TestRecordEnvelopeBytes_CoversTheWorstCase(t *testing.T) {
	// A 3-byte event or payload field stores as EncodedLen(3)+2 = 6 bytes.
	const stored = 6
	worst := Record{
		Step:            math.MaxInt, // 19 digits, the widest a step renders
		Event:           []byte(`"x"`),
		EventData:       []byte(`"x"`),
		EndedActors:     &ActorSet{},
		UnstartedActors: &ActorSet{},
		Format:          journalFormat,
	}
	line, err := json.Marshal(worst)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if env := len(line) - 2*stored; env >= recordEnvelopeBytes {
		t.Fatalf("worst-case envelope = %d bytes (%s), over the %d-byte reserve",
			env, line, recordEnvelopeBytes)
	}
	// An error payload swaps EventData's key for the five-longer EventDataError,
	// with the message itself counted at its JSON form rather than base64.
	errWorst := worst
	errWorst.EventData = nil
	msg := strings.Repeat("m", 40) // JSON form: 42 bytes
	errWorst.EventDataError = &msg
	errLine, err := json.Marshal(errWorst)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if env := len(errLine) - stored - (len(msg) + 2); env >= recordEnvelopeBytes {
		t.Fatalf("worst-case error-payload envelope = %d bytes (%s), over the %d-byte reserve",
			env, errLine, recordEnvelopeBytes)
	}
}
