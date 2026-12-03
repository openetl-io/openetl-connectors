package docstore

import (
	"encoding/json"
	"testing"

	"github.com/openetl-io/openetl/sdk/go/destination"
)

// A committable spells each write mode and dedupe by name, whatever the
// SDK numbers them, leaves no dedupe out, and doesn't read a name it
// doesn't know.
func TestModesBySpelling(t *testing.T) {
	type s struct {
		Mode   Mode   `json:"mode"`
		Dedupe Dedupe `json:"dedupe,omitempty"`
	}
	for v, want := range map[s]string{
		{Mode(destination.Append), Dedupe(destination.DedupeNone)}:      `{"mode":"append"}`,
		{Mode(destination.Overwrite), Dedupe(destination.DedupeTarget)}: `{"mode":"overwrite","dedupe":"target"}`,
		{Mode(destination.Merge), Dedupe(destination.DedupeEpoch)}:      `{"mode":"merge","dedupe":"epoch"}`,
	} {
		b, err := json.Marshal(v)
		if err != nil || string(b) != want {
			t.Errorf("%+v: %s, %v, want %s", v, b, err, want)
		}
		var back s
		if err := json.Unmarshal(b, &back); err != nil || back != v {
			t.Errorf("%s reads as %+v, %v", b, back, err)
		}
	}
	for _, b := range []string{`{"mode":2}`, `{"mode":"upsert"}`, `{"mode":"merge","dedupe":"all"}`} {
		var back s
		if err := json.Unmarshal([]byte(b), &back); err == nil {
			t.Errorf("%s reads as %+v", b, back)
		}
	}
	if _, err := json.Marshal(s{Mode: Mode(9)}); err == nil {
		t.Error("a mode without a name marshals")
	}
}
