package docstore

import (
	"fmt"

	"github.com/openetl-io/openetl/sdk/go/destination"
)

// Mode is a stream's write mode as a committable spells it: "append",
// "overwrite" or "merge", whatever numbers the SDK gives its modes. One
// spelled otherwise doesn't read.
type Mode destination.WriteMode

var modeNames = map[destination.WriteMode]string{
	destination.Append:    "append",
	destination.Overwrite: "overwrite",
	destination.Merge:     "merge",
}

func (m Mode) MarshalText() ([]byte, error) {
	if n, ok := modeNames[destination.WriteMode(m)]; ok {
		return []byte(n), nil
	}
	return nil, fmt.Errorf("write mode %d has no name", m)
}

func (m *Mode) UnmarshalText(b []byte) error {
	for k, n := range modeNames {
		if n == string(b) {
			*m = Mode(k)
			return nil
		}
	}
	return fmt.Errorf("write mode %q isn't append, overwrite or merge", b)
}

// Dedupe is which rows a stream's apply skips by _openetl_id, as a
// committable spells it: "target" or "epoch", and none as the zero, which
// a committable leaves out. One spelled otherwise doesn't read.
type Dedupe destination.Dedupe

var dedupeNames = map[destination.Dedupe]string{
	destination.DedupeNone:   "none",
	destination.DedupeTarget: "target",
	destination.DedupeEpoch:  "epoch",
}

func (d Dedupe) MarshalText() ([]byte, error) {
	if n, ok := dedupeNames[destination.Dedupe(d)]; ok {
		return []byte(n), nil
	}
	return nil, fmt.Errorf("dedupe %d has no name", d)
}

func (d *Dedupe) UnmarshalText(b []byte) error {
	for k, n := range dedupeNames {
		if n == string(b) {
			*d = Dedupe(k)
			return nil
		}
	}
	return fmt.Errorf("dedupe %q isn't none, target or epoch", b)
}
