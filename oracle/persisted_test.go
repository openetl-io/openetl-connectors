package oracle

import (
	"testing"
	"time"

	"github.com/openetl-io/openetl-connectors/connectortest"
	"github.com/openetl-io/openetl/sdk/go/destination"
)

// What a version persists, a later one reads back as it was written: the
// source's states. The destination's committable is sqlstage's.
func TestPersistedFormats(t *testing.T) {
	v, at := "5", time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	connectortest.Persisted(t, sourceState{After: []string{"a"}, Key: []string{"ID"}, Done: true, Since: &v, Until: &v, keyRange: keyRange{Lo: &v, Hi: &v}},
		`{"after":["a"],"key":["ID"],"done":true,"since":"5","until":"5","lo":"5","hi":"5"}`)
	connectortest.Persisted(t, cdcState{SCN: 9, From: 8, Snapshot: &snapshotCursor{After: []string{"a"}}, DB: "1:2", At: &at, Start: 7, StartFrom: 6},
		`{"scn":9,"from":8,"snapshot":{"after":["a"]},"db":"1:2","at":"2026-01-02T03:04:05.000006Z","start":7,"startFrom":6}`)
}

// The destination's own tables are named as earlier versions named them,
// and cleanup reads a staging table's generation, and a read table's
// stream, back from its name, and nothing from another's.
func TestPersistedNames(t *testing.T) {
	const staging, read = "_openetl_stage_148de9c5a7a44d19_3_3c5152e26057eae0168ac6b4", "_openetl_read_148de9c5a7a44d19_043a718774c572bd_40510175845988f1"
	if got := stagingName("p", "s", destination.Epoch{Generation: 3, N: 7}, 2); got != staging {
		t.Errorf("staging %s, want %s", got, staging)
	}
	if got := readName("p", "s", time.UnixMicro(1000)); got != read {
		t.Errorf("read %s, want %s", got, read)
	}
	for _, name := range []string{staging, staging + "_2", staging + "_12"} {
		if g, ok := stagedGeneration("p", name); !ok || g != 3 {
			t.Errorf("%s is of generation %d, %v", name, g, ok)
		}
	}
	for _, name := range []string{read, staging + "_x", staging + "_1", staging + "_2_3", "_openetl_stage_148de9c5a7a44d19_x_3c5152e26057eae0168ac6b4", stagingName("q", "s", destination.Epoch{Generation: 3}, 0)} {
		if _, ok := stagedGeneration("p", name); ok {
			t.Errorf("%s reads as p's staging", name)
		}
	}
	if s, ok := readStream("p", read); !ok || s != "043a718774c572bd" {
		t.Errorf("%s is of stream %s, %v", read, s, ok)
	}
	for _, name := range []string{staging, read + "_2", readName("q", "s", time.UnixMicro(1000))} {
		if _, ok := readStream("p", name); ok {
			t.Errorf("%s reads as p's read", name)
		}
	}
}
