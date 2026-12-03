package sqlserver

import (
	"testing"
	"time"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's states. The destination's committable is sqlstage's.
func TestPersistedStates(t *testing.T) {
	v, at := "5", time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	connectortest.Persisted(t, sourceState{After: []string{"a"}, Key: []string{"id"}, Done: true, Since: &v, Until: &v, keyRange: keyRange{Lo: &v, Hi: &v}},
		`{"after":["a"],"key":["id"],"done":true,"since":"5","until":"5","lo":"5","hi":"5"}`)
	connectortest.Persisted(t, cdcState{
		Method: "change_tracking", Position: "9", At: &at, Snapshot: &snapshotCursor{After: []string{"a"}},
		Poll: &trackingPoll{To: "10", At: &at, After: []string{"b"}}, Origin: "8",
	},
		`{"method":"change_tracking","position":"9","at":"2026-01-02T03:04:05.000006Z","snapshot":{"after":["a"]},"poll":{"to":"10","at":"2026-01-02T03:04:05.000006Z","after":["b"]},"origin":"8"}`)
}
