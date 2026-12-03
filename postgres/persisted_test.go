package postgres

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's states. TestPersistedFormats has the destination's.
func TestPersistedStates(t *testing.T) {
	v := "5"
	kr := keyRange{Lo: &v, Hi: &v}
	connectortest.Persisted(t, sourceState{After: []string{"a"}, Key: []string{"id"}, Done: true, Since: &v, Until: &v, keyRange: kr},
		`{"after":["a"],"key":["id"],"done":true,"since":"5","until":"5","lo":"5","hi":"5"}`)
	connectortest.Persisted(t, cdcState{Slot: "openetl_p", LSN: lsn(0x16_B374D848), Snapshot: &snapshotCursor{After: []string{"a"}, Ranges: []*snapshotRange{{keyRange: kr, After: []string{"b"}}}}},
		`{"slot":"openetl_p","lsn":"16/B374D848","snapshot":{"after":["a"],"ranges":[{"lo":"5","hi":"5","after":["b"]}]}}`)
}
