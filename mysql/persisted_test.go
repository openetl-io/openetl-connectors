package mysql

import (
	"testing"
	"time"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's states. The destination's committable is sqlstage's.
func TestPersistedStates(t *testing.T) {
	v, at := "5", time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	kr := keyRange{Lo: &v, Hi: &v}
	connectortest.Persisted(t, sourceState{After: []string{"a"}, Key: []string{"id"}, Collations: []string{"utf8mb4_bin"}, Done: true, Since: &v, Until: &v, keyRange: kr},
		`{"after":["a"],"key":["id"],"collations":["utf8mb4_bin"],"done":true,"since":"5","until":"5","lo":"5","hi":"5"}`)
	connectortest.Persisted(t, cdcState{
		Server: "uuid", binlogPos: binlogPos{File: "binlog.000002", Pos: 4}, GTID: "uuid:1-5", Epoch: 1, At: &at,
		Snapshot: &snapshotCursor{After: []string{"a"}, Ranges: []*snapshotRange{{keyRange: kr, After: []string{"b"}}}},
		Start:    &binlogPos{File: "binlog.000001", Pos: 9}, StartGTID: "uuid:1-2", XA: []string{"x"},
	},
		`{"server":"uuid","file":"binlog.000002","pos":4,"gtid":"uuid:1-5","epoch":1,"at":"2026-01-02T03:04:05.000006Z","snapshot":{"after":["a"],"ranges":[{"lo":"5","hi":"5","after":["b"]}]},"start":{"file":"binlog.000001","pos":9},"startGtid":"uuid:1-2","xa":["x"]}`)
}
