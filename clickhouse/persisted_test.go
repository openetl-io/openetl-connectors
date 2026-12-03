package clickhouse

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's state, and the destination's committable and its tables' labels.
func TestPersistedFormats(t *testing.T) {
	v := "5"
	connectortest.Persisted(t, sourceState{After: []string{"a"}, Done: true, Since: &v, Until: &v, keyRange: keyRange{Lo: &v, Hi: &v}},
		`{"after":["a"],"done":true,"since":"5","until":"5","lo":"5","hi":"5"}`)
	connectortest.Persisted(t, staged{Generation: 3, Epoch: 7, Streams: []stagedStream{{
		Name: "s", Table: "t", Staging: []string{"a"}, Rows: 9, Dedupe: true, DedupeEpoch: true, Mode: modeMerge, Key: []string{"id"}, HardDeletes: true,
		Read: "r", Ended: true, Last: []string{"l"}, Patch: []string{"p"}, Fills: map[string]string{"f": "g"},
	}}},
		`{"generation":3,"epoch":7,"streams":[{"name":"s","table":"t","staging":["a"],"rows":9,"dedupe":true,"dedupe_epoch":true,"mode":"merge","key":["id"],"hard_deletes":true,"read":"r","ended":true,"last":["l"],"patch":["p"],"fills":{"f":"g"}}]}`)
	connectortest.Persisted(t, label{Pipeline: "p", Generation: 3, Epoch: 7, Stream: "s"},
		`{"pipeline":"p","generation":3,"epoch":7,"stream":"s"}`)
}
