package sqlstage

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// committable of the SQL destinations that share it, and their tables'
// labels.
func TestPersistedFormats(t *testing.T) {
	connectortest.Persisted(t, Staged{Generation: 3, Epoch: 7, Streams: []Stream{{
		Name: "s", Table: "t", Staging: "a", Wider: []string{"b"}, Dedupe: true, DedupeEpoch: true, Rows: 9, Mode: ModeMerge, Key: []string{"id"},
		HardDeletes: true, Read: "r", Ended: true, Last: []string{"l"}, Patch: "p", Fills: map[string]string{"f": "g"}, WiderPatches: []string{"q"},
	}}},
		`{"generation":3,"epoch":7,"streams":[{"name":"s","table":"t","staging":"a","wider":["b"],"dedupe":true,"dedupe_epoch":true,"rows":9,"mode":"merge","key":["id"],"hard_deletes":true,"read":"r","ended":true,"last":["l"],"patch":"p","fills":{"f":"g"},"wider_patches":["q"]}]}`)
	connectortest.Persisted(t, StagingLabel{Pipeline: "p", Generation: 3, Epoch: 7},
		`{"pipeline":"p","generation":3,"epoch":7}`)
	connectortest.Persisted(t, ReadLabel{Pipeline: "p", Stream: "s", Table: "t"},
		`{"pipeline":"p","stream":"s","table":"t"}`)
}
