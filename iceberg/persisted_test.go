package iceberg

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// committable.
func TestPersistedFormats(t *testing.T) {
	connectortest.Persisted(t, staged{Generation: 3, Epoch: 7, Namespace: []string{"db"}, Streams: []stagedStream{{
		Name: "s", Table: "t", Files: []string{"f"}, Mode: modeMerge, Read: 1000, Manifests: []manifestRef{{ID: "m", Files: 2}}, Ended: true,
		Key: []string{"id"}, HardDeletes: true, Last: []string{"l"}, Patches: []string{"p"}, Fills: map[string]string{"f": "g"}, Dedupe: dedupeEpoch,
	}}},
		`{"generation":3,"epoch":7,"namespace":["db"],"streams":[{"name":"s","table":"t","files":["f"],"mode":"merge","read":1000,"manifests":[{"id":"m","files":2}],"ended":true,"key":["id"],"hard_deletes":true,"last":["l"],"patches":["p"],"fills":{"f":"g"},"dedupe":"epoch"}]}`)
}
