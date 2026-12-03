package kinesis

import (
	"testing"
	"time"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's states.
func TestPersistedStates(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	sh := shardState{After: "9", From: at, Done: true, Since: at, Checked: true}
	connectortest.Persisted(t, sh,
		`{"after":"9","from":"2026-01-02T03:04:05.000006Z","done":true,"since":"2026-01-02T03:04:05.000006Z","checked":true}`)
	connectortest.Persisted(t, state{Shards: map[string]shardState{"shardId-0": sh}},
		`{"shards":{"shardId-0":{"after":"9","from":"2026-01-02T03:04:05.000006Z","done":true,"since":"2026-01-02T03:04:05.000006Z","checked":true}}}`)
}
