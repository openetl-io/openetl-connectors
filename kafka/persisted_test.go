package kafka

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's states and splits.
func TestPersistedStates(t *testing.T) {
	connectortest.Persisted(t, state{Offsets: map[string]int64{"0": 5}, TopicID: "id", From: map[string]int64{"0": 2}},
		`{"offsets":{"0":5},"topicId":"id","from":{"0":2}}`)
	connectortest.Persisted(t, splitState{Offset: 5, TopicID: "id", Partitions: 3},
		`{"offset":5,"topicId":"id","partitions":3}`)
	if got := splitID(3); got != "p3" {
		t.Errorf("split %s", got)
	}
}

// The destination's committable, as a later version reads it back.
func TestPersistedCommittable(t *testing.T) {
	connectortest.Persisted(t, staged{Slot: 1, Generation: 3, Epoch: 7, Lane: 2, Partition: 4, Offset: 9},
		`{"slot":1,"generation":3,"epoch":7,"lane":2,"partition":4,"offset":9}`)
}
