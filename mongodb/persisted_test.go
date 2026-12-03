package mongodb

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/openetl-io/openetl-connectors/connectortest"
	"github.com/openetl-io/openetl-connectors/docstore"
	"github.com/openetl-io/openetl/sdk/go/destination"
)

// What a version persists, a later one reads back as it was written: the
// committable and the sources' states.
func TestPersistedFormats(t *testing.T) {
	connectortest.Persisted(t, staged{Generation: 3, N: 7, Lane: 2, Streams: []stagedStream{{
		Name: "s", Target: "t", Staging: "_openetl_stage_148de9c5a7a4_3_7_2_043a718774c5", Mode: docstore.Mode(destination.Merge), Key: []string{"id"},
		Dedupe: docstore.Dedupe(destination.DedupeEpoch), Hard: true, Rows: 9, Read: "_openetl_read_c6728888e081_405101758459", Ended: true,
	}}}, `{"generation":3,"n":7,"lane":2,"streams":[{"name":"s","target":"t","staging":"_openetl_stage_148de9c5a7a4_3_7_2_043a718774c5","mode":"merge","key":["id"],"dedupe":"epoch","hard":true,"rows":9,"read":"_openetl_read_c6728888e081_405101758459","ended":true}]}`)

	id := &value{raw(t, int32(5))}
	tok := &value{raw(t, bson.D{{Key: "_data", Value: "826A1B2C3D"}})}
	connectortest.Persisted(t, readState{Lo: id, Hi: id, After: id, Since: id, Max: id},
		`{"lo":{"$numberInt":"5"},"hi":{"$numberInt":"5"},"after":{"$numberInt":"5"},"since":{"$numberInt":"5"},"max":{"$numberInt":"5"}}`)
	connectortest.Persisted(t, cdcState{Time: stateTime{T: 1700000000, I: 3}, Token: tok, Place: 2, Snapshot: &snapshotState{After: id}},
		`{"time":{"t":1700000000,"i":3},"token":{"_data":"826A1B2C3D"},"place":2,"snapshot":{"after":{"$numberInt":"5"}}}`)
}

// The destination's own collections are named as earlier versions named
// them, and cleanup reads a staging collection's epoch and lane back from
// its name, and nothing from another's.
func TestPersistedNames(t *testing.T) {
	e := destination.Epoch{Generation: 3, N: 7}
	const staging, read = "_openetl_stage_148de9c5a7a4_3_7_2_043a718774c5", "_openetl_read_c6728888e081_405101758459"
	if got := stagingName("p", "s", e, 2); got != staging {
		t.Errorf("staging %s, want %s", got, staging)
	}
	if got := readName("p", "s", time.UnixMicro(1000)); got != read {
		t.Errorf("read %s, want %s", got, read)
	}
	if got, lane, ok := stagingOf("p", staging); !ok || got != e || lane != 2 {
		t.Errorf("%s is of %v, lane %d, %v", staging, got, lane, ok)
	}
	for _, name := range []string{
		read, stagingName("q", "s", e, 2), "_openetl_stage_148de9c5a7a4_3_7_2", "_openetl_stage_148de9c5a7a4_3_x_2_043a718774c5",
		"_openetl_stage_148de9c5a7a4_3_7_2_043a718774c5_x", "_openetl_stage_148de9c5a7a4_3_7_2_043a",
	} {
		if _, _, ok := stagingOf("p", name); ok {
			t.Errorf("%s reads as p's staging", name)
		}
	}
}
