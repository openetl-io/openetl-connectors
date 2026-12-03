package objstore

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// source's state, every field of it set.
func TestPersistedState(t *testing.T) {
	connectortest.Persisted(t, readState{
		Floor: 1, Read: map[string]int64{"k": 2}, Versions: map[string]string{"k": "v"}, Last: "l",
		At: &filePos{Key: "k", Modified: 1, Size: 2, Version: "v", RowGroup: 3, Offset: 4, Records: 5}, Range: &hashRange{Lo: 1, Hi: 2},
		Gave: []cut{{Keep: hashRange{Lo: 1, Hi: 2}, Give: hashRange{Lo: 3, Hi: 4}, Key: "k", Modified: 5}},
	},
		`{"floor":1,"read":{"k":2},"versions":{"k":"v"},"last":"l","at":{"key":"k","modified":1,"size":2,"version":"v","rowGroup":3,"offset":4,"records":5},"range":{"lo":1,"hi":2},"gave":[{"keep":{"lo":1,"hi":2},"give":{"lo":3,"hi":4},"key":"k","modified":5}]}`)
}
