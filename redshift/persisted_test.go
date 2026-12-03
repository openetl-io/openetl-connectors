package redshift

import (
	"testing"

	"github.com/openetl-io/openetl-connectors/connectortest"
)

// What a version persists, a later one reads back as it was written: the
// labels of the destination's own tables. Its committable is sqlstage's.
func TestPersistedFormats(t *testing.T) {
	connectortest.Persisted(t, stagingLabel{Pipeline: "p", Generation: 3, Epoch: 7},
		`{"pipeline":"p","generation":3,"epoch":7}`)
	connectortest.Persisted(t, readLabel{Pipeline: "p", Stream: "s", Table: "t"},
		`{"pipeline":"p","stream":"s","table":"t"}`)
}
