package connectortest

import (
	"slices"
	"testing"
	"time"
)

type inner struct {
	A string `json:"a"`
}

type embedded struct {
	E int `json:"e"`
}

type persisted struct {
	N     int              `json:"n"`
	P     *inner           `json:"p,omitempty"`
	L     []inner          `json:"l"`
	M     map[string]inner `json:"m"`
	At    time.Time        `json:"at"`
	Skip  []string         `json:"-"`
	local int
	embedded
}

// A value set in full whose every field has a tag passes; one with a field
// unset, deep or not, or a field without a tag, doesn't.
func TestPersisted(t *testing.T) {
	full := persisted{N: 1, P: &inner{"x"}, L: []inner{{"y"}}, M: map[string]inner{"k": {"z"}}, At: time.Unix(1, 0).UTC(), local: 3, embedded: embedded{E: 2}}
	Persisted(t, full, `{"n":1,"p":{"a":"x"},"l":[{"a":"y"}],"m":{"k":{"a":"z"}},"at":"1970-01-01T00:00:01Z","e":2}`)

	deep := full
	deep.M = map[string]inner{"k": {}}
	shallow := full
	shallow.embedded = embedded{}
	for _, c := range []struct {
		v    any
		want []string
	}{
		{deep, []string{"connectortest.persisted.M[k] is unset: the test of a persisted value sets every field"}},
		{shallow, []string{"connectortest.persisted is unset: the test of a persisted value sets every field"}},
		{struct{ A int }{1}, []string{"struct { A int }.A has no json tag naming it"}},
	} {
		if got := unsetFields(c.v); !slices.Equal(got, c.want) {
			t.Errorf("%+v: %q, want %q", c.v, got, c.want)
		}
	}
}
