package dynamodb

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/openetl-io/openetl-connectors/connectortest"
	"github.com/openetl-io/openetl-connectors/docstore"
	"github.com/openetl-io/openetl/sdk/go/destination"
)

const (
	stagedP5 = "stage#148de9c5a7a4#3#7#2#043a718774c5#5"
	readP    = "read#148de9c5a7a4#043a718774c5#1000"
)

// What a version persists, a later one reads back as it was written: the
// committable, the markers and the sources' states.
func TestPersistedFormats(t *testing.T) {
	connectortest.Persisted(t, staged{Generation: 3, N: 7, Lane: 2, Streams: []stagedStream{{
		Name: "s", Target: "t", Mode: docstore.Mode(destination.Overwrite), Key: []string{"id"}, Dedupe: docstore.Dedupe(destination.DedupeTarget),
		Hard: true, Rows: 9, Buckets: 16, Parts: map[int]string{5: stagedP5}, Read: readP, Ended: true,
	}}}, `{"generation":3,"n":7,"lane":2,"streams":[{"name":"s","target":"t","mode":"overwrite","key":["id"],"dedupe":"target","hard":true,"rows":9,"buckets":16,`+
		`"parts":{"5":"stage#148de9c5a7a4#3#7#2#043a718774c5#5"},"read":"read#148de9c5a7a4#043a718774c5#1000","ended":true}]}`)

	m := marker{Stream: "s", Generation: 3, N: 7, Swap: readP, Target: "t", Key: []string{"id"}, Hard: true, Buckets: 16}
	attr := markerAttribute(m)
	if got, want := string(appendJSON(nil, attr, true)), `{"M":{"b":{"N":"16"},"g":{"N":"3"},"h":{"BOOL":true},"k":{"L":[{"S":"id"}]},"n":{"N":"7"},"swap":{"S":"read#148de9c5a7a4#043a718774c5#1000"},"t":{"S":"t"}}}`; got != want {
		t.Errorf("marker %s, want %s", got, want)
	}
	if back := markerOf("s", attr.(*types.AttributeValueMemberM).Value); !reflect.DeepEqual(back, m) {
		t.Errorf("marker reads back as %+v", back)
	}

	v := &value{num("5")}
	seg := segState{After: item{"id": {str("a")}}, Floor: v, Last: v, Max: v, Done: true}
	connectortest.Persisted(t, seg, `{"after":{"id":{"S":"a"}},"floor":{"N":"5"},"last":{"N":"5"},"max":{"N":"5"},"done":true}`)
	at := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC)
	connectortest.Persisted(t, cdcState{Stream: "arn", G: 4, Skip: at, Snapshot: []segState{seg}, Shards: map[string]shardState{"sh": {After: "9", Done: true, Since: at, Checked: true}}},
		`{"stream":"arn","g":4,"skip":"2026-01-02T03:04:05.000006Z","snapshot":[{"after":{"id":{"S":"a"}},"floor":{"N":"5"},"last":{"N":"5"},"max":{"N":"5"},"done":true}],`+
			`"shards":{"sh":{"after":"9","done":true,"since":"2026-01-02T03:04:05.000006Z","checked":true}}}`)
}

// The control table's partitions are named as earlier versions named
// them, and cleanup reads a staged partition's epoch, lane and bucket, and
// a read's stream and bucket, back from its name, and nothing from
// another's.
func TestPersistedNames(t *testing.T) {
	e := destination.Epoch{Generation: 3, N: 7}
	if got := stagePart("p", "s", e, 2, 5); got != stagedP5 {
		t.Errorf("staged partition %s, want %s", got, stagedP5)
	}
	if got := readName("p", "s", time.UnixMicro(1000)); got != readP {
		t.Errorf("read %s, want %s", got, readP)
	}
	if got := stringOf(fenceKey("p")["p"]); got != "fence#p" {
		t.Errorf("fence %s", got)
	}
	if got, lane, b, ok := stagedOf("p", stagedP5); !ok || got != e || lane != 2 || b != 5 {
		t.Errorf("%s is of %v, lane %d, bucket %d, %v", stagedP5, got, lane, b, ok)
	}
	part := readPart(readP, 11)
	if part != readP+"#11" || readTag(readP) != "1000" {
		t.Errorf("read partition %s, tag %s", part, readTag(readP))
	}
	if sh, read, b, ok := readOf("p", part); !ok || sh != hash("s") || read != readP || b != 11 {
		t.Errorf("%s is of %s, %s, bucket %d, %v", part, sh, read, b, ok)
	}
	for _, p := range []string{part, stagePart("q", "s", e, 2, 5), strings.TrimSuffix(stagedP5, "#5"), strings.Replace(stagedP5, "#7#", "#x#", 1), stagedP5 + "#1"} {
		if _, _, _, ok := stagedOf("p", p); ok {
			t.Errorf("%s reads as p's staged rows", p)
		}
	}
	for _, p := range []string{readP, stagedP5, readPart(readName("q", "s", time.UnixMicro(1000)), 1), part + "#1", strings.Replace(part, "#1000#", "#x#", 1)} {
		if _, _, _, ok := readOf("p", p); ok {
			t.Errorf("%s reads as a partition of p's reads", p)
		}
	}
}

// A key's numbers are one key however they're spelled, 1.0 as 1, in a key
// of more than two columns, as DynamoDB has them in one of one or two, and
// in one bucket either way.
func TestKeysSpellNumbersAlike(t *testing.T) {
	wide := destination.Stream{Name: "s", Mode: destination.Merge, PrimaryKey: []string{"a", "b", "c"}}
	narrow := destination.Stream{Name: "s", Mode: destination.Merge, PrimaryKey: []string{"a"}}
	for _, c := range []struct {
		cfg  destination.Stream
		keys []keyAttr
		want string
	}{
		{wide, []keyAttr{{keyColumn, types.ScalarAttributeTypeS}}, `{"_openetl_key":{"S":"{\"L\":[{\"N\":\"1\"},{\"S\":\"x\"},{\"N\":\"2.5\"}]}"}}`},
		{narrow, []keyAttr{{"a", types.ScalarAttributeTypeN}}, `{"a":{"N":"1"}}`},
		{narrow, []keyAttr{{"a", types.ScalarAttributeTypeS}}, `{"a":{"S":"1"}}`},
	} {
		var buckets []int
		for _, spelled := range [][2]string{{"1", "2.5"}, {"1.0", "2.50"}, {"1e0", "25e-1"}} {
			key, err := rowKey(c.cfg, c.keys, map[string]types.AttributeValue{"a": num(spelled[0]), "b": str("x"), "c": num(spelled[1])})
			if err != nil {
				t.Fatal(err)
			}
			if got := string(appendMap(nil, key, true)); got != c.want {
				t.Errorf("key of %v: %s, want %s", spelled, got, c.want)
			}
			buckets = append(buckets, bucketOf(key))
		}
		if buckets[0] != buckets[1] || buckets[1] != buckets[2] {
			t.Errorf("one key's spellings in buckets %v", buckets)
		}
	}
}

// Recover drops the markers of epochs before the one it settled, but those
// with a swap still to do, and leaves the settled epoch's.
func TestRecoverTrimsMarkers(t *testing.T) {
	db := newMemDB(map[string][]string{controlTable: {"p", "n"}})
	w := memWriter(t, db)
	swap := marker{Stream: "swapping", Generation: 1, N: 1, Swap: readP, Target: "absent", Buckets: 16}
	if err := w.SetMarkers(t.Context(), []marker{{Stream: "old", Generation: 1, N: 1}, swap, {Stream: "now", Generation: 1, N: 3}}); err != nil {
		t.Fatal(err)
	}
	if err := w.trimMarkers(t.Context(), destination.Epoch{Generation: 2, N: 3}); err != nil {
		t.Fatal(err)
	}
	markers, err := w.Markers(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got := slices.Sorted(maps.Keys(markers)); !slices.Equal(got, []string{"now", "swapping"}) {
		t.Errorf("markers of %v kept", got)
	}
}

// A swap applies the read's rows in as many buckets as its marker says,
// which a later version may stage in more of, and fails for a marker that
// doesn't say.
func TestSwapTakesItsMarkersBuckets(t *testing.T) {
	db := newMemDB(map[string][]string{controlTable: {"p", "n"}, "t": {"id"}})
	w := memWriter(t, db)
	row := map[string]types.AttributeValue{"id": str("a"), idColumn: str("id-1")}
	if err := writeBatches(t.Context(), db, controlTable, []types.WriteRequest{{PutRequest: &types.PutRequest{Item: map[string]types.AttributeValue{
		"p": str(readPart(readP, 19)), "n": str("1"), "d": &types.AttributeValueMemberM{Value: row},
	}}}}); err != nil {
		t.Fatal(err)
	}
	m := marker{Stream: "s", Generation: 1, N: 1, Swap: readP, Target: "t", Key: []string{"id"}}
	if err := w.Swap(t.Context(), m); err == nil || !strings.Contains(err.Error(), "how many buckets") {
		t.Errorf("a swap without a count of buckets: %v", err)
	}
	m.Buckets = 20
	if err := w.Swap(t.Context(), m); err != nil {
		t.Fatal(err)
	}
	if items := db.items("t"); len(items) != 1 || stringOf(items[0]["id"]) != "a" || stringOf(items[0][readColumn]) != "1000" {
		t.Errorf("the swap left %v", items)
	}
}
