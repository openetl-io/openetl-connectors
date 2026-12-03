package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A key's partition is Kafka's: murmur2 as Kafka's own tests have it, its
// sign bit cleared, modulo the partitions. These are where keys go, so they
// never change.
func TestKeyPartitions(t *testing.T) {
	for _, c := range []struct {
		key  string
		hash int32
		// Of 1, 3, 10, 12 and 100 partitions.
		partitions [5]int
	}{
		{"21", -973932308, [5]int{0, 0, 0, 0, 40}},
		{"foobar", -790332482, [5]int{0, 0, 6, 6, 66}},
		{"a-little-bit-long-string", -985981536, [5]int{0, 2, 2, 8, 12}},
		{"a-little-bit-longer-string", -1486304829, [5]int{0, 2, 9, 11, 19}},
		{"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971, [5]int{0, 2, 7, 5, 77}},
		{"abc", 479470107, [5]int{0, 0, 7, 3, 7}},
	} {
		if got := int32(murmur2([]byte(c.key))); got != c.hash {
			t.Errorf("murmur2(%q) = %d, want %d", c.key, got, c.hash)
		}
		for i, n := range []int{1, 3, 10, 12, 100} {
			if got := keyPartition([]byte(c.key), n); got != c.partitions[i] {
				t.Errorf("%q of %d partitions: %d, want %d", c.key, n, got, c.partitions[i])
			}
		}
	}
}

// The destination sends each keyed record to its key's partition.
func TestKeyedRecordsGoToTheirKeysPartition(t *testing.T) {
	l := newLanes(t)
	const partitions = 5
	adm, err := kgo.NewClient(kgo.SeedBrokers(l.addrs...))
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	if _, err := kadm.NewClient(adm).CreateTopic(t.Context(), partitions, 1, nil, l.table); err != nil {
		t.Fatal(err)
	}
	w := l.open(1, 0)
	e1 := epochOf(1, 1)
	const rows = 40
	l.commit(w, e1, l.stage(w, e1, 0, rows))

	cl, err := kgo.NewClient(kgo.SeedBrokers(l.addrs...), kgo.ConsumeTopics(l.table),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), kgo.FetchIsolationLevel(kgo.ReadCommitted()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	seen, used := 0, map[int32]bool{}
	for seen < rows {
		fs := cl.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("read %d records of %d", seen, rows)
		}
		for _, r := range fs.Records() {
			seen++
			used[r.Partition] = true
			if want := keyPartition(r.Key, partitions); int(r.Partition) != want {
				t.Errorf("key %s went to partition %d, want %d", r.Key, r.Partition, want)
			}
		}
	}
	if len(used) < 2 {
		t.Errorf("%d keys went to partitions %v", rows, used)
	}
}

// The source never offers Kafka's internal topics, the schema registry's,
// or any whose name starts with _openetl, such as a destination's markers.
func TestOfferedTopics(t *testing.T) {
	s := &Source{}
	for topic, want := range map[string]bool{
		"orders":             true,
		"openetl_orders":     true,
		"__consumer_offsets": false,
		"_schemas":           false,
		"_openetl_markers":   false,
		"_openetl_custom":    false,
		"_openetl":           false,
	} {
		if got := s.offered(topic); got != want {
			t.Errorf("%s offered: %v, want %v", topic, got, want)
		}
	}
}
