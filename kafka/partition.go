package kafka

import "github.com/twmb/franz-go/pkg/kgo"

// partitioner is where the destination's records go, which consumers that
// need a key's records in order rely on, so it is set here rather than left
// to the client's default. A record with a key goes to keyPartition's
// partition of all the topic's partitions, as Kafka's Java client sends it.
// A record without one goes to the partition its producer is filling, which
// changes once 64 KiB of records have gone to it, to one picked at random,
// weighted towards those with fewer records waiting to be sent.
func partitioner() kgo.Partitioner {
	return kgo.UniformBytesPartitioner(64<<10, true, true, keyPartition)
}

// keyPartition is the partition of n that a record with key goes to: Kafka's
// murmur2 of the key, its sign bit cleared, modulo n.
func keyPartition(key []byte, n int) int {
	return int(murmur2(key)&0x7fffffff) % n
}

// murmur2 is the 32-bit MurmurHash2 with the seed Kafka's Java client uses.
func murmur2(b []byte) uint32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	h := seed ^ uint32(len(b))
	for len(b) >= 4 {
		k := uint32(b[3])<<24 | uint32(b[2])<<16 | uint32(b[1])<<8 | uint32(b[0])
		b = b[4:]
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	switch len(b) {
	case 3:
		h ^= uint32(b[2]) << 16
		fallthrough
	case 2:
		h ^= uint32(b[1]) << 8
		fallthrough
	case 1:
		h ^= uint32(b[0])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return h
}
