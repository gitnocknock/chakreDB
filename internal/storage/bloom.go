package storage

import "hash/fnv"

// bloomHash returns a well-mixed 64-bit hash of key. It must be stable across
// processes because filters are persisted inside SSTables.
func bloomHash(key []byte) uint64 {
	h := fnv.New64a()
	h.Write(key)
	x := h.Sum64()
	// splitmix64 finalizer for better bit dispersion.
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// buildBloom encodes a filter as a bit array followed by one byte holding the
// probe count k. Probes use double hashing (Kirsch–Mitzenmacher). With 10
// bits per key the false-positive rate is ~1%.
func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	n := max(len(hashes), 1)
	nbits := max(n*bitsPerKey, 64)
	nbytes := (nbits + 7) / 8
	nbits = nbytes * 8
	k := min(max(int(float64(bitsPerKey)*0.69), 1), 30) // ln(2) * m/n

	buf := make([]byte, nbytes+1)
	for _, h := range hashes {
		delta := h>>33 | h<<31
		for j := 0; j < k; j++ {
			bit := h % uint64(nbits)
			buf[bit/8] |= 1 << (bit % 8)
			h += delta
		}
	}
	buf[nbytes] = byte(k)
	return buf
}

func bloomMayContain(filter []byte, h uint64) bool {
	if len(filter) < 2 {
		return true
	}
	nbytes := len(filter) - 1
	nbits := uint64(nbytes * 8)
	k := int(filter[nbytes])
	delta := h>>33 | h<<31
	for j := 0; j < k; j++ {
		bit := h % nbits
		if filter[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
		h += delta
	}
	return true
}
