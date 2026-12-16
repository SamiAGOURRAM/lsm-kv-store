package lsm

import "hash/fnv"

// A Bloom filter answers "maybe present" or "surely absent" for a key.
// A Get on a table skips the disk read when the filter says "absent".
// Layout: bit array | k (number of probes, one byte).

func bloomHash(key []byte) uint64 {
	h := fnv.New64a()
	h.Write(key)
	return h.Sum64()
}

func buildBloom(hashes []uint64, bitsPerKey int) []byte {
	k := bitsPerKey * 69 / 100 // ln 2 * bits per key minimizes false positives
	k = max(1, min(k, 30))
	nbytes := (max(len(hashes)*bitsPerKey, 64) + 7) / 8
	nbits := uint32(nbytes * 8)
	f := make([]byte, nbytes+1)
	f[nbytes] = byte(k)
	for _, h := range hashes {
		h1, h2 := uint32(h), uint32(h>>32)|1
		for i := 0; i < k; i++ {
			bit := (h1 + uint32(i)*h2) % nbits
			f[bit/8] |= 1 << (bit % 8)
		}
	}
	return f
}

func bloomMayContain(f []byte, h uint64) bool {
	if len(f) < 2 {
		return true
	}
	nbytes := len(f) - 1
	k := int(f[nbytes])
	nbits := uint32(nbytes * 8)
	h1, h2 := uint32(h), uint32(h>>32)|1
	for i := 0; i < k; i++ {
		bit := (h1 + uint32(i)*h2) % nbits
		if f[bit/8]&(1<<(bit%8)) == 0 {
			return false
		}
	}
	return true
}
