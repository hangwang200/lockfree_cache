package pkg

func HashUint64(u uint64) uint64 {
	u ^= u >> 33
	u *= 0xff51afd7ed558ccd
	u ^= u >> 33
	u *= 0xc4ceb9fe1a85ec53
	u ^= u >> 33
	return u
}

func HashString(s string) uint64 {
	var hash uint64 = 5381

	for _, chr := range s {
		hash = ((hash << 5) + hash) + uint64(chr)
	}
	return hash
}

func HashInt64(i int64) uint64 {
	return HashUint64(uint64(i))
}
