//go:build amd64 || arm64

package nanum

func add128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
func sub128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
func mul128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
