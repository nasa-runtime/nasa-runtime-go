//go:build !amd64 && !arm64

package nanum

import "math/bits"

func add128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64) {
	var carry uint64
	rLo, carry = bits.Add64(aLo, bLo, 0)
	rHi, _ = bits.Add64(aHi, bHi, carry)
	return
}

func sub128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64) {
	var borrow uint64
	rLo, borrow = bits.Sub64(aLo, bLo, 0)
	rHi, _ = bits.Sub64(aHi, bHi, borrow)
	return
}

func mul128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64) {
	var carry uint64
	rLo, carry = bits.Mul64(aLo, bLo)
	rHi = carry + aHi*bLo + aLo*bHi
	return
}
