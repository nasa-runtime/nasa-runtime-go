package nanum

import (
	"math/big"
	"math/bits"
)

type int128 struct {
	lo uint64
	hi int64
}

func (a int128) Sign() int {
	if a.hi < 0 {
		return -1
	}
	if a.hi == 0 && a.lo == 0 {
		return 0
	}
	return 1
}

func (a int128) Neg() int128 {
	lo, carry := bits.Add64(^a.lo, 1, 0)
	hi, _ := bits.Add64(uint64(^a.hi), 0, carry)
	return int128{lo: lo, hi: int64(hi)}
}

func (a int128) Abs() int128 {
	if a.hi < 0 {
		return a.Neg()
	}
	return a
}

func (a int128) Add(b int128) int128 {
	lo, hi := add128(a.lo, uint64(a.hi), b.lo, uint64(b.hi))
	return int128{lo: lo, hi: int64(hi)}
}

func (a int128) Sub(b int128) int128 {
	lo, hi := sub128(a.lo, uint64(a.hi), b.lo, uint64(b.hi))
	return int128{lo: lo, hi: int64(hi)}
}

func absU128(x int128) (hi, lo uint64) {
	if x.hi >= 0 {
		return uint64(x.hi), x.lo
	}
	lo, carry := bits.Add64(^x.lo, 1, 0)
	hi, _ = bits.Add64(uint64(^x.hi), 0, carry)
	return hi, lo
}

func (a int128) Mul(b int128) (int128, error) {
	signA := a.Sign()
	signB := b.Sign()
	if signA == 0 || signB == 0 {
		return int128{}, nil
	}
	resultNegative := (a.hi < 0) != (b.hi < 0)

	x1, x0 := absU128(a)
	y1, y0 := absU128(b)

	// x * y = (x1*2^64 + x0) * (y1*2^64 + y0)
	z0_hi, z0_lo := bits.Mul64(x0, y0)
	z1_hi, z1_lo := bits.Mul64(x1, y0)
	z2_hi, z2_lo := bits.Mul64(x0, y1)
	z3_hi, z3_lo := bits.Mul64(x1, y1)

	w0 := z0_lo

	var carry uint64
	w1, carry := bits.Add64(z0_hi, z1_lo, 0)
	w1, carry2 := bits.Add64(w1, z2_lo, 0)
	carry += carry2

	w2, carry3 := bits.Add64(z1_hi, z2_hi, 0)
	w2, carry4 := bits.Add64(w2, z3_lo, 0)
	w2, carry5 := bits.Add64(w2, carry, 0)
	carryNext := carry3 + carry4 + carry5

	w3 := z3_hi + carryNext

	// Check overflow
	if w3 != 0 || w2 != 0 {
		return int128{}, errOverflow()
	}

	if !resultNegative {
		if w1 >= 0x8000000000000000 {
			return int128{}, errOverflow()
		}
	} else {
		if w1 > 0x8000000000000000 || (w1 == 0x8000000000000000 && w0 > 0) {
			return int128{}, errOverflow()
		}
	}

	var resLo uint64
	var resHi int64
	if resultNegative {
		lo, carry := bits.Add64(^w0, 1, 0)
		hi, _ := bits.Add64(^w1, 0, carry)
		resLo = lo
		resHi = int64(hi)
	} else {
		resLo = w0
		resHi = int64(w1)
	}

	return int128{lo: resLo, hi: resHi}, nil
}

func (a int128) Div(b int128) (q, r int128, err error) {
	if b.hi == 0 && b.lo == 0 {
		return int128{}, int128{}, errDivByZero()
	}

	negQ := (a.hi < 0) != (b.hi < 0)
	negR := a.hi < 0

	uA_hi, uA_lo := absU128(a)
	uB_hi, uB_lo := absU128(b)

	var uQ_hi, uQ_lo, uR_hi, uR_lo uint64

	if uB_hi == 0 {
		// Optimize the 64-bit divisor path using bits.Div64
		var q_hi, q_lo, r_val uint64
		if uA_hi < uB_lo {
			q_lo, r_val = bits.Div64(uA_hi, uA_lo, uB_lo)
			q_hi = 0
		} else {
			q_hi = uA_hi / uB_lo
			rem := uA_hi % uB_lo
			q_lo, r_val = bits.Div64(rem, uA_lo, uB_lo)
		}
		uQ_hi = q_hi
		uQ_lo = q_lo
		uR_hi = 0
		uR_lo = r_val
	} else {
		// Shift-and-subtract binary division for 128-bit divisors
		for i := 127; i >= 0; i-- {
			uR_hi = (uR_hi << 1) | (uR_lo >> 63)
			uR_lo = uR_lo << 1
			var bit uint64
			if i >= 64 {
				bit = (uA_hi >> (i - 64)) & 1
			} else {
				bit = (uA_lo >> i) & 1
			}
			uR_lo |= bit

			cmp := 0
			if uR_hi > uB_hi {
				cmp = 1
			} else if uR_hi < uB_hi {
				cmp = -1
			} else {
				if uR_lo > uB_lo {
					cmp = 1
				} else if uR_lo < uB_lo {
					cmp = -1
				} else {
					cmp = 0
				}
			}
			if cmp >= 0 {
				l, borrow := bits.Sub64(uR_lo, uB_lo, 0)
				h, _ := bits.Sub64(uR_hi, uB_hi, borrow)
				uR_lo = l
				uR_hi = h

				if i >= 64 {
					uQ_hi |= 1 << (i - 64)
				} else {
					uQ_lo |= 1 << i
				}
			}
		}
	}

	// Check overflow for signed division (only MinInt128 / -1)
	if !negQ {
		if uQ_hi >= 0x8000000000000000 {
			return int128{}, int128{}, errOverflow()
		}
	} else {
		if uQ_hi > 0x8000000000000000 || (uQ_hi == 0x8000000000000000 && uQ_lo > 0) {
			return int128{}, int128{}, errOverflow()
		}
	}

	if negQ {
		lo, carry := bits.Add64(^uQ_lo, 1, 0)
		hi, _ := bits.Add64(^uQ_hi, 0, carry)
		q = int128{lo: lo, hi: int64(hi)}
	} else {
		q = int128{lo: uQ_lo, hi: int64(uQ_hi)}
	}

	if negR {
		lo, carry := bits.Add64(^uR_lo, 1, 0)
		hi, _ := bits.Add64(^uR_hi, 0, carry)
		r = int128{lo: lo, hi: int64(hi)}
	} else {
		r = int128{lo: uR_lo, hi: int64(uR_hi)}
	}

	return q, r, nil
}

func (a int128) Cmp(b int128) int {
	if a.hi < b.hi {
		return -1
	}
	if a.hi > b.hi {
		return 1
	}
	if a.lo < b.lo {
		return -1
	}
	if a.lo > b.lo {
		return 1
	}
	return 0
}

func (a int128) FromBigInt(v *big.Int) (int128, error) {
	if v.Cmp(i128Min) < 0 || v.Cmp(i128Max) > 0 {
		return int128{}, errOverflow()
	}
	words := v.Bits()
	var uHi, uLo uint64
	if bits.UintSize == 64 {
		if len(words) >= 1 {
			uLo = uint64(words[0])
		}
		if len(words) >= 2 {
			uHi = uint64(words[1])
		}
	} else {
		if len(words) >= 1 {
			uLo = uint64(words[0])
		}
		if len(words) >= 2 {
			uLo |= uint64(words[1]) << 32
		}
		if len(words) >= 3 {
			uHi = uint64(words[2])
		}
		if len(words) >= 4 {
			uHi |= uint64(words[3]) << 32
		}
	}
	neg := v.Sign() < 0
	res := int128{lo: uLo, hi: int64(uHi)}
	if neg {
		res = res.Neg()
	}
	return res, nil
}

func u128ToBigInt(hi, lo uint64) *big.Int {
	if hi == 0 {
		return new(big.Int).SetUint64(lo)
	}
	var buf [16]byte
	buf[0] = byte(hi >> 56)
	buf[1] = byte(hi >> 48)
	buf[2] = byte(hi >> 40)
	buf[3] = byte(hi >> 32)
	buf[4] = byte(hi >> 24)
	buf[5] = byte(hi >> 16)
	buf[6] = byte(hi >> 8)
	buf[7] = byte(hi)
	buf[8] = byte(lo >> 56)
	buf[9] = byte(lo >> 48)
	buf[10] = byte(lo >> 40)
	buf[11] = byte(lo >> 32)
	buf[12] = byte(lo >> 24)
	buf[13] = byte(lo >> 16)
	buf[14] = byte(lo >> 8)
	buf[15] = byte(lo)
	return new(big.Int).SetBytes(buf[:])
}

func (a int128) ToBigInt() *big.Int {
	if a.hi >= 0 {
		return u128ToBigInt(uint64(a.hi), a.lo)
	}
	uLo, carry := bits.Add64(^a.lo, 1, 0)
	uHi, _ := bits.Add64(uint64(^a.hi), 0, carry)
	val := u128ToBigInt(uHi, uLo)
	return val.Neg(val)
}

var pow10Table = [39]int128{
	0:  {lo: 1, hi: 0},                                    // 10^0
	1:  {lo: 10, hi: 0},                                   // 10^1
	2:  {lo: 100, hi: 0},                                  // 10^2
	3:  {lo: 1000, hi: 0},                                 // 10^3
	4:  {lo: 10000, hi: 0},                                // 10^4
	5:  {lo: 100000, hi: 0},                               // 10^5
	6:  {lo: 1000000, hi: 0},                              // 10^6
	7:  {lo: 10000000, hi: 0},                             // 10^7
	8:  {lo: 100000000, hi: 0},                            // 10^8
	9:  {lo: 1000000000, hi: 0},                           // 10^9
	10: {lo: 10000000000, hi: 0},                          // 10^10
	11: {lo: 100000000000, hi: 0},                         // 10^11
	12: {lo: 1000000000000, hi: 0},                        // 10^12
	13: {lo: 10000000000000, hi: 0},                       // 10^13
	14: {lo: 100000000000000, hi: 0},                      // 10^14
	15: {lo: 1000000000000000, hi: 0},                     // 10^15
	16: {lo: 10000000000000000, hi: 0},                    // 10^16
	17: {lo: 100000000000000000, hi: 0},                   // 10^17
	18: {lo: 1000000000000000000, hi: 0},                  // 10^18
	19: {lo: 10000000000000000000, hi: 0},                 // 10^19
	20: {lo: 7766279631452241920, hi: 5},                  // 10^20
	21: {lo: 3875820019684212736, hi: 54},                 // 10^21
	22: {lo: 1864712049423024128, hi: 542},                // 10^22
	23: {lo: 200376420520689664, hi: 5421},                // 10^23
	24: {lo: 2003764205206896640, hi: 54210},              // 10^24
	25: {lo: 1590897978359414784, hi: 542101},             // 10^25
	26: {lo: 15908979783594147840, hi: 5421010},           // 10^26
	27: {lo: 11515845246265065472, hi: 54210108},          // 10^27
	28: {lo: 4477988020393345024, hi: 542101086},          // 10^28
	29: {lo: 7886392056514347008, hi: 5421010862},         // 10^29
	30: {lo: 5076944270305263616, hi: 54210108624},        // 10^30
	31: {lo: 13875954555633532928, hi: 542101086242},      // 10^31
	32: {lo: 9632337040368467968, hi: 5421010862427},      // 10^32
	33: {lo: 4089650035136921600, hi: 54210108624275},     // 10^33
	34: {lo: 4003012203950112768, hi: 542101086242752},    // 10^34
	35: {lo: 3136633892082024448, hi: 5421010862427522},   // 10^35
	36: {lo: 12919594847110692864, hi: 54210108624275221}, // 10^36
	37: {lo: 68739955140067328, hi: 542101086242752217},   // 10^37
	38: {lo: 687399551400673280, hi: 5421010862427522170}, // 10^38
}

func pow10(scale uint32) int128 {
	return pow10Table[scale]
}

func (a int128) String() string {
	return a.ToBigInt().String()
}
