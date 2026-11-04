//go:build arm64

#include "textflag.h"

// func add128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·add128(SB), NOSPLIT, $0-48
	MOVD aLo+0(FP), R0
	MOVD aHi+8(FP), R1
	MOVD bLo+16(FP), R2
	MOVD bHi+24(FP), R3
	ADDS R2, R0
	ADCS R3, R1
	MOVD R0, rLo+32(FP)
	MOVD R1, rHi+40(FP)
	RET

// func sub128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·sub128(SB), NOSPLIT, $0-48
	MOVD aLo+0(FP), R0
	MOVD aHi+8(FP), R1
	MOVD bLo+16(FP), R2
	MOVD bHi+24(FP), R3
	SUBS R2, R0
	SBCS R3, R1
	MOVD R0, rLo+32(FP)
	MOVD R1, rHi+40(FP)
	RET

// func mul128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·mul128(SB), NOSPLIT, $0-48
	MOVD aLo+0(FP), R0
	MOVD aHi+8(FP), R1
	MOVD bLo+16(FP), R2
	MOVD bHi+24(FP), R3

	MUL   R2, R0, R4
	UMULH R2, R0, R5

	MUL   R2, R1, R6
	ADD   R6, R5, R5

	MUL   R3, R0, R7
	ADD   R7, R5, R5

	MOVD R4, rLo+32(FP)
	MOVD R5, rHi+40(FP)
	RET
