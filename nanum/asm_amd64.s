//go:build amd64

#include "textflag.h"

// func add128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·add128(SB), NOSPLIT, $0-48
	MOVQ aLo+0(FP), AX
	MOVQ aHi+8(FP), CX
	ADDQ bLo+16(FP), AX
	ADCQ bHi+24(FP), CX
	MOVQ AX, rLo+32(FP)
	MOVQ CX, rHi+40(FP)
	RET

// func sub128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·sub128(SB), NOSPLIT, $0-48
	MOVQ aLo+0(FP), AX
	MOVQ aHi+8(FP), CX
	SUBQ bLo+16(FP), AX
	SBBQ bHi+24(FP), CX
	MOVQ AX, rLo+32(FP)
	MOVQ CX, rHi+40(FP)
	RET

// func mul128(aLo, aHi, bLo, bHi uint64) (rLo, rHi uint64)
TEXT ·mul128(SB), NOSPLIT, $0-48
	MOVQ aLo+0(FP), AX
	MOVQ bLo+16(FP), CX
	MULQ CX               // DX:AX = aLo * bLo
	MOVQ AX, R8           // R8 = low(aLo * bLo)
	MOVQ DX, R9           // R9 = high(aLo * bLo)

	MOVQ aHi+8(FP), AX
	MOVQ bLo+16(FP), CX
	IMULQ CX, AX          // AX = aHi * bLo
	ADDQ AX, R9

	MOVQ aLo+0(FP), AX
	MOVQ bHi+24(FP), CX
	IMULQ CX, AX          // AX = aLo * bHi
	ADDQ AX, R9

	MOVQ R8, rLo+32(FP)
	MOVQ R9, rHi+40(FP)
	RET
