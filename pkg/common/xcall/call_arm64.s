// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "textflag.h"

// trampoline runs on the system stack under runtime.cgocall, with the frame
// (xcall.go cFrame) in R0. It passes six integer-class arguments in R0-R5,
// each the OR of the frame's integer and pointer slot (one of them is zero),
// calls fn and stores the result. R19 is callee-saved in AAPCS64; it and the
// link register are saved in one 16-byte slot, keeping SP aligned.
//
// cFrame offsets: fn 0, i[0..5] 8..48, p[0..5] 56..96, r 104
// (TestCFrameLayout checks them).
TEXT trampoline<>(SB), NOSPLIT|NOFRAME, $0
	STP.W (R19, R30), -16(RSP)
	MOVD  R0, R19
	MOVD  8(R19), R0
	MOVD  56(R19), R9
	ORR   R9, R0, R0
	MOVD  16(R19), R1
	MOVD  64(R19), R9
	ORR   R9, R1, R1
	MOVD  24(R19), R2
	MOVD  72(R19), R9
	ORR   R9, R2, R2
	MOVD  32(R19), R3
	MOVD  80(R19), R9
	ORR   R9, R3, R3
	MOVD  40(R19), R4
	MOVD  88(R19), R9
	ORR   R9, R4, R4
	MOVD  48(R19), R5
	MOVD  96(R19), R9
	ORR   R9, R5, R5
	MOVD  0(R19), R9
	CALL  (R9)
	MOVD  R0, 104(R19)
	LDP.P 16(RSP), (R19, R30)
	RET

GLOBL ·trampolineABI0(SB), NOPTR|RODATA, $8
DATA ·trampolineABI0(SB)/8, $trampoline<>(SB)
