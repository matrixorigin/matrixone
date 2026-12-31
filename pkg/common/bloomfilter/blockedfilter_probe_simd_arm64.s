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

//go:build arm64 && go1.27 && goexperiment.simd

#include "textflag.h"

// Same hash, block address and missing bits as blockedFilterTestBlock.
// V0 and V1 hold the salts and V2 holds four ones. Issue the two
// block loads together and keep one vector of missing bits per key.
#define PROBE(K, M) \
	EOR	K>>33, K, K; \
	MUL	R6, K, K; \
	EOR	K>>33, K, K; \
	MUL	R7, K, K; \
	EOR	K>>33, K, K; \
	AND	K>>32, R1, R12; \
	ADD	R12<<5, R0, R12; \
	VLD1	(R12), [V3.S4, V4.S4]; \
	VDUP	K, V5.S4; \
	VMUL	V0.S4, V5.S4, V6.S4; \
	VMUL	V1.S4, V5.S4, V7.S4; \
	VUSHR	$27, V6.S4, V6.S4; \
	VUSHR	$27, V7.S4, V7.S4; \
	VUSHL	V6.S4, V2.S4, V6.S4; \
	VUSHL	V7.S4, V2.S4, V7.S4; \
	VBIC	V3.B16, V6.B16, V6.B16; \
	VBIC	V4.B16, V7.B16, V7.B16; \
	VORR	V7.B16, V6.B16, M.B16

// Each pairwise maximum halves the number of lanes per key. The third
// leaves one unsigned maximum per key in input order. Compare all 32 bits
// before narrowing so a missing high bit still rejects the key.
#define FOUR(loop) \
	PROBE(R8, V16); \
	PROBE(R9, V17); \
	PROBE(R10, V18); \
	PROBE(R11, V19); \
	VUMAXP	V17.S4, V16.S4, V16.S4; \
	VUMAXP	V19.S4, V18.S4, V18.S4; \
	VUMAXP	V18.S4, V16.S4, V16.S4; \
	VCMEQ	$0, V16.S4, V16.S4; \
	VXTN	V16.S4, V16.H4; \
	VXTN	V16.H8, V16.B8; \
	VUSHR	$7, V16.B8, V16.B8; \
	FMOVS.P	F16, 4(R4); \
	SUBS	$4, R5; \
	BNE	loop; \
	RET

TEXT ·blockedFilterTestFour(SB), NOSPLIT, $0-48
	MOVD	blocks+0(FP), R0
	MOVD	mask+8(FP), R1
	MOVD	keys+16(FP), R2
	MOVD	width+24(FP), R3
	MOVD	result+32(FP), R4
	MOVD	n+40(FP), R5
	MOVD	$·blockedFilterHashMul(SB), R12
	LDP	(R12), (R6, R7)
	MOVD	$·blockedFilterSalt(SB), R12
	VLD1	(R12), [V0.S4, V1.S4]
	MOVD	$1, R12
	VDUP	R12, V2.S4
	CMP	$4, R3
	BEQ	keys32
	CMP	$8, R3
	BEQ	keys64
	CMP	$2, R3
	BEQ	keys16

	PCALIGN $32
keys8:
	MOVB	(R2), R8
	MOVB	1(R2), R9
	MOVB	2(R2), R10
	MOVB	3(R2), R11
	ADD	$4, R2
	FOUR(keys8)

	PCALIGN $32
keys16:
	MOVH	(R2), R8
	MOVH	2(R2), R9
	MOVH	4(R2), R10
	MOVH	6(R2), R11
	ADD	$8, R2
	FOUR(keys16)

	PCALIGN $32
keys32:
	LDPSW	(R2), (R8, R9)
	LDPSW	8(R2), (R10, R11)
	ADD	$16, R2
	FOUR(keys32)

	PCALIGN $32
keys64:
	LDP	(R2), (R8, R9)
	LDP	16(R2), (R10, R11)
	ADD	$32, R2
	FOUR(keys64)
