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
// (xcall.go cFrame) in DI. It passes six integer-class arguments, each the
// OR of the frame's integer and pointer slot (one of them is zero), calls fn
// and stores the result. BX is callee-saved in the System V ABI; pushing it
// also keeps the stack 16-byte aligned for the call.
//
// cFrame offsets: fn 0, i[0..5] 8..48, p[0..5] 56..96, r 104
// (TestCFrameLayout checks them).
TEXT trampoline<>(SB), NOSPLIT|NOFRAME, $0
	PUSHQ BX
	MOVQ  DI, BX
	MOVQ  8(BX), DI
	ORQ   56(BX), DI
	MOVQ  16(BX), SI
	ORQ   64(BX), SI
	MOVQ  24(BX), DX
	ORQ   72(BX), DX
	MOVQ  32(BX), CX
	ORQ   80(BX), CX
	MOVQ  40(BX), R8
	ORQ   88(BX), R8
	MOVQ  48(BX), R9
	ORQ   96(BX), R9
	MOVQ  0(BX), R10
	XORL  AX, AX     // no vector registers used (variadic callees read AL)
	CALL  R10
	MOVQ  AX, 104(BX)
	POPQ  BX
	RET

GLOBL ·trampolineABI0(SB), NOPTR|RODATA, $8
DATA ·trampolineABI0(SB)/8, $trampoline<>(SB)
