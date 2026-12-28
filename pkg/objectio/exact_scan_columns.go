// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package objectio

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// exactCompareNeedsGeneric reports whether a column comparison cannot read
// v's plain values: v is dictionary-coded or constant.
func exactCompareNeedsGeneric(v *vector.Vector) bool {
	return v.IsDict() || v.IsConst()
}

// andExactColumnsOf clears in words every row of the block's n rows where
// a Op b fails for p, a comparison of two columns. A NULL in either never
// passes.
func andExactColumnsOf(a, b *vector.Vector, p *ExactScanPredicate, words []uint64, n int) {
	// typeswitch:partial only the types addColumnComparison admits reach here; other decimal and temporal types keep the generic path
	switch p.Type.Oid {
	case types.T_int8:
		andExactColumns[int8, int8](a, b, p.Op, words, n)
	case types.T_int16:
		andExactColumns[int16, int16](a, b, p.Op, words, n)
	case types.T_int32:
		andExactColumns[int32, int32](a, b, p.Op, words, n)
	case types.T_date:
		andExactColumns[types.Date, int32](a, b, p.Op, words, n)
	case types.T_int64:
		andExactColumns[int64, int64](a, b, p.Op, words, n)
	case types.T_decimal64:
		// Both columns have the predicate's scale: compare coefficients.
		andExactColumns[types.Decimal64, int64](a, b, p.Op, words, n)
	case types.T_uint8:
		andExactColumns[uint8, uint8](a, b, p.Op, words, n)
	case types.T_uint16:
		andExactColumns[uint16, uint16](a, b, p.Op, words, n)
	case types.T_uint32:
		andExactColumns[uint32, uint32](a, b, p.Op, words, n)
	case types.T_uint64:
		andExactColumns[uint64, uint64](a, b, p.Op, words, n)
	default:
		panic(moerr.NewInternalErrorNoCtx("unadmitted exact scan type"))
	}
}

func andExactColumns[T, C exactOrdered](a, b *vector.Vector, op ExactScanOp, words []uint64, n int) {
	x := vector.MustFixedColNoTypeCheck[T](a)[:n]
	y := vector.MustFixedColNoTypeCheck[T](b)[:n]
	for w, word := range words {
		if word == 0 {
			continue
		}
		base := w * 64
		xs := x[base:min(base+64, n)]
		ys := y[base : base+len(xs)]
		var m uint64
		switch op {
		case ExactScanEQ:
			for i := range xs {
				m |= b2u(C(xs[i]) == C(ys[i])) << (uint(i) & 63)
			}
		case ExactScanNE:
			for i := range xs {
				m |= b2u(C(xs[i]) != C(ys[i])) << (uint(i) & 63)
			}
		case ExactScanLT:
			if exactSIMD32[T]() && ^C(0) < 0 && len(xs) == 64 {
				m = exactColumnsLT32((*[64]T)(xs), (*[64]T)(ys))
				break
			}
			for i := range xs {
				m |= b2u(C(xs[i]) < C(ys[i])) << (uint(i) & 63)
			}
		case ExactScanLE:
			for i := range xs {
				m |= b2u(C(xs[i]) <= C(ys[i])) << (uint(i) & 63)
			}
		case ExactScanGT:
			for i := range xs {
				m |= b2u(C(xs[i]) > C(ys[i])) << (uint(i) & 63)
			}
		case ExactScanGE:
			for i := range xs {
				m |= b2u(C(xs[i]) >= C(ys[i])) << (uint(i) & 63)
			}
		}
		words[w] = word & m
	}
	for _, v := range []*vector.Vector{a, b} {
		if nulls := v.GetNulls(); !nulls.IsEmpty() {
			nb := nulls.GetBitmap()
			for i := range words {
				words[i] &^= nb.Word(i)
			}
		}
	}
}
