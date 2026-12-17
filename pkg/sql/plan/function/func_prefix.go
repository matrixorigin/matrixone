// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package function

import (
	"bytes"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func PrefixEq(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if parameters[1].AllNull() {
		result.GetResultVector().GetNulls().AddRange(0, uint64(length))
		return nil
	}

	lvec := parameters[0]
	rval := parameters[1].GetBytesAt(0)
	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())

	// Read dictionary entries in place instead of allocating a Varlena per row.
	if lvec.IsDict() {
		rNulls := result.GetResultVector().GetNulls()
		for i := range length {
			if lvec.IsNull(uint64(i)) {
				res[i] = false
				rNulls.Add(uint64(i))
				continue
			}
			res[i] = bytes.HasPrefix(lvec.GetBytesAt(i), rval)
		}
		return nil
	}

	lcol, larea := vector.MustVarlenaRawData(lvec)

	if lvec.HasNull() {
		lNulls := lvec.GetNulls()
		rNulls := result.GetResultVector().GetNulls()
		for i := uint64(0); i < uint64(length); i++ {
			if lNulls.Contains(i) {
				res[i] = false
				rNulls.Add(i)
			} else {
				res[i] = bytes.HasPrefix(lcol[i].GetByteSlice(larea), rval)
			}
		}
	} else if lvec.GetSorted() {
		lowerBound := sort.Search(len(lcol), func(i int) bool {
			return bytes.Compare(rval, lcol[i].GetByteSlice(larea)) <= 0
		})

		upperBound := lowerBound
		for upperBound < len(lcol) && bytes.HasPrefix(lcol[upperBound].GetByteSlice(larea), rval) {
			upperBound++
		}

		for i := range lowerBound {
			res[i] = false
		}
		for i := lowerBound; i < upperBound; i++ {
			res[i] = true
		}
		for i := upperBound; i < length; i++ {
			res[i] = false
		}
	} else {
		for i := range length {
			res[i] = bytes.HasPrefix(lcol[i].GetByteSlice(larea), rval)
		}
	}

	return nil
}

func PrefixBetween(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return opBetweenBytesWithFunc(parameters, result, proc, length, types.PrefixCompare)
}

func PrefixInRange(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return inRangeBytesWithFunc(parameters, result, proc, length, types.PrefixCompare)
}

type implPrefixIn struct {
	ready   bool
	vals    [][]byte
	hasNull bool
}

func newImplPrefixIn() *implPrefixIn {
	return &implPrefixIn{ready: false}
}

func (op *implPrefixIn) init(rvec *vector.Vector) {
	op.ready = true
	op.hasNull = rvec.HasNull()
	if rvec.IsConst() && rvec.Length() > 0 {
		if !rvec.IsNull(0) {
			op.vals = [][]byte{rvec.CloneBytesAt(0)}
		}
		return
	}
	op.vals = make([][]byte, 0, rvec.Length())
	for i := 0; i < rvec.Length(); i++ {
		if rvec.IsNull(uint64(i)) {
			continue
		}
		op.vals = append(op.vals, rvec.CloneBytesAt(i))
	}
	if !rvec.GetSorted() {
		sort.Slice(op.vals, func(i, j int) bool {
			return bytes.Compare(op.vals[i], op.vals[j]) < 0
		})
	}
	vlen := 0
	for _, rval := range op.vals {
		if vlen == 0 || !bytes.HasPrefix(rval, op.vals[vlen-1]) {
			op.vals[vlen] = rval
			vlen++
		}
	}
	op.vals = op.vals[:vlen]
}

func (op *implPrefixIn) matchesPrefix(lval []byte) bool {
	rpos, _ := sort.Find(len(op.vals), func(j int) int {
		return types.PrefixCompare(lval, op.vals[j])
	})
	return rpos < len(op.vals) && bytes.HasPrefix(lval, op.vals[rpos])
}

// prefixInRow compares each row with its own candidates. The shared-set
// matcher remains responsible for materialized index and runtime-filter sets.
func prefixInRow(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if len(parameters) == 2 {
		return prefixInScalar(parameters, result, proc, length)
	}
	if length == 0 {
		return nil
	}
	lhsValue := vector.GenerateFunctionStrParameter(parameters[0])
	candidates := make([]vector.FunctionParameterWrapper[types.Varlena], len(parameters)-1)
	for i, parameter := range parameters[1:] {
		candidates[i] = vector.GenerateFunctionStrParameter(parameter)
	}
	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
	nulls := result.GetResultVector().GetNulls()
	for i := range length {
		row := uint64(i)
		lhs, isNull := lhsValue.GetStrValue(row)
		if isNull {
			nulls.Add(row)
			res[i] = false
			continue
		}
		matched, hasNull := false, false
		for _, candidate := range candidates {
			rhs, isNull := candidate.GetStrValue(row)
			if isNull {
				hasNull = true
			} else if bytes.HasPrefix(lhs, rhs) {
				matched = true
				break
			}
		}
		res[i] = matched
		if !matched && hasNull {
			nulls.Add(row)
		}
	}
	return nil
}

func (op *implPrefixIn) doPrefixIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	if length == 0 {
		return nil
	}
	rNulls := result.GetResultVector().GetNulls()
	if parameters[0].IsConstNull() || parameters[1].AllNull() {
		rNulls.AddRange(0, uint64(length))
		return nil
	}

	if !op.ready {
		op.init(parameters[1])
	}

	lvec := parameters[0]
	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
	if len(op.vals) == 0 {
		for i := range length {
			res[i] = false
			if lvec.IsNull(uint64(i)) {
				rNulls.Add(uint64(i))
			}
		}
		return nil
	}

	if lvec.IsConst() {
		matched := op.matchesPrefix(lvec.GetBytesAt(0))
		if !matched && op.hasNull {
			for i := range length {
				res[i] = false
			}
			rNulls.AddRange(0, uint64(length))
			return nil
		}
		for i := range length {
			res[i] = matched
		}
		return nil
	}

	if op.hasNull {
		lcol, larea := vector.MustVarlenaRawData(lvec)
		lNulls := lvec.GetNulls()
		for i := range length {
			if lNulls.Contains(uint64(i)) {
				res[i] = false
				rNulls.Add(uint64(i))
				continue
			}
			matched := op.matchesPrefix(lcol[i].GetByteSlice(larea))
			res[i] = matched
			if !matched {
				rNulls.Add(uint64(i))
			}
		}
		return nil
	}

	lcol, larea := vector.MustVarlenaRawData(lvec)
	lvecHasNull := lvec.HasNull()

	if lvec.GetSorted() && !lvecHasNull {
		rval := op.vals[0]
		rpos := 0
		rlen := len(op.vals)

		for i := range length {
			lval := lcol[i].GetByteSlice(larea)
			for types.PrefixCompare(lval, rval) > 0 {
				rpos++
				if rpos == rlen {
					for j := i; j < length; j++ {
						res[j] = false
					}
					return nil
				}

				rval = op.vals[rpos]
			}

			res[i] = bytes.HasPrefix(lval, rval)
		}
	} else {
		if lvecHasNull {
			lNulls := lvec.GetNulls()
			for i := uint64(0); i < uint64(length); i++ {
				if lNulls.Contains(i) {
					res[i] = false
					rNulls.Add(i)
				} else {
					lval := lcol[i].GetByteSlice(larea)
					rpos, _ := sort.Find(len(op.vals), func(j int) int {
						return types.PrefixCompare(lval, op.vals[j])
					})

					res[i] = rpos < len(op.vals) && bytes.HasPrefix(lval, op.vals[rpos])
				}
			}
		} else {
			for i := range length {
				lval := lcol[i].GetByteSlice(larea)
				rpos, _ := sort.Find(len(op.vals), func(j int) int {
					return types.PrefixCompare(lval, op.vals[j])
				})

				res[i] = rpos < len(op.vals) && bytes.HasPrefix(lval, op.vals[rpos])
			}
		}
	}

	return nil
}

// prefixInVarbinary evaluates the scalar overload row by row. Its RHS is a
// per-row candidate, not a batch-wide set, and must not be cached across evaluations.
func prefixInScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, length int) error {
	if length == 0 {
		return nil
	}
	lvals := vector.GenerateFunctionStrParameter(parameters[0])
	rvals := vector.GenerateFunctionStrParameter(parameters[1])
	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
	resultNulls := result.GetResultVector().GetNulls()
	for i := 0; i < length; i++ {
		row := uint64(i)
		lval, lnull := lvals.GetStrValue(row)
		if lnull {
			res[i] = false
			resultNulls.Add(row)
			continue
		}
		rval, rnull := rvals.GetStrValue(row)
		if rnull {
			res[i] = false
			resultNulls.Add(row)
			continue
		}
		res[i] = bytes.HasPrefix(lval, rval)
	}
	return nil
}
