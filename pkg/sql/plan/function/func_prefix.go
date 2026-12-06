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

func PrefixEq(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if parameters[1].AllNull() {
		result.GetResultVector().GetNulls().AddRange(0, uint64(length))
		return nil
	}

	lvec := parameters[0]
	rval := parameters[1].GetBytesAt(0)
	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())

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

func PrefixBetween(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return opBetweenBytesWithFunc(parameters, result, proc, length, selectList, types.PrefixCompare)
}

func PrefixInRange(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return inRangeBytesWithFunc(parameters, result, proc, length, selectList, types.PrefixCompare)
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
	if rvec.IsConst() {
		if rvec.IsNull(0) {
			op.vals = nil
			return
		}
		op.vals = [][]byte{rvec.CloneBytesAt(0)}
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

func (op *implPrefixIn) doPrefixInScalar(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if length == 0 {
		return nil
	}
	resultNulls := result.GetResultVector().GetNulls()
	lvec, rvec := parameters[0], parameters[1]
	if lvec.IsConstNull() || rvec.AllNull() {
		resultNulls.AddRange(0, uint64(length))
		return nil
	}
	if rvec.IsConst() {
		// A scalar constant may be rebound to a different value between
		// correlated invocations. Tuple candidates keep their cached set.
		op.ready = false
		return op.doPrefixIn(parameters, result, proc, length, selectList)
	}

	res := vector.MustFixedColWithTypeCheck[bool](result.GetResultVector())
	rcol, rarea := vector.MustVarlenaRawData(rvec)
	if lvec.IsConst() {
		lval := lvec.GetBytesAt(0)
		for i := range length {
			if rvec.IsNull(uint64(i)) {
				res[i] = false
				resultNulls.Add(uint64(i))
				continue
			}
			res[i] = bytes.HasPrefix(lval, rcol[i].GetByteSlice(rarea))
		}
		return nil
	}

	lcol, larea := vector.MustVarlenaRawData(lvec)
	for i := range length {
		if lvec.IsNull(uint64(i)) || rvec.IsNull(uint64(i)) {
			res[i] = false
			resultNulls.Add(uint64(i))
			continue
		}
		res[i] = bytes.HasPrefix(
			lcol[i].GetByteSlice(larea),
			rcol[i].GetByteSlice(rarea),
		)
	}
	return nil
}

func (op *implPrefixIn) doPrefixIn(parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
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
		for i := range length {
			if lvec.IsNull(uint64(i)) {
				res[i] = false
				rNulls.Add(uint64(i))
				continue
			}
			matched := op.matchesPrefix(lvec.GetBytesAt(i))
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
