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

package loopjoin

import (
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type rangeProbe func(row int) (matched, unknown bool, err error)

type rangeBuildState uint8

const (
	rangeUnchecked rangeBuildState = iota
	rangeFallback
	rangeEligible
)

func (ctr *container) newRangeProbe(proc *process.Process, cond *plan.Expr, input *batch.Batch) (rangeProbe, error) {
	fn, id, qualified := markComparison(cond)
	switch id {
	case function.LESS_THAN, function.LESS_EQUAL, function.GREAT_THAN, function.GREAT_EQUAL:
	default:
		return nil, nil
	}
	key, ok := markPair(fn, qualified)
	if !ok {
		return nil, nil
	}
	probe := key.vector(input, key.probe)
	if probe == nil {
		return nil, nil
	}
	// The build layout and comparison are fixed until Reset. Only cache
	// eligibility: the probe vector and scan cursor belong to this call.
	build := ctr.mp.GetBatches()
	if ctr.rangeBuild == rangeUnchecked {
		var err error
		ctr.rangeBuild, err = checkRangeBuild(proc, key, build)
		if err != nil {
			return nil, err
		}
	}
	if ctr.rangeBuild != rangeEligible {
		return nil, nil
	}

	// Normalize both operand orders. A build key below the probe needs the
	// minimum, while a build key above it needs the maximum.
	buildLeft := fn.Args[0].GetCol().RelPos == 1
	minimum := buildLeft == (id == function.LESS_THAN || id == function.LESS_EQUAL)
	inclusive := id == function.LESS_EQUAL || id == function.GREAT_EQUAL
	switch key.typ {
	case types.T_int8:
		return probeRange[int8](proc, key, probe, build, minimum, inclusive), nil
	case types.T_int16:
		return probeRange[int16](proc, key, probe, build, minimum, inclusive), nil
	case types.T_int32:
		return probeRange[int32](proc, key, probe, build, minimum, inclusive), nil
	case types.T_int64:
		return probeRange[int64](proc, key, probe, build, minimum, inclusive), nil
	case types.T_uint8:
		return probeRange[uint8](proc, key, probe, build, minimum, inclusive), nil
	case types.T_uint16:
		return probeRange[uint16](proc, key, probe, build, minimum, inclusive), nil
	case types.T_uint32:
		return probeRange[uint32](proc, key, probe, build, minimum, inclusive), nil
	case types.T_uint64:
		return probeRange[uint64](proc, key, probe, build, minimum, inclusive), nil
	default:
		return nil, nil
	}
}

func checkRangeBuild(proc *process.Process, key markColumn, build []*batch.Batch) (rangeBuildState, error) {
	state := rangeFallback
	for _, b := range build {
		if err, canceled := vm.CancelCheck(proc); canceled {
			return rangeUnchecked, err
		}
		if b.RowCount() == 0 {
			continue
		}
		if key.vector(b, key.build) == nil {
			return rangeFallback, nil
		}
		state = rangeEligible
	}
	return state, nil
}

// A witness in the visited prefix proves a match. Only advance the cursor
// when the current bound cannot answer the next probe. A miss requires
// exhaustion, so any NULL in the build is known by then. All state and
// borrowed inputs are local to one probe call, including on yield or error.
func probeRange[T interface{ types.Ints | types.UInts }](
	proc *process.Process, key markColumn, probe *vector.Vector,
	build []*batch.Batch, minimum, inclusive bool,
) rangeProbe {
	var bound T
	var found, hasNull bool
	var next int
	matches := func(x T) bool {
		if bound == x {
			return inclusive
		}
		if minimum {
			return bound < x
		}
		return bound > x
	}
	return func(row int) (bool, bool, error) {
		if probe.IsNull(uint64(row)) {
			return false, !key.qualified, nil
		}
		x := vector.GetFixedAtNoTypeCheck[T](probe, row)
		if found && matches(x) {
			return true, false, nil
		}
		for ; len(build) > 0; build, next = build[1:], 0 {
			if err, canceled := vm.CancelCheck(proc); canceled {
				return false, false, err
			}
			b := build[0]
			if b.RowCount() == 0 {
				continue
			}
			v := b.Vecs[key.build]
			if v.IsConstNull() {
				hasNull = true
				continue
			}
			// A constant vector has just one physical value to visit.
			values := vector.MustFixedColNoTypeCheck[T](v)
			nullable := v.HasNull()
			for i := next; i < len(values); i++ {
				if i > next && i%colexec.DefaultBatchSize == 0 {
					if err, canceled := vm.CancelCheck(proc); canceled {
						return false, false, err
					}
				}
				if nullable && v.GetNulls().Contains(uint64(i)) {
					hasNull = true
					continue
				}
				y := values[i]
				if !found || (minimum && y < bound) || (!minimum && y > bound) {
					bound, found = y, true
					if matches(x) {
						next = i + 1
						return true, false, nil
					}
				}
			}
		}
		return false, hasNull && !key.qualified, nil
	}
}
