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

package table_scan

import (
	"math/bits"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

type RunAggregateOp uint8

const (
	RunUnused RunAggregateOp = iota // HAVING does not read it
	RunCount
	RunSum
	RunMin
	RunMax
)

// RunAggregate is an aggregate that the scan computes over runs of equal keys
// inside one batch. None of them can fail: a batch holds at most a few thousand
// values of at most 64 bits.
type RunAggregate struct {
	Op     RunAggregateOp
	Column int // -1 for COUNT(*)
	Result types.Type
}

// NewRunAggregate returns false if the scan cannot compute the aggregate with
// exactly the value and the type that the aggregation gives it.
func NewRunAggregate(op RunAggregateOp, column int, arg, result types.Type) (RunAggregate, bool) {
	agg := RunAggregate{Op: op, Column: column, Result: result}
	switch op {
	case RunCount:
		return agg, result.Oid == types.T_int64
	case RunSum:
		if arg.Oid == types.T_decimal64 {
			return agg, result.Oid == types.T_decimal128 && result.Scale == arg.Scale
		}
		if !arg.Oid.IsInteger() {
			return agg, false
		}
		if result.Oid == types.T_decimal128 {
			return agg, result.Scale == 0
		}
		return agg, arg.Oid.FixedLength() < 8 &&
			(result.Oid == types.T_int64 && arg.Oid.IsSignedInt() || result.Oid == types.T_uint64 && arg.Oid.IsUnsignedInt())
	case RunMin, RunMax:
		if arg.Oid != result.Oid || arg.Scale != result.Scale {
			return agg, false
		}
		// typeswitch:partial the scan step leaves other types to the aggregation
		switch arg.Oid {
		case types.T_decimal64, types.T_date, types.T_datetime, types.T_timestamp, types.T_time:
			return agg, true
		}
		return agg, arg.Oid.IsInteger()
	}
	return agg, false
}

// fill computes the aggregate for the runs that begin at starts; the last one
// ends at count. res has the length of starts. It returns false if arg has
// NULLs or is not flat.
func (a RunAggregate) fill(res, arg *vector.Vector, starts []int, count int) bool {
	if a.Op == RunUnused {
		return true
	}
	if arg != nil && (arg.IsConst() || arg.IsDict() || arg.GetNulls().Any()) {
		return false
	}
	if a.Op == RunCount {
		counts := vector.MustFixedColNoTypeCheck[int64](res)
		for run, start := range starts {
			counts[run] = int64(runEnd(starts, run, count) - start)
		}
		return true
	}
	// typeswitch:partial NewRunAggregate admits only these types
	switch arg.GetType().Oid {
	case types.T_int8:
		fillRuns[int8](a, res, arg, starts, count)
	case types.T_int16:
		fillRuns[int16](a, res, arg, starts, count)
	case types.T_int32, types.T_date:
		fillRuns[int32](a, res, arg, starts, count)
	case types.T_int64, types.T_decimal64, types.T_datetime, types.T_timestamp, types.T_time:
		fillRuns[int64](a, res, arg, starts, count)
	case types.T_uint8:
		fillRuns[uint8](a, res, arg, starts, count)
	case types.T_uint16:
		fillRuns[uint16](a, res, arg, starts, count)
	case types.T_uint32:
		fillRuns[uint32](a, res, arg, starts, count)
	case types.T_uint64:
		fillRuns[uint64](a, res, arg, starts, count)
	default:
		return false
	}
	return true
}

func runEnd(starts []int, run, count int) int {
	if run+1 < len(starts) {
		return starts[run+1]
	}
	return count
}

func fillRuns[T runKey](a RunAggregate, res, arg *vector.Vector, starts []int, count int) {
	values := vector.MustFixedColNoTypeCheck[T](arg)[:count]
	switch a.Op {
	case RunMin:
		out := vector.MustFixedColNoTypeCheck[T](res)
		for run, start := range starts {
			best := values[start]
			for _, v := range values[start+1 : runEnd(starts, run, count)] {
				best = min(best, v)
			}
			out[run] = best
		}
	case RunMax:
		out := vector.MustFixedColNoTypeCheck[T](res)
		for run, start := range starts {
			best := values[start]
			for _, v := range values[start+1 : runEnd(starts, run, count)] {
				best = max(best, v)
			}
			out[run] = best
		}
	case RunSum:
		signed := ^T(0) < 0
		if a.Result.Oid != types.T_decimal128 {
			// At most 32 bits per value: 64 bits hold the sum of any batch.
			out := vector.MustFixedColNoTypeCheck[uint64](res)
			for run, start := range starts {
				sum := uint64(0)
				for _, v := range values[start:runEnd(starts, run, count)] {
					sum += uint64(v)
				}
				out[run] = sum
			}
			return
		}
		out := vector.MustFixedColNoTypeCheck[types.Decimal128](res)
		for run, start := range starts {
			var lo, hi uint64
			for _, v := range values[start:runEnd(starts, run, count)] {
				carry := uint64(0)
				lo, carry = bits.Add64(lo, uint64(v), 0)
				if signed {
					hi += uint64(int64(v) >> 63)
				}
				hi += carry
			}
			out[run] = types.Decimal128{B0_63: lo, B64_127: hi}
		}
	}
}
