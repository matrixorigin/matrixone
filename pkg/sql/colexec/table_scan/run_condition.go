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
	RunCount RunAggregateOp = iota
	RunSum
	RunMin
	RunMax
)

type RunCompareOp uint8

const (
	RunEqual RunCompareOp = iota
	RunLess
	RunLessEqual
	RunGreater
	RunGreaterEqual
)

// Swapped returns the comparison for exchanged sides.
func (op RunCompareOp) Swapped() RunCompareOp {
	switch op {
	case RunLess:
		return RunGreater
	case RunLessEqual:
		return RunGreaterEqual
	case RunGreater:
		return RunLess
	case RunGreaterEqual:
		return RunLessEqual
	}
	return op
}

// RunAggregateIsExact reports whether the aggregation computes the aggregate
// without an error or a warning for any group of one batch, and with the value
// and scale of plain integer arithmetic: a batch holds at most a few thousand
// values of at most 64 bits. arg is not used for COUNT.
func RunAggregateIsExact(op RunAggregateOp, arg, result types.Type) bool {
	switch op {
	case RunCount:
		return result.Oid == types.T_int64
	case RunSum:
		if arg.Oid == types.T_decimal64 {
			return result.Oid == types.T_decimal128 && result.Scale == arg.Scale
		}
		if !arg.Oid.IsInteger() {
			return false
		}
		if result.Oid == types.T_decimal128 {
			return result.Scale == 0
		}
		return arg.Oid.FixedLength() < 8 &&
			(result.Oid == types.T_int64 && arg.Oid.IsSignedInt() || result.Oid == types.T_uint64 && arg.Oid.IsUnsignedInt())
	case RunMin, RunMax:
		if arg.Oid != result.Oid || arg.Scale != result.Scale {
			return false
		}
		// typeswitch:partial other types keep the step off
		switch arg.Oid {
		case types.T_decimal64, types.T_date, types.T_datetime, types.T_timestamp, types.T_time:
			return true
		}
		return arg.Oid.IsInteger()
	}
	return false
}

// RunCondition compares an aggregate over a run of equal keys with a constant.
// It works on the 128-bit integers behind the values, so it cannot fail.
type RunCondition struct {
	op     RunAggregateOp
	column int // -1 for COUNT(*)
	// A value v passes if v-low, as an unsigned number, is at most width.
	low, width types.Decimal128
}

// NewRunCondition compares op over column with constant / 10^constantScale. The
// column holds integers or DECIMAL64 values of the given scale; for COUNT the
// scale is 0. It returns false if the constant has more digits after the point
// than the column, or is far out of its range.
func NewRunCondition(op RunAggregateOp, column int, scale int32, cmp RunCompareOp, constant types.Decimal128, constantScale int32) (cond RunCondition, ok bool) {
	if constantScale < 0 || constantScale > scale {
		return cond, false
	}
	limit := constant
	for range scale - constantScale {
		// The upper bits must leave room for the factor 10.
		if top := int64(limit.B64_127) >> 59; top != 0 && top != -1 {
			return cond, false
		}
		limit = times10(limit)
	}
	one := types.Decimal128{B0_63: 1}
	low := types.Decimal128{B64_127: 1 << 63}
	high := types.Decimal128{B0_63: ^uint64(0), B64_127: 1<<63 - 1}
	switch cmp {
	case RunEqual:
		low, high = limit, limit
	case RunLess:
		high = minus(limit, one)
	case RunLessEqual:
		high = limit
	case RunGreater:
		low = minus(limit, minus(types.Decimal128{}, one))
	case RunGreaterEqual:
		low = limit
	default:
		return cond, false
	}
	return RunCondition{op: op, column: column, low: low, width: minus(high, low)}, true
}

func minus(a, b types.Decimal128) types.Decimal128 {
	lo, borrow := bits.Sub64(a.B0_63, b.B0_63, 0)
	hi, _ := bits.Sub64(a.B64_127, b.B64_127, borrow)
	return types.Decimal128{B0_63: lo, B64_127: hi}
}

func times10(a types.Decimal128) types.Decimal128 {
	hi, lo := bits.Mul64(a.B0_63, 10)
	return types.Decimal128{B0_63: lo, B64_127: a.B64_127*10 + hi}
}

func (c *RunCondition) passes(lo, hi uint64) bool {
	lo, borrow := bits.Sub64(lo, c.low.B0_63, 0)
	hi, _ = bits.Sub64(hi, c.low.B64_127, borrow)
	_, borrow = bits.Sub64(c.width.B0_63, lo, 0)
	_, borrow = bits.Sub64(c.width.B64_127, hi, borrow)
	return borrow == 0
}

// check sets pass for every run; run i has the rows from bounds[i] to
// bounds[i+1]. arg has no NULLs and is flat. It returns false for a type it
// does not know.
func (c *RunCondition) check(arg *vector.Vector, bounds []int32, pass []bool) bool {
	if c.op == RunCount {
		for run := range pass {
			pass[run] = c.passes(uint64(bounds[run+1]-bounds[run]), 0)
		}
		return true
	}
	// typeswitch:partial the planner admits only integers and DECIMAL64
	switch arg.GetType().Oid {
	case types.T_int8:
		checkRuns[int8](c, arg, bounds, pass)
	case types.T_int16:
		checkRuns[int16](c, arg, bounds, pass)
	case types.T_int32:
		checkRuns[int32](c, arg, bounds, pass)
	case types.T_int64, types.T_decimal64:
		checkRuns[int64](c, arg, bounds, pass)
	case types.T_uint8:
		checkRuns[uint8](c, arg, bounds, pass)
	case types.T_uint16:
		checkRuns[uint16](c, arg, bounds, pass)
	case types.T_uint32:
		checkRuns[uint32](c, arg, bounds, pass)
	case types.T_uint64:
		checkRuns[uint64](c, arg, bounds, pass)
	default:
		return false
	}
	return true
}

// runValue covers the values of the key and of the aggregate's argument.
type runValue interface {
	int8 | int16 | int32 | int64 | uint8 | uint16 | uint32 | uint64
}

func checkRuns[T runValue](c *RunCondition, arg *vector.Vector, bounds []int32, pass []bool) {
	values := vector.MustFixedColNoTypeCheck[T](arg)
	// sign is the upper half of a value.
	sign := func(v T) uint64 {
		if v < 0 {
			return ^uint64(0)
		}
		return 0
	}
	switch c.op {
	case RunSum:
		for run := range pass {
			var lo, hi, carry uint64
			for _, v := range values[bounds[run]:bounds[run+1]] {
				lo, carry = bits.Add64(lo, uint64(v), 0)
				hi += sign(v) + carry
			}
			pass[run] = c.passes(lo, hi)
		}
	case RunMin:
		for run := range pass {
			group := values[bounds[run]:bounds[run+1]]
			best := group[0]
			for _, v := range group[1:] {
				best = min(best, v)
			}
			pass[run] = c.passes(uint64(best), sign(best))
		}
	case RunMax:
		for run := range pass {
			group := values[bounds[run]:bounds[run+1]]
			best := group[0]
			for _, v := range group[1:] {
				best = max(best, v)
			}
			pass[run] = c.passes(uint64(best), sign(best))
		}
	}
}
