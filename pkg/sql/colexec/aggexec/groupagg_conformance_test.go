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

package aggexec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

// conformanceCase is one registered aggregate over generated input.
type conformanceCase struct {
	name string
	id   int64
	args []types.Type
	// gen returns the value of argument a in row i, whose group is g
	// (1-based; GroupNotMatched for skipped rows); nil is NULL.
	gen func(a, i int, g uint64) any
}

const (
	conformanceRows   = 20000
	conformanceGroups = AggBatchSize + 900 // two state chunks
)

// TestRegisteredAggregateConformance runs every registered definition through
// the executor paths operators use, and requires them to agree with a
// row-at-a-time fill:
//   - BatchFill in UnitLimit work units;
//   - the input split over three partial executors, then BatchMerge;
//   - the intermediate codec (per chunk) and the spill codec;
//   - groups that no row reaches (the empty result).
func TestRegisteredAggregateConformance(t *testing.T) {
	bin8 := func(a, i int, _ uint64) any {
		if i%13 == 0 {
			return nil
		}
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], uint64(i)*0x9e3779b97f4a7c15)
		return b[:]
	}
	ints := func(a, i int, _ uint64) any {
		if i%11 == 0 {
			return nil
		}
		return int64(i*7919) - 50000
	}
	cases := make([]conformanceCase, 0, 30)
	for _, op := range []struct {
		name string
		id   int64
	}{{"bit_and", AggIdOfBitAnd}, {"bit_or", AggIdOfBitOr}, {"bit_xor", AggIdOfBitXor}} {
		cases = append(cases,
			conformanceCase{op.name + "/int64", op.id, []types.Type{types.T_int64.ToType()}, ints},
			conformanceCase{op.name + "/uint8", op.id, []types.Type{types.T_uint8.ToType()},
				func(a, i int, _ uint64) any {
					if i%17 == 0 {
						return nil
					}
					return uint8(i * 31)
				}},
			conformanceCase{op.name + "/binary8", op.id, []types.Type{types.New(types.T_binary, 8, 0)}, bin8},
			conformanceCase{op.name + "/varbinary", op.id, []types.Type{types.New(types.T_varbinary, 8, 0)}, bin8},
			conformanceCase{op.name + "/blob", op.id, []types.Type{types.T_blob.ToType()}, bin8},
		)
	}
	// ANY_VALUE keeps whichever value arrives first, so every row of a group
	// carries the group's value (or NULL) and the result is deterministic.
	perGroup := func(i int, g uint64) bool { return i%9 != 0 && g%10 != 0 }
	cases = append(cases,
		conformanceCase{"any_value/int64", AggIdOfAny, []types.Type{types.T_int64.ToType()},
			func(a, i int, g uint64) any {
				if !perGroup(i, g) {
					return nil
				}
				return int64(g) * 1000003
			}},
		conformanceCase{"any_value/varchar", AggIdOfAny, []types.Type{types.T_varchar.ToType()},
			func(a, i int, g uint64) any {
				if !perGroup(i, g) {
					return nil
				}
				return []byte(fmt.Sprintf("group-%d-%s", g, "a value longer than the inline size"))
			}},
	)
	// Distinct long values in mixed case: varchar compares them under
	// general_ci, varbinary by bytes, and both need area growth.
	text := func(a, i int, _ uint64) any {
		if i%7 == 0 {
			return nil
		}
		word := fmt.Sprintf("value-%05d-of-a-row-longer-than-the-inline-size", (i*7919)%20011)
		if i%2 == 0 {
			return []byte(strings.ToUpper(word))
		}
		return []byte(word)
	}
	for _, op := range []struct {
		name string
		id   int64
	}{{"min", AggIdOfMin}, {"max", AggIdOfMax}} {
		cases = append(cases,
			conformanceCase{op.name + "/int64", op.id, []types.Type{types.T_int64.ToType()}, ints},
			conformanceCase{op.name + "/float64", op.id, []types.Type{types.T_float64.ToType()},
				func(a, i int, _ uint64) any {
					if i%19 == 0 {
						return nil
					}
					return float64(i%997) / 7
				}},
			conformanceCase{op.name + "/decimal128", op.id, []types.Type{types.New(types.T_decimal128, 30, 4)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal128{B0_63: uint64(i * 104729), B64_127: uint64(i % 3)}
				}},
			conformanceCase{op.name + "/varchar", op.id, []types.Type{types.New(types.T_varchar, 80, 0)}, text},
			conformanceCase{op.name + "/varbinary", op.id, []types.Type{types.New(types.T_varbinary, 80, 0)}, text},
		)
	}
	// MAX_BY(value, order, tie): few distinct orders, so the tie and then
	// the value decide most groups; NULLs in every column.
	maxBy := func(a, i int, _ uint64) any {
		switch a {
		case 0:
			if i%17 == 0 {
				return nil
			}
			return []byte(fmt.Sprintf("value-%05d-longer-than-the-inline-size", (i*7919)%20011))
		case 1:
			if i%29 == 0 {
				return nil
			}
			return int64(i % 5)
		default:
			if i%3 == 0 {
				return nil
			}
			return []byte(fmt.Sprintf("tie-%d-longer-than-the-inline-size", i%4))
		}
	}
	maxByArgs := []types.Type{types.New(types.T_varchar, 64, 0), types.T_int64.ToType(), types.New(types.T_varchar, 64, 0)}
	cases = append(cases,
		conformanceCase{"max_by/varchar", AggIdOfMaxBy, maxByArgs, maxBy},
		conformanceCase{"max_by_non_null/varchar", AggIdOfMaxByNonNull, maxByArgs, maxBy},
		conformanceCase{"max_by/fixed", AggIdOfMaxBy,
			[]types.Type{types.T_float64.ToType(), types.T_int32.ToType(), types.T_int64.ToType()},
			func(a, i int, _ uint64) any {
				switch a {
				case 0:
					return float64(i%1013) / 3
				case 1:
					return int32(i % 7)
				default:
					if i%5 == 0 {
						return nil
					}
					return int64(i % 11)
				}
			}},
	)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { runConformance(t, tc) })
	}
}

func runConformance(t *testing.T, tc conformanceCase) {
	mp := mpool.MustNewZero()
	defer func() { require.Zero(t, mp.CurrNB(), "leaked pool memory") }()

	rnd := rand.New(rand.NewSource(42))
	// group[i] is 1-based; GroupNotMatched skips the row. Groups above
	// conformanceGroups-200 are never reached.
	groups := make([]uint64, conformanceRows)
	for i := range groups {
		if rnd.Intn(20) == 0 {
			groups[i] = GroupNotMatched
		} else {
			groups[i] = uint64(rnd.Intn(conformanceGroups-200)) + 1
		}
	}

	args := make([]*vector.Vector, len(tc.args))
	for a, typ := range tc.args {
		args[a] = vector.NewVec(typ, mp)
		for i := 0; i < conformanceRows; i++ {
			require.NoError(t, appendConformanceValue(args[a], tc.gen(a, i, groups[i]), mp))
		}
	}
	defer func() {
		for _, v := range args {
			v.Free(mp)
		}
	}()

	newExec := func() AggFuncExec {
		exec, err := MakeAgg(mp, tc.id, false, tc.args...)
		require.NoError(t, err)
		return exec
	}
	grown := func() AggFuncExec {
		exec := newExec()
		require.NoError(t, exec.GroupGrow(conformanceGroups))
		return exec
	}
	batchFill := func(exec AggFuncExec, keep func(i int) bool) {
		unit := make([]uint64, hashmap.UnitLimit)
		for start := 0; start < conformanceRows; start += hashmap.UnitLimit {
			end := min(start+hashmap.UnitLimit, conformanceRows)
			for i := start; i < end; i++ {
				unit[i-start] = GroupNotMatched
				if keep(i) {
					unit[i-start] = groups[i]
				}
			}
			require.NoError(t, exec.BatchFill(start, unit[:end-start], args))
		}
	}

	// Reference: one row at a time.
	ref := grown()
	for i, g := range groups {
		if g != GroupNotMatched {
			require.NoError(t, ref.Fill(int(g-1), i, args))
		}
	}
	want := flushConformance(t, ref)
	require.Len(t, want, conformanceGroups)
	distinct := map[string]struct{}{}
	for _, row := range want {
		distinct[row] = struct{}{}
	}
	require.Greater(t, len(distinct), 16,
		"the generated input must give groups different results")

	batched := grown()
	batchFill(batched, func(int) bool { return true })
	require.Equal(t, want, flushConformance(t, batched), "BatchFill")

	// Partial states over a random split, combined into one executor.
	target := grown()
	identity := make([]uint64, hashmap.UnitLimit)
	for p := 0; p < 3; p++ {
		partial := grown()
		batchFill(partial, func(i int) bool { return i%3 == p })
		for start := 0; start < conformanceGroups; start += hashmap.UnitLimit {
			end := min(start+hashmap.UnitLimit, conformanceGroups)
			for g := start; g < end; g++ {
				identity[g-start] = uint64(g + 1)
			}
			require.NoError(t, target.BatchMerge(partial, start, identity[:end-start]))
		}
		partial.Free()
	}
	require.Equal(t, want, flushConformance(t, target), "BatchMerge")

	// Under an allocation account, as Group runs it: preflight reserves what
	// the batch will take, so BatchFill and BatchMerge allocate nothing more.
	{
		registry, account, allocation := newTestAggregateAllocation(t)
		accounted := func() AggFuncExec {
			exec, err := MakeGroupAgg(mp, tc.id, false, allocation, nil, tc.args...)
			require.NoError(t, err)
			require.NoError(t, exec.GroupGrow(conformanceGroups))
			return exec
		}
		withinPreflight := func(what string, preflight func() error, run func() error) {
			require.NoError(t, preflight(), what+" preflight")
			used := account.Snapshot().Used
			require.NoError(t, run(), what)
			require.Equal(t, used, account.Snapshot().Used, what+" allocated past its preflight")
		}
		target := accounted()
		for p := 0; p < 2; p++ {
			partial := accounted()
			unit := make([]uint64, hashmap.UnitLimit)
			for start := 0; start < conformanceRows; start += hashmap.UnitLimit {
				end := min(start+hashmap.UnitLimit, conformanceRows)
				for i := start; i < end; i++ {
					unit[i-start] = GroupNotMatched
					if i%2 == p {
						unit[i-start] = groups[i]
					}
				}
				exec, units := partial, unit[:end-start]
				withinPreflight("BatchFill",
					func() error { return exec.(BatchCapacityPreflight).PreflightBatchFill(start, units, args) },
					func() error { return exec.BatchFill(start, units, args) })
			}
			for start := 0; start < conformanceGroups; start += hashmap.UnitLimit {
				end := min(start+hashmap.UnitLimit, conformanceGroups)
				for g := start; g < end; g++ {
					identity[g-start] = uint64(g + 1)
				}
				ids := identity[:end-start]
				withinPreflight("BatchMerge",
					func() error { return target.(BatchCapacityPreflight).PreflightBatchMerge(partial, start, ids) },
					func() error { return target.BatchMerge(partial, start, ids) })
			}
			partial.Free()
			require.NoError(t, partial.(AllocationAccountOwner).ClearAllocationAccount(allocation))
		}
		require.Equal(t, want, flushConformance(t, target), "accounted")
		require.NoError(t, target.(AllocationAccountOwner).ClearAllocationAccount(allocation))
		finishTestAggregateAllocation(t, registry, account)
	}

	// Intermediate codec, one chunk at a time, as Group sends partials.
	source := grown()
	batchFill(source, func(int) bool { return true })
	var restoredRows []string
	for chunk := 0; chunk < (conformanceGroups+AggBatchSize-1)/AggBatchSize; chunk++ {
		var wire bytes.Buffer
		require.NoError(t, source.SaveIntermediateResultOfChunk(chunk, &wire))
		restored := newExec()
		require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(wire.Bytes()), mp))
		restoredRows = append(restoredRows, flushConformance(t, restored)...)
	}
	require.Equal(t, want, restoredRows, "intermediate codec")

	// Spill codec, selected rows of each chunk.
	spillSource, ok := source.(SpillStateCodec)
	require.True(t, ok)
	var spilledRows []string
	for chunk := 0; chunk < (conformanceGroups+AggBatchSize-1)/AggBatchSize; chunk++ {
		rows := make([]int64, 0, AggBatchSize)
		for r := 0; r < AggBatchSize && chunk*AggBatchSize+r < conformanceGroups; r++ {
			rows = append(rows, int64(r))
		}
		var spill bytes.Buffer
		require.NoError(t, spillSource.SaveSpillIntermediateRows(chunk, rows, &spill))
		restored := newExec().(SpillStateCodec)
		require.NoError(t, restored.UnmarshalSpillFromReader(bytes.NewReader(spill.Bytes()), mp))
		spilledRows = append(spilledRows, flushConformance(t, restored.(AggFuncExec))...)
	}
	require.Equal(t, want, spilledRows, "spill codec")
	source.Free()
}

func appendConformanceValue(v *vector.Vector, value any, mp *mpool.MPool) error {
	if value == nil {
		return vector.AppendAny(v, nil, true, mp)
	}
	return vector.AppendAny(v, value, false, mp)
}

// flushConformance flushes exec, frees it, and renders the result rows.
func flushConformance(t *testing.T, exec AggFuncExec) []string {
	results, err := exec.Flush()
	require.NoError(t, err)
	var rows []string
	for _, v := range results {
		for i := 0; i < v.Length(); i++ {
			if v.IsNull(uint64(i)) {
				rows = append(rows, "NULL")
			} else {
				rows = append(rows, fmt.Sprint(vector.GetAny(v, i, true)))
			}
		}
		v.Free(v.MPool())
	}
	exec.Free()
	return rows
}
