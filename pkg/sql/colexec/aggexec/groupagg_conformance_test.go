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
	// distinct runs agg(DISTINCT args). The reference is then the plain
	// aggregate over the first row of each group and argument tuple without
	// a NULL.
	distinct bool
	// results is the least number of different results the input must give
	// its groups; 0 means 16. A count of ~2 rows per group has few.
	results int
	// approx compares DOUBLE results to a relative 1e-9: a variance's
	// rounding depends on the order its partial states combine in.
	approx bool
	// config is the aggregate's configuration, or nil.
	config []byte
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
			cc(op.name+"/int64", op.id, []types.Type{types.T_int64.ToType()}, ints),
			cc(op.name+"/uint8", op.id, []types.Type{types.T_uint8.ToType()},
				func(a, i int, _ uint64) any {
					if i%17 == 0 {
						return nil
					}
					return uint8(i * 31)
				}),
			cc(op.name+"/binary8", op.id, []types.Type{types.New(types.T_binary, 8, 0)}, bin8),
			cc(op.name+"/varbinary", op.id, []types.Type{types.New(types.T_varbinary, 8, 0)}, bin8),
			cc(op.name+"/blob", op.id, []types.Type{types.T_blob.ToType()}, bin8),
		)
	}
	// ANY_VALUE keeps whichever value arrives first, so every row of a group
	// carries the group's value (or NULL) and the result is deterministic.
	perGroup := func(i int, g uint64) bool { return i%9 != 0 && g%10 != 0 }
	cases = append(cases,
		cc("any_value/int64", AggIdOfAny, []types.Type{types.T_int64.ToType()},
			func(a, i int, g uint64) any {
				if !perGroup(i, g) {
					return nil
				}
				return int64(g) * 1000003
			}),
		cc("any_value/varchar", AggIdOfAny, []types.Type{types.T_varchar.ToType()},
			func(a, i int, g uint64) any {
				if !perGroup(i, g) {
					return nil
				}
				return []byte(fmt.Sprintf("group-%d-%s", g, "a value longer than the inline size"))
			}),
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
			cc(op.name+"/int64", op.id, []types.Type{types.T_int64.ToType()}, ints),
			cc(op.name+"/float64", op.id, []types.Type{types.T_float64.ToType()},
				func(a, i int, _ uint64) any {
					if i%19 == 0 {
						return nil
					}
					return float64(i%997) / 7
				}),
			cc(op.name+"/decimal128", op.id, []types.Type{types.New(types.T_decimal128, 30, 4)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal128{B0_63: uint64(i * 104729), B64_127: uint64(i % 3)}
				}),
			cc(op.name+"/varchar", op.id, []types.Type{types.New(types.T_varchar, 80, 0)}, text),
			cc(op.name+"/varbinary", op.id, []types.Type{types.New(types.T_varbinary, 80, 0)}, text),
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
		cc("max_by/varchar", AggIdOfMaxBy, maxByArgs, maxBy),
		cc("max_by_non_null/varchar", AggIdOfMaxByNonNull, maxByArgs, maxBy),
		cc("max_by/fixed", AggIdOfMaxBy,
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
			}),
	)
	// COUNT: the plain and NULL-row forms, COUNT(*), and COUNT(DISTINCT)
	// of one and two columns, over values that repeat within a group.
	repeats := func(a, i int, _ uint64) any {
		if (i+a)%7 == 0 {
			return nil
		}
		return int64((i * (a + 3)) % 40)
	}
	int64s := []types.Type{types.T_int64.ToType()}
	cases = append(cases,
		conformanceCase{name: "count/int64", results: 4, id: AggIdOfCountColumn, args: int64s, gen: ints},
		conformanceCase{name: "count_null_rows/int64", results: 4, id: AggIdOfCountNullRows, args: int64s, gen: ints},
		conformanceCase{name: "count_star", results: 4, id: AggIdOfCountStar, args: int64s, gen: ints},
		conformanceCase{name: "count/varchar", results: 4, id: AggIdOfCountColumn,
			args: []types.Type{types.New(types.T_varchar, 80, 0)}, gen: text},
		conformanceCase{name: "count_distinct/int64", results: 4, id: AggIdOfCountColumn, args: int64s,
			gen: repeats, distinct: true},
		conformanceCase{name: "count_distinct/varchar", results: 4, id: AggIdOfCountColumn,
			args: []types.Type{types.New(types.T_varchar, 80, 0)}, gen: text, distinct: true},
		conformanceCase{name: "count_distinct/two_columns", results: 4, id: AggIdOfCountColumn,
			args: []types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, gen: repeats, distinct: true},
	)
	// SUM and AVG: one case per state kind (native integer and float,
	// integer summed in a decimal, the decimal fast states and the wide
	// decimal state), and DISTINCT, which replays the kept values. Float
	// values are whole, so every summation order gives the same result.
	for _, op := range []struct {
		name string
		id   int64
	}{{"sum", AggIdOfSum}, {"avg", AggIdOfAvg}} {
		cases = append(cases,
			cc(op.name+"/int64", op.id, int64s, ints),
			cc(op.name+"/int32", op.id, []types.Type{types.T_int32.ToType()},
				func(a, i int, _ uint64) any {
					if i%11 == 0 {
						return nil
					}
					return int32(i*7919) - 50000
				}),
			cc(op.name+"/uint16", op.id, []types.Type{types.T_uint16.ToType()},
				func(a, i int, _ uint64) any {
					if i%11 == 0 {
						return nil
					}
					return uint16(i * 31)
				}),
			cc(op.name+"/float64", op.id, []types.Type{types.T_float64.ToType()},
				func(a, i int, _ uint64) any {
					if i%19 == 0 {
						return nil
					}
					return float64(i%997) - 400
				}),
			cc(op.name+"/decimal64", op.id, []types.Type{types.New(types.T_decimal64, 15, 2)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal64(uint64(int64(i*104729) - 1000000))
				}),
			cc(op.name+"/decimal128", op.id, []types.Type{types.New(types.T_decimal128, 30, 4)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal128{B0_63: uint64(i * 104729), B64_127: uint64(i % 3)}
				}),
			cc(op.name+"/decimal128_wide", op.id, []types.Type{types.New(types.T_decimal128, 38, 2)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal128{B0_63: uint64(i * 104729), B64_127: uint64(i % 5)}
				}),
			conformanceCase{name: op.name + "_distinct/int64", results: 4, id: op.id, args: int64s,
				gen: repeats, distinct: true},
			conformanceCase{name: op.name + "_distinct/decimal64", results: 4, id: op.id,
				args: []types.Type{types.New(types.T_decimal64, 15, 2)}, distinct: true,
				gen: func(a, i int, _ uint64) any {
					if i%7 == 0 {
						return nil
					}
					return types.Decimal64(uint64(i % 40))
				}},
		)
	}
	// VAR and STDDEV: native and exact-origin decimal states, and DISTINCT.
	for _, op := range []struct {
		name string
		id   int64
	}{{"var_pop", AggIdOfVarPop}, {"var_samp", AggIdOfVarSample},
		{"stddev_pop", AggIdOfStdDevPop}, {"stddev_samp", AggIdOfStdDevSample}} {
		first := len(cases)
		cases = append(cases,
			cc(op.name+"/int64", op.id, int64s, ints),
			cc(op.name+"/float64", op.id, []types.Type{types.T_float64.ToType()},
				func(a, i int, _ uint64) any {
					if i%19 == 0 {
						return nil
					}
					return float64(i%997) / 7
				}),
			cc(op.name+"/decimal64", op.id, []types.Type{types.New(types.T_decimal64, 15, 2)},
				func(a, i int, _ uint64) any {
					if i%23 == 0 {
						return nil
					}
					return types.Decimal64(uint64(int64(i*104729) - 1000000))
				}),
			conformanceCase{name: op.name + "_distinct/int64", results: 4, id: op.id, args: int64s,
				gen: repeats, distinct: true},
		)
		for i := first; i < len(cases); i++ {
			cases[i].approx = true
		}
	}
	// avg_tw_cache over numeric and decimal arguments, and avg_tw_result
	// over the payloads avg_tw_cache returns. Float sums are of whole
	// values, so every order gives the same sum.
	decimal64 := types.New(types.T_decimal64, 15, 2)
	cases = append(cases,
		cc("avg_tw_cache/int64", AggIdOfAvgTwCache, int64s, ints),
		cc("avg_tw_cache/decimal64", AggIdOfAvgTwCache, []types.Type{decimal64},
			func(a, i int, _ uint64) any {
				if i%23 == 0 {
					return nil
				}
				return types.Decimal64(uint64(int64(i*104729) - 1000000))
			}),
		cc("avg_tw_result/float", AggIdOfAvgTwResult, []types.Type{types.T_char.ToType()},
			func(a, i int, _ uint64) any {
				if i%13 == 0 {
					return nil
				}
				sum, cnt := float64(i%997)-400, int64(i%5+1)
				return append(types.EncodeFloat64(&sum), types.EncodeInt64(&cnt)...)
			}),
		cc("avg_tw_result/decimal", AggIdOfAvgTwResult,
			[]types.Type{AvgTwCacheReturnType([]types.Type{decimal64})},
			func(a, i int, _ uint64) any {
				if i%13 == 0 {
					return nil
				}
				lo, hi, cnt, scale := uint64(i*104729), uint64(0), int64(i%5+1), int32(2)
				b := append(types.EncodeUint64(&lo), types.EncodeUint64(&hi)...)
				b = append(b, types.EncodeInt64(&cnt)...)
				return append(b, types.EncodeInt32(&scale)...)
			}),
	)
	// HLL sketches: APPROX_COUNT, HLL_ADD_AGG in hash versions 2 (int64)
	// and 4 (float64, varchar is version 2), and HLL_MERGE_AGG over
	// one-value sketches.
	sketches := make(map[int64][]byte)
	oneValueSketch := func(a, i int, _ uint64) any {
		// A sketch is 16 KiB: keep the input to about 40 MiB.
		if i%8 != 0 {
			return nil
		}
		v := int64(i % 997)
		if b, ok := sketches[v]; ok {
			return b
		}
		sketch, err := newHLLSketch(mpool.MustNewZero(), nil, hllVersion)
		if err != nil {
			panic(err)
		}
		defer sketch.Free()
		sketch.Insert(types.EncodeInt64(&v))
		b, err := sketch.MarshalBinary()
		if err != nil {
			panic(err)
		}
		sketches[v] = b
		return b
	}
	cases = append(cases,
		conformanceCase{name: "approx_count/int64", results: 2, id: AggIdOfApproxCount, args: int64s, gen: ints},
		conformanceCase{name: "approx_count/varchar", results: 2, id: AggIdOfApproxCount,
			args: []types.Type{types.New(types.T_varchar, 80, 0)}, gen: text},
		cc("hll_add/int64", AggIdOfHllAdd, int64s, ints),
		cc("hll_add/float64", AggIdOfHllAdd, []types.Type{types.T_float64.ToType()},
			func(a, i int, _ uint64) any {
				if i%19 == 0 {
					return nil
				}
				return float64(i%997) / 7
			}),
		conformanceCase{name: "hll_merge/varbinary", results: 2, id: AggIdOfHllMerge,
			args: []types.Type{types.T_varbinary.ToType()}, gen: oneValueSketch},
	)
	// Bitmaps: positions in [0, 32767] and the encoded bitmaps of a few
	// positions each.
	positions := func(a, i int, _ uint64) any {
		if i%13 == 0 {
			return nil
		}
		return uint64((i * 7919) % 32768)
	}
	wires := make(map[int][]byte)
	smallBitmaps := func(a, i int, _ uint64) any {
		if i%11 == 0 {
			return nil
		}
		key := i % 509
		if b, ok := wires[key]; ok {
			return b
		}
		b, err := makeBmp(mpool.MustNewZero(), nil)
		if err != nil {
			panic(err)
		}
		defer b.Free()
		for k := range key%5 + 1 {
			if err = b.add(uint32((key*131 + k*65537) % (1 << 20))); err != nil {
				panic(err)
			}
		}
		wire, err := b.MarshalBinary()
		if err != nil {
			panic(err)
		}
		wires[key] = wire
		return wire
	}
	cases = append(cases,
		cc("bitmap_construct/uint64", AggIdOfBitmapConstruct, []types.Type{types.T_uint64.ToType()}, positions),
		cc("bitmap_or/varbinary", AggIdOfBitmapOr, []types.Type{types.T_varbinary.ToType()}, smallBitmaps),
	)
	// Groups hold too few rows for a sketch to compact, so the percentile
	// is exact and the same in any order; one or a few groups compact, in
	// the same row order as their references.
	floats := func(a, i int, _ uint64) any {
		if i%17 == 0 {
			return nil
		}
		return float64((i*7919)%10007) / 7
	}
	decimals := func(a, i int, _ uint64) any {
		if i%17 == 0 {
			return nil
		}
		return types.Decimal128{B0_63: uint64((i * 7919) % 100003)}
	}
	approxPercentile := func(name string, arg types.Type, gen func(a, i int, g uint64) any, config []byte) conformanceCase {
		tc := cc(name, AggIdOfApproxPercentile, []types.Type{arg}, gen)
		tc.config = config
		return tc
	}
	cases = append(cases,
		approxPercentile("approx_percentile/float64", types.T_float64.ToType(), floats, []byte("0.3")),
		approxPercentile("approx_percentile/float64/desc", types.T_float64.ToType(), floats,
			EncodeApproxPercentileConfig([]byte("0.9"), true)),
		approxPercentile("approx_percentile/decimal128", types.New(types.T_decimal128, 20, 2), decimals, []byte("0.5")),
	)
	// MEDIAN keeps its arguments (SavedArgs).
	medianDistinct := cc("median/int64/distinct", AggIdOfMedian, int64s, ints)
	medianDistinct.distinct = true
	cases = append(cases,
		cc("median/int64", AggIdOfMedian, int64s, ints),
		cc("median/float64", AggIdOfMedian, []types.Type{types.T_float64.ToType()}, floats),
		cc("median/decimal64", AggIdOfMedian, []types.Type{types.New(types.T_decimal64, 12, 2)},
			func(a, i int, _ uint64) any {
				if i%17 == 0 {
					return nil
				}
				return types.Decimal64((i * 7919) % 100003)
			}),
		cc("median/decimal128", AggIdOfMedian, []types.Type{types.New(types.T_decimal128, 20, 2)}, decimals),
		medianDistinct,
	)
	// VECTOR_MATMUL: the top 2 ids per group by score against two queries;
	// ties order by id, so any order of rows and partial states agrees.
	cells := make([][]byte, 97)
	for c := range cells {
		row := []float32{float32(c % 7), float32(c % 5), float32(c % 3), 1}
		cell, err := types.AppendBlockScaled(nil, types.BlockScaledMXFP8, row)
		require.NoError(t, err)
		cells[c] = cell
	}
	matmul := cc("vector_matmul/int64", AggIdOfVectorMatmul,
		[]types.Type{types.T_int64.ToType(), vmVecType()},
		func(a, i int, _ uint64) any {
			if i%19 == 0 {
				return nil
			}
			if a == 0 {
				return int64(i)
			}
			return cells[i%97]
		})
	matmul.config = vmConfig(2, [][]float32{{1, 0, 0, 0}, {0, 1, 1, 0}})
	cases = append(cases, matmul)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) { runConformance(t, tc) })
	}
}

// cc is a conformanceCase of a plain aggregate.
func cc(name string, id int64, args []types.Type, gen func(a, i int, g uint64) any) conformanceCase {
	return conformanceCase{name: name, id: id, args: args, gen: gen}
}

// conformanceRowKey is the argument tuple of row i, and false when an
// argument is NULL.
func conformanceRowKey(args []*vector.Vector, i int) (string, bool) {
	var key []byte
	for _, v := range args {
		if v.IsNull(uint64(i)) {
			return "", false
		}
		raw := v.GetRawBytesAt(i)
		key = binary.AppendUvarint(key, uint64(len(raw)))
		key = append(key, raw...)
	}
	return string(key), true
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
			value := tc.gen(a, i, groups[i])
			if err := vector.AppendAny(args[a], value, value == nil, mp); err != nil {
				t.Fatalf("argument %d row %d: %v", a, i, err)
			}
		}
	}
	defer func() {
		for _, v := range args {
			v.Free(mp)
		}
	}()

	newExec := func() AggFuncExec {
		exec, err := MakeAgg(mp, tc.id, tc.distinct, tc.args...)
		require.NoError(t, err)
		if tc.config != nil {
			require.NoError(t, exec.Configure(tc.config))
		}
		return exec
	}
	grownTo := func(n int) AggFuncExec {
		exec := newExec()
		require.NoError(t, exec.GroupGrow(n))
		return exec
	}
	grown := func() AggFuncExec { return grownTo(conformanceGroups) }
	// fillReference fills ref one row at a time, by groupOf. Under DISTINCT
	// ref is the plain aggregate, given the first row of each group and
	// argument tuple.
	fillReference := func(ref AggFuncExec, groupOf func(i int) uint64) {
		type tuple struct {
			group uint64
			key   string
		}
		seen := map[tuple]struct{}{}
		for i := range groups {
			g := groupOf(i)
			if g == GroupNotMatched {
				continue
			}
			if tc.distinct {
				key, ok := conformanceRowKey(args, i)
				if !ok {
					continue
				}
				entry := tuple{g, key}
				if _, dup := seen[entry]; dup {
					continue
				}
				seen[entry] = struct{}{}
			}
			if err := ref.Fill(int(g-1), i, args); err != nil {
				t.Fatalf("Fill group %d row %d: %v", g, i, err)
			}
		}
	}
	reference := func(n int, groupOf func(i int) uint64) []conformanceValue {
		ref, err := MakeAgg(mp, tc.id, false, tc.args...)
		require.NoError(t, err)
		if tc.config != nil {
			require.NoError(t, ref.Configure(tc.config))
		}
		require.NoError(t, ref.GroupGrow(n))
		fillReference(ref, groupOf)
		rows := make([]conformanceValue, 0, n)
		flushConformance(t, ref, func(typ types.T, null bool, raw []byte) {
			rows = append(rows, conformanceValue{typ, null, string(raw)})
		})
		return rows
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
	want := reference(conformanceGroups, func(i int) uint64 { return groups[i] })
	require.Len(t, want, conformanceGroups)
	if tc.distinct {
		filled := grown()
		fillReference(filled, func(i int) uint64 { return groups[i] })
		tc.requireRows(t, want, filled, "Fill")
	}
	distinct := map[conformanceValue]struct{}{}
	for _, row := range want {
		distinct[row] = struct{}{}
	}
	results := tc.results
	if results == 0 {
		results = 16
	}
	require.GreaterOrEqual(t, len(distinct), results,
		"the generated input must give groups different results")

	batched := grown()
	batchFill(batched, func(int) bool { return true })
	tc.requireRows(t, want, batched, "BatchFill")

	// One group: BulkFill takes every row.
	{
		wantOne := reference(1, func(int) uint64 { return 1 })
		bulk := grownTo(1)
		require.NoError(t, bulk.BulkFill(0, args))
		tc.requireRows(t, wantOne, bulk, "BulkFill")
	}

	// A few groups, as a group operator fills them with its row counts
	// (RowCountFiller), where the aggregate takes them.
	{
		const few = 12
		fewGroups := make([]uint64, len(groups))
		for i, g := range groups {
			fewGroups[i] = GroupNotMatched
			if g != GroupNotMatched {
				fewGroups[i] = (g-1)%few + 1
			}
		}
		wantFew := reference(few, func(i int) uint64 { return fewGroups[i] })
		counted := grownTo(few)
		var counts [RowCountSlots]int64
		for start := 0; start < conformanceRows; start += hashmap.UnitLimit {
			unit := fewGroups[start:min(start+hashmap.UnitLimit, conformanceRows)]
			if filler, ok := counted.(RowCountFiller); ok && TakesRowCounts(counted) {
				require.True(t, CountGroupRows(&counts, unit))
				require.NoError(t, filler.BatchFillCounted(start, unit, args, &counts))
			} else {
				require.NoError(t, counted.BatchFill(start, unit, args))
			}
		}
		tc.requireRows(t, wantFew, counted, "BatchFillCounted")
	}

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
	tc.requireRows(t, want, target, "BatchMerge")

	// Under an allocation account, as Group runs it: preflight reserves what
	// the batch will take, so BatchFill and BatchMerge allocate nothing more.
	{
		// An Object state allocates per group: room for two state chunks
		// of 16 KiB sketches in each of three executors.
		registry, account, allocation := newSizedTestAggregateAllocation(t, 1<<16, 1<<30)
		accounted := func() AggFuncExec {
			exec, err := MakeGroupAgg(mp, tc.id, tc.distinct, allocation, tc.config, tc.args...)
			require.NoError(t, err)
			require.NoError(t, exec.GroupGrow(conformanceGroups))
			return exec
		}
		target := accounted()
		// A narrow decimal sum state widens when a sum leaves int64, and
		// preflight does not reserve the wide chunk; that predates the
		// definitions (phase 0 executors widen past preflight the same way).
		widens := target.(*groupAggExec).def.Props.NarrowState
		withinPreflight := func(what string, preflight func() error, run func() error) {
			require.NoError(t, preflight(), what+" preflight")
			used := account.Snapshot().Used
			require.NoError(t, run(), what)
			if !widens {
				require.Equal(t, used, account.Snapshot().Used, what+" allocated past its preflight")
			}
		}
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
		tc.requireRows(t, want, target, "accounted")
		require.NoError(t, target.(AllocationAccountOwner).ClearAllocationAccount(allocation))
		finishTestAggregateAllocation(t, registry, account)
	}

	// Intermediate codec, one chunk at a time, as Group sends partials.
	source := grown()
	batchFill(source, func(int) bool { return true })

	for start := 0; start < len(want); start += AggBatchSize {
		chunk := start / AggBatchSize
		expected := want[start:min(start+AggBatchSize, len(want))]
		var wire bytes.Buffer
		require.NoError(t, source.SaveIntermediateResultOfChunk(chunk, &wire))
		restored := newExec()
		require.NoError(t, restored.UnmarshalFromReader(bytes.NewReader(wire.Bytes()), mp))
		tc.requireRows(t, expected, restored, "intermediate codec")
	}

	// Spill codec, selected rows of each chunk.
	spillSource, ok := source.(SpillStateCodec)
	require.True(t, ok)

	for start := 0; start < len(want); start += AggBatchSize {
		chunk := start / AggBatchSize
		expected := want[start:min(start+AggBatchSize, len(want))]
		rows := make([]int64, len(expected))
		for r := range rows {
			rows[r] = int64(r)
		}
		var spill bytes.Buffer
		require.NoError(t, spillSource.SaveSpillIntermediateRows(chunk, rows, &spill))
		restored := newExec().(SpillStateCodec)
		require.NoError(t, restored.UnmarshalSpillFromReader(bytes.NewReader(spill.Bytes()), mp))
		tc.requireRows(t, expected, restored.(AggFuncExec), "spill codec")
	}
	source.Free()
}

// Only the reference needs an owned copy. Compare every other path while
// its vectors are live, including large binary sketches and SQL NULLs.
type conformanceValue struct {
	typ  types.T
	null bool
	raw  string
}

func (tc conformanceCase) requireRows(t *testing.T, want []conformanceValue, exec AggFuncExec, what string) {
	t.Helper()
	i := 0
	flushConformance(t, exec, func(typ types.T, null bool, raw []byte) {
		if i >= len(want) {
			t.Fatalf("%s: unexpected row %d", what, i)
		}
		w := want[i]
		if typ != w.typ || null != w.null {
			t.Fatalf("%s row %d: expected %v (null=%t), got %v (null=%t)", what, i, w.typ, w.null, typ, null)
		}
		if string(raw) != w.raw {
			if tc.approx && typ == types.T_float64 {
				require.InEpsilon(t, types.DecodeFloat64([]byte(w.raw)), types.DecodeFloat64(raw), 1e-9, "%s row %d", what, i)
			} else {
				require.Equal(t, w.raw, string(raw), "%s row %d", what, i)
			}
		}
		i++
	})
	require.Equal(t, len(want), i, what)
}

func flushConformance(t *testing.T, exec AggFuncExec, visit func(types.T, bool, []byte)) {
	t.Helper()
	defer exec.Free()
	results, err := exec.Flush()
	require.NoError(t, err)
	defer func() {
		for _, v := range results {
			v.Free(v.MPool())
		}
	}()
	for _, v := range results {
		for i := 0; i < v.Length(); i++ {
			null := v.IsNull(uint64(i))
			var raw []byte
			if !null {
				raw = v.GetRawBytesAt(i)
			}
			visit(v.GetType().Oid, null, raw)
		}
	}
}

// An Object state takes DISTINCT only when DISTINCT does not change it.
func TestObjectStateRejectsDistinct(t *testing.T) {
	def, err := bitmapDef("objects", []types.Type{types.T_uint64.ToType()},
		bitmapConstructStep, nil, nil)
	require.NoError(t, err)
	_, err = newGroupAggExec(mpool.MustNewZero(), AggIdOfBitmapConstruct, def, true)
	require.ErrorContains(t, err, "objects in distinct mode")
	def.Props.DistinctInsensitive = true
	exec, err := newGroupAggExec(mpool.MustNewZero(), AggIdOfBitmapConstruct, def, true)
	require.NoError(t, err)
	require.False(t, exec.IsDistinct())
	exec.Free()
}
