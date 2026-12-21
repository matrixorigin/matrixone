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

package mergecte

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// appendInteger appends v, cut to the width of the type.
func appendInteger(t testing.TB, vec *vector.Vector, v int64, null bool, mp *mpool.MPool) {
	var err error
	// typeswitch:partial the integer key types of the tests
	switch vec.GetType().Oid {
	case types.T_bool:
		err = vector.AppendFixed(vec, v&1 == 1, null, mp)
	case types.T_int8:
		err = vector.AppendFixed(vec, int8(v), null, mp)
	case types.T_int16:
		err = vector.AppendFixed(vec, int16(v), null, mp)
	case types.T_int32:
		err = vector.AppendFixed(vec, int32(v), null, mp)
	case types.T_int64:
		err = vector.AppendFixed(vec, v, null, mp)
	case types.T_uint64:
		err = vector.AppendFixed(vec, uint64(v), null, mp)
	case types.T_date:
		err = vector.AppendFixed(vec, types.Date(v), null, mp)
	default:
		t.Fatalf("no test values for %s", vec.GetType().Oid)
	}
	require.NoError(t, err)
}

// rowKey identifies row i of vecs by its bytes, NULL apart.
func rowKey(vecs []*vector.Vector, i int) string {
	key := ""
	for _, vec := range vecs {
		if vec.IsNull(uint64(i)) {
			key += "N|"
		} else {
			key += fmt.Sprintf("%x|", vec.GetRawBytesAt(i))
		}
	}
	return key
}

// The rows of several integer columns are kept once each, in the order they
// come in, whichever columns are NULL.
func TestMergeCTEDistinctPackedKeys(t *testing.T) {
	extremes := []int64{0, 1, -1, math.MinInt64, math.MaxInt64, math.MaxUint32, math.MaxUint32 + 1, 1 << 32}
	for _, oids := range [][]types.T{
		{types.T_int64, types.T_int64},
		{types.T_int32, types.T_int32},
		{types.T_int64, types.T_int8, types.T_int64},
		{types.T_uint64, types.T_bool, types.T_date, types.T_int16},
	} {
		t.Run(fmt.Sprint(oids), func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
			stopWorkersOnFailure(t, arg)
			rnd := rand.New(rand.NewSource(1))
			// The second execution must not remember the rows of the first.
			for range 2 {
				require.NoError(t, arg.Prepare(proc))
				seen := make(map[string]bool)
				var want []string
				add := func(bat *batch.Batch) {
					added := false
					for i := range bat.RowCount() {
						if key := rowKey(bat.Vecs, i); !seen[key] {
							seen[key], added = true, true
							want = append(want, key)
						}
					}
					got, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
					require.NoError(t, err)
					require.Equal(t, added, got)
					bat.Clean(proc.Mp())
				}
				// Few values per column, so that rows repeat within a batch
				// and across batches, and every column is sometimes NULL.
				random := func(rows, nulls int) *batch.Batch {
					bat := batch.NewWithSize(len(oids))
					for c, oid := range oids {
						bat.Vecs[c] = vector.NewVec(oid.ToType(), proc.Mp())
						for range rows {
							v := extremes[rnd.Intn(len(extremes))] + int64(rnd.Intn(3))
							appendInteger(t, bat.Vecs[c], v, nulls > 0 && rnd.Intn(nulls) == 0, proc.Mp())
						}
					}
					bat.SetRowCount(rows)
					return bat
				}
				for _, shape := range []struct{ rows, nulls int }{{3, 0}, {2*hashmap.UnitLimit + 3, 0}, {8192, 5}, {8192, 2}, {300, 1}} {
					add(random(shape.rows, shape.nulls))
					if len(oids) == 2 {
						require.NotNil(t, arg.ctr.keys, "a pair may start as a bit matrix")
					} else {
						require.IsType(t, &packedKeys{}, arg.ctr.keys)
					}
				}
				// Constant columns, NULL or not.
				bat := batch.NewWithSize(len(oids))
				for c, oid := range oids {
					if c%2 == 0 || oid != types.T_int64 {
						bat.Vecs[c] = vector.NewConstNull(oid.ToType(), 4, proc.Mp())
						continue
					}
					var err error
					bat.Vecs[c], err = vector.NewConstFixed(oid.ToType(), int64(7), 4, proc.Mp())
					require.NoError(t, err)
				}
				bat.SetRowCount(4)
				add(bat)

				var got []string
				for _, bat := range arg.ctr.bats {
					for i := range bat.RowCount() {
						got = append(got, rowKey(bat.Vecs, i))
					}
				}
				require.Equal(t, want, got)
				arg.Reset(proc, false, nil)
			}
			arg.Free(proc, false, nil)
			arg.Release()
			proc.Free()
			require.Zero(t, proc.Mp().CurrNB())
		})
	}
}

// Wide keys tell every NULL column apart: rows that differ only in which of
// columns 9 and 10 is NULL are two rows, also across batches.
func TestMergeCTEDistinctWideNullableKeys(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
	stopWorkersOnFailure(t, arg)
	require.NoError(t, arg.Prepare(proc))
	const columns = 10
	type cell struct {
		value int16
		null  bool
	}
	batchOf := func(rows ...[columns]cell) *batch.Batch {
		bat := batch.NewWithSize(columns)
		for c := range columns {
			bat.Vecs[c] = vector.NewVec(types.T_int16.ToType(), proc.Mp())
			for _, row := range rows {
				require.NoError(t, vector.AppendFixed(bat.Vecs[c], row[c].value, row[c].null, proc.Mp()))
			}
		}
		bat.SetRowCount(len(rows))
		return bat
	}
	row := func(tail ...cell) (r [columns]cell) {
		for c := range columns - 2 {
			r[c] = cell{value: 1}
		}
		r[columns-2], r[columns-1] = tail[0], tail[1]
		return r
	}
	null, seven := cell{null: true}, cell{value: 7}
	var kept []string
	add := func(bat *batch.Batch) {
		_, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		bat.Clean(proc.Mp())
	}
	add(batchOf(row(null, seven), row(seven, null), row(null, seven)))
	require.IsType(t, &packedKeys{}, arg.ctr.keys)
	add(batchOf(row(seven, null), row(null, null), row(seven, seven), row(null, seven)))
	add(batchOf(row(null, null), row(seven, seven)))
	for _, bat := range arg.ctr.bats {
		for i := range bat.RowCount() {
			kept = append(kept, rowKey(bat.Vecs, i))
		}
	}
	require.Len(t, kept, 4, "(NULL, 7), (7, NULL), (NULL, NULL) and (7, 7) once each")
	require.Len(t, slices.Compact(slices.Sorted(slices.Values(kept))), 4)
	arg.Free(proc, false, nil)
	arg.Release()
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
}

// The pairs of a closure: from each source, the vertices reached so far.
// Dense: 100 sources over 62,000 vertices. Sparse: each source has about one
// target. One source: a closure from one start over 4,000,000 vertices. With
// phase, a third column of one value, as in ANY SHORTEST. Short: 20 batches
// from one source. Same generation: the rows of that recursion over a tree of
// 4 generations of 1,000 vertices below one root. Reach: everyone reachable
// from 100 sources over 10,000 vertices of 8 out-edges, step by step, with
// large ids. Rows: the table for any row; packed: packed keys; matrix: the bit
// matrix, which moves to packed keys when sparse. Serial runs on one worker,
// parallel on as many as the operator takes.
func BenchmarkMergeCTEDistinctPairs(b *testing.B) {
	proc := testutil.NewProc(b)
	for _, shape := range []struct {
		name              string
		sources, vertices int64
		phase             bool
		batches, passes   int
		generations       int
	}{
		{"dense-repeated", 100, 62_000, false, 600, 8, 0},
		{"dense", 100, 62_000, false, 600, 1, 0},
		{"sparse", 4_000_000, 4_000_000, false, 600, 1, 0},
		{"one-source", 1, 4_000_000, false, 600, 1, 0},
		{"dense-phase", 100, 62_000, true, 600, 1, 0},
		{"short", 1, 62_000, false, 20, 1, 0},
		{"same-generation", 0, 0, false, 0, 1, 4},
		{"reach", 100, 10000, false, 0, 1, 0},
	} {
		rnd := rand.New(rand.NewSource(1))
		var input []*batch.Batch
		newBatch := func() *batch.Batch {
			bat := batch.NewWithSize(2)
			if shape.phase {
				bat = batch.NewWithSize(3)
				bat.Vecs[2] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			}
			bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			bat.Vecs[1] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			input = append(input, bat)
			return bat
		}
		if shape.generations > 0 || shape.name == "reach" {
			var rows [][2]int64
			if shape.name == "reach" {
				rows = reach(int(shape.sources), int(shape.vertices), 8, 0)
			} else {
				rows = sameGeneration(shape.generations, 1000)
			}
			for start := 0; start < len(rows); start += 8192 {
				bat := newBatch()
				for _, row := range rows[start:min(start+8192, len(rows))] {
					appendInteger(b, bat.Vecs[0], row[0], false, proc.Mp())
					appendInteger(b, bat.Vecs[1], row[1], false, proc.Mp())
				}
				bat.SetRowCount(bat.Vecs[0].Length())
			}
		} else {
			for range shape.batches {
				bat := newBatch()
				for range 8192 {
					appendInteger(b, bat.Vecs[0], rnd.Int63n(shape.sources)*0x7654321+3, false, proc.Mp())
					appendInteger(b, bat.Vecs[1], rnd.Int63n(shape.vertices)*0x1234567+17, false, proc.Mp())
					if shape.phase {
						appendInteger(b, bat.Vecs[2], 1, false, proc.Mp())
					}
				}
				bat.SetRowCount(8192)
			}
		}
		rows := 0
		for _, bat := range input {
			rows += bat.RowCount()
		}
		tables := []string{"rows", "packed", "matrix"}
		if shape.phase || !hashtable.Int64BatchHashExact {
			tables = tables[:2]
		}
		for _, table := range tables {
			for _, workers := range []int{1, 0} {
				name := shape.name + "/" + table + "/serial"
				if workers == 0 {
					name = shape.name + "/" + table + "/parallel"
				}
				b.Run(name, func(b *testing.B) {
					arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
					stopWorkersOnFailure(b, arg)
					arg.ctr.dedupWorkers = workers
					var size int64
					for range b.N {
						require.NoError(b, arg.Prepare(proc))
						var keys keySet
						var err error
						switch table {
						case "rows":
							keys, err = newRowKeys(proc, &arg.ctr)
						case "packed":
							keys, err = newPackedKeys(proc, &arg.ctr)
						}
						require.NoError(b, err)
						if keys != nil {
							arg.ctr.keys = keys
						}
						for range shape.passes {
							for _, bat := range input {
								if _, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat); err != nil {
									b.Fatal(err)
								}
							}
						}
						size = arg.ctr.keys.size()
						arg.Reset(proc, false, nil)
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(shape.passes*rows), "ns/row")
					b.ReportMetric(float64(size)/(1<<20), "MiB")
					arg.Free(proc, false, nil)
				})
			}
		}
		for _, bat := range input {
			bat.Clean(proc.Mp())
		}
	}
}
