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
	"math"
	"math/rand"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

// collideIntHashes ignores the input pointer and maps every key to zero.
func collideIntHashes[P any](_ P, hashes *uint64, n int) {
	clear(util.UnsafeSlice[uint64](util.UnsafePointer(hashes), n))
}

func TestMergeCTEIntHashCollision(t *testing.T) {
	hash, exact := hashtable.Int64BatchHash, hashtable.Int64BatchHashExact
	t.Cleanup(func() {
		hashtable.Int64BatchHash, hashtable.Int64BatchHashExact = hash, exact
	})
	hashtable.Int64BatchHashExact = false
	hashtable.Int64BatchHash = collideIntHashes

	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &MergeCTE{NodeCnt: 1, Distinct: true}
	t.Cleanup(func() {
		freeMergeCTEChildren(arg, proc, true)
		arg.Free(proc, true, nil)
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{1}, false),
	}))
	arg.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{
		makeMergeCTEDepthBatch(t, proc, []int64{2, 1}, false),
		makeMergeCTEDepthBatch(t, proc, []int64{0}, true),
	}))

	require.NoError(t, arg.Prepare(proc))
	rows, err := runMergeCTEDepth(t, arg, proc)
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, rows)
}

// The rows of a single integer column are kept once each, NULL included, in
// the order they come in.
func TestMergeCTEDistinctIntegerKey(t *testing.T) {
	testIntegerKey(t, types.T_bool, []bool{false, true})
	testIntegerKey(t, types.T_int8, []int8{0, 1, -1, math.MinInt8, math.MaxInt8})
	testIntegerKey(t, types.T_int16, []int16{0, 1, -1, math.MinInt16, math.MaxInt16})
	testIntegerKey(t, types.T_int32, []int32{0, 1, -1, math.MinInt32, math.MaxInt32})
	testIntegerKey(t, types.T_int64, []int64{0, 1, -1, math.MinInt64, math.MaxInt64, math.MaxUint32 + 1})
	testIntegerKey(t, types.T_uint8, []uint8{0, 1, math.MaxUint8})
	testIntegerKey(t, types.T_uint16, []uint16{0, 1, math.MaxUint16})
	testIntegerKey(t, types.T_uint32, []uint32{0, 1, math.MaxUint32})
	testIntegerKey(t, types.T_uint64, []uint64{0, 1, math.MaxUint64, math.MaxUint32 + 1})
	testIntegerKey(t, types.T_date, []types.Date{0, 1, -1, 20000})
	testIntegerKey(t, types.T_time, []types.Time{0, 1, -1, 86_400_000_000})
	testIntegerKey(t, types.T_datetime, []types.Datetime{0, 1, 63_000_000_000_000_000})
	testIntegerKey(t, types.T_timestamp, []types.Timestamp{0, 1, 63_000_000_000_000_000})
}

func testIntegerKey[T comparable](t *testing.T, oid types.T, values []T) {
	type key struct {
		value T
		null  bool
	}
	t.Run(oid.String(), func(t *testing.T) {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
		stopWorkersOnFailure(t, arg)
		rnd := rand.New(rand.NewSource(1))
		// The second execution must not remember the rows of the first.
		for range 2 {
			require.NoError(t, arg.Prepare(proc))
			seen := make(map[key]bool)
			var want []key
			add := func(vec *vector.Vector, rows []key) {
				added := false
				for _, row := range rows {
					if !seen[row] {
						seen[row], added = true, true
						want = append(want, row)
					}
				}
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vec
				bat.SetRowCount(len(rows))
				got, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
				require.NoError(t, err)
				require.Equal(t, added, got)
				bat.Clean(proc.Mp())
			}
			repeat := func(row key, n int) []key {
				rows := make([]key, n)
				for i := range rows {
					rows[i] = row
				}
				return rows
			}

			vec, err := vector.NewConstFixed(oid.ToType(), values[1], 3, proc.Mp())
			require.NoError(t, err)
			add(vec, repeat(key{value: values[1]}, 3))
			require.IsType(t, &intKeys{}, arg.ctr.keys)
			// More rows than the table takes at once, NULL among them.
			for _, nulls := range []int{0, 5, 1} {
				vec = vector.NewVec(oid.ToType(), proc.Mp())
				rows := make([]key, 2*hashmap.UnitLimit+3)
				for i := range rows {
					if nulls > 0 && rnd.Intn(nulls) == 0 {
						rows[i].null = true
					} else {
						rows[i].value = values[rnd.Intn(len(values))]
					}
					require.NoError(t, vector.AppendFixed(vec, rows[i].value, rows[i].null, proc.Mp()))
				}
				add(vec, rows)
			}
			add(vector.NewConstNull(oid.ToType(), 4, proc.Mp()), repeat(key{null: true}, 4))

			var got []key
			for _, bat := range arg.ctr.bats {
				for i, value := range vector.MustFixedColWithTypeCheck[T](bat.Vecs[0]) {
					if bat.Vecs[0].IsNull(uint64(i)) {
						got = append(got, key{null: true})
					} else {
						got = append(got, key{value: value})
					}
				}
			}
			require.Equal(t, want, got)
			require.Contains(t, got, key{null: true})
			arg.Reset(proc, false, nil)
		}
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
}

// Types whose equal values can differ in their bytes, or that are longer than
// 8 bytes, keep the table for any row, alone or with an integer, and so do
// integers of more than 192 bits together.
func TestMergeCTEDistinctOtherKeys(t *testing.T) {
	for _, oids := range [][]types.T{
		{types.T_float64}, {types.T_float32}, {types.T_varchar}, {types.T_char}, {types.T_decimal64}, {types.T_decimal128},
		{types.T_int64, types.T_varchar}, {types.T_float64, types.T_int64},
		{types.T_int64, types.T_int64, types.T_int64, types.T_int8},
	} {
		proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
		arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
		stopWorkersOnFailure(t, arg)
		require.NoError(t, arg.Prepare(proc))
		bat := batch.NewWithSize(len(oids))
		for i, oid := range oids {
			bat.Vecs[i] = vector.NewConstNull(oid.ToType(), 2, proc.Mp())
		}
		bat.SetRowCount(2)
		added, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat)
		require.NoError(t, err)
		require.True(t, added)
		require.Equal(t, 1, arg.ctr.bats[0].RowCount())
		require.IsType(t, &rowKeys{}, arg.ctr.keys)
		bat.Clean(proc.Mp())
		arg.Free(proc, false, nil)
		arg.Release()
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	}
}

// A step over a dense graph: 3.9 million rows, 62,000 of them new. Sequence:
// 262,144 consecutive integers, all new. Serial runs on one worker, parallel
// on as many as the operator takes.
func BenchmarkMergeCTEDistinctIntegerKey(b *testing.B) {
	proc := testutil.NewProc(b)
	for _, shape := range []struct {
		name    string
		batches int
		value   func(rnd *rand.Rand, row int) int64
	}{
		{"dense", 476, func(rnd *rand.Rand, _ int) int64 { return rnd.Int63n(62_000) * 0x1234567 }},
		{"sequence", 32, func(_ *rand.Rand, row int) int64 { return int64(row) }},
	} {
		rnd := rand.New(rand.NewSource(1))
		input := make([]*batch.Batch, shape.batches)
		for n := range input {
			input[n] = batch.NewWithSize(1)
			input[n].Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			for i := range 8192 {
				require.NoError(b, vector.AppendFixed(input[n].Vecs[0], shape.value(rnd, n*8192+i), false, proc.Mp()))
			}
			input[n].SetRowCount(8192)
		}
		for _, workers := range []int{1, 0} {
			name := shape.name + "/serial"
			if workers == 0 {
				name = shape.name + "/parallel"
			}
			b.Run(name, func(b *testing.B) {
				arg := NewArgument().WithNodeCnt(1).WithDistinct(true)
				stopWorkersOnFailure(b, arg)
				arg.ctr.dedupWorkers = workers
				for range b.N {
					require.NoError(b, arg.Prepare(proc))
					for _, bat := range input {
						if _, err := arg.ctr.addBatch(proc, arg.OpAnalyzer, bat); err != nil {
							b.Fatal(err)
						}
					}
					arg.Reset(proc, false, nil)
				}
				arg.Free(proc, false, nil)
			})
		}
		for _, bat := range input {
			bat.Clean(proc.Mp())
		}
	}
}
