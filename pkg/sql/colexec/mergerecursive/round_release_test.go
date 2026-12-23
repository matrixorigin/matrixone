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

package mergerecursive

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// runRounds feeds rounds of batches, each round closed by a marker, through
// the operator. After each round it checks that the operator holds exact
// copies of that round's batches and nothing else, with their charge (#35744).
// check sees every data batch the operator returns.
func runRounds(t *testing.T, proc *process.Process, rounds [][]*batch.Batch, check func(round int, bat *batch.Batch)) []uint64 {
	var input []*batch.Batch
	for _, round := range rounds {
		input = append(input, round...)
		marker := batch.NewWithSize(1)
		marker.Vecs[0] = vector.NewVec(*round[0].Vecs[0].GetType(), round[0].Vecs[0].MPool())
		marker.SetLast()
		input = append(input, marker)
	}
	// What the copies of each round take, as the operator copies them.
	exact := make([]uint64, len(rounds))
	for i, round := range rounds {
		for _, bat := range round {
			dup, err := bat.Dup(proc.Mp())
			require.NoError(t, err)
			exact[i] += uint64(dup.Allocated())
			dup.Clean(proc.Mp())
		}
	}

	arg := &MergeRecursive{}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	require.NoError(t, arg.Prepare(proc))
	retained := make([]uint64, len(rounds))
	for i, round := range rounds {
		for range round {
			result, err := arg.Call(proc)
			require.NoError(t, err)
			require.False(t, result.Batch.Last())
			check(i, result.Batch)
		}
		result, err := arg.Call(proc)
		require.NoError(t, err)
		require.True(t, result.Batch.Last(), "round %d ends with its marker", i)
		require.Len(t, arg.ctr.freeBats, len(round)+1, "round %d", i)
		retained[i] = arg.ctr.memory.Retained()
		require.Equal(t, exact[i], retained[i], "round %d", i)
	}
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Nil(t, result.Batch)
	require.Equal(t, vm.ExecStop, result.Status)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	return retained
}

// Rounds of different sizes, among them one much larger round followed by
// small ones: every value arrives intact and in order, and the large round is
// freed once a small round follows it.
func TestMergeRecursiveFreesEachRound(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1 << 30), nil })
	source := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(source) })
	counts := []int{3, 1, 4, 2, 12, 1, 1, 1}
	rounds := make([][]*batch.Batch, len(counts))
	next := int64(0)
	for i, n := range counts {
		for range n {
			// Later rounds have longer batches.
			values := make([]int64, 300*(i+1))
			for j := range values {
				values[j] = next
				next++
			}
			bat := batch.NewWithSize(1)
			bat.Vecs[0] = testutil.NewInt64Vector(len(values), types.T_int64.ToType(), source, false, nil, values)
			bat.SetRowCount(len(values))
			rounds[i] = append(rounds[i], bat)
		}
	}
	want := int64(0)
	retained := runRounds(t, proc, rounds, func(round int, bat *batch.Batch) {
		got := vector.MustFixedColNoTypeCheck[int64](bat.Vecs[0])
		require.Len(t, got, 300*(round+1))
		for _, v := range got {
			require.Equal(t, want, v)
			want++
		}
	})
	require.Equal(t, next, want)
	require.Less(t, retained[5]*4, retained[4])
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
	require.Zero(t, source.CurrNB())
}

// Strings whose capacity a vector filled in place would round up past exact
// copies: each round is charged only for exact copies of its own rows.
func TestMergeRecursiveChargesExactCopies(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1 << 30), nil })
	source := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(source) })
	widths := []int{4800, 9153, 1024, 9152, 30000, 1}
	rounds := make([][]*batch.Batch, len(widths))
	for i, width := range widths {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", width)}, nil, source)
		bat.SetRowCount(1)
		rounds[i] = []*batch.Batch{bat}
	}
	runRounds(t, proc, rounds, func(round int, bat *batch.Batch) {
		require.Len(t, bat.Vecs[0].GetStringAt(0), widths[round])
	})
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
	require.Zero(t, source.CurrNB())
}

// A round needs room only for its own copies: under a memory pool that holds
// one round of a large string, as main fits both rounds, the next round fits.
func TestMergeRecursiveRoundFitsAfterRelease(t *testing.T) {
	limited, err := mpool.NewMPool(t.Name(), 1<<20, mpool.NoFixed)
	require.NoError(t, err)
	proc := testutil.NewProcessWithOwnedMPool(t, "", limited)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1 << 30), nil })
	source := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(source) })
	widths := []int{500_000, 510_000}
	rounds := make([][]*batch.Batch, len(widths))
	for i, width := range widths {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.MakeVarcharVector([]string{strings.Repeat("x", width)}, nil, source)
		bat.SetRowCount(1)
		rounds[i] = []*batch.Batch{bat}
	}
	runRounds(t, proc, rounds, func(round int, bat *batch.Batch) {
		require.Len(t, bat.Vecs[0].GetStringAt(0), widths[round])
	})
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
	require.Zero(t, source.CurrNB())
}

// When the previous round cannot be freed because the operator lost its
// memory reservation, the next round stops with that error, and the cached
// round is still freed when the operator is freed.
func TestMergeRecursiveStopsWhenRoundReleaseFails(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return int64(1 << 30), nil })
	source := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(source) })
	input := make([]*batch.Batch, 0, 4)
	for round := range 2 {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = testutil.NewInt64Vector(3, types.T_int64.ToType(), source, false, nil, []int64{int64(round), 1, 2})
		bat.SetRowCount(3)
		marker := batch.NewWithSize(1)
		marker.Vecs[0] = vector.NewVec(types.T_int64.ToType(), source)
		marker.SetLast()
		input = append(input, bat, marker)
	}

	arg := &MergeRecursive{}
	arg.AppendChild(colexec.NewMockOperator().WithBatchs(input))
	require.NoError(t, arg.Prepare(proc))
	result, err := arg.Call(proc)
	require.NoError(t, err)
	require.Equal(t, int64(0), vector.MustFixedColNoTypeCheck[int64](result.Batch.Vecs[0])[0])
	result, err = arg.Call(proc)
	require.NoError(t, err)
	require.True(t, result.Batch.Last())

	arg.ctr.memory.Release()
	result, err = arg.Call(proc)
	require.ErrorIs(t, err, process.ErrCTEMemoryReservationInactive)
	require.Equal(t, vm.ExecStop, result.Status)

	arg.Free(proc, false, nil)
	colexec.FreeMockChildren(arg)
	proc.Free()
	require.Zero(t, proc.Mp().CurrNB())
	require.Zero(t, source.CurrNB())
}
