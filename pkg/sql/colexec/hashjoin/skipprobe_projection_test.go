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

package hashjoin

import (
	"runtime"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func newSkipProbeProjectionFixture(
	t testing.TB,
	leftTypes []types.Type,
	resultCols []colexec.ResultPos,
) (*HashJoin, *process.Process, *mpool.AllocationAccount) {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	arg := &HashJoin{
		JoinType:   plan.Node_SEMI,
		LeftTypes:  leftTypes,
		ResultCols: resultCols,
	}
	account := installTestAllocation(t, arg)
	t.Cleanup(func() {
		arg.ctr.mp = nil
		arg.ctr.leftBat = nil
		arg.Reset(proc, false, nil)
		arg.Free(proc, false, nil)
		require.NoError(t, arg.ClearAllocationAccount(account))
		proc.Free()
		require.Zero(t, proc.Mp().CurrNB())
	})
	return arg, proc, account
}

func callSkipProbeProjection(arg *HashJoin, proc *process.Process, input *batch.Batch) (vm.CallResult, error) {
	arg.ctr.state = Probe
	arg.ctr.skipProbe = true
	arg.ctr.mp = &message.JoinMap{}
	arg.ctr.leftBat = input
	return arg.Call(proc)
}

func fillSkipProbeInt64Vector(t testing.TB, vec *vector.Vector, values []int64, mp *mpool.MPool) {
	t.Helper()
	for _, value := range values {
		require.NoError(t, vector.AppendFixed(vec, value, false, mp))
	}
}

func TestHashJoinSkipProbeIdentityProjection(t *testing.T) {
	leftTypes := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType(), types.T_int64.ToType()}
	arg, proc, _ := newSkipProbeProjectionFixture(t, leftTypes, []colexec.ResultPos{
		{Rel: 0, Pos: 1},
		{Rel: 0, Pos: 0},
		{Rel: 0, Pos: 1},
	})
	input := batch.NewWithSize(len(leftTypes))
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	fillSkipProbeInt64Vector(t, input.Vecs[0], []int64{10, 11, 12}, proc.Mp())
	input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	for row, value := range []string{"ten", "eleven", "twelve"} {
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(value), row == 1, proc.Mp()))
	}
	input.Vecs[2] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	fillSkipProbeInt64Vector(t, input.Vecs[2], []int64{20, 21, 22}, proc.Mp())
	input.SetRowCount(3)
	input.Vecs[0].SetSorted(true)

	res, err := callSkipProbeProjection(arg, proc, input)
	require.NoError(t, err)
	require.NotNil(t, res.Batch)
	require.Equal(t, 3, res.Batch.RowCount())
	require.Len(t, res.Batch.Vecs, 3)
	for row, expected := range []string{"ten", "eleven", "twelve"} {
		for _, column := range []int{0, 2} {
			require.Equal(t, row == 1, res.Batch.Vecs[column].IsNull(uint64(row)))
			if row != 1 {
				require.Equal(t, expected, string(res.Batch.Vecs[column].GetBytesAt(row)))
			}
		}
	}
	require.Equal(t, []int64{10, 11, 12}, vector.MustFixedColNoTypeCheck[int64](res.Batch.Vecs[1]))
	require.True(t, res.Batch.Vecs[1].GetSorted())

	// The child retains ownership and observes no metadata or payload mutation.
	require.Equal(t, []int64{10, 11, 12}, vector.MustFixedColNoTypeCheck[int64](input.Vecs[0]))
	require.Equal(t, 3, input.RowCount())
	require.False(t, input.HasSelection())
	require.True(t, input.Vecs[0].GetSorted())
	for row, expected := range []string{"ten", "eleven", "twelve"} {
		require.Equal(t, row == 1, input.Vecs[1].IsNull(uint64(row)))
		if row != 1 {
			require.Equal(t, expected, string(input.Vecs[1].GetBytesAt(row)))
		}
	}

	// A direct projection is valid until the next Call and needs no result copy.
	require.Nil(t, arg.ctr.resBat)
	require.Same(t, input.Vecs[1], res.Batch.Vecs[0])
	require.Same(t, input.Vecs[0], res.Batch.Vecs[1])
	require.Same(t, input.Vecs[1], res.Batch.Vecs[2])
	require.Nil(t, arg.ctr.leftBat)
}

func TestHashJoinSkipProbeIdentityProjectionMultiBatch(t *testing.T) {
	leftTypes := []types.Type{types.T_int64.ToType()}
	arg, proc, _ := newSkipProbeProjectionFixture(t, leftTypes, []colexec.ResultPos{{Rel: 0, Pos: 0}})
	first := batch.NewWithSize(1)
	t.Cleanup(func() { first.Clean(proc.Mp()) })
	first.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	fillSkipProbeInt64Vector(t, first.Vecs[0], []int64{1, 2}, proc.Mp())
	first.SetRowCount(2)
	second := batch.NewWithSize(1)
	t.Cleanup(func() { second.Clean(proc.Mp()) })
	second.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	fillSkipProbeInt64Vector(t, second.Vecs[0], []int64{3}, proc.Mp())
	second.SetRowCount(1)

	res, err := callSkipProbeProjection(arg, proc, first)
	require.NoError(t, err)
	retained, err := res.Batch.Clone(proc.Mp())
	if retained != nil {
		t.Cleanup(func() { retained.Clean(proc.Mp()) })
	}
	require.NoError(t, err)
	require.Same(t, first.Vecs[0], res.Batch.Vecs[0])
	require.Nil(t, arg.ctr.resBat)

	res, err = callSkipProbeProjection(arg, proc, second)
	require.NoError(t, err)
	require.Equal(t, []int64{3}, vector.MustFixedColNoTypeCheck[int64](res.Batch.Vecs[0]))
	require.Same(t, second.Vecs[0], res.Batch.Vecs[0])
	require.Nil(t, arg.ctr.resBat)

	// Model child reuse after the next Call. A consumer retaining the first
	// result owns its copy, while the forwarded first view is not used anymore.
	first.CleanOnlyData()
	require.Equal(t, []int64{1, 2}, vector.MustFixedColNoTypeCheck[int64](retained.Vecs[0]))
}

func TestHashJoinSkipProbeIdentityProjectionSelection(t *testing.T) {
	leftTypes := []types.Type{types.T_int64.ToType()}
	arg, proc, _ := newSkipProbeProjectionFixture(t, leftTypes, []colexec.ResultPos{{Rel: 0, Pos: 0}})
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	fillSkipProbeInt64Vector(t, input.Vecs[0], []int64{10, 11, 12, 13}, proc.Mp())
	selection, err := input.OwnSelection(proc.Mp(), 4)
	require.NoError(t, err)
	selection.Add(1)
	selection.Add(3)
	input.SetSelection(selection)

	res, err := callSkipProbeProjection(arg, proc, input)
	require.NoError(t, err)
	require.Equal(t, 2, res.Batch.RowCount())
	require.True(t, res.Batch.HasSelection())
	require.Equal(t, []int64{1, 3}, res.Batch.SelectionRows(nil))
	require.Same(t, input.Selection(), res.Batch.Selection())
	require.Same(t, input.Vecs[0], res.Batch.Vecs[0])
	require.Nil(t, arg.ctr.resBat)

	compacted := batch.NewWithTypes(res.Batch.Types(), proc.Mp())
	t.Cleanup(func() { compacted.Clean(proc.Mp()) })
	require.NoError(t, res.Batch.CompactInto(compacted, proc.Mp()))
	require.Equal(t, []int64{11, 13}, vector.MustFixedColNoTypeCheck[int64](compacted.Vecs[0]))
	require.Equal(t, []int64{10, 11, 12, 13}, vector.MustFixedColNoTypeCheck[int64](input.Vecs[0]))
	require.Equal(t, []int64{1, 3}, input.SelectionRows(nil))
}

func TestHashJoinSkipProbeIdentityProjectionDictionaryFallback(t *testing.T) {
	leftTypes := []types.Type{types.T_int64.ToType()}
	arg, proc, _ := newSkipProbeProjectionFixture(t, leftTypes, []colexec.ResultPos{{Rel: 0, Pos: 0}})
	values := make([]int64, 100)
	flat := vector.NewVec(types.T_int64.ToType(), proc.Mp())
	defer flat.Free(proc.Mp())
	fillSkipProbeInt64Vector(t, flat, values, proc.Mp())
	input := batch.NewWithSize(1)
	t.Cleanup(func() { input.Clean(proc.Mp()) })
	input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
	encoded, err := vector.EncodeDict(input.Vecs[0], flat, proc.Mp())
	require.NoError(t, err)
	require.True(t, encoded)
	input.SetRowCount(len(values))

	res, err := callSkipProbeProjection(arg, proc, input)
	require.NoError(t, err)
	require.NotNil(t, arg.ctr.resBat, "dictionary input must retain the copying fallback")
	require.NotSame(t, input.Vecs[0], res.Batch.Vecs[0])
	require.Equal(t, values, vector.MustFixedColNoTypeCheck[int64](res.Batch.Vecs[0]))
	require.True(t, input.Vecs[0].IsDict(), "downstream flattening must not mutate the child vector")
	require.Equal(t, len(values), input.RowCount())
}

func BenchmarkHashJoinSkipProbeIdentityProjection(b *testing.B) {
	for _, rows := range []int{8192, 16384} {
		b.Run(fmtRows(rows), func(b *testing.B) {
			leftTypes := []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()}
			arg, proc, account := newSkipProbeProjectionFixture(b, leftTypes, []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 0, Pos: 1}})
			input := batch.NewWithSize(2)
			b.Cleanup(func() { input.Clean(proc.Mp()) })
			input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), proc.Mp())
			input.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
			payload := make([]byte, 256)
			for row := range rows {
				require.NoError(b, vector.AppendFixed(input.Vecs[0], int64(row+1), false, proc.Mp()))
				require.NoError(b, vector.AppendBytes(input.Vecs[1], payload, false, proc.Mp()))
			}
			input.SetRowCount(rows)

			var resultBytes uint64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				res, err := callSkipProbeProjection(arg, proc, input)
				if err != nil {
					b.Fatal(err)
				}
				if res.Batch.RowCount() != rows {
					b.Fatalf("unexpected row count %d", res.Batch.RowCount())
				}
				resultBytes = account.Snapshot().Used
				runtime.KeepAlive(res.Batch)
				// Isolate the allocation and payload-copy cost of publishing a
				// fresh result. The copying path owns resBat; a borrowed view does not.
				if arg.ctr.resBat != nil {
					arg.ctr.resBat.Clean(arg.ctr.resBatMP)
					arg.ctr.resBat = nil
					arg.ctr.resBatMP = nil
				}
			}
			b.ReportMetric(float64(resultBytes), "result_B/op")
		})
	}
}

func fmtRows(rows int) string {
	if rows == 8192 {
		return "N8192"
	}
	return "N16384"
}
