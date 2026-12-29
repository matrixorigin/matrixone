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

package hashjoin

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestNonuniqueInnerLongProbePayloadCapacity(t *testing.T) {
	for _, tc := range []struct {
		name         string
		matches      int
		probeRows    int
		buildBatches bool
	}{
		{name: "empty build", probeRows: 1},
		{name: "one match without build payload", matches: 1, probeRows: 1},
		{name: "duplicates without build payload", matches: 2*hashmap.UnitLimit + 1, probeRows: 2},
		{name: "duplicate group", matches: 128, probeRows: 1, buildBatches: true},
		{name: "across gather chunks", matches: 2*hashmap.UnitLimit + 1, probeRows: 1, buildBatches: true},
		{name: "different probe values", matches: 128, probeRows: 2, buildBatches: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keyType, textType := types.T_int64.ToType(), types.T_varchar.ToType()
			join := newTestCase(t, []types.Type{keyType, keyType}, []colexec.ResultPos{{Rel: 0, Pos: 1}},
				[][]*plan.Expr{{newExpr(0, keyType)}, {newExpr(0, keyType)}})
			join.arg.JoinType, join.arg.NonEqCond = plan.Node_INNER, nil
			join.arg.LeftTypes, join.arg.RightTypes = []types.Type{keyType, textType}, []types.Type{keyType}
			join.barg.NeedBatches = tc.buildBatches
			registry, err := mpool.NewAllocationAccountRegistry(1, 128)
			require.NoError(t, err)
			account, err := registry.Open(64 << 10)
			require.NoError(t, err)
			t.Cleanup(func() {
				require.Zero(t, account.Snapshot().Used)
				_, _, err := registry.CompleteTerminal(account)
				require.NoError(t, err)
			})
			// Bound result copies independently of the retained build hash table.
			join.arg.resultAllocation, err = mpool.NewAccountBinding(account, mpool.AllocationOwnerHashBuild,
				hashJoinAllocationSiteResultData)
			require.NoError(t, err)
			probe := batch.NewWithTypes(join.arg.LeftTypes, join.proc.Mp())
			build := batch.NewWithTypes(join.arg.RightTypes, join.proc.Mp())
			t.Cleanup(func() {
				join.arg.Reset(join.proc, false, nil)
				join.barg.Reset(join.proc, false, nil)
				join.arg.Free(join.proc, false, nil)
				freeTestChildren(join.arg)
				join.barg.Free(join.proc, false, nil)
				freeTestChildren(join.barg)
				probe.Clean(join.proc.Mp())
				build.Clean(join.proc.Mp())
				join.proc.GetMessageBoard().Reset()
				join.cancel()
				join.proc.Free()
				require.Zero(t, join.proc.Mp().CurrNB())
			})
			for row := range tc.probeRows {
				require.NoError(t, vector.AppendFixed(probe.Vecs[0], int64(1), false, join.proc.Mp()))
				require.NoError(t, vector.AppendBytes(probe.Vecs[1], []byte(strings.Repeat(string(rune('a'+row)), 4096)), false, join.proc.Mp()))
			}
			probe.SetRowCount(tc.probeRows)
			for range tc.matches {
				require.NoError(t, vector.AppendFixed(build.Vecs[0], int64(1), false, join.proc.Mp()))
			}
			build.SetRowCount(tc.matches)
			resetHashBuildChildrenWithBatch(join.barg, build)
			resetChildrenWithBatch(join.arg, probe)
			require.NoError(t, join.barg.Prepare(join.proc))
			require.NoError(t, join.arg.Prepare(join.proc))
			_, err = vm.Exec(join.barg, join.proc)
			require.NoError(t, err)
			result, err := vm.Exec(join.arg, join.proc)
			require.NoError(t, err)
			if tc.matches == 0 {
				if result.Batch != nil {
					require.Zero(t, result.Batch.RowCount())
				}
				return
			}
			require.Equal(t, tc.probeRows*tc.matches, result.Batch.RowCount())
			area := tc.probeRows * 4096
			require.Equal(t, area, len(result.Batch.Vecs[0].GetArea()))
			for row := range result.Batch.RowCount() {
				require.Equal(t, strings.Repeat(string(rune('a'+row/tc.matches)), 4096), string(result.Batch.Vecs[0].GetBytesAt(row)))
			}
		})
	}
}

// A group larger than one gather has both a shared probe string and mixed
// build widths. The second probe must resume partway through its duplicates.
func TestInnerGatherResumesWideGroup(t *testing.T) {
	previous := mpool.CapLimit
	mpool.CapLimit = 1 << 20
	t.Cleanup(func() { mpool.CapLimit = previous })
	key, str := types.T_int64.ToType(), types.T_varchar.ToType()
	arg := newTestCase(t, []types.Type{key, key}, nil, [][]*plan.Expr{{newExpr(0, key)}, {newExpr(0, key)}})
	arg.arg.JoinType, arg.arg.NonEqCond = plan.Node_INNER, nil
	arg.arg.LeftTypes, arg.arg.RightTypes = []types.Type{key, str}, []types.Type{key, key, str}
	arg.arg.ResultCols = []colexec.ResultPos{{Rel: 0, Pos: 1}, {Rel: 1, Pos: 1}, {Rel: 1, Pos: 2}}
	mp := arg.proc.Mp()
	probe, build := batch.NewWithTypes(arg.arg.LeftTypes, mp), batch.NewWithTypes(arg.arg.RightTypes, mp)
	t.Cleanup(func() {
		arg.arg.Reset(arg.proc, false, nil)
		arg.barg.Reset(arg.proc, false, nil)
		arg.arg.Free(arg.proc, false, nil)
		arg.barg.Free(arg.proc, false, nil)
		freeTestChildren(arg.arg)
		freeTestChildren(arg.barg)
		probe.Clean(mp)
		build.Clean(mp)
		arg.proc.GetMessageBoard().Reset()
		arg.cancel()
		arg.proc.Free()
		require.Zero(t, mp.CurrNB())
	})
	probeValues := []string{strings.Repeat("a", 100), strings.Repeat("b", 100)}
	for _, value := range probeValues {
		require.NoError(t, vector.AppendFixed(probe.Vecs[0], int64(1), false, mp))
		require.NoError(t, vector.AppendBytes(probe.Vecs[1], []byte(value), false, mp))
	}
	probe.SetRowCount(len(probeValues))
	const matches = 300
	wide := strings.Repeat("z", int(outputAreaTarget()/hashmap.UnitLimit))
	for id := range matches {
		value := "short"
		if id < 200 {
			value = wide
		}
		require.NoError(t, vector.AppendFixed(build.Vecs[0], int64(1), false, mp))
		require.NoError(t, vector.AppendFixed(build.Vecs[1], int64(id), false, mp))
		require.NoError(t, vector.AppendBytes(build.Vecs[2], []byte(value), false, mp))
	}
	build.SetRowCount(matches)
	resetHashBuildChildrenWithBatch(arg.barg, build)
	resetChildrenWithBatch(arg.arg, probe)
	require.NoError(t, arg.barg.Prepare(arg.proc))
	require.NoError(t, arg.arg.Prepare(arg.proc))
	_, err := vm.Exec(arg.barg, arg.proc)
	require.NoError(t, err)
	next := 0
	for _, rows := range []int{356, 244} {
		out, err := vm.Exec(arg.arg, arg.proc)
		require.NoError(t, err)
		require.Equal(t, rows, out.Batch.RowCount())
		first := next / matches
		for i := range rows {
			id := next % matches
			require.Equal(t, int64(id), vector.GetFixedAtNoTypeCheck[int64](out.Batch.Vecs[1], i))
			require.Equal(t, probeValues[next/matches], string(out.Batch.Vecs[0].GetBytesAt(i)))
			want := "short"
			if id < 200 {
				want = wide
			}
			require.Equal(t, want, string(out.Batch.Vecs[2].GetBytesAt(i)))
			next++
		}
		require.Len(t, out.Batch.Vecs[0].GetArea(), ((next-1)/matches-first+1)*len(probeValues[0]))
		require.LessOrEqual(t, int64(len(out.Batch.Vecs[2].GetArea())), outputAreaTarget())
	}
	end, err := vm.Exec(arg.arg, arg.proc)
	require.NoError(t, err)
	require.Equal(t, vm.ExecStop, end.Status)
}

func BenchmarkHashJoinSmallDuplicatePayload(b *testing.B) {
	for _, duplicates := range []int{2, 4, 7} {
		b.Run(fmt.Sprintf("matches=%d", duplicates), func(b *testing.B) {
			typ := types.T_int64.ToType()
			tc := newTestCase(b, []types.Type{typ, typ}, nil, [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			tc.arg.JoinType, tc.arg.NonEqCond = plan.Node_INNER, nil
			tc.arg.LeftTypes = []types.Type{typ, typ}
			tc.arg.RightTypes = make([]types.Type, 8)
			for col := range tc.arg.RightTypes {
				tc.arg.RightTypes[col] = typ
			}
			tc.arg.ResultCols = []colexec.ResultPos{{Rel: 0, Pos: 1}}
			for col := 1; col < 8; col++ {
				tc.arg.ResultCols = append(tc.arg.ResultCols, colexec.ResultPos{Rel: 1, Pos: int32(col)})
			}
			probe, build := batch.NewWithSize(2), batch.NewWithSize(8)
			b.Cleanup(func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				freeTestChildren(tc.arg)
				tc.barg.Free(tc.proc, false, nil)
				freeTestChildren(tc.barg)
				probe.Clean(tc.proc.Mp())
				build.Clean(tc.proc.Mp())
				tc.proc.GetMessageBoard().Reset()
				tc.cancel()
				tc.proc.Free()
				require.Zero(b, tc.proc.Mp().CurrNB())
			})
			for col := range probe.Vecs {
				probe.Vecs[col] = vector.NewVec(typ, tc.proc.Mp())
			}
			for col := range build.Vecs {
				build.Vecs[col] = vector.NewVec(typ, tc.proc.Mp())
			}
			const groups = 512
			for row := range groups * duplicates {
				for col, v := range build.Vecs {
					value := int64(row + col)
					if col == 0 {
						value = int64(row / duplicates)
					}
					require.NoError(b, vector.AppendFixed(v, value, false, tc.proc.Mp()))
				}
			}
			build.SetRowCount(groups * duplicates)
			for row := range 1024 {
				require.NoError(b, vector.AppendFixed(probe.Vecs[0], int64(row%groups), false, tc.proc.Mp()))
				require.NoError(b, vector.AppendFixed(probe.Vecs[1], int64(row), false, tc.proc.Mp()))
			}
			probe.SetRowCount(1024)
			resetHashBuildChildrenWithBatch(tc.barg, build)
			resetChildrenWithBatch(tc.arg, probe)
			require.NoError(b, tc.barg.Prepare(tc.proc))
			require.NoError(b, tc.arg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(b, err)
			require.NoError(b, tc.arg.build(tc.arg.OpAnalyzer, tc.proc))
			require.False(b, tc.arg.ctr.probeHashOnPK)
			run := func() {
				require.NoError(b, tc.arg.resetResultBat(tc.proc))
				ctr := &tc.arg.ctr
				ctr.leftBat = probe
				ctr.lastIdx = 0
				ctr.vsIdx = 0
				ctr.sels = nil
				ctr.probeState = psNextBatch
				result := vm.NewCallResult()
				if err := ctr.probe(tc.arg, tc.proc, &result); err != nil {
					b.Fatal(err)
				}
			}
			run()
			require.Equal(b, 1024*duplicates, tc.arg.ctr.resBat.RowCount())
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				run()
			}
		})
	}
}

// Sparse random build keys against successive probe ranges exercise singleton,
// duplicate and missing lookups without keeping the same small index hot.
func BenchmarkHashJoinSparseDuplicatePayload(b *testing.B) {
	const (
		buildBatches = 96
		probeBatches = 256
		rows         = colexec.DefaultBatchSize
	)
	typ := types.T_int64.ToType()
	mp := mpool.MustNewZero()
	b.Cleanup(func() { mpool.DeleteMPool(mp) })
	tc := newTestCaseWithMPool(b, mp, []types.Type{typ, typ},
		[]colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 1, Pos: 1}, {Rel: 1, Pos: 2}},
		[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
	tc.arg.JoinType, tc.arg.NonEqCond = plan.Node_INNER, nil
	tc.arg.LeftTypes, tc.arg.RightTypes = []types.Type{typ}, []types.Type{typ, typ, typ}
	build := make([]*batch.Batch, buildBatches)
	probe := make([]*batch.Batch, probeBatches)
	child := &repeatedProbe{MockOperator: colexec.NewMockOperator()}
	tc.arg.AppendChild(child)
	b.Cleanup(func() {
		tc.arg.Reset(tc.proc, false, nil)
		tc.barg.Reset(tc.proc, false, nil)
		tc.arg.Free(tc.proc, false, nil)
		tc.barg.Free(tc.proc, false, nil)
		for _, bat := range build {
			if bat != nil {
				bat.Clean(mp)
			}
		}
		for _, bat := range probe {
			if bat != nil {
				bat.Clean(mp)
			}
		}
		tc.proc.GetMessageBoard().Reset()
		tc.cancel()
		tc.proc.Free()
		require.Zero(b, mp.CurrNB())
	})
	rng := rand.New(rand.NewSource(7))
	keys := make([]int64, rows)
	for i := range build {
		for row := range keys {
			keys[row] = int64(rng.Intn(probeBatches * rows))
		}
		build[i] = batch.NewWithSize(3)
		for j := range build[i].Vecs {
			build[i].Vecs[j] = testutil.MakeInt64Vector(keys, nil, mp)
		}
		build[i].SetRowCount(rows)
	}
	tc.barg.AppendChild(colexec.NewMockOperator().WithBatchs(build))
	for i := range probe {
		for row := range keys {
			keys[row] = int64(i*rows + row)
		}
		probe[i] = batch.NewWithSize(1)
		probe[i].Vecs[0] = testutil.MakeInt64Vector(keys, nil, mp)
		probe[i].SetRowCount(rows)
	}
	require.NoError(b, tc.barg.Prepare(tc.proc))
	require.NoError(b, tc.arg.Prepare(tc.proc))
	_, err := vm.Exec(tc.barg, tc.proc)
	require.NoError(b, err)
	run := func(i int) *batch.Batch {
		child.bat = probe[i%probeBatches]
		r, err := vm.Exec(tc.arg, tc.proc)
		if err != nil {
			b.Fatal(err)
		}
		return r.Batch
	}
	count := 0
	for i := range probe {
		bat := run(i)
		count += bat.RowCount()
		for row := range bat.RowCount() {
			if vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[0], row) != vector.GetFixedAtNoTypeCheck[int64](bat.Vecs[1], row) {
				b.Fatalf("incorrect build payload at batch %d row %d", i, row)
			}
		}
	}
	require.True(b, tc.arg.gathersInnerPayload())
	require.Equal(b, buildBatches*rows, count)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		run(i)
	}
}
