// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hashjoin

import (
	"bytes"
	"strconv"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/stretchr/testify/require"
)

func TestHashJoinMembershipProjection(t *testing.T) {
	for _, joinType := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		t.Run(joinType.String(), func(t *testing.T) {
			typ := types.T_int32.ToType()
			tc := newTestCase(t, []types.Type{typ}, nil,
				[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			tc.arg.JoinType = joinType
			residual := tc.arg.NonEqCond
			tc.arg.LeftTypes = append(tc.arg.LeftTypes, types.T_varchar.ToType())
			tc.arg.ResultCols = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: 0, Pos: 1}}
			inputs := make([]*batch.Batch, 0, 8)
			t.Cleanup(func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				freeTestChildren(tc.arg)
				tc.barg.Free(tc.proc, false, nil)
				freeTestChildren(tc.barg)
				for _, input := range inputs {
					input.Clean(tc.proc.Mp())
				}
				tc.proc.Free()
				tc.cancel()
				require.Zero(t, tc.proc.Mp().CurrNB())
			})
			for generation := range 4 {
				tc.arg.NonEqCond = nil
				if generation == 2 {
					// The existing equality residual is semantically redundant,
					// but must retain the scalar residual-evaluation path.
					tc.arg.NonEqCond = residual
				}
				values := make([]int32, colexec.DefaultBatchSize+4)
				if generation == 3 {
					values = values[:8]
				}
				for row := range values {
					values[row] = int32(row%2 + 1)
				}
				values[1] = 3
				buildValues := []int32{1, 2}
				if joinType == plan.Node_ANTI {
					buildValues = []int32{3, 4}
				}
				if generation != 0 {
					buildValues = append(buildValues, buildValues[0], 0)
				}
				probe := makeInt32Batch(tc.proc, values)
				inputs = append(inputs, probe)
				payload := vector.NewVec(types.T_varchar.ToType(), tc.proc.Mp())
				probe.Vecs = append(probe.Vecs, payload)
				if generation == 3 {
					require.NoError(t, vector.SetConstBytes(payload, []byte("7"), len(values), tc.proc.Mp()))
					payload.SetClass(vector.CONSTANT)
				} else {
					for row := range values {
						require.NoError(t, vector.AppendBytes(payload, []byte(strconv.Itoa(row)), row == 3, tc.proc.Mp()))
					}
				}
				build := makeInt32Batch(tc.proc, buildValues)
				inputs = append(inputs, build)
				probe.Vecs[0].GetNulls().Add(0)
				if generation != 0 {
					build.Vecs[0].GetNulls().Add(uint64(len(buildValues) - 1))
				}
				resetChildrenWithBatch(tc.arg, probe)
				resetHashBuildChildrenWithBatch(tc.barg, build)
				require.NoError(t, tc.arg.Prepare(tc.proc))
				require.NoError(t, tc.barg.Prepare(tc.proc))
				_, err := vm.Exec(tc.barg, tc.proc)
				require.NoError(t, err)
				next := 0
				if joinType == plan.Node_SEMI {
					next = 2 // NULL and the absent key do not match.
				}
				batches := 0
				for {
					res, err := vm.Exec(tc.arg, tc.proc)
					require.NoError(t, err)
					if res.Batch == nil {
						break
					}
					batches++
					require.LessOrEqual(t, res.Batch.RowCount(), colexec.DefaultBatchSize)
					for row := range res.Batch.RowCount() {
						if joinType == plan.Node_ANTI && next == 1 {
							next++ // Key 3 matches and is excluded by ANTI.
						}
						require.Less(t, next, len(values))
						require.Equal(t, next == 0, res.Batch.Vecs[0].IsNull(uint64(row)))
						if next != 0 {
							require.Equal(t, values[next], vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[0], row))
						}
						output := res.Batch.Vecs[1]
						nullPayload := next == 3 && generation != 3
						require.Equal(t, nullPayload, output.IsNull(uint64(row)))
						if !nullPayload {
							expected := strconv.Itoa(next)
							if generation == 3 {
								expected = "7"
							}
							require.Equal(t, expected, string(output.GetBytesAt(row)))
						}
						next++
					}
				}
				require.Equal(t, len(values), next)
				expectedBatches := 2
				if generation == 3 {
					expectedBatches = 1
				}
				require.Equal(t, expectedBatches, batches, "resume across the output batch boundary")
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.proc.GetMessageBoard().Reset()
			}
		})
	}
}

func TestHashJoinProbeOutputArea(t *testing.T) {
	previousLimit := mpool.CapLimit
	mpool.CapLimit = 1 << 20
	t.Cleanup(func() { mpool.CapLimit = previousLimit })

	probeKeys := make([]int32, hashmap.UnitLimit/2+1)
	for i := range probeKeys {
		probeKeys[i] = 1
	}
	joinedKeys := append(append([]int32(nil), probeKeys...), probeKeys...)
	for _, shape := range []struct {
		name           string
		joinType       plan.Node_JoinType
		valueBytes     int
		uniqueBuild    bool
		residual       bool
		buildPayload   bool
		probeKeys      []int32
		buildKeys      []int32
		wantKeys       []int32
		batchRows      []int
		checkProbeArea bool
		sharedPayload  bool
		gatherBuild    bool
	}{
		{
			name: "left-empty-build-shared-probe", joinType: plan.Node_LEFT, valueBytes: 600 << 10,
			sharedPayload: true, buildKeys: []int32{}, batchRows: []int{1, 1}, checkProbeArea: true,
		},
		{
			name: "inner-shared-probe-duplicate-groups", joinType: plan.Node_INNER, valueBytes: 600 << 10,
			sharedPayload: true, buildKeys: []int32{1, 1, 2, 2}, wantKeys: []int32{1, 1, 2, 2},
			batchRows: []int{2, 2}, checkProbeArea: true,
		},
		{
			name: "inner-gather-wide-build-boundary", joinType: plan.Node_INNER, valueBytes: int(mpool.MaxAllocationSize() / hashmap.UnitLimit),
			buildPayload: true, gatherBuild: true, buildKeys: []int32{1, 1}, probeKeys: probeKeys,
			wantKeys: joinedKeys, batchRows: []int{hashmap.UnitLimit, 2},
		},
		{
			name: "semi-flat", joinType: plan.Node_SEMI, valueBytes: 256 << 10,
			buildKeys: []int32{1, 1, 2}, batchRows: []int{2},
		},
		{
			name: "unique-inner-flat", joinType: plan.Node_INNER, valueBytes: 256 << 10,
			uniqueBuild: true, batchRows: []int{2},
		},
		{
			name: "inner-flat-fan-out", joinType: plan.Node_INNER, valueBytes: 384 << 10,
			buildKeys: []int32{1, 1, 2}, wantKeys: []int32{1, 1, 2}, batchRows: []int{3},
		},
		{
			name: "inner-flat-residual-fan-out", joinType: plan.Node_INNER, valueBytes: 384 << 10,
			residual: true, buildKeys: []int32{1, 1, 2}, wantKeys: []int32{1, 1, 2},
			batchRows: []int{2, 1}, checkProbeArea: true,
		},
		{
			name: "unique-inner-repeated-build", joinType: plan.Node_INNER, valueBytes: 600 << 10,
			uniqueBuild: true, buildPayload: true, probeKeys: []int32{1, 1}, buildKeys: []int32{1},
			batchRows: []int{1, 1},
		},
		{
			name: "inner-empty-probe", joinType: plan.Node_INNER, valueBytes: 600 << 10,
			uniqueBuild: true, buildPayload: true, probeKeys: []int32{}, buildKeys: []int32{1},
		},
		{
			name: "right-empty-probe-finalizes-build", joinType: plan.Node_RIGHT, valueBytes: 256 << 10,
			uniqueBuild: true, buildPayload: true, probeKeys: []int32{},
			wantKeys: []int32{1, 2}, batchRows: []int{2},
		},
	} {
		t.Run(shape.name, func(t *testing.T) {
			keyType, textType := types.T_int32.ToType(), types.T_text.ToType()
			key := newExpr(0, keyType)
			tc := newTestCase(t, []types.Type{keyType}, nil, [][]*plan.Expr{{key}, {key}})
			tc.arg.JoinType = shape.joinType
			tc.arg.IsRightJoin = shape.joinType == plan.Node_RIGHT
			if !shape.residual {
				tc.arg.NonEqCond = nil
			}
			tc.barg.HashOnPK = shape.uniqueBuild
			tc.barg.NeedAllocateSels = !shape.uniqueBuild
			mp := tc.proc.Mp()
			t.Cleanup(func() {
				tc.proc.Free()
				tc.cancel()
				require.Zero(t, mp.CurrNB())
			})

			defaultKeys := []int32{1, 2}
			probeKeys, buildKeys := shape.probeKeys, shape.buildKeys
			if probeKeys == nil {
				probeKeys = defaultKeys
			}
			if buildKeys == nil {
				buildKeys = defaultKeys
			}
			wantKeys := shape.wantKeys
			if wantKeys == nil {
				wantKeys = probeKeys
			}
			probe, build := makeInt32Batch(tc.proc, probeKeys), makeInt32Batch(tc.proc, buildKeys)
			t.Cleanup(func() { probe.Clean(mp) })
			t.Cleanup(func() { build.Clean(mp) })
			relation, source := int32(0), probe
			if shape.buildPayload {
				relation, source = 1, build
				tc.arg.RightTypes = append(tc.arg.RightTypes, textType)
			} else {
				tc.arg.LeftTypes = append(tc.arg.LeftTypes, textType)
			}
			tc.arg.ResultCols = []colexec.ResultPos{{Rel: 0, Pos: 0}, {Rel: relation, Pos: 1}}
			if tc.arg.IsRightJoin {
				tc.arg.ResultCols[0].Rel = 1
			}
			payload := vector.NewVec(textType, mp)
			value := bytes.Repeat([]byte{'x'}, shape.valueBytes)
			source.Vecs = append(source.Vecs, payload)
			if shape.sharedPayload {
				seed := vector.NewVec(textType, mp)
				defer seed.Free(mp)
				require.NoError(t, vector.AppendBytes(seed, value, false, mp))
				require.NoError(t, payload.UnionMulti(seed, 0, source.RowCount(), mp))
			} else {
				for range source.RowCount() {
					require.NoError(t, vector.AppendBytes(payload, value, false, mp))
				}
			}
			require.Equal(t, !shape.sharedPayload, payload.VarlenaAreaIsDisjoint())

			resetChildrenWithBatch(tc.arg, probe)
			resetHashBuildChildrenWithBatch(tc.barg, build)
			t.Cleanup(func() { tc.barg.Free(tc.proc, false, nil) })
			t.Cleanup(func() { tc.arg.Free(tc.proc, false, nil) })
			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.NoError(t, tc.barg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(t, err)
			next := 0
			for _, rows := range shape.batchRows {
				res, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				require.NotNil(t, res.Batch)
				require.Equal(t, rows, res.Batch.RowCount())
				require.Equal(t, shape.uniqueBuild, tc.arg.ctr.probeHashOnPK)
				require.Equal(t, shape.checkProbeArea, tc.arg.ctr.checkProbeArea)
				require.Equal(t, shape.buildPayload && !shape.gatherBuild, tc.arg.ctr.checkBuildArea)
				for row := range rows {
					require.Equal(t, wantKeys[next], vector.GetFixedAtNoTypeCheck[int32](res.Batch.Vecs[0], row))
					require.True(t, bytes.Equal(value, res.Batch.Vecs[1].GetBytesAt(row)))
					next++
				}
			}
			res, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			require.Equal(t, vm.ExecStop, res.Status)
			require.Nil(t, res.Batch)
			require.Equal(t, len(wantKeys), next)
			if len(wantKeys) == 0 {
				require.False(t, tc.arg.ctr.checkBuildArea, "empty probe must not inspect build payload")
			}
		})
	}
}

func BenchmarkHashJoinMembershipProjection(b *testing.B) {
	for _, joinType := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		b.Run(joinType.String(), func(b *testing.B) {
			typ := types.T_int32.ToType()
			tc := newTestCase(b, []types.Type{typ}, nil,
				[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
			tc.arg.JoinType, tc.arg.NonEqCond = joinType, nil
			tc.arg.ResultCols = []colexec.ResultPos{{Rel: 0, Pos: 0}}
			var probe, build *batch.Batch
			b.Cleanup(func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				freeTestChildren(tc.arg)
				tc.barg.Free(tc.proc, false, nil)
				freeTestChildren(tc.barg)
				if probe != nil {
					probe.Clean(tc.proc.Mp())
				}
				if build != nil {
					build.Clean(tc.proc.Mp())
				}
				tc.proc.Free()
				tc.cancel()
				require.Zero(b, tc.proc.Mp().CurrNB())
			})
			values := make([]int32, hashmap.UnitLimit)
			for row := range values {
				values[row] = int32(row%2 + 1)
			}
			probe = makeInt32Batch(tc.proc, values)
			build = makeInt32Batch(tc.proc, []int32{1, 1})
			resetHashBuildChildrenWithBatch(tc.barg, build)
			require.NoError(b, tc.arg.Prepare(tc.proc))
			require.NoError(b, tc.barg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(b, err)
			require.NoError(b, tc.arg.build(tc.arg.OpAnalyzer, tc.proc))
			require.NoError(b, tc.arg.resetResultBat(tc.proc))
			ctr := &tc.arg.ctr
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				ctr.resBat.CleanOnlyData()
				ctr.leftBat = probe
				var result vm.CallResult
				if err := ctr.probe(tc.arg, tc.proc, &result); err != nil {
					b.Fatal(err)
				}
				if result.Batch.RowCount() != hashmap.UnitLimit/2 {
					b.Fatal("incorrect membership cardinality")
				}
			}
		})
	}
}

func TestHashJoinMembershipReplacesHashMap(t *testing.T) {
	typ := types.T_int32.ToType()
	run := func(t *testing.T, membershipProbe bool, buildValues []int32, buildNulls ...uint64) []int32 {
		tc := newTestCase(t, []types.Type{typ}, []colexec.ResultPos{{Rel: 0, Pos: 0}},
			[][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}})
		tc.arg.JoinType = plan.Node_SEMI
		tc.arg.NonEqCond = nil
		tc.barg.NeedBatches, tc.barg.NeedAllocateSels = false, false
		tc.barg.MembershipProbe = membershipProbe
		tc.barg.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: 901, Expr: newExpr(0, typ), UseMembershipFilter: true, MustApply: true}
		values := make([]int32, 2000)
		for row := range values {
			values[row] = int32(row % 7)
		}
		probe := makeInt32Batch(tc.proc, values)
		probe.Vecs[0].GetNulls().Add(3)
		build := makeInt32Batch(tc.proc, buildValues)
		for _, row := range buildNulls {
			build.Vecs[0].GetNulls().Add(row)
		}
		t.Cleanup(func() {
			tc.arg.Reset(tc.proc, false, nil)
			tc.barg.Reset(tc.proc, false, nil)
			tc.arg.Free(tc.proc, false, nil)
			freeTestChildren(tc.arg)
			tc.barg.Free(tc.proc, false, nil)
			freeTestChildren(tc.barg)
			probe.Clean(tc.proc.Mp())
			build.Clean(tc.proc.Mp())
			tc.proc.GetMessageBoard().Reset()
			tc.proc.Free()
			tc.cancel()
			require.Zero(t, tc.proc.Mp().CurrNB())
		})
		resetChildrenWithBatch(tc.arg, probe)
		resetHashBuildChildrenWithBatch(tc.barg, build)
		require.NoError(t, tc.arg.Prepare(tc.proc))
		require.NoError(t, tc.barg.Prepare(tc.proc))
		_, err := vm.Exec(tc.barg, tc.proc)
		require.NoError(t, err)
		var got []int32
		for {
			res, err := vm.Exec(tc.arg, tc.proc)
			require.NoError(t, err)
			if res.Batch == nil {
				break
			}
			if len(buildNulls) < len(buildValues) {
				require.Equal(t, membershipProbe, tc.arg.ctr.mp.Membership() != nil)
				require.Equal(t, membershipProbe, tc.arg.ctr.mp.Size() == 0)
			}
			got = append(got, vector.MustFixedColNoTypeCheck[int32](res.Batch.Vecs[0])...)
		}
		return got
	}
	want := run(t, false, []int32{1, 2, 5})
	require.NotEmpty(t, want)
	for _, v := range want {
		require.Contains(t, []int32{1, 2, 5}, v)
	}
	require.Equal(t, want, run(t, true, []int32{1, 2, 5}))
	// Only NULL build keys: the membership is empty and nothing matches.
	require.Empty(t, run(t, true, []int32{1, 2}, 0, 1))
}

func TestHashJoinPairMembership(t *testing.T) {
	for _, kind := range []plan.Node_JoinType{plan.Node_SEMI, plan.Node_ANTI} {
		t.Run(kind.String(), func(t *testing.T) {
			typ := types.T_int64.ToType()
			keys := func() []*plan.Expr { return []*plan.Expr{newExpr(0, typ), newExpr(1, typ)} }
			mp := mpool.MustNewZero()
			t.Cleanup(func() { mpool.DeleteMPool(mp) })
			tc := newTestCaseWithMPool(t, mp, []types.Type{typ, typ}, []colexec.ResultPos{{Rel: 0, Pos: 2}}, [][]*plan.Expr{keys(), keys()})
			tc.arg.JoinType, tc.arg.NonEqCond = kind, nil
			tc.arg.LeftTypes = []types.Type{typ, typ, typ}
			tc.barg.NeedBatches, tc.barg.NeedAllocateSels = false, false
			probe := batch.NewWithTypes(tc.arg.LeftTypes, mp)
			build := batch.NewWithTypes(tc.arg.RightTypes, mp)
			t.Cleanup(func() {
				tc.arg.Reset(tc.proc, false, nil)
				tc.barg.Reset(tc.proc, false, nil)
				tc.arg.Free(tc.proc, false, nil)
				tc.barg.Free(tc.proc, false, nil)
				probe.Clean(mp)
				build.Clean(mp)
				tc.proc.GetMessageBoard().Reset()
				tc.proc.Free()
				tc.cancel()
				require.Zero(t, mp.CurrNB())
			})
			require.NoError(t, vector.AppendFixedList(build.Vecs[0], []int64{1, 1, 2}, nil, mp))
			require.NoError(t, vector.AppendFixedList(build.Vecs[1], []int64{2, 2, 1}, []bool{false, false, true}, mp))
			build.SetRowCount(3)

			// Exercise the cold iterator, reuse a full chunk and finish with one row.
			var want []int64
			for i := range 2*hashmap.UnitLimit + 1 {
				a := int64(1 + (i+i/hashmap.UnitLimit)%2)
				require.NoError(t, vector.AppendFixed(probe.Vecs[0], a, false, mp))
				require.NoError(t, vector.AppendFixed(probe.Vecs[1], 3-a, false, mp))
				require.NoError(t, vector.AppendFixed(probe.Vecs[2], int64(i), false, mp))
				if (a == 1) == (kind == plan.Node_SEMI) {
					want = append(want, int64(i))
				}
			}
			probe.SetRowCount(2*hashmap.UnitLimit + 1)
			resetChildrenWithBatch(tc.arg, probe)
			resetHashBuildChildrenWithBatch(tc.barg, build)
			require.NoError(t, tc.arg.Prepare(tc.proc))
			require.NoError(t, tc.barg.Prepare(tc.proc))
			_, err := vm.Exec(tc.barg, tc.proc)
			require.NoError(t, err)
			var got []int64
			for {
				res, err := vm.Exec(tc.arg, tc.proc)
				require.NoError(t, err)
				if res.Batch == nil {
					break
				}
				got = append(got, vector.MustFixedColNoTypeCheck[int64](res.Batch.Vecs[0])...)
			}
			require.Equal(t, want, got)
		})
	}
}
