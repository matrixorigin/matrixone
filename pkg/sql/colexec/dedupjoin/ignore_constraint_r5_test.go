// Copyright 2021 Matrix Origin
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

package dedupjoin

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	metricv2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestIgnoreConstraintR5SpillOrdinals(t *testing.T) {
	for _, mode := range []dedupKeyContractMode{{name: "resident"}, {name: "spill", shuffle: true, spillThreshold: 2048, wantInitialSpill: true}, {name: "respill", shuffle: true, spillThreshold: 2, wantInitialSpill: true, wantReSpill: true}} {
		for _, limit := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/limit=%d", mode.name, limit), func(t *testing.T) {
				proc, ctrl := newCaptureTestProc(t)
				defer ctrl.Finish()
				defer proc.Free()
				proc.Base.Lim.Size = 8 << 20
				proc.Base.Lim.SpillSize = 64 << 20
				proc.SetStmtProfile(&process.StmtProfile{})
				proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
				budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
				warnings := process.NewWarningDiagnosticBatch(limit, false, budget)
				proc.SetWarningDiagnosticBatch(warnings)
				defer warnings.Discard()
				typ := types.T_int64.ToType()
				buildBat := batch.NewWithSize(2)
				for i := range buildBat.Vecs {
					buildBat.Vecs[i] = vector.NewVec(typ)
				}
				defer buildBat.Clean(proc.Mp())
				keys := []int64{1, 7, 1}
				for key := int64(10); key < 2058; key++ {
					keys = append(keys, key)
				}
				for i, key := range keys {
					require.NoError(t, vector.AppendFixed(buildBat.Vecs[0], key, false, proc.Mp()))
					require.NoError(t, vector.AppendFixed(buildBat.Vecs[1], int64(i+1), false, proc.Mp()))
				}
				buildBat.SetRowCount(len(keys))
				probeBat := batch.NewWithSize(1)
				probeBat.Vecs[0] = vector.NewVec(typ)
				defer probeBat.Clean(proc.Mp())
				require.NoError(t, vector.AppendFixed(probeBat.Vecs[0], int64(7), false, proc.Mp()))
				probeBat.SetRowCount(1)
				tag++
				conds := [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}
				join := &DedupJoin{LeftTypes: []types.Type{typ}, RightTypes: []types.Type{typ, typ}, Conditions: conds, Result: []colexec.ResultPos{colexec.NewResultPos(1, 0)}, OnDuplicateAction: plan.Node_IGNORE, JoinMapTag: tag, DelColIdx: -1, IsShuffle: mode.shuffle, SpillThreshold: mode.spillThreshold, WarningOrdinal: 2, DedupColName: "id", DedupColTypes: []plan.Type{conds[1][0].Typ}, OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 0}}}
				build := &hashbuild.HashBuild{NeedHashMap: true, NeedBatches: true, Conditions: conds[1], IsDedup: true, DelColIdx: -1, OnDuplicateAction: plan.Node_IGNORE, JoinMapTag: tag, JoinMapRefCnt: 1, IsShuffle: mode.shuffle, SpillThreshold: mode.spillThreshold, WarningOrdinal: 2, DedupColName: "id", DedupColTypes: join.DedupColTypes, NeedAllocateSels: true, OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 0}}}
				if mode.shuffle {
					build.RuntimeFilterSpec = &plan.RuntimeFilterSpec{Tag: tag + 8000}
				}
				defer func() { join.Free(proc, false, nil); build.Free(proc, false, nil) }()
				spill := metricv2.HashBuildSpillDepthCounter.WithLabelValues("spill", "1")
				respill := metricv2.HashBuildSpillDepthCounter.WithLabelValues("respill", "2")
				spillBefore, respillBefore := promtestutil.ToFloat64(spill), promtestutil.ToFloat64(respill)
				installTestAllocation(t, join, build)
				build.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{buildBat}))
				join.AppendChild(colexec.NewMockOperator().WithBatchs([]*batch.Batch{probeBat}))
				require.NoError(t, build.Prepare(proc))
				require.NoError(t, join.Prepare(proc))
				_, err := vm.Exec(build, proc)
				require.NoError(t, err)
				require.Equal(t, mode.wantInitialSpill, build.OpAnalyzer.GetOpStats().ExtraStats["HashBuildSpillStarts"] > 0)
				count := 0
				for {
					res, err := vm.Exec(join, proc)
					require.NoError(t, err)
					if res.Batch != nil {
						count += res.Batch.RowCount()
					}
					if res.Status == vm.ExecStop {
						break
					}
				}
				require.Equal(t, len(keys)-2, count)
				require.Equal(t, mode.wantInitialSpill, promtestutil.ToFloat64(spill) > spillBefore)
				require.Equal(t, mode.wantReSpill, promtestutil.ToFloat64(respill) > respillBefore)
				total, records, _, owner, charge, _, _, _, _ := warnings.TakeRemoteWithConstraints()
				owner.Release(charge)
				require.EqualValues(t, 2, total)
				want := []process.WarningDiagnostic{
					{Level: "Warning", Code: 1062, Message: "Duplicate entry '7' for key 'id'", Constraint: true, Ordinal: 2},
					{Level: "Warning", Code: 1062, Message: "Duplicate entry '1' for key 'id'", Constraint: true, Ordinal: 3},
				}
				require.Equal(t, want[:limit], records)
				require.Zero(t, budget.Used())
			})
		}
	}
}
