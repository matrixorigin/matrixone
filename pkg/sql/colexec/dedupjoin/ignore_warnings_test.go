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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

func TestDedupJoinIgnoreWarnings(t *testing.T) {
	for _, valid := range []bool{true, false} {
		name := "legacy"
		if valid {
			name = "logical"
		}
		t.Run(name, func(t *testing.T) {
			proc, ctrl := newCaptureTestProc(t)
			defer ctrl.Finish()
			defer proc.Free()
			proc.SetStmtProfile(&process.StmtProfile{})
			proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", true)
			budget := process.NewWarningDiagnosticBudget(process.WarningDiagnosticMaxBytes)
			warnings := process.NewWarningDiagnosticBatch(64, false, budget)
			proc.SetWarningDiagnosticBatch(warnings)
			defer warnings.Discard()
			typ := types.T_int32.ToType()
			tag++
			conds := [][]*plan.Expr{{newExpr(0, typ)}, {newExpr(0, typ)}}
			join := &DedupJoin{LeftTypes: []types.Type{typ}, RightTypes: []types.Type{typ}, Conditions: conds, Result: []colexec.ResultPos{colexec.NewResultPos(1, 0)}, OnDuplicateAction: plan.Node_IGNORE, JoinMapTag: tag, OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 0}}}
			build := &hashbuild.HashBuild{NeedHashMap: true, NeedBatches: true, Conditions: conds[1], IsDedup: true, DelColIdx: -1, OnDuplicateAction: plan.Node_IGNORE, JoinMapTag: tag, JoinMapRefCnt: 1, OperatorBase: vm.OperatorBase{OperatorInfo: vm.OperatorInfo{Idx: 0}}}
			if valid {
				join.DedupColName = "id"
				join.DedupColTypes = []plan.Type{newExpr(0, typ).Typ}
			}
			defer func() {
				join.Reset(proc, false, nil)
				build.Reset(proc, false, nil)
				join.Free(proc, false, nil)
				build.Free(proc, false, nil)
			}()
			out := runFinalizeFixture(t, join, build, proc, makeInt32Batch(proc.Mp(), [][]int32{{1, 2}}, nil), makeInt32Batch(proc.Mp(), [][]int32{{1}}, nil))
			require.Len(t, out, 1)
			require.Equal(t, 1, out[0].RowCount())
			total, records, owner, charge, _ := warnings.Take()
			defer owner.Release(charge)
			require.EqualValues(t, 1, total)
			if valid {
				require.Len(t, records, 1)
				require.EqualValues(t, 1062, records[0].Code)
				require.Equal(t, "Duplicate entry '1' for key 'id'", records[0].Message)
			} else {
				require.Empty(t, records)
			}
		})
	}
}
