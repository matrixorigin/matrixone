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

package dedupjoin

import (
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const noValue = ^uint64(0) // NULL

// TestODKUChecksSetNumbers updates one row with s = VALUES(s), n = s for each
// new value. Only the number that stays in the SET column counts.
func TestODKUChecksSetNumbers(t *testing.T) {
	set := plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b"}
	column := func(rel, pos int32, typ plan.Type) *plan.Expr {
		return &plan.Expr{Typ: typ, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: rel, ColPos: pos}}}
	}
	for _, test := range []struct {
		name    string
		sqlMode string
		before  uint64
		values  []uint64
		fails   bool
	}{
		{name: "all labels", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{3}},
		{name: "no label", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{0}},
		{name: "NULL", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{noValue}},
		{name: "unknown bits", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{9}, fails: true},
		{name: "unknown bits in a row with NULL", sqlMode: "STRICT_ALL_TABLES", before: noValue, values: []uint64{9}, fails: true},
		{name: "unknown bits that do not stay", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{9, 1}},
		{name: "unknown bits twice, the second time without a change", sqlMode: "STRICT_TRANS_TABLES", before: 2, values: []uint64{9, 9}, fails: true},
		{name: "unknown bits that the row had before", sqlMode: "STRICT_TRANS_TABLES", before: 9, values: []uint64{9}},
		{name: "unknown bits that the row had before, set again", sqlMode: "STRICT_TRANS_TABLES", before: 9, values: []uint64{1, 9}},
		{name: "other unknown bits than before", sqlMode: "STRICT_TRANS_TABLES", before: 8, values: []uint64{9}, fails: true},
		{name: "no strict mode", before: 2, values: []uint64{9}},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			defer proc.Free()
			proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return test.sqlMode, nil })
			row := func(numbers ...uint64) *batch.Batch {
				bat := batch.NewWithSize(len(numbers))
				for i, number := range numbers {
					bat.Vecs[i] = vector.NewVec(types.T_uint64.ToType(), proc.Mp())
					require.NoError(t, vector.AppendFixed(bat.Vecs[i], number, number == noValue, proc.Mp()))
				}
				bat.SetRowCount(1)
				return bat
			}
			join := &DedupJoin{}
			ctr := &join.ctr
			ctr.joinBat1, ctr.stableCols = row(test.before, 7), []int32{0, 1}
			defer ctr.joinBat1.Clean(proc.Mp())
			exprs, cols := []*plan.Expr{column(1, 0, set), column(0, 0, plan.Type{Id: set.Id})}, []int32{0, 1}
			for _, expr := range exprs {
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				ctr.exprExecs = append(ctr.exprExecs, exec)
			}
			defer ctr.cleanExprExecutor()
			defer ctr.cleanStableUpdateVecs(proc)
			require.NoError(t, ctr.prepareSetChecks(proc, exprs, cols))
			require.Equal(t, test.sqlMode == "", ctr.setChecks == nil)

			require.NoError(t, ctr.withRestoredJoinBat1Vectors(cols, func() error {
				for i, value := range test.values {
					ctr.joinBat2 = row(value)
					_, err := ctr.applyUpdateExpressions(proc, cols, cols, i == len(test.values)-1)
					ctr.joinBat2.Clean(proc.Mp())
					if err != nil {
						return err
					}
				}
				return nil
			}))

			// The statement gets the number from the operator when it ends.
			ctr.state = End
			_, err := join.Call(proc)
			require.NoError(t, err)
			expected := uint64(0)
			if test.fails {
				expected = 9
			}
			require.Equal(t, expected, proc.GetODKUResultSummary().UnknownSetNumber)
		})
	}
}

func TestPrepareSetChecks(t *testing.T) {
	expr := func(labels string) *plan.Expr {
		return &plan.Expr{Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: labels}}
	}
	for _, ignore := range []bool{false, true} {
		proc := testutil.NewProcess(t)
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return "STRICT_TRANS_TABLES", nil })
		proc.SetStmtProfile(&process.StmtProfile{}) // clears the runtime profile
		proc.GetStmtProfile().SetStatementRuntimeProfile("Insert", "DML", ignore)
		var ctr container
		require.NoError(t, ctr.prepareSetChecks(proc, []*plan.Expr{expr(""), expr("a"), expr("x,y"), expr("a")}, []int32{0, 3, 2, 3}))
		if ignore {
			require.Empty(t, ctr.setChecks)
		} else {
			require.Equal(t, []setCheck{{col: 3, assignment: 1, unknown: ^uint64(1)}, {col: 2, assignment: 2, unknown: ^uint64(3)}}, ctr.setChecks)
		}
		proc.Free()
	}
}
