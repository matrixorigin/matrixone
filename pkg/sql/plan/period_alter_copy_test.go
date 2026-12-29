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

package plan

import (
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/stretchr/testify/require"
)

func periodCall(t *testing.T, expr *planpb.Expr, fid int32) *planpb.Function {
	t.Helper()
	var found *planpb.Function
	err := visitExecutablePlanExprTree(expr, func(node *planpb.Expr) error {
		if f := node.GetF(); f != nil && f.Func != nil {
			got, _ := function.DecodeOverloadID(f.Func.Obj)
			if got == fid {
				found = f
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.NotNil(t, found)
	return found
}

func TestAlterCopyPreservesPeriodOverloadFamily(t *testing.T) {
	for _, tc := range []struct {
		name   string
		legacy bool
		clause string
		slot   int32
	}{
		{"legacy signed widening", true, "modify p bigint", 0},
		{"legacy unsigned conversion", true, "modify p bigint unsigned", 0},
		{"legacy floating conversion", true, "modify p double", 0},
		{"legacy retained expression", true, "add column n int", 0},
		{"current signed widening", false, "modify p bigint", 7},
		{"current retained expression", false, "add column n int", 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, p int, g bigint as (period_add(p, 1)) stored, constraint chk_period check (period_diff(p, 200001) is not null))")
			source := mock.ctxt.tables["check_t"]
			source.Name2ColIndex = make(map[string]int32, len(source.Cols))
			for i, col := range source.Cols {
				col.ColId = uint64(i + 1)
				source.Name2ColIndex[col.Name] = int32(i)
			}
			require.Len(t, source.Checks, 1)
			check := periodCall(t, source.Checks[0].Check, function.PERIOD_DIFF)
			gen := periodCall(t, FindColumn(source.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD)
			if tc.legacy {
				check.Func.Obj = function.EncodeOverloadID(function.PERIOD_DIFF, 0)
				gen.Func.Obj = function.EncodeOverloadID(function.PERIOD_ADD, 0)
			}

			p := mustPlan(t, mock, "alter table check_t algorithm=copy, "+tc.clause)
			alter := p.GetDdl().GetAlterTable()
			require.Equal(t, planpb.AlterTable_COPY, alter.AlgorithmType)
			parent, err := WithAlterTableDDLReplay(t.Context(), mock.ctxt.DefaultDatabase(), alter.TableDef, alter.CopyTableDef)
			require.NoError(t, err)
			mock.ctxt.SetContext(parent)
			rebuilt := mustPlan(t, mock, alter.CreateTmpTableSql).GetDdl().GetCreateTable().TableDef
			require.Len(t, rebuilt.Checks, 1)
			require.Equal(t, function.EncodeOverloadID(function.PERIOD_DIFF, tc.slot), periodCall(t, rebuilt.Checks[0].Check, function.PERIOD_DIFF).Func.Obj)
			require.Equal(t, function.EncodeOverloadID(function.PERIOD_ADD, tc.slot), periodCall(t, FindColumn(rebuilt.Cols, "g").GeneratedCol.Expr, function.PERIOD_ADD).Func.Obj)
		})
	}
	t.Run("changed default cannot silently reauthor retained period", func(t *testing.T) {
		mock := newCheckAlterOptimizer(t, "create table check_t(id int primary key, p int default 200001, g bigint as (period_diff(p, default(p))) stored)")
		source := mock.ctxt.tables["check_t"]
		source.Name2ColIndex = make(map[string]int32, len(source.Cols))
		for i, col := range source.Cols {
			col.ColId = uint64(i + 1)
			source.Name2ColIndex[col.Name] = int32(i)
		}
		periodCall(t, FindColumn(source.Cols, "g").GeneratedCol.Expr, function.PERIOD_DIFF).Func.Obj = function.EncodeOverloadID(function.PERIOD_DIFF, 0)
		_, err := runOneStmt(mock, t, "alter table check_t alter p set default 200002, algorithm=copy")
		require.ErrorContains(t, err, "stored PERIOD overload")
	})
}
