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

package plan

import (
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// arithmeticSourceType returns the type an operand had before any cast.
func arithmeticSourceType(expr *planpb.Expr) types.T {
	for expr.GetF() != nil && expr.GetF().Func.ObjName == "cast" {
		expr = expr.GetF().Args[0]
	}
	return types.T(expr.Typ.Id)
}

func TestEnumSetArithmeticConvertsStringOperandToDouble(t *testing.T) {
	storages := map[string]planpb.Type{
		"enum": {Id: int32(types.T_enum), Enumvalues: "1,9"},
		"set":  {Id: int32(types.T_uint64), Enumvalues: "1,9"},
	}
	texts := []types.T{types.T_varchar, types.T_char, types.T_text, types.T_rune4}
	for name, storage := range storages {
		for _, text := range texts {
			for _, op := range []string{"+", "-", "*", "%"} {
				for _, operands := range [][2]string{{"n_name", "n_comment"}, {"n_comment", "n_name"}} {
					sql := fmt.Sprintf("select %s %s %s from nation", operands[0], op, operands[1])
					t.Run(fmt.Sprintf("%s/%s/%s", name, text, sql), func(t *testing.T) {
						mock := NewMockOptimizer(false, newPlanTestProcess(t))
						cols := mock.ctxt.tables["nation"].Cols
						cols[1].Typ = storage
						cols[3].Typ = planpb.Type{Id: int32(text), Width: 20}

						pl, err := runOneExprStmt(mock, t, sql)
						require.NoError(t, err)
						expr := pl.GetQuery().Nodes[1].ProjectList[0]
						require.Equal(t, types.T_float64, types.T(expr.Typ.Id))
						require.False(t, containsEnumOrSetDisplayValue(expr))
						args := expr.GetF().Args
						require.Len(t, args, 2)
						for i, column := range operands {
							require.Equal(t, types.T_float64, types.T(args[i].Typ.Id))
							want := text
							if column == "n_name" {
								want = types.T(storage.Id)
							}
							require.Equal(t, want, arithmeticSourceType(args[i]))
						}
					})
				}
			}
		}
	}
}

// IF, NULLIF, IFNULL and COALESCE return the ordinal or bitmap as a plain integer.
func TestEnumSetArithmeticThroughSelectors(t *testing.T) {
	for _, storage := range []planpb.Type{
		{Id: int32(types.T_enum), Enumvalues: "1,9"},
		{Id: int32(types.T_uint64), Enumvalues: "1,9"},
	} {
		for _, selector := range []string{
			"if(n_nationkey = 1, n_name, n_name)",
			"if(n_nationkey = 1, n_name, 1)",
			"nullif(n_name, 1)",
			"coalesce(n_name, n_name)",
			"ifnull(nullif(n_name, 1), 0)",
		} {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			mock.ctxt.tables["nation"].Cols[1].Typ = storage
			pl, err := runOneExprStmt(mock, t, "select "+selector+" + n_comment from nation")
			require.NoError(t, err)
			require.Equal(t, types.T_float64, types.T(pl.GetQuery().Nodes[1].ProjectList[0].Typ.Id), selector)
		}
	}
}

// Numeric operands keep the integer domain of the ordinal or bitmap, and an
// integer column next to a string keeps its own conversion rule.
func TestEnumSetArithmeticKeepsOtherOperandTypes(t *testing.T) {
	for _, tc := range []struct {
		storage planpb.Type
		sql     string
		want    types.T
	}{
		{planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}, "select n_name + n_regionkey from nation", types.T_int64},
		{planpb.Type{Id: int32(types.T_uint64), Enumvalues: "1,9"}, "select n_name + cast(n_comment as unsigned) from nation", types.T_uint64},
		{planpb.Type{Id: int32(types.T_uint64), Enumvalues: "1,9"}, "select 0x20000000000001 % n_name from nation", types.T_uint64},
		{planpb.Type{Id: int32(types.T_uint64), Enumvalues: "1,9"}, "select n_name * b'11' from nation", types.T_uint64},
		{planpb.Type{Id: int32(types.T_enum), Enumvalues: "1,9"}, "select cast(n_name as unsigned) + n_comment from nation", types.T_uint64},
		{planpb.Type{Id: int32(types.T_uint16)}, "select n_name + n_comment from nation", types.T_uint16},
		{planpb.Type{Id: int32(types.T_uint16)}, "select if(n_nationkey = 1, n_name, n_name) + n_comment from nation", types.T_uint16},
	} {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["nation"].Cols[1].Typ = tc.storage
		pl, err := runOneExprStmt(mock, t, tc.sql)
		require.NoError(t, err)
		require.Equal(t, tc.want, types.T(pl.GetQuery().Nodes[1].ProjectList[0].Typ.Id), tc.sql)
	}
}

// A stored definition is verified by binding its SQL again, so generated
// columns and CHECK constraints keep the binding existing tables were saved
// with.
func TestEnumSetStringArithmeticKeepsStoredBinding(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler,
		"create table t(e enum('1','9'), s set('1','9'), v varchar(20), g bigint generated always as (e + v) stored, check (v % s < 10))")

	for _, root := range []*planpb.Expr{tableDumpLabelEraGeneratedExpr(t, def), tableDumpLabelEraCheckExpr(t, def)} {
		require.NoError(t, planpb.VisitExprTree(root, func(expr *planpb.Expr) error {
			require.NotEqual(t, types.T_float64, types.T(expr.Typ.Id))
			return nil
		}))
	}
	_, err := AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
}
