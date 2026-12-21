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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/stretchr/testify/require"
)

// unarySignOperands returns the operand type of every unary sign in expr.
func unarySignOperands(t *testing.T, expr *planpb.Expr) []types.T {
	t.Helper()
	var operands []types.T
	require.NoError(t, planpb.VisitExprTree(expr, func(node *planpb.Expr) error {
		if fn := node.GetF(); fn != nil && (fn.Func.ObjName == "unary_minus" || fn.Func.ObjName == "unary_plus") {
			operands = append(operands, types.T(fn.Args[0].Typ.Id))
		}
		return nil
	}))
	return operands
}

// A table stores its expressions bound, and DUMP/LOAD accepts them only when
// their SQL text binds to the same tree again. So they keep the 8-bit operand
// that catalogs already contain, while a query reads the whole value.
func TestStoredUnarySignKeepsCatalogBinding(t *testing.T) {
	compiler := NewMockCompilerContext(false, newPlanTestProcess(t))
	compiler.tables["t"] = &planpb.TableDef{Name: "t"}
	def := buildTableDumpLabelEraTableDef(t, compiler, `create table t(
		e enum('a','b'), x text, b varbinary(20),
		d bigint default (-e),
		g bigint generated always as (-x) stored,
		check (-e < 0), check (+b >= 0))`)

	stored := make(map[string]*planpb.Expr)
	for _, item := range tableDumpExpressions(def) {
		if operands := unarySignOperands(t, item.expr); len(operands) > 0 {
			stored[item.kind+" "+operands[0].String()] = item.expr
		}
	}
	require.Contains(t, stored, "default "+types.T_int8.String())
	require.Contains(t, stored, "generated "+types.T_int8.String())
	require.Contains(t, stored, "check "+types.T_int8.String())
	require.Contains(t, stored, "check "+types.T_uint8.String())
	require.Len(t, stored, 4)

	_, err := AnalyzeTableDumpBindings(compiler, def, def)
	require.NoError(t, err)
}

func TestPartitionUnarySignKeepsCatalogBinding(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, `create table t(e enum('a','b'))
		partition by list (-e) (partition p0 values in (-1), partition p1 values in (-2))`, 1)
	require.NoError(t, err)
	defer stmt.Free()
	built, err := BuildPlan(NewMockCompilerContext(false, newPlanTestProcess(t)), stmt, false, nil)
	require.NoError(t, err)
	partition := built.GetDdl().GetCreateTable().GetTableDef().GetPartition()
	require.Len(t, partition.GetPartitionDefs(), 2)
	for _, def := range partition.GetPartitionDefs() {
		// The column is under one sign; the listed value can have its own.
		require.Contains(t, unarySignOperands(t, def.Def), types.T_int8)
	}
}

func TestPersistedBindingRestoresQueryContext(t *testing.T) {
	binder := NewGeneratedColBinder(t.Context(), []string{"x"}, []planpb.Type{{Id: int32(types.T_text)}})
	negated := tree.NewUnaryExpr(tree.UNARY_MINUS, tree.NewUnresolvedColName("x"))

	stored, err := binder.bindPersistedExpr(negated, 0, false)
	require.NoError(t, err)
	require.Equal(t, []types.T{types.T_int8}, unarySignOperands(t, stored))

	query, err := binder.BindExpr(negated, 0, false)
	require.NoError(t, err)
	require.Equal(t, []types.T{types.T_int64}, unarySignOperands(t, query))
}
