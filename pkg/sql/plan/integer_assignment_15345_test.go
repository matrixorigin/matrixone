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
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestIntegerAssignment15345Literal(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.T_uint8.ToType()
	n := tree.NewNumVal(int64(300), "300", false, tree.P_int64)
	for _, tc := range []struct {
		mode   string
		ignore bool
		name   string
	}{
		{"STRICT_TRANS_TABLES", true, "cast_ignore"},
		{"", false, "cast_assign"},
		{"STRICT_ALL_TABLES", false, ""},
	} {
		proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return tc.mode, nil })
		expr, err := MakeInsertValueConstExpr(proc, n, &typ, tc.ignore)
		if tc.name == "" {
			require.Error(t, err)
			continue
		}
		require.NoError(t, err)
		require.Equal(t, tc.name, expr.GetF().GetFunc().GetObjName())
	}
}

func TestIntegerAssignment15345ValuesModeSnapshot(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	proc := mock.CurrentContext().GetProcess()
	lookups := 0
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		if name == "sql_mode" {
			lookups++
			return "", nil
		}
		return nil, nil
	})
	typ := types.T_uint8.ToType()
	table := &TableDef{Name: "integer_target", Cols: []*ColDef{{Name: "v", Typ: makePlan2Type(&typ)}}, Name2ColIndex: map[string]int32{"v": 0}}
	values := &tree.ValuesClause{}
	for i := 0; i < 64; i++ {
		values.Rows = append(values.Rows, tree.Exprs{tree.NewNumVal(int64(300), "300", false, tree.P_int64)})
	}
	root, err := builder.buildValueScan(false, false, NewBindContext(builder, nil), table, values, []string{"v"})
	require.NoError(t, err)
	require.Equal(t, 1, lookups)
	data := builder.qry.Nodes[builder.qry.Nodes[root].Children[0]].RowsetData.Cols[0].Data
	require.Len(t, data, 64)
	for _, cell := range data {
		require.Equal(t, "cast_assign", cell.Expr.GetF().GetFunc().GetObjName())
	}
}

func TestIntegerAssignment15345ValuesRowPrepared(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), true, true)
	builder.isInsertIgnore = true
	ctx := NewBindContext(builder, nil)
	typ := types.T_uint64.ToType()
	ctx.numericProjectionTypes = []Type{makePlan2Type(&typ)}
	values := &tree.ValuesClause{Rows: []tree.Exprs{{tree.NewParamExpr(0)}}}
	node, _, err := builder.bindValues(ctx, values)
	require.NoError(t, err)
	expr := builder.qry.Nodes[node].RowsetData.Cols[0].Data[0].Expr
	require.Equal(t, "cast_ignore", expr.GetF().GetFunc().GetObjName())
	require.NotNil(t, expr.GetF().Args[0].GetP())
	require.Equal(t, int32(types.T_uint64), expr.Typ.Id)
}

func TestIntegerAssignment15345GeneratedCastCompatibility(t *testing.T) {
	mock := NewMockOptimizer(false)
	builder := NewQueryBuilder(planpb.Query_INSERT, mock.CurrentContext(), false, true)
	target := Type{Id: int32(types.T_uint8)}
	source := &Expr{Typ: Type{Id: int32(types.T_int64)}}
	stored, err := forceCastExprWithName(builder.GetContext(), source, target, "cast")
	require.NoError(t, err)
	require.Equal(t, "cast_assign", builder.applyGeneratedColumnAssignmentCast(stored, false).GetF().GetFunc().GetObjName())
	require.Equal(t, "cast_ignore", builder.applyGeneratedColumnAssignmentCast(stored, true).GetF().GetFunc().GetObjName())
	stored.GetF().SyntaxExplicitCast = true
	require.Same(t, stored, builder.applyGeneratedColumnAssignmentCast(stored, true))
}
