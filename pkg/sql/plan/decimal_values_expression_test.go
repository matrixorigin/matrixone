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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

const decimalValuesStrictMode = "STRICT_TRANS_TABLES"

func decimalValuesFixture(t *testing.T, columns string) (*MockOptimizer, *TableDef, *process.Process, *int) {
	t.Helper()
	proc := testutil.NewPlanProcess(t)
	lookups := new(int)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (any, error) {
		switch name {
		case "sql_mode":
			*lookups += 1
			return decimalValuesStrictMode, nil
		case "div_precision_increment":
			return int64(4), nil
		default:
			return nil, nil
		}
	})
	mock := NewMockOptimizer(proc)
	mock.ctxt.SetSqlModeOverride(decimalValuesStrictMode)
	const name = "decimal_values_target"
	table := mustPlan(t, mock, "create table "+name+"("+columns+")").GetDdl().GetCreateTable().GetTableDef()
	table.TableType = catalog.SystemOrdinaryRel
	table.TblId = 32509
	table.Cols = append(table.Cols, &ColDef{
		Name: catalog.Row_ID, Hidden: true, Typ: types.T_Rowid.ToType().PlanType(),
	})
	qualified := mockQualifiedTableName("tpch", name)
	ref := &ObjectRef{SchemaName: "tpch", ObjName: name, Obj: int64(table.TblId)}
	mock.ctxt.tables[name] = table
	mock.ctxt.objects[name] = ref
	mock.ctxt.tablesByQualifiedName[qualified] = table
	mock.ctxt.objectsByQualifiedName[qualified] = ref
	mock.ctxt.legacyTableOwners[name] = qualified
	mock.ctxt.legacyObjectOwners[name] = qualified
	mock.ctxt.id2name[table.TblId] = qualified
	return mock, table, proc, lookups
}

func evalDecimalValuesCell(t *testing.T, proc *process.Process, expr *Expr) (types.Type, any) {
	t.Helper()
	require.NotNil(t, expr)
	vec, free, err := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
	if free != nil {
		defer free()
	}
	require.NoError(t, err)
	require.NotNil(t, vec)
	require.Equal(t, 1, vec.Length())
	if vec.IsNull(0) {
		return *vec.GetType(), nil
	}
	require.True(t, vec.GetType().Oid.IsDecimal(), "actual type: %v", vec.GetType())
	return *vec.GetType(), vector.GetAny(vec, 0, false)
}

func decimalValuesScan(t *testing.T, query *Query) *planpb.Node {
	t.Helper()
	require.NotNil(t, query)
	var scans []*planpb.Node
	for _, node := range query.Nodes {
		if node.NodeType == planpb.Node_VALUE_SCAN && node.RowsetData != nil {
			scans = append(scans, node)
		}
	}
	require.Len(t, scans, 1)
	return scans[0]
}

func requireDecimalValuesRows(t *testing.T, proc *process.Process, scan *planpb.Node, col int, target Type, want []string) {
	t.Helper()
	column := scan.GetTableDef().Cols[col]
	require.Equal(t, target.Id, column.Typ.Id)
	require.Equal(t, target.Width, column.Typ.Width)
	require.Equal(t, target.Scale, column.Typ.Scale)
	require.Equal(t, int32(len(want)), scan.RowsetData.RowCount)
	rows := scan.RowsetData.Cols[col].Data
	require.Len(t, rows, len(want))
	for i, expected := range want {
		expr := rows[i].Expr
		typ, value := evalDecimalValuesCell(t, proc, expr)
		if expected == "NULL" {
			require.Nil(t, value, "row %d", i)
			continue
		}
		require.Equal(t, target.Width, expr.Typ.Width, "row %d", i)
		require.Equal(t, target.Scale, expr.Typ.Scale, "row %d", i)
		require.Equal(t, types.T(target.Id), typ.Oid, "row %d", i)
		require.Equal(t, target.Scale, typ.Scale, "row %d", i)
		require.Equal(t, expected, types.ValueText(typ, value), "row %d", i)
	}
}

func TestDecimalValuesExpressionSource(t *testing.T) {
	mock, table, proc, _ := decimalValuesFixture(t, "v decimal(5,4)")
	probe := mock.ctxt
	// Disable folding only for the binder so we can inspect the source operands.
	probe.GetProcessFunc = func() *process.Process { return nil }
	builder := NewQueryBuilder(planpb.Query_INSERT, &probe, false, true)
	builder.isBindingDMLWrite = true
	target := table.Cols[0].Typ
	binder := NewDefaultBinder(builder.GetContext(), builder, NewBindContext(builder, nil), target, nil)
	const large = "18446744073709551617"
	for _, tc := range []struct {
		name, sql, left, right, result string
		leftKind, rightKind            tree.P_TYPE
		leftCoefficient                types.Decimal64
	}{
		{"below_half", "0.00004+0.00004", "0.00004", "0.00004", "0.00008", tree.P_float64, tree.P_float64, 4},
		{"at_half", "0.00005+0.00005", "0.00005", "0.00005", "0.00010", tree.P_float64, tree.P_float64, 5},
		{"wide_dividend", "10.0/3", "10.0", "3", "3.33333", tree.P_float64, tree.P_int64, 100},
		{"large_exact_integer", large + "-18446744073709551616", large, "18446744073709551616", "1", tree.P_decimal, tree.P_decimal, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := mustParseStmt(t, builder.GetContext(), "insert into decimal_values_target values ("+tc.sql+")")
			defer stmt.Free()
			insert, ok := stmt.(*tree.Insert)
			require.True(t, ok)
			values, ok := insert.Rows.Select.(*tree.ValuesClause)
			require.True(t, ok)
			input, ok := values.Rows[0][0].(*tree.BinaryExpr)
			require.True(t, ok)
			left, ok := input.Left.(*tree.NumVal)
			require.True(t, ok)
			right, ok := input.Right.(*tree.NumVal)
			require.True(t, ok)
			require.Equal(t, tc.leftKind, left.ValType)
			require.Equal(t, tc.rightKind, right.ValType)
			require.Equal(t, tc.left, left.String())
			require.Equal(t, tc.right, right.String())

			leaf, err := binder.BindExpr(left, 0, false)
			require.NoError(t, err)
			typ, coefficient := evalDecimalValuesCell(t, proc, leaf)
			require.Equal(t, tc.left, types.ValueText(typ, coefficient))
			if tc.leftKind == tree.P_float64 {
				require.Equal(t, tc.leftCoefficient, coefficient)
			}

			source, err := bindInsertValueExpr(binder, input, target)
			require.NoError(t, err)
			typ, coefficient = evalDecimalValuesCell(t, proc, source)
			require.Equal(t, tc.result, types.ValueText(typ, coefficient))
		})
	}
}

func TestDecimalValuesExpressionAssignment(t *testing.T) {
	for _, tc := range []struct {
		name, columns, statement string
		want                     []string
	}{
		{"multiple_rows", "id int primary key, v decimal(5,4) default 1.2345",
			"insert into decimal_values_target values (1,0.00004+0.00004),(2,0.00005+0.00005),(3,(-0.00004)+(-0.00004)),(4,-(0.00005+0.00005)),(5,null),(6,default)",
			[]string{"0.0001", "0.0001", "-0.0001", "-0.0001", "NULL", "1.2345"}},
		{"thresholds", "id int primary key, v decimal(5,4)",
			"insert into decimal_values_target values (1,0.000040+0.000009),(2,0.000040+0.000010),(3,0.000040+0.000011),(4,-(0.000040+0.000009)),(5,-(0.000040+0.000010)),(6,-(0.000040+0.000011))",
			[]string{"0.0000", "0.0001", "0.0001", "0.0000", "-0.0001", "-0.0001"}},
		{"replace_nested", "id int primary key, v decimal(5,4)",
			"replace into decimal_values_target values (1,(0.00004+0.00004)*2),(2,mod(0.00016,0.00010)),(3,abs(0.00004)+0.00004),(4,abs(0.00004+0.00004)),(5,((+0.00004)+0.00004))",
			[]string{"0.0002", "0.0001", "0.0001", "0.0001", "0.0001"}},
		{"explicit_cast", "id int primary key, v decimal(5,4)",
			"insert into decimal_values_target values (1,cast(0.00004 as decimal(10,5))+cast(0.00004 as decimal(10,5))),(2,cast(0.00004+0.00004 as decimal(10,5))),(3,cast(0.00004 as decimal(5,4))+cast(0.00004 as decimal(5,4))),(4,cast(0.00005 as decimal(5,4))+cast(0.00005 as decimal(5,4)))",
			[]string{"0.0001", "0.0001", "0.0000", "0.0002"}},
		{"wide_inputs", "id int primary key, v decimal(5,4)",
			"insert into decimal_values_target values (1,10.0/3),(2,10.0-9.0),(3,9.0/3),(4,10/3),(5,18446744073709551617-18446744073709551616),(6,9.99994+0.00000)",
			[]string{"3.3333", "1.0000", "3.0000", "3.3333", "1.0000", "9.9999"}},
		{"scalar_roots", "id int primary key, v decimal(5,4)",
			"insert into decimal_values_target values (1,0.00004),(2,((0.00005))),(3,3),(4,0x03)",
			[]string{"0.0000", "0.0001", "3.0000", "3.0000"}},
		{"replace_set", "id int primary key, v decimal(5,4) default 1.2345",
			"replace into decimal_values_target set id=1,v=v+0.00004+0.00004",
			[]string{"1.2346"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock, table, proc, _ := decimalValuesFixture(t, tc.columns)
			query := mustPlan(t, mock, tc.statement).GetQuery()
			scan := decimalValuesScan(t, query)
			requireDecimalValuesRows(t, proc, scan, 1, table.Cols[1].Typ, tc.want)
		})
	}

	t.Run("legacy_no_key_odku", func(t *testing.T) {
		mock, table, proc, _ := decimalValuesFixture(t, "v decimal(5,4)")
		query := mustPlan(t, mock, "insert into decimal_values_target(v) values (0.00004+0.00004) on duplicate key update v=values(v)").GetQuery()
		require.False(t, query.HasODKUResultTracking())
		var hasAllocator bool
		for _, node := range query.Nodes {
			hasAllocator = hasAllocator || node.GetPreInsertCtx().GetHasAutoCol()
		}
		require.True(t, hasAllocator, "legacy insertion must allocate the hidden key")
		requireDecimalValuesRows(t, proc, decimalValuesScan(t, query), 0, table.Cols[0].Typ, []string{"0.0001"})
	})
}

func TestDecimalValuesExpressionColumnWidths(t *testing.T) {
	for _, tc := range []struct {
		width, scale int
		expr, want   string
	}{
		{5, 0, "0.4+0.4", "1"},
		{5, 5, "0.00004+0.00004", "0.00008"},
		{6, 4, "0.00004+0.00004", "0.0001"},
		{16, 4, "0.00004+0.00004", "0.0001"},
		{17, 4, "0.00004+0.00004", "0.0001"},
		{38, 4, "0.00004+0.00004", "0.0001"},
		{39, 4, "0.00004+0.00004", "0.0001"},
	} {
		decl := fmt.Sprintf("decimal(%d,%d)", tc.width, tc.scale)
		t.Run(decl, func(t *testing.T) {
			mock, table, proc, _ := decimalValuesFixture(t, "id int primary key,v "+decl)
			query := mustPlan(t, mock, "insert into decimal_values_target values (1,"+tc.expr+")").GetQuery()
			requireDecimalValuesRows(t, proc, decimalValuesScan(t, query), 1, table.Cols[1].Typ, []string{tc.want})
		})
	}
}

func TestDecimalValuesExpressionStrictRange(t *testing.T) {
	for _, tc := range []struct {
		expression string
		result     string
	}{
		{"9.99994+0.00001", "9.99995"},
		{"9.9999+0.0001", "10.0000"},
		{"-(9.9999+0.0001)", "-10.0000"},
	} {
		t.Run(tc.expression, func(t *testing.T) {
			mock, _, proc, _ := decimalValuesFixture(t, "id int primary key,v decimal(5,4)")
			p, err := runOneStmt(mock, t, "insert into decimal_values_target values (1,"+tc.expression+")")
			if err == nil {
				expr := computedRowsetExprAt(decimalValuesScan(t, p.GetQuery()), 1, 0)
				require.NotNil(t, expr)
				_, free, evalErr := colexec.GetReadonlyResultFromExpression(proc, expr, []*batch.Batch{batch.EmptyForConstFoldBatch})
				if free != nil {
					defer free()
				}
				err = evalErr
			}
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected a DECIMAL conversion error, got %v", err)
			require.ErrorContains(t, err, tc.result+" beyond the range, can't be converted to Decimal64(5,4)")
		})
	}
}

func TestDecimalValuesExpressionRejectsOversizedSource(t *testing.T) {
	mock, _, _, _ := decimalValuesFixture(t, "id int primary key,v decimal(5,4)")
	literal := strings.Repeat("9", 77) + ".1"
	_, err := runOneStmt(mock, t, "insert into decimal_values_target values (1,"+literal+"-"+literal+")")
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "expected an invalid DECIMAL source, got %v", err)
	require.ErrorContains(t, err, literal+" beyond the range")
}

func TestDecimalValuesExpressionTypedRebind(t *testing.T) {
	for _, tc := range []struct {
		name, expression string
		parameterCount   int
		want             [3]string
		wantInteger      string
	}{
		{"both_parameters", "?+?", 2, [3]string{"0.0001", "0.0002", "NULL"}, "2.0000"},
		{"right_literal", "?+0.00004", 1, [3]string{"0.0001", "0.0002", "NULL"}, "1.0000"},
		{"left_literal", "0.00005+?", 1, [3]string{"0.0001", "0.0002", "NULL"}, "1.0001"},
		{"bare_parameter", "?", 1, [3]string{"0.0000", "0.0001", "NULL"}, "1.0000"},
		{"explicit_cast", "cast(? as decimal(10,5))+0.00005", 1, [3]string{"0.0001", "0.0002", "NULL"}, "1.0001"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock, table, proc, _ := decimalValuesFixture(t, "id int primary key,v decimal(5,4)")
			stmt := mustParseStmt(t, mock.ctxt.GetContext(), "insert into decimal_values_target values (1,"+tc.expression+")")
			defer stmt.Free()
			require.Equal(t, tc.parameterCount, int(tree.ParameterCount(stmt)))
			decimalType := types.New(types.T_decimal64, 5, 5)
			for i, value := range []string{"0.00004", "0.00011", ""} {
				checkDecimalValuesRebind(t, mock, proc, stmt, table.Cols[1].Typ, tc.parameterCount, decimalType, value, tc.want[i])
			}
			checkDecimalValuesRebind(t, mock, proc, stmt, table.Cols[1].Typ, tc.parameterCount, types.T_int64.ToType(), "1", tc.wantInteger)
			// Switch back to DECIMAL. Rounding either half-unit before addition
			// would yield 0.0002 for a literal plus a bound 0.00005.
			checkDecimalValuesRebind(t, mock, proc, stmt, table.Cols[1].Typ, tc.parameterCount, decimalType, "0.00005", "0.0001")
			checkDecimalValuesRebind(t, mock, proc, stmt, table.Cols[1].Typ, tc.parameterCount, decimalType, "0.00004", tc.want[0])
		})
	}
}

func checkDecimalValuesRebind(t *testing.T, mock *MockOptimizer, proc *process.Process, stmt tree.Statement,
	target Type, count int, source types.Type, text, expected string) {
	t.Helper()
	params := vector.NewVec(types.T_text.ToType(), proc.Mp())
	defer func() {
		proc.SetPrepareParams(nil)
		params.Free(proc.Mp())
	}()
	bindings := make([]PreparedSourceBinding, count)
	values := make([]any, count)
	for i := range bindings {
		require.NoError(t, vector.AppendBytes(params, []byte(text), text == "", proc.Mp()))
		bindings[i] = PreparedSourceBinding{Position: int32(i), Type: source}
		if text != "" {
			values[i] = ParamValue{Value: text, SourceType: source, HasSourceType: true, IsBinaryProtocol: true}
		}
	}
	proc.SetPrepareParams(params)
	plan, err := BuildPreparedExecutionPlan(&mock.ctxt, stmt, bindings, values)
	require.NoError(t, err)
	requireDecimalValuesRows(t, proc, decimalValuesScan(t, plan.Plan.GetQuery()), 1, target, []string{expected})
}

func TestDecimalValuesExpressionModeLookups(t *testing.T) {
	for _, verb := range []string{"insert", "replace"} {
		t.Run(verb, func(t *testing.T) {
			mock, _, _, lookups := decimalValuesFixture(t, "id int primary key,v decimal(5,4)")
			*lookups = 0
			mustPlan(t, mock, verb+" into decimal_values_target values (1,0.00004+0.00004)")
			single := *lookups
			require.Positive(t, single)
			*lookups = 0
			mustPlan(t, mock, verb+" into decimal_values_target values (1,0.00004+0.00004),(2,0.00005+0.00005),(3,0.00004+0.00004),(4,0.00005+0.00005),(5,0.00004+0.00004),(6,0.00005+0.00005)")
			require.LessOrEqual(t, *lookups, single+2)
		})
	}
}
