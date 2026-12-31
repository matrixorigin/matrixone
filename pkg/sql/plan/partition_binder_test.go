// Copyright 2021-2024 Matrix Origin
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
	"context"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestBuildPartitionDefs(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by list columns(a) (partition p1 values in (1, 2));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption

	binder := newTestPartitionBinder(t)

	_, err = binder.buildPartitionDefs(ctx, option)
	require.NoError(t, err)
}

func TestPartitionJSONBoundsUseRequestContext(t *testing.T) {
	proc := testutil.NewPlanProcess(t)
	previous, cancelPrevious := context.WithCancel(t.Context())
	cancelPrevious()
	proc.Ctx = previous
	compiler := NewMockCompilerContext(false, proc)

	for _, tc := range []struct {
		method, clause, invalid string
	}{
		{"range", "values less than", "must be strictly increasing"},
		{"list", "values in", "values must be unique across partitions"},
	} {
		t.Run(tc.method, func(t *testing.T) {
			current, cancel := context.WithCancel(t.Context())
			defer cancel()
			compiler.SetContext(current)
			build := func(document string) (*Plan, error) {
				t.Helper()
				sql := "create table t (a int) partition by " + tc.method + " (a) (partition p0 " +
					tc.clause + " (1), partition p1 " + tc.clause +
					" (json_length(json_extract('" + document + "', '$.n'))))"
				stmt := mustParseStmt(t, t.Context(), sql)
				defer stmt.Free()
				return BuildPlan(compiler, stmt, false, nil)
			}
			p, err := build(`{"n":[1,2]}`)
			require.NoError(t, err)
			require.Len(t, p.GetDdl().GetCreateTable().GetTableDef().GetPartition().GetPartitionDefs(), 2)

			_, err = build(`{"n":[1]}`)
			require.ErrorContains(t, err, tc.invalid)
			require.Same(t, previous, proc.Ctx)

			cancel()
			_, err = build(`{"n":[1,2]}`)
			require.ErrorIs(t, err, context.Canceled)
			require.Same(t, previous, proc.Ctx)
		})
	}
}

func TestConstructListExpression(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by list columns(a) (partition p1 values in (1, 2));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.ListType)

	binder := newTestPartitionBinder(t)

	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
}

func TestConstructListExpression_DuplicateWithinPartitionShouldFail(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by list columns(a) (partition p1 values in (1, 1));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.ListType)

	binder := newTestPartitionBinder(t)

	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 0)
	require.Error(t, err)
}

func TestConstructListExpression_OverlapAcrossPartitionsShouldFail(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by list columns(a) (partition p0 values in (1), partition p1 values in (1,2));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.ListType)

	binder := newTestPartitionBinder(t)

	// validate partition 0 ok
	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
	// validate partition 1 should fail due to overlap value 1
	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 1)
	require.Error(t, err)
}

func TestConstructListExpression_NonOverlapAcrossPartitionsOK(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by list columns(a) (partition p0 values in (1), partition p1 values in (2));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.ListType)

	binder := newTestPartitionBinder(t)

	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
	_, err = binder.constructListExpression(ctx, option, method.ColumnList[0], 1)
	require.NoError(t, err)
}

func TestConstructRangeExpression(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by range columns(a) (partition p1 values less than (1));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	_, err = binder.constructRangeExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
}

func TestConstructRangeExpressionWithMaxValue(t *testing.T) {
	ctx := context.Background()
	sql := "create table t3 ( a int NOT NULL AUTO_INCREMENT, key_num int NOT NULL DEFAULT '0', hiredate date NOT NULL, PRIMARY KEY (a), KEY key_num (key_num) ) PARTITION BY RANGE COLUMNS(a) ( PARTITION p0 VALUES LESS THAN(10), PARTITION p1 VALUES LESS THAN(20), PARTITION p2 VALUES LESS THAN(30), PARTITION p3 VALUES LESS THAN(MAXVALUE) );"
	ast := mustParseStmt(t, ctx, sql)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	// Test p0: a < 10
	expr0, err := binder.constructRangeExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
	require.NotNil(t, expr0)

	// Test p1: 10 <= a < 20
	expr1, err := binder.constructRangeExpression(ctx, option, method.ColumnList[0], 1)
	require.NoError(t, err)
	require.NotNil(t, expr1)

	// Test p2: 20 <= a < 30
	expr2, err := binder.constructRangeExpression(ctx, option, method.ColumnList[0], 2)
	require.NoError(t, err)
	require.NotNil(t, expr2)

	// Test p3: a >= 30 (MAXVALUE partition)
	expr3, err := binder.constructRangeExpression(ctx, option, method.ColumnList[0], 3)
	require.NoError(t, err)
	require.NotNil(t, expr3)

	// Verify that the MAXVALUE partition expression is different from regular partitions
	// The MAXVALUE partition should generate "a >= 30" instead of "30 <= a < MAXVALUE"
	require.NotEqual(t, expr2, expr3, "MAXVALUE partition should generate different expression")
}

func TestConstructRangeExpressionWithMaxValueFirstPartition(t *testing.T) {
	ctx := context.Background()
	sql := "create table t4 ( a int NOT NULL ) PARTITION BY RANGE COLUMNS(a) ( PARTITION p0 VALUES LESS THAN(MAXVALUE) );"
	ast := mustParseStmt(t, ctx, sql)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	// Test p0: all values (MAXVALUE partition)
	expr0, err := binder.constructRangeExpression(ctx, option, method.ColumnList[0], 0)
	require.NoError(t, err)
	require.NotNil(t, expr0)
}

func TestConstructRangeExpression_StrictIncreasing_EqualShouldFail(t *testing.T) {
	ctx := context.Background()
	sql := "create table t2 (a int) partition by range columns(a) (partition p0 values less than (10), partition p1 values less than (10));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	// position 1 should fail since 10 < 10 is false
	_, err = binder.constructRangeExpression(ctx, option, method.ColumnList[0], 1)
	require.Error(t, err)
}

func TestConstructRangeExpression_StrictIncreasing_DecreasingShouldFail(t *testing.T) {
	ctx := context.Background()
	sql := "create table t2 (a int) partition by range columns(a) (partition p0 values less than (20), partition p1 values less than (10));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	// position 1 should fail since 20 < 10 is false
	_, err = binder.constructRangeExpression(ctx, option, method.ColumnList[0], 1)
	require.Error(t, err)
}

func TestConstructRangeExpression_MaxValueMustBeLast(t *testing.T) {
	ctx := context.Background()
	sql := "create table t2 (a int) partition by range columns(a) (partition p0 values less than (MAXVALUE), partition p1 values less than (30));"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.RangeType)

	binder := newTestPartitionBinder(t)

	// position 0 should fail because MAXVALUE must be last
	_, err = binder.constructRangeExpression(ctx, option, method.ColumnList[0], 0)
	require.Error(t, err)

	// position 1 should also fail because previous is MAXVALUE
	_, err = binder.constructRangeExpression(ctx, option, method.ColumnList[0], 1)
	require.Error(t, err)
}

func TestConstructHashExpression(t *testing.T) {
	ctx := context.Background()
	sql := "create table t1 (a int) partition by hash(a) partitions 2;"
	ast, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)

	option := ast.(*tree.CreateTable).PartitionOption
	method := option.PartBy.PType.(*tree.HashType)
	num := option.PartBy.Num

	binder := newTestPartitionBinder(t)

	_, err = binder.constructHashExpression(ctx, num, method, 0)
	require.NoError(t, err)

	_, err = binder.constructHashExpression(ctx, num, method, 1)
	require.NoError(t, err)
}

func newTestPartitionBinder(t testing.TB) *PartitionBinder {
	mock := newTestOptimizer(t)
	builder := NewQueryBuilder(plan.Query_SELECT, mock.CurrentContext(), false, false)
	bindContext := NewBindContext(builder, nil)

	nodeID := builder.appendNode(&Node{
		NodeType:    plan.Node_TABLE_SCAN,
		Stats:       nil,
		ObjRef:      nil,
		TableDef:    newTestTableDef(1, []string{"a"}, []types.T{types.T_int32}),
		BindingTags: []int32{builder.GenNewBindTag()},
	}, bindContext)

	err := builder.addBinding(nodeID, tree.AliasClause{}, bindContext, "")
	if err != nil {
		panic(err)
	}

	return NewPartitionBinder(builder, bindContext)
}

func newTestTableDef(
	id uint64,
	columns []string,
	types []types.T,
) *TableDef {
	def := &TableDef{
		TblId: id,
	}

	for idx, col := range columns {
		def.Cols = append(
			def.Cols,
			&ColDef{
				Name: col,
				Typ:  Type{Id: int32(types[idx])},
			},
		)
	}
	return def
}

func TestRowIDPartitionMetadataShiftsEveryColumn(t *testing.T) {
	col := func(pos int32) *plan.Expr { return &plan.Expr{Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: pos}}} }
	for _, reverse := range []bool{false, true} {
		direct := col(0)
		nested := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: []*plan.Expr{col(0), col(2)}}}}
		args := []*plan.Expr{direct, nested}
		if reverse {
			args[0], args[1] = args[1], args[0]
		}
		expr := &plan.Expr{Expr: &plan.Expr_F{F: &plan.Function{Args: args}}}
		data, err := expr.Marshal()
		require.NoError(t, err)
		decoded, shifted, err := DecodePartitionExpressions(t.Context(), data)
		require.NoError(t, err)
		require.Equal(t, expr, decoded)
		actualDirect, actualNested := shifted.GetF().Args[0], shifted.GetF().Args[1]
		if reverse {
			actualDirect, actualNested = actualNested, actualDirect
		}
		require.Equal(t, int32(1), actualDirect.GetCol().ColPos)
		require.Equal(t, int32(1), actualNested.GetF().Args[0].GetCol().ColPos)
		require.Equal(t, int32(3), actualNested.GetF().Args[1].GetCol().ColPos)
	}
	root := col(2)
	data, err := root.Marshal()
	require.NoError(t, err)
	decoded, shifted, err := DecodePartitionExpressions(t.Context(), data)
	require.NoError(t, err)
	require.Equal(t, int32(2), decoded.GetCol().ColPos)
	require.Equal(t, int32(3), shifted.GetCol().ColPos)
}

func TestDecodePartitionExpressionErrors(t *testing.T) {
	for _, wire := range [][]byte{nil, {0xff}} {
		plain, withRowID, err := DecodePartitionExpressions(t.Context(), wire)
		require.Error(t, err)
		require.Nil(t, plain)
		require.Nil(t, withRowID)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	data, err := MakePlan2Int64ConstExprWithType(1).Marshal()
	require.NoError(t, err)
	plain, shifted, err := DecodePartitionExpressions(ctx, data)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, plain)
	require.Nil(t, shifted)
}

func TestJSONSearchRejectedInPartitionDefinition(t *testing.T) {
	ctx := newTestCompiler(t, false)
	build := func(partition string) (*Plan, error) {
		t.Helper()
		sql := "CREATE TABLE j(id INT, doc VARCHAR(32), search_mode VARCHAR(8), term VARCHAR(32)) " + partition
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		return BuildPlan(ctx, stmt, false, nil)
	}

	const ordinary = "PARTITION BY HASH(id) PARTITIONS 2 SUBPARTITION BY HASH(LENGTH(doc)) SUBPARTITIONS 2"
	planned, err := build(ordinary)
	require.NoError(t, err)
	require.Len(t, planned.GetDdl().GetCreateTable().GetTableDef().GetPartition().GetPartitionDefs(), 2)

	const key = "JSON_LENGTH(JSON_SEARCH(doc, search_mode, term))"
	const bound = `JSON_LENGTH(JSON_SEARCH('["x"]','one','x'))`
	for _, partition := range []string{
		"PARTITION BY HASH(" + key + ")",
		"PARTITION BY HASH(" + key + ") PARTITIONS 2",
		"PARTITION BY HASH(id) PARTITIONS 2 SUBPARTITION BY HASH(" + key + ") SUBPARTITIONS 2",
		"PARTITION BY RANGE(id) SUBPARTITION BY HASH(" + key + ") SUBPARTITIONS 2 (PARTITION p0 VALUES LESS THAN (MAXVALUE))",
		"PARTITION BY RANGE(" + key + ") (PARTITION p0 VALUES LESS THAN (2))",
		"PARTITION BY LIST(" + key + ") (PARTITION p0 VALUES IN (2))",
		"PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (" + bound + "))",
		"PARTITION BY LIST(id) (PARTITION p0 VALUES IN (0), PARTITION p1 VALUES IN (2, " + bound + "))",
		"PARTITION BY RANGE COLUMNS(id, doc) (PARTITION p0 VALUES LESS THAN (1, " + bound + "))",
		"PARTITION BY LIST COLUMNS(id, doc) (PARTITION p0 VALUES IN ((1, 'a'), (2, " + bound + ")))",
	} {
		_, err = build(partition)
		require.ErrorContains(t, err, "JSON_SEARCH is not supported in non-view persisted expressions", partition)
	}
}
