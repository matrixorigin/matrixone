// Copyright 2025 Matrix Origin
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
	"context"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/buffer"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/metric"
)

func Test_runSql(t *testing.T) {
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime("", rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		return executor.Result{}, nil
	}))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	proc := testutil.NewProcess(t)
	proc.Base.SessionInfo.Buf = buffer.New()

	ctx := context.Background()
	proc.Ctx = context.Background()
	proc.ReplaceTopCtx(ctx)

	compilerContext := NewMockCompilerContext2(ctrl)
	compilerContext.EXPECT().GetProcess().Return(proc).AnyTimes()

	_, err := runSql(compilerContext, "")
	require.Error(t, err, "internal error: no account id in context")
}

func TestGetSqlForFkReferredToEscapesStringLiterals(t *testing.T) {
	sql := GetSqlForFkReferredTo("db\\name", "quote'src")
	require.Contains(t, sql, "refer_db_name = 'db\\\\name'")
	require.Contains(t, sql, "refer_table_name = 'quote\\'src'")
	require.Contains(t, sql, "table_name != 'quote\\'src'")
}

func TestGetSqlForAddFkEscapesStringLiterals(t *testing.T) {
	fkData := &FkData{
		Def: &plan.ForeignKeyDef{
			Name:     "fk'child",
			OnDelete: plan.ForeignKeyDef_CASCADE,
			OnUpdate: plan.ForeignKeyDef_RESTRICT,
		},
		Cols:            &plan.FkColName{Cols: []string{"child'col"}},
		ColsReferred:    &plan.FkColName{Cols: []string{"parent'col"}},
		ParentDbName:    "parent\\db",
		ParentTableName: "parent'table",
	}

	sql := getSqlForAddFk("child'db", "child\\table", fkData)
	require.Contains(t, sql, "'fk\\'child'")
	require.Contains(t, sql, "'child\\'db'")
	require.Contains(t, sql, "'child\\\\table'")
	require.Contains(t, sql, "'child\\'col'")
	require.Contains(t, sql, "'parent\\\\db'")
	require.Contains(t, sql, "'parent\\'table'")
	require.Contains(t, sql, "'parent\\'col'")
}

func TestGetSqlForCheckHasDBRefersToEscapesStringLiterals(t *testing.T) {
	sql := getSqlForCheckHasDBRefersTo("db'name")
	require.Contains(t, sql, "refer_db_name = 'db\\'name'")
	require.Contains(t, sql, "db_name != 'db\\'name'")
}

func TestGetSqlForTransferAlterCopyFk(t *testing.T) {
	prepare, finalize := GetSqlForTransferAlterCopyFk(
		"db'1",
		"source'child",
		"copy'child",
	)

	require.Equal(t, []string{
		"delete from `mo_catalog`.`mo_foreign_keys` where db_name = 'db\\'1' and table_name = 'copy\\'child'",
		"update `mo_catalog`.`mo_foreign_keys` set table_name = 'copy\\'child' where db_name = 'db\\'1' and table_name = 'source\\'child'",
	}, prepare)
	require.Equal(t, []string{
		"update `mo_catalog`.`mo_foreign_keys` set table_name = 'source\\'child' where db_name = 'db\\'1' and table_name = 'copy\\'child'",
	}, finalize)
}

func TestGetSqlForAddFkEscapesCatalogValues(t *testing.T) {
	fk := &FkData{
		ParentDbName:    `parent\db'name`,
		ParentTableName: `parent\table'name`,
		Cols: &plan.FkColName{Cols: []string{
			`child\col'name`,
			`child_col_two`,
		}},
		ColsReferred: &plan.FkColName{Cols: []string{
			`parent\col'name`,
			`parent_col_two`,
		}},
		Def: &plan.ForeignKeyDef{
			Name:     `fk\name'one`,
			OnDelete: plan.ForeignKeyDef_CASCADE,
			OnUpdate: plan.ForeignKeyDef_RESTRICT,
		},
	}

	require.Equal(t,
		"insert into `mo_catalog`.`mo_foreign_keys`   values "+
			"('fk\\\\name\\'one','0','child\\'db\\\\part','0','child\\\\table\\'name','0','child\\\\col\\'name','0','parent\\\\db\\'name','0','parent\\\\table\\'name','0','parent\\\\col\\'name','0','CASCADE','RESTRICT'),"+
			"('fk\\\\name\\'one','0','child\\'db\\\\part','0','child\\\\table\\'name','0','child_col_two','0','parent\\\\db\\'name','0','parent\\\\table\\'name','0','parent_col_two','0','CASCADE','RESTRICT')",
		getSqlForAddFk(`child'db\part`, `child\table'name`, fk),
	)
}

func TestFkCatalogMutationSqlEscapesIdentifiers(t *testing.T) {
	const (
		db         = `db'name\part`
		table      = `table'name\part`
		oldName    = `old'name\part`
		newName    = `new'name\part`
		constraint = `fk'name\part`
	)

	require.Equal(t,
		"delete from `mo_catalog`.`mo_foreign_keys` where db_name = 'db\\'name\\\\part' and table_name = 'table\\'name\\\\part'",
		getSqlForDeleteTable(db, table))
	require.Equal(t,
		"delete from `mo_catalog`.`mo_foreign_keys` where constraint_name = 'fk\\'name\\\\part' and db_name = 'db\\'name\\\\part' and table_name = 'table\\'name\\\\part'",
		getSqlForDeleteConstraint(db, table, constraint))
	require.Equal(t,
		"delete from `mo_catalog`.`mo_foreign_keys` where db_name = 'db\\'name\\\\part'",
		getSqlForDeleteDB(db))
	require.Equal(t, []string{
		"update `mo_catalog`.`mo_foreign_keys` set table_name = 'new\\'name\\\\part' where db_name = 'db\\'name\\\\part' and table_name = 'old\\'name\\\\part' ; ",
		"update `mo_catalog`.`mo_foreign_keys` set refer_table_name = 'new\\'name\\\\part' where refer_db_name = 'db\\'name\\\\part' and refer_table_name = 'old\\'name\\\\part' ; ",
	}, getSqlForRenameTable(db, oldName, newName))
	require.Equal(t, []string{
		"update `mo_catalog`.`mo_foreign_keys` set column_name = 'new\\'name\\\\part' where db_name = 'db\\'name\\\\part' and table_name = 'table\\'name\\\\part' and column_name = 'old\\'name\\\\part' ; ",
		"update `mo_catalog`.`mo_foreign_keys` set refer_column_name = 'new\\'name\\\\part' where refer_db_name = 'db\\'name\\\\part' and refer_table_name = 'table\\'name\\\\part' and refer_column_name = 'old\\'name\\\\part' ; ",
	}, getSqlForRenameColumn(db, table, oldName, newName))
	require.Equal(t,
		"select count(*) > 0 from `mo_catalog`.`mo_foreign_keys` where refer_db_name = 'db\\'name\\\\part' and db_name != 'db\\'name\\\\part';",
		getSqlForCheckHasDBRefersTo(db))
}

func Test_buildPreDeleteFullTextIndexAsync(t *testing.T) {
	{
		//invalid json
		idxdef := &plan.IndexDef{
			IndexAlgoParams: `{"async":1}`,
		}

		err := buildPreDeleteFullTextIndex(nil, nil, nil, nil, idxdef, 0, nil, nil)
		require.NotNil(t, err)
	}

	{

		// async true
		idxdef := &plan.IndexDef{
			IndexAlgoParams: `{"async":"true"}`,
		}

		err := buildPreDeleteFullTextIndex(nil, nil, nil, nil, idxdef, 0, nil, nil)
		require.Nil(t, err)
	}

}

// Test WITH clause support for INSERT statement (Issue #22583)
func TestBuildWithInsert(t *testing.T) {
	sqls := []string{
		"WITH cte AS (SELECT * FROM t1 WHERE id = 1) INSERT INTO t1 SELECT id + 10, name, value FROM cte",
		"WITH cte AS (SELECT id, name FROM t1) INSERT INTO t1 (id, name, value) SELECT id + 20, name, 100 FROM cte",
		"WITH cte1 AS (SELECT * FROM t1), cte2 AS (SELECT * FROM cte1 WHERE id > 5) INSERT INTO t1 SELECT id + 30, name, value FROM cte2",
	}

	for _, sql := range sqls {
		t.Run(sql, func(t *testing.T) {
			// Just verify the SQL can be parsed and the WITH clause is present
			stmts, err := mysql.Parse(context.TODO(), sql, 1)
			require.NoError(t, err)
			require.Equal(t, 1, len(stmts))

			ins, ok := stmts[0].(*tree.Insert)
			require.True(t, ok)
			require.NotNil(t, ins.With, "INSERT.With should not be nil")
			require.Greater(t, len(ins.With.CTEs), 0, "WITH clause should have at least one CTE")
		})
	}
}

func TestMakeInsertValueConstExprGeometry(t *testing.T) {
	proc := testutil.NewProcess(t)
	colType := types.T_geometry.ToType()
	numVal := tree.NewNumVal("POINT(1 1)", "POINT(1 1)", false, tree.P_char)

	expr, err := MakeInsertValueConstExpr(proc, numVal, &colType, false)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_geometry), expr.Typ.Id)

	fn := expr.GetF()
	require.NotNil(t, fn)
	require.Equal(t, "cast", fn.Func.ObjName)
	require.Equal(t, int32(types.T_varchar), fn.Args[0].Typ.Id)
	require.Equal(t, "POINT(1 1)", fn.Args[0].GetLit().GetSval())
	require.Equal(t, int32(types.T_geometry), fn.Args[1].Typ.Id)
}

func TestMakeInsertValueConstExprBinaryHexPadding(t *testing.T) {
	proc := testutil.NewProcess(t)

	testCases := []struct {
		name      string
		literal   string
		colType   types.Type
		expected  []byte
		needsCast bool
	}{
		{
			name:     "binary pads to declared width",
			literal:  "0x4142",
			colType:  types.New(types.T_binary, 4, 0),
			expected: []byte{0x41, 0x42, 0x00, 0x00},
		},
		{
			name:      "binary defers oversized decoded bytes to the assignment cast",
			literal:   "0x4142",
			colType:   types.New(types.T_binary, 1, 0),
			expected:  []byte{0x41, 0x42},
			needsCast: true,
		},
		{
			name:      "varbinary counts decoded bytes instead of runes",
			literal:   "0xC3A9",
			colType:   types.New(types.T_varbinary, 1, 0),
			expected:  []byte{0xc3, 0xa9},
			needsCast: true,
		},
		{
			name:     "binary accepts odd digit hex literal",
			literal:  "0x1",
			colType:  types.New(types.T_binary, 2, 0),
			expected: []byte{0x01, 0x00},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			numVal := tree.NewNumVal(tc.literal, tc.literal, false, tree.P_hexnum)
			expr, err := MakeInsertValueConstExpr(proc, numVal, &tc.colType, false)
			require.NoError(t, err)
			if tc.needsCast {
				require.Equal(t, int32(tc.colType.Oid), expr.Typ.Id)
				require.Equal(t, tc.colType.Width, expr.Typ.Width)
				fn := expr.GetF()
				require.NotNil(t, fn)
				require.Equal(t, int32(types.T_varbinary), fn.Args[0].Typ.Id)
				require.Equal(t, int32(len(tc.expected)), fn.Args[0].Typ.Width)
				expr = fn.Args[0]
			}
			require.Equal(t, string(tc.expected), expr.GetLit().GetSval())
		})
	}
}

func TestMakeInsertValueConstExprBitIgnoreTruncates(t *testing.T) {
	proc := testutil.NewProcess(t)
	colType := types.New(types.T_bit, 4, 0)
	numVal := tree.NewNumVal("0b11111", "0b11111", false, tree.P_bit)

	_, err := MakeInsertValueConstExpr(proc, numVal, &colType, false)
	require.Error(t, err)

	expr, err := MakeInsertValueConstExpr(proc, numVal, &colType, true)
	require.NoError(t, err)
	require.Equal(t, uint64(15), expr.GetLit().GetU64Val())
}

func TestMakeInsertIgnoreMySQLSpecialTypeConstExpr(t *testing.T) {
	tests := []struct {
		name     string
		target   plan.Type
		value    *tree.NumVal
		wantType types.T
		wantEnum uint32
		wantSet  uint64
	}{
		{
			name:     "invalid set member is dropped",
			target:   plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			value:    tree.NewNumVal("x,bad", "x,bad", false, tree.P_char),
			wantType: types.T_uint64,
			wantSet:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(tt.value, tt.target)
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, int32(tt.wantType), expr.Typ.Id)
			if tt.wantType == types.T_enum {
				require.Equal(t, tt.wantEnum, expr.GetLit().GetEnumVal())
			}
			if tt.wantType == types.T_uint64 {
				require.Equal(t, tt.wantSet, expr.GetLit().GetU64Val())
			}
		})
	}
}

func TestAppendIndexPrefixProjection(t *testing.T) {
	newBuilder := func(t *testing.T) (*QueryBuilder, *BindContext, int32) {
		t.Helper()

		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		bindCtx := NewBindContext(builder, nil)
		lastNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT,
			ProjectList: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_int64)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{Name: "id", ColPos: 0},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_text), Width: types.MaxVarcharLen},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{Name: "body", ColPos: 1},
					},
				},
			},
		}, bindCtx)
		return builder, bindCtx, lastNodeID
	}

	t.Run("empty prefix lengths keeps original projection", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)
		useColumns := []int32{1}

		gotNodeID, gotUseColumns, err := appendIndexPrefixProjection(
			builder,
			bindCtx,
			&plan.TableDef{Name: "t"},
			lastNodeID,
			[]string{"body"},
			map[string]int{"body": 1},
			useColumns,
			nil,
			false,
		)

		require.NoError(t, err)
		require.Equal(t, lastNodeID, gotNodeID)
		require.Equal(t, useColumns, gotUseColumns)
		require.Len(t, builder.qry.Nodes, 1)
	})

	t.Run("prefix key appends substring projection", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, gotUseColumns, err := appendIndexPrefixProjection(
			builder,
			bindCtx,
			&plan.TableDef{Name: "t"},
			lastNodeID,
			[]string{"body"},
			map[string]int{"id": 0, "body": 1},
			[]int32{1},
			map[string]int{"body": 8},
			false,
		)

		require.NoError(t, err)
		require.NotEqual(t, lastNodeID, gotNodeID)
		require.Equal(t, []int32{2}, gotUseColumns)
		require.Len(t, builder.qry.Nodes, 2)

		projectNode := builder.qry.Nodes[gotNodeID]
		require.Equal(t, plan.Node_PROJECT, projectNode.NodeType)
		require.Equal(t, []int32{lastNodeID}, projectNode.Children)
		require.Len(t, projectNode.ProjectList, 3)

		prefixExpr := projectNode.ProjectList[2]
		require.Equal(t, int32(types.T_varchar), prefixExpr.Typ.Id)
		require.Equal(t, int32(types.MaxVarcharLen), prefixExpr.Typ.Width)

		castFn := prefixExpr.GetF()
		require.NotNil(t, castFn)
		require.Equal(t, "cast", castFn.Func.ObjName)
		require.Len(t, castFn.Args, 2)

		substringFn := castFn.Args[0].GetF()
		require.NotNil(t, substringFn)
		require.Equal(t, "substring", substringFn.Func.ObjName)
		require.Len(t, substringFn.Args, 3)
		require.Equal(t, "body", substringFn.Args[0].GetCol().Name)
		require.Equal(t, int64(1), substringFn.Args[1].GetLit().GetI64Val())
		require.Equal(t, int64(8), substringFn.Args[2].GetLit().GetI64Val())
	})

	t.Run("missing and non-positive prefix parts do not append projection", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)
		useColumns := []int32{0}

		gotNodeID, gotUseColumns, err := appendIndexPrefixProjection(
			builder,
			bindCtx,
			&plan.TableDef{Name: "t"},
			lastNodeID,
			[]string{"missing", "id"},
			map[string]int{"id": 0, "body": 1},
			useColumns,
			map[string]int{"missing": 4, "id": 0},
			false,
		)

		require.NoError(t, err)
		require.Equal(t, lastNodeID, gotNodeID)
		require.Equal(t, useColumns, gotUseColumns)
		require.Len(t, builder.qry.Nodes, 1)
	})

	t.Run("update prefix retains row identity last", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)
		builder.qry.Nodes[lastNodeID].ProjectList = append(builder.qry.Nodes[lastNodeID].ProjectList,
			&plan.Expr{Typ: plan.Type{Id: int32(types.T_Rowid)}, Expr: &plan.Expr_Col{Col: &plan.ColRef{Name: catalog.Row_ID, ColPos: 2}}})
		nodeID, columns, err := appendIndexPrefixProjection(builder, bindCtx, &plan.TableDef{Name: "t"}, lastNodeID,
			[]string{"body"}, map[string]int{"id": 0, "body": 1}, []int32{1}, map[string]int{"body": 8}, true)
		require.NoError(t, err)
		require.Equal(t, []int32{2}, columns)
		project := builder.qry.Nodes[nodeID].ProjectList
		require.Len(t, project, 4)
		require.Equal(t, int32(types.T_Rowid), project[3].Typ.Id)
		require.EqualValues(t, 2, project[3].GetCol().ColPos)
	})
}

func TestAppendDeleteIndexTablePlanUsesPrefixLookupKey(t *testing.T) {
	newBuilder := func(t *testing.T) (*QueryBuilder, *BindContext, int32) {
		t.Helper()

		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true), false, true)
		bindCtx := NewBindContext(builder, nil)
		lastNodeID := builder.appendNode(&plan.Node{
			NodeType: plan.Node_PROJECT,
			Stats:    &plan.Stats{Selectivity: 1, Outcnt: 1, Cost: 1, TableCnt: 1},
			ProjectList: []*plan.Expr{
				{
					Typ: plan.Type{Id: int32(types.T_int64)},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{Name: "id", ColPos: 0},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_text), Width: types.MaxVarcharLen},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{Name: "body", ColPos: 1},
					},
				},
				{
					Typ: plan.Type{Id: int32(types.T_varchar), Width: 32},
					Expr: &plan.Expr_Col{
						Col: &plan.ColRef{Name: "tenant", ColPos: 2},
					},
				},
			},
		}, bindCtx)
		return builder, bindCtx, lastNodeID
	}

	indexTableDef := &plan.TableDef{
		Name: "idx_body",
		Cols: []*plan.ColDef{
			{
				Name: catalog.Row_ID,
				Typ:  plan.Type{Id: int32(types.T_Rowid), Width: 16},
			},
			{
				Name: catalog.IndexTableIndexColName,
				Typ:  plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen},
			},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName},
	}
	typMap := map[string]plan.Type{
		"id":     {Id: int32(types.T_int64)},
		"body":   {Id: int32(types.T_text), Width: types.MaxVarcharLen},
		"tenant": {Id: int32(types.T_varchar), Width: 32},
	}
	posMap := map[string]int{
		"id":     0,
		"body":   1,
		"tenant": 2,
	}

	extractLookupExpr := func(t *testing.T, joinNode *plan.Node) *plan.Expr {
		t.Helper()
		require.Equal(t, plan.Node_JOIN, joinNode.NodeType)
		require.Len(t, joinNode.OnList, 1)

		joinFn := joinNode.OnList[0].GetF()
		require.NotNil(t, joinFn)
		require.Equal(t, "=", joinFn.Func.ObjName)
		require.Len(t, joinFn.Args, 2)
		return joinFn.Args[1]
	}
	requirePrefixExpr := func(t *testing.T, expr *plan.Expr, colName string, length int64) {
		t.Helper()

		castFn := expr.GetF()
		require.NotNil(t, castFn)
		require.Equal(t, "cast", castFn.Func.ObjName)
		require.Len(t, castFn.Args, 2)

		substringFn := castFn.Args[0].GetF()
		require.NotNil(t, substringFn)
		require.Equal(t, "substring", substringFn.Func.ObjName)
		require.Len(t, substringFn.Args, 3)
		require.Equal(t, colName, substringFn.Args[0].GetCol().Name)
		require.Equal(t, int32(1), substringFn.Args[0].GetCol().RelPos)
		require.Equal(t, int64(1), substringFn.Args[1].GetLit().GetI64Val())
		require.Equal(t, length, substringFn.Args[2].GetLit().GetI64Val())
	}

	t.Run("single prefix part", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body"},
			indexTableDef,
			&plan.IndexDef{
				Unique:          true,
				Parts:           []string{"body"},
				IndexAlgoParams: `{"prefix_lengths":"body:8"}`,
			},
			typMap,
			posMap,
			lastNodeID,
			nil,
			false,
		)

		require.NoError(t, err)
		lookupExpr := extractLookupExpr(t, builder.qry.Nodes[gotNodeID])
		requirePrefixExpr(t, lookupExpr, "body", 8)
	})

	t.Run("composite prefix part", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body_tenant"},
			indexTableDef,
			&plan.IndexDef{
				Parts:           []string{"body", "tenant"},
				IndexAlgoParams: `{"prefix_lengths":"body:8"}`,
			},
			typMap,
			posMap,
			lastNodeID,
			nil,
			false,
		)

		require.NoError(t, err)
		lookupExpr := extractLookupExpr(t, builder.qry.Nodes[gotNodeID])

		serialFn := lookupExpr.GetF()
		require.NotNil(t, serialFn)
		require.Equal(t, "serial_full", serialFn.Func.ObjName)
		require.Len(t, serialFn.Args, 2)
		requirePrefixExpr(t, serialFn.Args[0], "body", 8)
		require.Equal(t, "tenant", serialFn.Args[1].GetCol().Name)
	})

	t.Run("composite unique prefix part", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body_tenant"},
			indexTableDef,
			&plan.IndexDef{
				Unique:          true,
				Parts:           []string{"body", "tenant"},
				IndexAlgoParams: `{"prefix_lengths":"body:8"}`,
			},
			typMap,
			posMap,
			lastNodeID,
			nil,
			false,
		)

		require.NoError(t, err)
		lookupExpr := extractLookupExpr(t, builder.qry.Nodes[gotNodeID])

		serialFn := lookupExpr.GetF()
		require.NotNil(t, serialFn)
		require.Equal(t, "serial", serialFn.Func.ObjName)
		require.Len(t, serialFn.Args, 2)
		requirePrefixExpr(t, serialFn.Args[0], "body", 8)
		require.Equal(t, "tenant", serialFn.Args[1].GetCol().Name)
	})
}

func TestPrefixIndexDMLPlansMaterializePrefixKeys(t *testing.T) {
	mock := NewMockOptimizer(true)
	emp := mock.ctxt.tables["emp"]
	require.NotNil(t, emp)
	require.NotEmpty(t, emp.Indexes)
	for _, idxDef := range emp.Indexes {
		idxDef.IndexAlgoParams = `{"prefix_lengths":"ename:4"}`
	}

	assertPlanHasEnamePrefix := func(t *testing.T, sql string) {
		t.Helper()

		logicPlan, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		require.NotNil(t, logicPlan.GetQuery())

		require.True(
			t,
			queryHasPrefixSubstring(logicPlan.GetQuery(), "ename", 4),
			"expected plan for %q to materialize prefix index key with substring(ename, 1, 4)",
			sql,
		)
	}

	assertPlanHasEnamePrefix(t, "update constraint_test.emp set ename = 'abcdef-long' where empno = 1")
	assertPlanHasEnamePrefix(t, "delete from constraint_test.emp where empno = 1")

	assertPlanHasPrefixCount := func(t *testing.T, sql, colName string, minCount int) {
		t.Helper()

		logicPlan, err := runOneStmt(mock, t, sql)
		require.NoError(t, err)
		require.NotNil(t, logicPlan.GetQuery())

		got := countQueryPrefixSubstrings(logicPlan.GetQuery(), colName, 4)
		require.GreaterOrEqual(t, got, minCount, "expected plan for %q to materialize at least %d prefix keys", sql, minCount)
	}

	dept := mock.ctxt.tables["dept"]
	require.NotNil(t, dept)
	for _, idxDef := range dept.Indexes {
		if len(idxDef.Parts) == 1 && idxDef.Parts[0] == "dname" {
			idxDef.IndexAlgoParams = `{"prefix_lengths":"dname:4"}`
		}
	}
	assertPlanHasPrefixCount(t, "update constraint_test.dept set dname = 'abcdef-long' where deptno = 1", "dname", 1)
	assertPlanHasPrefixCount(t, "delete from constraint_test.dept where deptno = 1", "dname", 1)

	singleIdx := mock.ctxt.tables["single_idx_t"]
	require.NotNil(t, singleIdx)
	require.Len(t, singleIdx.Indexes, 1)
	singleIdx.Cols[1].Typ = plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	singleIdx.Indexes[0].IndexAlgoParams = `{"prefix_lengths":"val:4"}`
	singleIdxIndexTable := mock.ctxt.tables[singleIdx.Indexes[0].IndexTableName]
	require.NotNil(t, singleIdxIndexTable)
	singleIdxIndexTable.Cols[0].Typ = plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	// Real index table definitions expose both physical key and owner positions.
	singleIdxIndexTable.Name2ColIndex = make(map[string]int32, len(singleIdxIndexTable.Cols))
	for i, col := range singleIdxIndexTable.Cols {
		singleIdxIndexTable.Name2ColIndex[col.Name] = int32(i)
	}
	assertPlanHasPrefixCount(t, "insert into constraint_test.single_idx_t values (1, 'abcdef-long') on duplicate key update val = values(val)", "val", 2)
	assertPlanHasPrefixCount(t, "update constraint_test.single_idx_t set val = 'abcdef-long' where id = 1", "val", 2)
	assertPlanHasPrefixCount(t, "delete from constraint_test.single_idx_t where id = 1", "val", 1)
}

func queryHasPrefixSubstring(query *plan.Query, colName string, length int64) bool {
	return countQueryPrefixSubstrings(query, colName, length) > 0
}

func countQueryPrefixSubstrings(query *plan.Query, colName string, length int64) int {
	count := 0
	for _, node := range query.Nodes {
		count += countExprListPrefixSubstrings(node.ProjectList, colName, length)
		count += countExprListPrefixSubstrings(node.OnList, colName, length)
		count += countExprListPrefixSubstrings(node.FilterList, colName, length)
	}
	return count
}

func countExprListPrefixSubstrings(exprs []*plan.Expr, colName string, length int64) int {
	count := 0
	for _, expr := range exprs {
		count += countExprPrefixSubstrings(expr, colName, length)
	}
	return count
}

func countExprPrefixSubstrings(expr *plan.Expr, colName string, length int64) int {
	if expr == nil {
		return 0
	}

	fn := expr.GetF()
	if fn == nil {
		list := expr.GetList()
		if list == nil {
			return 0
		}
		return countExprListPrefixSubstrings(list.List, colName, length)
	}

	count := 0
	if fn.Func.ObjName == "substring" && len(fn.Args) == 3 {
		start := fn.Args[1].GetLit()
		prefixLen := fn.Args[2].GetLit()
		if exprContainsColumn(fn.Args[0], colName) &&
			start != nil && start.GetI64Val() == 1 &&
			prefixLen != nil && prefixLen.GetI64Val() == length {
			count++
		}
	}

	return count + countExprListPrefixSubstrings(fn.Args, colName, length)
}

func exprContainsColumn(expr *plan.Expr, colName string) bool {
	if expr == nil {
		return false
	}

	if col := expr.GetCol(); col != nil {
		if col.Name == "" {
			return true
		}
		return columnNameMatches(col.Name, colName)
	}

	if fn := expr.GetF(); fn != nil {
		for _, arg := range fn.Args {
			if exprContainsColumn(arg, colName) {
				return true
			}
		}
		return false
	}

	if list := expr.GetList(); list != nil {
		for _, item := range list.List {
			if exprContainsColumn(item, colName) {
				return true
			}
		}
	}

	return false
}

func columnNameMatches(got, want string) bool {
	return got == want || strings.HasSuffix(got, "."+want)
}

func TestIndexNeedsRewriteForUpdateIvfColumns(t *testing.T) {
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
			{Name: "embedding", Typ: plan.Type{Id: int32(types.T_array_float32)}},
			{Name: "title", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "category", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "note", Typ: plan.Type{Id: int32(types.T_varchar)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			PkeyColName: "id",
			Names:       []string{"id"},
		},
	}
	posMap := map[string]int{
		"id":        0,
		"embedding": 1,
		"title":     2,
		"category":  3,
		"note":      4,
	}
	colMap := make(map[string]*plan.ColDef, len(tableDef.Cols))
	for _, col := range tableDef.Cols {
		colMap[col.Name] = col
	}
	indexDef := &plan.IndexDef{
		IndexAlgo:       catalog.MoIndexIvfFlatAlgo.ToString(),
		Parts:           []string{"embedding"},
		IndexAlgoParams: `{"lists":"2","op_type":"` + metric.DistFuncOpTypes["l2_distance"] + `"}`,
		IncludedColumns: []string{"title", "category"},
	}

	tests := []struct {
		name       string
		updateCols map[string]int
		want       bool
	}{
		{name: "unrelated column does not rewrite ivf", updateCols: map[string]int{"note": 4}, want: false},
		{name: "vector key rewrites ivf", updateCols: map[string]int{"embedding": 1}, want: true},
		{name: "primary key rewrites ivf", updateCols: map[string]int{"id": 0}, want: true},
		{name: "first include column rewrites ivf", updateCols: map[string]int{"title": 2}, want: true},
		{name: "second include column rewrites ivf", updateCols: map[string]int{"category": 3}, want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := indexNeedsRewriteForUpdate(tableDef, indexDef, tt.updateCols, posMap, colMap)
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestMultiTargetUpdateLocksPackedFloatClaim(t *testing.T) {
	mock := NewMockOptimizer(true)
	// emp has UNIQUE(ename,job). Force the legacy multi-target route.
	emp := mock.ctxt.tables["emp"]
	emp.Name2ColIndex = make(map[string]int32, len(emp.Cols))
	for i, col := range emp.Cols {
		emp.Name2ColIndex[col.Name] = int32(i)
	}
	FindColumn(emp.Cols, "job").Typ = plan.Type{Id: int32(types.T_float64)}
	stmt, err := runOneStmt(mock, t, "update constraint_test.emp e join constraint_test.dept d on e.deptno=d.deptno set e.job=0, d.dname='test'")
	require.NoError(t, err)
	nodes := stmt.GetQuery().Nodes
	for _, lock := range nodes {
		if lock.NodeType != plan.Node_LOCK_OP {
			continue
		}
		child := nodes[lock.Children[0]]
		if child.NodeType != plan.Node_PROJECT || len(child.Children) != 1 || nodes[child.Children[0]].NodeType != plan.Node_PRE_INSERT_UK {
			continue
		}
		slot := lock.LockTargets[0].PrimaryColIdxInBat
		require.Equal(t, "_constraint_key", child.ProjectList[slot].GetF().GetFunc().GetObjName())
		require.Equal(t, int32(0), child.ProjectList[slot].GetF().Args[0].GetCol().ColPos)
		require.NotNil(t, child.ProjectList[0].GetCol(), "keep the storage key untouched")
		return
	}
	t.Fatal("missing lock on the new unique key")
}
