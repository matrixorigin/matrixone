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
	"github.com/matrixorigin/matrixone/pkg/common/collation"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/stretchr/testify/require"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	planutil "github.com/matrixorigin/matrixone/pkg/sql/util"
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

	ctx := context.Background()
	proc.Ctx = context.Background()
	proc.ReplaceTopCtx(ctx)

	compilerContext := NewMockCompilerContext2(ctrl)
	compilerContext.EXPECT().GetProcess().Return(proc).AnyTimes()

	_, err := runSql(compilerContext, "")
	require.Error(t, err, "internal error: no account id in context")
}

func TestGeneratedCompositeKeysUseBinaryStringDomain(t *testing.T) {
	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "b", Typ: plan.Type{Id: int32(types.T_int32)}},
			MakeHiddenColDefByName(catalog.CPrimaryKeyColName),
		},
		Pkey: &plan.PrimaryKeyDef{
			Names:       []string{"a", "b"},
			PkeyColName: catalog.CPrimaryKeyColName,
		},
	}
	tableDef.Pkey.CompPkeyCol = tableDef.Cols[2]

	expr := makeCompPkeyExpr(tableDef, map[string]int32{"a": 0, "b": 1})
	require.NotNil(t, expr)
	require.Equal(t, int32(types.T_varchar), expr.Typ.Id)
	require.Equal(t, int32(types.MaxVarcharLen), expr.Typ.Width)
	require.Equal(t, uint32(types.CharsetBinary), expr.Typ.Charset)
	require.Equal(t, tableDef.Pkey.CompPkeyCol.Typ, expr.Typ,
		"generated and stored composite identities must have one canonical type")

	tableDef.ClusterBy = &plan.ClusterByDef{
		Name: planutil.BuildCompositeClusterByColumnName([]string{"a", "b"}),
	}
	clusterExpr := makeClusterByExpr(tableDef, map[string]int32{"a": 0, "b": 1})
	require.NotNil(t, clusterExpr)
	require.Equal(t, makeHiddenColTyp(), clusterExpr.Typ,
		"generated composite cluster keys are opaque serialized bytes too")
}

func TestGetSqlForFkReferredToEscapesStringLiterals(t *testing.T) {
	sql := GetSqlForFkReferredTo("db\\name", "quote'src")
	require.Contains(t, sql, "refer_db_name = 'db\\\\name'")
	require.Contains(t, sql, "refer_table_name = 'quote\\'src'")
	require.Contains(t, sql, "table_name != 'quote\\'src'")
}

func TestForeignKeyCatalogLayoutIsExtendedOnlyAfterAllColumnsExist(t *testing.T) {
	ctx := NewEmptyCompilerContext(nil)
	ctx.tables[catalog.MOForeignKeys] = &TableDef{
		Name: catalog.MOForeignKeys,
		Cols: []*ColDef{{Name: "referenced_index_name"}, {Name: "on_delete_origin"}},
	}
	layout, err := resolveForeignKeyCatalogLayout(ctx)
	require.NoError(t, err)
	require.Equal(t, foreignKeyCatalogLegacy, layout)

	ctx.tables[catalog.MOForeignKeys].Cols = append(ctx.tables[catalog.MOForeignKeys].Cols,
		&ColDef{Name: "on_update_origin"})
	layout, err = resolveForeignKeyCatalogLayout(ctx)
	require.NoError(t, err)
	require.Equal(t, foreignKeyCatalogExtended, layout)
}

func TestLegacyForeignKeyCatalogSQLAvoidsNewColumns(t *testing.T) {
	readSQL := getSqlForFkReferredToWithCatalogLayout("parent_db", "parent", foreignKeyCatalogLegacy)
	require.NotContains(t, readSQL, "referenced_index_name")
	require.NotContains(t, readSQL, "on_delete_origin")
	require.Contains(t, readSQL, "on_update from `mo_catalog`.`mo_foreign_keys`")

	fkData := &FkData{
		Def: &plan.ForeignKeyDef{
			Name:           "fk_child_parent",
			OnDelete:       plan.ForeignKeyDef_RESTRICT,
			OnUpdate:       plan.ForeignKeyDef_RESTRICT,
			OnDeleteOrigin: plan.ForeignKeyDef_ACTION_ORIGIN_EXPLICIT,
			OnUpdateOrigin: plan.ForeignKeyDef_ACTION_ORIGIN_EXPLICIT,
		},
		Cols:            &plan.FkColName{Cols: []string{"parent_id"}},
		ColsReferred:    &plan.FkColName{Cols: []string{"id"}},
		ParentDbName:    "parent_db",
		ParentTableName: "parent",
	}
	insertSQL := getSqlForAddFkWithCatalogLayout("child_db", "child", fkData, foreignKeyCatalogLegacy)
	require.NotContains(t, insertSQL, "referenced_index_name")
	require.NotContains(t, insertSQL, "on_delete_origin")
	require.Contains(t, insertSQL, "on_delete, on_update) values")
}

func TestLegacyForeignKeyActionOriginIsConservative(t *testing.T) {
	require.Equal(t, plan.ForeignKeyDef_ACTION_ORIGIN_LEGACY_AMBIGUOUS.String(),
		legacyForeignKeyActionOrigin("RESTRICT"))
	require.Equal(t, plan.ForeignKeyDef_ACTION_ORIGIN_LEGACY_AMBIGUOUS.String(),
		legacyForeignKeyActionOrigin("NO ACTION"))
	require.Equal(t, plan.ForeignKeyDef_ACTION_ORIGIN_EXPLICIT.String(),
		legacyForeignKeyActionOrigin("CASCADE"))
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

func TestGetSqlForAddFkRecordsCompositeColumnOrder(t *testing.T) {
	fkData := &FkData{
		Def:  &plan.ForeignKeyDef{Name: "fk_child_parent"},
		Cols: &plan.FkColName{Cols: []string{"child_first", "child_second"}},
		ColsReferred: &plan.FkColName{Cols: []string{
			"parent_first", "parent_second",
		}},
		ParentDbName:    "parent_db",
		ParentTableName: "parent",
	}

	sql := getSqlForAddFk("child_db", "child", fkData)
	require.Contains(t, sql, "('fk_child_parent','1','child_db','0','child','0','child_first'")
	require.Contains(t, sql, "('fk_child_parent','2','child_db','0','child','0','child_second'")
	require.Contains(t, GetSqlForFkReferredTo("parent_db", "parent"),
		"order by db_name, table_name, constraint_name, constraint_id")
}

func TestGetSqlForAddFkStoresDefaultActionsAsNoAction(t *testing.T) {
	fkData := &FkData{
		Def: &plan.ForeignKeyDef{
			Name:           "fk_default_action",
			OnDelete:       plan.ForeignKeyDef_RESTRICT,
			OnUpdate:       plan.ForeignKeyDef_RESTRICT,
			OnDeleteOrigin: plan.ForeignKeyDef_ACTION_ORIGIN_DEFAULT,
			OnUpdateOrigin: plan.ForeignKeyDef_ACTION_ORIGIN_DEFAULT,
		},
		Cols:            &plan.FkColName{Cols: []string{"child_id"}},
		ColsReferred:    &plan.FkColName{Cols: []string{"parent_id"}},
		ParentDbName:    "parent_db",
		ParentTableName: "parent",
	}

	sql := getSqlForAddFk("child_db", "child", fkData)
	require.Contains(t, sql, "'NO_ACTION','NO_ACTION'")
	require.Contains(t, sql, "'ACTION_ORIGIN_DEFAULT','ACTION_ORIGIN_DEFAULT'")
}

func TestGetSqlForUpdateFkReferencedIndexEscapesCatalogValues(t *testing.T) {
	require.Equal(t,
		"update `mo_catalog`.`mo_foreign_keys` set referenced_index_name = 'uk\\'parent' where db_name = 'child\\'db' and table_name = 'child\\\\table' and constraint_name = 'fk\\'child'",
		GetSqlForUpdateFkReferencedIndex("child'db", `child\table`, "fk'child", "uk'parent"),
	)
}

func TestGetSqlForCheckHasDBRefersToEscapesStringLiterals(t *testing.T) {
	sql := getSqlForCheckHasDBRefersTo("db'name")
	require.Contains(t, sql, "refer_db_name = 'db\\'name'")
	require.Contains(t, sql, "db_name != 'db\\'name'")
	require.Contains(t, sql, "refer_table_name in (select relname from `mo_catalog`.`mo_tables`")
	require.Contains(t, sql, "account_id = current_account_id() and reldatabase = 'db\\'name' and relkind != '"+catalog.SystemViewRel+"'")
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
		"insert into `mo_catalog`.`mo_foreign_keys` (constraint_name, constraint_id, db_name, db_id, table_name, table_id, column_name, column_id, refer_db_name, refer_db_id, refer_table_name, refer_table_id, refer_column_name, refer_column_id, on_delete, on_update, referenced_index_name, on_delete_origin, on_update_origin) values "+
			"('fk\\\\name\\'one','1','child\\'db\\\\part','0','child\\\\table\\'name','0','child\\\\col\\'name','0','parent\\\\db\\'name','0','parent\\\\table\\'name','0','parent\\\\col\\'name','0','CASCADE','RESTRICT','','ACTION_ORIGIN_EXPLICIT','ACTION_ORIGIN_EXPLICIT'),"+
			"('fk\\\\name\\'one','2','child\\'db\\\\part','0','child\\\\table\\'name','0','child_col_two','0','parent\\\\db\\'name','0','parent\\\\table\\'name','0','parent_col_two','0','CASCADE','RESTRICT','','ACTION_ORIGIN_EXPLICIT','ACTION_ORIGIN_EXPLICIT')",
		getSqlForAddFk(`child'db\part`, `child\table'name`, fk),
	)
}

func TestFkCatalogRenameColumnMatchesNormalizedAndOriginCase(t *testing.T) {
	for _, tc := range []struct {
		name          string
		oldName       string
		oldNameOrigin string
		newName       string
		wantSet       string
		wantColumn    string
		wantRefer     string
	}{
		{
			name: "initial mixed-case declaration", oldName: "v", oldNameOrigin: "V", newName: "pv",
			wantSet: "set column_name = 'pv'", wantColumn: "lower(column_name) = 'v'", wantRefer: "lower(refer_column_name) = 'v'",
		},
		{
			name: "repeated origin-case rename", oldName: "childa", oldNameOrigin: "ChildA", newName: "ChildB",
			wantSet: "set column_name = 'ChildB'", wantColumn: "lower(column_name) = 'childa'", wantRefer: "lower(refer_column_name) = 'childa'",
		},
		{
			name: "stale origin case after differing-case recreation", oldName: "mix", oldNameOrigin: "mix", newName: "NextKey",
			wantSet: "set column_name = 'NextKey'", wantColumn: "lower(column_name) = 'mix'", wantRefer: "lower(refer_column_name) = 'mix'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sqls := getSqlForRenameColumn("db", "table", tc.oldName, tc.oldNameOrigin, tc.newName)
			require.Len(t, sqls, 2)
			require.Contains(t, sqls[0], tc.wantSet)
			require.Contains(t, sqls[0], tc.wantColumn)
			require.Contains(t, sqls[0], "db_name = 'db' and table_name = 'table'")
			require.Contains(t, sqls[1], tc.wantRefer)
			require.Contains(t, sqls[1], "refer_db_name = 'db' and refer_table_name = 'table'")
		})
	}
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
		"update `mo_catalog`.`mo_foreign_keys` set column_name = 'new\\'name\\\\part' where db_name = 'db\\'name\\\\part' and table_name = 'table\\'name\\\\part' and lower(column_name) = 'old\\'name\\\\part' ; ",
		"update `mo_catalog`.`mo_foreign_keys` set refer_column_name = 'new\\'name\\\\part' where refer_db_name = 'db\\'name\\\\part' and refer_table_name = 'table\\'name\\\\part' and lower(refer_column_name) = 'old\\'name\\\\part' ; ",
	}, getSqlForRenameColumn(db, table, oldName, oldName, newName))
	require.Equal(t,
		"select count(*) > 0 from `mo_catalog`.`mo_foreign_keys` where refer_db_name = 'db\\'name\\\\part' and db_name != 'db\\'name\\\\part' "+
			"and refer_table_name in (select relname from `mo_catalog`.`mo_tables` "+
			"where account_id = current_account_id() and reldatabase = 'db\\'name\\\\part' and relkind != '"+catalog.SystemViewRel+"');",
		getSqlForCheckHasDBRefersTo(db))
}

func TestIrregularDeleteByPkAsync(t *testing.T) {
	var builder *QueryBuilder
	fulltext := func(params string) *plan.IndexDef {
		return &plan.IndexDef{IndexAlgo: catalog.MOIndexFullTextAlgo.ToString(), IndexAlgoParams: params}
	}
	ivf := func(params string) *MultiTableIndex {
		return &MultiTableIndex{IndexAlgo: catalog.MoIndexIvfFlatAlgo.ToString(), IndexAlgoParams: params}
	}

	require.Error(t, builder.buildIrregularFulltextDeleteByPk(nil, fulltext(`{"async":1}`), 0))
	require.NoError(t, builder.buildIrregularFulltextDeleteByPk(nil, fulltext(`{"async":"true"}`), 0))
	require.Error(t, builder.buildIrregularIvfDeleteByPk(nil, ivf(`{"async":1}`), 0))
	require.NoError(t, builder.buildIrregularIvfDeleteByPk(nil, ivf(`{"async":"true"}`), 0))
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

func TestMakeInsertValueConstExprBoolUsesNonZeroNumericSemantics(t *testing.T) {
	proc := testutil.NewProcess(t)
	colType := types.T_bool.ToType()
	testCases := []struct {
		name  string
		value *tree.NumVal
		want  bool
	}{
		{
			name:  "signed positive non-one",
			value: tree.NewNumVal(int64(2), "2", false, tree.P_int64),
			want:  true,
		},
		{
			name:  "signed negative",
			value: tree.NewNumVal(int64(-1), "-1", true, tree.P_int64),
			want:  true,
		},
		{
			name:  "unsigned positive non-one",
			value: tree.NewNumVal(uint64(2), "2", false, tree.P_uint64),
			want:  true,
		},
		{
			name:  "zero remains false",
			value: tree.NewNumVal(int64(0), "0", false, tree.P_int64),
			want:  false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			expr, err := MakeInsertValueConstExpr(proc, tc.value, &colType, false)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_bool), expr.Typ.Id)
			require.Equal(t, tc.want, expr.GetLit().GetBval())
		})
	}

	nullExpr, err := MakeInsertValueConstExpr(proc,
		tree.NewNumVal("NULL", "NULL", false, tree.P_null), &colType, false)
	require.NoError(t, err)
	require.True(t, nullExpr.GetLit().Isnull)
}

func TestMakeInsertValueConstExprDefersInternalTimeOverflow(t *testing.T) {
	proc := testutil.NewProcess(t)
	colType := types.T_time.ToTypeWithScale(6)

	for _, value := range []string{
		"2562047788:00:00", "-2562047788:00:00",
		"25620477880000", "-25620477880000",
	} {
		t.Run(value, func(t *testing.T) {
			numVal := tree.NewNumVal(value, value, false, tree.P_char)
			expr, err := MakeInsertValueConstExpr(proc, numVal, &colType, false)
			require.NoError(t, err)
			require.Equal(t, int32(types.T_time), expr.Typ.Id)

			fn := expr.GetF()
			require.NotNil(t, fn)
			require.Contains(t, []string{"cast_strict", "cast_assign"}, fn.Func.ObjName)
			require.Equal(t, int32(types.T_varchar), fn.Args[0].Typ.Id)
			require.Equal(t, value, fn.Args[0].GetLit().GetSval())
		})
	}
}

func TestMakeInsertValueConstExprBinaryHexPadding(t *testing.T) {
	for _, tc := range []struct {
		name, literal        string
		colType              types.Type
		want, lenient        []byte
		overflow, parseError bool
	}{
		{"binary pads to declared width", "0x4142", types.New(types.T_binary, 4, 0), []byte{0x41, 0x42, 0, 0}, nil, false, false},
		{"binary byte overflow", "0x4142", types.New(types.T_binary, 1, 0), nil, []byte{0x41}, true, false},
		{"varbinary multibyte overflow", "0xC3A9", types.New(types.T_varbinary, 1, 0), nil, []byte{0xc3}, true, false},
		{"binary odd digit", "0x1", types.New(types.T_binary, 2, 0), []byte{1, 0}, nil, false, false},
		{"invalid hex still fails planning", "0xGG", types.New(types.T_varbinary, 2, 0), nil, nil, false, true},
	} {
		for _, mode := range []struct {
			name, sqlMode string
			ignore        bool
		}{
			{"strict", "STRICT_TRANS_TABLES", false}, {"nonstrict", "", false}, {"IGNORE", "STRICT_TRANS_TABLES", true},
		} {
			t.Run(tc.name+"/"+mode.name, func(t *testing.T) {
				proc := testutil.NewProcess(t)
				t.Cleanup(proc.Free)
				setPlanTestGlobalVariable(t, proc.GetService(), moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
				proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return mode.sqlMode, nil })
				expr, err := MakeInsertValueConstExpr(proc, tree.NewNumVal(tc.literal, tc.literal, false, tree.P_hexnum), &tc.colType, mode.ignore)
				if tc.parseError {
					require.Error(t, err)
					return
				}
				require.NoError(t, err)
				require.Equal(t, int32(tc.colType.Oid), expr.Typ.Id)
				exec, err := colexec.NewExpressionExecutor(proc, expr)
				require.NoError(t, err)
				t.Cleanup(func() { exec.Free() })
				value, err := exec.Eval(proc, []*batch.Batch{batch.EmptyForConstFoldBatch}, nil)
				if tc.overflow && mode.name == "strict" {
					require.True(t, moerr.IsMoErrCode(err, moerr.ErrCastWidthExceeded), "%v", err)
					return
				}
				require.NoError(t, err)
				got, isNull := vector.GenerateFunctionStrParameter(value).GetStrValue(0)
				require.False(t, isNull)
				want := tc.want
				if tc.overflow {
					want = tc.lenient
				}
				require.Equal(t, want, got)
			})
		}
	}
}

func TestInsertBinaryStringLiteralUsesAssignmentCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	for _, oid := range []types.T{types.T_binary, types.T_varbinary} {
		for _, ignore := range []bool{false, true} {
			typ := types.New(oid, 1, 0)
			literal := tree.NewNumVal("ab", "ab", false, tree.P_char)
			expr, err := MakeInsertValueConstExpr(proc, literal, &typ, ignore)
			require.NoError(t, err)
			fn := expr.GetF()
			require.NotNil(t, fn)
			want := "cast_assign"
			if ignore {
				want = "cast_ignore"
			}
			require.Equal(t, want, fn.Func.ObjName)
			require.Equal(t, "ab", fn.Args[0].GetLit().GetSval())
		}
	}
}

func TestSameTypeDecimalWriteRetainsAssignmentValidation(t *testing.T) {
	proc := testutil.NewProcess(t)
	typ := types.New(types.T_decimal64, 5, 2)
	planType := makePlan2Type(&typ)
	source := MakePlan2Decimal64ExprWithType(types.Decimal64(100000), &planType)
	assigned, err := forceAssignmentCastExprWithProcess(proc.Ctx, source, planType, false, proc)
	require.NoError(t, err)
	require.NotNil(t, assigned.GetF())
	require.Contains(t, []string{"cast_assign", "cast_strict"}, assigned.GetF().Func.ObjName)
}

func TestNonStrictIntegerInsertLiteralKeepsSourceForAdjustment(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	typ := types.T_uint8.ToType()
	literal := tree.NewNumVal(int64(300), "300", false, tree.P_int64)
	expr, err := MakeInsertValueConstExpr(proc, literal, &typ, false)
	require.NoError(t, err)
	require.NotNil(t, expr.GetF())
	require.Equal(t, int32(types.T_int64), expr.GetF().Args[0].Typ.Id)
}

func TestNonStrictDecimalInsertLiteralKeepsSourceForAdjustment(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	typ := types.New(types.T_decimal64, 5, 2)
	literal := tree.NewNumVal("1234.56", "1234.56", false, tree.P_decimal)
	expr, err := MakeInsertValueConstExpr(proc, literal, &typ, false)
	require.NoError(t, err)
	require.NotNil(t, expr.GetF())
	require.Greater(t, expr.GetF().Args[0].Typ.Width, int32(5))
}

func TestDecimalInsertLiteralDefersScaleLossToAssignment(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	typ := types.New(types.T_decimal64, 4, 1)
	for _, value := range []string{"123.456", "12.30000"} {
		literal := tree.NewNumVal(value, value, false, tree.P_decimal)
		expr, err := MakeInsertValueConstExpr(proc, literal, &typ, false)
		require.NoError(t, err)
		if value == "123.456" {
			require.NotNil(t, expr.GetF())
			require.Equal(t, "cast_assign", expr.GetF().Func.ObjName)
		} else {
			require.NotNil(t, expr.GetLit())
		}
	}
}

func TestNonStrictQuotedNumericInsertLiteralUsesAssignmentCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	for _, tc := range []struct {
		typ   types.Type
		value string
	}{
		{types.T_uint8.ToType(), "300"},
		{types.New(types.T_decimal64, 5, 2), "1234.56"},
		{types.T_date.ToType(), "2026-10-21 10:20:30"},
	} {
		literal := tree.NewNumVal(tc.value, tc.value, false, tree.P_char)
		expr, err := MakeInsertValueConstExpr(proc, literal, &tc.typ, false)
		require.NoError(t, err)
		require.NotNil(t, expr.GetF())
		require.Equal(t, "cast_assign", expr.GetF().Func.ObjName)
		require.Equal(t, tc.value, expr.GetF().Args[0].GetLit().GetSval())
	}
}

func TestNonStrictBinaryHexInsertLiteralUsesAssignmentCast(t *testing.T) {
	proc := testutil.NewProcess(t)
	proc.SetResolveVariableFunc(func(name string, _, _ bool) (interface{}, error) {
		if name == "sql_mode" {
			return "", nil
		}
		return nil, nil
	})
	typ := types.New(types.T_binary, 1, 0)
	literal := tree.NewNumVal("0x4142", "0x4142", false, tree.P_hexnum)
	expr, err := MakeInsertValueConstExpr(proc, literal, &typ, false)
	require.NoError(t, err)
	require.NotNil(t, expr.GetF())
	require.Equal(t, "AB", expr.GetF().Args[0].GetLit().GetSval())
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
	ctx := context.Background()
	tests := []struct {
		name     string
		target   plan.Type
		value    *tree.NumVal
		wantType types.T
	}{
		{
			name:     "invalid enum uses runtime conversion",
			target:   plan.Type{Id: int32(types.T_enum), Enumvalues: "a,b,"},
			value:    tree.NewNumVal("bad", "bad", false, tree.P_char),
			wantType: types.T_enum,
		},
		{
			name:     "invalid set uses runtime conversion",
			target:   plan.Type{Id: int32(types.T_uint64), Enumvalues: "x,y,z"},
			value:    tree.NewNumVal("x,bad", "x,bad", false, tree.P_char),
			wantType: types.T_uint64,
		},
		{
			name:     "invalid year becomes zero",
			target:   plan.Type{Id: int32(types.T_year)},
			value:    tree.NewNumVal(int64(2156), "2156", false, tree.P_int64),
			wantType: types.T_year,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			expr, handled, err := makeInsertIgnoreMySQLSpecialTypeConstExpr(ctx, tt.value, tt.target)
			require.NoError(t, err)
			if tt.wantType == types.T_enum || tt.wantType == types.T_uint64 {
				// ENUM/SET must retain their runtime warning and mode owner.
				require.False(t, handled)
				require.Nil(t, expr)
				return
			}
			require.True(t, handled)
			require.Equal(t, int32(tt.wantType), expr.Typ.Id)
		})
	}
}

func TestAppendIndexPrefixProjection(t *testing.T) {
	newBuilder := func(t *testing.T) (*QueryBuilder, *BindContext, int32) {
		t.Helper()

		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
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
		)

		require.NoError(t, err)
		require.Equal(t, lastNodeID, gotNodeID)
		require.Equal(t, useColumns, gotUseColumns)
		require.Len(t, builder.qry.Nodes, 1)
	})
}

func TestAppendDeleteIndexTablePlanUsesPrefixLookupKey(t *testing.T) {
	newBuilder := func(t *testing.T) (*QueryBuilder, *BindContext, int32) {
		t.Helper()

		builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(true, newPlanTestProcess(t)), false, true)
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

	extractJoinNode := func(t *testing.T, builder *QueryBuilder, nodeID int32) *plan.Node {
		t.Helper()
		output := builder.qry.Nodes[nodeID]
		require.Equal(t, plan.Node_PROJECT, output.NodeType)
		require.Len(t, output.BindingTags, 1)
		require.Len(t, output.Children, 1)
		return builder.qry.Nodes[output.Children[0]]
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
	requirePrefixExpr := func(t *testing.T, expr *plan.Expr, colName string, length int64, tag int32) {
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
		require.Equal(t, tag, substringFn.Args[0].GetCol().RelPos)
		require.Equal(t, int64(1), substringFn.Args[1].GetLit().GetI64Val())
		require.Equal(t, length, substringFn.Args[2].GetLit().GetI64Val())
	}

	t.Run("single prefix part", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)
		builder.qry.HasForeignKeyAction = true

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body"},
			indexTableDef,
			&plan.IndexDef{
				Parts:           []string{"body"},
				IndexAlgoParams: `{"prefix_lengths":"body:8"}`,
			},
			typMap,
			posMap,
			lastNodeID,
			true, true, false, false, false,
		)

		require.NoError(t, err)
		joinNode := extractJoinNode(t, builder, gotNodeID)
		require.Len(t, joinNode.Children, 2)
		indexScan := builder.qry.Nodes[joinNode.Children[0]]
		source := builder.qry.Nodes[joinNode.Children[1]]
		require.Len(t, indexScan.BindingTags, 1)
		require.Len(t, source.BindingTags, 1)
		require.NotEqual(t, indexScan.BindingTags[0], source.BindingTags[0])
		require.Empty(t, indexScan.RuntimeFilterProbeList)
		require.Empty(t, joinNode.RuntimeFilterBuildList)
		lookupExpr := extractLookupExpr(t, joinNode)
		requirePrefixExpr(t, lookupExpr, "body", 8, source.BindingTags[0])
	})

	t.Run("foreign key action preserves source rows", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body"},
			indexTableDef,
			&plan.IndexDef{Parts: []string{"body"}},
			typMap,
			posMap,
			lastNodeID,
			false, true, true, false, false,
		)

		require.NoError(t, err)
		joinNode := extractJoinNode(t, builder, gotNodeID)
		require.Equal(t, plan.Node_LEFT, joinNode.JoinType)
		require.False(t, joinNode.IsRightJoin)
		require.Equal(t, plan.Node_PROJECT, builder.qry.Nodes[joinNode.Children[0]].NodeType)
		require.Equal(t, plan.Node_TABLE_SCAN, builder.qry.Nodes[joinNode.Children[1]].NodeType)
	})

	t.Run("post-createQuery FK action uses local ABI without runtime filter", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body"},
			indexTableDef,
			&plan.IndexDef{Parts: []string{"body"}},
			typMap,
			posMap,
			lastNodeID,
			true, false, false, false, true,
		)

		require.NoError(t, err)
		joinNode := builder.qry.Nodes[gotNodeID]
		require.Equal(t, plan.Node_JOIN, joinNode.NodeType)
		require.Empty(t, joinNode.RuntimeFilterBuildList)
		indexScan := builder.qry.Nodes[joinNode.Children[0]]
		require.Empty(t, indexScan.RuntimeFilterProbeList)
		require.Empty(t, indexScan.BindingTags)
		require.Empty(t, builder.qry.Nodes[joinNode.Children[1]].BindingTags)
		require.Len(t, joinNode.OnList, 1)
	})

	t.Run("composite set null delete keeps matched hidden rows only", func(t *testing.T) {
		builder, bindCtx, lastNodeID := newBuilder(t)

		gotNodeID, err := appendDeleteIndexTablePlan(
			builder,
			bindCtx,
			&plan.ObjectRef{ObjName: "idx_body_tenant"},
			indexTableDef,
			&plan.IndexDef{Parts: []string{"body", "tenant"}},
			typMap,
			posMap,
			lastNodeID,
			false, false, false, true, false,
		)

		require.NoError(t, err)
		joinNode := builder.qry.Nodes[gotNodeID]
		require.Equal(t, plan.Node_JOIN, joinNode.NodeType)
		require.Equal(t, plan.Node_INNER, joinNode.JoinType)
		require.False(t, joinNode.IsRightJoin)
		require.NotEmpty(t, joinNode.ProjectList)
		require.Equal(t, plan.Node_TABLE_SCAN, builder.qry.Nodes[joinNode.Children[0]].NodeType)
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
			false, true, false, false, false,
		)

		require.NoError(t, err)
		joinNode := extractJoinNode(t, builder, gotNodeID)
		lookupExpr := extractLookupExpr(t, joinNode)

		serialFn := lookupExpr.GetF()
		require.NotNil(t, serialFn)
		require.Equal(t, "serial_full", serialFn.Func.ObjName)
		require.Len(t, serialFn.Args, 2)
		requirePrefixExpr(t, serialFn.Args[0], "body", 8, builder.qry.Nodes[joinNode.Children[1]].BindingTags[0])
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
				Parts:           []string{"body", "tenant"},
				IndexAlgoParams: `{"prefix_lengths":"body:8"}`,
			},
			typMap,
			posMap,
			lastNodeID,
			true, true, false, false, false,
		)

		require.NoError(t, err)
		joinNode := extractJoinNode(t, builder, gotNodeID)
		lookupExpr := extractLookupExpr(t, joinNode)

		serialFn := lookupExpr.GetF()
		require.NotNil(t, serialFn)
		require.Equal(t, "serial", serialFn.Func.ObjName)
		require.Len(t, serialFn.Args, 2)
		requirePrefixExpr(t, serialFn.Args[0], "body", 8, builder.qry.Nodes[joinNode.Children[1]].BindingTags[0])
		require.Equal(t, "tenant", serialFn.Args[1].GetCol().Name)
	})
}

func TestUniqueIndexDeletePreservesTagThroughFilterAndLock(t *testing.T) {
	ctx := NewMockCompilerContext(true, newPlanTestProcess(t))
	builder := NewQueryBuilder(plan.Query_DELETE, ctx, false, false)
	bindCtx := NewBindContext(builder, nil)
	sourceTag := builder.genNewBindTag()
	rowIDType := plan.Type{Id: int32(types.T_Rowid), Width: 16}
	keyType := plan.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}
	sourceID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_TABLE_SCAN,
		TableDef: &plan.TableDef{Cols: []*plan.ColDef{
			{Name: catalog.Row_ID, Typ: rowIDType},
			{Name: catalog.IndexTableIndexColName, Typ: keyType},
		}},
		ProjectList: []*plan.Expr{
			{Typ: rowIDType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: sourceTag, ColPos: 0}}},
			{Typ: keyType, Expr: &plan.Expr_Col{Col: &plan.ColRef{RelPos: sourceTag, ColPos: 1}}},
		},
		BindingTags: []int32{sourceTag},
	}, bindCtx)
	delInfo := &deleteNodeInfo{
		objRef:             &plan.ObjectRef{ObjName: "idx_unique"},
		tableDef:           &plan.TableDef{Name: "idx_unique"},
		deleteIndex:        0,
		pkPos:              1,
		pkTyp:              keyType,
		preserveProjection: true,
	}

	deleteID, err := makeOneDeletePlan(builder, bindCtx, sourceID, delInfo, true, false, false)
	require.NoError(t, err)
	deleteNode := builder.qry.Nodes[deleteID]
	require.Equal(t, plan.Node_DELETE, deleteNode.NodeType)
	require.Equal(t, int32(0), deleteNode.DeleteCtx.RowIdIdx)
	require.Equal(t, int32(1), deleteNode.DeleteCtx.PrimaryKeyIdx)

	deleteProject := builder.qry.Nodes[deleteNode.Children[0]]
	require.Equal(t, plan.Node_PROJECT, deleteProject.NodeType)
	require.Len(t, deleteProject.ProjectList, 2)
	require.Len(t, deleteProject.BindingTags, 1)
	lockNode := builder.qry.Nodes[deleteProject.Children[0]]
	require.Equal(t, plan.Node_LOCK_OP, lockNode.NodeType)
	require.Equal(t, int32(1), lockNode.LockTargets[0].PrimaryColIdxInBat)
	filterNode := builder.qry.Nodes[lockNode.Children[0]]
	require.Equal(t, plan.Node_FILTER, filterNode.NodeType)
	compactProject := builder.qry.Nodes[filterNode.Children[0]]
	require.Equal(t, plan.Node_PROJECT, compactProject.NodeType)
	require.Len(t, compactProject.ProjectList, 2)
	require.Len(t, compactProject.BindingTags, 1)
	compactTag := compactProject.BindingTags[0]
	require.NotEqual(t, sourceTag, compactTag)
	require.Equal(t, []int32{compactTag}, filterNode.BindingTags)
	require.Empty(t, lockNode.BindingTags)
	require.Equal(t, compactTag, filterNode.FilterList[0].GetF().Args[0].GetCol().RelPos)
	require.Equal(t, compactTag, lockNode.LockTargets[0].PrimaryColRelPos)

	_, err = builder.remapAllColRefs(
		deleteID,
		0,
		make(map[[2]int32]int),
		make(map[[2]int32]bool),
		make(map[[2]int32]int),
	)
	require.NoError(t, err)
	require.Len(t, lockNode.ProjectList, 2)
	require.Len(t, filterNode.ProjectList, 2)
	require.Len(t, compactProject.ProjectList, 2)
	require.Len(t, deleteProject.ProjectList, 2)
	require.Equal(t, int32(0), deleteNode.DeleteCtx.RowIdIdx)
	require.Equal(t, int32(1), deleteNode.DeleteCtx.PrimaryKeyIdx)
}

func TestPrefixIndexDMLPlansMaterializePrefixKeys(t *testing.T) {
	mock := NewMockOptimizer(true, newPlanTestProcess(t))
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

func TestAppendPreInsertPlanPreservesUpdateRowIDForV1Unique(t *testing.T) {
	builder := NewQueryBuilder(
		plan.Query_SELECT,
		NewMockCompilerContext(false, newPlanTestProcess(t)),
		false,
		true,
	)
	bindCtx := NewBindContext(builder, nil)

	intType := plan.Type{Id: int32(types.T_int32)}
	unicodeType := plan.Type{
		Id:               int32(types.T_varchar),
		Width:            64,
		Charset:          uint32(types.CharsetUTF8MB4UnicodeCI),
		CollationVersion: uint32(types.CollationVersionV1),
	}
	rowIDType := plan.Type{Id: int32(types.T_Rowid), Width: 16}

	sourceID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			{
				Typ: intType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{ColPos: 0, Name: "id"},
				},
			},
			{
				Typ: unicodeType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{ColPos: 1, Name: "s"},
				},
			},
			{
				Typ: rowIDType,
				Expr: &plan.Expr_Col{
					Col: &plan.ColRef{ColPos: 2, Name: catalog.Row_ID},
				},
			},
		},
	}, bindCtx)

	tableDef := &plan.TableDef{
		Cols: []*plan.ColDef{
			{Name: "id", Typ: intType},
			{Name: "s", Typ: unicodeType},
		},
		Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*plan.IndexDef{{
			IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
			IndexName:      "uk_s",
			IndexTableName: "t___idx_uk_s",
			Parts:          []string{"s"},
			Unique:         true,
			KeyFormat:      collation.KeyFormatV1,
		}},
	}
	uniqueTableDef := &plan.TableDef{
		Name: "t___idx_uk_s",
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName},
	}

	sourceStep, err := appendPreInsertPlan(
		builder,
		bindCtx,
		tableDef,
		sourceID,
		0,
		true,
		false,
		uniqueTableDef,
		true,
	)
	require.NoError(t, err)
	require.GreaterOrEqual(t, sourceStep, int32(0))

	var preInsert *plan.Node
	var keyProject *plan.Node
	for i := range builder.qry.Nodes {
		node := builder.qry.Nodes[i]
		if node.NodeType == plan.Node_PRE_INSERT_UK {
			preInsert = node
			keyProject = builder.qry.Nodes[node.Children[0]]
			break
		}
	}
	require.NotNil(t, preInsert)
	require.NotNil(t, keyProject)

	// The V1 key is materialized after the base projection but before the
	// hidden UPDATE rowid. PRE_INSERT_UK continues to use the last input column
	// as the update rowid, preserving the original operator ABI.
	require.Equal(t, plan.Node_PROJECT, keyProject.NodeType)
	require.Len(t, keyProject.ProjectList, 4)
	require.Equal(t, int32(types.T_int32), keyProject.ProjectList[0].Typ.Id)
	require.Equal(t, int32(0), keyProject.ProjectList[0].GetCol().ColPos)
	require.Equal(t, int32(1), keyProject.ProjectList[1].GetCol().ColPos)
	require.Equal(t, int32(types.T_varbinary), keyProject.ProjectList[2].Typ.Id)
	require.Equal(t, "physical_collation_key", keyProject.ProjectList[2].GetF().Func.ObjName)
	require.Equal(t, int32(types.T_Rowid), keyProject.ProjectList[3].Typ.Id)
	require.Equal(t, int32(2), keyProject.ProjectList[3].GetCol().ColPos)

	require.Equal(t, []int32{2}, preInsert.PreInsertUkCtx.Columns)
	require.Len(t, preInsert.ProjectList, 3)
	require.Equal(t, int32(types.T_varbinary), preInsert.ProjectList[0].Typ.Id)
	require.Equal(t, int32(types.T_int32), preInsert.ProjectList[1].Typ.Id)
	require.Equal(t, int32(types.T_Rowid), preInsert.ProjectList[2].Typ.Id)
	require.Equal(t, catalog.Row_ID, preInsert.ProjectList[2].GetCol().Name)

	// INSERT streams do not carry a trailing rowid.  The V1 key must therefore
	// be appended after the existing projection instead of being inserted before
	// its last column.
	_, err = appendPreInsertPlan(
		builder,
		bindCtx,
		tableDef,
		sourceID,
		0,
		false,
		false,
		uniqueTableDef,
		true,
	)
	require.NoError(t, err)

	var insertPreInsert *plan.Node
	for i := len(builder.qry.Nodes) - 1; i >= 0; i-- {
		if builder.qry.Nodes[i].NodeType == plan.Node_PRE_INSERT_UK {
			insertPreInsert = builder.qry.Nodes[i]
			break
		}
	}
	require.NotNil(t, insertPreInsert)
	insertKeyProject := builder.qry.Nodes[insertPreInsert.Children[0]]
	require.Equal(t, plan.Node_PROJECT, insertKeyProject.NodeType)
	require.Len(t, insertKeyProject.ProjectList, 4)
	require.Equal(t, int32(types.T_Rowid), insertKeyProject.ProjectList[2].Typ.Id)
	require.Equal(t, int32(2), insertKeyProject.ProjectList[2].GetCol().ColPos)
	require.Equal(t, int32(types.T_varbinary), insertKeyProject.ProjectList[3].Typ.Id)
	require.Equal(t, "physical_collation_key", insertKeyProject.ProjectList[3].GetF().Func.ObjName)

	// Regular V1 secondary indexes share the same canonical physical-key
	// projection boundary before PRE_INSERT_SK, preserving the trailing rowid
	// on UPDATE and appending on INSERT.
	tableDef.Indexes = append(tableDef.Indexes, &plan.IndexDef{
		IndexAlgo:      catalog.MoIndexDefaultAlgo.ToString(),
		IndexName:      "idx_s",
		IndexTableName: "__mo_index_secondary_00000000-0000-0000-0000-000000000000",
		Parts:          []string{"s", catalog.CreateAlias("id")},
		Unique:         false,
		TableExist:     true,
		KeyFormat:      collation.KeyFormatV1,
	})
	secondaryTableDef := &plan.TableDef{
		Name: "__mo_index_secondary_00000000-0000-0000-0000-000000000000",
		Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName},
	}
	_, err = appendPreInsertPlan(
		builder,
		bindCtx,
		tableDef,
		sourceID,
		1,
		true,
		false,
		secondaryTableDef,
		false,
	)
	require.NoError(t, err)
	var updateSkPreInsert *plan.Node
	for i := len(builder.qry.Nodes) - 1; i >= 0; i-- {
		if builder.qry.Nodes[i].NodeType == plan.Node_PRE_INSERT_SK {
			updateSkPreInsert = builder.qry.Nodes[i]
			break
		}
	}
	require.NotNil(t, updateSkPreInsert)
	updateSkProject := builder.qry.Nodes[updateSkPreInsert.Children[0]]
	require.Equal(t, plan.Node_PROJECT, updateSkProject.NodeType)
	require.Len(t, updateSkProject.ProjectList, 4)
	require.Equal(t, "physical_serial_full", updateSkProject.ProjectList[2].GetF().Func.ObjName)
	require.Equal(t, int32(types.T_Rowid), updateSkProject.ProjectList[3].Typ.Id)
	require.Equal(t, []int32{2}, updateSkPreInsert.PreInsertSkCtx.Columns)

	_, err = appendPreInsertPlan(
		builder,
		bindCtx,
		tableDef,
		sourceID,
		1,
		false,
		false,
		secondaryTableDef,
		false,
	)
	require.NoError(t, err)
	var insertSkPreInsert *plan.Node
	for i := len(builder.qry.Nodes) - 1; i >= 0; i-- {
		if builder.qry.Nodes[i].NodeType == plan.Node_PRE_INSERT_SK {
			insertSkPreInsert = builder.qry.Nodes[i]
			break
		}
	}
	require.NotNil(t, insertSkPreInsert)
	insertSkProject := builder.qry.Nodes[insertSkPreInsert.Children[0]]
	require.Equal(t, plan.Node_PROJECT, insertSkProject.NodeType)
	require.Len(t, insertSkProject.ProjectList, 4)
	require.Equal(t, int32(types.T_Rowid), insertSkProject.ProjectList[2].Typ.Id)
	require.Equal(t, "physical_serial_full", insertSkProject.ProjectList[3].GetF().Func.ObjName)
	require.Equal(t, []int32{3}, insertSkPreInsert.PreInsertSkCtx.Columns)
}

func TestAppendPreInsertPlanPreservesUpdateRowIDForV1RegularSecondaryIndex(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
	bindCtx := NewBindContext(builder, nil)
	idType := plan.Type{Id: int32(types.T_int32)}
	binaryType := plan.Type{Id: int32(types.T_binary), Width: 4}
	rowIDType := plan.Type{Id: int32(types.T_Rowid)}
	sourceID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			{Typ: idType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "id"}}},
			{Typ: binaryType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1, Name: "b"}}},
			{Typ: rowIDType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2, Name: catalog.Row_ID}}},
		},
	}, bindCtx)
	idxDef := &plan.IndexDef{
		IndexAlgo:       catalog.MoIndexDefaultAlgo.ToString(),
		IndexName:       "k_b",
		IndexTableName:  "__mo_index_secondary_prefix",
		Parts:           []string{"b", catalog.CreateAlias("id")},
		IndexAlgoParams: `{"prefix_lengths":"b:2"}`,
		KeyFormat:       collation.KeyFormatV1,
	}
	tableDef := &plan.TableDef{
		Cols:    []*plan.ColDef{{Name: "id", Typ: idType}, {Name: "b", Typ: binaryType}},
		Pkey:    &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*plan.IndexDef{idxDef},
	}
	indexTable := &plan.TableDef{Name: idxDef.IndexTableName, Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName}}
	_, err := appendPreInsertPlan(builder, bindCtx, tableDef, sourceID, 0, true, false, indexTable, false)
	require.NoError(t, err)

	var preInsert *plan.Node
	for _, node := range builder.qry.Nodes {
		if node.NodeType == plan.Node_PRE_INSERT_SK {
			preInsert = node
			break
		}
	}
	require.NotNil(t, preInsert)
	input := builder.qry.Nodes[preInsert.Children[0]].ProjectList
	require.Equal(t, int32(types.T_Rowid), input[len(input)-1].Typ.Id)
	require.Equal(t, int32(2), input[len(input)-1].GetCol().ColPos)
	require.Len(t, input, 4)
	require.Equal(t, int32(types.T_int32), input[0].Typ.Id)
	require.Equal(t, int32(types.T_binary), input[1].Typ.Id)
	require.Equal(t, int32(types.T_varchar), input[2].Typ.Id)
	require.Equal(t, "physical_serial_full", input[2].GetF().Func.ObjName)
	prefix := input[2].GetF().Args[0]
	require.Equal(t, int32(types.T_varbinary), prefix.Typ.Id)
	require.Equal(t, int32(2), prefix.Typ.Width)
	require.True(t, exprHasBinaryPrefix(prefix))
	require.Equal(t, []int32{2}, preInsert.PreInsertSkCtx.Columns)
	require.Equal(t, int32(0), preInsert.PreInsertSkCtx.PkColumn)
	require.Len(t, preInsert.ProjectList, 3)
	require.Equal(t, int32(types.T_varchar), preInsert.ProjectList[0].Typ.Id)
	require.Equal(t, int32(types.T_int32), preInsert.ProjectList[1].Typ.Id)
	require.Equal(t, int32(types.T_Rowid), preInsert.ProjectList[2].Typ.Id)
	require.Equal(t, int32(3), preInsert.ProjectList[2].GetCol().ColPos)
}

func TestAppendPreInsertPlanAndPrefixProjectionExemptAliasPKSuffix(t *testing.T) {
	builder := NewQueryBuilder(plan.Query_SELECT, NewMockCompilerContext(false, newPlanTestProcess(t)), false, true)
	bindCtx := NewBindContext(builder, nil)
	binaryType := plan.Type{Id: int32(types.T_binary), Width: 4}
	intType := plan.Type{Id: int32(types.T_int32)}
	rowIDType := plan.Type{Id: int32(types.T_Rowid)}
	sourceID := builder.appendNode(&plan.Node{
		NodeType: plan.Node_PROJECT,
		ProjectList: []*plan.Expr{
			{Typ: binaryType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0, Name: "id"}}},
			{Typ: intType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 1, Name: "n"}}},
			{Typ: rowIDType, Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 2, Name: catalog.Row_ID}}},
		},
	}, bindCtx)
	v1Idx := &plan.IndexDef{
		IndexAlgo:       catalog.MoIndexDefaultAlgo.ToString(),
		IndexName:       "k_id_n",
		IndexTableName:  "__mo_index_secondary_pk_prefix",
		Parts:           []string{"id", "n", catalog.CreateAlias("id")},
		IndexAlgoParams: `{"prefix_lengths":"id:2"}`,
		KeyFormat:       collation.KeyFormatV1,
	}
	legacyIdx := &plan.IndexDef{
		IndexAlgo:       catalog.MoIndexDefaultAlgo.ToString(),
		IndexName:       "k_id_n_legacy",
		IndexTableName:  "__mo_index_secondary_pk_prefix_legacy",
		Parts:           []string{"id", "n", catalog.CreateAlias("id")},
		IndexAlgoParams: `{"prefix_lengths":"id:2"}`,
	}
	tableDef := &plan.TableDef{
		Cols:    []*plan.ColDef{{Name: "id", Typ: binaryType}, {Name: "n", Typ: intType}},
		Pkey:    &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
		Indexes: []*plan.IndexDef{v1Idx, legacyIdx},
	}
	indexTable := &plan.TableDef{Name: v1Idx.IndexTableName, Pkey: &plan.PrimaryKeyDef{PkeyColName: catalog.IndexTableIndexColName}}

	_, err := appendPreInsertPlan(builder, bindCtx, tableDef, sourceID, 0, true, false, indexTable, false)
	require.NoError(t, err)
	var preInsert *plan.Node
	for i := len(builder.qry.Nodes) - 1; i >= 0; i-- {
		if builder.qry.Nodes[i].NodeType == plan.Node_PRE_INSERT_SK {
			preInsert = builder.qry.Nodes[i]
			break
		}
	}
	require.NotNil(t, preInsert)
	input := builder.qry.Nodes[preInsert.Children[0]].ProjectList
	require.Equal(t, int32(types.T_Rowid), input[len(input)-1].Typ.Id)
	keyFn := input[preInsert.PreInsertSkCtx.Columns[0]].GetF()
	require.NotNil(t, keyFn)
	require.Equal(t, "physical_serial_full", keyFn.Func.ObjName)
	require.Len(t, keyFn.Args, 3)
	require.True(t, exprHasBinaryPrefix(keyFn.Args[0]))
	require.Equal(t, int32(types.T_varbinary), keyFn.Args[0].Typ.Id)
	require.Equal(t, int32(2), keyFn.Args[0].Typ.Width)
	require.False(t, exprHasSubstring(keyFn.Args[2]))
	require.Equal(t, int32(types.T_binary), keyFn.Args[2].Typ.Id)
	require.Equal(t, int32(4), keyFn.Args[2].Typ.Width)

	// Non-V1 appendIndexPrefixProjection must also leave the alias PK suffix untouched.
	prefixLengths, err := catalog.IndexPrefixLengthsFromParamsWithError(legacyIdx.IndexAlgoParams)
	require.NoError(t, err)
	projID, cols, err := appendIndexPrefixProjection(
		builder, bindCtx, tableDef, sourceID, legacyIdx.Parts,
		map[string]int{"id": 0, "n": 1}, []int32{0, 1, 0}, prefixLengths,
	)
	require.NoError(t, err)
	require.Len(t, cols, 3)
	require.Equal(t, int32(3), cols[0], "declared prefixed id uses projected substring column")
	require.Equal(t, int32(1), cols[1], "unprefixed n uses original column")
	require.Equal(t, int32(0), cols[2], "alias PK suffix retains full original id column")
	proj := builder.qry.Nodes[projID].ProjectList
	require.True(t, exprHasBinaryPrefix(proj[cols[0]]))
	require.False(t, exprHasSubstring(proj[cols[2]]))
}
