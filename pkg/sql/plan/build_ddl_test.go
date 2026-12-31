// Copyright 2021 - 2022 Matrix Origin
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
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/stretchr/testify/require"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type rootSQLCompilerContext struct {
	*MockCompilerContext
	rootSQL string
	calls   int
}

func TestBuildAlterSequenceLeavesInheritedTypeForExecution(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sql        string
		wantType   types.T
		wantColumn int
		exists     bool
	}{
		{name: "inherited", sql: "alter sequence s increment by 2", exists: true},
		{name: "explicit", sql: "alter sequence s as bigint increment by 2", exists: true, wantType: types.T_int64, wantColumn: 7},
		{name: "missing inherited", sql: "alter sequence s increment by 2"},
		{name: "missing explicit", sql: "alter sequence s as bigint increment by 2", wantColumn: 7, wantType: types.T_int64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			if tc.exists {
				ctx.tables["s"] = &TableDef{
					Name: "s",
					Cols: []*ColDef{{Typ: Type{Id: int32(types.T_int16)}}},
				}
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			built, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			alter := built.GetDdl().GetAlterSequence()
			require.NotNil(t, alter)
			cols := alter.GetTableDef().GetCols()
			require.Len(t, cols, tc.wantColumn)
			require.Equal(t, []string{Sequence_cols_name[4]}, alter.GetTableDef().GetPkey().GetNames())
			if tc.wantColumn > 0 {
				for i := 0; i < 4; i++ {
					require.Equal(t, int32(tc.wantType), cols[i].Typ.Id)
				}
				require.Equal(t, int32(types.T_int64), cols[4].Typ.Id)
				require.Equal(t, int32(types.T_bool), cols[5].Typ.Id)
				require.Equal(t, int32(types.T_bool), cols[6].Typ.Id)
				require.True(t, cols[4].Primary)
				require.False(t, cols[0].Primary)
			}
		})
	}
}

func TestDeferredEnumDefaultSurvivesPlanCopyAndSerialization(t *testing.T) {
	original := &plan.Plan{Plan: &plan.Plan_Ddl{Ddl: &plan.DataDefinition{
		Definition: &plan.DataDefinition_CreateTable{CreateTable: &plan.CreateTable{
			TableDef:             &plan.TableDef{Name: "t"},
			InvalidDefaultColumn: "e",
		}},
	}}}
	copy := DeepCopyPlan(original)
	data, err := copy.Marshal()
	require.NoError(t, err)
	var restored plan.Plan
	require.NoError(t, restored.Unmarshal(data))
	require.Equal(t, "e", restored.GetDdl().GetCreateTable().GetInvalidDefaultColumn())
}

func TestViewColumnsPreserveEnumSetDomains(t *testing.T) {
	for _, domain := range []struct {
		name string
		typ  plan.Type
	}{
		{name: "enum", typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "UP,O'Brien,Down", NotNullable: true}},
		{name: "empty enum", typ: plan.Type{Id: int32(types.T_enum), NotNullable: true}},
		{name: "set", typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "UP,O'Brien,Down", NotNullable: true}},
	} {
		t.Run(domain.name, func(t *testing.T) {
			for _, query := range []string{
				"select n_name, cast(n_name as char(20)), concat(n_name,'') from nation",
				"select n_name, cast(n_name as char(20)), concat(n_name,'') from (select n_name from nation) d",
				"with d as (select n_name from nation) select n_name, cast(n_name as char(20)), concat(n_name,'') from d",
			} {
				mock := NewMockOptimizer(false)
				mock.ctxt.tables["nation"].Cols[1].Typ = domain.typ
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
					"create view metadata_v (domain_col, cast_col, concat_col) as "+query, 1)
				require.NoError(t, err)
				func() {
					defer stmt.Free()
					pl, err := BuildPlan(&mock.ctxt, stmt, false)
					require.NoError(t, err, query)
					cols := pl.GetDdl().GetCreateView().GetTableDef().GetCols()
					require.Len(t, cols, 3, query)
					require.Equal(t, "domain_col", cols[0].Name)
					require.Equal(t, domain.typ.Id, cols[0].Typ.Id, query)
					require.Equal(t, domain.typ.Enumvalues, cols[0].Typ.Enumvalues, query)
					require.True(t, cols[0].Typ.NotNullable, query)
					for _, col := range cols[1:] {
						require.True(t, types.T(col.Typ.Id).IsMySQLString(), query)
						require.Empty(t, col.Typ.Enumvalues, query)
					}
				}()
			}
		})
	}
}

func TestBuildRenameTableUsesPriorDestinationAsNextSource(t *testing.T) {
	stmt, err := parsers.ParseOne(
		t.Context(),
		dialect.MYSQL,
		"rename table t1 to t2, t2 to t3",
		1,
	)
	require.NoError(t, err)
	defer stmt.Free()

	ctx := NewMockCompilerContext(false)
	delete(ctx.tables, "t2")
	delete(ctx.tables, "t3")
	delete(ctx.objects, "t2")
	delete(ctx.objects, "t3")
	ctx.tables["t1"] = DeepCopyTableDef(ctx.tables["nation"], true)
	ctx.tables["t1"].Name = "t1"
	ctx.objects["t1"] = &ObjectRef{SchemaName: "tpch", ObjName: "t1"}

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)

	renames := p.GetDdl().GetRenameTable().GetAlterTables()
	require.Len(t, renames, 2)
	require.Equal(t, "t1", renames[0].GetActions()[0].GetAlterName().GetOldName())
	require.Equal(t, "t2", renames[0].GetActions()[0].GetAlterName().GetNewName())
	require.Equal(t, "t2", renames[1].GetTableDef().GetName())
	require.Equal(t, "t2", renames[1].GetActions()[0].GetAlterName().GetOldName())
	require.Equal(t, "t3", renames[1].GetActions()[0].GetAlterName().GetNewName())
}

func TestBuildDropTemporaryTableOnlyTargetsTemporaryTable(t *testing.T) {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "drop temporary table nation", 1)
	require.NoError(t, err)
	defer stmt.Free()

	ctx := NewMockCompilerContext(false)
	_, err = BuildPlan(ctx, stmt, false)
	var detail *moerr.Error
	require.ErrorAs(t, err, &detail)
	require.Equal(t, moerr.ErrDropNonExistsTable, detail.ErrorCode())
	require.Equal(t, moerr.ER_BAD_TABLE_ERROR, detail.MySQLCode())
	require.Equal(t, "42S02", detail.SqlState())

	ctx.tables["nation"].IsTemporary = true
	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	require.True(t, p.GetDdl().GetDropTable().GetTableDef().GetIsTemporary())
	require.Empty(t, p.GetDdl().GetDropTable().GetUpdateFkSqls())
}

func TestBuildDropTemporaryTableIfExistsDoesNotTargetPermanentTable(t *testing.T) {
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "drop temporary table if exists nation", 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(NewMockCompilerContext(false), stmt, false)
	require.NoError(t, err)
	require.Nil(t, p.GetDdl().GetDropTable().GetTableDef())
}

func TestBuildDropViewIfExistsDoesNotTargetBaseTable(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "drop view if exists nation", 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(NewMockCompilerContext(false), stmt, false)
	require.NoError(t, err)
	drop := p.GetDdl().GetDropTable()
	require.Empty(t, drop.GetTable())
	require.True(t, drop.GetIsView())
}

func TestBuildDropViewRejectsBaseTableWithoutIfExists(t *testing.T) {
	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "drop view nation", 1)
	require.NoError(t, err)
	defer stmt.Free()

	_, err = BuildPlan(NewMockCompilerContext(false), stmt, false)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadView), err)
}

func (c *rootSQLCompilerContext) GetRootSql() string {
	c.calls++
	return c.rootSQL
}

func TestHistoricalCloneMissingForeignKeyParent(t *testing.T) {
	for _, tc := range []struct {
		name, parentDB    string
		historical, outer bool
		override          any
		wantError         bool
	}{
		{"missing external parent", "live_db", true, true, nil, true},
		{"caller disabled checks", "live_db", true, false, nil, false},
		{"ignore foreign key", "live_db", true, true, defines.IgnoreForeignKey{}, false},
		{"disable foreign key checks", "live_db", true, true, defines.DisableFkCheck{}, false},
		{"intra-database forward reference", "clone_db", true, true, nil, false},
		{"live clone", "live_db", false, true, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := NewMockOptimizer(true).CurrentContext().(*MockCompilerContext)
			ctx := context.WithValue(t.Context(), tree.CloneHistoricalCtxKey{}, tc.historical)
			ctx = context.WithValue(ctx, tree.CloneOuterForeignKeyChecksCtxKey{}, tc.outer)
			if tc.override != nil {
				ctx = context.WithValue(ctx, tc.override, true)
			}
			cc.SetContext(ctx)
			cc.ResolveVariableFunc = func(name string, isSystem, isGlobal bool) (any, error) {
				require.Equal(t, "foreign_key_checks", name)
				require.True(t, isSystem)
				require.False(t, isGlobal)
				return int64(0), nil
			}
			stmt, err := mysql.ParseOne(ctx,
				"create table child (pid int, foreign key (pid) references "+tc.parentDB+".missing_parent(id))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			def := &TableDef{Name: "child", Cols: []*ColDef{{Name: "pid", ColId: 1}}}
			data, err := getForeignKeyData(cc, "clone_db", def, stmt.(*tree.CreateTable).Defs[1].(*tree.ForeignKey))
			if tc.wantError {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), "%v", err)
				require.ErrorContains(t, err, tc.parentDB)
				require.ErrorContains(t, err, "missing_parent")
				require.Nil(t, data)
				return
			}
			require.NoError(t, err)
			require.True(t, data.ForwardRefer)
			require.Equal(t, tc.parentDB, data.ParentDbName)
			require.Equal(t, "missing_parent", data.ParentTableName)
		})
	}
}

func TestBuildCreateTableCheckConstraints(t *testing.T) {
	build := func(sql string, prepare bool) (*plan.TableDef, error) {
		stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		p, err := BuildPlan(NewMockCompilerContext(false), stmt, prepare)
		if err != nil {
			return nil, err
		}
		return p.GetDdl().GetCreateTable().GetTableDef(), nil
	}

	t.Run("table check binds after all columns", func(t *testing.T) {
		tableDef, err := build("create table t(a int, check (b > a), b int)", false)
		require.NoError(t, err)
		require.Len(t, tableDef.Checks, 1)
		require.Equal(t, "__mo_chk_1", tableDef.Checks[0].Name)
		require.Equal(t, int32(types.T_bool), tableDef.Checks[0].Check.Typ.Id)
	})

	t.Run("table check preserves explicit name", func(t *testing.T) {
		tableDef, err := build(
			"create table t(a int, constraint positive_a check (a > 0))",
			false,
		)
		require.NoError(t, err)
		require.Len(t, tableDef.Checks, 1)
		require.Equal(t, "positive_a", tableDef.Checks[0].Name)
	})

	t.Run("column check only references its column", func(t *testing.T) {
		_, err := build("create table t(a int, b int check (a > b))", false)
		require.ErrorContains(t, err, "column check constraint cannot refer to column")
	})

	t.Run("ctas explicit column preserves column check", func(t *testing.T) {
		tableDef, err := build(
			"create table t(a int constraint positive_a check (a > 0)) as select 1 as a",
			false,
		)
		require.NoError(t, err)
		require.Len(t, tableDef.Checks, 1)
		require.Equal(t, "positive_a", tableDef.Checks[0].Name)
		require.Equal(t, "`a` > 0", tableDef.Checks[0].OriginSql)
	})

	t.Run("check origin sql uses replay-safe string quoting", func(t *testing.T) {
		tableDef, err := build(
			"create table t(s varchar(10) check (s = 'ok'))",
			false,
		)
		require.NoError(t, err)
		require.Len(t, tableDef.Checks, 1)
		require.Equal(t, "`s` = 'ok'", tableDef.Checks[0].OriginSql)
	})

	t.Run("name const cast name remains invalid", func(t *testing.T) {
		_, err := build(
			"create table t(a int, "+
				"check (name_const(cast(0x61 as varchar), 1) = 1))",
			false,
		)
		require.ErrorContains(t, err, "invalid argument NAME_CONST")
	})

	t.Run("non boolean root is converted", func(t *testing.T) {
		tableDef, err := build("create table t(a int, check (a))", false)
		require.NoError(t, err)
		require.Equal(t, int32(types.T_bool), tableDef.Checks[0].Check.Typ.Id)
		require.Equal(t, "cast", tableDef.Checks[0].Check.GetF().GetFunc().GetObjName())
	})

	t.Run("auto increment references are rejected", func(t *testing.T) {
		_, err := build("create table t(a int auto_increment primary key, check (a > 0))", false)
		require.ErrorContains(t, err, "cannot refer to auto-increment column")
	})

	t.Run("session dependent functions are rejected", func(t *testing.T) {
		_, err := build("create table t(a int, check (current_user_id() = a))", false)
		require.ErrorContains(t, err, "session-dependent function")
	})

	t.Run("not enforced retains the bound expression", func(t *testing.T) {
		def, err := build("create table t(a int check (a > 0) not enforced)", false)
		require.NoError(t, err)
		require.Len(t, def.Checks, 1)
		require.NotNil(t, def.Checks[0].Check)
		require.Empty(t, def.EnforcedChecks())
		checks, err := constructCheckDefs(t.Context(), def, false, false)
		require.NoError(t, err)
		require.Contains(t, checks[0], " NOT ENFORCED")
		_, err = build("create table t(a int, check (missing > 0) not enforced)", false)
		require.Error(t, err)
	})

	t.Run("external table column check is unsupported", func(t *testing.T) {
		_, err := build(
			"create external table t(a int check (a > 0)) "+
				"infile{'filepath'='/tmp/t.csv'}",
			false,
		)
		require.ErrorContains(t, err, "CHECK constraints on external tables")
	})

	t.Run("external table table check is unsupported", func(t *testing.T) {
		_, err := build(
			"create external table t(a int, check (a > 0)) "+
				"infile{'filepath'='/tmp/t.csv'}",
			false,
		)
		require.ErrorContains(t, err, "CHECK constraints on external tables")
	})

	t.Run("invalid function and marker do not panic", func(t *testing.T) {
		require.NotPanics(t, func() {
			_, err := build("create table t(a int, check (no_such_func(a) > 0))", false)
			require.Error(t, err)
		})
		require.NotPanics(t, func() {
			_, err := build("create table t(a int, check (? > 0))", true)
			require.Error(t, err)
		})
	})

	t.Run("mixed version cluster rejects check ddl", func(t *testing.T) {
		ctx := NewMockCompilerContext(false)
		proc := ctx.GetProcess()
		rt := moruntime.ServiceRuntime(proc.GetService())
		old, ok := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion6)
		defer func() {
			if ok {
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, old)
			} else {
				rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		stmt, err := parsers.ParseOne(
			t.Context(),
			dialect.MYSQL,
			"create table t(a int, check (a > 0))",
			1,
		)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = BuildPlan(ctx, stmt, false)
		require.ErrorContains(t, err, "protocol version 7")
	})
}

func tableDefCreateSQL(tableDef *plan.TableDef) string {
	for _, def := range tableDef.GetDefs() {
		for _, property := range def.GetProperties().GetProperties() {
			if property.GetKey() == catalog.SystemRelAttr_CreateSQL {
				return property.GetValue()
			}
		}
	}
	return ""
}

func TestGenViewTableDefCapturesRootSQLOnce(t *testing.T) {
	const rootSQL = "create view v as select 1"
	ctx := &rootSQLCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false),
		rootSQL:             rootSQL,
	}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	require.Equal(t, 1, ctx.calls)
	tableDef := p.GetDdl().GetCreateView().GetTableDef()
	require.NotNil(t, tableDef)

	var viewData ViewData
	require.NoError(t, json.Unmarshal([]byte(tableDef.GetViewSql().GetView()), &viewData))
	require.Equal(t, rootSQL, viewData.Stmt)

	var createSQL string
	for _, def := range tableDef.GetDefs() {
		for _, property := range def.GetProperties().GetProperties() {
			if property.GetKey() == catalog.SystemRelAttr_CreateSQL {
				createSQL = property.GetValue()
			}
		}
	}
	require.Equal(t, rootSQL, createSQL)
}

func TestCleanHint(t *testing.T) {
	const view = "create view v as select 1"
	assert.Equal(t, " "+view, cleanHint("/* hint */ "+view, ""))
	assert.Equal(t, "SELECT 1", cleanHint("SELECT/*c*/1", ""))
	assert.Equal(t, "SELECT \t1\n", cleanHint("SELECT /*c*/\t1\n/*end*/", ""))
	assert.Equal(t, "SELECT 1", cleanHint("/*a*//*b*/SELECT/*c*//*d*/1", ""))
	assert.Equal(t, "SELECT 'a/*keep*/b'", cleanHint("SELECT /*c*/'a/*keep*/b'", ""))
	assert.Equal(t, "SELECT 'a\\', /*!50001 1 */", cleanHint("SELECT 'a\\', /*c*//*!50001 1 */", "NO_BACKSLASH_ESCAPES"))
}

func TestCreateViewPreservesQuotedComments(t *testing.T) {
	for _, tc := range []struct {
		name, mode, projection string
	}{
		{"single quote", "", "'a/*keep*/b' as x"},
		{"double quote", "", `"a/*keep*/b" as x`},
		{"quoted alias", "", "1 as `a``/*keep*/b`"},
		{"escaped quote", "", `'a\'/*keep*/b' as x`},
		{"doubled quote", "", "'a''/*keep*/b' as x"},
		{"no backslash escapes", "NO_BACKSLASH_ESCAPES", `'a\' as x, '/*keep*/' as y`},
		{"ANSI identifier", "ANSI_QUOTES", `1 as "a""/*keep*/b"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const prefix = "create view v as select"
			sql := prefix + "/* remove\nhint */" + tc.projection
			ctx := &rootSQLCompilerContext{MockCompilerContext: NewMockCompilerContext(false), rootSQL: sql}
			ctx.SetSqlModeOverride(tc.mode)
			stmt, err := mysql.ParseOneWithSQLMode(t.Context(), sql, 1, tc.mode)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			def := p.GetDdl().GetCreateView().GetTableDef()
			var data ViewData
			require.NoError(t, json.Unmarshal([]byte(def.GetViewSql().GetView()), &data))
			require.Equal(t, prefix+" "+tc.projection, data.Stmt)
			require.Equal(t, sql, tableDefCreateSQL(def))
		})
	}
}

func TestBuildCreateViewExplicitColumnList(t *testing.T) {
	t.Run("applies explicit names", func(t *testing.T) {
		const rootSQL = "create view v (`alias#one`, alias_two) as select 1, 2"
		ctx := &rootSQLCompilerContext{
			MockCompilerContext: NewMockCompilerContext(false),
			rootSQL:             rootSQL,
		}
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
		require.NoError(t, err)
		defer stmt.Free()

		p, err := BuildPlan(ctx, stmt, false)
		require.NoError(t, err)
		cols := p.GetDdl().GetCreateView().GetTableDef().GetCols()
		require.Len(t, cols, 2)
		require.Equal(t, "alias#one", cols[0].GetName())
		require.Equal(t, "alias#one", cols[0].GetOriginName())
		require.Equal(t, "alias_two", cols[1].GetName())
		require.Equal(t, "alias_two", cols[1].GetOriginName())
	})

	t.Run("rejects cardinality mismatch", func(t *testing.T) {
		const rootSQL = "create view v (only_one) as select 1, 2"
		ctx := &rootSQLCompilerContext{
			MockCompilerContext: NewMockCompilerContext(false),
			rootSQL:             rootSQL,
		}
		stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
		require.NoError(t, err)
		defer stmt.Free()

		_, err = BuildPlan(ctx, stmt, false)
		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewWrongList))
		require.Equal(t, uint16(moerr.ER_VIEW_WRONG_LIST), err.(*moerr.Error).MySQLCode())
	})
}

func TestBuildCreateViewRejectsTemporaryTable(t *testing.T) {
	tests := []string{
		"create view v as select * from nation",
		"create view v as select 1 from nation where false",
		"create view v as select * from (select * from nation) n",
		"create view v as select (select n_name from nation limit 1)",
		"create view v as (select * from nation)",
	}

	for _, sql := range tests {
		t.Run(sql, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			ctx.tables["nation"].IsTemporary = true

			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			_, err = BuildPlan(ctx, stmt, false)
			require.Error(t, err)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrViewSelectTmpTable))
			require.Equal(t, uint16(moerr.ER_VIEW_SELECT_TMPTABLE), err.(*moerr.Error).MySQLCode())
			require.Equal(t, "View's SELECT refers to a temporary table 'nation'", err.Error())
		})
	}
}

func TestBuildTemporaryTableMarksCatalogRelkind(t *testing.T) {
	const rootSQL = "create temporary table temp_marked (id int, unique key uk_id (id))"
	ctx := &rootSQLCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false),
		rootSQL:             rootSQL,
	}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	createTable := p.GetDdl().GetCreateTable()
	require.NotNil(t, createTable)
	require.NotEmpty(t, createTable.IndexTables)

	requireTemporaryCatalogRelkind(t, createTable.TableDef)
	for _, tableDef := range createTable.IndexTables {
		requireIndexCatalogRelkind(t, tableDef)
	}

	require.Equal(t, rootSQL, tableDefCreateSQL(createTable.TableDef))
}

func TestBuildCreateTablePreservesSingleStatementSQL(t *testing.T) {
	const rootSQL = "/* before */ CREATE TABLE /* table */ t_check (id INT, CONSTRAINT chk_id CHECK (id > 0));"
	ctx := &rootSQLCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false),
		rootSQL:             rootSQL,
	}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	require.Equal(t, rootSQL, tableDefCreateSQL(p.GetDdl().GetCreateTable().GetTableDef()))
}

func TestBuildPartitionedTablePersistsCanonicalSingleStatementSQL(t *testing.T) {
	const rootSQL = "/* before */ CREATE TABLE partitioned_t (category VARCHAR(20)) PARTITION BY LIST COLUMNS (category) (PARTITION p0 VALUES IN ('A'));"
	ctx := &rootSQLCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false),
		rootSQL:             rootSQL,
	}
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, rootSQL, 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	createTable := p.GetDdl().GetCreateTable()
	require.Equal(t, createTable.GetRawSQL(), tableDefCreateSQL(createTable.GetTableDef()))
	require.NotEqual(t, rootSQL, createTable.GetRawSQL())
}

func TestBuildCreateTablePersistsStatementCanonicalSQL(t *testing.T) {
	tests := []struct {
		name    string
		rootSQL string
		wantTmp []bool
	}{
		{
			name:    "temporary then permanent",
			rootSQL: "CREATE TEMPORARY TABLE temp_t(id int); CREATE TABLE permanent_t(id int)",
			wantTmp: []bool{true, false},
		},
		{
			name:    "permanent then temporary",
			rootSQL: "CREATE TABLE permanent_t(id int); CREATE TEMPORARY TABLE temp_t(id int)",
			wantTmp: []bool{false, true},
		},
		{
			name:    "comments between keywords",
			rootSQL: "CREATE /* first */ TEMPORARY -- second\n TABLE temp_t(id int); CREATE TABLE permanent_t(id int)",
			wantTmp: []bool{true, false},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			statements, err := parsers.Parse(context.Background(), dialect.MYSQL, test.rootSQL, 1)
			require.NoError(t, err)
			require.Len(t, statements, len(test.wantTmp))
			defer func() {
				for _, statement := range statements {
					statement.Free()
				}
			}()

			ctx := &rootSQLCompilerContext{
				MockCompilerContext: NewMockCompilerContext(false),
				rootSQL:             test.rootSQL,
			}
			for i, statement := range statements {
				createStmt := statement.(*tree.CreateTable)
				p, err := BuildPlan(ctx, createStmt, false)
				require.NoError(t, err)
				tableDef := p.GetDdl().GetCreateTable().GetTableDef()
				require.Equal(t, test.wantTmp[i], tableDef.GetTableType() == catalog.SystemTemporaryTable)
				require.False(t, tableDef.GetIsTemporary())
				require.Equal(t, createStmt.ReplaySQL(), tableDefCreateSQL(tableDef))
			}
		})
	}
}

func TestBuildTemporaryTableIndexDDLKeepsIndexRelkind(t *testing.T) {
	tests := []struct {
		name        string
		sql         string
		indexTables func(*plan.Plan) []*plan.TableDef
	}{
		{
			name: "create index",
			sql:  "create unique index uk_name on tpch.nation (n_name)",
			indexTables: func(p *plan.Plan) []*plan.TableDef {
				return p.GetDdl().GetCreateIndex().GetIndex().GetIndexTables()
			},
		},
		{
			name: "alter table add index",
			sql:  "alter table tpch.nation add unique index uk_name (n_name)",
			indexTables: func(p *plan.Plan) []*plan.TableDef {
				actions := p.GetDdl().GetAlterTable().GetActions()
				require.Len(t, actions, 1)
				return actions[0].GetAddIndex().GetIndexInfo().GetIndexTables()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			catalog.MarkTableDefTemporary(ctx.tables["nation"])
			// Resolve supplies this contextual bit for an existing temporary
			// table; the durable-marker helper intentionally does not.
			ctx.tables["nation"].IsTemporary = true
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, test.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			indexTables := test.indexTables(p)
			require.NotEmpty(t, indexTables)
			for _, tableDef := range indexTables {
				requireIndexCatalogRelkind(t, tableDef)
			}
		})
	}
}

func requireIndexCatalogRelkind(t *testing.T, tableDef *plan.TableDef) {
	t.Helper()
	require.NotEqual(t, catalog.SystemTemporaryTable, tableDef.TableType)
	require.False(t, tableDef.IsTemporary)

	kindCount := 0
	for _, def := range tableDef.Defs {
		for _, property := range def.GetProperties().GetProperties() {
			if property.Key == catalog.SystemRelAttr_Kind {
				kindCount++
				require.Equal(t, catalog.SystemIndexRel, property.Value)
			}
		}
	}
	require.Equal(t, 1, kindCount)
}

func requireTemporaryCatalogRelkind(t *testing.T, tableDef *plan.TableDef) {
	t.Helper()
	require.Equal(t, catalog.SystemTemporaryTable, tableDef.TableType)
	// IsTemporary is populated only when a session alias is resolved. CREATE
	// persists the TableType/relkind marker without manufacturing session state.
	require.False(t, tableDef.IsTemporary)

	kindCount := 0
	for _, def := range tableDef.Defs {
		for _, property := range def.GetProperties().GetProperties() {
			if property.Key == catalog.SystemRelAttr_Kind {
				kindCount++
				require.Equal(t, catalog.SystemTemporaryTable, property.Value)
			}
		}
	}
	require.Equal(t, 1, kindCount)
}

func TestBuildAlterView(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	type arg struct {
		obj   *ObjectRef
		table *TableDef
	}

	sql1 := "/* hint */ alter view v as select a from a"
	sql2 := "alter view v as select a from v"
	sql3 := "alter view v as select a from vx"

	store := make(map[string]arg)

	vData, err := json.Marshal(ViewData{
		Stmt:            "create view v as select a from a",
		DefaultDatabase: "db",
		SecurityType:    "DEFINER",
	})
	assert.NoError(t, err)

	store["db.v"] = arg{&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemViewRel,
			ViewSql: &plan.ViewDef{
				View: string(vData),
			}},
	}

	vxData, err := json.Marshal(ViewData{
		Stmt:            "create view vx as select a from v",
		DefaultDatabase: "db",
		SecurityType:    "DEFINER",
	})
	assert.NoError(t, err)
	store["db.vx"] = arg{&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemViewRel,
			ViewSql: &plan.ViewDef{
				View: string(vxData),
			}},
	}

	store["db.a"] = arg{
		&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{
					Name: "a",
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: "a",
					},
				},
			},
		}}

	store["db.verror"] = arg{&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemViewRel},
	}

	ctx := NewMockCompilerContext2(ctrl)
	ctx.EXPECT().GetUserName().Return("sys:dump").AnyTimes()
	ctx.EXPECT().DefaultDatabase().Return("db").AnyTimes()
	ctx.EXPECT().Resolve(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
			if schemaName == "" {
				schemaName = "db"
			}
			x := store[schemaName+"."+tableName]
			return x.obj, x.table, nil
		}).AnyTimes()
	ctx.EXPECT().SetBuildingAlterView(gomock.Any(), gomock.Any(), gomock.Any()).AnyTimes()
	ctx.EXPECT().ResolveVariable(gomock.Any(), gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
	ctx.EXPECT().GetAccountId().Return(catalog.System_Account, nil).AnyTimes()
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	ctx.EXPECT().SetContext(gomock.Any()).AnyTimes()
	ctx.EXPECT().GetProcess().Return(nil).AnyTimes()
	ctx.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
	ctx.EXPECT().GetQueryingSubscription().Return(nil).AnyTimes()
	ctx.EXPECT().DatabaseExists(gomock.Any(), gomock.Any()).Return(true).AnyTimes()
	ctx.EXPECT().ResolveById(gomock.Any(), gomock.Any()).Return(nil, nil, nil).AnyTimes()
	ctx.EXPECT().GetStatsCache().Return(nil).AnyTimes()
	ctx.EXPECT().GetSnapshot().Return(nil).AnyTimes()
	ctx.EXPECT().SetViews(gomock.Any()).AnyTimes()
	ctx.EXPECT().SetSnapshot(gomock.Any()).AnyTimes()
	ctx.EXPECT().GetLowerCaseTableNames().Return(int64(1)).AnyTimes()
	ctx.EXPECT().GetSubscriptionMeta(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	ctx.EXPECT().GetRootSql().Return(sql1).AnyTimes()
	stmt1, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql1, 1)
	assert.NoError(t, err)
	p, err := buildAlterView(stmt1.(*tree.AlterView), ctx)
	require.NoError(t, err)
	var data ViewData
	require.NoError(t, json.Unmarshal([]byte(p.GetDdl().GetAlterView().TableDef.ViewSql.View), &data))
	require.Equal(t, " create view v as select a from a", data.Stmt)
	require.Equal(t, ctx.GetAccountName(), "")

	//direct recursive refrence
	ctx.EXPECT().GetRootSql().Return(sql2).AnyTimes()
	ctx.EXPECT().GetBuildingAlterView().Return(true, "db", "v").AnyTimes()
	stmt2, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql2, 1)
	assert.NoError(t, err)
	_, err = buildAlterView(stmt2.(*tree.AlterView), ctx)
	assert.Error(t, err)
	assert.EqualError(t, err, "internal error: there is a recursive reference to the view v")

	//indirect recursive refrence
	stmt3, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql3, 1)
	ctx.EXPECT().GetBuildingAlterView().Return(true, "db", "vx").AnyTimes()
	assert.NoError(t, err)
	_, err = buildAlterView(stmt3.(*tree.AlterView), ctx)
	assert.Error(t, err)
	assert.EqualError(t, err, "internal error: there is a recursive reference to the view v")

	sql4 := "alter view noexists as select a from a"
	stmt4, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql4, 1)
	assert.NoError(t, err)
	_, err = buildAlterView(stmt4.(*tree.AlterView), ctx)
	assert.Error(t, err)

	sql5 := "alter view verror as select a from a"
	stmt5, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql5, 1)
	assert.NoError(t, err)
	_, err = buildAlterView(stmt5.(*tree.AlterView), ctx)
	assert.Error(t, err)
}

func TestBuildLockTables(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	type arg struct {
		obj   *ObjectRef
		table *TableDef
	}

	store := make(map[string]arg)

	sql1 := "lock tables t1 read"
	sql2 := "lock tables t1 read, t2 write"
	sql3 := "lock tables t1 read, t1 write"

	store["db.t1"] = arg{
		&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{
					Name: "a",
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: "t1",
					},
				},
			},
		}}

	ctx := NewMockCompilerContext2(ctrl)
	ctx.EXPECT().DefaultDatabase().Return("db").AnyTimes()
	ctx.EXPECT().Resolve(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(schemaName string, tableName string, snapshot *Snapshot) (*ObjectRef, *TableDef, error) {
			if schemaName == "" {
				schemaName = "db"
			}
			x := store[schemaName+"."+tableName]
			return x.obj, x.table, nil
		}).AnyTimes()
	ctx.EXPECT().ResolveVariable(gomock.Any(), gomock.Any(), gomock.Any()).Return("", nil).AnyTimes()
	ctx.EXPECT().GetAccountId().Return(catalog.System_Account, nil).AnyTimes()
	ctx.EXPECT().GetContext().Return(context.Background()).AnyTimes()
	ctx.EXPECT().GetProcess().Return(nil).AnyTimes()
	ctx.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()

	ctx.EXPECT().GetRootSql().Return(sql1).AnyTimes()
	stmt1, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql1, 1)
	assert.NoError(t, err)
	_, err = buildLockTables(stmt1.(*tree.LockTableStmt), ctx)
	assert.NoError(t, err)

	ctx.EXPECT().GetRootSql().Return(sql2).AnyTimes()
	stmt2, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql2, 1)
	assert.NoError(t, err)
	_, err = buildLockTables(stmt2.(*tree.LockTableStmt), ctx)
	assert.Error(t, err)

	store["db.t2"] = arg{
		&plan.ObjectRef{},
		&plan.TableDef{
			TableType: catalog.SystemOrdinaryRel,
			Cols: []*ColDef{
				{
					Name: "a",
					Typ: plan.Type{
						Id:    int32(types.T_varchar),
						Width: types.MaxVarcharLen,
						Table: "t2",
					},
				},
			},
		}}

	_, err = buildLockTables(stmt2.(*tree.LockTableStmt), ctx)
	assert.NoError(t, err)

	ctx.EXPECT().GetRootSql().Return(sql3).AnyTimes()
	stmt3, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql3, 1)
	assert.NoError(t, err)
	_, err = buildLockTables(stmt3.(*tree.LockTableStmt), ctx)
	assert.Error(t, err)
}

func TestBuildCreateTable(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime("", rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		return executor.Result{}, nil
	}))
	sqls := []string{
		`CREATE TABLE t3(
					col1 INT NOT NULL,
					col2 DATE NOT NULL UNIQUE KEY,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					PRIMARY KEY (col1),
					KEY(col3),
					KEY(col3) )`,
		`CREATE TABLE t2 (
						col1 INT NOT NULL,
						col2 DATE NOT NULL,
						col3 INT NOT NULL,
						col4 INT NOT NULL,
						UNIQUE KEY (col1),
						UNIQUE KEY (col3)
					);`,
		`CREATE TABLE t2 (
						col1 INT NOT NULL,
						col2 DATE NOT NULL,
						col3 INT NOT NULL,
						col4 INT NOT NULL,
						UNIQUE KEY (col1),
						UNIQUE KEY (col1, col3)
					);`,
		`CREATE TABLE t2 (
					col1 INT NOT NULL KEY,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					UNIQUE KEY (col1),
					UNIQUE KEY (col1, col3)
				);`,

		`CREATE TABLE t2 (
					col1 INT NOT NULL,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					KEY (col1)
				);`,

		`CREATE TABLE t2 (
					col1 INT NOT NULL KEY,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL
				);`,

		`CREATE TABLE t2 (
					col1 INT NOT NULL KEY,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					KEY (col1)
				);`,

		`CREATE TABLE t2 (
					col1 INT NOT NULL,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					KEY (col1)
				);`,

		`CREATE TABLE t2 (
					col1 INT NOT NULL KEY,
					col2 DATE NOT NULL,
					col3 INT NOT NULL,
					col4 INT NOT NULL,
					UNIQUE KEY (col1),
					UNIQUE KEY (col1, col3)
				);`,

		`CREATE TABLE set_auto_increment (
			id SET('one', 'two') AUTO_INCREMENT
		);`,

		`CREATE TABLE t1 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			UNIQUE KEY (col1 DESC)
		);`,

		`CREATE TABLE t2 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			UNIQUE KEY (col1 ASC)
		);`,

		"CREATE TABLE t2 (" +
			"	`PRIMARY` INT NOT NULL, " +
			"	col2 DATE NOT NULL, " +
			"	col3 INT NOT NULL," +
			"	col4 INT NOT NULL," +
			"	UNIQUE KEY (`PRIMARY`)," +
			"	UNIQUE KEY (`PRIMARY`, col3)" +
			");",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestBuildCreateTableError(t *testing.T) {
	mock := NewMockOptimizer(false)
	_, err := runOneStmt(mock, t, "create table vtab2(a int primary key,b vecf32(3) primary key,c vecf64(3))")
	require.ErrorContains(t, err, "VECTOR column 'b' cannot be in primary key")
	_, err = runOneStmt(mock, t, "create table t(a int primary key,b int primary key)")
	require.ErrorContains(t, err, "more than one primary key defined")

	sqlerrs := []string{
		`CREATE TABLE t1 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL unique key,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			PRIMARY KEY (col1),
			unique key col2 (col3)
		);`,

		`CREATE TABLE t1 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			PRIMARY KEY (col1),
			unique key idx_sp1 (col2),
			unique key idx_sp1 (col3)
		);`,

		`CREATE TABLE t1 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			PRIMARY KEY (col1),
			unique key idx_sp1 (col2),
			key idx_sp1 (col3)
		);`,

		`CREATE TABLE t2 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL UNIQUE KEY,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			PRIMARY KEY (col1),
			KEY col2 (col3)
		);`,

		`CREATE TABLE t2 (
			col1 INT NOT NULL KEY,
			col2 DATE NOT NULL KEY,
			col3 INT NOT NULL,
			col4 INT NOT NULL
		);`,

		`CREATE TABLE t3 (
			col1 INT NOT NULL,
			col2 DATE NOT NULL,
			col3 INT NOT NULL,
			col4 INT NOT NULL,
			UNIQUE KEY uk1 ((col1 + col3))
		);`,

		`CREATE TABLE enum_auto_increment (
			id ENUM('one', 'two') AUTO_INCREMENT
		);`,
	}
	runTestShouldError(mock, t, sqlerrs)
}

func TestBuildAlterTable(t *testing.T) {
	mock := NewMockOptimizer(false)
	// should pass
	sqls := []string{
		"ALTER TABLE emp ADD UNIQUE idx1 (empno, ename);",
		"ALTER TABLE emp ADD UNIQUE INDEX idx1 (empno, ename);",
		"ALTER TABLE emp ADD INDEX idx1 (ename, sal);",
		"ALTER TABLE emp ADD INDEX idx2 (ename, sal DESC);",
		"ALTER TABLE emp ADD UNIQUE INDEX idx1 (empno ASC);",
		//"alter table emp drop foreign key fk1",
		//"alter table nation add FOREIGN KEY fk_t1(n_nationkey) REFERENCES nation2(n_nationkey)",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestBuildCreateIndexOnExternalTableError(t *testing.T) {
	mock := NewEmptyMockOptimizer()
	ctx := mock.CurrentContext().(*MockCompilerContext)
	ctx.objects["ext_idx"] = &plan.ObjectRef{
		SchemaName: "tpch",
		ObjName:    "ext_idx",
	}
	ctx.tables["ext_idx"] = &plan.TableDef{
		Name:      "ext_idx",
		TableType: catalog.SystemExternalRel,
		Cols: []*plan.ColDef{
			{Name: "col_int32", Typ: plan.Type{Id: int32(types.T_int32)}},
			{Name: "col_varchar", Typ: plan.Type{Id: int32(types.T_varchar), Width: 100}},
			{Name: "part_id", Typ: plan.Type{Id: int32(types.T_int32)}},
		},
	}

	sqls := []string{
		"CREATE INDEX idx_ext ON ext_idx(col_int32);",
		"CREATE UNIQUE INDEX uidx_ext ON ext_idx(col_int32);",
		"CREATE FULLTEXT INDEX fidx_ext ON ext_idx(col_varchar);",
		"ALTER TABLE ext_idx ADD INDEX idx_ext2 (col_int32);",
		"ALTER TABLE ext_idx ADD UNIQUE (col_varchar);",
		"ALTER TABLE ext_idx ADD FULLTEXT INDEX fidx_ext2 (col_varchar);",
	}
	for _, sql := range sqls {
		_, err := runOneStmt(mock, t, sql)
		require.Error(t, err, sql)
		require.Contains(t, err.Error(), "cannot create index on external table", sql)
	}
}

func TestAlterCopyRejectsInlineCheckOnAddColumn(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "CREATE TABLE checked_add (id INT)")
	require.NoError(t, err)
	mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
	mock.ctxt.tables[source.Name] = source
	for _, sql := range []string{
		"ALTER TABLE checked_add ADD COLUMN x INT CHECK(x>0)",
		"ALTER TABLE checked_add ADD COLUMN x INT CHECK(x>0), RENAME COLUMN x TO y, ADD COLUMN x INT, ALGORITHM=COPY",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(mock, t, sql)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
			require.ErrorContains(t, err, "ADD COLUMN with CHECK constraints")
		})
	}
}

func TestBuildAlterTableRejectsMongoDBExternalTable(t *testing.T) {
	mock := NewEmptyMockOptimizer()
	ctx := mock.CurrentContext().(*MockCompilerContext)
	ctx.objects["mongo_ext"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: "mongo_ext"}
	ctx.tables["mongo_ext"] = &plan.TableDef{
		Name:        "mongo_ext",
		TableType:   catalog.SystemExternalRel,
		FeatureFlag: features.MongoDBExternal,
		Cols: []*plan.ColDef{
			{Name: "device_id", Typ: plan.Type{Id: int32(types.T_varchar), Width: 64}},
			{Name: "measurement", Typ: plan.Type{Id: int32(types.T_float64)}},
		},
		Createsql: sqlmongodb.BuildCreateSQLEnvelope(sqlmongodb.TableMapping{
			Connection: "source", Database: "telemetry", Collection: "samples",
			SchemaMode: sqlmongodb.SchemaExplicit, Conversion: sqlmongodb.ConversionStrict,
			MaxParallelism: 1,
			Columns: []sqlmongodb.ColumnMapping{
				{Name: "device_id", Path: "metadata.device_id", TypeID: int32(types.T_varchar), Width: 64},
				{Name: "measurement", Path: "reading.measurement", TypeID: int32(types.T_float64)},
			},
		}),
	}

	for _, sql := range []string{
		"ALTER TABLE mongo_ext RENAME COLUMN device_id TO device_key",
		"ALTER TABLE mongo_ext MODIFY COLUMN measurement DECIMAL(18, 6)",
		"ALTER TABLE mongo_ext ADD COLUMN site_id VARCHAR(32)",
		"ALTER TABLE mongo_ext DROP COLUMN measurement",
	} {
		_, err := runOneStmt(mock, t, sql)
		require.ErrorContains(t, err, "ALTER TABLE on a MongoDB external table", sql)
	}
}

func TestBuildMongoDBExternalTableRejectsCheckConstraints(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext().(*MockCompilerContext)
	ctx.SetContext(context.WithValue(context.Background(), config.ParameterUnitKey, &config.ParameterUnit{
		SV: &config.FrontendParameters{MongoDB: config.MongoDBParameters{Enable: true}},
	}))

	for _, sql := range []string{
		`CREATE EXTERNAL TABLE tpch.mongo_check (
			v BIGINT CHECK (v > 0)
		) ENGINE=MONGODB WITH (
			"connection"='source', "database"='telemetry', "collection"='samples'
		)`,
		`CREATE EXTERNAL TABLE tpch.mongo_check (
			v BIGINT,
			CHECK (v > 0)
		) ENGINE=MONGODB WITH (
			"connection"='source', "database"='telemetry', "collection"='samples'
		)`,
	} {
		_, err := runOneStmt(mock, t, sql)
		require.ErrorContains(t, err, "CHECK constraints on external tables", sql)
	}
}

func TestBuildMongoDBExternalTablePreservesNotNullMapping(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext().(*MockCompilerContext)
	ctx.SetContext(context.WithValue(context.Background(), config.ParameterUnitKey, &config.ParameterUnit{
		SV: &config.FrontendParameters{MongoDB: config.MongoDBParameters{Enable: true}},
	}))

	logicPlan, err := runOneStmt(mock, t, `
		CREATE EXTERNAL TABLE tpch.mongo_not_null (
			v BIGINT NOT NULL MONGODB_PATH 'payload.value' MONGODB_CONVERT 'try_null'
		) ENGINE=MONGODB WITH (
			"connection"='source', "database"='telemetry', "collection"='samples'
		)`)
	require.NoError(t, err)
	tableDef := logicPlan.GetDdl().GetCreateTable().GetTableDef()
	require.NotEmpty(t, tableDef.Cols)
	require.True(t, features.IsMongoDBExternal(tableDef.FeatureFlag))
	require.Equal(t, "v", tableDef.Cols[0].Name)
	require.False(t, tableDef.Cols[0].Default.NullAbility)

	var createSQL string
	for _, def := range tableDef.Defs {
		for _, property := range def.GetProperties().GetProperties() {
			if property.Key == catalog.SystemRelAttr_CreateSQL {
				createSQL = property.Value
			}
		}
	}
	require.NotEmpty(t, createSQL)
	envelope, found, err := sqlmongodb.ParseCreateSQLEnvelope(t.Context(), createSQL)
	require.NoError(t, err)
	require.True(t, found)
	require.Len(t, envelope.Columns, 1)
	require.True(t, envelope.Columns[0].NotNullable)
	require.True(t, sqlmongodb.ColumnsToPlan(envelope.Columns)[0].MoType.NotNullable)
}

func TestBuildCreateExternalTableInlineIndexError(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqls := []string{
		"CREATE EXTERNAL TABLE ext_inline_col_key (id INT KEY) INFILE {'filepath'='data.txt', 'format'='csv'};",
		"CREATE EXTERNAL TABLE ext_inline_col_unique (id INT UNIQUE) INFILE {'filepath'='data.txt', 'format'='csv'};",
		"CREATE EXTERNAL TABLE ext_inline_col_pk (id INT PRIMARY KEY) INFILE {'filepath'='data.txt', 'format'='csv'};",
		"CREATE EXTERNAL TABLE ext_inline_table_key (id INT, KEY (id)) INFILE {'filepath'='data.txt', 'format'='csv'};",
		"CREATE EXTERNAL TABLE ext_inline_table_unique (id INT, UNIQUE KEY uk_id (id)) INFILE {'filepath'='data.txt', 'format'='csv'};",
		"CREATE EXTERNAL TABLE ext_inline_table_fulltext (doc VARCHAR(100), FULLTEXT ft_doc (doc)) INFILE {'filepath'='data.txt', 'format'='csv'};",
	}
	for _, sql := range sqls {
		_, err := runOneStmt(mock, t, sql)
		require.Error(t, err, sql)
		require.Contains(t, err.Error(), "cannot create index on external table", sql)
	}
}

func TestBuildAlterTableError(t *testing.T) {
	mock := NewMockOptimizer(false)
	// should pass
	sqls := []string{
		"ALTER TABLE emp ADD UNIQUE idx1 ((empno+1) DESC, ename);",
		"ALTER TABLE emp ADD INDEX idx2 (ename, (sal*30) DESC);",
		"ALTER TABLE emp ADD UNIQUE INDEX idx1 ((empno+20), (sal*30));",
	}
	runTestShouldError(mock, t, sqls)
}

func TestBuildIndexAllowsEnumAndTextBlobPrefix(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqls := []string{
		"CREATE TABLE enum_idx_ok1 (id VARCHAR(191) PRIMARY KEY, role ENUM('a','b','c'), INDEX idx_role(role));",
		"CREATE TABLE enum_idx_ok2 (id VARCHAR(191) PRIMARY KEY, role ENUM('a','b','c'), UNIQUE INDEX uq_role(role));",
		"CREATE TABLE enum_idx_ok3 (id VARCHAR(191) PRIMARY KEY, name VARCHAR(191), role ENUM('a','b','c'), INDEX idx_name_role(name, role));",
		"CREATE TABLE text_prefix_ok1 (id INT PRIMARY KEY, t TEXT, INDEX idx_t(t(100)));",
		"CREATE TABLE text_prefix_ok2 (id INT PRIMARY KEY, t TEXT, UNIQUE INDEX uq_t(t(100)));",
		"CREATE TABLE blob_prefix_ok1 (id INT PRIMARY KEY, b BLOB, INDEX idx_b(b(100)));",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestBuildIndexRejectsTextBlobPlainIndex(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqlerrs := []string{
		"CREATE TABLE text_plain_err1 (id INT PRIMARY KEY, t TEXT, INDEX idx_t(t));",
		"CREATE TABLE text_plain_err2 (id INT PRIMARY KEY, t TEXT, UNIQUE INDEX uq_t(t));",
		"CREATE TABLE text_comp_pk_err (id INT, t TEXT, PRIMARY KEY(id, t));",
		"CREATE TABLE blob_plain_err1 (id INT PRIMARY KEY, b BLOB, INDEX idx_b(b));",
		"CREATE TABLE blob_comp_pk_err (b BLOB, id INT, PRIMARY KEY(b, id));",
	}
	runTestShouldError(mock, t, sqlerrs)
}

func TestBuildSecondaryIndexPersistsDeclaredKeyPartOrder(t *testing.T) {
	mock := NewMockOptimizer(false)
	logicPlan, err := runOneStmt(mock, t, "CREATE TABLE index_order (id INT PRIMARY KEY, a VARCHAR(12), b INT, c INT, "+
		"INDEX ordered (a(4) DESC, b ASC, c), UNIQUE INDEX ordered_unique (b ASC, c DESC), INDEX default_order (b))")
	require.NoError(t, err)
	indexes := logicPlan.GetDdl().GetCreateTable().GetTableDef().GetIndexes()
	require.Len(t, indexes, 3)
	expected := map[string]string{"ordered": "DAA", "ordered_unique": "AD", "default_order": ""}
	for _, idx := range indexes {
		var order string
		if idx.IndexAlgoParams != "" {
			params, err := catalog.IndexParamsStringToMap(idx.IndexAlgoParams)
			require.NoError(t, err)
			order = params[catalog.IndexAlgoParamKeyPartOrder]
		}
		require.Equal(t, expected[idx.IndexName], order, idx.IndexName)
		if idx.IndexName == "ordered" {
			require.Equal(t, map[string]int{"a": 4}, catalog.IndexPrefixLengthsFromParams(idx.IndexAlgoParams))
		}
	}
}

func TestBuildRegularSecondaryIndexPersistsPrefixLengths(t *testing.T) {
	mock := NewMockOptimizer(false)
	tests := []struct {
		name   string
		sql    string
		column string
		length int
	}{
		{
			name:   "text",
			sql:    "CREATE TABLE text_prefix_secondary_ok (id INT PRIMARY KEY, t TEXT, INDEX idx_t(t(100)));",
			column: "t",
			length: 100,
		},
		{
			name:   "blob",
			sql:    "CREATE TABLE blob_prefix_secondary_ok (id INT PRIMARY KEY, b BLOB, INDEX idx_b(b(100)));",
			column: "b",
			length: 100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logicPlan, err := runOneStmt(mock, t, tt.sql)
			require.NoError(t, err)

			createTable := logicPlan.GetDdl().GetCreateTable()
			require.NotNil(t, createTable)
			require.Len(t, createTable.GetTableDef().GetIndexes(), 1)

			indexDef := createTable.GetTableDef().GetIndexes()[0]
			prefixLengths := catalog.IndexPrefixLengthsFromParams(indexDef.IndexAlgoParams)
			require.Equal(t, tt.length, prefixLengths[tt.column])
		})
	}
}

func TestBuildVectorIndexAllowsIvfFlatOnly(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqls := []string{
		"CREATE TABLE vec_idx_ok1 (id INT PRIMARY KEY, embedding VECF32(3), KEY idx_emb USING ivfflat (embedding) lists = 2 op_type 'vector_l2_ops');",
		"CREATE TABLE vec_idx_ok2 (id INT PRIMARY KEY, embedding VECF64(3), KEY idx_emb USING ivfflat (embedding) lists = 2 op_type 'vector_l2_ops');",
	}
	runTestShouldPass(mock, t, sqls, false, false)

	sqlerrs := []string{
		"CREATE TABLE vec_idx_err1 (id INT PRIMARY KEY, embedding VECF32(3), KEY idx_emb (embedding));",
		"CREATE TABLE vec_idx_err2 (id INT PRIMARY KEY, embedding VECF64(3), KEY idx_emb (embedding));",
	}
	runTestShouldError(mock, t, sqlerrs)
}

func TestBuildIndexAllowsRTreeGeometry(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqls := []string{
		"CREATE TABLE geo_spatial_ok (id INT PRIMARY KEY, g POINT NOT NULL, KEY idx_g USING RTREE (g));",
		"CREATE TABLE geo_spatial_nullable_ok (id INT PRIMARY KEY, g POINT, KEY idx_g USING RTREE (g));",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestGeometryDDLGuardsSQLPaths(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime("", rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		return executor.Result{}, nil
	}))

	sqlerrs := []string{
		"CREATE TABLE geo_default_err (g GEOMETRY DEFAULT 'POINT(1 1)');",
		"CREATE TABLE geo_pk_err (g GEOMETRY PRIMARY KEY);",
		"CREATE TABLE geo_uk_err (g GEOMETRY UNIQUE KEY);",
		"CREATE TABLE geo_idx_err (g GEOMETRY, KEY(g));",
		"ALTER TABLE emp ADD COLUMN g GEOMETRY UNIQUE KEY;",
		"ALTER TABLE emp ADD COLUMN g GEOMETRY PRIMARY KEY;",
	}
	runTestShouldError(mock, t, sqlerrs)
}

func TestGeometryColumnValidationSQLPaths(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime("", rt)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		return executor.Result{}, nil
	}))

	sqls := []string{
		"CREATE TABLE geo_point_ok (g POINT);",
		"CREATE TABLE geo_any_ok (g GEOMETRY);",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCreateSingleTable(t *testing.T) {
	sql := "create cluster table a (a int);"
	mock := NewMockOptimizer(false)
	logicPlan, err := buildSingleStmt(mock, t, sql)
	if err != nil {
		t.Fatalf("%+v", err)
	}
	outPutPlan(logicPlan, true, t)
}

func TestCreateTableAsSelect(t *testing.T) {
	mock := NewMockOptimizer(false)
	sqls := []string{"CREATE TABLE t1 (a int, b char(5)); CREATE TABLE t2 (c float) as select b, a from t1"}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestBuildCTASDoesNotCopyAutoIncrement(t *testing.T) {
	for _, tc := range []struct {
		name       string
		ddl        string
		query      string
		nullable   bool
		autoIncr   bool
		defaultSQL string
		defaultVal int32
		unsigned   bool
		explicit   bool
	}{
		{name: "direct", ddl: "create table copied", defaultSQL: "0"},
		{name: "unsigned", ddl: "create table copied", defaultSQL: "0", unsigned: true},
		{name: "temporary", ddl: "create temporary table copied", defaultSQL: "0"},
		{name: "derived", ddl: "create table copied", query: "select id from (select n_nationkey as id from nation) d", defaultSQL: "0"},
		{name: "null extended", ddl: "create table copied", query: "select n.n_nationkey as id from region r left join nation n on r.r_regionkey=n.n_regionkey", nullable: true},
		{name: "explicit default", ddl: "create table copied (id int not null default 42)", defaultSQL: "42", defaultVal: 42, explicit: true},
		{name: "explicit auto increment", ddl: "create table copied (id int auto_increment primary key)", autoIncr: true, explicit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source := mock.ctxt.tables["nation"].Cols[0]
			source.Typ.AutoIncr = true
			source.Default = &plan.Default{NullAbility: false}
			if tc.unsigned {
				source.Typ.Id = int32(types.T_uint64)
			}

			query := tc.query
			if query == "" {
				query = "select n_nationkey as id from nation"
			}
			p, err := buildSingleStmt(mock, t, tc.ddl+" as "+query)
			require.NoError(t, err)
			col := p.GetDdl().GetCreateTable().GetTableDef().GetCols()[0]
			require.Equal(t, "id", col.Name)
			assert.Equal(t, tc.autoIncr, col.Typ.AutoIncr)
			if !tc.explicit {
				assert.Equal(t, !tc.nullable, col.Typ.NotNullable)
			}
			require.NotNil(t, col.Default)
			assert.Equal(t, tc.nullable, col.Default.NullAbility)
			assert.Equal(t, tc.defaultSQL, col.Default.OriginString)
			if tc.defaultSQL != "" {
				if assert.NotNil(t, col.Default.Expr) {
					lit := col.Default.Expr.GetLit()
					require.NotNil(t, lit)
					if tc.unsigned {
						assert.Equal(t, int32(types.T_uint64), col.Default.Expr.Typ.Id)
						assert.Equal(t, &plan.Literal_U64Val{U64Val: 0}, lit.Value)
					} else {
						assert.Equal(t, int32(types.T_int32), col.Default.Expr.Typ.Id)
						assert.Equal(t, &plan.Literal_I32Val{I32Val: tc.defaultVal}, lit.Value)
					}
				}
			} else {
				assert.Nil(t, col.Default.Expr)
			}
			assert.True(t, source.Typ.AutoIncr)
			assert.Nil(t, source.Default.Expr)
			assert.Empty(t, source.Default.OriginString)
		})
	}
}

func TestCTASAutoIncrZeroDefaultExpr(t *testing.T) {
	ctx := NewMockCompilerContext(false)

	for _, tc := range []struct {
		name  string
		typ   plan.Type
		value any
	}{
		{name: "int8", typ: plan.Type{Id: int32(types.T_int8), Width: 8, AutoIncr: true}, value: &plan.Literal_I8Val{I8Val: 0}},
		{name: "int16", typ: plan.Type{Id: int32(types.T_int16), Width: 16, AutoIncr: true}, value: &plan.Literal_I16Val{I16Val: 0}},
		{name: "int32", typ: plan.Type{Id: int32(types.T_int32), Width: 32, AutoIncr: true}, value: &plan.Literal_I32Val{I32Val: 0}},
		{name: "int64", typ: plan.Type{Id: int32(types.T_int64), Width: 64, AutoIncr: true}, value: &plan.Literal_I64Val{I64Val: 0}},
		{name: "uint8", typ: plan.Type{Id: int32(types.T_uint8), Width: 8, AutoIncr: true}, value: &plan.Literal_U8Val{U8Val: 0}},
		{name: "uint16", typ: plan.Type{Id: int32(types.T_uint16), Width: 16, AutoIncr: true}, value: &plan.Literal_U16Val{U16Val: 0}},
		{name: "uint32", typ: plan.Type{Id: int32(types.T_uint32), Width: 32, AutoIncr: true}, value: &plan.Literal_U32Val{U32Val: 0}},
		{name: "uint64", typ: plan.Type{Id: int32(types.T_uint64), Width: 64, AutoIncr: true}, value: &plan.Literal_U64Val{U64Val: 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ctasAutoIncrZeroDefaultExpr(tc.typ)
			require.True(t, ok)
			require.NotNil(t, got)
			require.NotNil(t, got.GetLit())
			assert.Equal(t, tc.value, got.GetLit().Value)
			assert.False(t, got.GetLit().Isnull)
			assert.Equal(t, tc.typ.Id, got.Typ.Id)
			assert.Equal(t, tc.typ.Width, got.Typ.Width)
			assert.True(t, got.Typ.NotNullable)
			assert.False(t, got.Typ.AutoIncr)

			targetTyp := tc.typ
			targetTyp.AutoIncr = false
			targetTyp.NotNullable = true
			castExpr, err := makePlan2AssignmentCastExpr(ctx.GetContext(), makePlan2Int64ConstExprWithType(0), targetTyp)
			require.NoError(t, err)
			want, err := ConstantFold(batch.EmptyForConstFoldBatch, castExpr, ctx.GetProcess(), false, true)
			require.NoError(t, err)
			assert.True(t, proto.Equal(want, got))
		})
	}

	for _, tc := range []struct {
		name string
		typ  plan.Type
	}{
		{name: "set", typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "a,b", AutoIncr: true}},
		{name: "varchar", typ: plan.Type{Id: int32(types.T_varchar), Width: 20, AutoIncr: true}},
		{name: "any", typ: plan.Type{Id: int32(types.T_any), AutoIncr: true}},
	} {
		t.Run("unsupported_"+tc.name, func(t *testing.T) {
			got, ok := ctasAutoIncrZeroDefaultExpr(tc.typ)
			assert.False(t, ok)
			assert.Nil(t, got)
		})
	}
}

func TestCreateTableAsSelectOutputNullability(t *testing.T) {
	tests := []struct {
		name     string
		query    string
		nullable []bool
	}{
		{"count control", "select count(*) as c from nation", []bool{false}},
		{"empty capable aggregates", "select min(n_nationkey) as lo,max(n_nationkey) as hi,count(*) as c from nation where n_nationkey<0", []bool{true, true, false}},
		{"union null right", "select count(*) as c from nation union all select null", []bool{true}},
		{"union null left", "select null as c union all select count(*) from nation", []bool{true}},
		{"union nonnull control", "select count(*) as c from nation union all select 1", []bool{false}},
		{"union distinct", "select count(*) as c from nation union select null", []bool{true}},
		{"union three branches", "select count(*) as c from nation union all select null union all select 1", []bool{true}},
		{"union cte", "with u as (select count(*) as c from nation union all select null) select c from u", []bool{true}},
		{"left join", "select n.n_nationkey as l, r.r_regionkey as r from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{false, true}},
		{"right join", "select n.n_nationkey as l, r.r_regionkey as r from nation n right join region r on n.n_regionkey=r.r_regionkey", []bool{true, false}},
		{"full join", "select n.n_nationkey as l, r.r_regionkey as r from nation n full join region r on n.n_regionkey=r.r_regionkey", []bool{true, true}},
		{"inner join control", "select n.n_nationkey as l, r.r_regionkey as r from nation n join region r on n.n_regionkey=r.r_regionkey", []bool{false, false}},
		{"null extending expression", "select r.r_regionkey+1 as v from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{true}},
		{"coalesce literal control", "select coalesce(r.r_regionkey,0) as v from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{false}},
		{"ifnull literal control", "select ifnull(r.r_regionkey,0) as v from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{false}},
		{"scalar subquery", "select (select r.r_regionkey from region r where r.r_regionkey=n.n_regionkey) as v from nation n", []bool{true}},
		{"grouped null extension", "select r.r_regionkey as k, count(*) as c from nation n left join region r on n.n_regionkey=r.r_regionkey group by r.r_regionkey", []bool{true, false}},
		{"distinct null extension", "select distinct r.r_regionkey as k from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{true}},
		{"coalesce division fallback", "select coalesce(n_comment,1/n_nationkey) as v from nation", []bool{true}},
		{"ifnull division fallback", "select ifnull(n_comment,1/n_nationkey) as v from nation", []bool{true}},
		{"coalesce derived fallback", "select coalesce(x,d) as v from (select n_comment as x,1/n_nationkey as d from nation) t", []bool{true}},
		{"ifnull derived fallback", "select ifnull(x,d) as v from (select n_comment as x,1/n_nationkey as d from nation) t", []bool{true}},
		{"coalesce join fallback", "select coalesce(r.r_regionkey,1/n.n_nationkey) as v from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{true}},
		{"ifnull join fallback", "select ifnull(r.r_regionkey,1/n.n_nationkey) as v from nation n left join region r on n.n_regionkey=r.r_regionkey", []bool{true}},
		{"integer division fallback", "select coalesce(n_comment,1 div n_nationkey) as v from nation", []bool{true}},
		{"modulo fallback", "select ifnull(n_comment,1 % n_nationkey) as v from nation", []bool{true}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			require.True(t, mock.ctxt.tables["nation"].Cols[0].Typ.NotNullable)
			require.True(t, mock.ctxt.tables["region"].Cols[0].Typ.NotNullable)
			p, err := buildSingleStmt(mock, t, "create table ctas_nullability as "+test.query)
			require.NoError(t, err)
			var cols []*plan.ColDef
			for _, col := range p.GetDdl().GetCreateTable().GetTableDef().GetCols() {
				if !col.Hidden {
					cols = append(cols, col)
				}
			}
			require.Len(t, cols, len(test.nullable))
			for i, nullable := range test.nullable {
				require.Equal(t, nullable, cols[i].GetDefault().GetNullAbility(), "column %d default", i)
				require.Equal(t, !nullable, cols[i].Typ.NotNullable, "column %d type", i)
			}
		})
	}
}

func TestCreateTableAsSelectPreservesSourceMetadata(t *testing.T) {
	for name, outerJoin := range map[string]bool{"direct": false, "null extended": true} {
		t.Run(name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source := mock.ctxt.tables["nation"].Cols[1]
			source.Typ.Id = int32(types.T_enum)
			source.Typ.Enumvalues = "low,high"
			sourceDefault := &plan.Default{OriginString: "7", Expr: makePlan2Int64ConstExprWithType(7)}
			mock.ctxt.tables["nation"].Cols[0].Default = sourceDefault
			query := "select n.n_name as priority, n.n_nationkey as source_key from nation n"
			if outerJoin {
				query += " right join region r on n.n_regionkey=r.r_regionkey"
			}
			p, err := buildSingleStmt(mock, t, "create table ctas_metadata as "+query)
			require.NoError(t, err)
			cols := p.GetDdl().GetCreateTable().GetTableDef().Cols
			require.Equal(t, int32(types.T_enum), cols[0].Typ.Id)
			require.Equal(t, "low,high", cols[0].Typ.Enumvalues)
			require.Equal(t, "7", cols[1].Default.OriginString)
			require.Equal(t, sourceDefault.Expr, cols[1].Default.Expr)
			require.NotSame(t, sourceDefault.Expr, cols[1].Default.Expr)
			require.False(t, sourceDefault.NullAbility)
			for _, col := range cols[:2] {
				require.Equal(t, outerJoin, col.Default.NullAbility)
				require.Equal(t, !outerJoin, col.Typ.NotNullable)
			}
			require.True(t, source.Typ.NotNullable, "join must not mutate source metadata")
		})
	}
}

func TestCreateTableAsSelectWithTemporalFractionalSeconds(t *testing.T) {
	tests := []struct {
		name       string
		literal    string
		castType   string
		oid        types.T
		precision  int32
		columnName string
	}{
		{name: "time", literal: "07:08:09.123456", castType: "time(3)", oid: types.T_time, precision: 3, columnName: "time_lit"},
		{name: "datetime", literal: "2025-05-06 07:08:09.123456", castType: "datetime(6)", oid: types.T_datetime, precision: 6, columnName: "datetime_lit"},
		{name: "timestamp", literal: "2025-05-06 07:08:09.123456", castType: "timestamp(6)", oid: types.T_timestamp, precision: 6, columnName: "timestamp_lit"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			sql := "create table ctas_" + test.name + " as select cast('" + test.literal + "' as " + test.castType + ") as " + test.columnName
			plan, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err)

			createTable := plan.GetDdl().GetCreateTable()
			require.NotEmpty(t, createTable.TableDef.Cols)
			column := createTable.TableDef.Cols[0]
			require.Equal(t, test.columnName, column.Name)
			require.Equal(t, int32(test.oid), column.Typ.Id)
			require.Equal(t, test.precision, column.Typ.Width)
			require.Equal(t, test.precision, column.Typ.Scale)
			if test.oid == types.T_datetime {
				require.True(t, column.Default.NullAbility)
			}

			createAsSelect := createTable.GetCreateAsSelectSql()
			require.Contains(t, createAsSelect, " as "+test.castType+")")
			require.NotContains(t, createAsSelect, test.castType[:len(test.castType)-1]+",")
			stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, createAsSelect, 1)
			require.NoError(t, err)
			stmt.Free()
		})
	}
}

func TestCreateTableAsSelectTimeWindowBoundaryType(t *testing.T) {
	tests := []struct {
		name     string
		castType string
		oid      types.T
		scale    int32
	}{
		{name: "date", castType: "date", oid: types.T_datetime, scale: 0},
		{name: "datetime scale zero", castType: "datetime", oid: types.T_datetime, scale: 0},
		{name: "datetime scale six", castType: "datetime(6)", oid: types.T_datetime, scale: 6},
		{name: "timestamp scale three", castType: "timestamp(3)", oid: types.T_timestamp, scale: 3},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			sql := "create table tw_rollup as " +
				"select _wstart as ws, _wend as we, count(*) as c " +
				"from (select 1 as k, cast('2026-01-01 00:00:01.123456' as " + test.castType + ") as event_ts) src " +
				"group by k interval(event_ts, 1, minute)"
			plan, err := buildSingleStmt(mock, t, sql)
			require.NoError(t, err)

			cols := plan.GetDdl().GetCreateTable().GetTableDef().GetCols()
			require.GreaterOrEqual(t, len(cols), 3)
			for _, idx := range []int{0, 1} {
				require.Equal(t, int32(test.oid), cols[idx].Typ.Id, cols[idx].Name)
				require.Equal(t, test.scale, cols[idx].Typ.Scale, cols[idx].Name)
				require.Equal(t, idx == 1 || test.oid == types.T_timestamp, cols[idx].Default.NullAbility, cols[idx].Name)
			}
		})
	}
}

func TestCreateTableAsSelectKeepsNonTemporalLiteralNotNull(t *testing.T) {
	mock := NewMockOptimizer(false)
	plan, err := buildSingleStmt(mock, t, "create table ctas_literal as select 1 as n")
	require.NoError(t, err)

	column := plan.GetDdl().GetCreateTable().TableDef.Cols[0]
	require.False(t, column.Default.NullAbility)
}

func TestCreateTableAsSelectTemporalInsertKeepsTargetScale(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctas, err := buildSingleStmt(mock, t, "create table ctas_datetime6 as select cast('2025-05-06 07:08:09.123456' as datetime(6)) as dt")
	require.NoError(t, err)

	createTable := ctas.GetDdl().GetCreateTable()
	tableDef := createTable.GetTableDef()
	tableDef.TblId = 99101
	mock.ctxt.objects[tableDef.Name] = &ObjectRef{SchemaName: "tpch", ObjName: tableDef.Name, Obj: int64(tableDef.TblId)}
	mock.ctxt.tables[tableDef.Name] = tableDef
	mock.ctxt.id2name[tableDef.TblId] = tableDef.Name
	mock.ctxt.pks[tableDef.Name] = nil

	insertPlan, err := runOneStmt(mock, t, createTable.GetCreateAsSelectSql())
	require.NoError(t, err)

	var found bool
	for _, node := range insertPlan.GetQuery().GetNodes() {
		for _, expr := range node.GetProjectList() {
			if types.T(expr.GetTyp().Id) == types.T_datetime {
				found = true
				require.Equal(t, int32(6), expr.GetTyp().Scale)
			}
		}
	}
	require.True(t, found)
}

func TestPrepareCreateTableAsSelectWithParams(t *testing.T) {
	mock := NewMockOptimizer(false)

	prepared, err := runOneStmt(mock, t, "prepare stmt_ctas from 'create table ctas_p as select ? as a, ? as b'")
	require.NoError(t, err)
	prepare := prepared.GetDcl().GetPrepare()
	require.Len(t, prepare.GetParamTypes(), 2)
	require.NotNil(t, prepare.GetPlan().GetDdl().GetQuery())
	require.Empty(t, GetResultColumnsFromPlan(prepare.GetPlan()))

	prepared, err = runOneStmt(mock, t, "prepare stmt_ctas_where from 'create table ctas_where as select N_NAME from NATION where N_REGIONKEY = ?'")
	require.NoError(t, err)
	prepare = prepared.GetDcl().GetPrepare()
	require.Len(t, prepare.GetParamTypes(), 1)
	require.NotEmpty(t, prepare.GetSchemas())

	prepared, err = runOneStmt(mock, t, "prepare stmt_ctas_join from 'create table ctas_join as select n.n_nationkey as left_key, r.r_regionkey as right_key from nation n left join region r on n.n_regionkey=r.r_regionkey where n.n_nationkey>?'")
	require.NoError(t, err)
	prepare = prepared.GetDcl().GetPrepare()
	require.Len(t, prepare.GetParamTypes(), 1)
	ddl := prepare.GetPlan().GetDdl()
	require.NotNil(t, ddl.GetQuery())
	require.False(t, ddl.GetCreateTable().TableDef.Cols[0].Default.NullAbility)
	require.True(t, ddl.GetCreateTable().TableDef.Cols[1].Default.NullAbility)

	_, err = runOneStmt(mock, t, "create table ctas_unprepared as select ? as a")
	require.ErrorContains(t, err, "only prepare statement can use ? expr")
}

func TestPrepareCreateTableAsSelectPreservesPrunedParams(t *testing.T) {
	tests := []struct {
		name  string
		query string
		count int
	}{
		{"all pruned", "select a from (select 1 as a,cast(? as int) as b) s", 1},
		{"multiple pruned", "select a from (select 1 as a,cast(? as int) as b,cast(? as varchar(10)) as c) s", 2},
		{"leading pruned", "select a from (select cast(? as int) as b,cast(? as int) as a) s", 2},
		{"middle pruned", "select a,c from (select cast(? as int) as a,cast(? as int) as b,cast(? as int) as c) s", 3},
		{"trailing pruned", "select a from (select cast(? as int) as a,cast(? as int) as b) s", 2},
		{"cte projection", "with s as (select 1 as a,cast(? as int) as b) select a from s", 1},
		{"count prunes input", "select count(*) as c from (select cast(? as int) as b) s", 1},
		{"null extension with live filter", "select n.n_nationkey as l,r.r_regionkey as r from nation n left join (select r_regionkey,cast(? as int) as unused from region) r on n.n_regionkey=r.r_regionkey where n.n_nationkey>?", 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			p, err := runOneStmt(mock, t, "prepare ctas_params from 'create table ctas_param_result as "+test.query+"'")
			require.NoError(t, err)
			prepare := p.GetDcl().GetPrepare()
			require.Len(t, prepare.ParamTypes, test.count)
			queryPlan := &Plan{Plan: &plan.Plan_Query{Query: prepare.Plan.GetDdl().GetQuery()}}
			params := collectUniquePlanParamTypes(t, queryPlan)
			require.Len(t, params, test.count)
			for i := range test.count {
				require.Contains(t, params, int32(i), "preserve original placeholder order")
			}
			if test.name == "null extension with live filter" {
				cols := prepare.Plan.GetDdl().GetCreateTable().TableDef.Cols
				require.False(t, cols[0].Default.NullAbility)
				require.True(t, cols[1].Default.NullAbility)
			}
		})
	}
}

func TestCreateTableAsSelectQuotesIdentifiers(t *testing.T) {
	mock := NewMockOptimizer(false)
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "non-ASCII select alias",
			sql:  "CREATE TABLE ctas_alias AS SELECT N_NAME AS `中文别名` FROM NATION",
			want: "insert into `tpch`.`ctas_alias` select * from (select `nation`.`N_NAME` as `中文别名` from `nation`) as __mo_ctas_source",
		},
		{
			name: "reserved table alias",
			sql:  "CREATE TABLE ctas_alias AS SELECT `order`.N_NAME AS `select` FROM NATION AS `order`",
			want: "insert into `tpch`.`ctas_alias` select * from (select `order`.`N_NAME` as `select` from `nation` as `order`) as __mo_ctas_source",
		},
		{
			name: "embedded backtick in target name",
			sql:  "CREATE TABLE `ctas``alias` AS SELECT N_NAME FROM NATION",
			want: "insert into `tpch`.`ctas``alias` select * from (select `nation`.`N_NAME` from `nation`) as __mo_ctas_source",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			logicPlan, err := buildSingleStmt(mock, t, test.sql)
			require.NoError(t, err)

			createTable := logicPlan.GetDdl().GetCreateTable()
			require.NotNil(t, createTable)
			require.Equal(t, test.want, createTable.GetCreateAsSelectSql())
		})
	}
}

func TestCreateTableAsSelectPreservesGroupConcatOrderBy(t *testing.T) {
	mock := NewMockOptimizer(false)
	logicPlan, err := buildSingleStmt(
		mock,
		t,
		"create table ctas_group_concat as select N_REGIONKEY, group_concat(N_NAME order by N_NAME) as names from NATION group by N_REGIONKEY",
	)
	require.NoError(t, err)

	createTable := logicPlan.GetDdl().GetCreateTable()
	require.NotNil(t, createTable)
	require.Contains(
		t,
		createTable.GetCreateAsSelectSql(),
		"group_concat(`nation`.`N_NAME` order by `N_NAME` separator \",\")",
	)
}

func TestCreateTableAsSelectPreservesIntervalSyntax(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{
			name: "interval expressions",
			sql:  "select date_add(col2, interval(45, day)), date_sub(col2, interval(5, day)) from time01",
			want: "select date_add(col2, interval 45 day), date_sub(col2, interval 5 day) from time01",
		},
		{
			name: "interval text in identifier",
			sql:  "select `interval(x,day)` from src as `interval(y,month)`",
			want: "select `interval(x,day)` from src as `interval(y,month)`",
		},
		{
			name: "doubled backtick in identifier",
			sql:  "select `a``interval(x,day)` from src",
			want: "select `a``interval(x,day)` from src",
		},
		{
			name: "unclosed backtick",
			sql:  "select `interval(x,day)",
			want: "select `interval(x,day)",
		},
		{
			name: "quoted interval operand",
			sql:  "select date_add(col2, interval(`a,b)`, day)) from src",
			want: "select date_add(col2, interval `a,b)` day) from src",
		},
		{
			name: "single quoted string",
			sql:  "select 'interval(1,day)' as c",
			want: "select 'interval(1,day)' as c",
		},
		{
			name: "double quoted string",
			sql:  `select "interval(1,day)" as c`,
			want: `select "interval(1,day)" as c`,
		},
		{
			name: "doubled quote in string",
			sql:  "select 'a''interval(1,day)' as c",
			want: "select 'a''interval(1,day)' as c",
		},
		{
			name: "backslash escaped quote in string",
			sql:  `select 'a\'interval(1,day)' as c`,
			want: `select 'a\'interval(1,day)' as c`,
		},
		{
			name: "unclosed quoted string",
			sql:  "select 'interval(1,day)",
			want: "select 'interval(1,day)",
		},
		{
			name: "identifier prefix",
			sql:  "select myinterval(1, day), $interval(2, day), 中文interval(3, day)",
			want: "select myinterval(1, day), $interval(2, day), 中文interval(3, day)",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want, restoreIntervalSyntaxForCTAS(test.sql))
		})
	}
}

func TestParseDuration(t *testing.T) {

	cases := []struct {
		period      uint64
		unit        string
		expected    time.Duration
		expectedErr error
	}{
		// nil input
		{expectedErr: moerr.NewInvalidArg(context.Background(), "time unit", "")},
		// 0 second
		{0, "second", 0, nil},
		// 1 second
		{1, "second", time.Second, nil},
		// 2 minute
		{2, "minute", 2 * time.Minute, nil},
		// 3 hour
		{3, "hour", 3 * time.Hour, nil},
		// 4 day
		{4, "day", 4 * 24 * time.Hour, nil},
		// 5 week
		{5, "week", 5 * 7 * 24 * time.Hour, nil},
		// 6 month
		{6, "month", 6 * 30 * 24 * time.Hour, nil},
		// invalid time unit: year
		{7, "year", 0, moerr.NewInvalidArg(context.Background(), "time unit", "year")},
	}

	for _, c := range cases {
		duration, err := parseDuration(context.Background(), c.period, c.unit)
		assert.Equal(t, c.expected, duration)
		assert.Equal(t, err, c.expectedErr)
	}
}

func Test_buildTableDefs(t *testing.T) {
	stmt := &tree.CreateTable{
		Temporary:          false,
		IsClusterTable:     false,
		IfNotExists:        false,
		Table:              tree.TableName{},
		Defs:               nil,
		Options:            nil,
		PartitionOption:    nil,
		ClusterByOption:    nil,
		Param:              nil,
		AsSource:           &tree.Select{Select: &tree.SelectClause{From: &tree.From{}}},
		IsAsSelect:         true,
		IsAsLike:           false,
		LikeTableName:      tree.TableName{},
		SubscriptionOption: nil,
	}

	ctx := &MockCompilerContext{}

	createTable := &plan.CreateTable{
		Database: "db",
		TableDef: &plan.TableDef{
			Name: "table",
		},
	}

	err := buildTableDefs(stmt, ctx, createTable, nil, false)
	assert.Error(t, err)
}

func TestBuildCreatePitr(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	// Helper to create a base stmt
	baseStmt := func() *tree.CreatePitr {
		return &tree.CreatePitr{
			IfNotExists: true,
			Name:        "pitr1",
			Level:       tree.PITRLEVELCLUSTER,
			PitrValue:   1,
			PitrUnit:    "h",
		}
	}

	t.Run("sys account can create cluster level pitr", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		stmt := baseStmt()
		plan, err := buildCreatePitr(stmt, ctx)
		assert.NoError(t, err)
		assert.NotNil(t, plan)
		require.Equal(t, ctx.GetAccountName(), "sys")
	})

	t.Run("non-sys account cannot create cluster level pitr", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "user1" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 2, nil }
		stmt := baseStmt()
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only sys tenant can create cluster level pitr")
	})

	t.Run("sys account can create account level pitr for self", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		ctx.ResolveAccountIdsFunc = func(_ []string) ([]uint32, error) { return []uint32{1}, nil }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELACCOUNT
		stmt.AccountName = "sys"
		plan, err := buildCreatePitr(stmt, ctx)
		assert.NoError(t, err)
		assert.NotNil(t, plan)
	})

	t.Run("non-sys account cannot create account level pitr for other", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "user1" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 2, nil }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELACCOUNT
		stmt.AccountName = "other"
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "only sys tenant can create tenant level pitr for other tenant")
	})

	t.Run("invalid pitr value", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		stmt := baseStmt()
		stmt.PitrValue = 0
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pitr value")
	})

	t.Run("invalid pitr unit", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		stmt := baseStmt()
		stmt.PitrUnit = "invalid"
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid pitr unit")
	})

	t.Run("reserved pitr name", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		stmt := baseStmt()
		stmt.Name = "sys_mo_catalog_pitr"
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "pitr name is reserved")
	})

	t.Run("database level pitr, database not exist", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		ctx.DatabaseExistsFunc = func(string, *Snapshot) bool { return false }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELDATABASE
		stmt.DatabaseName = "db1"
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "database db1 does not exist")
	})

	t.Run("database level pitr, database exists", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		ctx.DatabaseExistsFunc = func(string, *Snapshot) bool { return true }
		ctx.GetDatabaseIdFunc = func(string, *Snapshot) (uint64, error) { return 123, nil }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELDATABASE
		stmt.DatabaseName = "db1"
		plan, err := buildCreatePitr(stmt, ctx)
		assert.NoError(t, err)
		assert.NotNil(t, plan)
	})

	t.Run("table level pitr, table not exist", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		ctx.DatabaseExistsFunc = func(string, *Snapshot) bool { return true }
		ctx.ResolveFunc = func(string, string, *Snapshot) (*ObjectRef, *TableDef) { return nil, nil }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELTABLE
		stmt.DatabaseName = "db1"
		stmt.TableName = "tb1"
		_, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "table db1.tb1 does not exist")
	})

	t.Run("table level pitr, table exists", func(t *testing.T) {
		ctx := &MockCompilerContext{}
		ctx.GetAccountNameFunc = func() string { return "sys" }
		ctx.GetAccountIdFunc = func() (uint32, error) { return 1, nil }
		ctx.DatabaseExistsFunc = func(string, *Snapshot) bool { return true }
		ctx.ResolveFunc = func(string, string, *Snapshot) (*ObjectRef, *TableDef) { return &ObjectRef{}, &TableDef{TblId: 456} }
		stmt := baseStmt()
		stmt.Level = tree.PITRLEVELTABLE
		stmt.DatabaseName = "db1"
		stmt.TableName = "tb1"
		plan, err := buildCreatePitr(stmt, ctx)
		assert.Error(t, err)
		assert.Nil(t, plan)
	})
}

func TestBuildPartitionResizeSQL(t *testing.T) {
	const add = "add partition partitions "
	const coalesce = "coalesce partition "
	for _, tc := range []struct {
		name, action, method string
		delta, count         uint64
		errno                uint16
	}{
		{"hash", add, "hash (a) partitions 4", 2, 6, 0},
		{"implicit default", add, "hash (a)", 2, 3, 0},
		{"explicit hash list", add, "hash (a) (partition custom, partition p0)", 2, 4, 0},
		{"explicit key list", add, "key (a) (partition alpha, partition beta)", 2, 4, 0},
		{"explicit hash list collision", add, "hash (a) (partition custom, partition p2)", 2, 0, moerr.ER_SAME_NAME_PARTITION},
		{"explicit key list case-insensitive collision", add, "key (a) (partition custom, partition P3)", 2, 0, moerr.ER_SAME_NAME_PARTITION},
		{"key", add, "key (a) partitions 2", 1, 3, 0},
		{"linear hash", add, "linear hash (a) partitions 3", 2, 5, 0},
		{"linear key", add, "linear key (a) partitions 3", 2, 5, 0},
		{"zero", add, "hash (a) partitions 4", 0, 0, moerr.ER_ADD_PARTITION_NO_NEW_PARTITION},
		{"overflow", add, "hash (a) partitions 4", ^uint64(0), 0, moerr.ER_TOO_MANY_PARTITIONS_ERROR},
		{"limit", add, "hash (a) partitions 4", 8189, 0, moerr.ER_TOO_MANY_PARTITIONS_ERROR},
		{"range", add, "range (a) (partition p0 values less than (10))", 2, 0, moerr.ER_PARTITIONS_MUST_BE_DEFINED_ERROR},
		{"list", add, "list (a) (partition p0 values in (1))", 2, 0, moerr.ER_PARTITIONS_MUST_BE_DEFINED_ERROR},
		{"unpartitioned", add, "", 2, 0, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
		{"exact limit", add, "hash (a) partitions 4", 8188, 8192, 0},
		{"coalesce hash", coalesce, "hash (a) partitions 6", 2, 4, 0},
		{"coalesce key", coalesce, "key (a) partitions 2", 1, 1, 0},
		{"coalesce linear key", coalesce, "linear key (a) partitions 4", 2, 2, 0},
		{"coalesce linear hash", coalesce, "linear hash (a) partitions 4", 1, 3, 0},
		{"coalesce explicit", coalesce, "hash (a) (partition custom, partition p0)", 1, 1, 0},
		{"coalesce zero", coalesce, "hash (a) partitions 4", 0, 0, moerr.ER_COALESCE_PARTITION_NO_PARTITION},
		{"coalesce all", coalesce, "key (a) partitions 4", 4, 0, moerr.ER_DROP_LAST_PARTITION},
		{"coalesce overflow", coalesce, "hash (a) partitions 2", ^uint64(0), 0, moerr.ER_DROP_LAST_PARTITION},
		{"coalesce range", coalesce, "range (a) (partition p0 values less than (10))", 1, 0, moerr.ER_COALESCE_ONLY_ON_HASH_PARTITION},
		{"coalesce list", coalesce, "list (a) (partition p0 values in (1))", 1, 0, moerr.ER_COALESCE_ONLY_ON_HASH_PARTITION},
		{"coalesce unpartitioned", coalesce, "", 1, 0, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create := "create table t1 (a int)"
			if tc.method != "" {
				create += " partition by " + tc.method
			}
			ctx := NewMockCompilerContext(false)
			ctx.objects["t1"] = &plan.ObjectRef{ObjName: "t1"}
			ctx.tables["t1"] = &plan.TableDef{Name: "t1", Createsql: create}
			sql := "alter table t1 " + tc.action + strconv.FormatUint(tc.delta, 10)
			alter, err := parsers.ParseOne(t.Context(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
			defer alter.Free()
			built, err := BuildPlan(ctx, alter, false)
			if tc.errno != 0 {
				var sqlErr *moerr.Error
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, tc.errno, sqlErr.MySQLCode())
				require.Equal(t, "HY000", sqlErr.SqlState())
				return
			}
			require.NoError(t, err)
			qry := built.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterPartitionType_RedefinePartitionTables, qry.AlterPartition.AlterType)
			repartition, err := parsers.ParseOne(t.Context(), dialect.MYSQL, qry.RawSQL, 1)
			require.NoError(t, err)
			defer repartition.Free()
			opt := repartition.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionRedefinePartitionClause)
			require.Equal(t, tc.count, opt.PartitionOption.PartBy.Num)
			require.Contains(t, tree.String(opt, dialect.MYSQL), strings.Split(tc.method, " (")[0])
			if strings.Contains(tc.method, "(partition ") {
				require.Len(t, opt.PartitionOption.Partitions, int(tc.count))
				require.Contains(t, tc.method, "(partition "+string(opt.PartitionOption.Partitions[0].Name)+",")
			}
		})
	}
}

func TestAlterPartitionTargets(t *testing.T) {
	for _, tc := range []struct {
		method, action string
		names          []string
		errno          uint16
	}{
		{"", "truncate partition p0", nil, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
		{"", "truncate partition all", nil, moerr.ER_PARTITION_MGMT_ON_NONPARTITIONED},
		{"hash(a) partitions 2", "add partition (partition east,partition west)", []string{"p0", "p1", "east", "west"}, 0},
		{"key(a) (partition east,partition west)", "add partition partitions 1", []string{"east", "west", "p2"}, 0},
		{"linear key(a) (partition east,partition west)", "coalesce partition 1", []string{"east"}, 0},
		{"hash(a) partitions 2", "add partition (partition P1)", nil, moerr.ER_SAME_NAME_PARTITION},
		{"key(a) partitions 2", "add partition (partition east, partition EAST)", nil, moerr.ER_SAME_NAME_PARTITION},
		{"hash(a) partitions 2", "add partition (partition x values in (1))", nil, moerr.ER_PARTITION_WRONG_VALUES_ERROR},
		{"list(a) (partition p0 values in (1))", "add partition (partition x)", nil, moerr.ER_PARTITION_REQUIRES_VALUES_ERROR},
		{"range(a) (partition p0 values less than (1))", "add partition (partition x values in(3))", nil, moerr.ER_PARTITION_WRONG_VALUES_ERROR},
	} {
		t.Run(tc.method+" "+tc.action, func(t *testing.T) {
			ctx := NewMockCompilerContext(false)
			create := "create table t1(a int)"
			if tc.method != "" {
				create += " partition by " + tc.method
			}
			ctx.objects["t1"] = &plan.ObjectRef{ObjName: "t1"}
			ctx.tables["t1"] = &plan.TableDef{Name: "t1", Createsql: create, Cols: []*plan.ColDef{{Name: "a", Typ: plan.Type{Id: int32(types.T_int32)}}}}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "alter table t1 "+tc.action, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(ctx, stmt, false)
			if tc.errno != 0 {
				var sqlErr *moerr.Error
				require.ErrorAs(t, err, &sqlErr)
				require.Equal(t, tc.errno, sqlErr.MySQLCode())
				require.Equal(t, "HY000", sqlErr.SqlState())
				return
			}
			require.NoError(t, err)
			qry := built.GetDdl().GetAlterTable()
			require.Equal(t, plan.AlterPartitionType_RedefinePartitionTables, qry.AlterPartition.AlterType)
			replay, err := parsers.ParseOne(t.Context(), dialect.MYSQL, qry.RawSQL, 1)
			require.NoError(t, err)
			defer replay.Free()
			layout := replay.(*tree.AlterTable).PartitionOption.(*tree.AlterPartitionRedefinePartitionClause).PartitionOption
			require.Equal(t, uint64(len(tc.names)), layout.PartBy.Num)
			require.Len(t, layout.Partitions, len(tc.names))
			for i, name := range tc.names {
				require.Equal(t, name, string(layout.Partitions[i].Name))
			}
		})
	}
}

func constructAddedPartitionDefs(ctx CompilerContext, def *plan.TableDef, add *tree.AlterPartitionAddPartitionClause) ([]*plan.PartitionDef, error) {
	alter := &plan.AlterTable{TableDef: def, AlterPartition: &plan.AlterPartitionOption{}}
	err := planAddOrResizePartitions(ctx, alter, &tree.TableName{}, add)
	return alter.AlterPartition.PartitionDefs, err
}

func TestConstructAddedPartitionDefsErrors(t *testing.T) {
	ctx := NewEmptyCompilerContext()
	ctx.SetContext(context.Background())

	makeTableDef := func() *plan.TableDef {
		return &plan.TableDef{
			Name: "t1",
			Cols: []*plan.ColDef{
				{
					Name: "a",
					Typ:  plan.Type{Id: int32(types.T_int32)},
					Default: &plan.Default{
						NullAbility: true,
					},
				},
			},
		}
	}

	newClause := func(parts ...*tree.Partition) *tree.AlterPartitionAddPartitionClause {
		return tree.NewAlterPartitionAddPartitionClause(tree.AlterPartitionAddPartition, parts)
	}

	t.Run("parse error on invalid createsql", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = "$$$"
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause())
		assert.Error(t, err)
	})

	t.Run("not a create table in createsql", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = "create view v as select 1"
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause())
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid partition table CREATE metadata")
	})

	t.Run("table without partition option", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = "create table t1 (a int)"
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause())
		assert.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrPartitionMgmtOnNonpartitioned))
	})

	t.Run("HASH: missing new partitions", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = "create table t1 (a int) partition by hash(a) partitions 2"
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause())
		assert.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrAddPartitionNoNewPartition))
	})

	// RANGE cases (create table has existing one partition p0 < 10)
	rangeCreate := "create table t1 (a int) partition by range (a) (partition p0 values less than (10))"

	t.Run("RANGE: more than one value in values less than", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = rangeCreate
		v1 := tree.NewNumVal[int64](20, "20", false, tree.P_int64)
		v2 := tree.NewNumVal[int64](30, "30", false, tree.P_int64)
		p1 := &tree.Partition{Name: tree.Identifier("p1"), Values: tree.NewValuesLessThan(tree.Exprs{v1, v2})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(p1))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "RANGE PARTITIONING can only have one parameter")
	})

	t.Run("RANGE: MAXVALUE must be last", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = rangeCreate
		max := tree.NewMaxValue()
		pMax := &tree.Partition{Name: tree.Identifier("pmax"), Values: tree.NewValuesLessThan(tree.Exprs{max})}
		p2 := &tree.Partition{Name: tree.Identifier("p2"), Values: tree.NewValuesLessThan(tree.Exprs{tree.NewNumVal[int64](20, "20", false, tree.P_int64)})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(pMax, p2))
		assert.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrPartitionMaxvalue))
	})

	t.Run("RANGE: values less than must be strictly increasing", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = rangeCreate
		p1 := &tree.Partition{Name: tree.Identifier("p1"), Values: tree.NewValuesLessThan(tree.Exprs{tree.NewNumVal[int64](5, "5", false, tree.P_int64)})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(p1))
		assert.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrRangeNotIncreasing))
	})

	t.Run("RANGE: duplicate names must not create a second physical table", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = rangeCreate
		part := func(name string, val int64) *tree.Partition {
			value := tree.NewNumVal[int64](val, strconv.FormatInt(val, 10), false, tree.P_int64)
			return &tree.Partition{Name: tree.Identifier(name), Values: tree.NewValuesLessThan(tree.Exprs{value})}
		}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(part("P0", 20)))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrSameNamePartition))
		_, err = constructAddedPartitionDefs(ctx, tdef, newClause(part("p1", 20), part("P1", 30)))
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrSameNamePartition))
	})

	// LIST cases
	listCreate := "create table t1 (a int) partition by list (a) (partition p0 values in (1))"

	t.Run("LIST: empty values", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = listCreate
		p1 := &tree.Partition{Name: tree.Identifier("p1"), Values: tree.NewValuesIn(tree.Exprs{})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(p1))
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "LIST PARTITIONING must have at least one value")
	})

	t.Run("LIST: duplicate within same partition", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = listCreate
		v := tree.NewNumVal[int64](2, "2", false, tree.P_int64)
		p1 := &tree.Partition{Name: tree.Identifier("p1"), Values: tree.NewValuesIn(tree.Exprs{v, v})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(p1))
		assert.Error(t, err)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrMultipleDefConstInListPart))
	})

	t.Run("LIST: duplicate across partitions", func(t *testing.T) {
		tdef := makeTableDef()
		tdef.Createsql = listCreate
		v := tree.NewNumVal[int64](1, "1", false, tree.P_int64)
		p1 := &tree.Partition{Name: tree.Identifier("p1"), Values: tree.NewValuesIn(tree.Exprs{v})}
		_, err := constructAddedPartitionDefs(ctx, tdef, newClause(p1))
		assert.Error(t, err)
		assert.True(t, moerr.IsMoErrCode(err, moerr.ErrMultipleDefConstInListPart))
	})
}

func TestPartitionCreateSQLIsModeIndependentForAddPartition(t *testing.T) {
	ctx := &sqlModeMockCompilerContext{
		MockCompilerContext: NewMockCompilerContext(false),
		sqlMode:             "ANSI_QUOTES,NO_BACKSLASH_ESCAPES",
	}
	const createSQL = `create table "partition_mode" ("category" varchar(20)) partition by list columns ("category") (partition "select" values in ('A\\B')) cluster by ("category")`
	stmt, err := parsers.ParseOneWithSQLMode(context.Background(), dialect.MYSQL, createSQL, 1, ctx.sqlMode)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	createTablePlan := p.GetDdl().GetCreateTable()
	tableDef := createTablePlan.GetTableDef()
	require.NotNil(t, tableDef)
	for _, def := range tableDef.Defs {
		for _, property := range def.GetProperties().GetProperties() {
			if property.Key == catalog.SystemRelAttr_CreateSQL {
				tableDef.Createsql = property.Value
			}
		}
	}
	require.Contains(t, tableDef.Createsql, "`partition_mode`")
	require.Contains(t, tableDef.Createsql, "`category`")
	require.Contains(t, tableDef.Createsql, "partition `select`")
	require.Contains(t, tableDef.Createsql, "cluster by (`category`)")
	require.Contains(t, tableDef.Createsql, `'A\\\\B'`)
	require.NotContains(t, tableDef.Createsql, `"`)
	require.Equal(t, tableDef.Createsql, createTablePlan.RawSQL)

	newValue := tree.NewNumVal("C\\D", "C\\D", false, tree.P_char)
	clause := tree.NewAlterPartitionAddPartitionClause(
		tree.AlterPartitionAddPartition,
		[]*tree.Partition{{
			Name:   tree.Identifier("p1"),
			Values: tree.NewValuesIn(tree.Exprs{newValue}),
		}},
	)
	defer clause.Free()

	defs, err := constructAddedPartitionDefs(ctx, tableDef, clause)
	require.NoError(t, err)
	require.Len(t, defs, 1)
}

func reconstructColumnDefaults(t *testing.T, mock *MockOptimizer, source *TableDef, clause string) []*ColDef {
	t.Helper()
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}

	var rebuilt *Plan
	var err error
	if clause == "like" {
		rebuilt, err = buildSingleStmt(mock, t, "create table copy_t like "+source.Name)
	} else {
		p, e := buildSingleStmt(mock, t, "alter table "+source.Name+" algorithm=copy, "+clause)
		require.NoError(t, e)
		alter := p.GetDdl().GetAlterTable()
		stmt, e := parsers.ParseOne(t.Context(), dialect.MYSQL, alter.CreateTmpTableSql, 1)
		require.NoError(t, e)
		defer stmt.Free()
		create := stmt.(*tree.CreateTable)
		create.InheritedDefaults = tree.InheritedDefaults(alter.CopyTableDef)
		rebuilt, err = BuildPlan(mock.CurrentContext(), create, false)
	}
	require.NoError(t, err)
	return rebuilt.GetDdl().GetCreateTable().TableDef.Cols
}

func TestAlterCopyRemovesNullDefaultOnPromotion(t *testing.T) {
	for _, clause := range []string{"add primary key(i)", "add primary key(i, k)", "modify column i int not null"} {
		t.Run(clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			const folded = "C7C594CA6690A3FD6861111945A9C1F5"
			source, err := buildTestCreateTableStmt(mock,
				"create table old_defaults(i int default null, k varchar(32) default '"+folded+"', j int default null)")
			require.NoError(t, err)
			FindColumn(source.Cols, "k").Default.OriginString = "(hex(aes_encrypt('x', 'k')))"
			cols := reconstructColumnDefaults(t, mock, source, clause)

			i := FindColumn(cols, "i")
			require.NotNil(t, i.Default)
			require.False(t, i.Default.NullAbility)
			require.Nil(t, i.Default.Expr)
			require.Empty(t, i.Default.OriginString)
			_, err = getDefaultExpr(t.Context(), i)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidInput), "%v", err)

			// A non-null default stays valid even on another key component.
			k, err := getDefaultExpr(t.Context(), FindColumn(cols, "k"))
			require.NoError(t, err)
			require.Equal(t, folded, k.GetLit().GetSval())
			j := FindColumn(cols, "j")
			require.True(t, j.Default.NullAbility)
			require.True(t, j.Default.Expr.GetLit().GetIsnull())
		})
	}
}

func TestAlterCopySetDefaultOnAutoIncrement(t *testing.T) {
	const folded = "C7C594CA6690A3FD6861111945A9C1F5"
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock,
		"create table dept(deptno int unsigned auto_increment primary key, dname varchar(32) default '"+folded+"')")
	require.NoError(t, err)
	FindColumn(source.Cols, "dname").Default.OriginString = "(hex(aes_encrypt('x', 'k')))"
	cols := reconstructColumnDefaults(t, mock, source, "alter column deptno set default 10")
	key := FindColumn(cols, "deptno")
	require.True(t, key.Primary)
	require.True(t, key.Typ.AutoIncr)
	require.False(t, key.Default.NullAbility)
	require.Nil(t, key.Default.Expr)
	require.Empty(t, key.Default.OriginString)
	require.Equal(t, folded, FindColumn(cols, "dname").Default.Expr.GetLit().GetSval())
}

func TestReconstructionKeepsBoundColumnDefault(t *testing.T) {
	const folded = "C7C594CA6690A3FD6861111945A9C1F5"
	const origin = "(hex(aes_encrypt('x', 'k')))"
	for _, tc := range []struct {
		clause, name string
		want         any
	}{
		{"add column c int", "b", folded},
		{"rename column b to renamed", "renamed", folded},
		{"alter column b set default 'new'", "b", "new"},
		{"alter column b set default " + origin, "b", origin},
		{"alter column b drop default", "b", nil},
		{"modify column b int default 17", "b", int32(17)},
		{"drop column b, add column b varchar(32) default 'other'", "b", "other"},
		{"like", "b", folded},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "create table old_defaults(a int primary key, b varchar(32) default '"+folded+"')")
			require.NoError(t, err)
			// A released definition has a folded value and the original SQL.
			col := FindColumn(source.Cols, "b")
			col.Default.OriginString = origin
			cols := reconstructColumnDefaults(t, mock, source, tc.clause)
			got := FindColumn(cols, tc.name)
			require.NotNil(t, got)
			// Read the reconstructed definition through the INSERT default path.
			value, err := getDefaultExpr(t.Context(), got)
			require.NoError(t, err)
			switch want := tc.want.(type) {
			case nil:
				require.True(t, value.GetLit().GetIsnull())
			case int32:
				require.Equal(t, int32(types.T_int32), got.Typ.Id)
				require.Equal(t, want, value.GetLit().GetI32Val())
			case string:
				if want == origin {
					require.NotNil(t, value.GetF(), "explicit SET DEFAULT binds even identical SQL anew")
				} else {
					require.Equal(t, want, value.GetLit().GetSval())
				}
				if want == folded {
					require.Equal(t, origin, got.Default.OriginString)
					require.NotSame(t, col.Default.Expr, got.Default.Expr)
				}
			}
		})
	}
}

func TestTemporalCTASColumnMetadata(t *testing.T) {
	mock := NewMockOptimizer(false)
	now, err := buildSingleStmt(mock, t, "create table clock_ctas as select now(3) x")
	require.NoError(t, err)
	table := now.GetDdl().GetCreateTable().TableDef
	x := FindColumn(table.Cols, "x")
	require.Equal(t, int32(types.T_timestamp), x.Typ.Id)
	require.Equal(t, int32(3), x.Typ.Width)
	require.Equal(t, int32(3), x.Typ.Scale)
	show, stmt, err := ConstructCreateTableSQL(mock.CurrentContext(), table, nil, false, nil)
	require.NoError(t, err)
	defer stmt.Free()
	require.Contains(t, show, "timestamp(3)")

	clockSource, err := buildTestCreateTableStmt(mock, "create table src_clock(s varchar(6))")
	require.NoError(t, err)
	mock.ctxt.tables[clockSource.Name] = clockSource
	mock.ctxt.objects[clockSource.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: clockSource.Name}
	dynamic, err := buildSingleStmt(mock, t, "create table clk as select now(length(s)) as x from src_clock")
	require.NoError(t, err)
	dynamicTable := dynamic.GetDdl().GetCreateTable().TableDef
	x = FindColumn(dynamicTable.Cols, "x")
	require.Equal(t, int32(types.T_timestamp), x.Typ.Id)
	require.Equal(t, int32(6), x.Typ.Width)
	require.Equal(t, int32(6), x.Typ.Scale)
	dynamicShow, dynamicStmt, err := ConstructCreateTableSQL(mock.CurrentContext(), dynamicTable, nil, false, nil)
	require.NoError(t, err)
	defer dynamicStmt.Free()
	require.Contains(t, dynamicShow, "timestamp(6)")

	source, err := buildTestCreateTableStmt(mock, "create table tz_source (d datetime not null)")
	require.NoError(t, err)
	// Catalog resolution supplies this flag on the source column's plan type.
	FindColumn(source.Cols, "d").Typ.NotNullable = true
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	converted, err := buildSingleStmt(mock, t,
		"create table tz_ctas as select convert_tz(d, '+00:00', '+05:+30') x from tz_source")
	require.NoError(t, err)
	x = FindColumn(converted.GetDdl().GetCreateTable().TableDef.Cols, "x")
	require.Equal(t, int32(types.T_datetime), x.Typ.Id)
	require.False(t, x.Typ.NotNullable)
	require.True(t, x.Default.NullAbility)
}

func TestRebuildPreservesBoundSchemaExpressions(t *testing.T) {
	mock := NewMockOptimizer(false)
	const expression = "convert_tz(d, '+00:00', '+14:01')"
	created, err := buildSingleStmt(mock, t, "create table tz_source (d datetime(6), "+
		"g varchar(32) generated always as ("+expression+") stored, "+
		"constraint cutoff check ("+expression+" < '2025-01-01'))")
	require.NoError(t, err)
	source := created.GetDdl().GetCreateTable().TableDef
	for i, col := range source.Cols {
		col.ColId = uint64(i + 10)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}

	// The legacy overload returns VARCHAR. Mark those nodes to distinguish
	// a replay of the stored expression from a new binding of its SQL.
	for _, expr := range []*Expr{source.Checks[0].Check, FindColumn(source.Cols, "g").GeneratedCol.Expr} {
		require.NoError(t, visitPlanExprTree(expr, func(node *Expr) error {
			if node.GetF().GetFunc().GetObjName() == "convert_tz" {
				node.Typ.Id = int32(types.T_varchar)
			}
			return nil
		}))
	}
	assertBinding := func(t *testing.T, table *TableDef, generatedType types.T, refPos int32) {
		t.Helper()
		for _, tc := range []struct {
			expr *Expr
			typ  types.T
		}{
			{table.Checks[0].Check, types.T_varchar},
			{FindColumn(table.Cols, "g").GeneratedCol.Expr, generatedType},
		} {
			found := false
			require.NoError(t, visitPlanExprTree(tc.expr, func(node *Expr) error {
				if node.GetF().GetFunc().GetObjName() == "convert_tz" {
					found = true
					require.Equal(t, int32(tc.typ), node.Typ.Id)
					require.Equal(t, refPos, node.GetF().Args[0].GetCol().ColPos)
				}
				return nil
			}))
			require.True(t, found)
		}
	}

	like, err := buildSingleStmt(mock, t, "create table tz_like like tz_source")
	require.NoError(t, err)
	assertBinding(t, like.GetDdl().GetCreateTable().TableDef, types.T_varchar, 0)

	for _, tc := range []struct {
		clause        string
		generatedType types.T
		refPos        int32
	}{
		{"add x int first", types.T_varchar, 1},
		{"modify g varchar(32) generated always as (" + expression + ") stored first", types.T_datetime, 1},
		{"change g g varchar(32) generated always as (" + expression + ") stored first", types.T_datetime, 1},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			alter, err := buildSingleStmt(mock, t, "alter table tz_source algorithm=copy, "+tc.clause)
			require.NoError(t, err)
			copyDef := alter.GetDdl().GetAlterTable()
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, copyDef.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			create := stmt.(*tree.CreateTable)
			create.InheritedChecks = tree.InheritedChecks(copyDef.CopyTableDef)
			create.InheritedGenerated = tree.InheritedGenerated(copyDef.CopyTableDef)
			replayed, err := BuildPlan(mock.CurrentContext(), create, false)
			require.NoError(t, err)
			assertBinding(t, replayed.GetDdl().GetCreateTable().TableDef, tc.generatedType, tc.refPos)
		})
	}
	assertBinding(t, source, types.T_varchar, 0)
}

func TestAlterCopyCheckRejectsSameNameReplacement(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "create table check_id (id int, d int, constraint c check (d > 0))")
	require.NoError(t, err)
	source := p.GetDdl().GetCreateTable().TableDef
	for i, col := range source.Cols {
		col.ColId = uint64(i + 10)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	_, err = buildSingleStmt(mock, t, "alter table check_id algorithm=copy, drop column d, add d int")
	require.ErrorContains(t, err, "CHECK constraint 'c' depends on it")
}

func TestAlterCheckRejectsDependentRename(t *testing.T) {
	mock := NewMockOptimizer(false)
	p, err := buildSingleStmt(mock, t, "create table c(id int primary key, d int, constraint ck check(d > 0))")
	require.NoError(t, err)
	source := p.GetDdl().GetCreateTable().TableDef
	for i, col := range source.Cols {
		col.ColId = uint64(i + 10)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	for _, clause := range []string{
		"rename column d to x",
		"algorithm=copy, add spare int first, rename column d to x",
		"algorithm=copy, change d x bigint",
	} {
		_, err := buildSingleStmt(mock, t, "alter table c "+clause)
		require.ErrorContains(t, err, "CHECK constraint 'ck' depends on it")
	}

	// Simulate a catalog written before the rename guard. Rebinding the stale
	// origin would turn x=-1,d=1 into a valid row unless checked by column ID.
	renamed := FindColumn(source.Cols, "d")
	renamed.Name, renamed.OriginName = "x", "x"
	_, err = buildSingleStmt(mock, t, "alter table c algorithm=copy, add d int, modify x bigint")
	require.ErrorContains(t, err, "CHECK constraint 'ck' changed column dependencies")
}

func TestAlterCopyBindsGeneratedAgainstFinalSchema(t *testing.T) {
	mock := NewMockOptimizer(false)
	const expr = "convert_tz(d,'+00:00','+00:00')"
	const generated = " varchar(32) generated always as (" + expr + ") stored"
	source, err := buildTestCreateTableStmt(mock, "create table a(id int primary key, d datetime(0), g"+generated+")")
	require.NoError(t, err)
	for i, col := range source.Cols {
		col.ColId = uint64(i + 10)
	}
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	for _, tc := range []struct{ clause, name string }{
		{"modify g" + generated + ", change d d datetime(6)", "g"},
		{"change g g" + generated + ", change d d datetime(6)", "g"},
		{"add h" + generated + ", change d d datetime(6)", "h"},
		{"add h" + generated + ", change d d datetime(6), modify h" + generated, "h"},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			alter, err := buildSingleStmt(mock, t, "alter table a algorithm=copy, "+tc.clause)
			require.NoError(t, err)
			def := alter.GetDdl().GetAlterTable().CopyTableDef
			gen := FindColumn(def.Cols, tc.name).GeneratedCol
			convert := gen.Expr.GetF().Args[0]
			require.Equal(t, "convert_tz", convert.GetF().Func.ObjName)
			require.Equal(t, int32(6), convert.Typ.Scale)
			require.Equal(t, int32(6), convert.GetF().Args[0].Typ.Scale)
		})
	}
	_, err = buildSingleStmt(mock, t, "alter table a algorithm=copy, add h int as (id) stored, modify id int auto_increment")
	require.ErrorContains(t, err, "cannot refer to auto-increment column")
	_, err = buildSingleStmt(mock, t, "alter table a algorithm=copy, add h int as (i) stored, add i int as (h) stored")
	require.ErrorContains(t, err, "circular dependency")
}

func TestReconstructedSchemaPreservesLegacyStrToDate(t *testing.T) {
	mock := NewMockOptimizer(false)
	parse := func(t *testing.T, sql string) *tree.CreateTable {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), sql, 1)
		require.NoError(t, err)
		t.Cleanup(stmt.Free)
		return stmt.(*tree.CreateTable)
	}
	build := func(t *testing.T, stmt *tree.CreateTable) *plan.TableDef {
		t.Helper()
		p, err := BuildPlan(&mock.ctxt, stmt, false)
		require.NoError(t, err)
		return p.GetDdl().GetCreateTable().GetTableDef()
	}
	const expr = "STR_TO_DATE(Raw, '%Y-%m-%d %j')"
	const ddl = "CREATE TABLE date_fixture (id INT PRIMARY KEY, Raw VARCHAR(64) COLLATE utf8mb4_bin, " +
		"g DATE AS (" + expr + ") STORED, " +
		"CONSTRAINT `a'b` CHECK (" + expr + " = '2024-02-20'), " +
		"CONSTRAINT `Named's ``check` CHECK (" + expr + " IS NOT NULL), CHECK (" + expr + " IS NOT NULL))"
	source := build(t, parse(t, ddl))
	dateCall := func(t *testing.T, expr *plan.Expr, ordinal int32) *plan.Function {
		t.Helper()
		var result *plan.Function
		require.NoError(t, visitPlanExprTree(expr, func(node *plan.Expr) error {
			f := node.GetF()
			if f.GetFunc().GetObj() == function.EncodeOverloadID(function.STR_TO_DATE, 1) {
				require.Nil(t, result)
				require.Len(t, f.Args, 3)
				require.Equal(t, []int32{ordinal}, collectRefColPos(node))
				result = f
			}
			return nil
		}))
		require.NotNil(t, result)
		return result
	}
	checkMarkers := func(t *testing.T, def *plan.TableDef, generated string, ordinal int32, legacy bool) {
		t.Helper()
		require.Len(t, def.Checks, 3)
		require.Equal(t, "a'b", def.Checks[0].Name)
		require.Equal(t, "named's `check", def.Checks[1].Name)
		require.Equal(t, "__mo_chk_3", def.Checks[2].Name)
		for _, expr := range []*plan.Expr{def.Checks[0].Check, def.Checks[1].Check, def.Checks[2].Check, FindColumn(def.Cols, generated).GetGeneratedCol().GetExpr()} {
			call := dateCall(t, expr, ordinal)
			require.NotNil(t, call.Args[2].GetLit())
			require.Equal(t, legacy, call.Args[2].GetLit().GetIsnull())
		}
	}

	checkMarkers(t, source, "g", 1, false)
	for _, expr := range []*plan.Expr{source.Checks[0].Check, source.Checks[1].Check, source.Checks[2].Check, source.Cols[2].GeneratedCol.Expr} {
		// Released DATE overloads used a typed NULL result marker.
		dateCall(t, expr, 1).Args[2] = makePlan2DateConstNullExpr(types.T_date)
	}
	rendered, stmt, err := constructShowCreateTableSQL(&mock.ctxt, source, nil)
	require.NoError(t, err)
	stmt.Free()
	require.Contains(t, rendered, "CONSTRAINT `a'b`")
	truncateSQL, truncateSource, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, source)
	require.NoError(t, err)
	require.Contains(t, truncateSQL, "CONSTRAINT `a'b`")
	for _, tc := range []struct {
		name, sql string
		inherit   bool
	}{
		{"fresh SQL", rendered, false},
		{"truncate reconstruction", truncateSQL, true},
		{"case and quoting", strings.ReplaceAll(ddl, expr, "str_to_date(`raw`, '%Y-%m-%d %j')"), true},
		{"changed expression", strings.ReplaceAll(rendered, "'%Y-%m-%d %j'", "'%Y-%m-%d %j %W'"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stmt := parse(t, tc.sql)
			if tc.name != "fresh SQL" {
				stmt.InheritedChecks = tree.InheritedChecks(truncateSource)
				stmt.InheritedGenerated = tree.InheritedGenerated(truncateSource)
			}
			checkMarkers(t, build(t, stmt), "g", 1, tc.inherit)
		})
	}
	t.Run("rebind changed input types", func(t *testing.T) {
		stmt := parse(t, strings.ReplaceAll(ddl, "VARCHAR(64)", "VARCHAR(128)"))
		stmt.InheritedChecks = tree.InheritedChecks(source)
		stmt.InheritedGenerated = tree.InheritedGenerated(source)
		rebound := build(t, stmt)
		require.EqualValues(t, 128, rebound.Cols[1].Typ.Width)
		checkMarkers(t, rebound, "g", 1, true)
		for _, expr := range []*plan.Expr{rebound.Checks[0].Check, rebound.Cols[2].GeneratedCol.Expr} {
			require.EqualValues(t, 128, dateCall(t, expr, 1).Args[0].Typ.Width)
		}
	})
	t.Run("alter copy widens checked input", func(t *testing.T) {
		checked := build(t, parse(t, "CREATE TABLE checked_date (Raw VARCHAR(32), CHECK ("+expr+" = '2024-02-20'))"))
		dateCall(t, checked.Checks[0].Check, 0).Args[2] = makePlan2DateConstNullExpr(types.T_date)
		mock.ctxt.objects[checked.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: checked.Name}
		mock.ctxt.tables[checked.Name] = checked
		p, err := runOneStmt(mock, t, "ALTER TABLE checked_date MODIFY COLUMN raw VARCHAR(64), ALGORITHM=COPY")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		stmt := parse(t, alter.CreateTmpTableSql)
		stmt.InheritedChecks = tree.InheritedChecks(alter.CopyTableDef)
		rebound := build(t, stmt)
		bound := dateCall(t, rebound.Checks[0].Check, 0)
		require.True(t, bound.Args[2].GetLit().GetIsnull())
		require.EqualValues(t, 64, bound.Args[0].Typ.Width)
		require.EqualValues(t, 32, dateCall(t, checked.Checks[0].Check, 0).Args[0].Typ.Width)
	})
	t.Run("alter copy widens generated input", func(t *testing.T) {
		makeFixture := func(name string) *TableDef {
			tbl := build(t, parse(t, "CREATE TABLE "+name+" (id INT PRIMARY KEY, Raw VARCHAR(32), g DATE GENERATED ALWAYS AS ("+expr+") STORED)"))
			tbl.TblId = 819
			for i, col := range tbl.Cols {
				col.ColId = uint64(i + 1)
			}
			// Simulate a persisted v4.2.9 STR_TO_DATE binding (typed NULL marker).
			dateCall(t, tbl.Cols[2].GeneratedCol.Expr, 1).Args[2] = makePlan2DateConstNullExpr(types.T_date)
			mock.ctxt.objects[tbl.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: tbl.Name, Obj: int64(tbl.TblId)}
			mock.ctxt.tables[tbl.Name] = tbl
			return tbl
		}

		// Same-name COPY CHANGE widens VARCHAR(32) -> VARCHAR(64) without redefining g:
		// must preserve the legacy calendar binding (Args[2] == NULL) and update width to 64.
		widened := makeFixture("gen_widen")
		p, err := runOneStmt(mock, t, "ALTER TABLE gen_widen CHANGE COLUMN raw raw VARCHAR(64), ALGORITHM=COPY")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		copyCall := dateCall(t, alter.CopyTableDef.Cols[2].GeneratedCol.Expr, 1)
		require.True(t, copyCall.Args[2].GetLit().GetIsnull())
		require.EqualValues(t, 64, copyCall.Args[0].Typ.Width)
		stmt := parse(t, alter.CreateTmpTableSql)
		stmt.InheritedGenerated = tree.InheritedGenerated(alter.CopyTableDef)
		rebound := build(t, stmt)
		replayedCall := dateCall(t, rebound.Cols[2].GeneratedCol.Expr, 1)
		require.True(t, replayedCall.Args[2].GetLit().GetIsnull())
		require.EqualValues(t, 64, replayedCall.Args[0].Typ.Width)
		require.EqualValues(t, 32, dateCall(t, widened.Cols[2].GeneratedCol.Expr, 1).Args[0].Typ.Width)

		// Fresh-definition controls: explicit redefinition of g in either clause order binds fresh (Args[2] != NULL).
		for _, tc := range []struct {
			name, sql string
		}{
			{"widen then modify g", "ALTER TABLE gen_redef1 CHANGE COLUMN raw raw VARCHAR(64), MODIFY COLUMN g DATE GENERATED ALWAYS AS (" + expr + ") STORED, ALGORITHM=COPY"},
			{"modify g then widen", "ALTER TABLE gen_redef2 MODIFY COLUMN g DATE GENERATED ALWAYS AS (" + expr + ") STORED, CHANGE COLUMN raw raw VARCHAR(64), ALGORITHM=COPY"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tblName := "gen_redef1"
				if strings.Contains(tc.sql, "gen_redef2") {
					tblName = "gen_redef2"
				}
				makeFixture(tblName)
				p, err := runOneStmt(mock, t, tc.sql)
				require.NoError(t, err)
				alter := p.GetDdl().GetAlterTable()
				freshCall := dateCall(t, alter.CopyTableDef.Cols[2].GeneratedCol.Expr, 1)
				require.False(t, freshCall.Args[2].GetLit().GetIsnull())
				require.EqualValues(t, 64, freshCall.Args[0].Typ.Width)
			})
		}

		// Ordinary type promotion control (e.g. INT -> BIGINT in a + b) must still succeed.
		arith := build(t, parse(t, "CREATE TABLE gen_arith (a INT, b INT, c INT GENERATED ALWAYS AS (a + b) STORED)"))
		arith.TblId = 820
		for i, col := range arith.Cols {
			col.ColId = uint64(i + 1)
		}
		mock.ctxt.objects[arith.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: arith.Name, Obj: int64(arith.TblId)}
		mock.ctxt.tables[arith.Name] = arith
		p, err = runOneStmt(mock, t, "ALTER TABLE gen_arith CHANGE COLUMN a a BIGINT, ALGORITHM=COPY")
		require.NoError(t, err)
		require.EqualValues(t, int32(types.T_int64), p.GetDdl().GetAlterTable().CopyTableDef.Cols[0].Typ.Id)
	})

	t.Run("alter copy remaps source and renamed generated column", func(t *testing.T) {
		source.TblId = 817
		for i, col := range source.Cols {
			col.ColId = uint64(i + 1)
		}
		mock.ctxt.objects["date_fixture"] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}
		mock.ctxt.tables["date_fixture"] = source
		p, err := runOneStmt(mock, t, "ALTER TABLE date_fixture ADD COLUMN padding INT FIRST, RENAME COLUMN g TO renamed, ALGORITHM=COPY")
		require.NoError(t, err)
		alter := p.GetDdl().GetAlterTable()
		stmt := parse(t, alter.CreateTmpTableSql)
		stmt.InheritedChecks = tree.InheritedChecks(alter.CopyTableDef)
		stmt.InheritedGenerated = tree.InheritedGenerated(alter.CopyTableDef)
		checkMarkers(t, build(t, stmt), "renamed", 2, true)
		checkMarkers(t, source, "g", 1, true)
	})
}

func TestAlterCopyGeneratedIdentifierAndLiteral(t *testing.T) {
	for _, tc := range []struct {
		name, clause, target    string
		legacyOrigin, columnRef bool
	}{
		{"modify", "MODIFY COLUMN g INT AS (1) STORED", "g", false, false},
		{"modify legacy", "MODIFY COLUMN g INT AS (1) STORED", "g", true, false},
		{"change legacy", "CHANGE COLUMN g h INT AS (1) STORED", "h", true, false},
		{"rename legacy", "RENAME COLUMN g TO h", "h", true, true},
		{"move redefined", "CHANGE COLUMN g h INT AS (`1`) STORED FIRST", "h", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "CREATE TABLE numeric_ref (g0 INT, g INT AS (`1`) STORED, `1` INT)")
			require.NoError(t, err)
			gen := FindColumn(source.Cols, "g").GeneratedCol
			require.Equal(t, "`1`", gen.OriginString)
			require.Equal(t, []int32{2}, collectRefColPos(gen.Expr))
			if tc.legacyOrigin {
				gen.OriginString = "1"
			}
			source.TblId = 817
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}
			mock.ctxt.tables[source.Name] = source

			p, err := runOneStmt(mock, t, "ALTER TABLE numeric_ref "+tc.clause+", ALGORITHM=COPY")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			parsed, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer parsed.Free()
			stmt := parsed.(*tree.CreateTable)
			stmt.InheritedGenerated = tree.InheritedGeneratedForReplay(alter.CopyTableDef)
			replayed, err := BuildPlan(&mock.ctxt, stmt, false)
			require.NoError(t, err)
			dst := replayed.GetDdl().GetCreateTable().TableDef
			bound := FindColumn(dst.Cols, tc.target).GeneratedCol.Expr
			if tc.columnRef {
				require.Equal(t, []int32{2}, collectRefColPos(bound))
				require.Equal(t, "1", dst.Cols[2].Name)
			} else {
				require.Empty(t, collectRefColPos(bound))
				require.Contains(t, alter.CreateTmpTableSql, "GENERATED ALWAYS AS (1)")
				require.NotContains(t, strings.Split(alter.InsertTmpDataSql, " SELECT ")[0], "`"+tc.target+"`")
			}
		})
	}
}

func TestAlterCopyCheckRejectsReplacedColumnIdentity(t *testing.T) {
	for _, ddl := range []string{
		"RENAME COLUMN x TO y, ADD COLUMN x INT",
		"CHANGE COLUMN x y INT, ADD COLUMN x INT",
		"DROP COLUMN x, ADD COLUMN x INT",
	} {
		t.Run(ddl, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "CREATE TABLE checked_identity (x INT CHECK(x > 0), padding INT)")
			require.NoError(t, err)
			source.TblId = 818
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name, Obj: int64(source.TblId)}
			mock.ctxt.tables[source.Name] = source
			_, err = runOneStmt(mock, t, "ALTER TABLE checked_identity "+ddl+", ALGORITHM=COPY")
			require.ErrorContains(t, err, "CHECK constraint '__mo_chk_1' depends on it")
			require.Equal(t, []int32{0}, collectRefColPos(source.Checks[0].Check))
		})
	}
}

func TestAlterCheckedColumnDependencies(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "CREATE TABLE checked_column (x INT CHECK (x > 0), padding INT)")
	require.NoError(t, err)
	mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
	mock.ctxt.tables[source.Name] = source
	for _, algorithm := range []string{"INPLACE", "COPY"} {
		for _, clause := range []string{"RENAME COLUMN x TO y", "CHANGE COLUMN x y INT", "DROP COLUMN x"} {
			t.Run(algorithm+"/"+clause, func(t *testing.T) {
				_, err := runOneStmt(mock, t, "ALTER TABLE checked_column "+clause+", ALGORITHM="+algorithm)
				require.ErrorContains(t, err, "CHECK constraint '__mo_chk_1' depends on it")
			})
		}
	}
	_, err = runOneStmt(mock, t, "ALTER TABLE checked_column RENAME COLUMN padding TO spare, ALGORITHM=INPLACE")
	require.NoError(t, err)
	require.Equal(t, []int32{0}, collectRefColPos(source.Checks[0].Check))
}

func TestAlterCopyChangeColumnGeneratedDependency(t *testing.T) {
	for _, domain := range []string{"ENUM", "SET"} {
		t.Run(domain, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, "CREATE TABLE generated_domain (x "+domain+"('a','b'), g VARCHAR(8) AS (x) STORED)")
			require.NoError(t, err)
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
			mock.ctxt.tables[source.Name] = source
			for _, clause := range []string{"CHANGE COLUMN x x_renamed", "MODIFY COLUMN x"} {
				_, err = runOneStmt(mock, t, "ALTER TABLE generated_domain "+clause+" "+domain+"('b','a'), ALGORITHM=COPY")
				require.ErrorContains(t, err, "generated column 'g' depends on it")
			}
			require.Equal(t, []int32{0}, collectRefColPos(source.Cols[1].GeneratedCol.Expr))

			rebound, err := runOneStmt(mock, t, "ALTER TABLE generated_domain CHANGE COLUMN x x "+domain+"('b','a'), ALGORITHM=COPY")
			require.NoError(t, err)
			reboundAlter := rebound.GetDdl().GetAlterTable()
			require.Contains(t, reboundAlter.CreateTmpTableSql, "('b','a')")
			var colRefs int
			require.NoError(t, visitPlanExprTree(reboundAlter.CopyTableDef.Cols[1].GeneratedCol.Expr, func(expr *plan.Expr) error {
				if expr.GetCol() != nil {
					colRefs++
					require.Equal(t, reboundAlter.CopyTableDef.Cols[0].Typ.Enumvalues, expr.Typ.Enumvalues)
				}
				return nil
			}))
			require.Equal(t, 1, colRefs)
			require.NotContains(t, reboundAlter.InsertTmpDataSql, "`g`")

			plain, err := buildTestCreateTableStmt(mock, "CREATE TABLE plain_domain (x "+domain+"('a','b'))")
			require.NoError(t, err)
			mock.ctxt.objects[plain.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: plain.Name}
			mock.ctxt.tables[plain.Name] = plain
			p, err := runOneStmt(mock, t, "ALTER TABLE plain_domain CHANGE COLUMN x x "+domain+"('b','a'), ALGORITHM=COPY")
			require.NoError(t, err)
			alter := p.GetDdl().GetAlterTable()
			replay, err := mysql.ParseOne(t.Context(), alter.CreateTmpTableSql, 1)
			require.NoError(t, err)
			defer replay.Free()
			stmt := replay.(*tree.CreateTable)
			stmt.InheritedEnumSetTypes = tree.InheritedEnumSetTypes(alter.CopyTableDef)
			p, err = BuildPlan(&mock.ctxt, stmt, false)
			require.NoError(t, err)
			got := p.GetDdl().GetCreateTable().GetTableDef().Cols[0].Typ
			require.Equal(t, alter.CopyTableDef.Cols[0].Typ.Enumvalues, got.Enumvalues)
			require.NotEqual(t, plain.Cols[0].Typ.Enumvalues, got.Enumvalues)
			require.Contains(t, alter.CreateTmpTableSql, "('b','a')")
		})
	}
}

func TestRecoverLegacyChecksIgnoresForeignKeysAndUnrelatedColumns(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "create table fk_foreign_key_checks4.child (b int, other int, " +
		"constraint fk_check foreign key (b) references fk_foreign_key_checks4.parent (a))"
	source := &plan.TableDef{
		Name:      "child",
		Createsql: ddl,
		Cols:      []*plan.ColDef{{Name: "bcopy"}, {Name: "other", Typ: plan.Type{Id: int32(types.T_int32)}}},
	}
	for _, sql := range []string{ddl, "create table child clone /* CHECK (b > 0) */"} {
		source.Createsql = sql
		require.NoError(t, recoverLegacyChecks(mock.CurrentContext(), source))
		require.Empty(t, source.Checks)
	}

	source.Createsql = "create table child (b int, other int check (other > 0))"
	require.NoError(t, recoverLegacyChecks(mock.CurrentContext(), source))
	require.Len(t, source.Checks, 1)
	source.Checks = nil
	source.Createsql = "create table child (b int check (b > 0), other int)"
	require.ErrorContains(t, recoverLegacyChecks(mock.CurrentContext(), source), "legacy CHECK column 'b' does not exist")
}

func TestCheckNoNeedCastTemporalScalePrecision(t *testing.T) {
	tsExact, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05", 6)
	require.NoError(t, err)
	tsFrac, err := types.ParseTimestamp(time.UTC, "2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	ts6 := types.T_timestamp.ToTypeWithScale(6)
	ts0 := types.T_timestamp.ToTypeWithScale(0)
	ts3 := types.T_timestamp.ToTypeWithScale(3)
	require.True(t, checkNoNeedCast(ts6, ts0, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timestampval{Timestampval: int64(tsExact)}}}}))
	require.False(t, checkNoNeedCast(ts6, ts0, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timestampval{Timestampval: int64(tsFrac)}}}}))
	require.True(t, checkNoNeedCast(ts0, ts3, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Timestampval{Timestampval: int64(tsExact)}}}}))

	dtExact, err := types.ParseDatetime("2024-01-02 03:04:05", 6)
	require.NoError(t, err)
	dtFrac, err := types.ParseDatetime("2024-01-02 03:04:05.123456", 6)
	require.NoError(t, err)
	dt6 := types.T_datetime.ToTypeWithScale(6)
	dt0 := types.T_datetime.ToTypeWithScale(0)
	dt3 := types.T_datetime.ToTypeWithScale(3)
	require.True(t, checkNoNeedCast(dt6, dt0, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: int64(dtExact)}}}}))
	require.False(t, checkNoNeedCast(dt6, dt0, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: int64(dtFrac)}}}}))
	require.True(t, checkNoNeedCast(dt0, dt3, &plan.Expr{Expr: &plan.Expr_Lit{Lit: &plan.Literal{Value: &plan.Literal_Datetimeval{Datetimeval: int64(dtExact)}}}}))
}

func TestCompoundPartitionDMLProjection(t *testing.T) {
	for _, method := range []string{"hash", "linear hash"} {
		t.Run(method, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			build := func(sql string) *plan.Plan {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				built, err := BuildPlan(mock.CurrentContext(), stmt, false)
				require.NoError(t, err, sql)
				return built
			}
			def := build("create table route_t(x int,y int,a bigint,z int,b bigint) partition by " + method + "(abs(a)+abs(b)) partitions 3").GetDdl().GetCreateTable().TableDef
			require.Equal(t, []int32{2, 4}, partitionColumns(def))
			def.TblId = 34361
			def.TableType = catalog.SystemOrdinaryRel
			def.Cols = append(def.Cols, &plan.ColDef{Name: catalog.Row_ID, OriginName: catalog.Row_ID, Hidden: true, Typ: plan.Type{Id: int32(types.T_Rowid)}, Default: &plan.Default{}})
			def.Name2ColIndex = make(map[string]int32)
			for i, c := range def.Cols {
				c.ColId = uint64(i)
				def.Name2ColIndex[c.Name] = int32(i)
			}
			mock.ctxt.tables[def.Name] = def
			mock.ctxt.objects[def.Name] = &plan.ObjectRef{Obj: int64(def.TblId), SchemaName: "tpch", ObjName: def.Name}
			mock.ctxt.id2name[def.TblId] = def.Name
			check := func(sql string, locking bool) *plan.UpdateCtx {
				t.Helper()
				var dml *plan.UpdateCtx
				var locked bool
				for _, node := range build(sql).GetQuery().Nodes {
					for _, lock := range node.LockTargets {
						if lock.TableId == def.TblId {
							locked = true
							require.False(t, lock.HasPartitionCol, sql)
						}
					}
					if node.NodeType == plan.Node_MULTI_UPDATE {
						dml = node.UpdateCtxList[0]
					}
				}
				if locking {
					require.True(t, locked, sql)
				}
				return dml
			}
			require.Nil(t, check("select x from route_t where a=7 for update", true))
			del := check("delete from route_t where a=7", true)
			require.NotNil(t, del)
			require.Len(t, del.PartitionCols, 2)
			require.Equal(t, int32(0), del.PartitionCols[0].ColPos)
			require.Equal(t, int32(1), del.PartitionCols[1].ColPos)
			insertPlan := build("insert into route_t(b,a) values(4,7)").GetQuery()
			var insertNode *plan.Node
			var insertCtx *plan.UpdateCtx
			for _, node := range insertPlan.Nodes {
				if node.NodeType == plan.Node_INSERT {
					insertNode = node
				}
				if node.NodeType == plan.Node_MULTI_UPDATE && len(node.UpdateCtxList) > 0 {
					insertCtx = node.UpdateCtxList[0]
				}
			}
			if insertNode != nil {
				require.NotNil(t, insertNode.InsertCtx)
				require.Greater(t, len(insertNode.ProjectList), 4)
			} else {
				require.NotNil(t, insertCtx)
				require.Greater(t, len(insertCtx.InsertCols), 4)
			}
			update := check("update route_t set x=3 where a=7", false)
			require.NotNil(t, update)
			require.Empty(t, update.PartitionCols)
			require.Greater(t, len(update.InsertCols), 4)
			require.NotEqual(t, update.InsertCols[2], update.InsertCols[4])
			move := check("update route_t set b=b+1 where a=7", true)
			require.NotNil(t, move)
			require.Len(t, move.PartitionCols, 2)
			require.Equal(t, move.InsertCols[2].ColPos, move.PartitionCols[0].ColPos)
			require.NotEqual(t, move.InsertCols[4].ColPos, move.PartitionCols[1].ColPos)
		})
	}
}

func TestSessionDatabaseNullability(t *testing.T) {
	for _, database := range []string{"", "tpch"} {
		t.Run("database="+database, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			mock.ctxt.SetDefaultDatabase(database)
			const selectSQL = "select database() as d, schema() as s, " +
				"concat('db=', database()) as c, ifnull(database(), 'none') as i, " +
				"coalesce(schema(), 'none') as f, coalesce(schema(), null) as n"
			wantNullable := []bool{true, true, true, false, false, true}
			query, err := buildSingleStmt(mock, t, selectSQL)
			require.NoError(t, err)
			columns := GetResultColumnsFromPlan(query)
			require.Len(t, columns, len(wantNullable))
			for i, nullable := range wantNullable {
				require.Equal(t, !nullable, columns[i].Typ.NotNullable, columns[i].Name)
			}
			ctas, err := buildSingleStmt(mock, t, "create table tpch.ctas_session_database as "+selectSQL)
			require.NoError(t, err)
			columns = ctas.GetDdl().GetCreateTable().GetTableDef().GetCols()
			for i, nullable := range wantNullable {
				require.Equal(t, nullable, columns[i].GetDefault().GetNullAbility(), columns[i].Name)
			}
		})
	}
}

func TestBuildTruncateTemporaryTable(t *testing.T) {
	for _, temporary := range []bool{false, true} {
		for _, prepare := range []bool{false, true} {
			t.Run(fmt.Sprintf("temporary=%t/prepare=%t", temporary, prepare), func(t *testing.T) {
				stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "truncate table nation", 1)
				require.NoError(t, err)
				defer stmt.Free()

				ctx := NewMockCompilerContext(false)
				ctx.tables["nation"].IsTemporary = temporary

				p, err := BuildPlan(ctx, stmt, prepare)
				require.NoError(t, err)
				truncate := p.GetDdl().GetTruncateTable()
				require.Equal(t, "tpch", truncate.GetDatabase())
				require.Equal(t, "nation", truncate.GetTable())
				require.Equal(t, ctx.tables["nation"].TblId, truncate.GetTableId())
			})
		}
	}
}

func TestLowerExpressionKey(t *testing.T) {
	mock := NewMockOptimizer(false)
	runTestShouldPass(mock, t, []string{"CREATE TABLE p4_fx(id INT PRIMARY KEY,s VARCHAR(32),KEY ix_ls ((LOWER(s))))"}, false, false)
}

func TestLike0900ExplicitOperands(t *testing.T) {
	col := tree.NewUnresolvedColName("p")
	col.ExplicitCollation = "utf8mb4_0900_as_cs"
	v := tree.NewUnresolvedColName("v")
	b := &baseBinder{}
	for _, args := range [][]tree.Expr{{v, &tree.ParenExpr{Expr: col}}, {col, v}} {
		got, err := b.like0900Collation(args[0], args[1], &Expr{})
		require.NoError(t, err)
		require.Equal(t, col.ExplicitCollation, got)
	}
	defaults := enumDDLDefault{collation: "utf8mb4_0900_ai_ci"}
	require.Equal(t, "utf8mb4_0900_ai_ci", effectiveColumnCollation(nil, defaults, "v"))
	require.Equal(t, col.ExplicitCollation, effectiveColumnCollation(map[string]string{"v": col.ExplicitCollation}, defaults, "v"))
}
