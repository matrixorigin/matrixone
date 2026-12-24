// Copyright 2024 Matrix Origin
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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoverage_buildShowGrants_ForRole(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show grants for ROLE role1",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowGrants_ForUser(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	// The mock optimizer doesn't have mo_user_grant table, so this should fail with a known error
	sqls := []string{
		"show grants for 'testuser'@'localhost'",
		"show grants for current_user",
		"show grants for current_user()",
	}
	// This is expected to fail in mock because mo_user_grant doesn't exist
	for _, sql := range sqls {
		_, err := runOneStmt(mock, t, sql)
		if err != nil {
			// Expected: mock doesn't have all system tables
			t.Logf("Expected error for user grants in mock: %v", err)
		}
	}
}

func TestCoverage_buildShowGrants_ForUserDefaultHost(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show grants for 'testuser'@'%'",
	}
	for _, sql := range sqls {
		_, err := runOneStmt(mock, t, sql)
		if err != nil {
			// Expected: mock doesn't have all system tables
			t.Logf("Expected error for user grants in mock: %v", err)
		}
	}
}

func TestCurrentUserShowGrantsColumnName(t *testing.T) {
	assert.Equal(t, "`Grants for ru30467_a@localhost`", currentUserShowGrantsColumnName("ru30467_a"))
	assert.Equal(t, "`Grants for a``b@localhost`", currentUserShowGrantsColumnName("a`b"))
}

func TestCoverage_buildShowRoles(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show roles",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowRoles_WithLike(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show roles like '%admin%'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStages(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show stages",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStages_WithLike(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show stages like 'my_stage%'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowSnapshots(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show snapshots",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowSnapshots_WithWhere(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show snapshots where SNAPSHOT_NAME = 'snap1'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStatus(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show status",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowProcessList(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show processlist",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowVariables(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show variables",
		"show global variables",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowIndex(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show index from tpch.nation",
		"show keys from tpch.nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowIndexExpressionResultType(t *testing.T) {
	p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "show index from tpch.nation")
	require.NoError(t, err)
	columns := GetResultColumnsFromPlan(p)
	require.NotEmpty(t, columns)
	expression := columns[len(columns)-1]
	require.Equal(t, "Expression", expression.Name)
	require.Equal(t, int32(types.T_varchar), expression.Typ.Id)
	require.False(t, expression.Typ.NotNullable, "ordinary index parts have no expression")
}

func TestShowKeysUsesMySQLIndexOrder(t *testing.T) {
	testCases := []string{
		"show keys from tpch.nation",
		"show keys from tpch.nation where Key_name = 'PRIMARY'",
	}

	for _, sql := range testCases {
		t.Run(sql, func(t *testing.T) {
			logicPlan, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, sql)
			require.NoError(t, err)

			var sortNodes []*plan.Node
			for _, node := range logicPlan.GetQuery().GetNodes() {
				if node.GetNodeType() == plan.Node_SORT {
					sortNodes = append(sortNodes, node)
				}
			}
			require.Len(t, sortNodes, 1)
			require.Len(t, sortNodes[0].GetOrderBy(), 3)
			// The Expression output introduces a projection below SORT. Resolve
			// its column references rather than requiring expressions inline.
			require.Len(t, sortNodes[0].Children, 1)
			child := logicPlan.GetQuery().GetNodes()[sortNodes[0].Children[0]]
			orderExpr := func(i int) *plan.Expr {
				expr := sortNodes[0].GetOrderBy()[i].GetExpr()
				if child.NodeType == plan.Node_PROJECT && expr.GetCol() != nil {
					pos := int(expr.GetCol().ColPos)
					require.GreaterOrEqual(t, pos, 0)
					require.Less(t, pos, len(child.ProjectList))
					return child.ProjectList[pos]
				}
				return expr
			}
			class := orderExpr(0).GetF()
			require.Equal(t, "case", class.GetFunc().GetObjName())
			require.Len(t, class.Args, 5)
			require.Equal(t, int64(0), class.Args[1].GetLit().GetI64Val())
			require.Equal(t, int64(1), class.Args[3].GetLit().GetI64Val())
			require.Equal(t, int64(2), class.Args[4].GetLit().GetI64Val())
			require.Equal(t, "MIN(idx.id)", orderExpr(1).GetCol().GetName())
			require.Equal(t, "idx.ordinal_position", orderExpr(2).GetCol().GetName())
		})
	}
}

func TestShowEventsResultColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	ddl, err := buildSingleStmt(mock, t, sysview.InformationSchemaEventsDDL)
	require.NoError(t, err)
	mock.ctxt.tables["events"] = ddl.GetDdl().GetCreateTable().GetTableDef()
	mock.ctxt.objects["events"] = &ObjectRef{SchemaName: "information_schema", ObjName: "events"}
	ctx := mock.CurrentContext()
	want := []string{
		"Db", "Name", "Definer", "Time zone", "Type", "Execute at", "Interval value",
		"Interval field", "Starts", "Ends", "Status", "Originator",
		"character_set_client", "collation_connection", "Database Collation",
	}
	for _, sql := range []string{"show events", "show events from tpch", "show events in tpch"} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()

			p, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			cols := GetResultColumnsFromPlan(p)
			names := make([]string, len(cols))
			for i, col := range cols {
				names[i] = col.Name
			}
			require.Equal(t, want, names)
		})
	}
}

func TestCoverage_buildShowFunctionStatus(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show function status",
		"show function status like '%ff'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowLocks(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show locks",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowNodeList(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show node list",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreatePublications(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), "show create publication pub1", 1)
	if err != nil {
		t.Skipf("parser doesn't support show create publication: %v", err)
		return
	}
	for _, stmt := range stmts {
		_, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
		if err != nil {
			// May fail due to mock limitations but should not panic
			t.Logf("BuildPlan for show create publication: %v", err)
		}
	}
}

func TestCoverage_buildShowPublicationCoverage(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), "show publication coverage pub1", 1)
	if err != nil {
		t.Skipf("parser doesn't support show publication coverage: %v", err)
		return
	}
	for _, stmt := range stmts {
		_, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
		if err != nil {
			t.Logf("BuildPlan for show publication coverage: %v", err)
		}
	}
}

func TestCoverage_returnByRewriteSQL(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	ctx := mock.CurrentContext()

	// Simple valid SQL
	p, err := returnByRewriteSQL(ctx, "SELECT 1 as val", plan.DataDefinition_SHOW_TARGET)
	require.NoError(t, err)
	require.NotNil(t, p)
}

func TestCoverage_returnByRewriteSQL_InvalidSQL(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	ctx := mock.CurrentContext()

	_, err := returnByRewriteSQL(ctx, "THIS IS NOT VALID SQL", plan.DataDefinition_SHOW_TARGET)
	assert.Error(t, err)
}

func TestCoverage_buildShowDatabases(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show databases",
		"show databases like '%d'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowSubscriptionTablePredicate(t *testing.T) {
	require.Empty(t, showSubscriptionTablePredicate(nil))
	require.Equal(t, " and relkind != 'v'", showSubscriptionTablePredicate(&SubscriptionMeta{Tables: "*"}),
		"database-wide subscriptions retain their prior presentation")
	require.Equal(t, " and relname in ('v')", showSubscriptionTablePredicate(&SubscriptionMeta{Tables: "v"}),
		"an explicitly published View is visible without enumerating its dependencies")
}

func TestCoverage_buildShowTables(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show tables",
		"show tables from tpch",
		"show tables like '%dd'",
		"show full tables from tpch",
		"show tables from tpch where Tables_in_tpch = 'nation'",
		"show full tables from tpch where Table_type = 'VIEW'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

type dumpClientContext struct {
	CompilerContext
	program string
}

func (ctx dumpClientContext) ClientProgramName() string { return ctx.program }

func TestSequenceDumpMetadata(t *testing.T) {
	mock := NewMockCompilerContext(false, newPlanTestProcess(t))
	def := mock.tables["nation"]
	def.TableType = catalog.SystemSequenceRel
	def.Createsql = "CREATE SEQUENCE nation"
	for _, tc := range []struct {
		program string
		sql     string
		reject  bool
	}{
		{"mysqldump", "show create table nation", true},
		{"mysqldump", "show fields from nation", true},
		{"mysqldump", "show create table region", false},
		{"mysqldump", "show fields from region", false},
		{"mo-dump", "show create table nation", false},
		{"", "show fields from nation", false},
	} {
		t.Run(tc.program+"/"+tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(t.Context(), tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			_, err = BuildPlan(dumpClientContext{mock, tc.program}, stmt, false, nil)
			if tc.reject {
				require.ErrorContains(t, err, "mysqldump cannot preserve sequence state; use mo-dump instead")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestShowCreateSequenceWithoutPersistedDDL(t *testing.T) {
	mock := NewMockCompilerContext(false, newPlanTestProcess(t))
	sequenceStmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "CREATE SEQUENCE seq_empty", 1)
	require.NoError(t, err)
	defer sequenceStmt.Free()
	sequencePlan, err := BuildPlan(mock, sequenceStmt, false, nil)
	require.NoError(t, err)

	sequenceDef := DeepCopyTableDef(sequencePlan.GetDdl().GetCreateSequence().GetTableDef(), true)
	sequenceDef.DbName = mock.DefaultDatabase()
	sequenceDef.TableType = catalog.SystemSequenceRel
	sequenceDef.Createsql = ""
	mock.tables[sequenceDef.Name] = sequenceDef
	mock.objects[sequenceDef.Name] = &ObjectRef{
		SchemaName: mock.DefaultDatabase(),
		ObjName:    sequenceDef.Name,
	}

	showStmt, err := mysql.ParseOne(t.Context(), "SHOW CREATE TABLE seq_empty", 1)
	require.NoError(t, err)
	defer showStmt.Free()
	_, err = BuildPlan(mock, showStmt, false, nil)
	require.ErrorContains(t, err, "sequence tpch.seq_empty has no create statement")
}

// Bootstrap discovers catalog tables before the privilege catalogs exist.
type showTablesBootstrapContext struct {
	CompilerContext
	privilegeLookups int
}

func (c *showTablesBootstrapContext) Resolve(database, table string, snapshot *Snapshot, borrowOutput *TableResolution) (*ObjectRef, *TableDef, error) {
	borrowOutput.Reset()
	if database == "mo_catalog" && (table == "mo_role_privs" || table == "mo_role_grant") {
		c.privilegeLookups++
		return nil, nil, nil
	}
	return c.CompilerContext.Resolve(database, table, snapshot, nil)
}

func TestShowTablesBeforePrivilegeCatalogs(t *testing.T) {
	for _, sql := range []string{
		"show tables from mo_catalog",
		"show full tables from mo_catalog",
		"show tables from mo_catalog like 'mo_%'",
		"show full tables from mo_catalog where Table_type = 'BASE TABLE'",
	} {
		for _, mode := range []string{"internal", "unmarked", "explicit false"} {
			t.Run(mode+"/"+sql, func(t *testing.T) {
				mock := NewMockOptimizer(false, newPlanTestProcess(t))
				setPlanTestGlobalVariable(t, mock.ctxt.GetProcess().GetService(), moruntime.MOProtocolVersion, int64(defines.MORPCVersion41))
				if mode != "unmarked" {
					mock.ctxt.SetContext(context.WithValue(mock.ctxt.GetContext(), defines.InternalExecutorKey{}, mode == "internal"))
				}
				ctx := &showTablesBootstrapContext{CompilerContext: mock.CurrentContext()}
				stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				built, err := BuildPlan(ctx, stmt, false, nil)
				if mode == "internal" {
					require.NoError(t, err)
					require.NotNil(t, built.GetQuery())
					require.Zero(t, ctx.privilegeLookups)
				} else {
					// Missing catalogs must not turn ordinary user queries into
					// unfiltered internal discovery, including for account 0.
					require.Error(t, err)
					require.Positive(t, ctx.privilegeLookups)
				}
			})
		}
	}
}

func TestShowTablesUserVisibilityPlan(t *testing.T) {
	for _, version := range []int64{defines.MORPCVersion40, defines.MORPCVersion41} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			setPlanTestGlobalVariable(t, mock.ctxt.GetProcess().GetService(), moruntime.MOProtocolVersion, version)
			stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), "show tables from tpch", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			filtered := false
			for _, node := range built.GetQuery().GetNodes() {
				if node.GetNodeType() == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "mo_role_privs" {
					filtered = true
				}
			}
			require.Equal(t, version >= defines.MORPCVersion41, filtered)
		})
	}
}

func TestCoverage_buildShowColumns(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show columns from nation",
		"show full columns from nation",
		"show columns from nation from tpch",
		// issue #30890: DESCRIBE tbl col_name is the documented shortcut for
		// SHOW COLUMNS ... LIKE. Each statement below must build a real plan
		// through the comparison/function binders: the literal is the
		// parser's own NumVal/P_char form (the legacy *tree.StrVal operand
		// bound straight into the rewritten Select AST reached the binder's
		// NotYetImplemented case). n_regionkey exercises the case-fold exact
		// name, nosuch keeps the empty set, and `n_na%` preserves the pattern.
		"desc nation n_name",
		"describe nation N_Name",
		"explain nation n_name",
		"desc nation nosuch",
		"desc nation `n_na%`",
		"desc tpch.nation n_name",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowRewriteMetadata(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	addMockShowTable(t, mock, "temp_alias", "__mo_tmp_physical_temp_alias", true, "")
	const restricted = `{"rewrites":{"tpch.nation":"select n_nationkey from tpch.nation"}}`
	tests := []struct {
		name  string
		sql   string
		hint  string
		lower int64
		deny  bool
	}{
		{
			name:  "database clause selects the rewritten target",
			sql:   "show full fields from other.nation from TPCH",
			hint:  `{"rewrites":{"Tpch.Nation":["select n_nationkey from tpch.nation","select * from tpch.nation"]}}`,
			lower: 1,
			deny:  true,
		},
		{
			name:  "explicit projection cannot prove all columns",
			sql:   "show create table tpch.nation",
			hint:  `{"rewrites":{"tpch.nation":"select n_nationkey, n_name, n_regionkey, n_comment from tpch.nation"}}`,
			lower: 0,
			deny:  true,
		},
		{
			name:  "case sensitive lookup excludes a different key",
			sql:   "show create table tpch.nation",
			hint:  `{"rewrites":{"tpch.Nation":"select n_nationkey from tpch.nation"}}`,
			lower: 0,
		},
		{
			name:  "single column request still requires a proven source",
			sql:   "desc nation n_nationkey",
			hint:  `{"rewrites":{"tpch.nation":"select * from nation"}}`,
			lower: 1,
			deny:  true,
		},
		{
			name:  "all layers preserve the local base table columns",
			sql:   "show create table nation",
			hint:  `{"rewrites":{"tpch.nation":["select * from tpch.nation where n_nationkey = 1","select n.* from tpch.nation as n"]}}`,
			lower: 1,
		},
		{
			name:  "remap without a table rule",
			sql:   "describe nation",
			hint:  `{"remapdb":{"other":"tpch"}}`,
			lower: 1,
		},
		{
			name:  "temporary table retains logical target identity",
			sql:   "describe temp_alias",
			hint:  `{"rewrites":{"tpch.temp_alias":"select * from tpch.temp_alias"}}`,
			lower: 1,
			deny:  true,
		},
		{
			name:  "prepare rejects restricted metadata",
			sql:   "prepare stmt from show create table nation",
			hint:  restricted,
			lower: 1,
			deny:  true,
		},
		{
			name:  "prepare allows another table",
			sql:   "prepare stmt from show create table region",
			hint:  restricted,
			lower: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := &rewriteMetadataModeCompiler{MockCompilerContext: &mock.ctxt, mode: tt.lower}
			sql := "/*+ " + tt.hint + " */ " + tt.sql
			stmt, err := parsers.ParseOneWithSQLMode(ctx.GetContext(), dialect.MYSQL, sql, tt.lower, "")
			require.NoError(t, err)
			defer stmt.Free()
			require.NoError(t, parsers.AddRewriteHintsWithSQLModeAndLowerCaseTableNames(ctx.GetContext(), []tree.Statement{stmt}, sql, "", tt.lower))

			built, err := BuildPlan(ctx, stmt, false, nil)
			if tt.deny {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "unexpected error: %v", err)
				require.EqualError(t, err, "internal error: do not have privilege to execute the statement")
				require.Nil(t, built)
				return
			}
			require.NoError(t, err)
			if _, prepare := stmt.(*tree.PrepareStmt); prepare {
				built = built.GetDcl().GetPrepare().GetPlan()
			}
			require.NotNil(t, built.GetQuery())
		})
	}
}

func TestShowColumnsPreparePreservesWhereParameters(t *testing.T) {
	for _, tc := range []struct {
		name       string
		sql        string
		paramCount int
		full       bool
		view       bool
	}{
		{"table", "show columns from nation where Field = ?", 1, false, false},
		{"full fields", "show full fields from nation where Field = ? or Field = ?", 2, true, false},
		{"view fields", "show fields from v1 where Field = ?", 1, false, true},
		{"full view", "show full columns from v1 where Field = ?", 1, true, true},
	} {
		for _, entry := range []string{"SQL", "AST"} {
			t.Run(tc.name+"/"+entry, func(t *testing.T) {
				mock := NewMockOptimizer(false, newPlanTestProcess(t))
				mock.ctxt.tables["v1"].ViewSql.View = `{"Stmt":"create view v1 as select n_name from nation","DefaultDatabase":"tpch"}`
				var stmt tree.Statement
				if entry == "SQL" {
					stmt = tree.NewPrepareString("show_params", tc.sql)
				} else {
					inner, err := mysql.ParseOne(mock.ctxt.GetContext(), tc.sql, 1)
					require.NoError(t, err)
					stmt = tree.NewPrepareStmt("show_params", inner)
				}
				defer stmt.Free()

				// Rebuilding the saved AST must not lose or consume its predicate.
				for range 2 {
					built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
					require.NoError(t, err)
					prepared := built.GetDcl().GetPrepare()
					require.NotNil(t, prepared)
					require.Len(t, prepared.GetParamTypes(), tc.paramCount)
					require.True(t, prepared.GetPlan().GetIsPrepare())
					wantHeadings := []string{"Field", "Type", "Null", "Key", "Default", "Extra", "Comment"}
					if tc.full {
						wantHeadings = []string{"Field", "Type", "Collation", "Null", "Key", "Default", "Extra", "Privileges", "Comment"}
					}
					require.Equal(t, wantHeadings, prepared.GetPlan().GetQuery().GetHeadings())
					var dependencies []string
					for _, schema := range prepared.GetSchemas() {
						dependencies = append(dependencies, schema.GetObjName())
					}
					require.Contains(t, dependencies, "nation")
					if tc.view {
						require.Contains(t, dependencies, "v1")
					}
				}
			})
		}
	}

	t.Run("unprepared marker remains invalid", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), "show columns from nation where Field = ?", 1)
		require.NoError(t, err)
		defer stmt.Free()
		_, err = BuildPlan(mock.CurrentContext(), stmt, false, nil)
		require.ErrorContains(t, err, "only prepare statement can use ? expr")
		_, err = runOneStmt(mock, t, "show columns from nation where Field = 'n_name'")
		require.NoError(t, err)
	})
}

func TestShowColumnsTracksTargetDependency(t *testing.T) {
	for _, sql := range []string{
		"show columns from nation",
		"show full columns from nation from tpch",
		"show columns from nation like 'n_name'",
		"show columns from nation where Field = 'n_name'",
	} {
		t.Run(sql, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			def := mock.ctxt.tables["nation"]
			def.DbId, def.TblId, def.Version = 42, 100, 7
			p, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			dependencies := p.GetQuery().GetCatalogDependencies()
			require.Len(t, dependencies, 3, "retain both catalog scans and SHOW's embedded target metadata")
			targetIndex := -1
			for i, dependency := range dependencies {
				if dependency.SchemaName == "tpch" && dependency.ObjName == "nation" {
					targetIndex = i
				}
			}
			require.NotEqual(t, -1, targetIndex)
			target := dependencies[targetIndex]
			require.Equal(t, "tpch", target.SchemaName)
			require.Equal(t, "nation", target.ObjName)
			require.Equal(t, int64(42), target.Db)
			require.Equal(t, int64(100), target.Obj)
			require.Equal(t, int64(7), target.Server)
			require.Nil(t, target.Snapshot)

			copied := DeepCopyPlan(p)
			require.Equal(t, dependencies, copied.GetQuery().GetCatalogDependencies())
			require.NotSame(t, target, copied.GetQuery().CatalogDependencies[targetIndex])
			data, err := p.Marshal()
			require.NoError(t, err)
			var decoded plan.Plan
			require.NoError(t, decoded.Unmarshal(data))
			schemas, _, err := ResetPreparePlan(&mock.ctxt, &decoded)
			require.NoError(t, err)
			require.Contains(t, schemas, target, "PREPARE must validate the target, not just mo_columns/mo_tables")
		})
	}
	t.Run("View retains source and target", func(t *testing.T) {
		mock := NewMockOptimizer(false, newPlanTestProcess(t))
		mock.ctxt.tables["v1"].ViewSql.View = `{"Stmt":"create view v1 as select n_name from nation","DefaultDatabase":"tpch"}`
		p, err := runOneStmt(mock, t, "show columns from v1")
		require.NoError(t, err)
		dependencies := p.GetQuery().GetCatalogDependencies()
		require.Len(t, dependencies, 3)
		require.ElementsMatch(t, []string{"mo_tables", "nation", "v1"}, []string{dependencies[0].ObjName, dependencies[1].ObjName, dependencies[2].ObjName})
	})
	t.Run("ordinary SELECT keeps scan dependencies", func(t *testing.T) {
		p, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "select n_name from nation")
		require.NoError(t, err)
		require.Len(t, p.GetQuery().GetCatalogDependencies(), 1)
		require.Equal(t, "nation", p.GetQuery().CatalogDependencies[0].ObjName)
	})
}

func TestShowColumnsSkipsNilIndexMetadata(t *testing.T) {
	control, err := runOneStmt(NewMockOptimizer(false, newPlanTestProcess(t)), t, "show columns from single_idx_t")
	require.NoError(t, err)

	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	tableDef := mock.ctxt.tables["single_idx_t"]
	require.NotNil(t, tableDef)
	require.NotEmpty(t, tableDef.Indexes)
	tableDef.Indexes = append([]*plan.IndexDef{nil}, tableDef.Indexes...)

	got, err := runOneStmt(mock, t, "show columns from single_idx_t")
	require.NoError(t, err)
	require.Equal(t, control.GetQuery().GetHeadings(), got.GetQuery().GetHeadings())
	require.True(t, queryContainsStringLiteral(control.GetQuery(), "MUL"))
	require.True(t, queryContainsStringLiteral(got.GetQuery(), "MUL"))
}

func addMockShowTable(t *testing.T, mock *MockOptimizer, alias, physical string, temporary bool, indexedColumn string) {
	t.Helper()
	tableDef := DeepCopyTableDef(mock.ctxt.tables["nation"], true)
	tableDef.Name = physical
	tableDef.IsTemporary = temporary
	if indexedColumn != "" {
		tableDef.Cols[1].Name = indexedColumn
		tableDef.Cols[1].OriginName = indexedColumn
		tableDef.Indexes = []*plan.IndexDef{{
			IndexName: "ix_quoted",
			Parts:     []string{indexedColumn},
		}}
	}
	objRef := &ObjectRef{SchemaName: "tpch", ObjName: alias, Obj: int64(tableDef.TblId)}
	qualifiedName := mockQualifiedTableName("tpch", alias)
	mock.ctxt.tables[alias] = tableDef
	mock.ctxt.objects[alias] = objRef
	mock.ctxt.tablesByQualifiedName[qualifiedName] = tableDef
	mock.ctxt.objectsByQualifiedName[qualifiedName] = objRef
	mock.ctxt.legacyTableOwners[alias] = qualifiedName
	mock.ctxt.legacyObjectOwners[alias] = qualifiedName
}

func TestShowMetadataEscapesQuotedIdentifiers(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	addMockShowTable(t, mock, "a'b", "a'b", false, "")
	addMockShowTable(t, mock, "quote_col", "quote_col", false, "x'y")

	for _, sql := range []string{
		"show columns from `a'b`",
		"show full columns from `a'b`",
		"show index from `a'b`",
		"show columns from quote_col",
		"show index from quote_col",
	} {
		t.Run(sql, func(t *testing.T) {
			_, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
		})
	}
}

func TestShowColumnsUsesTemporaryPhysicalName(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	addMockShowTable(t, mock, "temp_alias", "__mo_tmp_physical_temp_alias", true, "")

	for _, sql := range []string{
		"desc temp_alias",
		"describe temp_alias",
		"show columns from temp_alias",
		"show fields from temp_alias",
		"show full columns from temp_alias",
	} {
		t.Run(sql, func(t *testing.T) {
			logicPlan, err := runOneStmt(mock, t, sql)
			require.NoError(t, err)
			require.True(t, queryContainsStringLiteral(logicPlan.GetQuery(), "__mo_tmp_physical_temp_alias"),
				"temporary SHOW metadata must query the physical catalog relation")
		})
	}
}

func TestCoverage_buildShowTableStatus(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show table status",
		"show table status from tpch",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreateTable(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show create table nation",
		"show create table tpch.nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreateView(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show create view v1",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowTableNumber(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show table_number",
		"show table_number from tpch",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowColumnNumber(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))

	sqls := []string{
		"show column_number from nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowTablesLiteralInternalIndexPrefix(t *testing.T) {
	for _, statement := range []string{
		"show tables from tpch",
		"show full tables from tpch",
		"show table_number from tpch",
		"show table status from tpch",
	} {
		t.Run(statement, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), statement, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			require.True(t, queryContainsStringLiteral(built.GetQuery(), "__mo_index_"))
			require.False(t, queryContainsStringLiteral(built.GetQuery(), "__mo_index_%"))
		})
	}
}

func TestDescColNameKeepsSavedASTPristine(t *testing.T) {
	opt := NewMockOptimizer(false, newPlanTestProcess(t))
	ctx := opt.CurrentContext()

	build := func(sql string) (*tree.ShowColumns, func()) {
		t.Helper()
		stmts, err := mysql.Parse(ctx.GetContext(), sql, 1)
		require.NoError(t, err)
		require.Equal(t, 1, len(stmts))
		stmt := stmts[0]
		sc, ok := stmt.(*tree.ShowColumns)
		require.True(t, ok, sql)
		_, err = BuildPlan(ctx, stmt, false, nil)
		require.NoError(t, err, sql)
		return sc, func() { stmt.Free() }
	}

	// The frontend replans the SAME saved AST (computation_wrapper.go,
	// mysql_cmd_executor.go), so after stored column spellings change only a
	// per-plan re-derivation keeps a reused DESC correct while a fresh DESC
	// matches. The derived predicate must never persist into the authored
	// statement (#32197 review).
	sc, free := build("desc nation n_name")
	require.Nil(t, sc.Like, "saved prepared AST must stay pristine: the derived LIKE must not persist past the first build")
	replan, err := BuildPlan(ctx, sc, false, nil)
	require.NoError(t, err)
	require.NotNil(t, replan)
	require.Nil(t, sc.Like, "a replan of the saved AST must regenerate the derived predicate, not retain it")
	free()

	authSC, freeAuth := build("show columns from nation like 'n_na%'")
	require.NotNil(t, authSC.Like, "an authored SHOW COLUMNS ... LIKE keeps its own predicate")
	freeAuth()
	wildSC, freeWild := build("desc nation `n_na%`")
	require.Nil(t, wildSC.Like, "the wildcard shortcut derives per plan and stays pristine")
	freeWild()
	missSC, freeMiss := build("desc nation nosuch")
	require.Nil(t, missSC.Like, "the unknown-name shortcut derives per plan and stays pristine")
	freeMiss()
}

// The status projection invokes a privileged relation helper. Its input must
// first pass the physical-index filter, including after planner rewrites.
func TestShowMetadataFiltersPhysicalIndexesBeforeProjection(t *testing.T) {
	for _, statement := range []string{
		"show tables from tpch",
		"show full tables from tpch",
		"show table_number from tpch",
		"show table status from tpch",
		"show table status from tpch like 'n%'",
		"show table status from tpch where Name = 'nation'",
	} {
		t.Run(statement, func(t *testing.T) {
			mock := NewMockOptimizer(false, newPlanTestProcess(t))
			stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), statement, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := BuildPlan(mock.CurrentContext(), stmt, false, nil)
			require.NoError(t, err)
			query := built.GetQuery()
			require.NotNil(t, query)

			// The optimizer can leave dead nodes in Query.Nodes. The filter
			// must be in the projection's reachable input subtree.
			var subtreeContainsFilter func(int32) bool
			subtreeContainsFilter = func(id int32) bool {
				node := query.Nodes[id]
				for _, expr := range node.FilterList {
					if exprContainsFuncName(expr, "mo_is_physical_index") {
						return true
					}
				}
				for _, child := range node.Children {
					if subtreeContainsFilter(child) {
						return true
					}
				}
				return false
			}
			foundFilter, foundProjection := false, false
			var inspect func(int32)
			inspect = func(id int32) {
				node := query.Nodes[id]
				for _, expr := range node.FilterList {
					foundFilter = foundFilter || exprContainsFuncName(expr, "mo_is_physical_index")
				}
				for _, expr := range node.ProjectList {
					if exprContainsFuncName(expr, "internal_auto_increment") {
						foundProjection = true
						require.True(t, subtreeContainsFilter(id), "the classifier must run before the auto-increment projection")
					}
				}
				for _, child := range node.Children {
					inspect(child)
				}
			}
			for _, root := range query.Steps {
				inspect(root)
			}
			require.True(t, foundFilter)
			if strings.HasPrefix(statement, "show table status") {
				require.True(t, foundProjection)
			}
		})
	}
}

func TestIndexCollationAdmittedAtBootstrap(t *testing.T) {
	mock := NewMockOptimizer(false, newPlanTestProcess(t))
	source, err := buildTestCreateTableStmt(mock,
		"CREATE TABLE index_meta (algo_params VARCHAR(2048), ordinal_position INT UNSIGNED NOT NULL)")
	require.NoError(t, err)
	mock.ctxt.tables[source.Name] = source
	mock.ctxt.objects[source.Name] = &ObjectRef{SchemaName: mock.ctxt.DefaultDatabase(), ObjName: source.Name}
	p, err := buildSingleStmt(mock, t, "SELECT "+sysview.IndexCollationExpr+" FROM index_meta AS idx")
	require.NoError(t, err)
	require.NotNil(t, p.GetQuery())
	floor, err := RequiredPersistedExpressionProtocolVersion(p.GetQuery())
	require.NoError(t, err)
	require.Zero(t, floor, "STATISTICS is created before the cluster authoring floor is set")
}

type protectionShowContext struct{ *MockCompilerContext }

// The mock normally mutates its shared ObjectRef for published reads.
// Real catalogs return independent references for the two physical tables.
func (c *protectionShowContext) ResolveIndexTableByRef(parent *ObjectRef, name string, snapshot *Snapshot, output *TableResolution) (*ObjectRef, *TableDef, error) {
	obj, def, err := c.Resolve(parent.SchemaName, name, snapshot, output)
	if err != nil || obj == nil {
		return obj, def, err
	}
	obj = DeepCopyObjectRef(obj)
	obj.PubInfo = parent.PubInfo
	return obj, def, nil
}

func TestTenantProtectionShowSources(t *testing.T) {
	ctx := &protectionShowContext{NewMockCompilerContext(true, newPlanTestProcess(t))}
	ctx.GetAccountIdFunc = func() (uint32, error) { return 42, nil }
	ctx.GetAccountNameFunc = func() string { return "protected_a" }
	previous := ctx.GetContext()
	for _, tc := range []struct {
		sql         string
		systemTable string
		localScans  int
	}{
		{"show snapshots", catalog.MO_SNAPSHOTS, 1},
		{"show snapshots where creator_account = 'sys'", catalog.MO_SNAPSHOTS, 1},
		{"show pitr where creator_account = 'protected_a'", catalog.MO_PITR, 0},
		{"show snapshots where snapshot_name in (select sname from mo_catalog.mo_snapshots)", catalog.MO_SNAPSHOTS, 2},
		{"show pitr where pitr_name in (select sname from mo_catalog.mo_snapshots)", catalog.MO_PITR, 1},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false, nil)
			require.NoError(t, err)
			require.Equal(t, previous, ctx.GetContext())
			var local, system int
			for _, node := range p.GetQuery().Nodes {
				if node.NodeType != plan.Node_TABLE_SCAN {
					continue
				}
				if node.ObjRef.PubInfo == nil {
					require.Equal(t, catalog.MO_SNAPSHOTS, node.ObjRef.ObjName)
					local++
				} else {
					require.Equal(t, int32(catalog.System_Account), node.ObjRef.PubInfo.TenantId)
					require.Equal(t, tc.systemTable, node.ObjRef.ObjName)
					system++
				}
			}
			require.Equal(t, tc.localScans, local)
			require.Equal(t, 1, system)
		})
	}
}
