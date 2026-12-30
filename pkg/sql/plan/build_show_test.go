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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"

	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCoverage_buildShowGrants_ForRole(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show grants for ROLE role1",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowGrantsRejectsUnsupportedUsing(t *testing.T) {
	for _, sql := range []string{
		"show grants for current_user() using 'ungranted_role'",
		"show grants for current_user using r1, r2",
		"show grants for 'testuser'@'localhost' using 'r1'",
	} {
		t.Run(sql, func(t *testing.T) {
			p, err := runOneStmt(NewMockOptimizer(false), t, sql)
			require.Nil(t, p)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "got %v", err)
			require.ErrorContains(t, err, "SHOW GRANTS ... USING")
		})
	}
}

func TestCoverage_buildShowGrants_ForUser(t *testing.T) {
	mock := NewMockOptimizer(false)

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
	mock := NewMockOptimizer(false)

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

func TestCoverage_buildShowRoles(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show roles",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowRoles_WithLike(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show roles like '%admin%'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStages(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show stages",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStages_WithLike(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show stages like 'my_stage%'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowSnapshots(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show snapshots",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowSnapshots_WithWhere(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show snapshots where SNAPSHOT_NAME = 'snap1'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowStatus(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show status",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowProcessList(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	for _, sql := range []string{"show processlist", "show full processlist"} {
		t.Run(sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx.GetContext(), sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			cols := GetResultColumnsFromPlan(p)
			names := make([]string, len(cols))
			for i, col := range cols {
				names[i] = col.Name
			}
			require.Equal(t, []string{"Id", "User", "Host", "db", "Command", "Time", "State", "Info"}, names)
			require.Equal(t, int32(types.T_int64), cols[0].Typ.Id)
			require.Equal(t, int32(types.T_int32), cols[5].Typ.Id)
			width := int32(100)
			if stmt.(*tree.ShowProcessList).Full {
				width = types.MaxVarcharLen
			}
			require.Equal(t, width, cols[7].Typ.Width)
		})
	}
}

func TestCoverage_buildShowVariables(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show variables",
		"show global variables",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowIndex(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show index from tpch.nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowEventsResultColumns(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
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

			p, err := BuildPlan(ctx, stmt, false)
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
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show function status",
		"show function status like '%ff'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowLocks(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show locks",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowNodeList(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show node list",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreatePublications(t *testing.T) {
	mock := NewMockOptimizer(false)

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), "show create publication pub1", 1)
	if err != nil {
		t.Skipf("parser doesn't support show create publication: %v", err)
		return
	}
	for _, stmt := range stmts {
		_, err := BuildPlan(mock.CurrentContext(), stmt, false)
		if err != nil {
			// May fail due to mock limitations but should not panic
			t.Logf("BuildPlan for show create publication: %v", err)
		}
	}
}

func TestCoverage_buildShowPublicationCoverage(t *testing.T) {
	mock := NewMockOptimizer(false)

	stmts, err := mysql.Parse(mock.CurrentContext().GetContext(), "show publication coverage pub1", 1)
	if err != nil {
		t.Skipf("parser doesn't support show publication coverage: %v", err)
		return
	}
	for _, stmt := range stmts {
		_, err := BuildPlan(mock.CurrentContext(), stmt, false)
		if err != nil {
			t.Logf("BuildPlan for show publication coverage: %v", err)
		}
	}
}

func TestCoverage_returnByRewriteSQL(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()

	// Simple valid SQL
	p, err := returnByRewriteSQL(ctx, "SELECT 1 as val", plan.DataDefinition_SHOW_TARGET)
	require.NoError(t, err)
	require.NotNil(t, p)
}

func TestCoverage_returnByRewriteSQL_InvalidSQL(t *testing.T) {
	mock := NewMockOptimizer(false)
	ctx := mock.CurrentContext()

	_, err := returnByRewriteSQL(ctx, "THIS IS NOT VALID SQL", plan.DataDefinition_SHOW_TARGET)
	assert.Error(t, err)
}

func TestCoverage_buildShowDatabases(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show databases",
		"show databases like '%d'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowTables(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show tables",
		"show tables from tpch",
		"show tables like '%dd'",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowColumns(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show columns from nation",
		"show full columns from nation",
		"show columns from nation from tpch",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowColumnsIncludesSharedCatalogForTenant(t *testing.T) {
	// The frontend normally initializes this list before serving SHOW.
	util.InitPredefinedTables([]string{catalog.MOAccountTable})
	t.Cleanup(func() { util.InitPredefinedTables(nil) })
	mock := NewMockOptimizer(false)
	mock.ctxt.GetAccountIdFunc = func() (uint32, error) { return 9, nil }
	built, err := runOneStmt(mock, t, "show columns from mo_catalog.mo_tables")
	require.NoError(t, err)

	var scan *plan.Node
	for _, node := range built.GetQuery().Nodes {
		if node.NodeType == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == catalog.MO_COLUMNS {
			scan = node
			break
		}
	}
	require.NotNil(t, scan)

	// Only the shared catalog and the current tenant's visible rows qualify.
	accounts := []uint32{0, 9, 10, 0}
	proc := mock.ctxt.GetProcess()
	input := batch.NewWithSize(len(scan.TableDef.Cols))
	defer input.Clean(proc.Mp())
	input.SetRowCount(len(accounts))
	for i, col := range scan.TableDef.Cols {
		vec := vector.NewVec(types.T(col.Typ.Id).ToType())
		input.Vecs[i] = vec
		for row, account := range accounts {
			switch col.Name {
			case catalog.SystemColAttr_AccID:
				require.NoError(t, vector.AppendFixed(vec, account, false, proc.Mp()))
			case catalog.SystemColAttr_DBName:
				require.NoError(t, vector.AppendBytes(vec, []byte(catalog.MO_CATALOG), false, proc.Mp()))
			case catalog.SystemColAttr_RelName:
				require.NoError(t, vector.AppendBytes(vec, []byte(catalog.MO_TABLES), false, proc.Mp()))
			case catalog.SystemColAttr_IsHidden:
				require.NoError(t, vector.AppendFixed(vec, row == 3, false, proc.Mp()))
			default:
				require.NoError(t, vector.AppendAny(vec, nil, true, proc.Mp()))
			}
		}
	}
	require.Equal(t, []bool{true, true, false, false}, showScanMatches(t, scan, &mock.ctxt, input, len(accounts)))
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
	mock.ctxt.tables[alias] = tableDef
	mock.ctxt.objects[alias] = objRef
}

func TestShowMetadataEscapesQuotedIdentifiers(t *testing.T) {
	mock := NewMockOptimizer(false)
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
	mock := NewMockOptimizer(false)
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

func TestShowTemporaryColumnsFloatingPointTypes(t *testing.T) {
	mock := NewMockOptimizer(false)
	addMockShowTable(t, mock, "temp_float", "__mo_tmp_physical_temp_float", true, "")
	table := mock.ctxt.tables["temp_float"]
	table.Cols = append(table.Cols,
		&ColDef{Name: "pct%s", Typ: plan.Type{Id: int32(types.T_float64), Scale: -1}},
		&ColDef{Name: "f", Typ: plan.Type{Id: int32(types.T_float32), Width: 16, Scale: -1}},
		&ColDef{Name: "scaled", Typ: plan.Type{Id: int32(types.T_float64), Width: 8, Scale: 2}},
	)
	temporary, err := runOneStmt(mock, t, "desc temp_float")
	require.NoError(t, err)
	require.True(t, queryContainsStringLiteral(temporary.GetQuery(), "pct%s"))
	permanent, err := runOneStmt(mock, t, "desc nation")
	require.NoError(t, err)
	for _, typeName := range []string{"double", "float", "double(8,2)"} {
		require.True(t, queryContainsStringLiteral(temporary.GetQuery(), typeName))
		require.False(t, queryContainsStringLiteral(permanent.GetQuery(), typeName))
	}
}

func TestCoverage_buildShowTableStatus(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show table status",
		"show table status from tpch",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreateTable(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show create table nation",
		"show create table tpch.nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowCreateView(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show create view v1",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowTableNumber(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show table_number",
		"show table_number from tpch",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestCoverage_buildShowColumnNumber(t *testing.T) {
	mock := NewMockOptimizer(false)

	sqls := []string{
		"show column_number from nation",
	}
	runTestShouldPass(mock, t, sqls, false, false)
}

func TestShowTablesVisibilityProtocol(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.ServiceRuntime(mock.ctxt.GetProcess().GetService())
	previous, existed := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion12)
		}
	})
	for _, version := range []int64{defines.MORPCVersion11, defines.MORPCVersion12} {
		rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
		for _, sql := range []string{"show tables from tpch", "show full tables from tpch where Table_type = 'VIEW'", "show tables from tpch like 'n%'"} {
			stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), sql, 1)
			require.NoError(t, err)
			built, err := BuildPlan(mock.CurrentContext(), stmt, false)
			stmt.Free()
			require.NoError(t, err, "version %d: %s", version, sql)
			filtered := false
			for _, node := range built.GetQuery().GetNodes() {
				if node.GetNodeType() == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "mo_role_privs" {
					filtered = true
				}
			}
			require.Equal(t, version == defines.MORPCVersion12, filtered, "version %d: %s", version, sql)
		}
	}
}

// subscriptionShowContext exercises both SHOW CREATE entry points through a
// subscriber database, including the view rewrite from SHOW CREATE TABLE.
type subscriptionShowContext struct{ *MockCompilerContext }

func (c *subscriptionShowContext) GetSubscriptionMeta(string, *Snapshot) (*SubscriptionMeta, error) {
	return &SubscriptionMeta{Name: "pub", Tables: "*"}, nil
}

type publishedShowContext struct {
	*MockCompilerContext
	sub      *SubscriptionMeta
	sourceID uint64
}

func (c *publishedShowContext) GetSubscriptionShowMetadata(string, *Snapshot, bool) (*SubscriptionMeta, uint64, map[uint32]string, error) {
	return c.sub, c.sourceID, nil, nil
}

type callerShowContext struct{ *publishedShowContext }

func (*callerShowContext) GetAccountId() (uint32, error) { return 9, nil }

func TestSubscriptionShowCallerMetadataScope(t *testing.T) {
	for _, prefix := range []string{"show full tables", "show table status"} {
		t.Run(prefix, func(t *testing.T) {
			ctx := &callerShowContext{&publishedShowContext{
				MockCompilerContext: NewMockCompilerContext(false),
				sub:                 &SubscriptionMeta{AccountId: 7, DbName: "source", Tables: "listed,base"},
				sourceID:            42,
			}}
			stmt, err := mysql.ParseOne(t.Context(), prefix+" from tpch where exists (select 1 from mo_catalog.mo_database where datname = 'my_db')", 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(ctx, stmt, false)
			require.NoError(t, err)
			scans := map[string]*plan.Node{}
			for _, n := range p.GetQuery().Nodes {
				if n.GetNodeType() == plan.Node_TABLE_SCAN {
					scans[n.GetTableDef().GetName()] = n
				}
			}
			require.Len(t, scans, 2)
			require.Equal(t, []bool{true, false, false, false, true}, publishedShowTestRows(t, ctx.publishedShowContext, scans["mo_tables"]))
			callerScan := scans["mo_database"]
			require.NotNil(t, callerScan)
			proc := ctx.GetProcess()
			input := batch.NewWithSize(len(callerScan.TableDef.Cols))
			defer input.Clean(proc.Mp())
			input.SetRowCount(2)
			for i, col := range callerScan.TableDef.Cols {
				vec := vector.NewVec(types.T(col.Typ.Id).ToType())
				input.Vecs[i] = vec
				for _, account := range []uint32{9, 7} {
					switch col.Name {
					case "account_id":
						require.NoError(t, vector.AppendFixed(vec, account, false, proc.Mp()))
					case "datname":
						require.NoError(t, vector.AppendBytes(vec, []byte("my_db"), false, proc.Mp()))
					default:
						require.NoError(t, vector.AppendAny(vec, nil, true, proc.Mp()))
					}
				}
			}
			require.Equal(t, []bool{true, false}, showScanMatches(t, callerScan, ctx.publishedShowContext, input, 2))
		})
	}
}

func TestPublishedViewShowSourceDatabaseIdentity(t *testing.T) {
	ctx := &publishedShowContext{
		MockCompilerContext: NewMockCompilerContext(false),
		sub:                 &SubscriptionMeta{AccountId: 7, DbName: "source", Tables: "listed,base"},
	}
	for _, sql := range []string{
		"show tables from tpch",
		"show full tables from tpch",
		"show table_number from tpch",
		"show table status from tpch",
	} {
		t.Run(sql, func(t *testing.T) {
			for _, tc := range []struct {
				name     string
				sourceID uint64
				list     string
				want     []bool
			}{
				{"named", 42, "listed,base", []bool{true, false, false, false, true}},
				{"unproven source", 0, "listed,base", []bool{false, false, false, false, true}},
				{"wildcard", 42, "*", []bool{false, false, false, false, true}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ctx.sourceID, ctx.sub.Tables = tc.sourceID, tc.list
					stmt, err := mysql.ParseOne(t.Context(), sql, 1)
					require.NoError(t, err)
					defer stmt.Free()
					built, err := BuildPlan(ctx, stmt, false)
					require.NoError(t, err)
					var scan *plan.Node
					for _, node := range built.GetQuery().Nodes {
						if node.NodeType == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "mo_tables" {
							scan = node
						}
					}
					require.NotNil(t, scan)
					require.NotEmpty(t, scan.FilterList)
					require.Equal(t, tc.want, publishedShowTestRows(t, ctx, scan))
				})
			}
		})
	}
}

func publishedShowTestRows(t *testing.T, ctx *publishedShowContext, scan *plan.Node) []bool {
	t.Helper()
	// Listed/matching, listed/wrong DB, wrong account, unlisted view, and a
	// listed ordinary table with a mismatched ID (legacy behavior).
	names := []string{"listed", "listed", "listed", "unlisted", "base"}
	proc := ctx.GetProcess()
	input := batch.NewWithSize(len(scan.TableDef.Cols))
	defer input.Clean(proc.Mp())
	input.SetRowCount(len(names))
	for i, col := range scan.TableDef.Cols {
		typ := types.T(col.Typ.Id).ToType()
		vec := vector.NewVec(typ)
		input.Vecs[i] = vec
		for row, name := range names {
			switch col.Name {
			case "account_id":
				require.NoError(t, vector.AppendFixed(vec, []uint32{7, 7, 8, 7, 7}[row], false, proc.Mp()))
			case "reldatabase_id":
				require.NoError(t, vector.AppendFixed(vec, []uint64{42, 43, 42, 42, 43}[row], false, proc.Mp()))
			case "relkind":
				require.NoError(t, vector.AppendBytes(vec, []byte([]string{"v", "v", "v", "v", "r"}[row]), false, proc.Mp()))
			case "relname":
				require.NoError(t, vector.AppendBytes(vec, []byte(name), false, proc.Mp()))
			case "reldatabase":
				require.NoError(t, vector.AppendBytes(vec, []byte("source"), false, proc.Mp()))
			case "relpersistence":
				require.NoError(t, vector.AppendBytes(vec, []byte("p"), false, proc.Mp()))
			default:
				require.NoError(t, vector.AppendAny(vec, nil, true, proc.Mp()))
			}
		}
	}
	return showScanMatches(t, scan, ctx, input, len(names))
}

func showScanMatches(t *testing.T, scan *plan.Node, ctx CompilerContext, input *batch.Batch, rows int) []bool {
	t.Helper()
	proc := ctx.GetProcess()
	matched := make([]bool, rows)
	for i := range matched {
		matched[i] = true
	}
	for _, filter := range scan.FilterList {
		func() {
			exec, err := colexec.NewExpressionExecutor(proc, filter)
			require.NoError(t, err)
			defer exec.Free()
			result, err := exec.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			for i := range matched {
				matched[i] = matched[i] && !result.IsNull(uint64(i)) && vector.GetFixedAtNoTypeCheck[bool](result, i)
			}
		}()
	}
	return matched
}

func TestShowCreateSubscriptionViewDenied(t *testing.T) {
	ctx := &subscriptionShowContext{NewMockCompilerContext(true)}
	name := tree.NewUnresolvedObjectName("tpch", "v1")
	_, err := buildShowCreateView(tree.NewShowCreateView(name), ctx)
	require.ErrorContains(t, err, "cannot show view definition from subscription")
	_, err = buildShowCreateTable(&tree.ShowCreateTable{Name: name}, ctx)
	require.ErrorContains(t, err, "cannot show view definition from subscription")
}

func TestShowTablesAdmissionPlanning(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.ServiceRuntime(mock.ctxt.GetProcess().GetService())
	previous, existed := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion12)
		}
	})
	for _, admission := range []tree.ShowTablesAdmission{tree.ShowTablesDatabaseAdmitted, tree.ShowTablesObjectAdmitted} {
		for _, version := range []int64{defines.MORPCVersion12, defines.MORPCVersion11, defines.MORPCVersion12} {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, version)
			stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), "show tables from tpch", 1)
			require.NoError(t, err)
			show := stmt.(*tree.ShowTables)
			show.Admission = admission
			built, err := BuildPlan(mock.CurrentContext(), stmt, false)
			stmt.Free()
			if admission == tree.ShowTablesObjectAdmitted && version == defines.MORPCVersion11 {
				require.Error(t, err)
				continue
			}
			require.NoError(t, err)
			filtered := false
			for _, node := range built.GetQuery().GetNodes() {
				if node.GetNodeType() == plan.Node_TABLE_SCAN && node.GetTableDef().GetName() == "mo_role_privs" {
					filtered = true
				}
			}
			require.Equal(t, admission == tree.ShowTablesObjectAdmitted, filtered)
		}
	}
}

type showDowngradeCompilerContext struct {
	CompilerContext
	downgrade func()
}

func (c *showDowngradeCompilerContext) GetSubscriptionMeta(string, *Snapshot) (*SubscriptionMeta, error) {
	c.downgrade()
	return nil, nil
}
func TestShowTablesAdmissionDowngradeDuringPlanning(t *testing.T) {
	mock := NewMockOptimizer(false)
	rt := moruntime.ServiceRuntime(mock.ctxt.GetProcess().GetService())
	previous, existed := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if existed {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion11)
		}
	})
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion12)
	stmt, err := mysql.ParseOne(mock.ctxt.GetContext(), "show tables from tpch", 1)
	require.NoError(t, err)
	defer stmt.Free()
	stmt.(*tree.ShowTables).Admission = tree.ShowTablesObjectAdmitted
	ctx := &showDowngradeCompilerContext{CompilerContext: mock.CurrentContext(), downgrade: func() { rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion11) }}
	_, err = BuildPlan(ctx, stmt, false)
	require.ErrorContains(t, err, "protocol version 12")
}

func TestShowColumnsDeclaredCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	addMockShowTable(t, mock, "collations", "collations", false, "")
	table := mock.ctxt.tables["collations"]
	table.Createsql = "CREATE TABLE collations (`Pct%s` VARCHAR(10) COLLATE utf8mb4_unicode_ci, " +
		"c CHAR(8), b BLOB, e ENUM('a') CHARACTER SET utf8mb4, " +
		"s SET('a') CHARACTER SET utf8mb4, d DATALINK, x BINARY(4), y VARBINARY(8)) COLLATE utf8mb4_general_ci"
	table.Cols = []*ColDef{
		{Name: "pct%s", OriginName: "Pct%s", Typ: plan.Type{Id: int32(types.T_varchar), Scale: types.UTF8MB4BinColumnScale}},
		{Name: "c", Typ: plan.Type{Id: int32(types.T_char), Scale: types.UTF8MB4BinColumnScale}},
		{Name: "b", Typ: plan.Type{Id: int32(types.T_blob)}},
		{Name: "e", Typ: plan.Type{Id: int32(types.T_enum), Enumvalues: "a", EnumCollation: types.EnumCollationUTF8Bin}},
		{Name: "s", Typ: plan.Type{Id: int32(types.T_uint64), Enumvalues: "a", EnumCollation: types.EnumCollationUTF8Bin}},
		{Name: "d", Typ: plan.Type{Id: int32(types.T_datalink)}},
		{Name: "x", Typ: plan.Type{Id: int32(types.T_binary)}},
		{Name: "y", Typ: plan.Type{Id: int32(types.T_varbinary)}},
	}
	require.Equal(t, "case col.attname when 'Pct%s' then 'utf8mb4_unicode_ci' when 'c' then 'utf8mb4_general_ci' when 'e' then 'utf8mb4_bin' when 's' then 'utf8mb4_bin' else null end",
		showColumnCollationSQL(t.Context(), table))
	built, err := runOneStmt(mock, t, "show full columns from collations")
	require.NoError(t, err)
	require.True(t, queryContainsStringLiteral(built.GetQuery(), "Pct%s"))
	require.True(t, queryContainsStringLiteral(built.GetQuery(), "utf8mb4_unicode_ci"))

	table.Createsql = "CREATE TABLE collations (`Pct%s` VARCHAR(10), c CHAR(8), b BLOB, e ENUM('a'))"
	table.Cols[1].Typ.Scale = 0
	table.Cols[3].Typ.EnumCollation = types.EnumCollationGeneralCI
	require.Equal(t, "case col.attname when 'Pct%s' then 'utf8mb4_bin' when 'c' then 'utf8_bin' when 'e' then 'utf8mb4_general_ci' when 's' then 'utf8mb4_bin' else null end",
		showColumnCollationSQL(t.Context(), table))

	table.Createsql = "CREATE TABLE collations LIKE source"
	table.EnumUnsupportedDefault = &plan.EnumUnsupportedDefault{Collation: "utf8mb4_0900_ai_ci"}
	require.Contains(t, showColumnCollationSQL(t.Context(), table), "when 'c' then 'utf8mb4_0900_ai_ci'")
}

func TestShowColumnsANSIQuotesCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	addMockShowTable(t, mock, "ansi_collations", "ansi_collations", false, "")
	table := mock.ctxt.tables["ansi_collations"]
	table.Cols = []*ColDef{{Name: "pct%s", Typ: plan.Type{Id: int32(types.T_varchar)}}}

	for _, tc := range []struct{ mode, column string }{
		{"ordinary", "`pct%s` VARCHAR(10) COLLATE utf8mb4_unicode_ci"},
		{"ansi_quotes", `"pct%s" VARCHAR(10) COLLATE utf8mb4_unicode_ci`},
		{"no_backslash_escapes", "`pct%s` VARCHAR(10) COLLATE utf8mb4_unicode_ci COMMENT 'x\\'"},
		{"ansi_quotes_no_backslash_escapes", `"pct%s" VARCHAR(10) COLLATE utf8mb4_unicode_ci COMMENT 'x\'`},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			table.Createsql = "CREATE TABLE ansi_collations (" + tc.column + ")"
			built, err := runOneStmt(mock, t, "show full columns from ansi_collations")
			require.NoError(t, err)
			require.True(t, queryContainsStringLiteral(built.GetQuery(), "pct%s"))
			require.True(t, queryContainsStringLiteral(built.GetQuery(), "utf8mb4_unicode_ci"))
		})
	}
}

func TestShowCreateDeclaredColumnCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE replay_collation (c VARCHAR(10) COLLATE utf8mb4_unicode_ci, " +
		"same_default VARCHAR(10) COLLATE UTF8MB4_GENERAL_CI, implicit VARCHAR(10)) " +
		"DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci"
	built, err := runOneStmt(mock, t, ddl)
	require.NoError(t, err)
	table := built.GetDdl().GetCreateTable().GetTableDef()
	table.Createsql = ddl

	rendered, parsed, err := constructShowCreateTableSQL(&mock.ctxt, table, nil)
	require.NoError(t, err)
	defer parsed.Free()
	require.Contains(t, rendered, "`c` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
	require.Contains(t, rendered, "`same_default` varchar(10) DEFAULT NULL")
	require.Contains(t, rendered, "`implicit` varchar(10) DEFAULT NULL")
	require.Contains(t, rendered, "DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")

	replayed, err := BuildPlan(&mock.ctxt, parsed, false)
	require.NoError(t, err)
	replayedTable := replayed.GetDdl().GetCreateTable().GetTableDef()
	replayedTable.Createsql = rendered
	require.Equal(t, "case col.attname when 'c' then 'utf8mb4_unicode_ci' when 'same_default' then 'utf8mb4_general_ci' when 'implicit' then 'utf8mb4_general_ci' else null end",
		showColumnCollationSQL(t.Context(), replayedTable))
}

func TestShowCreateImplicitTableCollationReplay(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = `CREATE TABLE ansi_collation (a VARCHAR(16) COLLATE utf8mb4_general_ci, "pct%s" VARCHAR(16) COLLATE utf8mb4_unicode_ci, plain VARCHAR(16))`
	source, err := mysql.ParseOneWithSQLMode(t.Context(), ddl, 1, "ANSI_QUOTES")
	require.NoError(t, err)
	defer source.Free()
	built, err := BuildPlan(&mock.ctxt, source, false)
	require.NoError(t, err)
	table := built.GetDdl().GetCreateTable().GetTableDef()
	table.Createsql = ddl
	require.Equal(t, uint32(types.EnumCollationUTF8Bin), table.DefaultCharset)

	rendered, parsed, err := constructShowCreateTableSQL(&mock.ctxt, table, nil)
	require.NoError(t, err)
	defer parsed.Free()
	require.True(t, strings.HasSuffix(rendered, ") DEFAULT CHARACTER SET utf8mb4"), rendered)
	require.Contains(t, rendered, "`a` varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci")
	require.Contains(t, rendered, "`plain` varchar(16) DEFAULT NULL")
	require.Contains(t, rendered, "`pct%s` varchar(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")

	replayed, err := BuildPlan(&mock.ctxt, parsed, false)
	require.NoError(t, err)
	replayedTable := replayed.GetDdl().GetCreateTable().GetTableDef()
	replayedTable.Createsql = rendered
	require.Equal(t, "case col.attname when 'a' then 'utf8mb4_general_ci' when 'pct%s' then 'utf8mb4_unicode_ci' when 'plain' then 'utf8_bin' else null end",
		showColumnCollationSQL(t.Context(), table))
	require.Equal(t, showColumnCollationSQL(t.Context(), table),
		showColumnCollationSQL(t.Context(), replayedTable))
	require.False(t, hasExplicitUTF8MB4Bin(&FindColumn(replayedTable.Cols, "plain").Typ))

	truncateDDL, _, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, table)
	require.NoError(t, err)
	require.NotContains(t, truncateDDL, "DEFAULT CHARACTER SET")
	replacement, err := buildTestCreateTableStmt(mock, truncateDDL)
	require.NoError(t, err)
	replacement.Createsql = truncateDDL
	require.Equal(t, showColumnCollationSQL(t.Context(), table), showColumnCollationSQL(t.Context(), replacement))
}

// #36954: SHOW CREATE must distinguish a bytewise default from an
// explicitly selected utf8mb4_bin, which ignores trailing spaces.
func TestShowCreateTextEqualityReplay(t *testing.T) {
	for _, tc := range []struct {
		name, options string
		padSpace      bool
	}{
		{"implicit", "", false},
		{"charset only", " DEFAULT CHARSET=utf8mb4", false},
		{"explicit bin", " COLLATE=utf8mb4_bin", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ddl := "CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(16), c CHAR(8), note TEXT, " +
				"b VARCHAR(16) COLLATE utf8mb4_bin, e ENUM('x','y'), UNIQUE KEY uk (v))" + tc.options
			var first string
			for i := 0; i < 2; i++ {
				table, err := buildTestCreateTableStmt(mock, ddl)
				require.NoError(t, err)
				table.Createsql = ddl
				require.Equal(t, uint32(types.EnumCollationUTF8Bin), table.DefaultCharset)
				for _, name := range []string{"v", "c", "note"} {
					require.Equal(t, tc.padSpace, hasExplicitUTF8MB4Bin(&FindColumn(table.Cols, name).Typ), name)
				}
				require.True(t, hasExplicitUTF8MB4Bin(&FindColumn(table.Cols, "b").Typ))
				rendered, stmt, err := constructShowCreateTableSQL(&mock.ctxt, table, nil)
				require.NoError(t, err)
				stmt.Free()
				if i == 0 {
					first = rendered
				} else {
					require.Equal(t, first, rendered)
				}
				ddl = rendered
			}
		})
	}
}

func TestShowCreateGeneralCIServerReplay(t *testing.T) {
	mock := NewMockOptimizer(false)
	server := "utf8mb4_general_ci"
	mock.ctxt.ResolveVariableFunc = func(name string, _, _ bool) (any, error) {
		if name == "collation_server" {
			return server, nil
		}
		return (&MockCompilerContext{}).ResolveVariable(name, true, false)
	}

	proc := testutil.NewProcess(t)
	defer proc.Free()
	input := batch.NewWithSize(1)
	defer input.Clean(proc.Mp())
	input.Vecs[0] = vector.NewVec(types.T_varchar.ToType())
	for _, s := range [][]byte{[]byte("a"), []byte("a "), nil, []byte("a\t"), []byte("A")} {
		require.NoError(t, vector.AppendBytes(input.Vecs[0], s, s == nil, proc.Mp()))
	}
	input.SetRowCount(input.Vecs[0].Length())

	ddl := "CREATE TABLE t (v VARCHAR(16), b VARCHAR(16) COLLATE utf8mb4_bin, " +
		"g VARCHAR(16) COLLATE utf8mb4_general_ci, e ENUM('x','y'), s SET('x','y'))"
	for i := 0; i < 2; i++ {
		table, err := buildTestCreateTableStmt(mock, ddl)
		require.NoError(t, err)
		table.Createsql = ddl
		require.EqualValues(t, types.EnumCollationGeneralCI, table.DefaultCharset)
		for _, name := range []string{"e", "s"} {
			require.EqualValues(t, types.EnumCollationGeneralCI, FindColumn(table.Cols, name).Typ.EnumCollation)
		}
		assert.Contains(t, showColumnCollationSQL(t.Context(), table), "when 'v' then 'utf8_bin'")
		bound, _ := bindTableTextColumns(t.Context(), table)
		for name, want := range map[string][]int{"v": {1}, "b": {1, 2}, "g": {1, 2, 5}} {
			col := GetColExpr(FindColumn(bound.Cols, name).Typ, 0, 0)
			args, err := rewriteEnumTextComparison(t.Context(), "=", []*Expr{col, makePlan2StringConstExprWithType("a")}, nil, nil)
			require.NoError(t, err)
			pred, err := BindFuncExprImplByPlanExpr(t.Context(), "=", args)
			require.NoError(t, err)
			eval, err := colexec.NewExpressionExecutor(proc, pred)
			require.NoError(t, err)
			defer eval.Free()
			out, err := eval.Eval(proc, []*batch.Batch{input}, nil)
			require.NoError(t, err)
			require.True(t, out.IsNull(2))
			var ids []int
			for row := 0; row < input.RowCount(); row++ {
				if !out.IsNull(uint64(row)) && vector.GetFixedAtWithTypeCheck[bool](out, row) {
					ids = append(ids, row+1)
				}
			}
			require.Equal(t, want, ids, name)
		}
		rendered, stmt, err := constructShowCreateTableSQL(&mock.ctxt, table, nil)
		require.NoError(t, err)
		stmt.Free()
		if i == 1 {
			require.Equal(t, ddl, rendered)
		}
		// The replay must not depend on the destination's server default.
		server = "utf8mb4_bin"
		ddl = rendered
	}
}

func TestShowCreateDeclaredTableCollationReplay(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE replay_default (c VARCHAR(10), bin VARCHAR(10) COLLATE utf8mb4_bin) COLLATE=utf8mb4_unicode_ci"
	built, err := runOneStmt(mock, t, ddl)
	require.NoError(t, err)
	table := built.GetDdl().GetCreateTable().GetTableDef()
	table.Createsql = ddl

	rendered, parsed, err := constructShowCreateTableSQL(&mock.ctxt, table, nil)
	require.NoError(t, err)
	defer parsed.Free()
	require.True(t, strings.HasSuffix(rendered, ") DEFAULT COLLATE `utf8mb4_unicode_ci`"), rendered)
	require.Contains(t, rendered, "`bin` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")

	replayed, err := BuildPlan(&mock.ctxt, parsed, false)
	require.NoError(t, err)
	replayedTable := replayed.GetDdl().GetCreateTable().GetTableDef()
	replayedTable.Createsql = rendered
	require.Equal(t, "case col.attname when 'c' then 'utf8mb4_unicode_ci' when 'bin' then 'utf8mb4_bin' else null end",
		showColumnCollationSQL(t.Context(), replayedTable))
}

func TestStrToDateRuntimeFormatType(t *testing.T) {
	mock := NewMockOptimizer(false)
	for _, tc := range []struct {
		sql   string
		typ   types.T
		scale int32
	}{
		{"select str_to_date(n_name, n_comment) from nation", types.T_datetime, 6},
		{"select str_to_date(n_name, '%Y-%m-%d') from nation", types.T_date, 0},
	} {
		logicPlan, err := runOneStmt(mock, t, tc.sql)
		require.NoError(t, err)
		query := logicPlan.GetQuery()
		project := query.Nodes[query.Steps[len(query.Steps)-1]].ProjectList
		require.Len(t, project, 1)
		require.Equal(t, int32(tc.typ), project[0].Typ.Id)
		require.Equal(t, tc.scale, project[0].Typ.Scale)
	}
}

func TestTruncatePreservesCharsetOnlyColumnCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE charset_only (c VARCHAR(8) CHARACTER SET utf8mb4, b VARCHAR(8) COLLATE utf8mb4_bin, a VARCHAR(8)) COLLATE=utf8mb4_general_ci"
	table, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	table.Createsql = ddl
	require.True(t, hasExplicitUTF8MB4Bin(&FindColumn(table.Cols, "c").Typ))
	require.Equal(t, types.EnumCollationGeneralCI, FindColumn(table.Cols, "a").Typ.EnumEncoding)
	const expected = "case col.attname when 'c' then 'utf8mb4_bin' when 'b' then 'utf8mb4_bin' when 'a' then 'utf8mb4_general_ci' else null end"
	require.Equal(t, expected, showColumnCollationSQL(t.Context(), table))
	truncateDDL, _, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, table)
	require.NoError(t, err)
	require.Contains(t, truncateDDL, "`c` varchar(8) CHARACTER SET utf8mb4 DEFAULT NULL")
	replacement, err := buildTestCreateTableStmt(mock, truncateDDL)
	require.NoError(t, err)
	replacement.Createsql = truncateDDL
	require.Equal(t, expected, showColumnCollationSQL(t.Context(), replacement))
}

func TestCreateTableLikePreservesTextCollation(t *testing.T) {
	for _, ddl := range []string{
		"CREATE TABLE collation_source (a VARCHAR(16) COLLATE utf8mb4_general_ci, b VARCHAR(16) COLLATE utf8mb4_unicode_ci, c VARCHAR(16))",
		"CREATE TABLE collation_source (c VARCHAR(16))",
		"CREATE TABLE collation_source (b VARCHAR(8) COLLATE utf8_bin, g VARCHAR(8) COLLATE utf8_general_ci, u VARCHAR(8) COLLATE utf8_unicode_ci, mb3 VARCHAR(8) COLLATE utf8mb3_bin) COLLATE=utf8mb4_general_ci",
		"CREATE TABLE collation_source (c VARCHAR(16) CHARACTER SET utf8mb4) COLLATE=utf8mb4_general_ci",
	} {
		t.Run(ddl, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			source, err := buildTestCreateTableStmt(mock, ddl)
			require.NoError(t, err)
			source.Createsql = ddl
			mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
			mock.ctxt.tables[source.Name] = source
			const likeSQL = "CREATE TABLE collation_copy LIKE collation_source"
			stmt, err := mysql.ParseOne(t.Context(), likeSQL, 1)
			require.NoError(t, err)
			defer stmt.Free()
			p, err := BuildPlan(&rootSQLCompilerContext{MockCompilerContext: &mock.ctxt, rootSQL: likeSQL}, stmt, false)
			require.NoError(t, err)
			target := p.GetDdl().GetCreateTable().GetTableDef()
			for _, def := range target.Defs {
				for _, prop := range def.GetProperties().GetProperties() {
					if prop.Key == catalog.SystemRelAttr_CreateSQL {
						target.Createsql = prop.Value
					}
				}
			}
			require.NotEmpty(t, target.Createsql)
			require.NotContains(t, strings.ToLower(target.Createsql), " like ")
			require.Equal(t, showColumnCollationSQL(t.Context(), source), showColumnCollationSQL(t.Context(), target))
		})
	}
}

func TestTruncatePreservesExplicitUTF8BinAlias(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE t (c VARCHAR(8) COLLATE utf8_bin) COLLATE=utf8mb4_general_ci"
	source, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	source.Createsql = ddl
	rebuiltSQL, _, err := ConstructCreateTableSQLForTruncate(&mock.ctxt, source)
	require.NoError(t, err)
	require.Contains(t, rebuiltSQL, "COLLATE utf8_bin")
	rebuilt, err := buildTestCreateTableStmt(mock, rebuiltSQL)
	require.NoError(t, err)
	rebuilt.Createsql = rebuiltSQL
	require.Equal(t, "case col.attname when 'c' then 'utf8_bin' else null end",
		showColumnCollationSQL(t.Context(), rebuilt))
}

func TestAlterCopyPreservesDeclaredTableCollation(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE t (c VARCHAR(8) CHARACTER SET utf8mb4) COLLATE=utf8mb4_general_ci"
	source, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	source.Createsql = ddl
	mock.ctxt.objects[source.Name] = &plan.ObjectRef{SchemaName: "tpch", ObjName: source.Name}
	mock.ctxt.tables[source.Name] = source
	p, err := runOneStmt(mock, t, "ALTER TABLE t ADD COLUMN n VARCHAR(8), ALGORITHM=COPY")
	require.NoError(t, err)
	copySQL := p.GetDdl().GetAlterTable().CreateTmpTableSql
	require.Contains(t, copySQL, "`c` varchar(8) CHARACTER SET utf8mb4 DEFAULT NULL")
	rebuilt, err := buildTestCreateTableStmt(mock, copySQL)
	require.NoError(t, err)
	rebuilt.Createsql = copySQL
	require.True(t, hasExplicitUTF8MB4Bin(&FindColumn(rebuilt.Cols, "c").Typ))
	require.Equal(t, types.EnumCollationGeneralCI, FindColumn(rebuilt.Cols, "n").Typ.EnumEncoding)
	require.Equal(t, "case col.attname when 'c' then 'utf8mb4_bin' when 'n' then 'utf8mb4_general_ci' else null end",
		showColumnCollationSQL(t.Context(), rebuilt))
}

func TestShowCreateGeneratedIdentifiersWithoutBackslashEscapes(t *testing.T) {
	mock := NewMockOptimizer(false)
	const ddl = "CREATE TABLE t (`a b` VARCHAR(8), g VARCHAR(20) AS (concat(`a b`, '\\\\')) STORED)"
	source, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	mock.ctxt.SetSqlModeOverride("ANSI_QUOTES,NO_BACKSLASH_ESCAPES")
	show, stmt, err := constructShowCreateTableSQL(&mock.ctxt, source, nil)
	require.NoError(t, err)
	defer stmt.Free()
	require.Contains(t, show, "concat(`a b`, '\\')")
	built, err := BuildPlan(mock.CurrentContext(), stmt, false)
	require.NoError(t, err)
	got := FindColumn(built.GetDdl().GetCreateTable().GetTableDef().Cols, "g")
	require.Equal(t, FindColumn(source.Cols, "g").GeneratedCol.Expr, got.GeneratedCol.Expr)
}

func TestStrToDateMixedTimestampPrecision(t *testing.T) {
	const format = "%Y-%m-%d %H:%i:%s.%f"
	proc := testutil.NewProcess(t)
	defer proc.Free()
	proc.GetSessionInfo().TimeZone = time.UTC

	tsType := types.T_timestamp.ToTypeWithScale(0)
	textType := types.T_varchar.ToType()
	input := batch.NewWithSize(3)
	defer input.Clean(proc.Mp())
	input.SetRowCount(2)
	input.Vecs[0], input.Vecs[1], input.Vecs[2] = vector.NewVec(tsType), vector.NewVec(textType), vector.NewVec(textType)
	for i, text := range []string{"2024-02-29 13:14:15.123456", "2024-02-29 13:14:15.900001"} {
		stamp, err := types.ParseTimestamp(time.UTC, []string{"2024-02-29 13:14:15", "2024-02-29 13:14:16"}[i], 0)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(input.Vecs[0], stamp, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(text), false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(input.Vecs[2], []byte(format), false, proc.Mp()))
	}
	params, err := vector.NewConstBytes(textType, []byte(format), 1, proc.Mp())
	require.NoError(t, err)
	defer params.Free(proc.Mp())
	proc.SetPrepareParams(params)

	ts := GetColExpr(makePlan2Type(&tsType), 0, 0)
	parsed := func(value, pattern *Expr) *Expr {
		t.Helper()
		result, err := BindFuncExprImplByPlanExpr(t.Context(), "str_to_date", []*Expr{value, pattern})
		require.NoError(t, err)
		require.Equal(t, int32(6), result.Typ.Scale)
		return result
	}
	columnFormat := parsed(GetColExpr(makePlan2Type(&textType), 0, 1), GetColExpr(makePlan2Type(&textType), 0, 2))
	parameterFormat := parsed(makePlan2StringConstExprWithType("2024-02-29 13:14:15.900001"),
		&Expr{Typ: makeSimplePlan2Type(types.T_any), Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}})
	for _, operand := range []struct {
		name  string
		value *Expr
	}{
		{"column format", columnFormat},
		{"format parameter", parameterFormat},
	} {
		for _, tc := range []struct {
			name, op string
			args     []*Expr
			rawPos   int
			want     []bool
		}{
			{"equality", "=", []*Expr{ts, operand.value}, 0, []bool{false, false}},
			{"reversed equality", "=", []*Expr{operand.value, ts}, 1, []bool{false, false}},
			{"null-safe equality", "<=>", []*Expr{ts, operand.value}, 0, []bool{false, false}},
			{"reversed null-safe equality", "<=>", []*Expr{operand.value, ts}, 1, []bool{false, false}},
			{"ordering", "<", []*Expr{ts, operand.value}, 0, []bool{true, false}},
			{"reversed ordering", "<", []*Expr{operand.value, ts}, 1, []bool{false, true}},
			{"between", "between", []*Expr{ts, operand.value, DeepCopyExpr(operand.value)}, 0, []bool{false, false}},
			{"reversed between", "between", []*Expr{operand.value, ts, DeepCopyExpr(ts)}, 1, []bool{false, false}},
		} {
			t.Run(operand.name+"/"+tc.name, func(t *testing.T) {
				predicate, err := BindFuncExprImplByPlanExpr(t.Context(), tc.op, tc.args)
				require.NoError(t, err)
				require.True(t, function.IsFullPrecisionTemporalComparison(predicate.GetF().Func.Obj), predicate)
				require.Same(t, ts, predicate.GetF().Args[tc.rawPos])
				if operand.name == "format parameter" && tc.name == "equality" {
					// Unfolded STR_TO_DATE carries row-scoped diagnostics and must stay
					// out of scan-bound index lookups; a warning-free folded literal still qualifies.
					require.False(t, serializedIndexComparisonUsable(predicate.GetF(), ts.Typ))
					foldedLiteral, err := ConstantFold(
						batch.EmptyForConstFoldBatch,
						parsed(makePlan2StringConstExprWithType("2024-02-29 13:14:15.900001"), makePlan2StringConstExprWithType(format)),
						proc,
						false,
						true,
					)
					require.NoError(t, err)
					require.NotNil(t, foldedLiteral.GetLit())
					foldedPred, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{ts, foldedLiteral})
					require.NoError(t, err)
					require.True(t, serializedIndexComparisonUsable(foldedPred.GetF(), ts.Typ))
				}
				eval, err := colexec.NewExpressionExecutor(proc, predicate)
				require.NoError(t, err)
				defer eval.Free()
				out, err := eval.Eval(proc, []*batch.Batch{input}, nil)
				require.NoError(t, err)
				for i, want := range tc.want {
					require.False(t, out.IsNull(uint64(i)))
					require.Equal(t, want, vector.GetFixedAtWithTypeCheck[bool](out, i))
				}
			})
		}
	}

	// A persisted cross-type equality in released slot 0 still rounds to
	// TIMESTAMP(0). Its executable meaning is part of the catalog contract.
	fresh, err := BindFuncExprImplByPlanExpr(t.Context(), "=", []*Expr{ts, columnFormat})
	require.NoError(t, err)
	legacy := DeepCopyExpr(fresh)
	slotZero, err := function.GetFunctionByNameWithOverload(t.Context(), "=", []types.Type{tsType, tsType}, 0)
	require.NoError(t, err)
	legacy.GetF().Func.Obj = slotZero.GetEncodedOverloadID()
	legacy.GetF().Args[1] = columnFormat
	eval, err := colexec.NewExpressionExecutor(proc, legacy)
	require.NoError(t, err)
	defer eval.Free()
	out, err := eval.Eval(proc, []*batch.Batch{input}, nil)
	require.NoError(t, err)
	require.True(t, vector.GetFixedAtWithTypeCheck[bool](out, 0))
	require.True(t, vector.GetFixedAtWithTypeCheck[bool](out, 1))
}

func TestTruncateReplaysCatalogIndexVisibility(t *testing.T) {
	mock := NewMockOptimizer(false)
	source, err := buildTestCreateTableStmt(mock, "create table t (id int primary key, v int, index ix(v) invisible, index iy(v))")
	require.NoError(t, err)
	require.Len(t, source.Indexes, 2)
	require.False(t, source.Indexes[0].Visible)
	require.True(t, source.Indexes[1].Visible)

	// Emulate ALTER INDEX changing the catalog visibility of a legacy index.
	ddl, _, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), source, "iy")
	require.NoError(t, err)
	replacement, err := buildTestCreateTableStmt(mock, ddl)
	require.NoError(t, err)
	require.True(t, replacement.Indexes[0].Visible)
	require.False(t, replacement.Indexes[1].Visible)
}

func TestTimestampTextComparisonPrecision(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	zone := time.FixedZone("UTC+08", 8*60*60)
	proc.GetSessionInfo().TimeZone = zone
	tsType, textType := types.T_timestamp.ToTypeWithScale(0), types.T_varchar.ToType()
	input := batch.NewWithSize(2)
	defer input.Clean(proc.Mp())
	input.SetRowCount(2)
	input.Vecs[0], input.Vecs[1] = vector.NewVec(tsType), vector.NewVec(textType)
	const aboveHalf = "2024-02-29 13:14:15.900001"
	for i, text := range []string{"2024-02-29 13:14:15.123456", aboveHalf} {
		stamp, err := types.ParseTimestamp(zone, []string{"2024-02-29 13:14:15", "2024-02-29 13:14:16"}[i], 0)
		require.NoError(t, err)
		require.NoError(t, vector.AppendFixed(input.Vecs[0], stamp, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(text), false, proc.Mp()))
	}
	params, err := vector.NewConstBytes(textType, []byte(aboveHalf), 1, proc.Mp())
	require.NoError(t, err)
	defer params.Free(proc.Mp())
	proc.SetPrepareParams(params)
	ts := GetColExpr(makePlan2Type(&tsType), 0, 0)
	eval := func(t *testing.T, predicate *Expr, want []bool) {
		t.Helper()
		exec, err := colexec.NewExpressionExecutor(proc, predicate)
		require.NoError(t, err)
		defer exec.Free()
		out, err := exec.Eval(proc, []*batch.Batch{input}, nil)
		require.NoError(t, err)
		for i, expected := range want {
			require.False(t, out.IsNull(uint64(i)))
			require.Equal(t, expected, vector.GetFixedAtWithTypeCheck[bool](out, i))
		}
	}
	for _, input := range []struct {
		name string
		term *Expr
	}{
		{"column", GetColExpr(makePlan2Type(&textType), 0, 1)},
		{"parameter", &Expr{Typ: makeSimplePlan2Type(types.T_any), Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}}}},
		{"folded", makePlan2StringConstExprWithType(aboveHalf)},
	} {
		for _, tc := range []struct {
			op   string
			args []*Expr
			raw  int
			want []bool
		}{
			{"=", []*Expr{ts, input.term}, 0, []bool{false, false}},
			{"=", []*Expr{input.term, ts}, 1, []bool{false, false}},
			{"<=>", []*Expr{ts, input.term}, 0, []bool{false, false}},
			{"<=>", []*Expr{input.term, ts}, 1, []bool{false, false}},
			{"<", []*Expr{ts, input.term}, 0, []bool{true, false}},
			{"<", []*Expr{input.term, ts}, 1, []bool{false, true}},
			{"between", []*Expr{ts, input.term, input.term}, 0, []bool{false, false}},
			{"between", []*Expr{input.term, ts, ts}, 1, []bool{false, false}},
		} {
			direction := []string{"timestamp first", "text first"}[tc.raw]
			t.Run(input.name+"/"+tc.op+"/"+direction, func(t *testing.T) {
				predicate, err := BindFuncExprImplByPlanExpr(t.Context(), tc.op, tc.args)
				require.NoError(t, err)
				fn := predicate.GetF()
				require.True(t, function.IsFullPrecisionTemporalComparison(fn.Func.Obj))
				require.Same(t, ts, fn.Args[tc.raw])
				if tc.op == "=" && input.name != "column" {
					require.True(t, serializedIndexComparisonUsable(fn, ts.Typ))
				}
				if input.name == "folded" {
					predicate, err = ConstantFold(batch.EmptyForConstFoldBatch, predicate, proc, true, false)
					require.NoError(t, err)
				}
				for i, arg := range predicate.GetF().Args {
					if arg.GetCol() != nil {
						continue
					}
					require.EqualValues(t, types.T_timestamp, arg.Typ.Id)
					require.EqualValues(t, 6, arg.Typ.Scale)
					if input.name == "folded" {
						bound, err := types.ParseTimestamp(zone, aboveHalf, 6)
						require.NoError(t, err)
						require.Equal(t, int64(bound), arg.GetLit().GetTimestampval())
					} else {
						require.NotNil(t, predicate.GetF().Args[i].GetF())
					}
				}
				eval(t, predicate, tc.want)
			})
		}
	}
	legacyCtx := context.WithValue(t.Context(), legacyTemporalComparisonBindingKey{}, true)
	legacy, err := BindFuncExprImplByPlanExpr(legacyCtx, "=", []*Expr{ts, GetColExpr(makePlan2Type(&textType), 0, 1)})
	require.NoError(t, err)
	require.False(t, function.IsFullPrecisionTemporalComparison(legacy.GetF().Func.Obj))
	require.Zero(t, legacy.GetF().Args[1].Typ.Scale)
	eval(t, legacy, []bool{true, true})
}

type indexVisibilityTestContext struct {
	CompilerContext
	invisible []string
}

func (ctx *indexVisibilityTestContext) ResolveInvisibleIndexNames(*ObjectRef, *Snapshot) ([]string, error) {
	return ctx.invisible, nil
}

func TestShowAndLikeUseCatalogIndexVisibility(t *testing.T) {
	mock := NewMockOptimizer(false)
	const sql = "create table source_t (id int primary key, v int, index ix(v) invisible, index iy(v))"
	source, err := buildTestCreateTableStmt(mock, sql)
	require.NoError(t, err)
	source.Createsql = sql
	// Released definitions left both protobuf booleans unset.
	source.Indexes[0].Visible, source.Indexes[1].Visible = false, false
	mock.ctxt.tables["source_t"] = source
	mock.ctxt.objects["source_t"] = &ObjectRef{Obj: 42, SchemaName: "tpch", ObjName: "source_t"}
	ctx := &indexVisibilityTestContext{CompilerContext: mock.CurrentContext(), invisible: []string{"ix"}}
	hashSQL, err := ConstructCreateTableSQLForSchemaHash(source)
	require.NoError(t, err)
	require.NotContains(t, hashSQL, "INVISIBLE")

	visible := false
	verify := func() {
		t.Helper()
		show, err := mysql.ParseOne(t.Context(), "show create table source_t", 1)
		require.NoError(t, err)
		defer show.Free()
		built, err := BuildPlan(ctx, show, false)
		require.NoError(t, err)
		require.Equal(t, !visible, strings.Contains(built.GetQuery().String(), "INVISIBLE"))

		like, err := mysql.ParseOne(t.Context(), "create table clone_t like source_t", 1)
		require.NoError(t, err)
		defer like.Free()
		built, err = BuildPlan(ctx, like, false)
		require.NoError(t, err)
		indexes := built.GetDdl().GetCreateTable().GetTableDef().Indexes
		require.Len(t, indexes, 2)
		require.Equal(t, visible, indexes[0].Visible)
		require.True(t, indexes[1].Visible)
	}
	verify()

	alter, err := runOneStmt(mock, t, "alter table source_t alter index ix visible")
	require.NoError(t, err)
	require.True(t, alter.GetDdl().GetAlterTable().Actions[0].GetAlterIndex().GetVisible())
	ctx.invisible, visible = nil, true
	verify()
}

func TestShowAndTruncatePreserveDeclaredTextCollations(t *testing.T) {
	mock := NewMockOptimizer(false)
	build := func(ddl string) *TableDef {
		t.Helper()
		stmt, err := mysql.ParseOne(t.Context(), ddl, 1)
		require.NoError(t, err)
		defer stmt.Free()
		built, err := BuildPlan(mock.CurrentContext(), stmt, false)
		require.NoError(t, err)
		def := built.GetDdl().GetCreateTable().GetTableDef()
		def.Createsql = stmt.(*tree.CreateTable).ReplaySQL()
		return def
	}
	source := build("create table source_t (a varchar(10) collate utf8mb4_spanish_ci, b varchar(10) collate utf8mb4_general_ci)")
	want := map[string]string{"a": "utf8mb4_spanish_ci", "b": "utf8mb4_general_ci"}
	initial, _ := declaredColumnCollations(t.Context(), source)
	require.Equal(t, want, initial)
	show, stmt, err := constructShowCreateTableSQL(mock.CurrentContext(), source, nil)
	require.NoError(t, err)
	defer stmt.Free()
	truncate, _, err := ConstructCreateTableSQLForTruncate(mock.CurrentContext(), source)
	require.NoError(t, err)
	for _, ddl := range []string{show, truncate} {
		got, _ := declaredColumnCollations(t.Context(), build(ddl))
		require.Equal(t, want, got)
	}
}

func TestEffectiveColumnCollation(t *testing.T) {
	stmt, err := mysql.ParseOne(t.Context(), "create table source_t (body varchar(80), exact_body varchar(80) collate utf8mb4_bin) default character set utf8mb4 collate utf8mb4_0900_ai_ci", 1)
	require.NoError(t, err)
	defer stmt.Free()
	declared, tableDefault := createColumnCollations(stmt.(*tree.CreateTable))
	require.Equal(t, "utf8mb4_0900_ai_ci", effectiveColumnCollation(declared, tableDefault, "body"))
	require.Equal(t, "utf8mb4_bin", effectiveColumnCollation(declared, tableDefault, "exact_body"))
}

func TestCreateLikePersistsReplayableIndexDeclarations(t *testing.T) {
	for _, tc := range []struct {
		name, indexSQL, indexName, comment string
	}{
		{"spaces", "index ix(n) comment 'two words'", "ix", "two words"},
		{"apostrophe_and_backslashes", "index ix(n) comment 'it''s C:\\\\new\\\\'", "ix", "it's C:\\new\\"},
		{"quoted_name", "index `ix space`(n)", "ix space", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ctx := &rootSQLCompilerContext{MockCompilerContext: &mock.ctxt}
			build := func(sql string) *TableDef {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				ctx.rootSQL = sql
				built, err := BuildPlan(ctx, stmt, false)
				require.NoError(t, err)
				return built.GetDdl().GetCreateTable().GetTableDef()
			}
			source := build("create table source_t (id int primary key, n int, v varchar(10) collate utf8mb4_spanish_ci, " + tc.indexSQL + ")")
			source.Createsql = persistedReplayCreateSQL(t, source)
			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "source_t"}

			reopen := func(def *TableDef) *TableDef {
				t.Helper()
				saved := persistedReplayCreateSQL(t, def)
				reopened := build(saved) // Parse the actual catalog CREATE statement.
				reopened.Createsql = saved
				require.Len(t, reopened.Indexes, 1)
				require.Equal(t, tc.indexName, reopened.Indexes[0].IndexName)
				require.Equal(t, tc.comment, reopened.Indexes[0].Comment)
				mock.ctxt.tables["clone_t"] = reopened
				mock.ctxt.objects["clone_t"] = &ObjectRef{SchemaName: "tpch", ObjName: "clone_t"}
				show, err := runOneStmt(mock, t, "show full columns from clone_t")
				require.NoError(t, err)
				require.True(t, queryContainsStringLiteral(show.GetQuery(), "utf8mb4_spanish_ci"))
				return reopened
			}
			clone := reopen(build("create table clone_t like source_t"))
			ddl, _, err := ConstructCreateTableSQLForTruncate(ctx, clone)
			require.NoError(t, err)
			reopen(build(ddl))
		})
	}
}

func TestCreateLikeOmitsForeignKeysAndTruncatePreservesThem(t *testing.T) {
	for _, tc := range []struct {
		name, constraint string
	}{
		{"spaced symbol", "constraint `fk two words` "},
		{"generated symbol", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := NewMockOptimizer(false)
			ctx := &rootSQLCompilerContext{MockCompilerContext: &mock.ctxt}
			build := func(sql string) *TableDef {
				t.Helper()
				stmt, err := mysql.ParseOne(t.Context(), sql, 1)
				require.NoError(t, err)
				defer stmt.Free()
				ctx.rootSQL = sql
				built, err := BuildPlan(ctx, stmt, false)
				require.NoError(t, err)
				return built.GetDdl().GetCreateTable().GetTableDef()
			}
			parent := build("create table parent_t (id int primary key)")
			parent.TblId, parent.DbName = 100, "tpch"
			mock.ctxt.tables["parent_t"] = parent
			mock.ctxt.objects["parent_t"] = &ObjectRef{Obj: 100, ObjName: "parent_t", SchemaName: "tpch"}
			mock.ctxt.id2name[100] = "parent_t"

			source := build("create table source_t (id int primary key, pid int, v varchar(10) collate utf8mb4_spanish_ci, " +
				"index `ix space`(pid) comment 'two words', " + tc.constraint + "foreign key (pid) references parent_t(id))")
			source.Createsql = persistedReplayCreateSQL(t, source)
			mock.ctxt.tables["source_t"] = source
			mock.ctxt.objects["source_t"] = &ObjectRef{ObjName: "source_t", SchemaName: "tpch"}
			require.Len(t, source.Fkeys, 1)
			symbol := source.Fkeys[0].Name
			if tc.constraint == "" {
				require.Regexp(t, "^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", symbol)
			} else {
				require.Equal(t, "fk two words", symbol)
			}

			reopen := func(def *TableDef, withFK bool) *TableDef {
				t.Helper()
				saved := persistedReplayCreateSQL(t, def)
				require.Equal(t, withFK, strings.Contains(saved, "`"+symbol+"`"), saved)
				resolved := build(saved)
				resolved.Createsql, resolved.DbName = saved, "tpch"
				if withFK {
					require.Len(t, resolved.Fkeys, 1)
					require.Equal(t, symbol, resolved.Fkeys[0].Name)
					require.Equal(t, parent.TblId, resolved.Fkeys[0].ForeignTbl)
				} else {
					require.Empty(t, resolved.Fkeys)
				}
				mock.ctxt.tables[def.Name] = resolved
				mock.ctxt.objects[def.Name] = &ObjectRef{ObjName: def.Name, SchemaName: "tpch"}

				full, err := runOneStmt(mock, t, "show full columns from "+def.Name+" like 'v'")
				require.NoError(t, err)
				require.True(t, queryContainsStringLiteral(full.GetQuery(), "utf8mb4_spanish_ci"))
				ddl, stmt, err := constructShowCreateTableSQL(ctx, resolved, nil)
				require.NoError(t, err)
				defer stmt.Free()
				require.Equal(t, withFK, strings.Contains(ddl, "CONSTRAINT `"+symbol+"`"), ddl)
				require.Contains(t, ddl, "`ix space`")
				require.Contains(t, ddl, "COLLATE `utf8mb4_spanish_ci`")
				show, err := runOneStmt(mock, t, "show create table "+def.Name)
				require.NoError(t, err)
				require.True(t, queryContainsStringLiteral(show.GetQuery(), ddl))
				return resolved
			}
			like := reopen(build("create table clone_t like source_t"), false)
			require.Len(t, source.Fkeys, 1, "LIKE must not mutate the source")
			for _, def := range []*TableDef{source, like} {
				ddl, _, err := ConstructCreateTableSQLForTruncate(ctx, def)
				require.NoError(t, err)
				reopen(build(ddl), def == source)
			}
		})
	}
}

func TestDeclaredAutoIncrementSQLModes(t *testing.T) {
	ctx := context.Background()
	require.True(t, declaredAutoIncrement(ctx, `CREATE TABLE "seeded" (id INT AUTO_INCREMENT PRIMARY KEY) AUTO_INCREMENT=500`))
	require.False(t, declaredAutoIncrement(ctx, `CREATE TABLE "seeded" (id INT AUTO_INCREMENT PRIMARY KEY) COMMENT='AUTO_INCREMENT=500'`))
}

func TestShowPluginsResultColumns(t *testing.T) {
	ctx := NewMockOptimizer(false).CurrentContext()
	stmt, err := mysql.ParseOne(ctx.GetContext(), "show plugins", 1)
	require.NoError(t, err)
	defer stmt.Free()
	p, err := BuildPlan(ctx, stmt, false)
	require.NoError(t, err)
	cols := GetResultColumnsFromPlan(p)
	names := make([]string, 0, len(cols))
	for _, col := range cols {
		names = append(names, col.Name)
	}
	require.Equal(t, []string{"Name", "Status", "Type", "Library", "License"}, names)
}
