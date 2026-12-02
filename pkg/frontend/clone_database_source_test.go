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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	pythonudf "github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/stretchr/testify/require"

	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	sqlplan "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
)

// filterCloneDatabaseRoutines keeps independent routine families and omits
// families whose direct or transitive dependencies cannot exist in the target.
// SQL routines whose bodies cannot be inspected are omitted when the source
// has an omitted relation. Supported non-SQL UDFs are opaque but cloneable and
// are preserved after validateCloneUserDefinedFunctions rejects imported
// package bodies. UDF overloads are one family here: call sites do not carry
// enough resolved type information for this metadata pass to distinguish
// overloads safely.
func filterCloneDatabaseRoutines(
	ctx context.Context,
	source cloneDatabaseSource,
	lowerCaseTableNames int64,
) ([]userDefinedFunctionDefinition, []storedProcedureDefinition, error) {
	omissions, err := collectCloneDatabaseOmissionSet(ctx, source, lowerCaseTableNames)
	if err != nil {
		return nil, nil, err
	}
	applyCloneDatabaseOmissionSet(&source, omissions, lowerCaseTableNames)
	return source.userDefinedFuncs, source.storedProcedures, nil
}

func TestCollectCloneDatabaseSourceReusesFKDefinitions(t *testing.T) {
	for _, ts := range []int64{0, 42} {
		t.Run(fmt.Sprint(ts), func(t *testing.T) {
			const database = "source_db"
			ctx := defines.AttachAccountId(t.Context(), 7)
			ses := newFeatureLimitTestSession(t)
			ses.txnCompileCtx = &TxnCompilerContext{}
			ses.txnCompileCtx.SetQueryingSubscription(&plan.SubscriptionMeta{DbName: database, AccountId: 7})
			accounts := &cloneDatabaseAccountResolution{opAccountId: 7, toAccountId: 7}
			spec := ""
			if ts != 0 {
				accounts.snapshot = &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
				spec = fmt.Sprintf(" {MO_TS = %d}", ts)
			}
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result["SELECT 1 FROM mo_catalog.mo_database"+spec+" WHERE datname = 'source_db' AND account_id = 7 LIMIT 1"] = newMrsForCheckDatabase([][]interface{}{{1}})
			listSQL := buildTableInfoListSQL(database, "", ts, 7)
			bh.sql2result[listSQL] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, [][]interface{}{
				{"child", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
				{"parent", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
			})
			for table, ddl := range map[string]string{
				"parent": "create table source_db.parent (id int primary key)",
				"child":  "create table source_db.child (id int primary key, parent_id int, foreign key (parent_id) references source_db.parent(id))",
			} {
				bh.sql2result["show create table `source_db`.`"+table+"`"+spec] = newMrsForRestoreStringRows([]string{"table", "sql"}, [][]interface{}{{table, ddl}})
				bh.sql2result[buildTableInfoListSQL(database, table, ts, 7)] = newMrsForRestoreStringRows([]string{"name", "type", "kind", "view"}, [][]interface{}{{table, "BASE TABLE", catalog.SystemOrdinaryRel, ""}})
			}
			bh.sql2result["select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"+spec+" where db_name = 'source_db'"] = newMrsForRestoreStringRows([]string{"db", "table", "ref_db", "ref_table"}, nil)
			stmt := &tree.CloneDatabase{SrcDatabase: database, DstDatabase: "target_db"}
			source, err := collectCloneDatabaseSource(ctx, ses, bh, stmt, accounts)
			require.NoError(t, err)
			require.Equal(t, []string{genKey(database, "parent"), genKey(database, "child")}, source.sortedFkTbls)
			for _, info := range source.srcTblInfos {
				require.Same(t, info, source.fkTableMap[genKey(database, info.tblName)])
			}
			// One extra snapshot/account-local read establishes database defaults
			// before collecting and sorting the source table definitions.
			require.Len(t, bh.executedSQLs, 6)
			require.Len(t, source.fkTableMap, 2)
			for _, account := range bh.executionAccountIDs {
				require.Equal(t, uint32(7), account)
			}

			t.Run("fresh collection does not reuse the admitted predecessor", func(t *testing.T) {
				next, err := collectCloneDatabaseSource(ctx, ses, bh, stmt, accounts)
				require.NoError(t, err)
				require.Len(t, bh.executedSQLs, 12)
				require.NotSame(t, source.srcTblInfos[0], next.srcTblInfos[0])
				require.Same(t, next.srcTblInfos[0], next.fkTableMap[genKey(database, "child")])
			})
			t.Run("no foreign keys", func(t *testing.T) {
				bh.sql2result["show create table `source_db`.`child`"+spec] = newMrsForRestoreStringRows([]string{"table", "sql"}, [][]interface{}{{"child", "create table source_db.child (id int primary key)"}})
				next, err := collectCloneDatabaseSource(ctx, ses, bh, stmt, accounts)
				require.NoError(t, err)
				require.Len(t, bh.executedSQLs, 18)
				require.Len(t, next.srcTblInfos, 2)
				require.Empty(t, next.sortedFkTbls)
				require.Empty(t, next.fkTableMap)
			})
			t.Run("schema lookup failure is preserved", func(t *testing.T) {
				want := moerr.NewInternalErrorNoCtx("schema lookup failed")
				bh.sql2err["show create table `source_db`.`child`"+spec] = want
				_, err := collectCloneDatabaseSource(ctx, ses, bh, stmt, accounts)
				require.ErrorIs(t, err, want)
			})
		})
	}
}

type accountRecordingBackgroundExec struct {
	*backgroundExecTest
	accountID uint32
}

func (bt *accountRecordingBackgroundExec) Exec(ctx context.Context, sql string) error {
	accountID, err := defines.GetAccountId(ctx)
	if err == nil {
		bt.accountID = accountID
	}
	return bt.backgroundExecTest.Exec(ctx, sql)
}

type erroringBackgroundExec struct {
	*backgroundExecTest
	err error
}

func configureSQLFunctionIdentityLookup(bh *backgroundExecTest, functionID int64) {
	bh.beforeExec = func(sql string) {
		if strings.HasPrefix(sql, "select function_id from mo_catalog.mo_user_defined_function where name = ") {
			bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{{functionID, nil, nil}})
		}
	}
}

func (bt *erroringBackgroundExec) Exec(ctx context.Context, sql string) error {
	if err := bt.backgroundExecTest.Exec(ctx, sql); err != nil {
		return err
	}
	return bt.err
}

func newStoredProcedureMetadataResultSet(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"name", "args", "lang", "body", "sql_mode"} {
		column := &MysqlColumn{}
		column.SetName(name)
		column.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		mrs.AddColumn(column)
	}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func newUserDefinedFunctionMetadataResultSet(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, name := range []string{"name", "args", "retType", "body", "language", "sql_mode"} {
		column := &MysqlColumn{}
		column.SetName(name)
		column.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		mrs.AddColumn(column)
	}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func TestGetStoredProcedureInfosUsesSnapshotAndTenant(t *testing.T) {
	const dbName = "source_db"
	snapshot := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 42},
		Tenant: &plan.SnapshotTenant{TenantID: 7},
	}
	querySQL := "select name, args, lang, body, sql_mode from mo_catalog.mo_stored_procedure {MO_TS = 42} where db = 'source_db' order by name"
	modeSQL := "select attname from mo_catalog.mo_columns {MO_TS = 42} where account_id = 7 and att_database = 'mo_catalog' and att_relname = 'mo_stored_procedure' and attname = 'sql_mode' limit 2"
	base := &backgroundExecTest{}
	base.init()
	base.sql2result[modeSQL] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
	base.sql2result[querySQL] = newStoredProcedureMetadataResultSet([][]interface{}{
		{"p_answer", "[]", "sql", "begin select 42; end", "PIPES_AS_CONCAT"},
	})
	bh := &accountRecordingBackgroundExec{backgroundExecTest: base}

	procedures, err := getStoredProcedureInfos(context.Background(), bh, snapshot, dbName)
	require.NoError(t, err)
	require.Equal(t, uint32(7), bh.accountID)
	require.Equal(t, []storedProcedureDefinition{{
		name:    "p_answer",
		args:    "[]",
		lang:    "sql",
		body:    "begin select 42; end",
		sqlMode: "PIPES_AS_CONCAT",
		dbName:  dbName,
	}}, procedures)

	t.Run("catalog query failure is propagated", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[modeSQL] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
		wantErr := errors.New("stored procedure query failed")
		bh.sql2err[querySQL] = wantErr

		procedures, err := getStoredProcedureInfos(context.Background(), bh, snapshot, dbName)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, procedures)
	})
	t.Run("legacy snapshot has no sql_mode", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[modeSQL] = newMrsForSqlForShowDatabases(nil)
		legacySQL := strings.Replace(querySQL, "sql_mode", "'PIPES_AS_CONCAT'", 1)
		bh.sql2result[legacySQL] = newStoredProcedureMetadataResultSet([][]interface{}{
			{"p_answer", "[]", "sql", "begin select 42; end", "PIPES_AS_CONCAT"},
		})
		procedures, err := getStoredProcedureInfos(context.Background(), bh, snapshot, dbName)
		require.NoError(t, err)
		require.Len(t, procedures, 1)
		require.Equal(t, "PIPES_AS_CONCAT", procedures[0].sqlMode)
		require.Equal(t, []string{modeSQL, legacySQL}, bh.executedSQLs)
	})
}

func TestGetUserDefinedFunctionInfosUsesSnapshotAndTenant(t *testing.T) {
	const dbName = "source_db"
	snapshot := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 42},
		Tenant: &plan.SnapshotTenant{TenantID: 7},
	}
	querySQL := "select name, args, retType, body, language, sql_mode from mo_catalog.mo_user_defined_function {MO_TS = 42} where db = 'source_db' order by name"
	modeSQL := "select attname from mo_catalog.mo_columns {MO_TS = 42} where account_id = 7 and att_database = 'mo_catalog' and att_relname = 'mo_user_defined_function' and attname = 'sql_mode' limit 2"
	base := &backgroundExecTest{}
	base.init()
	base.sql2result[modeSQL] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
	base.sql2result[querySQL] = newUserDefinedFunctionMetadataResultSet([][]interface{}{
		{"f_answer", `[{"name":"arg","type":"int"}]`, "int", "select 42", "sql", "PIPES_AS_CONCAT"},
	})
	bh := &accountRecordingBackgroundExec{backgroundExecTest: base}

	functions, err := getUserDefinedFunctionInfos(context.Background(), bh, snapshot, dbName)
	require.NoError(t, err)
	require.Equal(t, uint32(7), bh.accountID)
	require.Equal(t, []userDefinedFunctionDefinition{{
		name:     "f_answer",
		args:     `[{"name":"arg","type":"int"}]`,
		argTypes: `["int"]`,
		retType:  "int",
		body:     "select 42",
		lang:     "sql",
		sqlMode:  "PIPES_AS_CONCAT",
		dbName:   dbName,
	}}, functions)

	t.Run("catalog query failure is propagated", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[modeSQL] = newMrsForSqlForShowDatabases([][]interface{}{{"sql_mode"}})
		wantErr := errors.New("user defined function query failed")
		bh.sql2err[querySQL] = wantErr

		functions, err := getUserDefinedFunctionInfos(context.Background(), bh, snapshot, dbName)
		require.ErrorIs(t, err, wantErr)
		require.Nil(t, functions)
	})
	t.Run("legacy snapshot has no sql_mode", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[modeSQL] = newMrsForSqlForShowDatabases(nil)
		legacySQL := strings.Replace(querySQL, "sql_mode", "'PIPES_AS_CONCAT'", 1)
		bh.sql2result[legacySQL] = newUserDefinedFunctionMetadataResultSet([][]interface{}{
			{"f_answer", `[{"name":"arg","type":"int"}]`, "int", "select 42", "sql", "PIPES_AS_CONCAT"},
		})
		functions, err := getUserDefinedFunctionInfos(context.Background(), bh, snapshot, dbName)
		require.NoError(t, err)
		require.Len(t, functions, 1)
		require.Equal(t, "PIPES_AS_CONCAT", functions[0].sqlMode)
		require.Equal(t, []string{modeSQL, legacySQL}, bh.executedSQLs)
	})
	t.Run("metadata error prevents routine query", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		wantErr := errors.New("historical column lookup failed")
		bh.sql2err[modeSQL] = wantErr
		_, err := getUserDefinedFunctionInfos(context.Background(), bh, snapshot, dbName)
		require.ErrorIs(t, err, wantErr)
		require.Equal(t, []string{modeSQL}, bh.executedSQLs)
	})
}

func TestUdfCatalogLookupUsesSnapshot(t *testing.T) {
	snapshot := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: 42},
		Tenant: &plan.SnapshotTenant{TenantID: 7},
	}

	queryCtx, sql := udfCatalogLookup(context.Background(), snapshot, "f_snapshot", "source_db")
	accountID, err := defines.GetAccountId(queryCtx)
	require.NoError(t, err)
	require.Equal(t, uint32(7), accountID)
	require.Equal(t,
		`select function_id, args, body, language, rettype, db, modified_time, sql_mode from mo_catalog.mo_user_defined_function {MO_TS = 42} where name = "f_snapshot" and db = "source_db";`,
		sql,
	)

	queryCtx, sql = udfCatalogLookup(context.Background(), nil, "f_live", "live_db")
	_, err = defines.GetAccountId(queryCtx)
	require.Error(t, err)
	require.Equal(t,
		`select function_id, args, body, language, rettype, db, modified_time, sql_mode from mo_catalog.mo_user_defined_function where name = "f_live" and db = "live_db";`,
		sql,
	)
}

func TestPythonRevisionCatalogLookupUsesSameSnapshotForBothTables(t *testing.T) {
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 99}}
	query := pythonRevisionCatalogSQL(snapshot, 41)
	require.Contains(t, query, "from mo_catalog.mo_user_defined_function {MO_TS = 99} f")
	require.Contains(t, query, "join mo_catalog.mo_function_revisions {MO_TS = 99} r")
	require.Contains(t, query, "r.namespace_version = f.namespace_version")
	require.Contains(t, query, "where f.function_id = 41;")

	liveQuery := pythonRevisionCatalogSQL(nil, 41)
	require.Contains(t, liveQuery, "from mo_catalog.mo_user_defined_function f")
	require.Contains(t, liveQuery, "join mo_catalog.mo_function_revisions r")
	require.Contains(t, liveQuery, "r.namespace_version = f.namespace_version")
}

func TestGetCloneDatabaseRoutineInfosRespectsSubscriptionBoundary(t *testing.T) {
	t.Run("database source collects functions and procedures", func(t *testing.T) {
		const dbName = "source_db"
		functionQuerySQL := "select name, args, retType, body, language, sql_mode from mo_catalog.mo_user_defined_function where db = 'source_db' order by name"
		procedureQuerySQL := "select name, args, lang, body, sql_mode from mo_catalog.mo_stored_procedure where db = 'source_db' order by name"
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[functionQuerySQL] = newUserDefinedFunctionMetadataResultSet([][]interface{}{
			{"f_answer", "{}", "int", "select 42", "sql", "PIPES_AS_CONCAT"},
		})
		bh.sql2result[procedureQuerySQL] = newStoredProcedureMetadataResultSet([][]interface{}{
			{"p_answer", "[]", "sql", "begin select 42; end", ""},
		})

		functions, procedures, err := getCloneDatabaseRoutineInfos(context.Background(), bh, nil, dbName, nil)
		require.NoError(t, err)
		require.Equal(t, []userDefinedFunctionDefinition{{
			name:    "f_answer",
			args:    "{}",
			retType: "int",
			body:    "select 42",
			lang:    "sql",
			sqlMode: "PIPES_AS_CONCAT",
			dbName:  dbName,
		}}, functions)
		require.Equal(t, []storedProcedureDefinition{{
			name:   "p_answer",
			args:   "[]",
			lang:   "sql",
			body:   "begin select 42; end",
			dbName: dbName,
		}}, procedures)
		require.Equal(t, []string{functionQuerySQL, procedureQuerySQL}, bh.executedSQLs)
	})

	t.Run("subscription source skips publisher routine catalogs", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()

		functions, procedures, err := getCloneDatabaseRoutineInfos(
			context.Background(),
			bh,
			nil,
			"publisher_db",
			&plan.SubscriptionMeta{DbName: "publisher_db", Tables: "t1"},
		)
		require.NoError(t, err)
		require.Empty(t, functions)
		require.Empty(t, procedures)
		require.Empty(t, bh.executedSQLs)
	})

	t.Run("imported package functions are rejected before target creation", func(t *testing.T) {
		const dbName = "source_db"
		functionQuerySQL := "select name, args, retType, body, language, sql_mode from mo_catalog.mo_user_defined_function where db = 'source_db' order by name"
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[functionQuerySQL] = newUserDefinedFunctionMetadataResultSet([][]interface{}{{
			"f_imported", "{}", "int", `{"handler":"f_imported","import":true,"body":"shared:udf/f_imported.py"}`, "python", "",
		}})

		functions, procedures, err := getCloneDatabaseRoutineInfos(context.Background(), bh, nil, dbName, nil)
		require.ErrorContains(t, err, "imported python function f_imported is not supported")
		require.Nil(t, functions)
		require.Nil(t, procedures)
		require.Equal(t, []string{functionQuerySQL}, bh.executedSQLs)
	})
}

func TestResolveCloneDatabaseRoutineTenantUsesTargetAdministrator(t *testing.T) {
	const targetAccountID = uint32(7)
	query := "select account_name, admin_name from mo_catalog.mo_account where account_id = 7"
	base := &backgroundExecTest{}
	base.init()
	base.sql2result[query] = newMrsForRestoreStringRows(
		[]string{"account_name", "admin_name"}, [][]interface{}{{"acc1", "root1"}},
	)
	bh := &accountRecordingBackgroundExec{backgroundExecTest: base}

	tenant, err := resolveCloneDatabaseRoutineTenant(
		context.Background(), bh, getDefaultAccount(), targetAccountID,
	)
	require.NoError(t, err)
	require.Equal(t, targetAccountID, tenant.GetTenantID())
	require.Equal(t, "acc1", tenant.GetTenant())
	require.Equal(t, "root1", tenant.GetUser())
	require.Equal(t, uint32(accountAdminRoleID), tenant.GetDefaultRoleID())
	require.Equal(t, uint32(sysAccountID), bh.accountID)

	sameAccount := &TenantInfo{Tenant: "acc1", User: "owner", TenantID: targetAccountID}
	got, err := resolveCloneDatabaseRoutineTenant(context.Background(), bh, sameAccount, targetAccountID)
	require.NoError(t, err)
	require.Same(t, sameAccount, got)
	require.Equal(t, []string{query}, bh.executedSQLs)
}

func TestRestoreCloneDatabaseUserDefinedFunctions(t *testing.T) {
	ctx := context.Background()
	tenant := &TenantInfo{User: "root1", DefaultRoleID: accountAdminRoleID}
	function := userDefinedFunctionDefinition{
		name:    "f_answer",
		args:    "{}",
		retType: "int",
		body:    "select 42",
		lang:    "sql",
		sqlMode: "PIPES_AS_CONCAT",
	}

	bh := &backgroundExecTest{}
	bh.init()
	seedAccountUser(bh, 0, "root1")
	bh.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	configureSQLFunctionIdentityLookup(bh, 1)
	require.NoError(t, restoreCloneDatabaseUserDefinedFunctions(ctx, bh, tenant, []userDefinedFunctionDefinition{function}, "target_db"))
	require.Len(t, bh.executedSQLs, 6)
	require.Equal(t, functionRevisionCatalogSchemaCheck, bh.executedSQLs[0])
	require.Contains(t, bh.executedSQLs[2], "insert into mo_catalog.mo_user_defined_function")
	require.Contains(t, bh.executedSQLs[2], "\"f_answer\",2")
	require.Contains(t, bh.executedSQLs[2], "\"target_db\"")
	require.Contains(t, bh.executedSQLs[2], "'root1'")
	require.Contains(t, bh.executedSQLs[3], "select function_id from mo_catalog.mo_user_defined_function")
	require.Contains(t, bh.executedSQLs[4], "insert into mo_catalog.mo_function_revisions")
	require.Contains(t, bh.executedSQLs[5], "update mo_catalog.mo_user_defined_function set active_revision")
	// SQL literal quoting is an implementation detail of EscapeFormat; preserve
	// the behavior under test rather than coupling this regression to its style.
	require.Contains(t, bh.executedSQLs[2], "PIPES_AS_CONCAT")
	require.NotContains(t, bh.executedSQLs, "begin;")

	failingBase := &backgroundExecTest{}
	failingBase.init()
	failingBase.sql2result[functionRevisionCatalogSchemaCheck] = emptyCatalogProbeResult(20)
	wantErr := errors.New("function persistence failed")
	failing := &erroringBackgroundExec{backgroundExecTest: failingBase, err: wantErr}
	require.ErrorIs(t, restoreCloneDatabaseUserDefinedFunctions(ctx, failing, tenant, []userDefinedFunctionDefinition{function}, "target_db"), wantErr)
	require.Len(t, failing.executedSQLs, 1)
}

func TestValidateCloneUserDefinedFunctionsRejectsInertOrMalformedPython(t *testing.T) {
	validPython := pythonCatalogTestBody(t, types.T_int64)
	for _, tc := range []struct {
		name       string
		definition userDefinedFunctionDefinition
		wantError  string
	}{
		{
			name:       "current Python definition is cloneable",
			definition: userDefinedFunctionDefinition{name: "f", lang: "python", body: validPython},
		},
		{
			name:       "old Python demo is rejected",
			definition: userDefinedFunctionDefinition{name: "legacy", lang: "python", body: `{"handler":"f","source":"old"}`},
			wantError:  "unsupported python function legacy",
		},
		{
			name:       "malformed body is rejected",
			definition: userDefinedFunctionDefinition{name: "broken", lang: "python", body: "{"},
			wantError:  "malformed python function broken",
		},
		{
			name:       "imported non SQL function is rejected",
			definition: userDefinedFunctionDefinition{name: "imported", lang: "python", body: `{"import":true}`},
			wantError:  "imported python function imported",
		},
		{
			name:       "SQL definition keeps existing clone behavior",
			definition: userDefinedFunctionDefinition{name: "sql_f", lang: "sql", body: "select 1"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := validateCloneUserDefinedFunctions([]userDefinedFunctionDefinition{tc.definition})
			if tc.wantError == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, tc.wantError)
			}
		})
	}
}

func TestRestoreCloneDatabasePythonRoutineRepublishesTargetArtifact(t *testing.T) {
	ctx := context.Background()
	const accountID = uint32(27)
	tenant := &TenantInfo{User: "root1", TenantID: accountID, DefaultRoleID: accountAdminRoleID}
	body := pythonCatalogTestBody(t, types.T_int64)
	decoded, err := function.DecodePythonRoutineBody(body)
	require.NoError(t, err)
	inputDescriptor, _, _, err := function.PythonSignatureMetadata(decoded.ArgTypes, decoded.ReturnType)
	require.NoError(t, err)
	definition := userDefinedFunctionDefinition{
		name:                     "cloned_python",
		args:                     `[{"name":"value","type":"bigint"}]`,
		argTypes:                 `["bigint"]`,
		retType:                  "bigint",
		body:                     body,
		lang:                     "python",
		dbName:                   "source_db",
		canonicalInputDescriptor: inputDescriptor,
	}
	findSQL := `select function_id from mo_catalog.mo_user_defined_function where name = "cloned_python" and db = "target_db" and canonical_input_descriptor = "` + escapeSQLStringForDoubleQuotes(inputDescriptor) + `" and language = 'python' order by function_id desc limit 1;`
	background := &backgroundExecTest{}
	background.init()
	seedAccountUser(background, 0, "root1")
	background.sql2result[findSQL] = singleInt64Result("function_id", 97)
	fs, err := fileservice.NewMemoryFS(defines.SharedFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)

	require.NoError(t, restoreCloneDatabaseUserDefinedFunctions(
		ctx, background, tenant, []userDefinedFunctionDefinition{definition}, "target_db", fs,
	))
	require.Contains(t, background.executedSQLs[1], `"cloned_python"`)
	require.Contains(t, background.executedSQLs[1], `"target_db"`)
	store, err := pythonudf.NewFileArtifactStore(fs, pythonudf.DefaultMaxArtifactBytes)
	require.NoError(t, err)
	resolved, err := store.Resolve(ctx, uint64(accountID), decoded.Handler, decoded.ArtifactDigest)
	require.NoError(t, err)
	require.Equal(t, decoded.Source, resolved)

	withoutStore := &backgroundExecTest{}
	withoutStore.init()
	err = restoreCloneDatabaseUserDefinedFunctions(
		ctx, withoutStore, tenant, []userDefinedFunctionDefinition{definition}, "target_db",
	)
	require.ErrorContains(t, err, "artifact store is required")
	require.Empty(t, withoutStore.executedSQLs, "a routine must not be persisted before its artifact store is available")
}

func TestRestoreCloneDatabaseStoredProcedures(t *testing.T) {
	ctx := context.Background()
	tenant := &TenantInfo{User: "root1", DefaultRoleID: accountAdminRoleID}
	procedure := storedProcedureDefinition{
		name:    "p_double",
		args:    `[{"ArgName":"input_value","InOutType":0},{"ArgName":"output_value","InOutType":1}]`,
		lang:    "sql",
		body:    "begin set output_value = input_value * 2; end",
		sqlMode: "PIPES_AS_CONCAT",
	}
	checkSQL := getSqlForCheckProcedureExistence(procedure.name, "target_db")

	bh := &backgroundExecTest{}
	bh.init()
	seedAccountUser(bh, 0, "root1")
	bh.sql2result[checkSQL] = newMrsForPasswordOfUser(nil)
	require.NoError(t, restoreCloneDatabaseStoredProcedures(ctx, bh, tenant, []storedProcedureDefinition{procedure}, "target_db"))
	require.Len(t, bh.executedSQLs, 3)
	require.Equal(t, checkSQL, bh.executedSQLs[0])
	require.Contains(t, bh.executedSQLs[2], procedure.args)
	require.Contains(t, bh.executedSQLs[2], "'PIPES_AS_CONCAT'")
	require.Contains(t, bh.executedSQLs[2], "'target_db'")
	require.Contains(t, bh.executedSQLs[2], "'root1'")
	require.NotContains(t, bh.executedSQLs[2], "create procedure")
	require.NotContains(t, bh.executedSQLs, "begin;")

	bh = &backgroundExecTest{}
	bh.init()
	wantErr := errors.New("lookup failed")
	bh.sql2err[checkSQL] = wantErr
	require.ErrorIs(t, restoreCloneDatabaseStoredProcedures(ctx, bh, tenant, []storedProcedureDefinition{procedure}, "target_db"), wantErr)
	require.Equal(t, []string{checkSQL}, bh.executedSQLs)
}

func TestRewriteCloneStoredProcedureBodies(t *testing.T) {
	procedures := []storedProcedureDefinition{{
		name: "p_source_reference",
		lang: "sql",
		body: "begin if exists (select 1 from source_db.control_t) then select id from source_db.control_t; else select 'source_db' as marker from other_db.control_t; end if; call SOURCE_DB.p_inner(); end",
	}}

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(), procedures, "source_db", "target_db", 1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	require.Contains(t, rewritten[0].body, "from `target_db`.`control_t`")
	require.Contains(t, rewritten[0].body, "call `target_db`.`p_inner`()")
	require.Contains(t, rewritten[0].body, "from `other_db`.`control_t`")
	require.Contains(t, rewritten[0].body, "'source_db'")
	require.NotContains(t, rewritten[0].body, "source_db.control_t")
	require.Equal(t, procedures[0].body, "begin if exists (select 1 from source_db.control_t) then select id from source_db.control_t; else select 'source_db' as marker from other_db.control_t; end if; call SOURCE_DB.p_inner(); end")
}

func TestRewriteCloneStoredProcedureBodiesRewritesNestedControlFlow(t *testing.T) {
	procedures := []storedProcedureDefinition{{
		name: "p_nested_source_references",
		lang: "sql",
		body: `begin
			if exists (select 1 from source_db.if_table) then
				select id from source_db.then_table;
			elseif exists (select 1 from source_db.elif_table) then
				call source_db.p_inner();
			else
				select id from source_db.else_table;
			end if;
			case 1
				when 1 then select id from source_db.case_table;
				else select id from source_db.case_else_table;
			end case;
		end`,
	}}

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(), procedures, "source_db", "target_db", 1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	for _, table := range []string{
		"if_table", "then_table", "elif_table", "else_table", "case_table", "case_else_table",
	} {
		require.Contains(t, rewritten[0].body, "`target_db`.`"+table+"`")
		require.NotContains(t, rewritten[0].body, "source_db."+table)
	}
	require.Contains(t, rewritten[0].body, "call `target_db`.`p_inner`()")
	require.Equal(t, procedures[0].body, `begin
			if exists (select 1 from source_db.if_table) then
				select id from source_db.then_table;
			elseif exists (select 1 from source_db.elif_table) then
				call source_db.p_inner();
			else
				select id from source_db.else_table;
			end if;
			case 1
				when 1 then select id from source_db.case_table;
				else select id from source_db.case_else_table;
			end case;
		end`)
}

func TestRewriteCloneStoredProcedureBodiesRewritesExecutableWrappers(t *testing.T) {
	procedures := []storedProcedureDefinition{{
		name: "p_wrapped_source_references",
		lang: "sql",
		body: `begin
			explain select * from source_db.explain_table;
			explain analyze select * from source_db.analyze_table;
			lock tables source_db.lock_table read;
			check table source_db.check_table;
			show table status from source_db;
			show sequences from source_db;
			show tables from source_db;
			show triggers from source_db;
			show create database source_db;
			show table_number from source_db;
			show databases;
			show variables;
			show status;
			use source_db;
		end`,
	}}

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(), procedures, "source_db", "target_db", 1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	for _, table := range []string{"explain_table", "analyze_table", "lock_table", "check_table"} {
		require.Contains(t, rewritten[0].body, "`target_db`.`"+table+"`")
	}
	for _, show := range []string{
		"show table status from `target_db`",
		"show sequences from `target_db`",
		"show tables from `target_db`",
		"show triggers from `target_db`",
		"show create database `target_db`",
		"show table_number from `target_db`",
		"show databases",
		"show variables",
		"show status",
		"use `target_db`",
	} {
		require.Contains(t, rewritten[0].body, show)
	}
	require.NotContains(t, rewritten[0].body, "source_db.")
	require.NotContains(t, rewritten[0].body, "from source_db")
	require.NotContains(t, rewritten[0].body, "from `source_db`")
	require.NotContains(t, rewritten[0].body, "use source_db")
	require.NotContains(t, rewritten[0].body, "use `source_db`")
}

func TestRewriteCloneRoutineBodiesPreserveOpaqueLanguagesAndRejectInvalidSQL(t *testing.T) {
	ctx := context.Background()

	t.Run("opaque routine languages are not parsed or rewritten", func(t *testing.T) {
		procedures := []storedProcedureDefinition{{
			name: "p_external", lang: "javascript", body: "source_db.table",
		}}
		functions := []userDefinedFunctionDefinition{{
			name: "f_external", lang: "javascript", body: "select source_db.table",
		}}

		rewrittenProcedures, err := rewriteCloneStoredProcedureBodies(ctx, procedures, "source_db", "target_db", 1)
		require.NoError(t, err)
		require.Equal(t, procedures, rewrittenProcedures)

		rewrittenFunctions, err := rewriteCloneUserDefinedFunctionBodies(ctx, functions, "source_db", "target_db", 1)
		require.NoError(t, err)
		require.Equal(t, functions, rewrittenFunctions)
	})

	t.Run("invalid SQL aborts the clone", func(t *testing.T) {
		_, err := rewriteCloneStoredProcedureBodies(ctx, []storedProcedureDefinition{{
			name: "p_invalid", lang: "sql", body: "select from",
		}}, "source_db", "target_db", 1)
		require.Error(t, err)

		_, err = rewriteCloneUserDefinedFunctionBodies(ctx, []userDefinedFunctionDefinition{{
			name: "f_invalid", lang: "sql", body: "select from",
		}}, "source_db", "target_db", 1)
		require.Error(t, err)
	})

	t.Run("unhandled executable statement aborts the clone", func(t *testing.T) {
		_, err := rewriteCloneStoredProcedureBodies(ctx, []storedProcedureDefinition{{
			name: "p_unhandled", lang: "sql", body: "begin create database source_db; end",
		}}, "source_db", "target_db", 1)
		require.ErrorContains(t, err, "cannot be safely remapped")
	})

	t.Run("identity mapping does not parse the body", func(t *testing.T) {
		body, err := rewriteCloneSQLRoutineBody(ctx, "not valid SQL", "", "source_db", "source_db", 1, cloneSQLProcedureBody)
		require.NoError(t, err)
		require.Equal(t, "not valid SQL", body)
	})
}

func TestRewriteCloneStarlarkProcedureBodies(t *testing.T) {
	procedures := []storedProcedureDefinition{{
		name: "p_source_reference",
		lang: "starlark",
		body: `def run():
    # Preserve this comment when rewriting the loop body.
    while True:
        rows, err = mo.sql("select v, 'source_db' as marker from source_db.clone_probe where id = 1")
        break
    other, err = mo.sql("select v from other_db.control_t")
    return rows[0][0]

out_o = run()
`,
	}}

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(), procedures, "source_db", "target_db", 1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	require.Contains(t, rewritten[0].body, "# Preserve this comment when rewriting the loop body.")
	require.Contains(t, rewritten[0].body, "`target_db`.`clone_probe`")
	require.Contains(t, rewritten[0].body, "'source_db'")
	require.Contains(t, rewritten[0].body, "other_db.control_t")
	require.NotContains(t, rewritten[0].body, "source_db.clone_probe")

	// A clone must not rewrite unrelated Starlark just to normalize formatting.
	require.Equal(t, `def run():
    # Preserve this comment when rewriting the loop body.
    while True:
        rows, err = mo.sql("select v, 'source_db' as marker from source_db.clone_probe where id = 1")
        break
    other, err = mo.sql("select v from other_db.control_t")
    return rows[0][0]

out_o = run()
`, procedures[0].body)
}

func TestRewriteCloneStarlarkProcedureBodiesParenthesizedLiteralWithCR(t *testing.T) {
	for _, newline := range []string{"\r", "\r\n"} {
		body := `marker = "α"` + newline + `rows, err = mo.sql((("select v from source_db.clone_probe")))` + newline
		rewritten, err := rewriteCloneStarlarkProcedureBody(context.Background(), body, "source_db", "target_db", 1)
		require.NoError(t, err)
		require.Equal(t, `marker = "α"`+newline+
			"rows, err = mo.sql(((\"select `v` from `target_db`.`clone_probe`\")))"+newline, rewritten)
	}
}

func TestRewriteCloneStarlarkProcedureBodiesPreservesNoSQLBody(t *testing.T) {
	const body = `label = "source_db"
out_o = mo.quote(label) + "-ok"
`
	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(),
		[]storedProcedureDefinition{{name: "p_no_sql", lang: "starlark", body: body}},
		"source_db",
		"target_db",
		1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	require.Equal(t, body, rewritten[0].body)
}

func TestRewriteCloneStarlarkProcedureBodiesUsesMoBinding(t *testing.T) {
	const body = `def add_one(mo):
    return mo + 1
out_o = add_one(4) + dict(mo=42)["mo"] + set
`
	rewritten, err := rewriteCloneStarlarkProcedureBody(context.Background(), body, "source_db", "target_db", 1)
	require.NoError(t, err)
	require.Equal(t, body, rewritten)
}

func TestRewriteCloneStarlarkProcedureBodiesCoversAssignmentTargets(t *testing.T) {
	body := `def run():
    values = {}
    values[mo.sql("select v from source_db.clone_probe where id = 1")[0][0][0]] = 1
    return values

out_o = run()
`

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(),
		[]storedProcedureDefinition{{name: "p_index_call", lang: "starlark", body: body}},
		"source_db",
		"target_db",
		1,
	)
	require.NoError(t, err)
	require.Contains(t, rewritten[0].body, "`target_db`.`clone_probe`")
	require.NotContains(t, rewritten[0].body, "source_db.clone_probe")

	_, err = rewriteCloneStoredProcedureBodies(
		context.Background(),
		[]storedProcedureDefinition{{name: "p_bad_index_call", lang: "starlark", body: `def run():
    values = {}
    values[mo.sql("select from")[0][0][0]] = {}
    return values

out_o = run()
`}},
		"source_db",
		"target_db",
		1,
	)
	require.ErrorContains(t, err, "cannot safely rewrite")
}

func TestRewriteCloneStarlarkProcedureBodiesCoversForTargets(t *testing.T) {
	tests := []struct {
		name, body, expected, wantError string
	}{
		{
			name:     "literal SQL in indexed loop target",
			body:     "values = {}\nfor values[mo.sql(\"update source_db.clone_probe set v = 'changed'\")[1]] in [1]: pass\n",
			expected: "`target_db`.`clone_probe`",
		},
		{
			name:      "dynamic SQL in indexed loop target",
			body:      "values = {}\nquery = \"select 1\"\nfor values[mo.sql(query)[1]] in [1]: pass\n",
			wantError: "requires a string literal",
		},
		{
			name:      "aliased SQL in indexed loop target",
			body:      "values = {}\nfor values[mo.sql] in [1]: pass\n",
			wantError: "must be used as a direct call",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := rewriteCloneStarlarkProcedureBody(context.Background(), tt.body, "source_db", "target_db", 1)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				return
			}
			require.NoError(t, err)
			require.Contains(t, got, tt.expected)
			require.NotContains(t, got, "source_db.clone_probe")
		})
	}
}

func TestRewriteCloneStarlarkProcedureBodiesRejectsUnsafeMoSQL(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{
			name: "dynamic SQL",
			body: `query = "select 1"
rows, err = mo.sql(query)
`,
			want: "string literal",
		},
		{
			name: "aliased builtin",
			body: `run_sql = mo.sql
rows, err = run_sql("select 1")
`,
			want: "direct call",
		},
		{
			name: "module alias",
			body: `module = mo
run_sql = module.sql
rows, err = run_sql("select 1")
`,
			want: "direct member call",
		},
		{
			name: "getattr escape",
			body: `run_sql = getattr(mo, "sql")
rows, err = run_sql("select 1")
`,
			want: "direct member call",
		},
		{
			name: "module used as a keyword value",
			body: `modules = dict(mo=mo)`,
			want: "direct member call",
		},
		{
			name: "extra argument",
			body: `rows, err = mo.sql("select 1", "extra")
`,
			want: "exactly one argument",
		},
		{
			name: "prepared statement body is unknown during clone",
			body: `rows, err = mo.sql("execute prepared_probe")`,
			want: "cannot be safely remapped",
		},
		{
			name: "inline load has a non-round-trippable payload",
			body: `rows, err = mo.sql("load data inline format='csv', data='O''Brien' into table source_db.probe fields terminated by ','")`,
			want: "cannot be safely remapped",
		},
		{
			name: "CTAS explicit definitions are not preserved by formatting",
			body: `rows, err = mo.sql("create table source_db.copy (extra int default 7, id int primary key) as select id from source_db.probe")`,
			want: "cannot safely remap table definitions",
		},
		{
			name: "prepared CTAS also requires auditing the table definition",
			body: `rows, err = mo.sql("prepare p from create table dest (extra int default 7, id int primary key) as select id from source_db.probe")`,
			want: "cannot safely remap table definitions",
		},
		{
			name: "create table cluster key is omitted by formatting",
			body: `rows, err = mo.sql("create table source_db.clustered (a int, b int) cluster by(a, b)")`,
			want: "cannot safely remap table definitions",
		},
		{
			name: "create table comment bytes change when reformatted",
			body: `rows, err = mo.sql(r"create table source_db.commented (a int) comment 'left\\nright'")`,
			want: "cannot safely remap table definitions",
		},
		{
			name: "alter table definition is not reformatted",
			body: `rows, err = mo.sql("alter table source_db.probe add column extra int default 7")`,
			want: "cannot safely remap table definitions",
		},
		{
			name: "table function with opaque relation arguments",
			body: `rows, err = mo.sql("select * from metadata_scan('fixture.probe', '*')")`,
			want: "cannot be safely remapped",
		},
		{
			name: "scalar function with opaque relation arguments",
			body: `rows, err = mo.sql("select MO_TABLE_ROWS('fixture', 'probe')")`,
			want: "cannot be safely remapped",
		},
		{
			name: "multiple SQL statements",
			body: `rows, err = mo.sql("select 1; select 2")`,
			want: "requires a single SQL statement",
		},
		{
			name: "invalid SQL literal",
			body: `rows, err = mo.sql("select from")
`,
			want: "cannot safely rewrite",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := rewriteCloneStoredProcedureBodies(
				context.Background(),
				[]storedProcedureDefinition{{name: "p_unsafe", lang: "starlark", body: tt.body}},
				"source_db",
				"target_db",
				1,
			)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestRewriteCloneStarlarkSQLPreservesQuotedProcedureNames(t *testing.T) {
	rewritten, err := rewriteCloneSQLRoutineBody(
		context.Background(), "call `source_db`.`order`()",
		"", "source_db", "target_db", 1, cloneStarlarkSQLLiteral,
	)
	require.NoError(t, err)
	require.Equal(t, "call `target_db`.`order`()", rewritten)
}

func TestRewriteCloneStarlarkSQLAllowsValueTableFunctions(t *testing.T) {
	const query = "select * from generate_series(1, 2) as values_only"
	rewritten, err := rewriteCloneSQLRoutineBody(
		context.Background(), query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral,
	)
	require.NoError(t, err)
	require.Equal(t, query, rewritten)
}

func TestRewriteCloneStarlarkSQLKeepsUnqualifiedTableDefinition(t *testing.T) {
	const query = `create table commented (a int) comment 'left\\nright'`
	for _, text := range []string{query, "prepare p from " + query} {
		rewritten, err := rewriteCloneSQLRoutineBody(context.Background(), text, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
		require.NoError(t, err)
		require.Equal(t, text, rewritten)
	}
}

func TestRewriteCloneStarlarkSQLPreservesDescribeColumn(t *testing.T) {
	const query = "describe source_db.probe `other-col`"
	rewritten, err := rewriteCloneSQLRoutineBody(context.Background(), query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Equal(t, "describe `target_db`.`probe` `other-col`", rewritten)
}

func TestRewriteCloneStarlarkSQLPreservesShowObjectNames(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		query     string
		parts     int
		tableName string
		schema    string
		fromDB    string
	}{
		{
			query: "show columns from `sales.led``ger` from source_db",
			parts: 1, tableName: "sales.led`ger", fromDB: "target_db",
		},
		{
			query: "show columns from source_db.`sales.ledger`",
			parts: 2, tableName: "sales.ledger", schema: "target_db",
		},
	} {
		t.Run(tc.query, func(t *testing.T) {
			rewritten, err := rewriteCloneSQLRoutineBody(ctx, tc.query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
			require.NoError(t, err)
			statements, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
			require.NoError(t, err)
			defer freeStatements(statements)
			require.Len(t, statements, 1)
			columns := statements[0].(*tree.ShowColumns)
			require.Equal(t, tc.parts, columns.Table.NumParts)
			require.Equal(t, tc.tableName, columns.Table.GetTableName())
			require.Equal(t, tc.schema, columns.Table.GetDBName())
			require.Equal(t, tc.fromDB, columns.DBName)
		})
	}
}

func TestRewriteCloneStarlarkSQLShowTablesPredicateScope(t *testing.T) {
	ctx := context.Background()
	const unchanged = "show tables from other_db where tables_in_other_db = 'probe'"
	rewritten, err := rewriteCloneSQLRoutineBody(ctx, unchanged, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Equal(t, unchanged, rewritten)

	const ambiguous = "show tables where exists (select 1 from source_db.probe where tables_in_source_db = 'probe')"
	_, err = rewriteCloneSQLRoutineBody(ctx, ambiguous, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.ErrorContains(t, err, "cannot safely remap a SHOW TABLES column reference in a predicate with a subquery")
}

func TestRewriteCloneStarlarkSQLPreservesOutfileOptions(t *testing.T) {
	ctx := context.Background()
	const query = `select id from source_db.probe into outfile 'target''file.csv' format 'csv' splitsize '2K' fields terminated by '||' enclosed by '' escaped by '!' lines starting by '>' terminated by '\r\n' header 'false' max_file_size 8 force_quote (id)`
	rewritten, err := rewriteCloneSQLRoutineBody(ctx, query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Contains(t, rewritten, "`target_db`.`probe`")
	original, err := parsers.Parse(ctx, dialect.MYSQL, query, 1)
	require.NoError(t, err)
	defer freeStatements(original)
	statements, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
	require.NoError(t, err)
	defer freeStatements(statements)
	require.Len(t, statements, 1)
	originalSelect := original[0].(*tree.Select)
	rewrittenSelect := statements[0].(*tree.Select)
	expected := tree.SelectIntoExportOr(originalSelect.Select, originalSelect.Ep)
	actual := tree.SelectIntoExportOr(rewrittenSelect.Select, rewrittenSelect.Ep)
	require.NotNil(t, expected)
	require.Equal(t, expected, actual)
}

func TestRewriteCloneStarlarkSQLPreservesJSONTableColumnSyntax(t *testing.T) {
	const query = "select jt.`item-id` from source_db.probe t, json_table(t.doc, '$[*]' columns (`item-id` int path '$' null on error null on empty)) jt"
	rewritten, err := rewriteCloneSQLRoutineBody(context.Background(), query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Contains(t, rewritten, "`target_db`.`probe`")
	require.Contains(t, rewritten, "columns(`item-id` int path '$' null on error null on empty)")
}

func TestRewriteCloneStarlarkSQLPreservesRightJoinGrouping(t *testing.T) {
	const query = "select * from source_db.t1 natural join (source_db.t2 natural join source_db.t3)"
	rewritten, err := rewriteCloneSQLRoutineBody(context.Background(), query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Contains(t, rewritten, "`target_db`.`t1` natural join (`target_db`.`t2` natural join `target_db`.`t3`)")
}

func TestRewriteCloneStarlarkSQLPreservesSamplePercent(t *testing.T) {
	ctx := context.Background()
	const query = "select sample(v, 0.04 percent) from source_db.probe"
	rewritten, err := rewriteCloneSQLRoutineBody(ctx, query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Contains(t, rewritten, "`target_db`.`probe`")
	statements, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, rewritten, 1, "")
	require.NoError(t, err)
	defer freeStatements(statements)
	require.Len(t, statements, 1)
	clause := statements[0].(*tree.Select).Select.(*tree.SelectClause)
	sample := clause.Exprs[0].Expr.(*tree.SampleExpr)
	rows, _, _, percent := sample.GetSampleDetail()
	require.False(t, rows)
	require.Equal(t, 0.04, percent)
}

func TestRewriteCloneStarlarkSQLPreservesUpdateTableSyntax(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		tables     string
		formatted  string
		multiTable bool
	}{
		{
			name:       "comma-separated targets after explicit join",
			tables:     "source_db.t1 cross join source_db.t2, source_db.t3",
			formatted:  "`target_db`.`t1` cross join `target_db`.`t2`, `target_db`.`t3`",
			multiTable: true,
		},
		{
			name:      "explicit join",
			tables:    "source_db.t1 cross join source_db.t2",
			formatted: "`target_db`.`t1` cross join `target_db`.`t2`",
		},
		{
			name:      "parenthesized left join operand",
			tables:    "(source_db.t1, source_db.t2) cross join source_db.t3",
			formatted: "(`target_db`.`t1`, `target_db`.`t2`) cross join `target_db`.`t3`",
		},
		{
			name:      "parenthesized single target expression",
			tables:    "(source_db.t1, source_db.t2)",
			formatted: "(`target_db`.`t1`, `target_db`.`t2`)",
		},
		{
			name:       "parenthesized right comma operand",
			tables:     "source_db.t1, (source_db.t2, source_db.t3)",
			formatted:  "`target_db`.`t1`, (`target_db`.`t2`, `target_db`.`t3`)",
			multiTable: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := "update " + tc.tables + " set t1.v = 1 returning t1.v"
			rewritten, err := rewriteCloneSQLRoutineBody(ctx, query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
			require.NoError(t, err)
			require.Contains(t, rewritten, "update "+tc.formatted+" set ")
			statements, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
			require.NoError(t, err)
			defer freeStatements(statements)
			require.Len(t, statements, 1)
			require.Equal(t, tc.multiTable, statements[0].(*tree.Update).MultiTable)
		})
	}
}

func TestRewriteCloneStarlarkSQLPreservesSetAssignmentKinds(t *testing.T) {
	ctx := context.Background()
	const query = "prepare p from set names utf8mb4 collate utf8mb4_bin, @probe = (select max(v) from source_db.t), @@transaction_isolation = 'READ-COMMITTED'"
	rewritten, err := rewriteCloneSQLRoutineBody(ctx, query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
	require.NoError(t, err)
	require.Contains(t, rewritten, "`target_db`.`t`")
	statements, err := parsers.Parse(ctx, dialect.MYSQL, rewritten, 1)
	require.NoError(t, err)
	defer freeStatements(statements)
	require.Len(t, statements, 1)
	assignments := statements[0].(*tree.PrepareStmt).Stmt.(*tree.SetVar).Assignments
	require.Len(t, assignments, 3)
	require.True(t, assignments[0].SetNames)
	require.Equal(t, "utf8mb4_bin", assignments[0].Reserved.(*tree.NumVal).String())
	require.False(t, assignments[1].System)
	require.Equal(t, "probe", assignments[1].Name)
	require.True(t, assignments[2].System)
	require.Equal(t, tree.TransactionScopeNext, assignments[2].TxnScope)
}

func TestRewriteCloneStarlarkSQLPreservesStoredStringValues(t *testing.T) {
	ctx := context.Background()
	const value = "north\\west's archive"
	for _, mode := range []string{"", "NO_BACKSLASH_ESCAPES"} {
		literal := strings.ReplaceAll(value, "'", "''")
		if mode == "" {
			literal = strings.ReplaceAll(literal, `\`, `\\`)
		}
		literal = "'" + literal + "'"
		for _, tc := range []struct {
			name  string
			query string
			read  func(tree.Statement) string
		}{
			{
				name:  "partition",
				query: "insert overwrite analytics.gold_orders partition(`region-code` = " + literal + ") select v from source_db.t",
				read: func(stmt tree.Statement) string {
					return stmt.(*tree.Insert).PartitionValues[0].Expr.(fmt.Stringer).String()
				},
			},
			{
				name:  "enum",
				query: "select cast(1 as enum(" + literal + ", 'east')) from source_db.t",
				read: func(stmt tree.Statement) string {
					expr := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.CastExpr)
					return expr.Type.(*tree.T).InternalType.EnumValues[0]
				},
			},
			{
				name:  "dump table",
				query: "dump table source_db.t to " + literal + " metadata only",
				read:  func(stmt tree.Statement) string { return stmt.(*tree.DumpTable).Path },
			},
			{
				name:  "load table",
				query: "load table source_db.t from " + literal,
				read:  func(stmt tree.Statement) string { return stmt.(*tree.LoadTable).Path },
			},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				rewritten, err := rewriteCloneSQLRoutineBody(ctx, tc.query, mode, "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
				require.NoError(t, err)
				require.Contains(t, rewritten, "`target_db`.`t`")
				for _, text := range []string{tc.query, rewritten} {
					statements, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, text, 1, mode)
					require.NoError(t, err)
					defer freeStatements(statements)
					require.Len(t, statements, 1)
					require.Equal(t, value, tc.read(statements[0]))
				}
			})
		}
	}
}

func TestRewriteCloneStarlarkSQLPreservesCastTypes(t *testing.T) {
	ctx := context.Background()
	for _, target := range []string{
		"signed int", "unsigned integer", "int", "integer unsigned", "bigint unsigned",
		"float(25, 0)", "float(25)", "double(25, 0)", "real(25, 0)",
		"geometry", "geometry32", "point32", "geometrycollection32", "geography", "geography32",
	} {
		t.Run(target, func(t *testing.T) {
			query := "select cast(v as " + target + ") from source_db.probe"
			rewritten, err := rewriteCloneSQLRoutineBody(ctx, query, "", "source_db", "target_db", 1, cloneStarlarkSQLLiteral)
			require.NoError(t, err)
			require.Contains(t, rewritten, "`target_db`.`probe`")
			castType := func(sql string) tree.InternalType {
				statements, err := parsers.Parse(ctx, dialect.MYSQL, sql, 1)
				require.NoError(t, err)
				defer freeStatements(statements)
				clause := statements[0].(*tree.Select).Select.(*tree.SelectClause)
				return clause.Exprs[0].Expr.(*tree.CastExpr).Type.(*tree.T).InternalType
			}
			original, actual := castType(query), castType(rewritten)
			require.Equal(t, original.Oid, actual.Oid)
			require.Equal(t, original.Width, actual.Width)
			require.Equal(t, original.Unsigned, actual.Unsigned)
			require.Equal(t, original.DisplayWith, actual.DisplayWith)
			require.Equal(t, original.Scale, actual.Scale)
			require.Equal(t, original.GeoMetadata, actual.GeoMetadata)
		})
	}
}

func TestCloneStarlarkWalkerCoversLanguageForms(t *testing.T) {
	const body = `load("module", "exported")

def helper(a, b=1, *args, **kwargs):
    x = [a, b]
    y = (a, b)
    z = (a)
    c = a if b else 0
    d = x[0]
    e = {"a": a}
    f = x[0:1:1]
    g = [i for i in x if i]
    h = {i: i for i in [1, 2]}
    i = -a
    j = a + b
    k = object.method
    lam = lambda q=1: q
    rows, err = mo.sql("select id from source_db.control_t")
    if a:
        a += 1
    elif b:
        a -= 1
    else:
        pass
    for item in x:
        continue
    while a:
        break
    return d

out_o = helper(1)
`

	rewritten, err := rewriteCloneStoredProcedureBodies(
		context.Background(),
		[]storedProcedureDefinition{{name: "p_language_forms", lang: "starlark", body: body}},
		"source_db",
		"target_db",
		1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 1)
	require.Contains(t, rewritten[0].body, "`target_db`.`control_t`")
	require.NotContains(t, rewritten[0].body, "from source_db.control_t")
}

func TestRewriteCloneUserDefinedFunctionBodies(t *testing.T) {
	functions := []userDefinedFunctionDefinition{
		{
			name: "f_source_table",
			lang: "sql",
			body: "select count(*) from SOURCE_DB.control_t where id = $1",
		},
		{
			name: "f_expression",
			lang: "sql",
			body: "$1 + 1",
		},
		{
			name: "f_uppercase_select_literal",
			lang: "sql",
			body: "concat('SELECT', $1)",
		},
		{
			name: "f_uppercase_select_comment",
			lang: "sql",
			body: "/* SELECT */ $1 + 1",
		},
		{
			name: "f_uppercase_select_identifier",
			lang: "sql",
			body: "SELECT_value + $1",
		},
	}

	rewritten, err := rewriteCloneUserDefinedFunctionBodies(
		context.Background(), functions, "source_db", "target_db", 1,
	)
	require.NoError(t, err)
	require.Len(t, rewritten, 5)
	require.Contains(t, rewritten[0].body, "from `target_db`.`control_t`")
	require.Contains(t, rewritten[0].body, "$1")
	require.Equal(t, "$1 + 1", rewritten[1].body)
	require.Equal(t, functions[2].body, rewritten[2].body)
	require.Equal(t, functions[3].body, rewritten[3].body)
	require.Equal(t, functions[4].body, rewritten[4].body)
	require.Equal(t, "select count(*) from SOURCE_DB.control_t where id = $1", functions[0].body)
}

func TestFilterCloneDatabaseRoutinesSkipsUncloneableDependencies(t *testing.T) {
	source := cloneDatabaseSource{
		srcResolveDBName: "source_db",
		srcTblInfos: []*tableInfo{
			{dbName: "source_db", tblName: "ext_t", relKind: catalog.SystemExternalRel},
		},
		viewMap: map[string]*tableInfo{
			genKey("source_db", "ext_v"): {
				dbName: "source_db", tblName: "ext_v", typ: view,
				createSql: "create view source_db.ext_v as select * from source_db.ext_t",
			},
			genKey("source_db", "cte_v"): {
				dbName: "source_db", tblName: "cte_v", typ: view,
				createSql: "create view source_db.cte_v as with ext_t as (select 1 as n) select n from ext_t",
			},
		},
		userDefinedFuncs: []userDefinedFunctionDefinition{
			{name: "f_external", lang: "sql", body: "select count(*) from source_db.ext_t"},
			{name: "f_transitive", lang: "sql", body: "f_external()"},
			{name: "f_view", lang: "sql", body: "select * from source_db.ext_v"},
			{name: "f_cte_shadow", lang: "sql", body: "with ext_t as (select 1 as n) select n from ext_t"},
			{name: "f_cte_view", lang: "sql", body: "select * from source_db.cte_v"},
			{name: "f_independent", lang: "sql", body: "1 + 1"},
			{name: "py_add", lang: "python", body: `{"handler":"py_add","import":false,"body":"return x + 1"}`},
		},
		storedProcedures: []storedProcedureDefinition{
			{name: "p_external", lang: "sql", body: "begin select * from source_db.ext_t; end"},
			{name: "p_transitive", lang: "sql", body: "begin call p_external(); end"},
			{name: "p_dml_cte_shadow", lang: "sql", body: "begin with ext_t as (select 1 as n) insert into source_db.sink select n from ext_t; end"},
			{name: "p_returning_external", lang: "sql", body: "begin update source_db.control_t set id = id returning f_external(id); end"},
			{name: "p_use_other_db", lang: "sql", body: "begin use other_db; select * from ext_t; end"},
			{name: "p_independent", lang: "sql", body: "begin select 1; end"},
		},
	}

	functions, procedures, err := filterCloneDatabaseRoutines(
		context.Background(), source, 1,
	)
	require.NoError(t, err)
	require.Equal(t, []string{"f_cte_shadow", "f_cte_view", "f_independent", "py_add"}, routineNames(functions))
	require.Equal(t, []string{"p_dml_cte_shadow", "p_independent"}, procedureNames(procedures))

	t.Run("same-name overloads are conservatively one family", func(t *testing.T) {
		overloadSource := cloneDatabaseSource{
			srcResolveDBName: "source_db",
			srcTblInfos: []*tableInfo{{
				dbName: "source_db", tblName: "ext_t", relKind: catalog.SystemExternalRel,
			}},
			userDefinedFuncs: []userDefinedFunctionDefinition{
				{name: "f_overloaded", argTypes: `["int"]`, lang: "sql", body: "select * from source_db.ext_t"},
				{name: "f_overloaded", argTypes: `["varchar"]`, lang: "sql", body: "1 + 1"},
				{name: "f_overloaded_caller", lang: "sql", body: "f_overloaded(1)"},
			},
		}

		functions, procedures, err := filterCloneDatabaseRoutines(
			context.Background(), overloadSource, 1,
		)
		require.NoError(t, err)
		require.Empty(t, functions)
		require.Empty(t, procedures)
	})
}

func TestCloneDatabaseOmissionSetPropagatesRoutineDependenciesToViews(t *testing.T) {
	source := cloneDatabaseSource{
		srcResolveDBName: "source_db",
		srcTblInfos: []*tableInfo{
			{dbName: "source_db", tblName: "ext_t", relKind: catalog.SystemExternalRel},
		},
		viewMap: map[string]*tableInfo{
			genKey("source_db", "udf_v"): {
				dbName: "source_db", tblName: "udf_v", typ: view,
				createSql: "create view source_db.udf_v as select f_external()",
			},
			genKey("source_db", "udf_chain_v"): {
				dbName: "source_db", tblName: "udf_chain_v", typ: view,
				createSql: "create view source_db.udf_chain_v as select * from source_db.udf_v",
			},
			genKey("source_db", "independent_v"): {
				dbName: "source_db", tblName: "independent_v", typ: view,
				createSql: "create view source_db.independent_v as select 1 as n",
			},
		},
		userDefinedFuncs: []userDefinedFunctionDefinition{
			{name: "f_external", lang: "sql", body: "select count(*) from source_db.ext_t"},
			{name: "f_view", lang: "sql", body: "select * from source_db.udf_v"},
			{name: "f_independent", lang: "sql", body: "1 + 1"},
		},
	}

	omissions, err := collectCloneDatabaseOmissionSet(context.Background(), source, 1)
	require.NoError(t, err)
	require.Contains(t, omissions.objects, cloneDatabaseObjectKey("source_db", "udf_v", 1))
	require.Contains(t, omissions.objects, cloneDatabaseObjectKey("source_db", "udf_chain_v", 1))
	require.Contains(t, omissions.functions, cloneRoutineFamilyKey(
		cloneRoutineFunctionKind, "source_db", "f_external", 1,
	))
	require.Contains(t, omissions.functions, cloneRoutineFamilyKey(
		cloneRoutineFunctionKind, "source_db", "f_view", 1,
	))
	require.NotContains(t, omissions.objects, cloneDatabaseObjectKey("source_db", "independent_v", 1))
	require.NotContains(t, omissions.functions, cloneRoutineFamilyKey(
		cloneRoutineFunctionKind, "source_db", "f_independent", 1,
	))

	applyCloneDatabaseOmissionSet(&source, omissions, 1)
	require.Len(t, source.viewMap, 1)
	_, independentViewKept := source.viewMap[genKey("source_db", "independent_v")]
	require.True(t, independentViewKept)
	require.Equal(t, []string{"f_independent"}, routineNames(source.userDefinedFuncs))
}

func TestCollectCloneRoutineReferencesScopesCTEs(t *testing.T) {
	tests := []struct {
		name              string
		body              string
		isProcedure       bool
		wantTables        []string
		wantFunctions     []string
		wantUninspectable bool
	}{
		{name: "INSERT physical target shadows source CTE", body: "begin with t as (select 1 n) insert into t select n from t; end", isProcedure: true, wantTables: []string{"t"}},
		{name: "INSERT different source CTE", body: "begin with q as (select 1 n) insert into t select n from q; end", isProcedure: true, wantTables: []string{"t"}},
		{name: "INSERT keeps conservative unused CTE dependencies", body: "begin with t as (select n from source_db.read_src) insert into t values(1); end", isProcedure: true, wantTables: []string{"t", "read_src"}},
		{name: "INSERT keeps physical read source", body: "begin with t as (select n from source_db.read_src) insert into t select n from t; end", isProcedure: true, wantTables: []string{"t", "read_src"}},
		{name: "multi INSERT physical target shadows CTE", body: "begin with t as (select 1 n) insert all into t(n) values(n) select n from t; end", isProcedure: true, wantTables: []string{"t"}},
		{name: "multi INSERT keeps conservative unused CTE dependencies", body: "begin with t as (select n from source_db.read_src) insert all into t(n) values(n) select 1 n; end", isProcedure: true, wantTables: []string{"t", "read_src"}},

		{
			name: "cte shadows external table",
			body: "with ext_t as (select 1 as n) select n from ext_t",
		},
		{
			name:       "nested cte keeps qualified source reference",
			body:       "with ext_t as (select 1 as n) select n from (with ext_t as (select * from source_db.inner_t) select n from ext_t) as nested",
			wantTables: []string{"inner_t"},
		},
		{
			name: "recursive cte shadows itself",
			body: "with recursive ext_t as (select 1 as n union all select n + 1 from ext_t where n < 2) select n from ext_t",
		},
		{
			name:       "qualified reference bypasses cte shadow",
			body:       "with ext_t as (select 1 as n) select n from source_db.ext_t",
			wantTables: []string{"ext_t"},
		},
		{
			name:        "insert body keeps outer cte scope",
			body:        "begin with ext_t as (select 1 as n) insert into source_db.sink select n from ext_t; end",
			isProcedure: true,
			wantTables:  []string{"sink"},
		},
		{
			name:        "update body keeps outer cte scope",
			body:        "begin with ext_t as (select 1 as n) update source_db.sink set id = id where id in (select n from ext_t); end",
			isProcedure: true,
			wantTables:  []string{"sink"},
		},
		{
			name:        "delete body keeps outer cte scope",
			body:        "begin with ext_t as (select 1 as n) delete from source_db.sink where id in (select n from ext_t); end",
			isProcedure: true,
			wantTables:  []string{"sink"},
		},
		{
			name:        "merge body keeps outer cte scope",
			body:        "begin with ext_t as (select 1 as n) merge into source_db.sink using ext_t on source_db.sink.id = ext_t.n when matched then update set id = ext_t.n; end",
			isProcedure: true,
			wantTables:  []string{"sink"},
		},
		{
			name:        "multi insert body keeps outer cte scope",
			body:        "begin with ext_t as (select 1 as n) insert all into source_db.sink (id) values (n) select n from ext_t; end",
			isProcedure: true,
			wantTables:  []string{"sink"},
		},
		{
			name:          "dml returning collects routine dependency",
			body:          "begin update source_db.control_t set id = id returning f_external(id); end",
			isProcedure:   true,
			wantTables:    []string{"control_t"},
			wantFunctions: []string{"f_external"},
		},
		{
			name:              "use state fails closed",
			body:              "begin use other_db; select * from ext_t; end",
			isProcedure:       true,
			wantUninspectable: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			references, status, err := collectCloneRoutineReferences(
				context.Background(), test.body, "sql", "", "source_db", 1, !test.isProcedure,
			)
			require.NoError(t, err)
			if test.wantUninspectable {
				require.Equal(t, cloneRoutineDependenciesUninspectable, status)
				return
			}
			require.Equal(t, cloneRoutineDependenciesInspected, status)
			for _, table := range test.wantTables {
				require.Contains(t, references.tables, cloneDatabaseObjectKey("source_db", table, 1))
			}
			for _, function := range test.wantFunctions {
				require.Contains(t, references.functions, cloneRoutineFamilyKey(
					cloneRoutineFunctionKind, "source_db", function, 1,
				))
			}
			require.Len(t, references.tables, len(test.wantTables))
			require.Len(t, references.functions, len(test.wantFunctions))
		})
	}
}

func TestCollectCloneRoutineReferencesPreservesInlineNonSQLUDFs(t *testing.T) {
	references, status, err := collectCloneRoutineReferences(
		context.Background(),
		`{"handler":"py_add","import":false,"body":"return x + 1"}`,
		"python", "", "source_db", 1, true,
	)
	require.NoError(t, err)
	require.Equal(t, cloneRoutineDependenciesOpaque, status)
	require.Empty(t, references.tables)
	require.Empty(t, references.functions)

	_, status, err = collectCloneRoutineReferences(
		context.Background(), "opaque", "python", "", "source_db", 1, false,
	)
	require.NoError(t, err)
	require.Equal(t, cloneRoutineDependenciesUninspectable, status)
}

func routineNames(functions []userDefinedFunctionDefinition) []string {
	names := make([]string, len(functions))
	for i := range functions {
		names[i] = functions[i].name
	}
	return names
}

func procedureNames(procedures []storedProcedureDefinition) []string {
	names := make([]string, len(procedures))
	for i := range procedures {
		names[i] = procedures[i].name
	}
	return names
}

func TestCloneDatabaseSourceBranchTableCount(t *testing.T) {
	tests := []struct {
		name   string
		tables []*tableInfo
		want   int64
	}{
		{
			name: "empty database consumes no branch table quota",
			want: 0,
		},
		{
			name: "mixed objects count only receipt-backed tables",
			tables: []*tableInfo{
				{tblName: "regular"},
				{tblName: "external", relKind: catalog.SystemExternalRel},
				{tblName: "sequence", relKind: catalog.SystemSequenceRel},
				{tblName: "view", typ: view},
			},
			want: 1,
		},
		{
			name: "sequence-only database consumes no branch table quota",
			tables: []*tableInfo{
				{tblName: "sequence", relKind: catalog.SystemSequenceRel},
			},
			want: 0,
		},
		{
			name: "view-only database consumes no branch table quota",
			tables: []*tableInfo{
				{tblName: "view", typ: view},
			},
			want: 0,
		},
		{
			name: "ordinary tables each consume branch table quota",
			tables: []*tableInfo{
				{tblName: "regular"},
				{tblName: "foreign_key"},
			},
			want: 2,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			source := cloneDatabaseSource{srcTblInfos: test.tables}
			require.Equal(t, test.want, source.branchTableCount())
		})
	}
}

func TestValidateCloneDatabaseAccounts(t *testing.T) {
	tests := []struct {
		name     string
		accounts cloneDatabaseAccountResolution
		wantErr  string
	}{
		{
			name: "same tenant",
			accounts: cloneDatabaseAccountResolution{
				opAccountId: 1,
				toAccountId: 1,
			},
		},
		{
			name: "cross tenant without snapshot",
			accounts: cloneDatabaseAccountResolution{
				opAccountId: sysAccountID,
				toAccountId: 1,
			},
			wantErr: "clone database between different accounts need a snapshot",
		},
		{
			name: "non sys cross tenant with snapshot",
			accounts: cloneDatabaseAccountResolution{
				opAccountId: 1,
				toAccountId: 2,
				snapshot:    &plan.Snapshot{},
			},
			wantErr: "only sys can clone table to another account",
		},
		{
			name: "sys cross tenant with snapshot",
			accounts: cloneDatabaseAccountResolution{
				opAccountId: sysAccountID,
				toAccountId: 1,
				snapshot:    &plan.Snapshot{},
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateCloneDatabaseAccounts(context.Background(), test.accounts)
			if test.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, test.wantErr)
		})
	}
}

func TestValidateCloneDatabaseSourceAccess(t *testing.T) {
	for _, database := range catalog.SystemDatabases {
		t.Run("non sys cannot clone "+database, func(t *testing.T) {
			err := validateCloneDatabaseSourceAccess(1, database)
			require.EqualError(t, err, "internal error: non-sys account cannot clone data from system database")
		})
	}
	t.Run("system database matching is case insensitive", func(t *testing.T) {
		err := validateCloneDatabaseSourceAccess(1, strings.ToUpper(catalog.MO_CATALOG))
		require.EqualError(t, err, "internal error: non-sys account cannot clone data from system database")
	})
	t.Run("sys can clone system catalog", func(t *testing.T) {
		require.NoError(t, validateCloneDatabaseSourceAccess(sysAccountID, catalog.MO_CATALOG))
	})
	t.Run("non sys can clone user database", func(t *testing.T) {
		require.NoError(t, validateCloneDatabaseSourceAccess(1, "user_database"))
	})
}

func TestLockDataBranchCloneDatabaseSourcesSkipsSourcesWithoutTables(t *testing.T) {
	ctx := context.WithValue(context.Background(), dataBranchCloneLockCtxKey{}, true)
	for _, source := range []cloneDatabaseSource{
		{},
		{srcTblInfos: []*tableInfo{{tblName: "view", typ: view}}},
	} {
		require.NoError(t, lockDataBranchCloneDatabaseSources(ctx, nil, nil, source))
	}
}

func TestCloneDatabaseSourceLifecycleTablesIncludeExternalDependencies(t *testing.T) {
	source := cloneDatabaseSource{srcTblInfos: []*tableInfo{
		{tblName: "ordinary"},
		{tblName: "external", relKind: catalog.SystemExternalRel},
		{tblName: "view", typ: view},
	}}

	tables := source.sourceTableInfosForLifecycle()
	names := make([]string, len(tables))
	for i, table := range tables {
		names[i] = table.tblName
	}
	require.Equal(t, []string{"ordinary", "external"}, names)
}

func TestCloneFkTableOrder(t *testing.T) {
	t.Run("acyclic dependencies retain topological order", func(t *testing.T) {
		parent := genKey("db", "parent")
		child := genKey("db", "child")
		order, hasCycle := cloneFkTableOrder(map[string][]string{
			child: {parent},
		})

		require.False(t, hasCycle)
		require.Equal(t, []string{parent, child}, order)
	})

	t.Run("cyclic dependencies use deterministic forward-reference order", func(t *testing.T) {
		a := genKey("db", "a")
		b := genKey("db", "b")
		order, hasCycle := cloneFkTableOrder(map[string][]string{
			a: {b},
			b: {a},
		})

		require.True(t, hasCycle)
		require.Equal(t, []string{a, b}, order)
	})
}

func TestCloneSnapshotTxnOperator(t *testing.T) {
	ctrl := gomock.NewController(t)
	outerTxn := mock_frontend.NewMockTxnOperator(ctrl)
	branchTxn := mock_frontend.NewMockTxnOperator(ctrl)
	ses := newFeatureLimitTestSession(t)
	ses.proc.Base.TxnOperator = outerTxn

	t.Run("normal clone keeps frontend transaction", func(t *testing.T) {
		bh := ses.InitBackExec(branchTxn, "", fakeDataSetFetcher2)
		require.Same(t, outerTxn, cloneSnapshotTxnOperator(ses, bh))
	})

	t.Run("clone owner mode alone keeps frontend snapshot transaction", func(t *testing.T) {
		bh := ses.InitBackExec(branchTxn, "", fakeDataSetFetcher2, &BackgroundExecOption{
			forcePessimisticRC: true,
		})
		require.Same(t, outerTxn, cloneSnapshotTxnOperator(ses, bh))
	})

	t.Run("data branch uses owning background transaction", func(t *testing.T) {
		bh := ses.InitBackExec(branchTxn, "", fakeDataSetFetcher2, &BackgroundExecOption{
			forcePessimisticRC:             true,
			cloneSnapshotUsesBackgroundTxn: true,
		})
		require.Same(t, branchTxn, cloneSnapshotTxnOperator(ses, bh))
	})
}

func TestDataBranchCloneLockProcessUsesOwningBackgroundTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	outerTxn := mock_frontend.NewMockTxnOperator(ctrl)
	branchTxn := mock_frontend.NewMockTxnOperator(ctrl)
	ses := newFeatureLimitTestSession(t)
	ses.proc.Base.TxnOperator = outerTxn
	bh := ses.InitBackExec(branchTxn, "", fakeDataSetFetcher2, &BackgroundExecOption{
		forcePessimisticRC:             true,
		cloneSnapshotUsesBackgroundTxn: true,
	})

	lockProc := newDataBranchCloneLockProcess(context.Background(), ses, bh)
	defer lockProc.Free()
	require.Same(t, branchTxn, lockProc.GetTxnOperator())
	require.Same(t, outerTxn, ses.proc.GetTxnOperator())
}

func TestCloneDatabaseTargetLockProcessUsesOwningBackgroundTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	outerTxn := mock_frontend.NewMockTxnOperator(ctrl)
	cloneTxn := mock_frontend.NewMockTxnOperator(ctrl)
	ses := newFeatureLimitTestSession(t)
	ses.proc.Base.TxnOperator = outerTxn
	bh := ses.InitBackExec(cloneTxn, "", fakeDataSetFetcher2, &BackgroundExecOption{
		forcePessimisticRC: true,
	})

	lockProc, err := newCloneDatabaseTargetLockProcess(context.Background(), ses, bh)
	require.NoError(t, err)
	defer lockProc.Free()
	require.Same(t, cloneTxn, lockProc.GetTxnOperator())
	require.Same(t, outerTxn, ses.proc.GetTxnOperator())
}

type clonedPowerUdfCompiler struct {
	*sqlplan.MockCompilerContext
	definition function.Udf
}

func (c *clonedPowerUdfCompiler) ResolveUdf(name string, _ []*plan.Expr) (*function.Udf, error) {
	if name == "cloned_pow" {
		return &c.definition, nil
	}
	return nil, nil
}

func TestCloneSQLUdfPreservesPowerDefinition(t *testing.T) {
	const query = "select power($1,0.5) from source_db.nation where n_nationkey = 1"
	for _, modern := range []bool{false, true} {
		t.Run(fmt.Sprintf("modern=%v", modern), func(t *testing.T) {
			body := query
			if modern {
				body = function.EncodeSQLUdfBody(body)
			}
			refs, _, err := collectCloneRoutineReferences(t.Context(), body, "sql", "", "source_db", 1, true)
			require.NoError(t, err)
			require.NotEmpty(t, refs.tables)
			clone, err := rewriteCloneSQLFunctionBody(t.Context(), body, "", "source_db", "tpch", 1)
			require.NoError(t, err)
			text, current := function.DecodeSQLUdfBody(clone)
			require.Equal(t, modern, current)
			require.Contains(t, text, "`tpch`.`nation`")

			compiler := &clonedPowerUdfCompiler{
				MockCompilerContext: sqlplan.NewMockCompilerContext(true, newPlanTestProcess(t)),
				definition:          function.Udf{Body: text, Language: "sql", LegacyPower: !current},
			}
			const call = "select cloned_pow(cast(? as double))"
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, call, 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := sqlplan.BuildPlan(compiler, stmt, true, nil)
			require.NoError(t, err)
			found := false
			require.NoError(t, plan.VisitExpressionsInOwner(built.GetQuery(), func(root *plan.Expr) error {
				return plan.VisitExprTree(root, func(expr *plan.Expr) error {
					call := expr.GetF()
					if call.GetFunc() == nil {
						return nil
					}
					id, ordinal := function.DecodeOverloadID(call.Func.Obj)
					if id != function.POW {
						return nil
					}
					found = true
					if modern {
						require.Equal(t, int32(1), ordinal)
					} else {
						require.Zero(t, ordinal)
					}
					bindsArgument := false
					require.NoError(t, plan.VisitExprTree(call.Args[0], func(arg *plan.Expr) error {
						if param := arg.GetP(); param != nil {
							// BuildPlan retains the lexer's one-based position here.
							require.Equal(t, int32(1), param.Pos)
							bindsArgument = true
						}
						return nil
					}))
					require.True(t, bindsArgument, "the cloned POWER receives the caller's first parameter")
					return nil
				})
			}))
			require.True(t, found, "the cloned POWER must remain executable for a prepared argument")
		})
	}
}

func TestCloneScalarSQLUdfRemapsPowerSubquery(t *testing.T) {
	const sqlMode = "ANSI_QUOTES"
	const sql = `pow((select n_nationkey from "source_db"."nation" where n_nationkey = $1),0.5)`
	for _, tc := range []struct {
		name    string
		body    string
		ordinal int32
	}{
		{name: "released", body: sql, ordinal: 0},
		{name: "current", body: function.EncodeSQLUdfBody(sql), ordinal: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refs, status, err := collectCloneRoutineReferences(t.Context(), tc.body, "sql", sqlMode, "source_db", 1, true)
			require.NoError(t, err)
			require.Equal(t, cloneRoutineDependenciesInspected, status)
			require.Contains(t, refs.tables, cloneDatabaseObjectKey("source_db", "nation", 1))

			clone, err := rewriteCloneSQLFunctionBody(t.Context(), tc.body, sqlMode, "source_db", "tpch", 1)
			require.NoError(t, err)
			text, legacy := function.DecodeUdfCatalogBody("sql", clone)
			require.Equal(t, tc.ordinal == 0, legacy)
			statements, _, queryBody, err := function.ParseSQLUdfBody(t.Context(), text, 1, sqlMode)
			require.NoError(t, err)
			defer freeStatements(statements)
			require.False(t, queryBody)
			require.Contains(t, text, "from `tpch`.`nation`")
			require.Contains(t, text, "= $1")

			mode := sqlMode
			compiler := &clonedPowerUdfCompiler{
				MockCompilerContext: sqlplan.NewMockCompilerContext(true, newPlanTestProcess(t)),
				definition:          function.Udf{Body: text, Language: "sql", LegacyPower: legacy, SQLMode: &mode},
			}
			stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL, "select cloned_pow(cast(? as signed))", 1)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := sqlplan.BuildPlan(compiler, stmt, true, nil)
			require.NoError(t, err)
			query := built.GetQuery()
			require.NotNil(t, query)
			var scanFound, powerFound, argumentFound bool
			for _, node := range query.Nodes {
				if node.NodeType == plan.Node_TABLE_SCAN {
					require.Equal(t, "tpch", node.GetTableDef().GetDbName())
					require.Equal(t, "nation", node.GetTableDef().GetName())
					scanFound = true
				}
			}
			require.NoError(t, plan.VisitExpressionsInOwner(query, func(root *plan.Expr) error {
				return plan.VisitExprTree(root, func(expr *plan.Expr) error {
					if param := expr.GetP(); param != nil {
						require.Equal(t, int32(1), param.Pos)
						argumentFound = true
					}
					if call := expr.GetF(); call.GetFunc() != nil {
						if id, ordinal := function.DecodeOverloadID(call.Func.Obj); id == function.POW {
							require.Equal(t, tc.ordinal, ordinal)
							powerFound = true
						}
					}
					return nil
				})
			}))
			require.True(t, scanFound, "the scalar subquery must scan the cloned table")
			require.True(t, powerFound, "the scalar UDF must preserve its POW overload")
			require.True(t, argumentFound, "the scalar subquery must retain the caller's parameter")
		})
	}
}

func TestCloneSQLUdfRemapsParenthesizedQuery(t *testing.T) {
	const sqlMode = "ANSI_QUOTES"
	const body = `(select "n_nationkey" from "source_db"."nation" where "n_nationkey" = $1)
		union all select "r_regionkey" from "source_db"."region" where "r_regionkey" = $1`
	for _, tc := range []struct {
		name, stored string
		legacy       bool
	}{
		{"released", body, true},
		{"current", function.EncodeSQLUdfBody(body), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refs, status, err := collectCloneRoutineReferences(t.Context(), tc.stored, "sql", sqlMode, "source_db", 1, true)
			require.NoError(t, err)
			require.Equal(t, cloneRoutineDependenciesInspected, status)
			require.Len(t, refs.tables, 2)
			for _, name := range []string{"nation", "region"} {
				require.Contains(t, refs.tables, cloneDatabaseObjectKey("source_db", name, 1))
			}

			clone, err := rewriteCloneSQLFunctionBody(t.Context(), tc.stored, sqlMode, "source_db", "tpch", 1)
			require.NoError(t, err)
			text, legacy := function.DecodeUdfCatalogBody("sql", clone)
			require.Equal(t, tc.legacy, legacy)
			require.Contains(t, text, "from `tpch`.`nation`")
			require.Contains(t, text, "from `tpch`.`region`")
			require.Equal(t, 2, strings.Count(text, "= $1"))
			statements, _, queryBody, err := function.ParseSQLUdfBody(t.Context(), text, 1, sqlMode)
			require.NoError(t, err)
			defer freeStatements(statements)
			require.True(t, queryBody)
			require.IsType(t, &tree.UnionClause{}, statements[0].(*tree.Select).Select)
		})
	}
}

func TestCloneSQLUdfRemapsTableQueryTerm(t *testing.T) {
	const sqlMode = "ANSI_QUOTES"
	const body = `TABLE "source_db"."control_t" UNION ALL VALUES ROW($1) LIMIT 1`

	refs, status, err := collectCloneRoutineReferences(t.Context(), body, "sql", sqlMode, "source_db", 1, true)
	require.NoError(t, err)
	require.Equal(t, cloneRoutineDependenciesInspected, status)
	require.Len(t, refs.tables, 1)
	require.Contains(t, refs.tables, cloneDatabaseObjectKey("source_db", "control_t", 1))

	rewritten, err := rewriteCloneSQLFunctionBody(t.Context(), body, sqlMode, "source_db", "target_db", 1)
	require.NoError(t, err)
	require.Contains(t, rewritten, "from `target_db`.`control_t`")
	require.Contains(t, rewritten, "values row($1)")
	stmts, _, queryBody, err := function.ParseSQLUdfBody(t.Context(), rewritten, 1, sqlMode)
	require.NoError(t, err)
	defer freeStatements(stmts)
	require.True(t, queryBody)
	set := stmts[0].(*tree.Select).Select.(*tree.UnionClause)
	require.IsType(t, &tree.SelectClause{}, set.Left)
	require.IsType(t, &tree.ValuesClause{}, set.Right)
	require.NotNil(t, stmts[0].(*tree.Select).Limit)
}

func TestCloneSQLUdfRemapsPerformQuery(t *testing.T) {
	const sqlMode = "ANSI_QUOTES"
	const sql = `perform select power("n_nationkey", 0.5) from "source_db"."nation" where "n_nationkey" = $1`
	stored := function.EncodeSQLUdfBody(sql)

	refs, status, err := collectCloneRoutineReferences(t.Context(), stored, "sql", sqlMode, "source_db", 1, true)
	require.NoError(t, err)
	require.Equal(t, cloneRoutineDependenciesInspected, status)
	require.Len(t, refs.tables, 1)
	require.Contains(t, refs.tables, cloneDatabaseObjectKey("source_db", "nation", 1))

	rewritten, err := rewriteCloneSQLFunctionBody(t.Context(), stored, sqlMode, "source_db", "tpch", 1)
	require.NoError(t, err)
	text, legacy := function.DecodeUdfCatalogBody("sql", rewritten)
	require.False(t, legacy)
	require.Contains(t, text, "from `tpch`.`nation`")
	require.Contains(t, text, "= $1")
	stmts, scalar, query, err := function.ParseSQLUdfBody(t.Context(), text, 1, sqlMode)
	require.NoError(t, err)
	defer freeStatements(stmts)
	require.True(t, query)
	require.Nil(t, scalar)
	require.True(t, stmts[0].(*tree.Select).IsPerform)

	const scalarSQL = `perform."n_nationkey" + $1`
	unchanged, err := rewriteCloneSQLFunctionBody(t.Context(), scalarSQL, sqlMode, "source_db", "tpch", 1)
	require.NoError(t, err)
	require.Equal(t, scalarSQL, unchanged)

	_, err = rewriteCloneSQLFunctionBody(t.Context(), "perform select from", sqlMode, "source_db", "tpch", 1)
	require.Error(t, err)
}

func TestCloneSQLUdfPreservesLiteralSemantics(t *testing.T) {
	const expr = `concat(inet_ntoa(_binary 0x31), inet_ntoa(0x31), inet_ntoa(_binary '1'),
		'a''b\\c', _binary '` + "\xff" + `\\', (select n_nationkey from "source_db"."nation" where n_nationkey = $1))`
	for _, sqlMode := range []string{"ANSI_QUOTES", "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"} {
		t.Run(sqlMode, func(t *testing.T) {
			for _, prefix := range []string{"", "select "} {
				// The routine formatter is shared by scalar and query bodies.
				text := prefix + expr
				rewritten, err := rewriteCloneSQLFunctionBody(t.Context(), text, sqlMode, "source_db", "tpch", 1)
				require.NoError(t, err)
				require.Contains(t, rewritten, "from `tpch`.`nation`")
				require.Contains(t, rewritten, "= $1")
				statements, _, queryBody, err := function.ParseSQLUdfBody(t.Context(), rewritten, 1, sqlMode)
				require.NoError(t, err)
				t.Cleanup(func() { freeStatements(statements) })
				require.Equal(t, prefix != "", queryBody)

				for _, sql := range []string{text, rewritten} {
					stmt, err := parsers.ParseOneWithSQLMode(t.Context(), dialect.MYSQL, "select "+strings.TrimPrefix(sql, prefix), 1, sqlMode)
					require.NoError(t, err)
					t.Cleanup(stmt.Free)
					args := stmt.(*tree.Select).Select.(*tree.SelectClause).Exprs[0].Expr.(*tree.FuncExpr).Exprs
					for i, want := range []struct {
						kind  tree.P_TYPE
						value string
					}{
						{tree.P_ScoreBinaryHexnum, "0x31"},
						{tree.P_hexnum, "0x31"},
						{tree.P_ScoreBinary, "1"},
					} {
						literal := args[i].(*tree.FuncExpr).Exprs[0].(*tree.NumVal)
						require.Equal(t, want.kind, literal.ValType)
						require.Equal(t, want.value, literal.String())
					}
					wantString, wantBinary := `a'b\c`, "\xff"+`\`
					if sqlMode == "ANSI_QUOTES,NO_BACKSLASH_ESCAPES" {
						wantString, wantBinary = `a'b\\c`, "\xff"+`\\`
					}
					literal := args[3].(*tree.NumVal)
					require.Equal(t, tree.P_char, literal.ValType)
					require.Equal(t, wantString, literal.String())
					binary := args[4].(*tree.NumVal)
					require.Equal(t, tree.P_ScoreBinary, binary.ValType)
					require.Equal(t, wantBinary, binary.String())
				}
			}
		})
	}
}

func TestCloneScalarSQLUdfPreservesUnrelatedBody(t *testing.T) {
	const sqlMode = "ANSI_QUOTES,NO_BACKSLASH_ESCAPES"
	for _, sql := range []string{
		`/* keep format */ pow((select n_nationkey from "other_db"."nation" where n_nationkey = $1), 0.5)`,
		`/* "source_db"."nation" */ concat('$1', 'source_db.nation', '$2\n', $1)`,
		`pow($1,`,
	} {
		for _, body := range []string{sql, function.EncodeSQLUdfBody(sql)} {
			clone, err := rewriteCloneSQLFunctionBody(t.Context(), body, sqlMode, "source_db", "tpch", 1)
			require.NoError(t, err)
			require.Equal(t, body, clone)
		}
	}
}

func TestCloneSQLUdfRetainsQuotedIdentifiersAndParameters(t *testing.T) {
	const body = "select $1, `$1`, '`__mo_clone_udf_arg_1`', $2 from source_db.nation"
	rewritten, err := rewriteCloneSQLFunctionBody(t.Context(), body, "", "source_db", "tpch", 1)
	require.NoError(t, err)
	require.Equal(t, "select $1, `$1`, '`__mo_clone_udf_arg_1`', $2 from `tpch`.`nation`", rewritten)
}

func TestCloneSQLUdfArgumentMarkerDoesNotCaptureTargetDatabase(t *testing.T) {
	const body = "select /*! $1 */, $2 from source_db.nation"
	const target = "__mo_clone_udf_arg_1"
	rewritten, err := rewriteCloneSQLFunctionBody(t.Context(), body, "", "source_db", target, 1)
	require.NoError(t, err)
	require.Equal(t, "select $1, $2 from `"+target+"`.`nation`", rewritten)
}
