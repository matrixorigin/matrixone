// Copyright 2021 - 2024 Matrix Origin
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
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func TestGetFkDepsFromTableInfos(t *testing.T) {
	tableInfos := []*tableInfo{
		{
			dbName:    "d",
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `d`.`parent` (`id` int primary key)",
		},
		{
			dbName:  "d",
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `d`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_child` foreign key (`parent_id`) " +
				"references `d`.`parent` (`id`))",
		},
		{
			dbName:  "d",
			tblName: "self_ref",
			typ:     "BASE TABLE",
			createSql: "create table `d`.`self_ref` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_self` foreign key (`parent_id`) " +
				"references `self_ref` (`id`))",
		},
		{
			dbName:    "d",
			tblName:   "v",
			typ:       view,
			createSql: "create view `d`.`v` as select 1",
		},
	}

	deps, err := getFkDepsFromTableInfos(context.Background(), tableInfos)
	require.NoError(t, err)
	require.Equal(t, []string{genKey("d", "parent")}, deps[genKey("d", "child")])
	require.Equal(t, []string{genKey("d", "self_ref")}, deps[genKey("d", "self_ref")])
	require.NotContains(t, deps, genKey("d", "v"))
}

func TestMongoDBMappingsFollowExternalTableRestoreSkipPolicy(t *testing.T) {
	info := &tableInfo{dbName: moCatalog, tblName: sqlmongodb.TableMappings, typ: "BASE TABLE"}
	for _, accountID := range []uint32{sysAccountID, 7} {
		require.True(t, needSkipTable(accountID, moCatalog, sqlmongodb.TableMappings))
		require.True(t, needSkipSystemTable(accountID, info))
	}
	require.Equal(t, int8(1), needSkipTablesInMocatalog[sqlmongodb.TableMappings])
}

func TestMergeFkDepsDeduplicatesSources(t *testing.T) {
	child := genKey("d", "child")
	parent := genKey("d", "parent")
	otherParent := genKey("d", "other_parent")
	dst := map[string][]string{child: {parent}}
	src := map[string][]string{child: {parent, otherParent}}

	mergeFkDeps(dst, src)

	require.Equal(t, []string{parent, otherParent}, dst[child])
}

func TestFkTablesTopoSortUsesSchemaWhenCatalogRowsAreMissing(t *testing.T) {
	const dbName = "legacy"
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result["select db_name, table_name, refer_db_name, refer_table_name "+
		"from mo_catalog.mo_foreign_keys where db_name = 'legacy'"] = newMrsForPitrRecord(nil)

	tableInfos := []*tableInfo{
		{
			dbName:    dbName,
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `legacy`.`parent` (`id` int primary key)",
		},
		{
			dbName:  dbName,
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `legacy`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_legacy` foreign key (`parent_id`) " +
				"references `legacy`.`parent` (`id`))",
		},
	}

	sorted, err := fkTablesTopoSort(
		context.Background(),
		bh,
		nil,
		dbName,
		"",
		tableInfos,
	)
	require.NoError(t, err)
	require.Equal(
		t,
		[]string{genKey(dbName, "parent"), genKey(dbName, "child")},
		sorted,
	)
}

func TestHistoricalRestoreTopoSortUsesSchemaWhenCatalogRowsAreMissing(t *testing.T) {
	const (
		dbName = "legacy"
		ts     = int64(100)
	)
	tableInfos := []*tableInfo{
		{
			dbName:    dbName,
			tblName:   "parent",
			typ:       "BASE TABLE",
			createSql: "create table `legacy`.`parent` (`id` int primary key)",
		},
		{
			dbName:  dbName,
			tblName: "child",
			typ:     "BASE TABLE",
			createSql: "create table `legacy`.`child` (" +
				"`id` int primary key, `parent_id` int, " +
				"constraint `fk_legacy` foreign key (`parent_id`) " +
				"references `legacy`.`parent` (`id`))",
		},
	}
	want := []string{genKey(dbName, "parent"), genKey(dbName, "child")}
	catalogSQL := fmt.Sprintf(
		"select db_name, table_name, refer_db_name, refer_table_name "+
			"from mo_catalog.mo_foreign_keys {MO_TS = %d} where db_name = '%s'",
		ts,
		dbName,
	)

	t.Run("pitr", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[catalogSQL] = newMrsForPitrRecord(nil)

		sorted, err := fkTablesTopoSortInPitrRestore(
			context.Background(),
			bh,
			ts,
			dbName,
			"",
			tableInfos,
		)
		require.NoError(t, err)
		require.Equal(t, want, sorted)
	})

	t.Run("dropped account timestamp restore", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[catalogSQL] = newMrsForPitrRecord(nil)

		sorted, err := fkTablesTopoSortWithTS(
			context.Background(),
			bh,
			dbName,
			"",
			ts,
			0,
			0,
			tableInfos,
		)
		require.NoError(t, err)
		require.Equal(t, want, sorted)
	})
}

func TestCollectRestoreSourceTableInfos(t *testing.T) {
	t.Run("database restore reads only the selected table", func(t *testing.T) {
		var listed bool
		var requestedDB, requestedTable string
		tableInfos, err := collectRestoreSourceTableInfos(
			"db1",
			"child",
			func() ([]string, error) {
				listed = true
				return nil, nil
			},
			func(dbName string, tblName string) ([]*tableInfo, error) {
				requestedDB, requestedTable = dbName, tblName
				return []*tableInfo{{dbName: dbName, tblName: tblName}}, nil
			},
		)
		require.NoError(t, err)
		require.False(t, listed)
		require.Equal(t, "db1", requestedDB)
		require.Equal(t, "child", requestedTable)
		require.Len(t, tableInfos, 1)
	})

	t.Run("account restore reads every user database", func(t *testing.T) {
		var requested []string
		tableInfos, err := collectRestoreSourceTableInfos(
			"",
			"",
			func() ([]string, error) {
				return []string{moCatalog, "db1", "db2"}, nil
			},
			func(dbName string, tblName string) ([]*tableInfo, error) {
				require.Empty(t, tblName)
				requested = append(requested, dbName)
				return []*tableInfo{{dbName: dbName, tblName: "t"}}, nil
			},
		)
		require.NoError(t, err)
		require.Equal(t, []string{"db1", "db2"}, requested)
		require.Len(t, tableInfos, 2)
	})
}

func TestResolveSnapshotDatabaseID(t *testing.T) {
	bh := &backgroundExecTest{}
	bh.init()
	const sysSQL = "select dat_id from mo_catalog.mo_database where datname = 'shared' and account_id = 0;"
	const tenantSQL = "select dat_id from mo_catalog.mo_database where datname = 'shared' and account_id = 42;"
	bh.sql2result[sysSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(101)}})
	bh.sql2result[tenantSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(202)}})

	ctx := defines.AttachAccountId(t.Context(), 0)
	id, err := resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.NoError(t, err)
	require.Equal(t, uint64(101), id)
	routed := defines.AttachAccountId(ctx, 42)
	id, err = resolveSnapshotDatabaseID(routed, bh, "shared")
	require.NoError(t, err)
	require.Equal(t, uint64(202), id)

	bh.sql2result[sysSQL] = newMrsForCheckDatabase(nil)
	_, err = resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.ErrorContains(t, err, "database shared does not exist")
	bh.sql2result[sysSQL] = newMrsForCheckDatabase([][]interface{}{{uint64(101)}, {uint64(303)}})
	_, err = resolveSnapshotDatabaseID(ctx, bh, "shared")
	require.ErrorContains(t, err, "ambiguous snapshot database")
	_, err = resolveSnapshotDatabaseID(t.Context(), bh, "shared")
	require.Error(t, err)
	require.Equal(t, []string{sysSQL, tenantSQL, sysSQL, sysSQL}, bh.executedSQLs)
}

func TestShowDatabasesAtTSDoesNotResolveSnapshotMetadata(t *testing.T) {
	const (
		snapshotTS = int64(100)
		accountID  = uint32(42)
	)
	sql := fmt.Sprintf("show databases {MO_TS = %d}", snapshotTS)
	bh := &backgroundExecTest{}
	bh.init()
	bh.sql2result[sql] = newMrsForSqlForShowDatabases([][]interface{}{
		{"db1"},
		{"db2"},
	})

	dbNames, err := showDatabasesAtTS(context.Background(), "", bh, snapshotTS, accountID)

	require.NoError(t, err)
	require.Equal(t, []string{"db1", "db2"}, dbNames)
	require.Equal(t, []string{sql}, bh.executedSQLs)
}

func TestRestoreExternalTableSnapshotAndFromTS(t *testing.T) {
	convey.Convey("snapshot bulk restore skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := &backgroundExecTest{}
		bh.init()
		const (
			snapshotName = "sp_ext"
			dbName       = "db1"
			snapshotTs   = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {snapshot = '%s'} where datname = '%s' and account_id = 0", snapshotName, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, uint32(sysAccountID))+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})
		bh.sql2result[fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral("base_t"))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)

		err := restoreToDatabaseOrTable(ctx, "", bh, snapshotName, dbName, "", uint32(sysAccountID), map[string]*tableInfo{}, map[string]*tableInfo{}, snapshotTs, uint32(sysAccountID), false, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", snapshotTs)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("snapshot table restore rejects explicit external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := &backgroundExecTest{}
		bh.init()
		const (
			snapshotName = "sp_ext"
			dbName       = "db1"
			tblName      = "hive_ext"
			snapshotTs   = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {snapshot = '%s'} where datname = '%s' and account_id = 0", snapshotName, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: snapshotTs}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{{tblName, "BASE TABLE", catalog.SystemExternalRel}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`%s` {MO_TS = %d}", dbName, tblName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{tblName, "create external table hive_ext (id int)"}})

		err := restoreToDatabaseOrTable(ctx, "", bh, snapshotName, dbName, tblName, uint32(sysAccountID), map[string]*tableInfo{}, map[string]*tableInfo{}, snapshotTs, uint32(sysAccountID), false, nil)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("restore from TS bulk path skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := &backgroundExecTest{}
		bh.init()
		const (
			dbName      = "db1"
			snapshotTs  = int64(100)
			fromAccount = uint32(10)
			toAccount   = uint32(20)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d } where datname = '%s' and account_id = %d", snapshotTs, dbName, fromAccount)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, toAccount)+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, snapshotTs)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})

		err := restoreDatabaseFromTS(ctx, "", bh, dbName, snapshotTs, fromAccount, toAccount, map[string]*tableInfo{}, map[string]*tableInfo{}, false, nil)
		convey.So(err, convey.ShouldBeNil)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", snapshotTs)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})
}

func TestRestorePitrExternalTable(t *testing.T) {
	convey.Convey("PITR bulk restore skips external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := &backgroundExecTest{}
		bh.init()
		const (
			pitrName = "pitr_ext"
			dbName   = "db1"
			ts       = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[fmt.Sprintf(getPubInfoSql, uint32(sysAccountID))+" and database_name = 'db1'"] = newMrsForRestoreStringRows([]string{"account_id"}, nil)
		bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
				{"base_t", "BASE TABLE", "r"},
				{"hive_ext", "BASE TABLE", catalog.SystemExternalRel},
			})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`hive_ext` {MO_TS = %d}", dbName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"hive_ext", "create external table hive_ext (id int)"}})
		bh.sql2result[fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral("base_t"))] = newMrsForRestoreStringRows([]string{"db_name"}, nil)
		bh.sql2result[getPubInfoWithPitr(ts, uint32(sysAccountID), dbName)] = newMrsForRestoreStringRows([]string{"account_id"}, nil)

		err := restoreToDatabaseOrTableWithPitr(ctx, "", bh, pitrName, ts, dbName, "", map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID))
		convey.So(err, convey.ShouldBeNil)
		convey.So(restoreTestExecutedSQLContains(bh, restoreTableDataByTsSQL(dbName, "base_t", ts)), convey.ShouldBeTrue)
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})

	convey.Convey("PITR table restore rejects explicit external table", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		bh := &backgroundExecTest{}
		bh.init()
		const (
			pitrName = "pitr_ext"
			dbName   = "db1"
			tblName  = "hive_ext"
			ts       = int64(100)
		)

		bh.sql2result[fmt.Sprintf("select datname, dat_createsql, dat_type from mo_catalog.mo_database {MO_TS = %d} where datname = '%s' and account_id = 0", ts, dbName)] =
			newMrsForRestoreStringRows([]string{"datname", "dat_createsql", "dat_type"}, [][]interface{}{{dbName, "create database db1", ""}})
		bh.sql2result[buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: ts}, uint32(sysAccountID))] =
			newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{{tblName, "BASE TABLE", catalog.SystemExternalRel}})
		bh.sql2result[fmt.Sprintf("show create table `%s`.`%s` {MO_TS = %d}", dbName, tblName, ts)] =
			newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{tblName, "create external table hive_ext (id int)"}})

		err := restoreToDatabaseOrTableWithPitr(ctx, "", bh, pitrName, ts, dbName, tblName, map[string]*tableInfo{}, map[string]*tableInfo{}, uint32(sysAccountID))
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from pitr")
		convey.So(restoreTestExecutedSQLContains(bh, "hive_ext` clone"), convey.ShouldBeFalse)
	})
}

func TestRestoreExternalTableDefensiveCloneGuards(t *testing.T) {
	convey.Convey("recreate helpers reject external table before executing SQL", t, func() {
		ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
		tblInfo := &tableInfo{dbName: "db1", tblName: "hive_ext", relKind: catalog.SystemExternalRel}

		bh := &backgroundExecTest{}
		bh.init()
		err := recreateTable(ctx, "", bh, "sp_ext", tblInfo, uint32(sysAccountID), uint32(sysAccountID), 100)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)

		bh = &backgroundExecTest{}
		bh.init()
		err = reCreateTableWithPitr(ctx, "", bh, "pitr_ext", 100, tblInfo)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from pitr")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)

		bh = &backgroundExecTest{}
		bh.init()
		err = recreateTableFromTS(ctx, "", bh, tblInfo, 100, 10, 20)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "external table db1.hive_ext cannot be restored from snapshot")
		convey.So(len(bh.executedSQLs), convey.ShouldEqual, 0)
	})
}

func TestBuildTableInfoListSQLEscapesLiterals(t *testing.T) {
	for _, tableName := range []string{"tbl'name", "a_b", "a%b", `child\fk`} {
		t.Run(tableName, func(t *testing.T) {
			sql := buildTableInfoListSQL("db'name", tableName, timestamp.Timestamp{}, uint32(sysAccountID))
			if !strings.Contains(sql, "reldatabase = 'db''name'") {
				t.Fatalf("database name was not escaped in SQL: %s", sql)
			}
			if !strings.Contains(sql, "relname = "+quoteSQLStringLiteral(tableName)) {
				t.Fatalf("table name was not matched exactly in SQL: %s", sql)
			}
			if strings.Contains(sql, "relname like "+quoteSQLStringLiteral(tableName)) {
				t.Fatalf("table name was treated as a LIKE pattern in SQL: %s", sql)
			}
			if !strings.Contains(sql, "relkind = 'temporary_table'") {
				t.Fatalf("temporary tables were not filtered by catalog marker: %s", sql)
			}
			if !strings.Contains(sql, "mo_is_legacy_temporary_table(coalesce(relkind, ''), coalesce(relname, ''), coalesce(reldatabase, ''), coalesce(rel_createsql, ''), coalesce(extra_info, ''))") {
				t.Fatalf("legacy temporary base tables were not filtered by CREATE SQL: %s", sql)
			}
			if !strings.Contains(sql, "coalesce(relkind, '') not in ('r', 'v', 'e', 'm', 's', 'cluster', 'partition', 'S') and regexp_like(relname, '^__mo_tmp_[0-9a-f]{32}_')") {
				t.Fatalf("legacy temporary derived objects were not filtered by exact physical name: %s", sql)
			}
			if strings.Contains(sql, "relname not like '__mo_tmp_%'") {
				t.Fatalf("temporary tables were filtered by the broad legal name prefix: %s", sql)
			}
		})
	}
}

func TestGetTableInfosFromTSSkipsStaleTableMetadata(t *testing.T) {
	ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
	bh := &backgroundExecTest{}
	bh.init()

	const (
		dbName      = "acc_test02"
		snapshotTs  = int64(100)
		fromAccount = uint32(10)
		toAccount   = uint32(20)
	)

	bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
		newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
			{"base_t", "BASE TABLE", "r"},
			{"aff01", "BASE TABLE", "r"},
		})
	bh.sql2result[fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, snapshotTs)] =
		newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", "create table base_t (id int)"}})
	bh.sql2result[fmt.Sprintf("show create table `%s`.`aff01` {MO_TS = %d}", dbName, snapshotTs)] =
		newMrsForRestoreStringRows([]string{"Table", "Create Table"}, nil)

	tableInfos, err := getTableInfosFromTS(ctx, "", bh, dbName, "", snapshotTs, fromAccount, toAccount)
	if err != nil {
		t.Fatal(err)
	}
	if len(tableInfos) != 1 {
		t.Fatalf("expected one restorable table, got %d", len(tableInfos))
	}
	if tableInfos[0].tblName != "base_t" {
		t.Fatalf("expected base_t, got %s", tableInfos[0].tblName)
	}
	if tableInfos[0].createSql != "create table base_t (id int)" {
		t.Fatalf("unexpected create sql: %s", tableInfos[0].createSql)
	}
}

func TestGetTableInfosFromTSReturnsCreateTableErrors(t *testing.T) {
	ctx := context.WithValue(context.TODO(), defines.TenantIDKey{}, uint32(sysAccountID))
	bh := &backgroundExecTest{}
	bh.init()

	const (
		dbName      = "acc_test02"
		snapshotTs  = int64(100)
		fromAccount = uint32(10)
		toAccount   = uint32(20)
	)

	createTableSQL := fmt.Sprintf("show create table `%s`.`aff01` {MO_TS = %d}", dbName, snapshotTs)
	createTableErr := moerr.NewInternalError(ctx, "failed to read create table")
	bh.sql2result[buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: snapshotTs}, fromAccount)] =
		newMrsForRestoreStringRows([]string{"relname", "table_type", "relkind", "viewdef"}, [][]interface{}{
			{"aff01", "BASE TABLE", "r"},
		})
	bh.sql2err[createTableSQL] = createTableErr

	_, err := getTableInfosFromTS(ctx, "", bh, dbName, "", snapshotTs, fromAccount, toAccount)
	if err != createTableErr {
		t.Fatalf("expected create table error, got %v", err)
	}
}

func newMrsForRestoreStringRows(colNames []string, rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, colName := range colNames {
		col := &MysqlColumn{}
		col.SetName(colName)
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		mrs.AddColumn(col)
	}
	for _, row := range rows {
		values := append([]interface{}(nil), row...)
		for len(values) < len(colNames) {
			values = append(values, "")
		}
		mrs.AddRow(values)
	}
	return mrs
}

func TestHistoricalTableInventoryReadsViewDefinitionWithoutShow(t *testing.T) {
	const (
		dbName    = "test_db"
		ts        = int64(100)
		accountID = uint32(7)
		viewSQL   = `create view historical_v as select 'x\y' as c`
		tableSQL  = "create table base_t (id int)"
	)
	for _, tt := range []struct {
		name string
		load func(context.Context, BackgroundExec) ([]*tableInfo, error)
	}{
		{"snapshot", func(ctx context.Context, bh BackgroundExec) ([]*tableInfo, error) {
			snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}
			return getTableInfos(ctx, "", bh, snapshot, dbName, "")
		}},
		{"timestamp", func(ctx context.Context, bh BackgroundExec) ([]*tableInfo, error) {
			return getTableInfosFromTS(ctx, "", bh, dbName, "", ts, accountID, accountID+1)
		}},
		{"pitr", func(ctx context.Context, bh BackgroundExec) ([]*tableInfo, error) {
			return getTableInfoWithPitr(ctx, "", bh, "test_pitr", ts, dbName, "")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := defines.AttachAccountId(t.Context(), accountID)
			bh := &backgroundExecTest{}
			bh.init()
			sqlMode := "NO_BACKSLASH_ESCAPES"
			metadata, err := json.Marshal(plan.ViewData{Stmt: viewSQL, SQLMode: &sqlMode, SecurityType: "INVOKER"})
			require.NoError(t, err)
			listSQL := buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, accountID)
			bh.sql2result[listSQL] = newMrsForRestoreStringRows(
				[]string{"relname", "table_type", "relkind", "viewdef"},
				[][]interface{}{
					{"base_t", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
					{"historical_v", "VIEW", catalog.SystemViewRel, string(metadata)},
					{"stale_t", "BASE TABLE", catalog.SystemOrdinaryRel, ""},
				},
			)
			baseShow := fmt.Sprintf("show create table `%s`.`base_t` {MO_TS = %d}", dbName, ts)
			staleShow := fmt.Sprintf("show create table `%s`.`stale_t` {MO_TS = %d}", dbName, ts)
			bh.sql2result[baseShow] = newMrsForRestoreStringRows([]string{"Table", "Create Table"}, [][]interface{}{{"base_t", tableSQL}})
			bh.sql2result[staleShow] = newMrsForRestoreStringRows([]string{"Table", "Create Table"}, nil)

			infos, err := tt.load(ctx, bh)
			require.NoError(t, err)
			require.Equal(t, []string{listSQL, baseShow, staleShow}, bh.executedSQLs)
			require.Len(t, infos, 2)
			require.Equal(t, tableSQL, infos[0].createSql)
			require.Equal(t, viewSQL, infos[1].createSql)
			require.Equal(t, restoreViewCreationSettings{
				defaultDatabase:          dbName,
				parserSQLMode:            sqlMode,
				securityType:             viewSecurityInvoker,
				legacyRightJoinUsingStar: true,
				legacyIntegerCast:        true,
				legacyEpoch:              true,
			}, infos[1].viewCreationSettings())
		})
	}
}

func TestHistoricalViewInventoryRejectsInvalidDefinitions(t *testing.T) {
	for _, tt := range []struct {
		name, def, wantError string
	}{
		{"missing metadata", "", "missing stored CREATE VIEW statement"},
		{"malformed metadata", "{", "invalid stored definition"},
		{"null metadata", "null", "missing stored CREATE VIEW statement"},
		{"missing statement", `{"DefaultDatabase":"d"}`, "missing stored CREATE VIEW statement"},
		{"blank statement", `{"Stmt":"  "}`, "missing stored CREATE VIEW statement"},
		{"unknown security type", `{"Stmt":"create view v as select 1","security_type":"UNKNOWN"}`, "invalid stored security type"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			info := &tableInfo{dbName: "d", tblName: "v", typ: view, viewDef: tt.def}
			infos, err := fillTableCreateSQLsForRestore(t.Context(), "", "test", []*tableInfo{info}, func(*tableInfo) (string, error) {
				t.Fatal("invalid view metadata must never fall back to SHOW CREATE TABLE")
				return "", nil
			})
			require.ErrorContains(t, err, tt.wantError)
			require.ErrorContains(t, err, "d.v")
			require.Empty(t, infos)
		})
	}
}

func TestViewRestoreUsesPersistedParserSQLModeWithoutRewritingSQL(t *testing.T) {
	pipesAsConcat := "PIPES_AS_CONCAT"
	ansiQuotes := "ANSI_QUOTES"
	noBackslashEscapes := "NO_BACKSLASH_ESCAPES"

	tests := []struct {
		name     string
		sqlMode  *string
		create   string
		wantMode string
		want     string
		value    string
	}{
		{
			name:     "pipes as concat",
			sqlMode:  &pipesAsConcat,
			create:   "create view v_pipe as select 'a'||'b' as c",
			wantMode: pipesAsConcat,
			want:     "concat(",
		},
		{
			name:     "ansi quotes",
			sqlMode:  &ansiQuotes,
			create:   `create view v_ansi as select "a" as c from "t"`,
			wantMode: ansiQuotes,
			want:     "`a`",
		},
		{
			name:     "legacy view defaults to pipes as concat",
			create:   "create view v_legacy as select 'a'||'b' as c",
			wantMode: legacyViewParserSQLModeForRestore,
			want:     "concat(",
		},
		{
			name:     "no backslash escapes",
			sqlMode:  &noBackslashEscapes,
			create:   `create view v_backslash as select 'a\b' as c`,
			wantMode: noBackslashEscapes,
			want:     `a\\b`,
			value:    `a\b`,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			viewDef, err := json.Marshal(plan.ViewData{Stmt: test.create, SQLMode: test.sqlMode})
			require.NoError(t, err)

			tblInfo := &tableInfo{viewDef: string(viewDef)}
			require.NoError(t, tblInfo.loadViewCreation(t.Context()))
			require.Equal(t, test.wantMode, tblInfo.viewCreationSettings().parserSQLMode)

			stmts, _, err := parseViewCreateSQLForRestore(context.Background(), tblInfo, 1)
			require.NoError(t, err)
			canonical := tree.StringWithOpts(stmts[0], dialect.MYSQL, tree.WithSingleQuoteString(), tree.WithQuoteIdentifier())
			require.Contains(t, strings.ToLower(canonical), test.want)
			if test.value != "" {
				viewStmt, ok := stmts[0].(*tree.CreateView)
				require.True(t, ok)
				selectClause, ok := viewStmt.AsSource.Select.(*tree.SelectClause)
				require.True(t, ok)
				value, ok := selectClause.Exprs[0].Expr.(*tree.NumVal)
				require.True(t, ok)
				require.Equal(t, test.value, value.String())
			}
			freeStatements(stmts)

			bh := &backgroundExecTest{}
			bh.init()
			require.NoError(t, executeViewCreateSQLForRestore(context.Background(), bh, tblInfo))
			require.Equal(t, test.create, bh.currentSql)
			require.Equal(t, test.wantMode, bh.parserSQLMode)
		})
	}
}

type restoreViewDatabaseTestExec struct {
	*backgroundExecTest
	compiler                 *TxnCompilerContext
	actual                   string
	security                 string
	legacyRightJoinUsingStar bool
	legacyIntegerCast        bool
	legacyEpoch              bool
}

func (b *restoreViewDatabaseTestExec) ExecWithSQLMode(ctx context.Context, sql, sqlMode string) error {
	settings, _ := ctx.Value(restoreViewCreationKey{}).(*restoreViewCreationSettings)
	b.compiler.SetExecCtx(&ExecCtx{input: &UserInput{restoreView: settings}})
	defer b.compiler.SetExecCtx(nil)
	b.actual = b.compiler.DefaultDatabase()
	b.security = b.compiler.GetRestoreViewSecurityType()
	b.legacyRightJoinUsingStar = b.compiler.GetRestoreViewLegacyRightJoinUsingStar()
	b.legacyIntegerCast = b.compiler.GetRestoreViewLegacyIntegerCast()
	b.legacyEpoch = b.compiler.GetRestoreViewLegacyEpoch()
	return b.backgroundExecTest.ExecWithSQLMode(ctx, sql, sqlMode)
}

func TestViewRestoreUsesPersistedDefaultDatabase(t *testing.T) {
	for _, tt := range []struct {
		name, createSQL, defaultDatabase, securityType, wantDatabase, wantSecurityType string
		rightJoinUsingStarOrder, integerCastDiagnostics, freshEpoch                    bool
		wantLegacyRightJoinUsingStar                                                   bool
	}{
		{
			name:                         "qualified target with another historical default",
			createSQL:                    "create view target.v as select id from source",
			defaultDatabase:              "alias_r",
			securityType:                 viewSecurityInvoker,
			rightJoinUsingStarOrder:      true,
			integerCastDiagnostics:       true,
			freshEpoch:                   true,
			wantDatabase:                 "alias_r",
			wantSecurityType:             viewSecurityInvoker,
			wantLegacyRightJoinUsingStar: false,
		},
		{
			name:                         "unqualified target",
			createSQL:                    "create view v as select id from source",
			defaultDatabase:              "target",
			securityType:                 viewSecurityDefiner,
			rightJoinUsingStarOrder:      true,
			wantDatabase:                 "target",
			wantSecurityType:             viewSecurityDefiner,
			wantLegacyRightJoinUsingStar: false,
		},
		{
			name:                         "legacy encoding omits default",
			createSQL:                    "create view v as select id from source",
			wantDatabase:                 "target",
			wantSecurityType:             viewSecurityDefiner,
			wantLegacyRightJoinUsingStar: true,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			definition, err := json.Marshal(plan.ViewData{
				Stmt:                    tt.createSQL,
				DefaultDatabase:         tt.defaultDatabase,
				SecurityType:            tt.securityType,
				RightJoinUsingStarOrder: tt.rightJoinUsingStarOrder,
				IntegerCastDiagnostics:  tt.integerCastDiagnostics,
				FreshEpochSemantics:     tt.freshEpoch,
			})
			require.NoError(t, err)
			view := &tableInfo{dbName: "target", tblName: "v", viewDef: string(definition)}
			require.NoError(t, view.loadViewCreation(t.Context()))
			stmts, parserDatabase, err := parseViewCreateSQLForRestore(t.Context(), view, 0)
			require.NoError(t, err)
			defer freeStatements(stmts)
			require.Equal(t, tt.wantDatabase, parserDatabase)

			bh := &restoreViewDatabaseTestExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext(view.dbName)}
			bh.init()
			require.NoError(t, executeViewCreateSQLForRestore(t.Context(), bh, view))
			require.Equal(t, tt.wantDatabase, bh.actual)
			require.Equal(t, tt.wantSecurityType, bh.security)
			require.Equal(t, tt.wantLegacyRightJoinUsingStar, bh.legacyRightJoinUsingStar)
			require.Equal(t, !tt.integerCastDiagnostics, bh.legacyIntegerCast)
			require.Equal(t, !tt.freshEpoch, bh.legacyEpoch)
			require.False(t, bh.compiler.GetRestoreViewLegacyIntegerCast())
			require.False(t, bh.compiler.GetRestoreViewLegacyEpoch())
			require.Equal(t, []string{tt.createSQL}, bh.executedSQLs)
			require.Equal(t, "target", bh.compiler.GetDatabase())
			require.Empty(t, bh.compiler.GetRestoreViewSecurityType())
			require.False(t, bh.compiler.GetRestoreViewLegacyRightJoinUsingStar())
		})
	}
}

type restoreViewStarColsCaptureExec struct {
	*backgroundExecTest
	compiler          *TxnCompilerContext
	hasMethod         bool
	hasLegacyMethod   bool
	gotCols           []string
	isRestore         bool
	fromLegacyCatalog bool
}

func (b *restoreViewStarColsCaptureExec) ExecWithSQLMode(ctx context.Context, sql, sqlMode string) error {
	settings, _ := ctx.Value(restoreViewCreationKey{}).(*restoreViewCreationSettings)
	b.compiler.SetExecCtx(&ExecCtx{input: &UserInput{restoreView: settings}})
	defer b.compiler.SetExecCtx(nil)
	var iface any = b.compiler
	if p, ok := iface.(interface{ GetRestoreViewStarSourceCols() ([]string, bool) }); ok {
		b.hasMethod = true
		b.gotCols, b.isRestore = p.GetRestoreViewStarSourceCols()
	}
	if lp, ok := iface.(interface{ GetRestoreViewStarSourceColsFromLegacyCatalog() bool }); ok {
		b.hasLegacyMethod = true
		b.fromLegacyCatalog = lp.GetRestoreViewStarSourceColsFromLegacyCatalog()
	}
	return b.backgroundExecTest.ExecWithSQLMode(ctx, sql, sqlMode)
}

func TestViewRestoreAndClonePreserveStarSourceCols(t *testing.T) {
	viewDefMap := map[string]any{
		"Stmt":             "create view v(c1, c2) as select * from src.t",
		"DefaultDatabase":  "src",
		"star_source_cols": []string{"id", "x"},
	}
	rawWithStar, err := json.Marshal(viewDefMap)
	require.NoError(t, err)

	legacyRaw, err := json.Marshal(map[string]any{
		"Stmt":            "create view v(c1, c2) as select * from src.t",
		"DefaultDatabase": "src",
	})
	require.NoError(t, err)

	t.Run("snapshot restore carries persisted star_source_cols", func(t *testing.T) {
		v := &tableInfo{dbName: "src", tblName: "v", typ: view, viewDef: string(rawWithStar)}
		require.NoError(t, v.loadViewCreation(t.Context()))

		bh := &restoreViewStarColsCaptureExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext("src")}
		bh.init()
		require.NoError(t, executeViewCreateSQLForRestore(t.Context(), bh, v))
		require.True(t, bh.hasMethod, "TxnCompilerContext must expose GetRestoreViewStarSourceCols")
		require.True(t, bh.isRestore)
		require.Equal(t, []string{"id", "x"}, bh.gotCols)

		// Outside restore, GetRestoreViewStarSourceCols reports (nil, false).
		var iface any = bh.compiler
		p := iface.(interface{ GetRestoreViewStarSourceCols() ([]string, bool) })
		cols, restoring := p.GetRestoreViewStarSourceCols()
		require.False(t, restoring)
		require.Nil(t, cols)
	})

	t.Run("database clone preserves cloned star_source_cols without mutating source", func(t *testing.T) {
		srcView := &tableInfo{dbName: "src", tblName: "v", typ: view, viewDef: string(rawWithStar)}
		require.NoError(t, srcView.loadViewCreation(t.Context()))
		srcKey := genKey("src", "v")
		dstKey := genKey("dst", "v")
		clonedMap, order, err := rewriteCloneViewInfos(map[string]*tableInfo{srcKey: srcView}, []string{srcKey}, "src", "dst", 0)
		require.NoError(t, err)
		require.Equal(t, []string{dstKey}, order)

		bh := &restoreViewStarColsCaptureExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext("dst")}
		bh.init()
		require.NoError(t, executeViewCreateSQLForRestore(t.Context(), bh, clonedMap[dstKey]))
		require.True(t, bh.hasMethod)
		require.True(t, bh.isRestore)
		require.Equal(t, []string{"id", "x"}, bh.gotCols)
	})

	t.Run("legacy view restore preserves nil star_source_cols with isRestore=true", func(t *testing.T) {
		v := &tableInfo{dbName: "src", tblName: "v", typ: view, viewDef: string(legacyRaw)}
		require.NoError(t, v.loadViewCreation(t.Context()))

		bh := &restoreViewStarColsCaptureExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext("src")}
		bh.init()
		require.NoError(t, executeViewCreateSQLForRestore(t.Context(), bh, v))
		require.True(t, bh.hasMethod)
		require.True(t, bh.isRestore)
		require.Nil(t, bh.gotCols)
	})

	t.Run("B2 legacy unrenamed star view forwards catalog visible columns across snapshot, clone, TS restore, and PITR", func(t *testing.T) {
		const (
			dbName    = "src_legacy"
			accountID = uint32(7)
			ts        = int64(8888)
		)
		legacyUnrenamedRaw, err := json.Marshal(map[string]any{
			"Stmt":            "create view src_legacy.v2 as select * from src_legacy.v1",
			"DefaultDatabase": dbName,
		})
		require.NoError(t, err)
		legacyExplicitRaw, err := json.Marshal(map[string]any{
			"Stmt":            "create view src_legacy.v_named(c1, c2) as select * from src_legacy.t",
			"DefaultDatabase": dbName,
		})
		require.NoError(t, err)
		modernRaw, err := json.Marshal(map[string]any{
			"Stmt":             "create view src_legacy.v_modern as select * from src_legacy.v1",
			"DefaultDatabase":  dbName,
			"star_source_cols": []string{"id", "a", "b"},
		})
		require.NoError(t, err)

		listSQL := buildTableInfoListSQL(dbName, "", timestamp.Timestamp{PhysicalTime: ts}, accountID)
		moColsSQL := fmt.Sprintf(
			"select %s from %s.mo_columns {MO_TS = %d} where %s = %d and %s = '%s' and %s = '%s' and %s = 0 and %s = 0 order by %s",
			catalog.SystemColAttr_Name, moCatalog, ts,
			catalog.SystemColAttr_AccID, accountID,
			catalog.SystemColAttr_DBName, dbName,
			catalog.SystemColAttr_RelName, "v2",
			catalog.SystemColAttr_IsHidden, catalog.SystemColAttr_IsDropped, catalog.SystemColAttr_Num,
		)

		setupBH := func(colsRows [][]interface{}) *backgroundExecTest {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[listSQL] = newMrsForRestoreStringRows(
				[]string{"relname", "table_type", "relkind", "viewdef"},
				[][]interface{}{
					{"v2", "VIEW", catalog.SystemViewRel, string(legacyUnrenamedRaw)},
					{"v_named", "VIEW", catalog.SystemViewRel, string(legacyExplicitRaw)},
					{"v_modern", "VIEW", catalog.SystemViewRel, string(modernRaw)},
				},
			)
			bh.sql2result[moColsSQL] = newMrsForRestoreStringRows([]string{catalog.SystemColAttr_Name}, colsRows)
			return bh
		}

		ctx := defines.AttachAccountId(t.Context(), accountID)
		snapshot := &plan.Snapshot{
			Tenant: &plan.SnapshotTenant{TenantID: accountID},
			TS:     &timestamp.Timestamp{PhysicalTime: ts},
		}

		for _, loader := range []struct {
			name string
			run  func(*backgroundExecTest) ([]*tableInfo, error)
		}{
			{"snapshot/clone getTableInfos", func(bh *backgroundExecTest) ([]*tableInfo, error) {
				return getTableInfos(ctx, "", bh, snapshot, dbName, "")
			}},
			{"timestamp getTableInfosFromTS", func(bh *backgroundExecTest) ([]*tableInfo, error) {
				return getTableInfosFromTS(ctx, "", bh, dbName, "", ts, accountID, accountID+1)
			}},
			{"PITR getTableInfoWithPitr", func(bh *backgroundExecTest) ([]*tableInfo, error) {
				return getTableInfoWithPitr(ctx, "", bh, "pitr_test", ts, dbName, "")
			}},
		} {
			t.Run(loader.name, func(t *testing.T) {
				bh := setupBH([][]interface{}{{"id"}, {"a"}, {"b"}})
				infos, err := loader.run(bh)
				require.NoError(t, err)
				// Only v2 (legacy unrenamed star) should query mo_columns — NOT v_named or v_modern.
				require.Equal(t, []string{listSQL, moColsSQL}, bh.executedSQLs)
				require.Len(t, infos, 3)

				// v2: carries catalog [id, a, b] with fromLegacyCatalog=true across direct restore and CLONE rewrite.
				capExec := &restoreViewStarColsCaptureExec{backgroundExecTest: &backgroundExecTest{}, compiler: InitTxnCompilerContext(dbName)}
				capExec.init()
				require.NoError(t, executeViewCreateSQLForRestore(t.Context(), capExec, infos[0]))
				require.True(t, capExec.hasMethod)
				require.True(t, capExec.hasLegacyMethod, "TxnCompilerContext must expose GetRestoreViewStarSourceColsFromLegacyCatalog")
				require.True(t, capExec.isRestore)
				require.True(t, capExec.fromLegacyCatalog)
				require.Equal(t, []string{"id", "a", "b"}, capExec.gotCols)

				srcKey := genKey(dbName, "v2")
				dstKey := genKey("dst_legacy", "v2")
				clonedMap, _, err := rewriteCloneViewInfos(map[string]*tableInfo{srcKey: infos[0]}, []string{srcKey}, dbName, "dst_legacy", 0)
				require.NoError(t, err)
				require.NoError(t, executeViewCreateSQLForRestore(t.Context(), capExec, clonedMap[dstKey]))
				require.True(t, capExec.isRestore)
				require.True(t, capExec.fromLegacyCatalog)
				require.Equal(t, []string{"id", "a", "b"}, capExec.gotCols)

				// v_named (legacy explicit list): must NOT fabricate star_source_cols from outer aliases.
				require.NoError(t, executeViewCreateSQLForRestore(t.Context(), capExec, infos[1]))
				require.True(t, capExec.isRestore)
				require.False(t, capExec.fromLegacyCatalog)
				require.Nil(t, capExec.gotCols)

				// v_modern: carries persisted JSON star_source_cols with fromLegacyCatalog=false.
				require.NoError(t, executeViewCreateSQLForRestore(t.Context(), capExec, infos[2]))
				require.True(t, capExec.isRestore)
				require.False(t, capExec.fromLegacyCatalog)
				require.Equal(t, []string{"id", "a", "b"}, capExec.gotCols)

				// Missing catalog columns for legacy unrenamed star view must fail loudly (never silently re-expand).
				bhEmpty := setupBH(nil)
				_, err = loader.run(bhEmpty)
				require.ErrorContains(t, err, "missing stored visible columns for legacy star view")
			})
		}
	})
}

func restoreTestExecutedSQLContains(bh *backgroundExecTest, needle string) bool {
	for _, sql := range bh.executedSQLs {
		if strings.Contains(sql, needle) {
			return true
		}
	}
	return false
}

type restoreGeneratedMetadataContext struct {
	*plan.MockCompilerContext
	def *plan.TableDef
}

func (c *restoreGeneratedMetadataContext) Resolve(db, table string, _ *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	if db == c.def.DbName && table == c.def.Name {
		return &plan.ObjectRef{}, c.def, nil
	}
	return nil, nil, nil
}

type restoreGeneratedMetadataExec struct {
	*backgroundExecTest
	t        *testing.T
	compiler *restoreGeneratedMetadataContext
}

func (b *restoreGeneratedMetadataExec) Exec(ctx context.Context, sql string) error {
	stmt, err := mysql.ParseOne(ctx, sql, 0)
	require.NoError(b.t, err)
	defer stmt.Free()
	b.compiler.SetContext(ctx)
	built, err := plan.BuildPlan(b.compiler, stmt, false)
	if err != nil {
		return err
	}
	query := built.GetQuery()
	if query == nil {
		query = built.GetDdl().GetQuery()
	}
	require.NotNil(b.t, query)
	last := query.Nodes[query.Steps[len(query.Steps)-1]]
	ddl := last.ProjectList[1].GetLit().GetSval()
	rows := &MysqlResultSet{}
	for _, name := range []string{"Table", "Create Table"} {
		col := &MysqlColumn{}
		col.SetName(name)
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		rows.AddColumn(col)
	}
	rows.AddRow([]interface{}{b.compiler.def.Name, ddl})
	b.sql2result[sql] = rows
	return b.backgroundExecTest.Exec(ctx, sql)
}

func (b *restoreGeneratedMetadataExec) ExecRestore(ctx context.Context, sql string, _, _ uint32) error {
	return b.Exec(ctx, sql)
}

func TestRestoreGeneratedMetadataKeepsQuotedNames(t *testing.T) {
	for _, attribute := range []string{"a b", "a`b", "MiXeD"} {
		t.Run(attribute, func(t *testing.T) {
			const db, table = "SourceDB", "Order` Detail"
			compiler := &restoreGeneratedMetadataContext{MockCompilerContext: plan.NewMockCompilerContext(false)}
			compiler.DatabaseExistsFunc = func(name string, _ *plan.Snapshot) bool { return name == db }
			ctx := defines.AttachAccountId(t.Context(), 0)
			compiler.SetContext(ctx)
			input := fmt.Sprintf("CREATE TABLE %s (%s INT PRIMARY KEY, g INT AS (%s+1) STORED)",
				quoteIdentifierForSQL(table), quoteIdentifierForSQL(attribute), quoteIdentifierForSQL(attribute))
			stmt, err := mysql.ParseOne(ctx, input, 0)
			require.NoError(t, err)
			defer stmt.Free()
			built, err := plan.BuildPlan(compiler.MockCompilerContext, stmt, false)
			require.NoError(t, err)
			compiler.def = built.GetDdl().GetCreateTable().GetTableDef()
			compiler.def.Name, compiler.def.DbName = table, db
			// Simulate the display spelling persisted by the released binder.
			compiler.def.Cols[1].GeneratedCol.OriginString = attribute + " + 1"
			bh := &restoreGeneratedMetadataExec{backgroundExecTest: &backgroundExecTest{}, t: t, compiler: compiler}
			bh.init()
			const ts = 123
			for _, tc := range []struct {
				name string
				read func() (string, error)
			}{
				{"snapshot", func() (string, error) {
					return getCreateTableSql(ctx, bh, &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}}, db, table)
				}},
				{"PITR", func() (string, error) { return getCreateTableSqlWithTs(ctx, bh, ts, db, table) }},
				{"timestamp", func() (string, error) { return getCreateTableSqlFromTS(ctx, bh, db, table, ts, 0, 0) }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ddl, err := tc.read()
					require.NoError(t, err)
					require.Contains(t, ddl, quoteIdentifierForSQL(table))
					require.Contains(t, ddl, quoteIdentifierForSQL(attribute))
					require.Contains(t, ddl, "GENERATED ALWAYS AS (NULL)")
				})
			}
		})
	}
}

func TestRestoreSQLQuotesEmbeddedBackticks(t *testing.T) {
	const (
		dbName    = "db`name"
		tableName = "table`name"
		viewName  = "view`name"
	)
	qualifiedName := "`db``name`.`table``name`"

	require.Equal(t, "show create table "+qualifiedName, showCreateTableSQL(dbName, tableName))
	require.Equal(t, "use `db``name`", useDatabaseSQL(dbName))
	require.Equal(t, "CREATE DATABASE IF NOT EXISTS `db``name`", createDatabaseIfNotExistsSQL(dbName))
	require.Equal(t, "drop database if exists `db``name`", dropDatabaseIfExistsSQL(dbName))
	require.Equal(t, "drop table if exists "+qualifiedName, dropTableIfExistsSQL(dbName, tableName))
	require.Equal(t, "drop view if exists `view``name`", dropViewIfExistsSQL(viewName))
	require.Equal(t,
		"create table "+qualifiedName+" clone "+qualifiedName+" {MO_TS = 123 }",
		restoreTableDataByTsSQL(dbName, tableName, 123))
}

func Test_fkTablesTopoSortWithTS(t *testing.T) {
	convey.Convey("fkTablesTopoSortWithTS ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		_, err := fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs
		_, err = fkTablesTopoSortWithTS(ctx, bh, "", "", 0, 0, 0, nil)
		convey.So(err, convey.ShouldBeNil)
	})
}

func Test_getFkDepsWithTS(t *testing.T) {
	convey.Convey("getFkDepsWithTS ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		_, err := getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{types.Day_Hour, "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", types.Day_Hour, "db2", "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", types.Day_Hour, "table2"}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)

		sql = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs = newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", types.Day_Hour}})
		bh.sql2result[sql] = mrs

		_, err = getFkDepsWithTS(ctx, bh, "", "", 0, 0, 0)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_restoreAccountUsingClusterSnapshotToNew(t *testing.T) {
	convey.Convey("restoreAccountUsingClusterSnapshotToNew ", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		err := restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, "sp01", 0, accountRecord{accountName: "sys", accountId: 0}, 0, nil, false, false)
		convey.So(err, convey.ShouldNotBeNil)

		sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		mrs := newMrsForPitrRecord([][]interface{}{{"db1", "table1", "db2", "table2"}})
		bh.sql2result[sql] = mrs

		err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, "sp01", 0, accountRecord{accountName: "sys", accountId: 0}, 0, nil, false, false)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func Test_dropExistsAccount_InRestoreTransaction(t *testing.T) {
	convey.Convey("dropExistsAccount should not create new transaction during restore", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTestWithHistory{}
		bh.init()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        sysAccountName,
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      sysAccountID,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

		// Setup SQL results for dropExistsAccount
		// Note: No "begin;" should be executed since we're in restore transaction
		bh.sql2result["commit;"] = nil
		bh.sql2result["rollback;"] = nil

		// Setup SQL results for doDropAccount (called by dropExistsAccount)
		sql, _ := getSqlForCheckTenant(ctx, "test_acc")
		mrs := newMrsForGetAllAccounts([][]interface{}{
			{uint64(1), "test_acc", "open", uint64(1), nil},
		})
		bh.sql2result[sql] = mrs

		sql, _ = getSqlForDeleteAccountFromMoAccount(context.TODO(), "test_acc")
		bh.sql2result[sql] = nil

		for _, sql = range getSqlForDropAccount() {
			bh.sql2result[sql] = nil
		}

		bh.sql2result["show databases;"] = newMrsForSqlForShowDatabases([][]interface{}{})

		bh.sql2result["show tables from mo_catalog;"] = newMrsForShowTables([][]interface{}{})

		sql = fmt.Sprintf(getPubInfoSql, 1) + " order by update_time desc, created_time desc"
		bh.sql2result[sql] = newMrsForSqlForGetPubs([][]interface{}{})

		sql = "select 1 from mo_catalog.mo_columns where account_id = 0 and att_database = 'mo_catalog' and att_relname = 'mo_subs' and attname = 'sub_account_name'"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{{1}})

		sql = getSubsSql + " and sub_account_id = 1"
		bh.sql2result[sql] = newMrsForSqlForGetSubs([][]interface{}{})

		// Call dropExistsAccount (used in restoreToCluster)
		account := accountRecord{
			accountName: "test_acc",
			accountId:   1,
		}
		err := dropExistsAccount(ctx, ses, bh, "test_snapshot", account)

		convey.So(err, convey.ShouldBeNil)
		// Verify that "begin;" was NOT executed (restore scenario)
		// dropExistsAccount should not create new transaction during restore
		convey.So(bh.hasExecuted("begin;"), convey.ShouldBeFalse)
	})
}

// newMrsForSnapshotRecord creates a MysqlResultSet for full snapshot record query (select * from mo_snapshots)
// columns: snapshot_id, sname, ts, level, account_name, database_name, table_name, obj_id
func newMrsForSnapshotRecord(snapshotId, snapshotName string, ts int64, level, accountName, databaseName, tableName string, objId uint64) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("snapshot_id")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col1)

	col2 := &MysqlColumn{}
	col2.SetName("sname")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col2)

	col3 := &MysqlColumn{}
	col3.SetName("ts")
	col3.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col3)

	col4 := &MysqlColumn{}
	col4.SetName("level")
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col4)

	col5 := &MysqlColumn{}
	col5.SetName("account_name")
	col5.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col5)

	col6 := &MysqlColumn{}
	col6.SetName("database_name")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col6)

	col7 := &MysqlColumn{}
	col7.SetName("table_name")
	col7.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col7)

	col8 := &MysqlColumn{}
	col8.SetName("obj_id")
	col8.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col8)

	mrs.AddRow([]interface{}{snapshotId, snapshotName, ts, level, accountName, databaseName, tableName, objId})

	return mrs
}

// newMrsForDatabaseNames creates a MysqlResultSet for database names query
func newMrsForDatabaseNames(dbNames []string) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("datname")
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col1)

	for _, dbName := range dbNames {
		mrs.AddRow([]interface{}{dbName})
	}

	return mrs
}

// newMrsForPublicationInfo creates a MysqlResultSet for publication info query
func newMrsForPublicationInfo(accountID uint64, accountName, pubName, dbName string, dbID uint64, tableList, accountList string) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("account_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col1)

	col2 := &MysqlColumn{}
	col2.SetName("account_name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col2)

	col3 := &MysqlColumn{}
	col3.SetName("pub_name")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col3)

	col4 := &MysqlColumn{}
	col4.SetName("database_name")
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col4)

	col5 := &MysqlColumn{}
	col5.SetName("database_id")
	col5.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col5)

	col6 := &MysqlColumn{}
	col6.SetName("table_list")
	col6.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col6)

	col7 := &MysqlColumn{}
	col7.SetName("account_list")
	col7.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col7)

	mrs.AddRow([]interface{}{accountID, accountName, pubName, dbName, dbID, tableList, accountList})

	return mrs
}

// newMrsEmpty creates an empty MysqlResultSet
func newMrsEmpty() *MysqlResultSet {
	return &MysqlResultSet{}
}

func Test_handleGetSnapshotTs(t *testing.T) {
	convey.Convey("handleGetSnapshotTs success case", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query (permission check)
		// account_list contains "test_tenant" so permission check should pass
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query (select * from mo_snapshots)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set contains the snapshot ts
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 1)
	})

	convey.Convey("handleGetSnapshotTs snapshot not found", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query - empty result (snapshot not found)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "nonexistent_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsEmpty()

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "nonexistent_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "find 0 snapshot records")
	})

	convey.Convey("handleGetSnapshotTs publication permission denied", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "unauthorized_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant" so permission check should fail
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("handleGetSnapshotTs publication not found", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result (publication not found)
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		ic := &InternalCmdGetSnapshotTs{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "nonexistent_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetSnapshotTs(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})
}

func Test_handleGetDatabases(t *testing.T) {
	convey.Convey("handleGetDatabases success case", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query (permission check)
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for database names query
		dbSQL := fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database{MO_TS = %d} WHERE account_id = %d", int64(1234567890), 100)
		bh.sql2result[dbSQL] = newMrsForDatabaseNames([]string{"db1", "db2", "db3"})

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set contains the database names
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 3)
	})

	convey.Convey("handleGetDatabases snapshot not found", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query - empty result (snapshot not found)
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "nonexistent_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsEmpty()

		ic := &InternalCmdGetDatabases{
			snapshotName:    "nonexistent_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "find 0 snapshot records")
	})

	convey.Convey("handleGetDatabases permission denied", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "unauthorized_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant"
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("handleGetDatabases empty database list", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for database names query - empty result
		dbSQL := fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database{MO_TS = %d} WHERE account_id = %d", int64(1234567890), 100)
		bh.sql2result[dbSQL] = newMrsForDatabaseNames([]string{})

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "test_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set is empty but has correct column
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, 1)
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, 0)
	})

	convey.Convey("handleGetDatabases publication not found", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		ic := &InternalCmdGetDatabases{
			snapshotName:    "test_snapshot",
			accountName:     "pub_account",
			publicationName: "nonexistent_pub",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetDatabases(ses, execCtx, ic)
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})
}

func Test_getAccountFromPublication(t *testing.T) {
	convey.Convey("getAccountFromPublication success case", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		accountID, accountName, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "test_tenant")
		convey.So(err, convey.ShouldBeNil)
		convey.So(accountID, convey.ShouldEqual, uint64(100))
		convey.So(accountName, convey.ShouldEqual, "pub_account")
	})

	convey.Convey("getAccountFromPublication publication not found", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query - empty result
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "nonexistent_pub")
		bh.sql2result[pubQuerySQL] = newMrsEmpty()

		_, _, err := getAccountFromPublication(ctx, bh, "pub_account", "nonexistent_pub", "test_tenant")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not exist")
	})

	convey.Convey("getAccountFromPublication permission denied", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		// account_list does NOT contain "unauthorized_tenant"
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "other_tenant",
		)

		_, _, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "unauthorized_tenant")
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(err.Error(), convey.ShouldContainSubstring, "does not have permission")
	})

	convey.Convey("getAccountFromPublication with 'all' in account_list", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query with "all" in account_list
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "all",
		)

		// Any tenant should be able to access when account_list contains "all"
		accountID, accountName, err := getAccountFromPublication(ctx, bh, "pub_account", "test_pub", "any_tenant")
		convey.So(err, convey.ShouldBeNil)
		convey.So(accountID, convey.ShouldEqual, uint64(100))
		convey.So(accountName, convey.ShouldEqual, "pub_account")
	})
}

// newMrsForMoIndexes creates a MysqlResultSet for mo_indexes query
// columns: table_id, name, algo_table_type, index_table_name
func newMrsForMoIndexes(records [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}

	col1 := &MysqlColumn{}
	col1.SetName("table_id")
	col1.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col1)

	col2 := &MysqlColumn{}
	col2.SetName("name")
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col2)

	col3 := &MysqlColumn{}
	col3.SetName("algo_table_type")
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col3)

	col4 := &MysqlColumn{}
	col4.SetName("index_table_name")
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	mrs.AddColumn(col4)

	for _, record := range records {
		mrs.AddRow(record)
	}

	return mrs
}

// Test_handleGetMoIndexes_GoodPath tests the good path of handleGetMoIndexes
func Test_handleGetMoIndexes_GoodPath(t *testing.T) {
	convey.Convey("handleGetMoIndexes good path - with snapshot", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "account", "", "", "", uint64(1),
		)

		// Setup mock result for mo_indexes query with snapshot timestamp
		indexSQL := fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes{MO_TS = %d} WHERE table_id = %d", int64(1234567890), 12345)
		bh.sql2result[indexSQL] = newMrsForMoIndexes([][]interface{}{
			{uint64(12345), "idx_primary", "", ""},
			{uint64(12345), "idx_name", "ivfflat", "__mo_index_idx_name"},
		})

		ic := &InternalCmdGetMoIndexes{
			tableId:                 12345,
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			snapshotName:            "test_snapshot",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetMoIndexes(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(2))
	})

	convey.Convey("handleGetMoIndexes good path - without snapshot (use current timestamp)", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for mo_indexes query without snapshot (current timestamp)
		indexSQL := fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes WHERE table_id = %d", 12345)
		bh.sql2result[indexSQL] = newMrsForMoIndexes([][]interface{}{
			{uint64(12345), "idx_primary", "", ""},
		})

		ic := &InternalCmdGetMoIndexes{
			tableId:                 12345,
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			snapshotName:            "-", // Use "-" to indicate no snapshot
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleGetMoIndexes(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(1))
	})
}

// Test_handleInternalGetDdl_GoodPath tests the good path of handleInternalGetDdl
func Test_handleInternalGetDdl_GoodPath(t *testing.T) {
	convey.Convey("handleInternalGetDdl good path", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := newTestSession(t, ctrl)
		defer ses.Close()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		setPu("", pu)
		ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
		rm, _ := NewRoutineManager(ctx, "")
		ses.rm = rm

		tenant := &TenantInfo{
			Tenant:        "test_tenant",
			User:          rootName,
			DefaultRole:   moAdminRoleName,
			TenantID:      1,
			UserID:        rootID,
			DefaultRoleID: moAdminRoleID,
		}
		ses.SetTenantInfo(tenant)
		ses.mrs = &MysqlResultSet{}

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(1))

		// Setup mock engine and txn handler
		mockEng := mock_frontend.NewMockEngine(ctrl)
		mockEng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

		mockTxnOp := mock_frontend.NewMockTxnOperator(ctrl)
		mockTxnOp.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		mockTxnOp.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		mockTxnOp.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		mockTxnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		mockTxnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		mockTxnOp.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		mockTxnOp.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()
		mockTxnOp.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()

		// Setup TxnHandler with mock engine and txn
		txnHandler := InitTxnHandler("", mockEng, ctx, mockTxnOp)
		ses.txnHandler = txnHandler

		// Setup mock result for publication info query
		pubQuerySQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, "pub_account", "test_pub")
		bh.sql2result[pubQuerySQL] = newMrsForPublicationInfo(
			uint64(100), "pub_account", "test_pub", "test_db", uint64(1), "*", "test_tenant,all",
		)

		// Setup mock result for snapshot record query
		snapshotRecordSQL := fmt.Sprintf("select * from mo_catalog.mo_snapshots where sname = '%s'", "test_snapshot")
		bh.sql2result[snapshotRecordSQL] = newMrsForSnapshotRecord(
			"snap-001", "test_snapshot", int64(1234567890), "table", "sys", "test_db", "test_table", uint64(1),
		)

		// Stub ComputeDdlBatchWithSnapshotFunc to return a mock batch
		mp := ses.GetMemPool()
		mockBatch := newDdlBatchForTest(mp, [][]interface{}{
			{"test_db", "test_table", int64(100), "CREATE TABLE test_table (id INT)"},
		})

		ddlStub := gostub.Stub(&ComputeDdlBatchWithSnapshotFunc, func(
			ctx context.Context,
			databaseName string,
			tableName string,
			eng engine.Engine,
			mp *mpool.MPool,
			txnOp TxnOperator,
			snapshotTs int64,
		) (*batch.Batch, error) {
			return mockBatch, nil
		})
		defer ddlStub.Reset()

		ic := &InternalCmdGetDdl{
			snapshotName:            "test_snapshot",
			subscriptionAccountName: "pub_account",
			publicationName:         "test_pub",
			level:                   "table",
			dbName:                  "test_db",
			tableName:               "test_table",
		}

		execCtx := &ExecCtx{
			reqCtx: ctx,
			ses:    ses,
		}

		err := handleInternalGetDdl(ses, execCtx, ic)
		convey.So(err, convey.ShouldBeNil)

		// Verify result set
		mrs := ses.GetMysqlResultSet()
		convey.So(mrs.GetColumnCount(), convey.ShouldEqual, uint64(4))
		convey.So(mrs.GetRowCount(), convey.ShouldEqual, uint64(1))
	})
}

// newDdlBatchForTest creates a batch for DDL test
// columns: dbname, tablename, tableid, tablesql
func newDdlBatchForTest(mp *mpool.MPool, records [][]interface{}) *batch.Batch {
	bat := batch.New([]string{"dbname", "tablename", "tableid", "tablesql"})
	bat.Vecs = []*vector.Vector{
		vector.NewVec(types.T_varchar.ToType()),
		vector.NewVec(types.T_varchar.ToType()),
		vector.NewVec(types.T_int64.ToType()),
		vector.NewVec(types.T_varchar.ToType()),
	}

	for _, record := range records {
		_ = vector.AppendBytes(bat.Vecs[0], []byte(record[0].(string)), false, mp)
		_ = vector.AppendBytes(bat.Vecs[1], []byte(record[1].(string)), false, mp)
		_ = vector.AppendFixed[int64](bat.Vecs[2], record[2].(int64), false, mp)
		_ = vector.AppendBytes(bat.Vecs[3], []byte(record[3].(string)), false, mp)
	}
	bat.SetRowCount(len(records))

	return bat
}

// TestDataBranchAuditFkDepsEscapesQuotedNames verifies every FK dependency
// lookup used by CLONE, snapshot restore, and PITR restore. Legal quoted
// identifiers must survive the SQL literal boundary and still produce the
// dependency order consumed by the restore path (issue #26144).
func TestDataBranchAuditFkDepsEscapesQuotedNames(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, _ := NewRoutineManager(ctx, "")
	ses.rm = rm

	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(sysAccountID))

	const (
		dbName  = `db'name\part`
		tblName = `child'name\part`
		refDB   = `parent'db`
		refTbl  = `parent'table`
		baseSQL = "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
		filters = ` where db_name = 'db''name\\part' and table_name = 'child''name\\part'`
	)
	wantOrder := []string{genKey(refDB, refTbl), genKey(dbName, tblName)}
	result := newMrsForPitrRecord([][]interface{}{{dbName, tblName, refDB, refTbl}})

	tests := []struct {
		name string
		sql  string
		run  func(*backgroundExecTest) ([]string, error)
	}{{
		name: "clone and snapshot",
		sql:  baseSQL + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSort(ctx, bh, nil, dbName, tblName, nil)
		},
	}, {
		name: "pitr restore",
		sql:  baseSQL + " {MO_TS = 42}" + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSortInPitrRestore(ctx, bh, 42, dbName, tblName, nil)
		},
	}, {
		name: "cross-account snapshot restore",
		sql:  baseSQL + " {MO_TS = 42}" + filters,
		run: func(bh *backgroundExecTest) ([]string, error) {
			return fkTablesTopoSortWithTS(ctx, bh, dbName, tblName, 42, 7, 8, nil)
		},
	}}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bh := &backgroundExecTest{}
			bh.init()
			bh.sql2result[tc.sql] = result

			got, err := tc.run(bh)
			require.NoError(t, err)
			require.Equal(t, wantOrder, got)
			require.Equal(t, []string{tc.sql}, bh.executedSQLs)
		})
	}
}

type queryPublicationSnapshotExecutor struct {
	*backgroundExecTest
	t              *testing.T
	source, target uint32
	restoreCalls   int
}

func (b *queryPublicationSnapshotExecutor) Exec(ctx context.Context, sql string) error {
	b.t.Helper()
	account, err := defines.GetAccountId(ctx)
	require.NoError(b.t, err)
	require.Equal(b.t, b.target, account)
	return b.backgroundExecTest.Exec(ctx, sql)
}

func (b *queryPublicationSnapshotExecutor) ExecRestore(ctx context.Context, sql string, source, target uint32) error {
	b.t.Helper()
	require.Equal(b.t, b.source, source)
	require.Equal(b.t, b.target, target)
	require.Contains(b.t, sql, "{MO_TS = 42 }")
	require.NotContains(b.t, sql, "SNAPSHOT")
	b.restoreCalls++
	return b.backgroundExecTest.ExecRestore(ctx, sql, source, target)
}

func TestQueryPublicationSnapshotRestoreUsesHistoricalSource(t *testing.T) {
	ctx := trackQueryPublicationRestore(defines.AttachAccountId(t.Context(), sysAccountID))
	tbl := &tableInfo{dbName: "app", tblName: "parent", relKind: catalog.SystemOrdinaryRel}
	for _, target := range []uint32{17, 29} {
		background := &backgroundExecTest{}
		background.init()
		bh := &queryPublicationSnapshotExecutor{backgroundExecTest: background, t: t, source: 17, target: target}
		accountTables := map[string]*tableInfo{"app.parent": tbl}
		err := restoreTablesWithFk(ctx, "", bh, "sp", []string{"app.parent"}, accountTables, 17, target, 42)
		require.NoError(t, err)
		require.True(t, restoreTestExecutedSQLContains(background, restoreTableDataByTsSQL("app", "parent", 42)))
		if target == 17 {
			require.Zero(t, bh.restoreCalls)
		} else {
			require.Equal(t, 1, bh.restoreCalls)
		}
	}
}
