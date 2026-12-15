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

package frontend

import (
	"context"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func fkTablesTopoSortWithTS(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	tblName string,
	ts int64,
	from,
	to uint32,
	tableInfos []*tableInfo,
) (sortedTbls []string, err error) {
	newCtx := defines.AttachAccountId(ctx, from)
	getLogger("").Info(fmt.Sprintf("[%d:%d] start to get fk tables topo sort from account %d", from, ts, from))
	fkDeps, err := getFkDepsWithTS(newCtx, bh, dbName, tblName, ts, from, to)
	if err != nil {
		return
	}
	return topoSortRestoreFkDeps(ctx, fkDeps, tableInfos)
}

func getFkDepsWithTS(ctx context.Context, bh BackgroundExec, db string, tbl string, ts int64, from, to uint32) (ans map[string][]string, err error) {
	sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}

	if len(db) > 0 {
		sql += fmt.Sprintf(" where db_name = %s", quoteSQLStringLiteral(db))
		if len(tbl) > 0 {
			sql += fmt.Sprintf(" and table_name = %s", quoteSQLStringLiteral(tbl))
		}
	}

	getLogger("").Info(fmt.Sprintf("[%d:%d] get fk deps sql: %s", from, ts, sql))

	bh.ClearExecResultSet()
	if err = bh.ExecRestore(ctx, sql, from, to); err != nil {
		return
	}
	resultSet, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	ans = make(map[string][]string)
	var dbName, tblName string
	var referDbName, referTblName string

	for _, rs := range resultSet {
		for row := uint64(0); row < rs.GetRowCount(); row++ {
			if dbName, err = rs.GetString(ctx, row, 0); err != nil {
				return
			}
			if tblName, err = rs.GetString(ctx, row, 1); err != nil {
				return
			}
			if referDbName, err = rs.GetString(ctx, row, 2); err != nil {
				return
			}
			if referTblName, err = rs.GetString(ctx, row, 3); err != nil {
				return
			}

			u := genKey(dbName, tblName)
			v := genKey(referDbName, referTblName)
			ans[u] = append(ans[u], v)
		}
	}
	return
}

func getTableInfoMapFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	tblName string,
	tblKeys []string,
	ts int64,
	from,
	to uint32) (tblInfoMap map[string]*tableInfo, err error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to get table info map from dropped account %d", from, ts, from))
	newCtx := defines.AttachAccountId(ctx, from)

	tblInfoMap = make(map[string]*tableInfo)

	for _, key := range tblKeys {
		if _, ok := tblInfoMap[key]; ok {
			return
		}

		// filter by dbName and tblName
		d, t := splitKey(key)
		if needSkipDb(d) || needSkipTable(from, d, t) {
			continue
		}
		if dbName != "" && dbName != d {
			continue
		}
		if tblName != "" && tblName != t {
			continue
		}

		if tblInfoMap[key], err = getTableInfoFromTS(newCtx, sid, bh, d, t, ts, from, to); err != nil {
			return
		}
	}
	return
}

func getTableInfoFromTS(ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName,
	tblName string,
	ts int64,
	from,
	to uint32) (*tableInfo, error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d]start to get table info: datatabse `%s`, table `%s`", from, ts, dbName, tblName))
	tableInfos, err := getTableInfosFromTS(ctx, sid, bh, dbName, tblName, ts, from, to)
	if err != nil {
		return nil, err
	}

	// if table doesn't exist, return nil
	if len(tableInfos) == 0 {
		return nil, nil
	}
	return tableInfos[0], nil
}

func getTableInfosFromTS(ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	tblName string,
	ts int64,
	from,
	to uint32) ([]*tableInfo, error) {
	newCtx := defines.AttachAccountId(ctx, from)
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to get table info: datatabse `%s`, table `%s`", from, ts, dbName, tblName))
	tableInfos, err := showFullTablesFromTS(newCtx, sid, bh, dbName, tblName, ts, from, to)
	if err != nil {
		return nil, err
	}

	// only recreated snapshot tables need create sql
	if ts <= 0 {
		return tableInfos, nil
	}
	return fillTableCreateSQLsForRestore(
		sid,
		fmt.Sprintf("%d:%d", from, ts),
		tableInfos,
		func(tblInfo *tableInfo) (string, error) {
			if isSequence(tblInfo) {
				return getCreateSequenceSQL(
					newCtx,
					timestamp.Timestamp{PhysicalTime: ts},
					tblInfo.dbName,
					tblInfo.tblName,
					func(queryCtx context.Context, sql string, colIndices ...uint64) ([][]string, error) {
						return getStringColsListFromTS(queryCtx, bh, sql, from, to, colIndices...)
					},
				)
			}
			if sql, ok := materializedViewCreateSQL(tblInfo); ok {
				return sql, nil
			}
			return getCreateTableSqlFromTS(newCtx, bh, tblInfo.dbName, tblInfo.tblName, ts, from, to)
		},
	)
}

func showFullTablesFromTS(ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	tblName string,
	ts int64,
	from,
	to uint32) ([]*tableInfo, error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to show full table `%s.%s`", from, ts, dbName, tblName))
	newCtx := defines.AttachAccountId(ctx, from)
	sql := buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: ts}, from)

	getLogger(sid).Info(fmt.Sprintf("[%d:%d] show full table `%s.%s` sql: %s", from, ts, dbName, tblName, sql))
	// cols: table name, table type, relkind, view definition
	colsList, err := getStringColsListFromTS(newCtx, bh, sql, from, to, 0, 1, 2, 3)
	if err != nil {
		return nil, err
	}

	ans := make([]*tableInfo, len(colsList))
	for i, cols := range colsList {
		ans[i] = &tableInfo{
			dbName:  dbName,
			tblName: cols[0],
			typ:     tableType(cols[1]),
			relKind: cols[2],
			viewDef: cols[3],
		}
	}
	classifyMaterializedViewInfos(ans)

	if err := annotateMaterializedViewStates(ans, dbName, timestamp.Timestamp{PhysicalTime: ts}, from,
		func(query string, indices ...uint64) ([][]string, error) {
			return getStringColsListFromTS(newCtx, bh, query, from, to, indices...)
		}); err != nil {
		return nil, err
	}
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] show full table `%s.%s`, get table number `%d`", from, ts, dbName, tblName, len(ans)))
	return ans, nil
}

func getStringColsListFromTS(ctx context.Context, bh BackgroundExec, sql string, from, to uint32, colIndices ...uint64) (ans [][]string, err error) {
	bh.ClearExecResultSet()
	if err = bh.ExecRestore(ctx, sql, from, to); err != nil {
		return
	}

	resultSet, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	for _, rs := range resultSet {
		for row := uint64(0); row < rs.GetRowCount(); row++ {
			ansRow := make([]string, len(colIndices))
			for i := 0; i < len(colIndices); i++ {
				if ansRow[i], err = rs.GetString(ctx, row, colIndices[i]); err != nil {
					return nil, err
				}
			}
			ans = append(ans, ansRow)
		}
	}
	return
}

func getCreateTableSqlFromTS(ctx context.Context, bh BackgroundExec, dbName string, tblName string, ts int64, from, to uint32) (string, error) {
	getLogger("").Info(fmt.Sprintf("[%d:%d] start to get create table sql: datatabse `%s`, table `%s`", from, ts, dbName, tblName))
	newCtx := defines.AttachAccountId(ctx, from)
	sql := showCreateTableSQL(dbName, tblName)
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}

	// cols: table_name, create_sql
	colsList, err := getStringColsListFromTS(newCtx, bh, sql, from, to, 1)
	if err != nil {
		return "", err
	}
	if len(colsList) == 0 || len(colsList[0]) == 0 {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}
	return colsList[0][0], nil
}

func restoreToAccountFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	isRestoreCluster bool,
	subDbToRestore map[string]*subDbRestoreRecord,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to restore account: %v, restore timestamp : %d", restoreAccount, snapshotTs, restoreAccount, snapshotTs))

	var currentDBNames, restoreDBNames []string
	toCtx := defines.AttachAccountId(ctx, toAccountId)

	if restoreDBNames, err = showDatabasesFromTS(ctx, sid, bh, snapshotTs, restoreAccount, toAccountId); err != nil {
		return
	}

	// delete current dbs from to account
	if currentDBNames, err = showDatabases(toCtx, sid, bh, ""); err != nil {
		return
	}

	for _, dbName := range currentDBNames {
		if needSkipDb(dbName) {
			if toAccountId == 0 && dbName == moCatalog {
				// drop existing cluster tables
				if err = dropClusterTable(toCtx, sid, bh, "", toAccountId); err != nil {
					return
				}
			}
			continue
		}

		getLogger(sid).Info(fmt.Sprintf("[%d:%d]drop current exists db: %v", restoreAccount, snapshotTs, dbName))
		if err = dropDb(toCtx, bh, dbName); err != nil {
			return
		}
	}

	// restore dbs
	for _, dbName := range restoreDBNames {
		if needSkipDb(dbName) {
			getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore db: %v", restoreAccount, snapshotTs, dbName))
			continue
		}
		if err = restoreDatabaseFromTS(ctx,
			sid,
			bh,
			dbName,
			snapshotTs,
			restoreAccount,
			toAccountId,
			fkTableMap,
			viewMap,
			isRestoreCluster,
			subDbToRestore); err != nil {
			return
		}
	}

	// restore system db
	if err = restoreSystemDatabaseFromTS(ctx,
		sid,
		bh,
		snapshotTs,
		restoreAccount,
		toAccountId,
		isRestoreCluster,
	); err != nil {
		return
	}

	return
}

func preflightLogicalRestoreAccountFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotTS int64,
	sourceAccount uint32,
	targetAccount uint32,
) error {
	databaseNames, err := showDatabasesFromTS(
		ctx, sid, bh, snapshotTS, sourceAccount, targetAccount,
	)
	if err != nil {
		return err
	}
	return preflightLogicalRestoreDatabases(
		ctx,
		databaseNames,
		currentProtocolVersionForService(bh.Service()),
		func(dbName string) (logicalRestoreDatabaseDefinition, error) {
			return getCreateDatabaseSqlFromTS(
				ctx, sid, bh, dbName, snapshotTS, sourceAccount, targetAccount,
			)
		},
	)
}

func showDatabasesFromTS(ctx context.Context, sid string, bh BackgroundExec, ts int64, from, to uint32) ([]string, error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to get all database ", from, ts))
	newCtx := defines.AttachAccountId(ctx, from)
	sql := "show databases"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}

	// cols: dbname
	colsList, err := getStringColsListFromTS(newCtx, bh, sql, from, to, 0)
	if err != nil {
		return nil, err
	}

	dbNames := make([]string, len(colsList))
	for i, cols := range colsList {
		dbNames[i] = cols[0]
	}
	return dbNames, nil
}

func restoreDatabaseFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	isRestoreCluster bool,
	subDbToRestore map[string]*subDbRestoreRecord,
) (err error) {

	var definition logicalRestoreDatabaseDefinition
	var isSubDb bool
	definition, err = getCreateDatabaseSqlFromTS(ctx, sid, bh, dbName, snapshotTs, restoreAccount, toAccountId)
	if err != nil {
		return
	}
	createDbSql := definition.createSQL

	toCtx := defines.AttachAccountId(ctx, toAccountId)
	toCtx, err = prepareLogicalRestoreDatabase(
		toCtx, dbName, definition, currentProtocolVersionForService(bh.Service()),
	)
	if err != nil {
		return
	}
	// if restore to table, check if the db is sub db
	isSubDb, err = checkDbWhetherSub(ctx, createDbSql)
	if err != nil {
		return
	}

	if isRestoreCluster && isSubDb {
		// if restore to cluster, and the db is sub, append the sub db to restore list
		getLogger(sid).Info(fmt.Sprintf("[%d:%d] append sub db to restore list: %v, at restore cluster account %d", restoreAccount, snapshotTs, dbName, toAccountId))
		key := genKey(fmt.Sprint(restoreAccount), dbName)
		subDbToRestore[key] = NewSubDbRestoreRecord(dbName, restoreAccount, toAccountId, createDbSql, snapshotTs)
		return
	}

	// if current account is not to account id, and the db is sub db, skip restore
	if restoreAccount != toAccountId && isSubDb {
		getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore subscription db: %v, current account is not to account", restoreAccount, snapshotTs, dbName))
		return
	}

	var isMasterDb bool
	isMasterDb, err = checkDatabaseIsMaster(toCtx, sid, bh, fmt.Sprintf("%d:%d", restoreAccount, snapshotTs), dbName)
	if err != nil {
		return err
	}
	if isMasterDb {
		getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore master db: %v, which has been referenced by foreign keys", restoreAccount, snapshotTs, dbName))
		return
	}

	// drop db
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to drop database: %v", restoreAccount, snapshotTs, dbName))
	if err = dropDb(toCtx, bh, dbName); err != nil {
		return
	}

	if isSubDb {
		var isPubExist bool
		isPubExist, err = checkPubExistOrNot(toCtx, sid, bh, "", dbName, snapshotTs)
		if err != nil {
			return err
		}
		if !isPubExist {
			getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore db: %v, no publication", restoreAccount, snapshotTs, dbName))
			return
		}

		// create db with publication
		getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to create db with pub: %v, create db sql: %s", restoreAccount, snapshotTs, dbName, createDbSql))
		if err = execRestoreCreateDatabase(toCtx, bh, dbName, createDbSql); err != nil {
			return
		}

		return
	} else {
		createDbSql = appendDatabaseDefaultsSQL(createDatabaseIfNotExistsSQL(dbName), definition.defaults)
		// create db
		getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to create db: %v, create db sql: %s", restoreAccount, snapshotTs, dbName, createDbSql))
		if err = execRestoreCreateDatabase(toCtx, bh, dbName, createDbSql); err != nil {
			return
		}
	}

	tableInfos, err := getTableInfosFromTS(ctx, sid, bh, dbName, "", snapshotTs, restoreAccount, toAccountId)
	if err != nil {
		return
	}

	for _, tblInfo := range tableInfos {
		key := genKey(dbName, tblInfo.tblName)

		// skip table which is foreign key related
		if _, ok := fkTableMap[key]; ok {
			continue
		}

		// external table data is stored outside MO and cannot be restored by clone.
		if shouldSkipRestoreTableInBulk(tblInfo) {
			getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore external table: %v.%v", restoreAccount, snapshotTs, tblInfo.dbName, tblInfo.tblName))
			continue
		}

		// skip view
		if isMaterializedViewState(tblInfo) {
			continue
		}
		if isViewLike(tblInfo) {
			viewMap[key] = tblInfo
			continue
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = recreateTableFromTS(ctx,
			sid,
			bh,
			tblInfo,
			snapshotTs,
			restoreAccount,
			toAccountId); err != nil {
			return
		}
	}

	return
}

// recreatePublicationsAfterDbRestoreTS belongs to the top-level RESTORE
// DATABASE operation, after its tables, foreign keys and views are restored.
// The database workers are also used by account/cluster restores: replaying
// there would change account semantics and duplicate the cluster's final
// publication phase, which must precede subscription/catalog identity replay.
// Table restores retain their publications; cross-account restores must not
// recreate publications in the unchanged source account.
func recreatePublicationsAfterDbRestoreTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	level tree.RestoreLevel,
	dbName string,
	restoreAccount uint32,
	toAccountId uint32,
	snapshotTs int64,
	omittedViews map[restoreObjectName]struct{},
) (err error) {
	if level != tree.RESTORELEVELDATABASE {
		return nil
	}
	if restoreAccount != toAccountId {
		getLogger(sid).Info(fmt.Sprintf(
			"[%d:%d] skip recreate publications of db: %v, the restore crosses accounts %d -> %d",
			restoreAccount, snapshotTs, dbName, restoreAccount, toAccountId))
		return nil
	}
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to recreate publications of db: %v",
		restoreAccount, snapshotTs, dbName))
	return createPubByPitr(
		ctx, sid, bh,
		fmt.Sprintf("snapshot restore %s, ts %d", dbName, snapshotTs),
		dbName,
		restoreAccount,
		snapshotTs,
		omittedViews)
}

func getCreateDatabaseSqlFromTS(ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	ts int64,
	from,
	to uint32) (logicalRestoreDatabaseDefinition, error) {

	newCtx := defines.AttachAccountId(ctx, from)
	sql := "select datname, dat_createsql, dat_type from mo_catalog.mo_database"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d }", ts)
	}
	sql += fmt.Sprintf(" where datname = '%s' and account_id = %d", dbName, from)
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] get create database `%s` sql: %s", from, ts, dbName, sql))

	// cols: database_name, create_sql, database_type
	colsList, err := getStringColsListFromTS(newCtx, bh, sql, from, to, 0, 1, 2)
	if err != nil {
		return logicalRestoreDatabaseDefinition{}, err
	}
	if len(colsList) == 0 || len(colsList[0]) == 0 {
		return logicalRestoreDatabaseDefinition{}, moerr.NewBadDB(newCtx, dbName)
	}
	definition, err := newLogicalRestoreDatabaseDefinition(newCtx, dbName, colsList[0])
	if err != nil {
		return logicalRestoreDatabaseDefinition{}, err
	}
	definition.defaults, err = readDatabaseDefaultsForRestore(newCtx, bh, dbName, from, timestamp.Timestamp{PhysicalTime: ts})
	return definition, err
}

func recreateTableFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	tblInfo *tableInfo,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
) (err error) {
	if isExternalTable(tblInfo) {
		return newExternalTableRestoreError(ctx, tblInfo, "snapshot")
	}
	if isCurrentSchemaRoutineCatalog(tblInfo) {
		return restoreRoutineCatalogWithCurrentSchema(
			ctx,
			bh,
			tblInfo.tblName,
			fmt.Sprintf(" {MO_TS = %d}", snapshotTs),
			restoreAccount,
			toAccountId,
			tblInfo.createSql,
		)
	}
	if isCurrentFunctionRevisionCatalog(tblInfo) {
		return restoreFunctionRevisionCatalogWithCurrentSchema(
			ctx,
			bh,
			fmt.Sprintf(" {MO_TS = %d}", snapshotTs),
			restoreAccount,
			toAccountId,
			tblInfo.createSql,
		)
	}
	ctx, err = restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if isSequence(tblInfo) {
		return restoreSequence(
			ctx,
			bh,
			tblInfo.createSql,
			tblInfo.dbName,
			tblInfo.tblName,
			tblInfo.dbName,
			tblInfo.tblName,
			timestamp.Timestamp{PhysicalTime: snapshotTs},
			restoreAccount,
			toAccountId,
		)
	}

	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to restore table: %v, restore timestamp: %d", restoreAccount, snapshotTs, tblInfo.tblName, snapshotTs))

	ctx = defines.AttachAccountId(ctx, toAccountId)
	if err = bh.Exec(ctx, useDatabaseSQL(tblInfo.dbName)); err != nil {
		return
	}

	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to drop table: %v,", restoreAccount, snapshotTs, tblInfo.tblName))
	if err = bh.Exec(ctx, dropTableIfExistsSQL("", tblInfo.tblName)); err != nil {
		return
	}

	insertIntoSql := restoreTableDataByTsSQL(tblInfo.dbName, tblInfo.tblName, snapshotTs)
	beginTime := time.Now()
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to insert select table: %v, insert sql: %s", restoreAccount, snapshotTs, tblInfo.tblName, insertIntoSql))
	receipt, err := executeRestoreTableClone(ctx, tblInfo.dbName, func(cloneCtx context.Context) error {
		return bh.ExecRestore(cloneCtx, insertIntoSql, restoreAccount, toAccountId)
	})
	if err != nil {
		return
	}
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] insert select table: %v, cost: %v", restoreAccount, snapshotTs, tblInfo.tblName, time.Since(beginTime)))
	if err = recordRestoredBranchOrigin(ctx, bh, toAccountId, tblInfo.dbName, tblInfo.tblName, receipt); err != nil {
		return err
	}
	return repairRestoredIcebergCatalogSchema(ctx, bh, tblInfo)
}

func restoreSystemDatabaseFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
	isRestoreCluster bool,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to restore system database: %s", restoreAccount, snapshotTs, moCatalog))
	var (
		dbName     = moCatalog
		tableInfos []*tableInfo
	)

	tableInfos, err = showFullTablesFromTS(ctx, sid, bh, dbName, "", snapshotTs, restoreAccount, toAccountId)
	if err != nil {
		return err
	}

	for _, tblInfo := range tableInfos {
		// Only a cluster restore can replace the shared lineage catalog.
		restoreBranchMetadata := isRestoreCluster && toAccountId == sysAccountID &&
			tblInfo.dbName == moCatalog && tblInfo.tblName == catalog.MO_BRANCH_METADATA
		if !restoreBranchMetadata && needSkipSystemTable(toAccountId, tblInfo) {
			// TODO skip tables which should not to be restored
			getLogger(sid).Info(fmt.Sprintf("[%d:%d] skip restore system table: %v.%v, table type: %v", restoreAccount, snapshotTs, moCatalog, tblInfo.tblName, tblInfo.typ))
			continue
		}

		getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to restore system table: %v.%v", restoreAccount, snapshotTs, moCatalog, tblInfo.tblName))
		// Sequences need their definition; routine catalogs need the source
		// schema to preserve revision metadata. Other schemas belong to CLONE.
		if isSequence(tblInfo) || isCurrentSchemaUserDefinedFunctionCatalog(tblInfo) || isCurrentFunctionRevisionCatalog(tblInfo) {
			tblInfo.createSql, err = getCreateTableSqlFromTS(ctx, bh, dbName, tblInfo.tblName, snapshotTs, restoreAccount, toAccountId)
			if err != nil {
				return err
			}
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = recreateTableFromTS(ctx, sid, bh, tblInfo, snapshotTs, restoreAccount, toAccountId); err != nil {
			return
		}
	}
	return
}

func restoreTablesWithFkFromTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
	sortedFkTbls []string,
	fkTableMap map[string]*tableInfo,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to drop fk related tables", restoreAccount, snapshotTs))

	// recreate tables as topo order
	for _, key := range sortedFkTbls {
		// if tblInfo is nil, means that table is not in this restoration task, ignore
		// e.g. t1.pk <- t2.fk, we only want to restore t2, fkTableMap[t1.key] is nil, ignore t1
		if tblInfo := fkTableMap[key]; tblInfo != nil {
			getLogger(sid).Info(fmt.Sprintf("[%d:%d] start to restore table with fk: %v, restore timestamp: %d", restoreAccount, snapshotTs, tblInfo.tblName, snapshotTs))
			err = recreateTableFromTS(ctx, sid, bh, tblInfo, snapshotTs, restoreAccount, toAccountId)
			if err != nil {
				return
			}
		}
	}
	return
}

func restoreViewsFromTS(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotTs int64,
	restoreAccount uint32,
	toAccountId uint32,
	viewMap map[string]*tableInfo,
	restoreAccountName string) error {
	getLogger(ses.GetService()).Info("start to restore views")
	var (
		err         error
		snapshot    *plan.Snapshot
		sortedViews []string
		oldSnapshot *plan.Snapshot
	)
	snapshot = &pbplan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: snapshotTs},
		Tenant: &pbplan.SnapshotTenant{
			TenantName: restoreAccountName,
			TenantID:   restoreAccount,
		},
	}

	compCtx := ses.GetTxnCompileCtx()
	oldSnapshot = compCtx.GetSnapshot()
	compCtx.SetSnapshot(snapshot)
	defer func() {
		compCtx.SetSnapshot(oldSnapshot)
	}()

	g := toposort{next: make(map[string][]string)}
	for key, viewEntry := range viewMap {
		getLogger(ses.GetService()).Info(fmt.Sprintf("[%d:%d] start to restore view: %v", restoreAccount, snapshotTs, viewEntry.tblName))
		stmts, err := parseViewCreateSQLForRestore(ctx, viewEntry, 1)
		if err != nil {
			return err
		}
		materializedDeps := restoreMaterializedViewDependencies(stmts, viewEntry.dbName, viewMap)

		compCtx.SetDatabase(viewEntry.dbName)
		// build create sql to find dependent views
		_, err = buildViewCreatePlanForRestore(compCtx, viewEntry, stmts[0])
		freeStatements(stmts)
		if err != nil {
			getLogger(ses.GetService()).Info(fmt.Sprintf("try to build view %v failed, try to build it again", viewEntry.tblName))
			stmts, err = parseViewCreateSQLForRestore(ctx, viewEntry, 0)
			if err != nil {
				return err
			}
			materializedDeps = restoreMaterializedViewDependencies(stmts, viewEntry.dbName, viewMap)
			_, err = buildViewCreatePlanForRestore(compCtx, viewEntry, stmts[0])
			freeStatements(stmts)
			if err != nil {
				if markUnservableViewInSort(ses, fmt.Sprintf("%d:%d", restoreAccount, snapshotTs), viewEntry, &g, key, err) {
					continue
				}
				return err
			}
		}

		g.addVertex(key)
		for _, depView := range compCtx.GetViews() {
			depView, err = normalizeViewDependencyKey(depView)
			if err != nil {
				return err
			}
			g.addEdge(depView, key)
		}
		for _, dep := range materializedDeps {
			g.addEdge(dep, key)
		}
	}

	// toposort
	sortedViews, err = g.sort()
	if err != nil {
		return err
	}

	// create views
	toCtx := defines.AttachAccountId(ctx, toAccountId)
	for _, key := range sortedViews {
		// if not ok, means that view is not in this restoration task, ignore
		if tblInfo, ok := viewMap[key]; ok {
			getLogger(ses.GetService()).Info(fmt.Sprintf("[%d:%d] start to restore view: %v, restore timestamp: %d", restoreAccount, snapshotTs, tblInfo.tblName, snapshot.TS.PhysicalTime))

			if err = bh.Exec(toCtx, useDatabaseSQL(tblInfo.dbName)); err != nil {
				return err
			}

			if skipUnservableViewInRestore(ses, fmt.Sprintf("%d:%d", restoreAccount, snapshotTs), tblInfo) {
				continue
			}

			if err = bh.Exec(toCtx, dropRestoreViewIfExistsSQL(tblInfo)); err != nil {
				return err
			}

			getLogger(ses.GetService()).Info(fmt.Sprintf("[%d:%d] start to create view: %v, create view sql: %s", restoreAccount, snapshotTs, tblInfo.tblName, tblInfo.createSql))
			if err = executeViewCreateSQLForRestore(toCtx, bh, tblInfo); err != nil {
				// A refusal can also surface here when the sort's plan happened to succeed.
				if isUnservableViewError(err) {
					getLogger(ses.GetService()).Warn(fmt.Sprintf(
						"[%d:%d] skip restore view %v.%v: its definition can never run (%v)",
						restoreAccount, snapshotTs, tblInfo.dbName, tblInfo.tblName, err))
					continue
				}
				return err
			}
			getLogger(ses.GetService()).Info(fmt.Sprintf("[%d:%d] restore view: %v success", restoreAccount, snapshotTs, tblInfo.tblName))
		}
	}
	return nil
}
