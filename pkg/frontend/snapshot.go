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
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type tableType string

const view tableType = "VIEW"

const clusterTable tableType = "CLUSTER TABLE"

const (
	insertIntoMoSnapshots = `insert into mo_catalog.mo_snapshots(
		snapshot_id,
		sname,
		ts,
		level,
		account_name,
		database_name,
		table_name,
		obj_id ) values ('%s', '%s', %d, '%s', '%s', '%s', '%s', %d);`

	dropSnapshotFormat = `delete from mo_catalog.mo_snapshots where sname = '%s' order by snapshot_id;`

	checkSnapshotFormat = `select snapshot_id from mo_catalog.mo_snapshots where sname = "%s" order by snapshot_id;`

	getSnapshotFormat = `select * from mo_catalog.mo_snapshots`

	checkSnapshotTsFormat = `select snapshot_id from mo_catalog.mo_snapshots where ts = %d order by snapshot_id;`

	restoreTableDataByTsFmt = "create table %s clone %s {MO_TS = %d }"
	//restoreTableDataByTsFmt = "insert into %s SELECT * FROM %s {MO_TS = %d }"

	getPastAccountsFmt = "select account_id, account_name, admin_name, comments from mo_catalog.mo_account {MO_TS = %d } ORDER BY account_id ASC;"

	getCurrentExistsAccountsFmt = "select account_id, account_name from mo_catalog.mo_account;"

	getSubsSqlFmt = "select sub_account_id, sub_account_name, sub_name, sub_time, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status from mo_catalog.mo_subs %s where 1=1"

	checkTableIsMasterFormat = "select db_name, table_name from mo_catalog.mo_foreign_keys where refer_db_name = %s and refer_table_name = %s"

	checkDatabaseIsMasterFormat = "select db_name from mo_catalog.mo_foreign_keys where refer_db_name = %s and db_name != %s"
)

var (
	skipDbs = []string{"mysql", "system", "system_metrics", "mo_task", "mo_debug", "information_schema", moCatalog}

	needSkipTablesInMocatalog = map[string]int8{
		"mo_database":         1,
		"mo_tables":           1,
		"mo_columns":          1,
		"mo_table_partitions": 1,
		"mo_foreign_keys":     1,
		"mo_indexes":          1,
		"mo_account":          1,

		catalog.MOVersionTable:       1,
		catalog.MOUpgradeTable:       1,
		catalog.MOUpgradeTenantTable: 1,
		catalog.MOAutoIncrTable:      1,
		catalog.MOAutoIncrGC:         1,

		"mo_user":                     0,
		"mo_role":                     0,
		"mo_user_grant":               0,
		"mo_role_grant":               0,
		"mo_role_privs":               1, // Rebound after objects by restoreAccountPrivileges.
		"mo_role_rule":                0,
		"mo_user_defined_function":    0,
		"mo_stored_procedure":         0,
		"mo_mysql_compatibility_mode": 1,
		"mo_stages":                   0,
		catalog.MO_PUBS:               1,
		catalog.MO_SUBS:               1,
		catalog.MO_ISCP_LOG:           1,
		catalog.MO_CCPR_LOG:           1,
		catalog.MO_CCPR_TABLES:        1,
		catalog.MO_CCPR_DBS:           1,

		"mo_sessions":       1,
		"mo_configurations": 1,
		"mo_locks":          1,
		"mo_variables":      1,
		"mo_transactions":   1,
		"mo_cache":          1,

		catalog.MO_SNAPSHOTS:       1,
		catalog.MO_PITR:            1,
		catalog.MO_BRANCH_METADATA: 1,
		catalog.MO_BRANCH_ORIGIN:   1,

		catalog.MOPartitionMetadata: 1,
		catalog.MOPartitionTables:   1,

		// MongoDB external tables are deliberately skipped by bulk restore.
		// Their table-ID keyed mappings must follow the same policy; cloning a
		// historical row without its external table creates an orphan that can
		// permanently block DROP MONGODB CONNECTION. Snapshot and PITR share this
		// system-table policy.
		sqlmongodb.TableMappings: 1,
	}
)

func restoreTableDataByTsSQL(dbName, tableName string, snapshotTS int64) string {
	qualifiedName := qualifiedTableName(dbName, tableName)
	return fmt.Sprintf(restoreTableDataByTsFmt, qualifiedName, qualifiedName, snapshotTS)
}

func showCreateTableSQL(dbName, tableName string) string {
	return "show create table " + qualifiedTableName(dbName, tableName)
}

func useDatabaseSQL(dbName string) string {
	return "use " + quoteIdentifierForSQL(dbName)
}

func createDatabaseIfNotExistsSQL(dbName string) string {
	return "CREATE DATABASE IF NOT EXISTS " + quoteIdentifierForSQL(dbName)
}

func dropDatabaseIfExistsSQL(dbName string) string {
	return "drop database if exists " + quoteIdentifierForSQL(dbName)
}

func dropTableIfExistsSQL(dbName, tableName string) string {
	name := quoteIdentifierForSQL(tableName)
	if dbName != "" {
		name = qualifiedTableName(dbName, tableName)
	}
	return "drop table if exists " + name
}

func dropViewIfExistsSQL(viewName string) string {
	return "drop view if exists " + quoteIdentifierForSQL(viewName)
}

type snapshotRecord struct {
	snapshotId   string
	snapshotName string
	ts           int64
	level        string
	accountName  string
	databaseName string
	tableName    string
	objId        uint64
	kind         string
}

type tableInfo struct {
	dbName                 string
	tblName                string
	typ                    tableType
	relKind                string
	viewDef                string // Raw catalog value, consumed when loading the view's CREATE SQL.
	batchCloneIndexCatalog bool
	parallelClone          bool
	// createSql is a non-executable CREATE skeleton for dependency discovery.
	// The ensuing CLONE consumes the bound definition from the source catalog.
	createSql string

	viewCreation *restoreViewCreationSettings
}

type accountRecord struct {
	accountName string
	accountId   uint64
	adminName   string
	comments    string
	pwd         string
}

type subDbRestoreRecord struct {
	dbName        string
	sourceAccount uint32
	targetAccount uint32
	createSql     string
	snapshotTs    int64
}

func NewSubDbRestoreRecord(dbName string, sourceAccount, targetAccount uint32, createSql string, spTs int64) *subDbRestoreRecord {
	return &subDbRestoreRecord{
		dbName:        dbName,
		sourceAccount: sourceAccount,
		targetAccount: targetAccount,
		createSql:     createSql,
		snapshotTs:    spTs,
	}
}

// Use the effective account after publication routing. A sys catalog scan
// can see other accounts' databases with the same name.
func resolveSnapshotDatabaseID(ctx context.Context, bh BackgroundExec, dbName string) (uint64, error) {
	sql, err := getSqlForCheckDatabaseByAccount(ctx, dbName)
	if err != nil {
		return 0, err
	}
	results, err := executeSQLInBackgroundSession(ctx, bh, sql)
	if err != nil {
		return 0, err
	}
	if !execResultArrayHasData(results) {
		return 0, moerr.NewInternalErrorf(ctx, "database %s does not exist", dbName)
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		return 0, moerr.NewInternalErrorf(ctx, "ambiguous snapshot database %s", dbName)
	}
	return results[0].GetUint64(ctx, 0, 0)
}

func doCreateSnapshot(ctx context.Context, ses *Session, stmt *tree.CreateSnapShot) (err error) {
	var snapshotLevel tree.SnapshotLevel
	var snapshotForAccount string
	var snapshotName string
	var snapshotExist bool
	var snapshotId string
	var databaseName string
	var tableName string
	var sql string
	var objId uint64

	// check create snapshot priv
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	tenantInfo := ses.GetTenantInfo()
	currentAccount := tenantInfo.GetTenant()
	snapshotLevel = stmt.Object.SLevel.Level

	if snapshotLevel != tree.SNAPSHOTLEVELCLUSTER {
		if err = checkSnapshotQuota(ctx, ses, bh, 1, snapshotLevel.String()); err != nil {
			return err
		}
	}

	pubAccountName := string(stmt.Object.AccountName)
	pubName := string(stmt.Object.PubName)

	if len(pubAccountName) > 0 && len(pubName) > 0 {
		accountID, accountName, err := getAccountFromPublication(ctx, bh, pubAccountName, pubName, currentAccount)
		if err != nil {
			return err
		}
		currentAccount = accountName
		ctx = defines.AttachAccountId(ctx, uint32(accountID))
	}
	// 1.check create snapshot priv
	err = doCheckCreateSnapshotPriv(ctx, currentAccount, stmt)
	if err != nil {
		return err
	}

	// 2. check snapshot exists or not
	snapshotName = string(stmt.Name)
	snapshotExist, err = checkSnapShotExistOrNot(ctx, bh, snapshotName)
	if err != nil {
		return err
	}
	if snapshotExist {
		if !stmt.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "snapshot %s already exists", snapshotName)
		} else {
			return nil
		}
	}

	// Serialize the timestamp choice and owner-row publication with COPY ALTER.
	// Unlike locking mo_snapshots itself, this stable catalog write also covers
	// an empty owner set and forces an optimistic loser to retry.
	if err = lockDataBranchLineageOwnerPublication(ctx, bh); err != nil {
		return err
	}

	// 3.1 generate snapshot id
	newUUid, err := uuid.NewV7()
	if err != nil {
		return err
	}
	snapshotId = newUUid.String()

	var (
		snapshotTS int64
	)

	// refer to the `handleCloneDatabase`
	if snapshotTS, err = tryToIncreaseTxnPhysicalTS(
		ctx, ses.proc.GetTxnOperator(),
	); err != nil {
		return err
	}

	// Check if this is a publication-based snapshot (FROM account PUBLICATION pub syntax)

	// 3. get database name , table name  and objId according to the snapshot level
	switch snapshotLevel {
	case tree.SNAPSHOTLEVELCLUSTER:
		sql, err = getSqlForCreateSnapshot(
			ctx,
			snapshotId,
			snapshotName,
			snapshotTS,
			snapshotLevel.String(),
			"",
			"",
			"",
			math.MaxUint64,
		)
		if err != nil {
			return err
		}
	case tree.SNAPSHOTLEVELACCOUNT:
		snapshotForAccount = string(stmt.Object.ObjName)
		if len(snapshotForAccount) == 0 {
			snapshotForAccount = currentAccount
		}
		// check account exists or not and get accountId
		getAccountIdFunc := func(accountName string) (accountId uint64, rtnErr error) {
			var erArray []ExecResult
			sql, rtnErr = getSqlForCheckTenant(ctx, accountName)
			if rtnErr != nil {
				return 0, rtnErr
			}
			bh.ClearExecResultSet()
			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return 0, rtnErr
			}

			erArray, rtnErr = getResultSet(ctx, bh)
			if rtnErr != nil {
				return 0, rtnErr
			}

			if execResultArrayHasData(erArray) {
				for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
					accountId, rtnErr = erArray[0].GetUint64(ctx, i, 0)
					if rtnErr != nil {
						return 0, rtnErr
					}
				}
			} else {
				return 0, moerr.NewInternalErrorf(ctx, "account %s does not exist", accountName)
			}
			return accountId, rtnErr
		}

		// if sys tenant create snapshots for other tenant, get the account id
		// otherwise, get the account id from tenantInfo
		if currentAccount == sysAccountName && currentAccount != snapshotForAccount {
			objId, err = getAccountIdFunc(snapshotForAccount)
			if err != nil {
				return err
			}
		} else {
			objId = uint64(tenantInfo.GetTenantID())
		}

		sql, err = getSqlForCreateSnapshot(
			ctx,
			snapshotId,
			snapshotName,
			snapshotTS,
			snapshotLevel.String(),
			snapshotForAccount,
			"",
			"",
			objId,
		)
		if err != nil {
			return err
		}
	case tree.SNAPSHOTLEVELDATABASE:
		databaseName = string(stmt.Object.ObjName)
		if len(databaseName) > 0 && needSkipDb(databaseName) {
			return moerr.NewInternalError(ctx, fmt.Sprintf("can not create snapshot for system database %s", databaseName))
		}

		objId, err = resolveSnapshotDatabaseID(ctx, bh, databaseName)
		if err != nil {
			return err
		}

		sql, err = getSqlForCreateSnapshot(
			ctx,
			snapshotId,
			snapshotName,
			snapshotTS,
			snapshotLevel.String(),
			currentAccount,
			databaseName,
			"",
			objId,
		)
		if err != nil {
			return err
		}

	case tree.SNAPSHOTLEVELTABLE:
		objectName := string(stmt.Object.ObjName)
		objects := strings.Split(objectName, ".")
		if len(objects) != 2 {
			return moerr.NewInternalError(ctx, fmt.Sprintf("invalid table name %s", objectName))
		}
		databaseName = objects[0]
		tableName = objects[1]
		if len(databaseName) > 0 && needSkipDb(databaseName) {
			if isClusterTable(databaseName, tableName) {
				return moerr.NewInternalError(ctx, fmt.Sprintf("can not create snapshot for cluster table %s.%s", databaseName, tableName))
			}
			return moerr.NewInternalError(ctx, fmt.Sprintf("can not create pitr for system table %s.%s", databaseName, tableName))
		}
		// Original logic for non-publication snapshot
		getTableIdFunc := func(dbName, tblName string) (tblId uint64, rtnErr error) {
			var erArray []ExecResult
			sql, rtnErr = getSqlForCheckDatabaseTable(ctx, dbName, tblName)
			if rtnErr != nil {
				return 0, rtnErr
			}
			bh.ClearExecResultSet()
			rtnErr = bh.Exec(ctx, sql)
			if rtnErr != nil {
				return 0, rtnErr
			}

			erArray, rtnErr = getResultSet(ctx, bh)
			if rtnErr != nil {
				return 0, rtnErr
			}

			if execResultArrayHasData(erArray) {
				for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
					tblId, rtnErr = erArray[0].GetUint64(ctx, i, 0)
					if rtnErr != nil {
						return 0, rtnErr
					}
				}
			} else {
				return 0, moerr.NewInternalErrorf(ctx, "table %s.%s does not exist", dbName, tblName)
			}
			return tblId, rtnErr
		}
		objId, err = getTableIdFunc(databaseName, tableName)
		if err != nil {
			return err
		}

		sql, err = getSqlForCreateSnapshot(
			ctx,
			snapshotId,
			snapshotName,
			snapshotTS,
			snapshotLevel.String(),
			currentAccount,
			databaseName,
			tableName,
			objId,
		)
		if err != nil {
			return err
		}
	}

	getLogger(ses.GetService()).Debug("create pitr", zap.String("sql", sql))
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}

	getLogger(ses.GetService()).Debug(fmt.Sprintf("create snapshot %s success", snapshotName))
	return err
}

func doCheckCreateSnapshotPriv(ctx context.Context, currentAccount string, stmt *tree.CreateSnapShot) error {
	var err error
	snapshotLevel := stmt.Object.SLevel.Level

	switch snapshotLevel {
	case tree.SNAPSHOTLEVELCLUSTER:
		if currentAccount != sysAccountName {
			return moerr.NewInternalError(ctx, "only sys tenant can create cluster level snapshot")
		}
	case tree.SNAPSHOTLEVELACCOUNT:
		snapshotForAccount := string(stmt.Object.ObjName)
		if len(snapshotForAccount) == 0 {
			snapshotForAccount = currentAccount
		}
		if currentAccount != sysAccountName && currentAccount != snapshotForAccount {
			return moerr.NewInternalError(ctx, "only sys tenant can create tenant level snapshot for other tenant")
		}
	}
	return err
}

func doDropSnapshot(ctx context.Context, ses *Session, stmt *tree.DropSnapShot) (err error) {
	var sql string
	var snapshotExist bool
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// check create stage priv
	// only admin can drop snapshot for himself
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	// Handle publication-based drop
	pubAccountName := string(stmt.AccountName)
	pubName := string(stmt.PubName)

	if len(pubAccountName) > 0 && len(pubName) > 0 {
		tenantInfo := ses.GetTenantInfo()
		currentAccount := tenantInfo.GetTenant()
		accountID, _, err := getAccountFromPublication(ctx, bh, pubAccountName, pubName, currentAccount)
		if err != nil {
			return err
		}
		ctx = defines.AttachAccountId(ctx, uint32(accountID))
	}

	// check snapshot exists or not
	snapshotExist, err = checkSnapShotExistOrNot(ctx, bh, string(stmt.Name))
	if err != nil {
		return err
	}

	if !snapshotExist {
		if !stmt.IfExists {
			return moerr.NewInternalErrorf(ctx, "snapshot %s does not exist", string(stmt.Name))
		} else {
			// do nothing
			return err
		}
	} else {
		// Reject DROP SNAPSHOT on rows that are managed by the data-branch
		// protect-snapshot mechanism. Matching on `kind` (not the sname
		// prefix) keeps the sname format internal and lets future renames
		// remain invisible to users (§7.2).
		var kind string
		if kind, err = getSnapshotKindByName(ctx, bh, string(stmt.Name)); err != nil {
			return err
		}
		if kind == branchSnapshotKind {
			return moerr.NewInternalErrorf(ctx,
				"snapshot %q is managed by data branch and cannot be dropped directly",
				string(stmt.Name),
			)
		}
		sql = getSqlForDropSnapshot(string(stmt.Name))
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
		if err = compactHistoricalAlterLineageWithBH(ctx, bh, time.Now().UTC()); err != nil {
			return err
		}
	}

	getLogger(ses.GetService()).Debug(fmt.Sprintf("drop snapshot %s success", string(stmt.Name)))
	return err
}

func doRestoreSnapshot(ctx context.Context, ses *Session, stmt *tree.RestoreSnapShot) (stats statistic.StatsArray, err error) {
	ctx = trackQueryPublicationRestore(ctx)
	var bh BackgroundExec
	if stmt.Level == tree.RESTORELEVELDATABASE || stmt.Level == tree.RESTORELEVELTABLE {
		bh = ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	} else {
		bh = ses.GetBackgroundExec(ctx)
	}
	bh.SetRestore(true)
	defer func() {
		stats = bh.GetExecStatsArray()
		bh.SetRestore(false)
		bh.Close()
	}()

	srcAccountName := string(stmt.AccountName)
	dbName := string(stmt.DatabaseName)
	tblName := string(stmt.TableName)
	snapshotName := string(stmt.SnapShotName)

	var restoreAccount uint32
	var toAccountId uint32
	var retiredMongoDBAccountIDs []uint32
	// restore as a txn
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return stats, err
	}
	defer func() {
		if err == nil {
			err = flushRestoredBranchOrigins(ctx, bh)
		}
		err = finishTxnAndRetireMongoDBAccounts(ctx, bh, ses.GetService(), retiredMongoDBAccountIDs, err)
	}()

	// check snapshot
	snapshot, err := getSnapshotByName(ctx, bh, snapshotName)
	if err != nil {
		return stats, err
	}

	if len(stmt.AccountName) == 0 && stmt.Level != tree.RESTORELEVELCLUSTER {
		stmt.AccountName = tree.Identifier(snapshot.accountName)
	}

	// check restore priv
	if err = checkRestorePriv(ctx, ses, snapshot, stmt); err != nil {
		return stats, err
	}
	if err = preflightRestoreSnapshotEntry(ctx, ses, bh, stmt, *snapshot); err != nil {
		return stats, err
	}

	var sourceAccount uint32
	switch {
	case stmt.Level == tree.RESTORELEVELCLUSTER:
		// The historical catalog is read as sys for all source accounts.
	case snapshot.level == tree.RESTORELEVELCLUSTER.String():
		source, err := getAccountRecordByTs(ctx, ses, bh, snapshotName, snapshot.ts, string(stmt.AccountName))
		if err != nil {
			return stats, err
		}
		sourceAccount = uint32(source.accountId)
	case snapshot.level == tree.RESTORELEVELACCOUNT.String():
		sourceAccount = uint32(snapshot.objId)
	default:
		sourceAccount, err = getAccountId(ctx, bh, string(stmt.AccountName))
		if err != nil {
			return stats, err
		}
	}
	ctx, err = prepareRestoreBranchHistory(ctx, bh, snapshot.ts, sourceAccount,
		stmt.Level == tree.RESTORELEVELCLUSTER, dbName, tblName)
	if err != nil {
		return stats, err
	}

	// default restore to src account
	restoreAccount, toAccountId, err = getFromAccountIdAndToAccountId(ctx, ses, bh, stmt, *snapshot)
	if err != nil {
		return stats, err
	}

	if stmt.Level == tree.RESTORELEVELTABLE {
		if err = validateRestoreTableTarget(ctx, ses.GetService(), bh, snapshotName, dbName, tblName, toAccountId); err != nil {
			return stats, err
		}
	}

	restoreOriginalAccount := restoreAccount == toAccountId ||
		(stmt.ToAccountName == "" || stmt.ToAccountName == stmt.AccountName)
	if stmt.Level == tree.RESTORELEVELCLUSTER ||
		stmt.Level == tree.RESTORELEVELDATABASE && restoreOriginalAccount {
		var owner *uint32
		if stmt.Level != tree.RESTORELEVELCLUSTER {
			owner = &restoreAccount
		}
		if err = loadPublicationRestoreDependencies(ctx, bh, snapshot.ts, owner, dbName, stmt.Level == tree.RESTORELEVELDATABASE); err != nil {
			return stats, err
		}
	}

	// restore cluster
	if stmt.Level == tree.RESTORELEVELCLUSTER {
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelCluster)

		if err = restoreToCluster(ctx, ses, bh, snapshotName, snapshot.ts, &retiredMongoDBAccountIDs); err != nil {
			return
		}
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s]restore cluster success", snapshotName))
		return
	}

	// restore account by cluster level snapshot
	if snapshot.level == tree.RESTORELEVELCLUSTER.String() && len(srcAccountName) != 0 {
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelCluster)

		err = restoreToAccountUsingCluster(ctx, ses, bh, stmt, *snapshot)
		if err != nil {
			return stats, err
		}
		markMongoDBAccountForRetirement(&retiredMongoDBAccountIDs, toAccountId)
		return
	}

	if stmt.Level == tree.RESTORELEVELACCOUNT {
		if ctx, err = prepareAccountPublicationRestore(ctx, bh, restoreAccount, toAccountId, snapshot.ts); err != nil {
			return stats, err
		}
	} else if stmt.Level == tree.RESTORELEVELDATABASE {
		if restoreOriginalAccount {
			ctx, err = pinRestorePublicationAccounts(ctx, bh, restoreAccount, toAccountId, snapshot.ts)
		} else {
			ctx, err = lockQueryPublicationRestoreTarget(ctx, bh, toAccountId)
		}
		if err != nil {
			return stats, err
		}
	} else if stmt.Level == tree.RESTORELEVELTABLE && restoreAccount == toAccountId {
		if ctx, err = prepareTableQueryPublicationRestore(ctx, bh, toAccountId, dbName, tblName, snapshot.ts); err != nil {
			return stats, err
		}
	}

	ownershipCtx, err := prepareRestoreOwnership(ctx, bh, snapshot.ts, restoreAccount, toAccountId, dbName, tblName)
	if err != nil {
		return stats, err
	}
	ctx = ownershipCtx
	if stmt.Level == tree.RESTORELEVELDATABASE {
		if err = validateRestoreDatabaseTarget(ctx, ses.GetService(), bh, snapshotName, dbName, toAccountId); err != nil {
			return stats, err
		}
	}
	var partialPrivileges *partialRestorePrivileges
	if stmt.Level == tree.RESTORELEVELDATABASE || stmt.Level == tree.RESTORELEVELTABLE {
		partialPrivileges, err = capturePartialRestorePrivileges(ctx, bh, toAccountId, dbName, tblName)
		if err != nil {
			return stats, err
		}
	}

	// drop foreign key related tables first
	if err = deleteCurFkTables(ctx, ses.GetService(), bh, dbName, tblName, toAccountId); err != nil {
		return
	}

	tempSnap := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: snapshot.ts},
		Tenant: &plan.SnapshotTenant{TenantID: restoreAccount},
	}

	sourceTableInfos, err := collectRestoreSourceTableInfos(
		dbName,
		tblName,
		func() ([]string, error) {
			return showDatabasesAtTS(ctx, ses.GetService(), bh, snapshot.ts, restoreAccount)
		},
		func(sourceDBName string, sourceTblName string) ([]*tableInfo, error) {
			return getTableInfos(ctx, ses.GetService(), bh, tempSnap, sourceDBName, sourceTblName)
		},
	)
	if err != nil {
		return stats, err
	}

	// get topo sorted tables with foreign key
	sortedFkTbls, err := fkTablesTopoSort(ctx, bh, tempSnap, dbName, tblName, sourceTableInfos)
	if err != nil {
		return
	}

	// get foreign key table infos
	fkTableMap, err := getTableInfoMap(ctx, ses.GetService(), bh, tempSnap, dbName, tblName, sortedFkTbls, nil)
	if err != nil {
		return
	}

	// collect views and tables during table restoration
	viewMap := make(map[string]*tableInfo)

	switch stmt.Level {
	case tree.RESTORELEVELACCOUNT:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelAccount)

		if err = restoreToAccount(ctx,
			ses.GetService(),
			bh, snapshotName,
			toAccountId,
			fkTableMap,
			viewMap,
			snapshot.ts,
			restoreAccount,
			false,
			nil); err != nil {
			return stats, err
		}
		markMongoDBAccountForRetirement(&retiredMongoDBAccountIDs, toAccountId)
	case tree.RESTORELEVELDATABASE:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelDatabase)

		if err = restoreToDatabase(ctx,
			ses.GetService(),
			bh,
			snapshotName,
			dbName,
			toAccountId,
			fkTableMap,
			viewMap,
			snapshot.ts,
			restoreAccount,
			false,
			nil); err != nil {
			return stats, err
		}
	case tree.RESTORELEVELTABLE:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelTable)

		if err = restoreToTable(ctx,
			ses.GetService(),
			bh,
			snapshotName,
			dbName,
			tblName,
			toAccountId,
			fkTableMap,
			viewMap,
			snapshot.ts,
			restoreAccount); err != nil {
			return stats, err
		}
	}

	if len(fkTableMap) > 0 {
		if err = restoreTablesWithFk(ctx, ses.GetService(), bh, snapshotName, sortedFkTbls, fkTableMap, restoreAccount, toAccountId, snapshot.ts); err != nil {
			return
		}
	}

	if err = rebindTableQueryPublicationsAfterRestore(ctx, bh); err != nil {
		return stats, err
	}
	if err = replayScopedQueryPublications(ctx, bh, toAccountId); err != nil {
		return stats, err
	}

	if len(viewMap) > 0 {
		var sortedView []string
		if sortedView, err = sortedViewInfos(
			ctx, ses, bh, snapshotName, nil, viewMap,
			restoreAccount, toAccountId,
		); err != nil {
			return
		}

		if err = restoreViews(
			ctx, ses, bh, snapshotName, viewMap, toAccountId, sortedView, false,
		); err != nil {
			return
		}
	}

	// Recreate physical grants only after all referenced tables and views
	// exist. A failure rolls the restore back with its subscriber bindings.
	if stmt.Level == tree.RESTORELEVELACCOUNT || (stmt.Level == tree.RESTORELEVELDATABASE && restoreOriginalAccount) {
		if err = replayAccountPublications(ctx, ses.GetService(), bh); err != nil {
			return stats, err
		}
	}
	if stmt.Level == tree.RESTORELEVELACCOUNT {
		if err = restoreAccountPrivileges(ctx, bh, snapshot.ts, restoreAccount, toAccountId); err != nil {
			return stats, err
		}
	}
	if partialPrivileges != nil {
		if err = partialPrivileges.rebind(ctx, bh); err != nil {
			return stats, err
		}
	}

	// checks if the given context has been canceled.
	if err = CancelCheck(ctx); err != nil {
		return
	}

	return
}

func checkRestorePriv(ctx context.Context, ses *Session, snapshot *snapshotRecord, stmt *tree.RestoreSnapShot) (err error) {
	restoreLevel := stmt.Level
	switch restoreLevel {
	case tree.RESTORELEVELCLUSTER:
		if !ses.GetTenantInfo().IsSysTenant() {
			return moerr.NewInternalError(ctx, "non-sys account can't restore cluster level snapshot")
		}

		if snapshot.level != tree.SNAPSHOTLEVELCLUSTER.String() {
			return moerr.NewInternalErrorf(ctx, "snapshot %s is not cluster level snapshot", snapshot.snapshotName)
		}
	case tree.RESTORELEVELACCOUNT:
		if stmt.AccountName == sysAccountName && !ses.GetTenantInfo().IsSysTenant() {
			return moerr.NewInternalError(ctx, "non-sys account can't restore sys account")
		}
		if len(stmt.ToAccountName) > 0 {
			if !ses.GetTenantInfo().IsSysTenant() {
				return moerr.NewInternalError(ctx, "non-sys account can't restore snapshot to another account")
			}

			if stmt.ToAccountName == sysAccountName && snapshot.accountName != sysAccountName {
				return moerr.NewInternalError(ctx, "non-sys account's snapshot can't restore to sys account")
			}
		}
		if snapshot.level == tree.RESTORELEVELDATABASE.String() || snapshot.level == tree.RESTORELEVELTABLE.String() {
			return moerr.NewInternalError(ctx, "can't restore account from db or table level snapshot")
		}
	case tree.RESTORELEVELDATABASE:
		dbname := string(stmt.DatabaseName)
		if len(dbname) > 0 && needSkipDb(dbname) {
			return moerr.NewInternalErrorf(ctx, "can't restore db: %v", dbname)
		}

		if snapshot.level == tree.RESTORELEVELCLUSTER.String() {
			return moerr.NewInternalError(ctx, "can't restore db from cluster level snapshot")
		}
		if snapshot.level == tree.RESTORELEVELTABLE.String() {
			return moerr.NewInternalError(ctx, "can't restore db from table level snapshot")
		}
		if string(stmt.AccountName) != ses.GetTenantInfo().GetTenant() {
			return moerr.NewInternalError(ctx, "can't restore database from other account's snapshot")
		}
		if snapshot.level == tree.RESTORELEVELDATABASE.String() && snapshot.databaseName != string(stmt.DatabaseName) {
			return moerr.NewInternalErrorf(ctx, "databaseName(%v) does not match snapshot.databaseName(%v)", string(stmt.DatabaseName), snapshot.databaseName)
		}
	case tree.RESTORELEVELTABLE:
		dbname := string(stmt.DatabaseName)
		if len(dbname) > 0 && needSkipDb(dbname) {
			return moerr.NewInternalErrorf(ctx, "can't restore db: %v", dbname)
		}
		if snapshot.level == tree.RESTORELEVELCLUSTER.String() {
			return moerr.NewInternalError(ctx, "can't restore db from cluster level snapshot")
		}
		if string(stmt.AccountName) != ses.GetTenantInfo().GetTenant() {
			return moerr.NewInternalError(ctx, "can't restore table from other account's snapshot")
		}
		if snapshot.level == tree.RESTORELEVELTABLE.String() {
			if snapshot.databaseName != string(stmt.DatabaseName) || snapshot.tableName != string(stmt.TableName) {
				return moerr.NewInternalErrorf(ctx, "tableName(%v) does not match snapshot.tableName(%v)", string(stmt.TableName), snapshot.tableName)
			}
		}
	default:
		return moerr.NewInternalErrorf(ctx, "unknown restore level: %v", restoreLevel)
	}

	if snapshot.accountName != string(stmt.AccountName) && snapshot.level != tree.RESTORELEVELCLUSTER.String() {
		return moerr.NewInternalErrorf(ctx, "accountName(%v) does not match snapshot.accountName(%v)", string(stmt.AccountName), snapshot.accountName)
	}
	// An explicit destination must never be silently replaced with the source.
	// Cross-account DATABASE/TABLE restoration is not supported. Keep an
	// explicit same-account destination equivalent to ordinary restore.
	if stmt.ToAccountName != "" && stmt.ToAccountName != stmt.AccountName {
		if restoreLevel != tree.RESTORELEVELACCOUNT {
			return moerr.NewNotSupported(ctx, "cross-account restore requires account level")
		}
		// A system-account snapshot uses the in-place system restore path.
		// Restoring the system account into another account is not supported
		// through that path; a cluster snapshot has a separate target resolver.
		if stmt.AccountName == sysAccountName && snapshot.level != tree.RESTORELEVELCLUSTER.String() {
			return moerr.NewNotSupported(ctx, "system account snapshot cannot be restored to another account")
		}
	}
	return nil
}

func getFromAccountIdAndToAccountId(ctx context.Context, ses *Session, bh BackgroundExec, stmt *tree.RestoreSnapShot, snapshot snapshotRecord) (fromAccountId uint32, toAccountId uint32, err error) {
	srcAccount := string(stmt.AccountName)
	toAccount := string(stmt.ToAccountName)

	if ses.GetTenantInfo().IsSysTenant() {
		if srcAccount == sysAccountName {
			fromAccountId = 0
			toAccountId = 0
			if toAccount != "" && toAccount != srcAccount {
				// Cluster-snapshot restore resolves its destination separately for
				// object restoration. Keep the outer target ID consistent too.
				toAccountId, err = getAccountId(ctx, bh, toAccount)
			}
			return
		} else {
			if len(toAccount) > 0 {
				fromAccountId = uint32(snapshot.objId)
				toAccountId, err = getAccountId(ctx, bh, toAccount)
				if err != nil {
					return
				}
				return
			} else {
				// need detect whether the account exists
				if snapshot.level == tree.RESTORELEVELACCOUNT.String() {
					// restore account by account snapshot
					fromAccountId = uint32(snapshot.objId)

					toAccountId, err = getAccountId(ctx, bh, srcAccount)
					if err != nil {
						// create new account
						var accountRecord *accountRecord
						var rntErr error
						accountRecord, rntErr = getAccountRecordByTs(ctx, ses, bh, snapshot.snapshotName, snapshot.ts, srcAccount)
						if rntErr != nil {
							return
						}

						rntErr = createDroppedAccount(ctx, ses, bh, snapshot.snapshotName, *accountRecord)
						if rntErr != nil {
							return
						}

						toAccountId, rntErr = getAccountId(ctx, bh, accountRecord.accountName)
						if rntErr != nil {
							return
						}

						return fromAccountId, toAccountId, nil
					}
					return
				}
			}
		}
	} else {
		// normal restore normal
		fromAccountId, err = getAccountId(ctx, bh, srcAccount)
		if err != nil {
			return
		}
		toAccountId = fromAccountId
		return
	}
	return
}

func deleteCurFkTables(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	dbName string,
	tblName string,
	toAccountId uint32,
) (err error) {

	getLogger(sid).Debug("start to drop cur fk tables")

	ctx = defines.AttachAccountId(ctx, toAccountId)

	// get topo sorted tables with foreign key
	sortedFkTbls, err := fkTablesTopoSort(ctx, bh, nil, dbName, tblName, nil)
	if err != nil {
		return
	}

	// collect table infos which need to be dropped in current state; snapshotName must set to empty
	curFkTableMap, err := getTableInfoMap(ctx, sid, bh, nil, dbName, tblName, sortedFkTbls, nil)
	if err != nil {
		return
	}

	// drop tables as anti-topo order
	for i := len(sortedFkTbls) - 1; i >= 0; i-- {
		key := sortedFkTbls[i]
		if tblInfo := curFkTableMap[key]; tblInfo != nil {
			var isMasterTable bool
			isMasterTable, err = checkTableIsMaster(ctx, sid, bh, "", tblInfo.dbName, tblInfo.tblName)
			if err != nil {
				return err
			}
			if isMasterTable {
				continue
			}

			getLogger(sid).Debug(fmt.Sprintf("start to drop table: %v", tblInfo.tblName))
			if err = dropQueryPublicationRestoreTable(ctx, bh, tblInfo.dbName, tblInfo.tblName, dropTableIfExistsSQL(tblInfo.dbName, tblInfo.tblName)); err != nil {
				return
			}
		}
	}
	return
}

func restoreToAccount(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	snapshotTs int64,
	restoreAccount uint32,
	isRestoreCluster bool,
	subDbToRestore map[string]*subDbRestoreRecord,
) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore account: %v, restore timestamp : %d", snapshotName, toAccountId, snapshotTs))

	var dbNames []string
	toCtx := defines.AttachAccountId(ctx, toAccountId)

	// delete current dbs
	if dbNames, err = showDatabases(toCtx, sid, bh, ""); err != nil {
		return
	}

	for _, dbName := range dbNames {
		if needSkipDb(dbName) {
			if toAccountId == 0 && dbName == moCatalog {
				// drop existing cluster tables
				if err = dropClusterTable(toCtx, sid, bh, "", toAccountId); err != nil {
					return
				}
			}
			// getLogger(sid).Debug(fmt.Sprintf("[%s]skip drop db: %v", snapshotName, dbName))
			continue
		}

		getLogger(sid).Debug(fmt.Sprintf("[%s]drop current exists db: %v", snapshotName, dbName))
		if err = dropDb(toCtx, bh, dbName); err != nil {
			return
		}
	}

	// restore dbs
	if dbNames, err = showDatabases(ctx, sid, bh, snapshotName); err != nil {
		return
	}

	for _, dbName := range dbNames {
		if err = restoreToDatabase(ctx,
			sid,
			bh,
			snapshotName,
			dbName,
			toAccountId,
			fkTableMap,
			viewMap,
			snapshotTs,
			restoreAccount,
			isRestoreCluster,
			subDbToRestore); err != nil {
			return
		}
	}

	// restore system db
	if err = restoreSystemDatabase(ctx,
		sid,
		bh,
		snapshotName,
		toAccountId,
		snapshotTs,
		restoreAccount,
	); err != nil {
		return
	}
	return
}

func restoreToDatabase(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	snapshotTs int64,
	restoreAccount uint32,
	isRestoreCluster bool,
	subDbToRestore map[string]*subDbRestoreRecord,
) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore db: %v, restore timestamp: %d", snapshotName, dbName, snapshotTs))
	return restoreToDatabaseOrTable(ctx,
		sid,
		bh,
		snapshotName,
		dbName,
		"",
		toAccountId,
		fkTableMap,
		viewMap,
		snapshotTs,
		restoreAccount,
		isRestoreCluster,
		subDbToRestore)
}

func restoreToTable(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	tblName string,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	snapshotTs int64,
	restoreAccount uint32) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore table: %v, restore timestamp: %d", snapshotName, tblName, snapshotTs))
	return restoreToDatabaseOrTable(ctx,
		sid,
		bh,
		snapshotName,
		dbName,
		tblName,
		toAccountId,
		fkTableMap,
		viewMap,
		snapshotTs,
		restoreAccount,
		false,
		nil)
}

func restoreToDatabaseOrTable(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	tblName string,
	toAccountId uint32,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	snapshotTs int64,
	restoreAccount uint32,
	isRestoreCluster bool,
	subDbToRestore map[string]*subDbRestoreRecord,
) (err error) {
	if needSkipDb(dbName) {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v", snapshotName, dbName))
		return
	}

	var definition logicalRestoreDatabaseDefinition
	var isSubDb bool
	definition, err = getCreateDatabaseSql(ctx, sid, bh, snapshotName, dbName, restoreAccount)
	if err != nil {
		return
	}
	createDbSql := definition.createSQL

	toCtx := defines.AttachAccountId(ctx, toAccountId)
	toCtx = prepareLogicalRestoreDatabase(toCtx, definition)
	restoreToTbl := tblName != ""

	// if restore to table, check if the db is sub db
	isSubDb, err = checkDbWhetherSub(toCtx, createDbSql)
	if err != nil {
		return
	}
	if isSubDb && restoreToTbl {
		return moerr.NewInternalError(ctx, "can't restore to table for sub db")
	}

	if isRestoreCluster && isSubDb {
		// if restore to cluster, and the db is sub, append the sub db to restore list
		getLogger(sid).Debug(fmt.Sprintf("[%s] append sub db to restore list: %v, at restore cluster account %d", snapshotName, dbName, toAccountId))
		key := genKey(fmt.Sprint(restoreAccount), dbName)
		subDbToRestore[key] = NewSubDbRestoreRecord(dbName, restoreAccount, toAccountId, createDbSql, snapshotTs)
		return
	}

	// if current account is not to account id, and the db is sub db, skip restore
	if restoreAccount != toAccountId && isSubDb {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore subscription db: %v, current account is not to account", snapshotName, dbName))
		return
	}

	// if restore to db, delete the same name db first
	if !restoreToTbl {
		// check whether the db is master db
		var isMasterDb bool
		isMasterDb, err = checkDatabaseIsMaster(toCtx, sid, bh, snapshotName, dbName)
		if err != nil {
			return err
		}
		if isMasterDb {
			if ctx.Value(tree.CloneLevelCtxKey{}) == tree.RestoreCloneLevelDatabase {
				return newRestoreDatabaseForeignKeyError(toCtx, dbName)
			}
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore master db: %v, which has been referenced by foreign keys", snapshotName, dbName))
			return
		}

		// drop db
		getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop database: %v", snapshotName, dbName))
		if err = dropDb(toCtx, bh, dbName); err != nil {
			return
		}
	}

	getLogger(sid).Debug(fmt.Sprintf("[%s] start to create database: %v", snapshotName, dbName))
	if isSubDb {

		var replayable bool
		replayable, err = canReplaySubscription(toCtx, sid, bh, snapshotName, dbName, snapshotTs, restoreAccount)
		if err != nil {
			return err
		}
		if !replayable {
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, publication unavailable to recipient", snapshotName, dbName))
			return
		}

		// create db with publication
		getLogger(sid).Debug(fmt.Sprintf("[%s] start to create db with pub: %v, create db sql: %s", snapshotName, dbName, createDbSql))
		if err = execRestoreCreateDatabase(toCtx, bh, dbName, createDbSql); err != nil {
			return
		}

		return
	} else {
		createDbSql = createDatabaseIfNotExistsSQL(dbName)
		// create db
		getLogger(sid).Debug(fmt.Sprintf("[%s] start to create db: %v, create db sql: %s", snapshotName, dbName, createDbSql))
		if err = execRestoreCreateDatabase(toCtx, bh, dbName, createDbSql); err != nil {
			return
		}
	}

	tempSnap := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: snapshotTs},
		Tenant: &plan.SnapshotTenant{TenantID: restoreAccount},
	}

	tableInfos, err := getTableInfos(ctx, sid, bh, tempSnap, dbName, tblName)
	if err != nil {
		return
	}

	// if restore to table, expect only one table here
	if restoreToTbl {
		if len(tableInfos) == 0 {
			return moerr.NewInternalErrorf(ctx, "table %s not exists at snapshot %s", tblName, snapshotName)
		} else if len(tableInfos) != 1 {
			return moerr.NewInternalErrorf(ctx, "find %v tableInfos by name %s at snapshot %s, expect only 1", len(tableInfos), tblName, snapshotName)
		}
	}

	for _, tblInfo := range tableInfos {
		key := genKey(dbName, tblInfo.tblName)

		// skip table which is foreign key related
		if _, ok := fkTableMap[key]; ok {
			continue
		}

		// external table data is stored outside MO and cannot be restored by clone.
		if shouldSkipRestoreTableInBulk(tblInfo) {
			if restoreToTbl {
				return newExternalTableRestoreError(ctx, tblInfo, "snapshot")
			}
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore external table: %v.%v", snapshotName, tblInfo.dbName, tblInfo.tblName))
			continue
		}

		// skip view
		if tblInfo.typ == view {
			viewMap[key] = tblInfo
			continue
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, restoreAccount, toAccountId, snapshotTs); err != nil {
			return
		}
	}
	return
}

func restoreSystemDatabase(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	toAccountId uint32,
	snapshotTs int64,
	restoreAccount uint32,
) (err error) {

	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore system database: %s", snapshotName, moCatalog))
	var (
		dbName     = moCatalog
		tableInfos []*tableInfo
	)

	tempSnap := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: snapshotTs},
		Tenant: &plan.SnapshotTenant{TenantID: restoreAccount},
	}

	if tableInfos, err = showFullTables(
		ctx, sid, bh, tempSnap, dbName, "",
	); err != nil {
		return err
	}

	for _, tblInfo := range tableInfos {
		if needSkipSystemTable(toAccountId, tblInfo) {
			// TODO skip tables which should not to be restored
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore system table: %v.%v, table type: %v", snapshotName, moCatalog, tblInfo.tblName, tblInfo.typ))
			continue
		}

		getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore system table: %v.%v", snapshotName, moCatalog, tblInfo.tblName))
		tblInfo.createSql, err = getCreateTableSql(ctx, bh, tempSnap, dbName, tblInfo.tblName)
		if err != nil {
			return err
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, restoreAccount, toAccountId, snapshotTs); err != nil {
			return
		}
	}
	return
}

func restoreToSubDb(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	subDb *subDbRestoreRecord) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore sub db: %v", snapshotName, subDb.dbName))

	// Subscription metadata at the restore timestamp belongs to the source
	// account, while CREATE DATABASE must run in the (possibly re-created)
	// target account. Keeping both identities avoids assuming account IDs survive
	// a cluster restore.
	targetCtx := defines.AttachAccountId(ctx, subDb.targetAccount)
	replayable, err := canReplaySubscription(targetCtx, sid, bh, snapshotName, subDb.dbName, subDb.snapshotTs, subDb.sourceAccount)
	if err != nil {
		return err
	}
	if !replayable {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, publication unavailable to recipient", snapshotName, subDb.dbName))
		return nil
	}

	targetCtx, err = prepareSubscriptionRestoreOwnership(targetCtx, bh, subDb.snapshotTs, subDb.sourceAccount, subDb.targetAccount, subDb.dbName)
	if err != nil {
		return err
	}
	getLogger(sid).Debug(fmt.Sprintf("[%s] account %d start to create sub db: %v, create db sql: %s", snapshotName, subDb.targetAccount, subDb.dbName, subDb.createSql))
	if err = execRestoreCreateDatabase(targetCtx, bh, subDb.dbName, subDb.createSql); err != nil {
		return
	}

	return
}

func dropClusterTable(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	toAccountId uint32,
) (err error) {
	getLogger(sid).Debug("start to drop exists cluster table")

	// get all tables in mo_catalog
	tableInfos, err := getTableInfos(ctx, sid, bh, nil, moCatalog, "")
	if err != nil {
		return
	}

	for _, tblInfo := range tableInfos {
		if tblInfo.tblName == catalog.MO_BRANCH_METADATA || tblInfo.tblName == catalog.MO_BRANCH_ORIGIN {
			continue
		}
		if toAccountId == 0 && tblInfo.typ == clusterTable {
			getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop system table: %v.%v", snapshotName, moCatalog, tblInfo.tblName))
			if err = bh.Exec(ctx, dropTableIfExistsSQL(moCatalog, tblInfo.tblName)); err != nil {
				return
			}
		}
	}

	return
}

func restoreTablesWithFk(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	sortedFkTbls []string,
	fkTableMap map[string]*tableInfo,
	restoreAccount uint32,
	toAccountId uint32,
	snapshotTs int64) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop fk related tables", snapshotName))

	// recreate tables as topo order
	for _, key := range sortedFkTbls {
		// if tblInfo is nil, means that table is not in this restoration task, ignore
		// e.g. t1.pk <- t2.fk, we only want to restore t2, fkTableMap[t1.key] is nil, ignore t1
		if tblInfo := fkTableMap[key]; tblInfo != nil {
			getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore table with fk: %v, restore timestamp: %d", snapshotName, tblInfo.tblName, snapshotTs))
			if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, restoreAccount, toAccountId, snapshotTs); err != nil {
				return
			}
		}
	}
	return
}

func restoreViews(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	viewMap map[string]*tableInfo,
	toAccountId uint32,
	sortedViews []string,
	skipIfDependencyMissing bool,
) (err error) {

	getLogger(ses.GetService()).Debug("start to restore views")

	// create views
	toCtx := defines.AttachAccountId(ctx, toAccountId)
	for _, key := range sortedViews {
		// if not ok, means that view is not in this restoration task, ignore
		if tblInfo, ok := viewMap[key]; ok {

			getLogger(ses.GetService()).Debug(fmt.Sprintf(
				"[%s] start to restore view: %v", snapshotName, tblInfo.tblName))

			if err = bh.Exec(toCtx, useDatabaseSQL(tblInfo.dbName)); err != nil {
				return err
			}

			if err = bh.Exec(toCtx, dropViewIfExistsSQL(tblInfo.tblName)); err != nil {
				return err
			}

			getLogger(ses.GetService()).Debug(fmt.Sprintf(
				"[%s] start to create view: %v, create view sql: %s",
				snapshotName, tblInfo.tblName, tblInfo.createSql))

			if err = executeViewCreateSQLForRestore(toCtx, bh, tblInfo); err != nil {
				if skipIfDependencyMissing && canSkipRestoreViewError(err) {
					getLogger(ses.GetService()).Info(fmt.Sprintf(
						"[%s] skip restore view %v because dependency is missing: %v",
						snapshotName, tblInfo.tblName, err))
					continue
				}
				return err
			}
			getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] restore view: %v success", snapshotName, tblInfo.tblName))
		}
	}

	return nil
}

func canSkipRestoreViewError(err error) bool {
	if err == nil {
		return false
	}
	if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB) {
		return true
	}

	errMsg := strings.ToLower(err.Error())
	if strings.Contains(errMsg, "no such table") || strings.Contains(errMsg, "unknown database") {
		return true
	}

	return moerr.IsMoErrCode(err, moerr.ErrParseError) &&
		strings.Contains(errMsg, "does not exist") &&
		(strings.Contains(errMsg, "table ") || strings.Contains(errMsg, "database "))
}

func sortedViewInfos(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	inputSnapshot *plan.Snapshot,
	viewMap map[string]*tableInfo,
	fromAccountId uint32,
	toAccountId uint32,
) ([]string, error) {

	snapshot := inputSnapshot
	if snapshot == nil && snapshotName != "" {
		var err error
		snapshot, err = getSnapshotPlanWithSharedBh(ctx, bh, fromAccountId, snapshotName)
		if err != nil {
			return nil, err
		}
	}
	return sortRestoreViewDependencies(defines.AttachAccountId(ctx, toAccountId), ses, snapshot, viewMap)
}

var errRestoreViewSkippedAlias = moerr.NewInternalErrorNoCtx("view depends on a skipped query subscription")
var errRestoreViewDeferredAlias = moerr.NewInternalErrorNoCtx("view depends on a pending cluster subscription")

func sortRestoreViewDependencies(
	ctx context.Context,
	ses *Session,
	snapshot *plan.Snapshot,
	viewMap map[string]*tableInfo,
) ([]string, error) {
	order, _, err := sortRestoreViewDependenciesWithPendingSubscriptions(ctx, ses, snapshot, viewMap, nil, nil)
	return order, err
}

// Pending cluster subscription databases do not exist in the target yet.
// The normal historical dependency binder can identify their actual relation
// references without substituting metadata or suppressing unrelated errors.
func sortRestoreViewDependenciesWithPendingSubscriptions(
	ctx context.Context,
	ses *Session,
	snapshot *plan.Snapshot,
	viewMap map[string]*tableInfo,
	pendingSubscriptions map[string]bool,
	replaySubscription func(string) (*plan.SubscriptionMeta, error),
) ([]string, map[string]bool, error) {
	if len(viewMap) == 0 {
		return nil, nil, nil
	}
	compCtx := ses.GetTxnCompileCtx()
	oldDatabase := compCtx.GetDatabase()
	defer compCtx.SetDatabase(oldDatabase)
	if snapshot != nil {
		oldSnapshot := compCtx.GetSnapshot()
		compCtx.SetSnapshot(snapshot)
		defer compCtx.SetSnapshot(oldSnapshot)
	}

	var resolveSubscription func(string) (*plan.SubscriptionMeta, error)
	if state := queryPublicationRestoreState(ctx); state != nil && len(state.subscriptionAliases) > 0 {
		account, err := defines.GetAccountId(ctx)
		if err != nil {
			return nil, nil, err
		}
		resolveSubscription = func(database string) (*plan.SubscriptionMeta, error) {
			alias, tracked := state.subscriptionAliases[queryPublicationRestoreSource{account: account, db: database}]
			if tracked && alias.meta == nil {
				return nil, errRestoreViewSkippedAlias
			}
			return alias.meta, nil
		}
	}
	if replaySubscription != nil {
		prior := resolveSubscription
		resolveSubscription = func(database string) (*plan.SubscriptionMeta, error) {
			if prior != nil {
				meta, err := prior(database)
				if meta != nil || err != nil {
					return meta, err
				}
			}
			return replaySubscription(database)
		}
	}
	if len(pendingSubscriptions) != 0 {
		prior := resolveSubscription
		resolveSubscription = func(database string) (*plan.SubscriptionMeta, error) {
			if pendingSubscriptions[database] {
				return nil, errRestoreViewDeferredAlias
			}
			if prior != nil {
				return prior(database)
			}
			return nil, nil
		}
	}
	deferred := make(map[string]bool)
	g := toposort{next: make(map[string][]string)}
	for key, viewEntry := range viewMap {
		// Background CREATE VIEW tries exact names before its lowercase retry.
		// A case-folded lookup must not be the first proof of an omitted alias.
		deps, err := collectRestoreViewDependencies(ctx, compCtx, snapshot, viewEntry, 0, resolveSubscription)
		if err != nil && !errors.Is(err, errRestoreViewSkippedAlias) && !errors.Is(err, errRestoreViewDeferredAlias) {
			deps, err = collectRestoreViewDependencies(ctx, compCtx, snapshot, viewEntry, 1, resolveSubscription)
		}
		if errors.Is(err, errRestoreViewSkippedAlias) {
			continue
		}
		if errors.Is(err, errRestoreViewDeferredAlias) {
			deferred[key] = true
			g.addVertex(key)
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		g.addVertex(key)
		for _, depView := range deps {
			depKey, err := normalizeViewDependencyKey(depView)
			if err != nil {
				return nil, nil, err
			}
			g.addEdge(depKey, key)
		}
	}
	order, err := g.sort()
	if err != nil {
		return nil, nil, err
	}
	propagateDeferredRestoreViews(order, g.next, deferred)
	return order, deferred, nil
}

// A view that depends (possibly transitively) on a deferred view must
// be deferred too. Edges run from prerequisite to dependent.
func propagateDeferredRestoreViews(order []string, dependents map[string][]string, deferred map[string]bool) {
	for _, key := range order {
		if deferred[key] {
			for _, dependent := range dependents[key] {
				deferred[dependent] = true
			}
		}
	}
}

type restoreViewCompilerContext struct {
	*TxnCompilerContext
	lowerCaseTableNames      int64
	legacyRightJoinUsingStar bool
	legacyNaturalJoinStar    bool
	legacyIntegerCast        bool
	legacyEpoch              bool
	dependencySnapshot       *plan.Snapshot
	resolveSubscription      func(string) (*plan.SubscriptionMeta, error)
}

func (c restoreViewCompilerContext) Resolve(db, table string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	// The dependency builder already resolved an admitted replay alias
	// using the restore transaction. Resolve the historical TABLE definition
	// through that same mapping, not a second read of the outer transaction
	// which cannot see the newly restored alias. Explicit time travel and
	// ordinary relations continue through the default compiler path.
	if snapshot != nil && snapshot == c.dependencySnapshot && c.resolveSubscription != nil {
		meta, err := c.resolveSubscription(db)
		if err != nil {
			return nil, nil, err
		}
		if meta != nil && meta.GetQueryDefinition() == "" {
			return c.TxnCompilerContext.resolveTableWithSubscription(db, table, meta, snapshot, nil, true)
		}
	}
	return c.TxnCompilerContext.Resolve(db, table, snapshot)
}

func (c restoreViewCompilerContext) GetLowerCaseTableNames() int64 {
	return c.lowerCaseTableNames
}

func (c restoreViewCompilerContext) GetRestoreViewLegacyRightJoinUsingStar() bool {
	return c.legacyRightJoinUsingStar
}

func (c restoreViewCompilerContext) GetRestoreViewLegacyNaturalJoinStar() bool {
	return c.legacyNaturalJoinStar
}

func (c restoreViewCompilerContext) GetRestoreViewLegacyIntegerCast() bool {
	return c.legacyIntegerCast
}

func (c restoreViewCompilerContext) GetRestoreViewLegacyEpoch() bool {
	return c.legacyEpoch
}

func collectRestoreViewDependencies(
	ctx context.Context,
	compCtx *TxnCompilerContext,
	snapshot *plan.Snapshot,
	viewEntry *tableInfo,
	lowerCaseTableNames int64,
	resolveSubscription func(string) (*plan.SubscriptionMeta, error),
) ([]string, error) {
	stmts, defaultDatabase, err := parseViewCreateSQLForRestore(ctx, viewEntry, lowerCaseTableNames)
	if err != nil {
		return nil, err
	}
	defer freeStatements(stmts)
	compCtx.SetDatabase(defaultDatabase)
	if len(stmts) == 1 {
		if stmt, ok := stmts[0].(*tree.CreateView); ok {
			settings := viewEntry.viewCreationSettings()
			binding := restoreViewCompilerContext{
				TxnCompilerContext:       compCtx,
				lowerCaseTableNames:      lowerCaseTableNames,
				legacyRightJoinUsingStar: settings.legacyRightJoinUsingStar,
				legacyNaturalJoinStar:    settings.legacyNaturalJoinStar,
				legacyIntegerCast:        settings.legacyIntegerCast,
				legacyEpoch:              settings.legacyEpoch,
				dependencySnapshot:       snapshot,
				resolveSubscription:      resolveSubscription,
			}
			return plan.CollectRestoreViewDependencies(binding, stmt, snapshot, resolveSubscription)
		}
	}
	return nil, moerr.NewInternalError(ctx, "expected a stored CREATE VIEW statement")
}

func recreateTable(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	tblInfo *tableInfo,
	restoreAccount uint32,
	toAccountId uint32,
	snapshotTs int64,
) (err error) {
	if isExternalTable(tblInfo) {
		return newExternalTableRestoreError(ctx, tblInfo, "snapshot")
	}

	getLogger(sid).Debug(
		fmt.Sprintf("[%s] start to restore table: %v, restore timestamp: %d",
			snapshotName, tblInfo.tblName, snapshotTs))

	ctx = defines.AttachAccountId(ctx, toAccountId)

	var isMasterTable bool
	isMasterTable, err = checkTableIsMaster(ctx, sid, bh, snapshotName, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if isMasterTable {
		if level, _ := ctx.Value(tree.CloneLevelCtxKey{}).(tree.CloneLevelType); level == tree.RestoreCloneLevelTable {
			return newRestoreTableForeignKeyError(ctx, tblInfo.dbName, tblInfo.tblName)
		}
		// skip restore the table which is master table
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore master table: %v.%v", snapshotName, tblInfo.dbName, tblInfo.tblName))
		return
	}
	ctx, err = restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}

	if err = bh.Exec(ctx, useDatabaseSQL(tblInfo.dbName)); err != nil {
		return
	}

	if isSequence(tblInfo) {
		return restoreSequence(ctx, bh, tblInfo, snapshotTs, restoreAccount, toAccountId)
	}

	getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop table: %v,", snapshotName, tblInfo.tblName))
	sql := dropTableIfExistsSQL("", tblInfo.tblName)
	if err = dropQueryPublicationRestoreTable(ctx, bh, tblInfo.dbName, tblInfo.tblName, sql); err != nil {
		return
	}

	insertSQL := restoreTableDataByTsSQL(tblInfo.dbName, tblInfo.tblName, snapshotTs)
	cloneCtx := tableQueryPublicationRestoreCloneContext(ctx, tblInfo.dbName, tblInfo.tblName)
	beginTime := time.Now()
	var cloneErr error
	err = executeRestoreClone(cloneCtx, bh, toAccountId, tblInfo.dbName, tblInfo.tblName, func(execCtx context.Context) error {
		if restoreAccount == toAccountId {
			cloneErr = bh.Exec(execCtx, insertSQL)
		} else {
			// The snapshot has already been resolved in the source tenant.
			cloneErr = bh.ExecRestore(execCtx, insertSQL, restoreAccount, toAccountId)
		}
		return cloneErr
	})
	if restoreAccount == toAccountId && moerr.IsMoErrCode(cloneErr, moerr.ErrNoSuchTable) && !strings.Contains(cloneErr.Error(), tblInfo.tblName) {
		return nil
	}
	if err != nil {
		return err
	}
	getLogger(sid).Debug(fmt.Sprintf("[%s] restore table: %v, cost: %v", snapshotName, tblInfo.tblName, time.Since(beginTime)))
	return recordQueryPublicationRestoreTable(ctx, bh, restoreAccount, toAccountId, tblInfo, nil)
}

func needSkipDb(dbName string) bool {
	return slices.Contains(skipDbs, dbName)
}

func needSkipTable(accountId uint32, dbName string, tblName string) bool {
	if accountId == sysAccountID {
		return dbName == moCatalog && needSkipTablesInMocatalog[tblName] == 1
	} else {
		if dbName == moCatalog {
			if needSkip, ok := needSkipTablesInMocatalog[tblName]; ok {
				return needSkip == 1
			} else {
				return true
			}
		}
	}
	return false
}

func needSkipSystemTable(accountId uint32, tblinfo *tableInfo) bool {
	if accountId == sysAccountID {
		return tblinfo.dbName == moCatalog && needSkipTablesInMocatalog[tblinfo.tblName] == 1
	} else {
		return tblinfo.dbName == moCatalog && (tblinfo.typ == clusterTable || needSkipTablesInMocatalog[tblinfo.tblName] == 1)
	}
}

func isExternalTable(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.relKind == catalog.SystemExternalRel
}

func shouldSkipRestoreTableInBulk(tblInfo *tableInfo) bool {
	return isExternalTable(tblInfo)
}

func newExternalTableRestoreError(ctx context.Context, tblInfo *tableInfo, source string) error {
	if tblInfo == nil {
		return moerr.NewInternalError(ctx, "external table cannot be restored")
	}
	return moerr.NewInternalErrorf(ctx, "external table %s.%s cannot be restored from %s", tblInfo.dbName, tblInfo.tblName, source)
}

func checkSnapShotExistOrNot(ctx context.Context, bh BackgroundExec, snapshotName string) (bool, error) {
	var sql string
	var erArray []ExecResult
	var err error
	sql, err = getSqlForCheckSnapshot(ctx, snapshotName)
	if err != nil {
		return false, err
	}
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

// getSnapshotKindByName fetches the `kind` column for a snapshot row looked
// up by sname. It returns the empty string if no row matches; callers are
// expected to have confirmed existence beforehand via
// checkSnapShotExistOrNot. Used by doDropSnapshot to surface a clear error
// when a caller tries to drop a snapshot that is managed by data branch
// (§7.2).
func getSnapshotKindByName(ctx context.Context, bh BackgroundExec, snapshotName string) (string, error) {
	if err := inputNameIsInvalid(ctx, snapshotName); err != nil {
		return "", err
	}
	sql := fmt.Sprintf(
		"select kind from mo_catalog.mo_snapshots where sname = '%s' order by snapshot_id limit 1",
		snapshotName,
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return "", err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", nil
	}
	kind, err := erArray[0].GetString(ctx, 0, 0)
	if err != nil {
		return "", err
	}
	return kind, nil
}

func getSnapshotRecords(ctx context.Context, bh BackgroundExec, sql string) ([]*snapshotRecord, error) {
	var erArray []ExecResult
	var err error

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return nil, err
	}

	if erArray, err = getResultSet(ctx, bh); err != nil {
		return nil, err
	}

	var records []*snapshotRecord
	if execResultArrayHasData(erArray) {
		for _, er := range erArray {
			var record snapshotRecord
			for row := uint64(0); row < er.GetRowCount(); row++ {
				if record.snapshotId, err = er.GetString(ctx, row, 0); err != nil {
					return nil, err
				}
				if record.snapshotName, err = er.GetString(ctx, row, 1); err != nil {
					return nil, err
				}
				if record.ts, err = er.GetInt64(ctx, row, 2); err != nil {
					return nil, err
				}
				if record.level, err = er.GetString(ctx, row, 3); err != nil {
					return nil, err
				}
				if record.accountName, err = er.GetString(ctx, row, 4); err != nil {
					return nil, err
				}
				if record.databaseName, err = er.GetString(ctx, row, 5); err != nil {
					return nil, err
				}
				if record.tableName, err = er.GetString(ctx, row, 6); err != nil {
					return nil, err
				}
				if record.objId, err = er.GetUint64(ctx, row, 7); err != nil {
					return nil, err
				}
				// kind column (index 8) is optional: older rows/DDLs may
				// not have it; fall back to empty string which is treated
				// as "user".
				if er.GetColumnCount() > 8 {
					if record.kind, err = er.GetString(ctx, row, 8); err != nil {
						return nil, err
					}
				}
			}
			records = append(records, &record)
		}
		return records, nil
	}
	return nil, err
}

func getSnapshotByName(ctx context.Context, bh BackgroundExec, snapshotName string) (*snapshotRecord, error) {
	if err := inputNameIsInvalid(ctx, snapshotName); err != nil {
		return nil, err
	}

	sql := fmt.Sprintf("%s where sname = '%s'", getSnapshotFormat, snapshotName)
	records, err := getSnapshotRecords(ctx, bh, sql)
	if err != nil {
		return nil, err
	}
	if len(records) != 1 {
		return nil, moerr.NewInternalErrorf(ctx, "find %v snapshot records by name(%v), expect only 1", len(records), snapshotName)
	}
	// Branch-managed snapshots are implementation detail — every caller
	// that resolves a snapshot by name (DROP, RESTORE, SELECT {snapshot=},
	// SHOW RECOVERY WINDOW, etc.) must treat them as non-existent so the
	// user-facing surface stays clean (design §7 / review PR#24313
	// blocking issue #4).
	if records[0].kind == branchSnapshotKind {
		return nil, moerr.NewInternalErrorf(ctx,
			"snapshot %q is managed by data branch and cannot be used from user commands",
			snapshotName)
	}
	return records[0], nil
}

func doResolveSnapshotWithSnapshotName(ctx context.Context, ses FeSession, snapshotName string) (snapshot *pbplan.Snapshot, err error) {
	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	var record *snapshotRecord
	if record, err = getSnapshotByName(ctx, bh, snapshotName); err != nil {
		return
	}

	if record == nil {
		err = moerr.NewInternalErrorf(ctx, "snapshot %s does not exist", snapshotName)
		return
	}

	var accountId uint32
	// cluster level record has no accountName, so accountId is 0
	if len(record.accountName) != 0 {
		if record.level == tree.RESTORELEVELACCOUNT.String() {
			accountId = uint32(record.objId)
		} else {
			accountId, err = defines.GetAccountId(ctx)
			if err != nil {
				return
			}
		}
	}

	return &pbplan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: record.ts},
		Tenant: &pbplan.SnapshotTenant{
			TenantName: record.accountName,
			TenantID:   accountId,
		},
		ExtraInfo: &pbplan.SnapshotExtraInfo{
			Level: record.level,
			ObjId: record.objId,
			Name:  record.snapshotName,
		},
	}, nil
}

func getSqlForCheckSnapshot(ctx context.Context, snapshot string) (string, error) {
	err := inputNameIsInvalid(ctx, snapshot)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkSnapshotFormat, snapshot), nil
}

func getSqlForCheckSnapshotTs(snapshotTs int64) string {
	return fmt.Sprintf(checkSnapshotTsFormat, snapshotTs)
}

func getSqlForCreateSnapshot(ctx context.Context, snapshotId, snapshotName string, ts int64, level, accountName, databaseName, tableName string, objectId uint64) (string, error) {
	err := inputNameIsInvalid(ctx, snapshotName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(insertIntoMoSnapshots, snapshotId, snapshotName, ts, level, accountName, databaseName, tableName, objectId), nil
}

func getSqlForDropSnapshot(snapshotName string) string {
	return fmt.Sprintf(dropSnapshotFormat, snapshotName)
}

func getStringColsList(ctx context.Context, bh BackgroundExec, sql string, colIndices ...uint64) (ans [][]string, err error) {
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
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

func showDatabases(ctx context.Context, sid string, bh BackgroundExec, snapshotName string) ([]string, error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to get all database ", snapshotName))
	sql := "show databases"
	if len(snapshotName) > 0 {
		sql += fmt.Sprintf(" {snapshot = '%s'}", snapshotName)
	}

	// cols: dbname
	colsList, err := getStringColsList(ctx, bh, sql, 0)
	if err != nil {
		return nil, err
	}

	dbNames := make([]string, len(colsList))
	for i, cols := range colsList {
		dbNames[i] = cols[0]
	}
	return dbNames, nil
}

func showDatabasesAtTS(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	ts int64,
	accountID uint32,
) ([]string, error) {
	getLogger(sid).Debug(fmt.Sprintf("[%d:%d] start to get all database", accountID, ts))
	sql := fmt.Sprintf("show databases {MO_TS = %d}", ts)
	colsList, err := getStringColsList(defines.AttachAccountId(ctx, accountID), bh, sql, 0)
	if err != nil {
		return nil, err
	}

	dbNames := make([]string, len(colsList))
	for i, cols := range colsList {
		dbNames[i] = cols[0]
	}
	return dbNames, nil
}

func showFullTables(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
) ([]*tableInfo, error) {

	newCtx := ctx
	ts := snapshotTimestamp(snapshot)

	if snapshot != nil {
		if snapshot.Tenant != nil {
			newCtx = defines.AttachAccountId(newCtx, snapshot.Tenant.TenantID)
		}
	}

	accountId, err := defines.GetAccountId(newCtx)
	if err != nil {
		return nil, err
	}
	sql := buildTableInfoListSQL(dbName, tblName, ts, accountId)

	getLogger(sid).Debug(fmt.Sprintf(
		"[%v] show full table `%s.%s` sql: %s",
		snapshot, dbName, tblName, sql))

	// cols: table name, table type, relkind, view definition
	colsList, err := getStringColsList(newCtx, bh, sql, 0, 1, 2, 3)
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

	getLogger(sid).Debug(fmt.Sprintf(
		"[%v] show full table `%s.%s`, get table number `%d`",
		snapshot, dbName, tblName, len(ans)))

	return ans, nil
}

func buildTableInfoListSQL(dbName string, tblName string, ts timestamp.Timestamp, accountId uint32) string {
	snapshotSpec := moTimestampSQL(ts)
	whereClause := buildTableInfoListWhereClause(dbName, tblName, accountId)
	sql := fmt.Sprintf(
		"select relname, case relkind when %s then 'VIEW' when %s then 'CLUSTER TABLE' else 'BASE TABLE' end as table_type, relkind, viewdef from %s.mo_tables%s where %s",
		quoteSQLStringLiteral(catalog.SystemViewRel),
		quoteSQLStringLiteral(catalog.SystemClusterRel),
		moCatalog,
		snapshotSpec,
		whereClause,
	)
	sql += fmt.Sprintf(" order by %s", catalog.SystemRelAttr_Name)
	return sql
}

func buildTableInfoListWhereClause(dbName string, tblName string, accountId uint32) string {
	mustShowTable := fmt.Sprintf(
		"relname = %s or relname = %s or relname = %s",
		quoteSQLStringLiteral("mo_database"),
		quoteSQLStringLiteral("mo_tables"),
		quoteSQLStringLiteral("mo_columns"),
	)
	clusterTableClause := fmt.Sprintf(" or relkind = %s", quoteSQLStringLiteral(catalog.SystemClusterRel))
	accountClause := fmt.Sprintf("account_id = %v or (account_id = 0 and (%s))", accountId, mustShowTable+clusterTableClause)
	whereClause := fmt.Sprintf(
		"reldatabase = %s and %s and (%s)",
		quoteSQLStringLiteral(dbName),
		restoreTableEligibilitySQL(),
		accountClause,
	)
	if dbName == moCatalog {
		indexTablePattern := quoteSQLLikePattern(catalog.IndexTableNamePrefix)
		whereClause += fmt.Sprintf(
			" and relname != %s and relname != %s and relname not like %s escape %s",
			quoteSQLStringLiteral(catalog.MOAutoIncrTable),
			quoteSQLStringLiteral(catalog.MO_ACCOUNT_LOCK),
			indexTablePattern,
			quoteSQLStringLiteral(`\`),
		)
	}
	if len(tblName) > 0 {
		whereClause += fmt.Sprintf(" and relname = %s", quoteSQLStringLiteral(tblName))
	}
	return whereClause
}

func hiddenIndexTableKinds() []string {
	kinds := []string{catalog.SystemIndexRel}
	for _, plugin := range indexplugin.All() {
		kinds = append(kinds, plugin.Catalog().HiddenTableTypes()...)
	}
	slices.Sort(kinds)
	return slices.Compact(kinds)
}

func restoreTableEligibilitySQL() string {
	kinds := hiddenIndexTableKinds()
	quoted := make([]string, len(kinds))
	for i, kind := range kinds {
		quoted[i] = quoteSQLStringLiteral(kind)
	}
	return fmt.Sprintf("relkind not in (%s) and %s and relkind != %s",
		strings.Join(quoted, ", "), catalog.NonTemporaryTableSQLPredicate(""),
		quoteSQLStringLiteral(catalog.SystemPartitionRel))
}

func quoteSQLLikePattern(literalPrefix string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		`%`, `\%`,
		`_`, `\_`,
	)
	return quoteSQLStringLiteral(replacer.Replace(literalPrefix) + "%")
}

func getTableInfos(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
) ([]*tableInfo, error) {

	getLogger(sid).Debug(fmt.Sprintf(
		"[%v] start to get table info: datatabse `%s`, table `%s`",
		snapshot, dbName, tblName))

	tableInfos, err := showFullTables(ctx, sid, bh, snapshot, dbName, tblName)
	if err != nil {
		return nil, err
	}

	return loadRestoreDefinitions(ctx, sid, bh, snapshot, tableInfos)
}

func loadRestoreDefinitions(
	ctx context.Context, sid string, bh BackgroundExec, snapshot *plan.Snapshot, tableInfos []*tableInfo,
) ([]*tableInfo, error) {
	return fillTableCreateSQLsForRestore(
		ctx,
		sid,
		fmt.Sprint(snapshot),
		tableInfos,
		func(tblInfo *tableInfo) (string, error) {
			if isSequence(tblInfo) {
				sequenceCtx := ctx
				if snapshot != nil && snapshot.Tenant != nil {
					sequenceCtx = defines.AttachAccountId(sequenceCtx, snapshot.Tenant.TenantID)
				}
				return getCreateSequenceSQL(
					sequenceCtx,
					snapshotTimestamp(snapshot),
					tblInfo.dbName,
					tblInfo.tblName,
					func(queryCtx context.Context, sql string, colIndices ...uint64) ([][]string, error) {
						return getStringColsList(queryCtx, bh, sql, colIndices...)
					},
				)
			}
			return getCreateTableSql(ctx, bh, snapshot, tblInfo.dbName, tblInfo.tblName)
		},
	)
}

func fillTableCreateSQLsForRestore(
	ctx context.Context,
	sid string,
	restoreSource string,
	tableInfos []*tableInfo,
	getCreateSQL func(*tableInfo) (string, error),
) ([]*tableInfo, error) {
	var sequences []*tableInfo
	restorable := make([]*tableInfo, 0, len(tableInfos))
	for _, tblInfo := range tableInfos {
		if tblInfo.typ == view {
			if err := tblInfo.loadViewCreation(ctx); err != nil {
				return nil, err
			}
			restorable = append(restorable, tblInfo)
			continue
		}

		createSQL, err := getCreateSQL(tblInfo)
		if err != nil {
			if !isSequence(tblInfo) && moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
				getLogger(sid).Warn(
					"skip stale table metadata during restore",
					zap.String("restore-source", restoreSource),
					zap.String("database", tblInfo.dbName),
					zap.String("table", tblInfo.tblName),
					zap.Error(err),
				)
				continue
			}
			return nil, err
		}

		tblInfo.createSql = createSQL
		if isSequence(tblInfo) {
			sequences = append(sequences, tblInfo)
		} else {
			restorable = append(restorable, tblInfo)
		}
	}
	// A column default can reference a sequence in the same database.
	if len(sequences) == 0 {
		return restorable, nil
	}
	return append(sequences, restorable...), nil
}

const legacyViewParserSQLModeForRestore = "PIPES_AS_CONCAT"

type restoreViewCreationKey struct{}

type restoreViewCreationSettings struct {
	defaultDatabase          string
	parserSQLMode            string
	securityType             string
	legacyRightJoinUsingStar bool
	legacyNaturalJoinStar    bool
	legacyIntegerCast        bool
	legacyEpoch              bool
}

func (tblInfo *tableInfo) viewCreationSettings() restoreViewCreationSettings {
	if tblInfo.viewCreation != nil {
		return *tblInfo.viewCreation
	}
	return restoreViewCreationSettings{
		defaultDatabase:          tblInfo.dbName,
		parserSQLMode:            legacyViewParserSQLModeForRestore,
		securityType:             viewSecurityDefiner,
		legacyRightJoinUsingStar: true,
		legacyNaturalJoinStar:    true,
		legacyIntegerCast:        true,
		legacyEpoch:              true,
	}
}

func (tblInfo *tableInfo) loadViewCreation(ctx context.Context) error {
	var data plan.ViewData
	if tblInfo.viewDef != "" {
		if err := json.Unmarshal([]byte(tblInfo.viewDef), &data); err != nil {
			return moerr.NewInternalErrorf(ctx, "invalid stored definition for view %s.%s: %v", tblInfo.dbName, tblInfo.tblName, err)
		}
	}
	if strings.TrimSpace(data.Stmt) == "" {
		return moerr.NewInternalErrorf(ctx, "missing stored CREATE VIEW statement for %s.%s", tblInfo.dbName, tblInfo.tblName)
	}

	settings := tblInfo.viewCreationSettings()
	if data.DefaultDatabase != "" {
		settings.defaultDatabase = data.DefaultDatabase
	}
	if data.SQLMode != nil {
		settings.parserSQLMode = *data.SQLMode
	}
	if data.SecurityType != "" {
		switch securityType := strings.ToUpper(strings.TrimSpace(data.SecurityType)); securityType {
		case viewSecurityDefiner, viewSecurityInvoker:
			settings.securityType = securityType
		default:
			return moerr.NewInternalErrorf(ctx, "invalid stored security type %q for view %s.%s", data.SecurityType, tblInfo.dbName, tblInfo.tblName)
		}
	}
	settings.legacyRightJoinUsingStar = !data.RightJoinUsingStarOrder
	settings.legacyNaturalJoinStar = !data.NaturalJoinStarOrder
	settings.legacyIntegerCast = !data.IntegerCastDiagnostics
	settings.legacyEpoch = !data.FreshEpochSemantics
	// Use the saved text directly. SHOW CREATE TABLE renders a view's text as
	// a SQL string literal, which can consume escapes before we reparse it.
	tblInfo.createSql = data.Stmt
	tblInfo.viewCreation = &settings
	tblInfo.viewDef = ""
	return nil
}

func parseViewCreateSQLForRestore(ctx context.Context, tblInfo *tableInfo, lowerCaseTableNames int64) ([]tree.Statement, string, error) {
	settings := tblInfo.viewCreationSettings()
	stmts, err := parsers.ParseWithSQLMode(ctx, dialect.MYSQL, tblInfo.createSql, lowerCaseTableNames, settings.parserSQLMode)
	return stmts, settings.defaultDatabase, err
}

func executeViewCreateSQLForRestore(ctx context.Context, bh BackgroundExec, tblInfo *tableInfo) error {
	ctx, err := restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	settings := tblInfo.viewCreationSettings()
	if settings.defaultDatabase == tblInfo.dbName {
		settings.defaultDatabase = ""
	}
	// Preserve the historical binding environment without issuing USE. The
	// stored default may be unavailable and unused by this qualified view.
	ctx = context.WithValue(ctx, restoreViewCreationKey{}, &settings)
	if state := queryPublicationRestoreState(ctx); state != nil && len(state.subscriptionAliases) != 0 {
		ctx = context.WithValue(ctx, queryPublicationRestoreViewKey{}, true)
	}
	return bh.ExecWithSQLMode(ctx, tblInfo.createSql, settings.parserSQLMode)
}

func getCreateDatabaseSql(ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	accountId uint32) (logicalRestoreDatabaseDefinition, error) {

	sql := "select datname, dat_createsql, dat_type from mo_catalog.mo_database"
	if len(snapshotName) > 0 {
		sql += fmt.Sprintf(" {snapshot = '%s'}", snapshotName)
	}
	sql += fmt.Sprintf(" where datname = '%s' and account_id = %d", dbName, accountId)
	getLogger(sid).Debug(fmt.Sprintf("[%s] get create database `%s` sql: %s", snapshotName, dbName, sql))

	// cols: database_name, create_sql, database_type
	colsList, err := getStringColsList(ctx, bh, sql, 0, 1, 2)
	if err != nil {
		return logicalRestoreDatabaseDefinition{}, err
	}
	if len(colsList) == 0 || len(colsList[0]) == 0 {
		return logicalRestoreDatabaseDefinition{}, moerr.NewBadDB(ctx, dbName)
	}
	return newLogicalRestoreDatabaseDefinition(ctx, dbName, colsList[0])
}

func getTableInfo(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName, tblName string,
) (*tableInfo, error) {

	tableInfos, err := getTableInfos(ctx, sid, bh, snapshot, dbName, tblName)
	if err != nil {
		return nil, err
	}

	// if table doesn't exist, return nil
	if len(tableInfos) == 0 {
		return nil, nil
	}

	return tableInfos[0], nil
}

func getCreateTableSql(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
) (string, error) {

	newCtx := plan.WithRestoreTableMetadata(ctx)

	sql := fmt.Sprintf("show create table %s.%s",
		quoteIdentifierForSQL(dbName), quoteIdentifierForSQL(tblName))
	if snapshot != nil {
		if snapshot.TS != nil {
			sql += moTimestampSQL(*snapshot.TS)
		}
		if snapshot.Tenant != nil {
			newCtx = defines.AttachAccountId(newCtx, snapshot.Tenant.TenantID)
		}
	}

	// cols: table_name, create_sql
	colsList, err := getStringColsList(newCtx, bh, sql, 1)
	if err != nil {
		return "", err
	}

	if len(colsList) == 0 || len(colsList[0]) == 0 {
		return "", moerr.NewNoSuchTable(newCtx, dbName, tblName)
	}

	return colsList[0][0], nil
}

//func getAccountIdBySnapshot(
//	ctx context.Context,
//	bh BackgroundExec,
//	accountName string,
//	snapshot string,
//) (uint32, error) {
//
//	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
//	sql := fmt.Sprintf(
//		"select account_id from mo_catalog.mo_account {SNAPSHOT = %s} where account_name = %s",
//		snapshot, accountName,
//	)
//
//	return getAccountIdHelper(ctx, bh, sql, accountName)
//}

func getAccountIdByTS(
	ctx context.Context,
	bh BackgroundExec,
	accountName string,
	ts int64,
) (uint32, error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(
		"select account_id from mo_catalog.mo_account {MO_TS = %d} where account_name = '%s'",
		ts, accountName,
	)

	return getAccountIdHelper(ctx, bh, sql, accountName)
}

func getAccountIdHelper(
	ctx context.Context,
	bh BackgroundExec,
	sql string,
	accountName string,
) (uint32, error) {
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return 0, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}

	if execResultArrayHasData(erArray) {
		var accountId int64
		if accountId, err = erArray[0].GetInt64(ctx, 0, 0); err != nil {
			return 0, err
		}
		return uint32(accountId), nil
	}

	return 0, moerr.NewInternalErrorf(ctx, "no such account, account name: %v", accountName)
}

func getAccountId(
	ctx context.Context,
	bh BackgroundExec,
	accountName string,
) (uint32, error) {

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := getAccountIdNamesSql
	if len(accountName) > 0 {
		sql += fmt.Sprintf(" and account_name = '%s'", accountName)
	}

	return getAccountIdHelper(ctx, bh, sql, accountName)
}

func getFkDeps(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
) (ans map[string][]string, err error) {

	newCtx := ctx

	sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
	if snapshot != nil {
		if snapshot.TS != nil {
			sql += moTimestampSQL(*snapshot.TS)
		}
		if snapshot.Tenant != nil {
			newCtx = defines.AttachAccountId(newCtx, snapshot.Tenant.TenantID)
		}
	}

	if len(dbName) > 0 {
		sql += fmt.Sprintf(" where db_name = %s", quoteSQLStringLiteral(dbName))
		if len(tblName) > 0 {
			sql += fmt.Sprintf(" and table_name = %s", quoteSQLStringLiteral(tblName))
		}
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(newCtx, sql); err != nil {
		return
	}

	resultSet, err := getResultSet(newCtx, bh)
	if err != nil {
		return nil, err
	}

	ans = make(map[string][]string)
	var referDbName, referTblName string

	for _, rs := range resultSet {
		for row := uint64(0); row < rs.GetRowCount(); row++ {
			if dbName, err = rs.GetString(newCtx, row, 0); err != nil {
				return
			}
			if tblName, err = rs.GetString(newCtx, row, 1); err != nil {
				return
			}
			if referDbName, err = rs.GetString(newCtx, row, 2); err != nil {
				return
			}
			if referTblName, err = rs.GetString(newCtx, row, 3); err != nil {
				return
			}

			u := genKey(dbName, tblName)
			v := genKey(referDbName, referTblName)
			ans[u] = append(ans[u], v)
		}
	}

	return
}

func getTableInfoMap(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
	tblKeys []string,
	inventory map[restoreObjectName]*tableInfo,
) (tblInfoMap map[string]*tableInfo, err error) {

	tblInfoMap = make(map[string]*tableInfo)
	curAccountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}

	for _, key := range tblKeys {
		if _, ok := tblInfoMap[key]; ok {
			return
		}

		// filter by dbName and tblName
		d, t := splitKey(key)
		if needSkipDb(d) || needSkipTable(curAccountId, d, t) {
			continue
		}
		if dbName != "" && dbName != d {
			continue
		}
		if tblName != "" && tblName != t {
			continue
		}

		if inventory != nil {
			if info, ok := inventory[restoreObjectName{d, t}]; ok {
				tblInfoMap[key] = info
			}
			continue
		}
		if tblInfoMap[key], err = getTableInfo(ctx, sid, bh, snapshot, d, t); err != nil {
			return
		}
	}

	return
}

func fkTablesTopoSort(
	ctx context.Context,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	dbName string,
	tblName string,
	tableInfos []*tableInfo,
) (sortedTbls []string, err error) {

	// mo_foreign_keys is required for unresolved forward references, while the
	// table schema is the durable source for resolved constraints. Older COPY
	// ALTER versions could lose catalog rows without losing the table
	// constraint, so restore and clone reconcile both representations.
	fkDeps, err := getFkDeps(ctx, bh, snapshot, dbName, tblName)
	if err != nil {
		return
	}
	return topoSortRestoreFkDeps(ctx, fkDeps, tableInfos)
}

func topoSortRestoreFkDeps(
	ctx context.Context,
	catalogFkDeps map[string][]string,
	tableInfos []*tableInfo,
) ([]string, error) {
	schemaFkDeps, err := getFkDepsFromTableInfos(ctx, tableInfos)
	if err != nil {
		return nil, err
	}
	mergeFkDeps(catalogFkDeps, schemaFkDeps)
	return topoSortFkDeps(catalogFkDeps)
}

func collectRestoreSourceTableInfos(
	dbName string,
	tblName string,
	listDatabases func() ([]string, error),
	getTableInfosForDatabase func(string, string) ([]*tableInfo, error),
) ([]*tableInfo, error) {
	if dbName != "" {
		return getTableInfosForDatabase(dbName, tblName)
	}

	dbNames, err := listDatabases()
	if err != nil {
		return nil, err
	}
	var tableInfos []*tableInfo
	for _, sourceDBName := range dbNames {
		if needSkipDb(sourceDBName) {
			continue
		}
		dbTableInfos, err := getTableInfosForDatabase(sourceDBName, "")
		if err != nil {
			return nil, err
		}
		tableInfos = append(tableInfos, dbTableInfos...)
	}
	return tableInfos, nil
}

func topoSortFkDeps(fkDeps map[string][]string) ([]string, error) {
	g := toposort{next: make(map[string][]string)}
	for key, deps := range fkDeps {
		g.addVertex(key)
		for _, depTbl := range deps {
			// exclude self dep
			if key != depTbl {
				g.addEdge(depTbl, key)
			}
		}
	}
	return g.sort()
}

func getFkDepsFromTableInfos(
	ctx context.Context,
	tableInfos []*tableInfo,
) (map[string][]string, error) {
	return readTableDefinitionFKDeps(ctx, tableInfos, nil)
}

func readTableDefinitionFKDeps(ctx context.Context, tableInfos []*tableInfo, inspect func(*tableInfo, *tree.CreateTable)) (map[string][]string, error) {
	deps := make(map[string][]string)
	for _, info := range tableInfos {
		if info == nil || info.typ == view || isSequence(info) || info.createSql == "" {
			continue
		}
		statements, err := parsers.Parse(ctx, dialect.MYSQL, info.createSql, 0)
		if err != nil {
			return nil, err
		}
		if len(statements) != 1 {
			return nil, moerr.NewInternalErrorf(
				ctx,
				"expected one CREATE TABLE statement for %s.%s, got %d",
				info.dbName,
				info.tblName,
				len(statements),
			)
		}
		createTable, ok := statements[0].(*tree.CreateTable)
		if !ok {
			return nil, moerr.NewInternalErrorf(
				ctx,
				"expected CREATE TABLE statement for %s.%s",
				info.dbName,
				info.tblName,
			)
		}
		if inspect != nil {
			inspect(info, createTable)
		}
		childKey := genKey(info.dbName, info.tblName)
		for _, tableDef := range createTable.Defs {
			foreignKey, ok := tableDef.(*tree.ForeignKey)
			if !ok || foreignKey.Refer == nil {
				continue
			}
			parentDB := string(foreignKey.Refer.TableName.SchemaName)
			if parentDB == "" {
				parentDB = info.dbName
			}
			parentTable := string(foreignKey.Refer.TableName.ObjectName)
			deps[childKey] = append(deps[childKey], genKey(parentDB, parentTable))
		}
		createTable.Free()
	}
	return deps, nil
}

func mergeFkDeps(dst, src map[string][]string) {
	for child, parents := range src {
		seen := make(map[string]struct{}, len(dst[child])+len(parents))
		for _, parent := range dst[child] {
			seen[parent] = struct{}{}
		}
		for _, parent := range parents {
			if _, exists := seen[parent]; exists {
				continue
			}
			seen[parent] = struct{}{}
			dst[child] = append(dst[child], parent)
		}
	}
}

func restoreToCluster(ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	retiredMongoDBAccountIDs *[]uint32,
) (err error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore cluster, restore timestamp: %d", snapshotName, snapshotTs))

	subDbToRestore := make(map[string]*subDbRestoreRecord)
	catalogRestores := make([]catalogRestoreAccountPair, 0)
	var deferredViews []clusterDeferredRestoreViews
	var isRestoreToCluster bool
	var isNeedToCleanToDatabase bool
	// drop account which not in snapshot
	var currentExistsAccount []accountRecord
	currentExistsAccount, err = getRestoreAcurrentExistsAccount(ctx, ses.GetService(), bh, snapshotName)
	if err != nil {
		return err
	}

	var pastExistsAccount []accountRecord
	pastExistsAccount, err = getPastExistsAccounts(ctx, ses.GetService(), bh, snapshotName, snapshotTs)
	if err != nil {
		return err
	}
	// Account removal terminates sessions and cannot be undone by catalog
	// rollback. Validate every source definition before the first account effect.
	for _, account := range pastExistsAccount {
		accountID := uint32(account.accountId)
		if err = preflightLogicalRestoreAccountFromTS(ctx, ses.GetService(), bh, snapshotTs, accountID, accountID); err != nil {
			return err
		}
	}

	var currentMap = make(map[string]bool)
	for _, account := range currentExistsAccount {
		currentMap[account.accountName] = true
	}

	var postMap = make(map[string]bool)
	for _, account := range pastExistsAccount {
		postMap[account.accountName] = true
	}

	// droped account is past exists account but not in current exists account
	// to drop account is current exists account but not in past exists account
	// to restore account is current exists account and in past exists account
	var dropedAccounts []accountRecord
	var toDropAccount []accountRecord
	var toRestoreAccount []accountRecord
	for _, account := range pastExistsAccount {
		if _, ok := currentMap[account.accountName]; !ok {
			dropedAccounts = append(dropedAccounts, account)
		} else {
			toRestoreAccount = append(toRestoreAccount, account)
		}
	}

	for _, account := range currentExistsAccount {
		if _, ok := postMap[account.accountName]; !ok {
			toDropAccount = append(toDropAccount, account)
		}
	}

	// Hold every existing target before any account or database is modified.
	if ctx, err = lockQueryPublicationClusterRestore(ctx, bh, currentExistsAccount, toDropAccount, dropedAccounts); err != nil {
		return err
	}

	// drop account
	for _, account := range toDropAccount {
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to drop account: %v, account id: %d", snapshotName, account.accountName, account.accountId))
		err = dropExistsAccount(ctx, ses, bh, snapshotName, account)
		if err != nil {
			return err
		}
		markMongoDBAccountForRetirement(retiredMongoDBAccountIDs, uint32(account.accountId))
	}

	// get restore accounts exists in snapshot
	// restore to each account
	for _, account := range toRestoreAccount {
		isRestoreToCluster = true
		isNeedToCleanToDatabase = true
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] cluster restore start to restore account: %v, account id: %d", snapshotName, account.accountName, account.accountId))
		// the account id may change
		var newAccountId uint32
		newAccountId, err = getAccountId(ctx, bh, account.accountName)
		if err != nil {
			return err
		}

		if err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, account, uint64(newAccountId), subDbToRestore, isRestoreToCluster, isNeedToCleanToDatabase, &deferredViews); err != nil {
			return err
		}
		catalogRestores = append(catalogRestores, catalogRestoreAccountPair{
			sourceAccount: uint32(account.accountId),
			targetAccount: newAccountId,
		})
		markMongoDBAccountForRetirement(retiredMongoDBAccountIDs, newAccountId)

		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] restore account: %v, account id: %d success", snapshotName, account.accountName, account.accountId))
	}

	// restore droped accounts

	for _, account := range dropedAccounts {
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] cluster restore start to restore droped account: %v, account id: %d", snapshotName, account.accountName, account.accountId))

		// create dropped account
		err = createDroppedAccount(ctx, ses, bh, snapshotName, account)
		if err != nil {
			return err
		}
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] create account %v  success", snapshotName, account.accountName))

		// restore to account
		// 1.0 get new create Account id
		var newAccountId uint32
		newAccountId, err = getAccountId(ctx, bh, account.accountName)
		if err != nil {
			return err
		}

		isRestoreToCluster = true
		isNeedToCleanToDatabase = false

		// 2.0 restore droped account to new account
		err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, account, uint64(newAccountId), subDbToRestore, isRestoreToCluster, isNeedToCleanToDatabase, &deferredViews)
		if err != nil {
			return err
		}
		catalogRestores = append(catalogRestores, catalogRestoreAccountPair{
			sourceAccount: uint32(account.accountId),
			targetAccount: newAccountId,
		})
	}

	// Publications and subscription databases form a cluster-wide dependency
	// phase: a subscription can only be created after its publication exists.
	// Identity-bearing catalogs must run after this phase so their source object
	// IDs can be rebound to every restored target object, including subscriptions.
	if err = restorePubsWithSnapshotName(ctx, ses.GetService(), bh, snapshotName, snapshotTs); err != nil {
		return err
	}
	for _, subDb := range subDbToRestore {
		if err = restoreToSubDb(ctx, ses.GetService(), bh, snapshotName, subDb); err != nil {
			return err
		}
	}
	for _, entry := range deferredViews {
		resolve := func(database string) (*plan.SubscriptionMeta, error) {
			if !entry.pendingSubscriptions[database] {
				return nil, nil
			}
			return resolveRestoredClusterViewSubscription(entry.ctx, ses, bh, entry.targetAccount, entry.accountName, database)
		}
		if err = restoreViewsFromTSWithResolver(entry.ctx, ses, bh, snapshotTs, entry.sourceAccount, entry.targetAccount, entry.views, entry.accountName, resolve); err != nil {
			return err
		}
	}
	for _, account := range catalogRestores {
		if err = restoreAccountPrivileges(
			ctx,
			bh,
			snapshotTs,
			account.sourceAccount,
			account.targetAccount,
		); err != nil {
			return err
		}
	}

	return nil
}

func restoreToAccountUsingCluster(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.RestoreSnapShot,
	sp snapshotRecord,
) (err error) {
	srcAccount := string(stmt.AccountName)
	snapshotName := string(stmt.SnapShotName)
	snapshotTs := sp.ts
	isNeedToCleanToDatabase := false
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore account using cluster snapshot: %v, restore timestamp: %d", snapshotName, srcAccount, snapshotTs))

	var toAccountId uint32
	isRestoreToCluster := false

	// get account id
	var ar *accountRecord
	ar, err = getAccountRecordByTs(ctx, ses, bh, snapshotName, snapshotTs, srcAccount)
	if err != nil {
		return err
	}

	destAccount := string(stmt.ToAccountName)
	if len(destAccount) > 0 {
		toAccountId, err = getAccountId(ctx, bh, destAccount)
		if err != nil {
			return err
		}
		isNeedToCleanToDatabase = true
	} else {
		isNeedToCleanToDatabase = true
		toAccountId, err = getAccountId(ctx, bh, srcAccount)
		if err != nil {
			// create account
			err = createDroppedAccount(ctx, ses, bh, snapshotName, *ar)
			if err != nil {
				return err
			}
			toAccountId, err = getAccountId(ctx, bh, srcAccount)
			if err != nil {
				return err
			}
			isNeedToCleanToDatabase = false
		}
	}

	return restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, *ar, uint64(toAccountId), nil, isRestoreToCluster, isNeedToCleanToDatabase, nil)
}

func createDroppedAccount(ctx context.Context, ses *Session, bh BackgroundExec, snapshotName string, account accountRecord) (err error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to re-create dropped account: %v, account id: %d", snapshotName, account.accountName, account.accountId))

	createAccountSql := makeCreateAccountSqlByAccountRecord(account)
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to create account: %v, create account sql: %s", snapshotName, account.accountName, createAccountSql))

	var ast []tree.Statement
	ast, err = mysql.Parse(ctx, createAccountSql, 1)
	if err != nil {
		return
	}

	ca := ast[0].(*tree.CreateAccount)
	stmt :=
		&createAccount{
			IfNotExists:  ca.IfNotExists,
			IdentTyp:     ca.AuthOption.IdentifiedType.Typ,
			StatusOption: ca.StatusOption,
			Comment:      ca.Comment,
		}
	b := strParamBinder{
		ctx:    ctx,
		params: ses.proc.GetPrepareParams(),
	}
	stmt.Name = b.bind(ca.Name)
	stmt.AdminName = b.bind(ca.AuthOption.AdminName)
	stmt.IdentStr = b.bindIdentStr(&ca.AuthOption.IdentifiedType)
	if b.err != nil {
		return b.err
	}

	bh.SetRestore(false)
	defer func() {
		bh.SetRestore(true)
	}()
	err = initGeneralTenant(ctx, bh, ses, stmt, true)
	if err != nil {
		return
	}
	return
}

func dropExistsAccount(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	account accountRecord,
) (err error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to drop exists account: %v, account id: %d", snapshotName, account.accountName, account.accountId))

	dropAccountSql := makeDropAccountSqlByAccountRecord(account)
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to drop account: %v, drop account sql: %s", snapshotName, account.accountName, dropAccountSql))

	var ast []tree.Statement
	ast, err = mysql.Parse(ctx, dropAccountSql, 1)
	if err != nil {
		return
	}

	da := ast[0].(*tree.DropAccount)
	drop := &dropAccount{
		IfExists: da.IfExists,
	}

	b := strParamBinder{
		ctx:    ctx,
		params: ses.proc.GetPrepareParams(),
	}
	drop.Name = b.bind(da.Name)
	if b.err != nil {
		return b.err
	}

	// Pass inTransaction=true since we're already in doRestoreSnapshot's transaction
	err = doDropAccount(ctx, bh, ses, drop, true)
	if err != nil {
		return
	}
	return
}

type clusterDeferredRestoreViews struct {
	ctx                  context.Context
	sourceAccount        uint32
	targetAccount        uint32
	accountName          string
	views                map[string]*tableInfo
	pendingSubscriptions map[string]bool
}

// The dependency planner belongs to the outer session, so it cannot see the
// alias rebuilt in the still-open restore transaction. Resolve only an actual
// alias encountered by a deferred view, using the restore executor and the
// recipient's identity, then reuse the existing restore-view ACL recheck.
func resolveRestoredClusterViewSubscription(
	ctx context.Context, ses FeSession, bh BackgroundExec, account uint32, recipientName, database string,
) (*plan.SubscriptionMeta, error) {
	state := queryPublicationRestoreState(ctx)
	if state == nil {
		return nil, moerr.NewInternalError(ctx, "missing cluster subscription restore state")
	}
	key := queryPublicationRestoreSource{account: account, db: database}
	if alias, found := state.subscriptionAliases[key]; found {
		if alias.meta == nil {
			return nil, errRestoreViewSkippedAlias
		}
		return alias.meta, nil
	}
	targetCtx := defines.AttachAccountId(ctx, account)
	subs, err := getSubInfosFromSub(targetCtx, bh, database)
	if err != nil {
		return nil, err
	}
	if len(subs) != 1 {
		return nil, moerr.NewInternalErrorf(ctx, "cannot resolve restored subscription %s", database)
	}
	sub := subs[0]
	if sub.SubAccountId != int32(account) || sub.SubName != database || sub.Status != pubsub.SubStatusNormal {
		return nil, moerr.NewInternalErrorf(ctx, "invalid restored subscription identity for %s", database)
	}
	recipient := queryPublicationRestoreViewSession{
		FeSession: ses,
		recipient: &TenantInfo{Tenant: recipientName, TenantID: account},
	}
	meta, err := queryPublicationSubscriptionAtStatement(targetCtx, recipient, sub, bh, bh, nil, false)
	if err != nil {
		return nil, err
	}
	// QUERY aliases have their own confirmed grant mapping. Never
	// manufacture one from a TABLE subscription or mismatched identity.
	if meta == nil || meta.GetQueryDefinition() != "" || meta.SubName != database ||
		meta.AccountId != sub.PubAccountId || meta.AccountName != sub.PubAccountName ||
		meta.Name != sub.PubName || meta.DbName != sub.PubDbName || meta.Tables != sub.PubTables {
		return nil, moerr.NewInternalErrorf(ctx, "invalid restored TABLE subscription mapping for %s", database)
	}
	state.rememberSubscriptionAlias(account, database, queryPublicationRestoreAlias{
		meta: meta, recipient: recipientName,
	})
	return meta, nil
}

func restoreAccountUsingClusterSnapshotToNew(ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	account accountRecord,
	toAccountId uint64,
	subDbToRestore map[string]*subDbRestoreRecord,
	isRestoreCluster bool,
	isNeedToCleanToDatabase bool,
	deferredViews *[]clusterDeferredRestoreViews,
) (err error) {

	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore dropped account: %v, account id: %d to new account id: %d, restore timestamp: %d", snapshotName, account.accountName, account.accountId, toAccountId, snapshotTs))
	fromAccount := account.accountId
	if !isRestoreCluster && (isNeedToCleanToDatabase || fromAccount == toAccountId) {
		if ctx, err = prepareAccountPublicationRestore(ctx, bh, uint32(fromAccount), uint32(toAccountId), snapshotTs); err != nil {
			return err
		}
	}
	ownershipCtx, err := prepareRestoreOwnership(ctx, bh, snapshotTs, uint32(fromAccount), uint32(toAccountId), "", "")
	if err != nil {
		return err
	}
	ctx = ownershipCtx

	// drop foreign key related tables first
	if isNeedToCleanToDatabase {
		if err = deleteCurFkTables(ctx, ses.GetService(), bh, "", "", uint32(toAccountId)); err != nil {
			return
		}
	}

	// get topo sorted tables with foreign key
	var sortedFkTbls []string
	var fkTableMap map[string]*tableInfo
	sourceTableInfos, err := collectRestoreSourceTableInfos(
		"",
		"",
		func() ([]string, error) {
			return showDatabasesFromTS(ctx, ses.GetService(), bh, snapshotTs, uint32(fromAccount), uint32(toAccountId))
		},
		func(sourceDBName string, sourceTblName string) ([]*tableInfo, error) {
			return getTableInfosFromTS(
				ctx,
				ses.GetService(),
				bh,
				sourceDBName,
				sourceTblName,
				snapshotTs,
				uint32(fromAccount),
				uint32(toAccountId),
			)
		},
	)
	if err != nil {
		return err
	}
	sortedFkTbls, err = fkTablesTopoSortWithTS(
		ctx,
		bh,
		"",
		"",
		snapshotTs,
		uint32(fromAccount),
		uint32(toAccountId),
		sourceTableInfos,
	)
	if err != nil {
		return err
	}
	// get foreign key table infos
	fkTableMap, err = getTableInfoMapFromTS(ctx, ses.GetService(), bh, "", "", sortedFkTbls, snapshotTs, uint32(fromAccount), uint32(toAccountId))
	if err != nil {
		return err
	}

	// collect views and tables during table restoration
	viewMap := make(map[string]*tableInfo)

	// restore to account
	if err = restoreToAccountFromTS(
		ctx,
		ses.GetService(),
		bh,
		snapshotTs,
		uint32(fromAccount),
		uint32(toAccountId),
		fkTableMap,
		viewMap,
		isRestoreCluster,
		subDbToRestore); err != nil {
		return err
	}

	if len(fkTableMap) > 0 {
		if err = restoreTablesWithFkFromTS(ctx,
			ses.GetService(),
			bh,
			snapshotTs,
			uint32(fromAccount),
			uint32(toAccountId),
			sortedFkTbls,
			fkTableMap); err != nil {
			return err
		}
	}

	if !isRestoreCluster {
		if err = replayScopedQueryPublications(ctx, bh, uint32(toAccountId)); err != nil {
			return err
		}
	}

	if len(viewMap) > 0 && isRestoreCluster && deferredViews != nil && fromAccount == toAccountId {
		pending := make(map[string]bool)
		for _, sub := range subDbToRestore {
			if sub.targetAccount == uint32(toAccountId) {
				pending[sub.dbName] = true
			}
		}
		if len(pending) != 0 {
			snapshot := &plan.Snapshot{
				TS:     &timestamp.Timestamp{PhysicalTime: snapshotTs},
				Tenant: &plan.SnapshotTenant{TenantName: account.accountName, TenantID: uint32(fromAccount)},
			}
			order, deferred, sortErr := sortRestoreViewDependenciesWithPendingSubscriptions(defines.AttachAccountId(ctx, uint32(toAccountId)), ses, snapshot, viewMap, pending, nil)
			if sortErr != nil {
				return sortErr
			}
			deferredMap := make(map[string]*tableInfo)
			for key := range deferred {
				if view, ok := viewMap[key]; ok {
					deferredMap[key] = view
					delete(viewMap, key)
				}
			}
			if err = restoreViewsInOrderFromTS(ctx, ses, bh, snapshotTs, uint32(fromAccount), uint32(toAccountId), viewMap, order); err != nil {
				return err
			}
			if len(deferredMap) != 0 {
				*deferredViews = append(*deferredViews, clusterDeferredRestoreViews{ctx: ctx, sourceAccount: uint32(fromAccount), targetAccount: uint32(toAccountId), accountName: account.accountName, views: deferredMap, pendingSubscriptions: pending})
			}
			viewMap = nil // ordinary views already replayed
		}
	}
	if len(viewMap) > 0 {
		if err = restoreViewsFromTS(
			ctx,
			ses,
			bh,
			snapshotTs,
			uint32(fromAccount),
			uint32(toAccountId),
			viewMap,
			account.accountName); err != nil {
			return err
		}
	}

	if !isRestoreCluster {
		if err = replayAccountPublications(ctx, ses.GetService(), bh); err != nil {
			return err
		}
		if err = restoreAccountPrivileges(
			ctx,
			bh,
			snapshotTs,
			uint32(fromAccount),
			uint32(toAccountId),
		); err != nil {
			return err
		}
	}

	// checks if the given context has been canceled.
	if err = CancelCheck(ctx); err != nil {
		return err
	}
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] success restore account: %v, account id: %d to new account id: %d", snapshotName, account.accountName, account.accountId, toAccountId))
	return
}

func getRestoreAcurrentExistsAccount(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
) (accounts []accountRecord, err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to get restore to drop accounts", snapshotName))
	var erArray []ExecResult

	sql := getCurrentExistsAccountsFmt
	getLogger(sid).Debug(fmt.Sprintf("[%s] get restore to drop accounts sql: %s", snapshotName, sql))
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			var account accountRecord
			if account.accountId, err = erArray[0].GetUint64(ctx, i, 0); err != nil {
				return nil, err
			}
			if account.accountName, err = erArray[0].GetString(ctx, i, 1); err != nil {
				return nil, err
			}
			accounts = append(accounts, account)
			getLogger(sid).Debug(fmt.Sprintf("[%s] get account: %v, account id: %d", snapshotName, account.accountName, account.accountId))
		}
	}
	return
}

func makeCreateAccountSqlByAccountRecord(record accountRecord) string {
	baseSQL := fmt.Sprintf(
		"create account IF NOT EXISTS %s ADMIN_NAME '%s' IDENTIFIED BY '%s'",
		record.accountName,
		record.adminName,
		record.pwd,
	)

	if record.comments != "" {
		baseSQL += fmt.Sprintf(" comment '%s'", record.comments)
	}

	baseSQL += ";"

	return baseSQL
}

func makeDropAccountSqlByAccountRecord(record accountRecord) string {
	baseSQL := fmt.Sprintf(
		"drop account IF EXISTS %s;",
		record.accountName,
	)

	return baseSQL
}

func getPastExistsAccounts(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
) (accounts []accountRecord, err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to get past exists accounts", snapshotName))
	var erArray []ExecResult

	sql := fmt.Sprintf(getPastAccountsFmt, snapshotTs)
	getLogger(sid).Debug(fmt.Sprintf("[%s] get restore past exists accounts sql: %s", snapshotName, sql))

	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return nil, err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			var account accountRecord
			account.accountId, err = erArray[0].GetUint64(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			account.accountName, err = erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return nil, err
			}
			account.adminName, err = erArray[0].GetString(ctx, i, 2)
			if err != nil {
				return nil, err
			}

			account.comments, err = erArray[0].GetString(ctx, i, 3)
			if err != nil {
				return nil, err
			}

			account.pwd = "111"

			accounts = append(accounts, account)
		}
	}
	return
}

func getSnapshotPlanWithSharedBh(ctx context.Context, bh BackgroundExec, fromAccountId uint32, snapshotName string) (snapshot *pbplan.Snapshot, err error) {
	var record *snapshotRecord
	if record, err = getSnapshotByName(ctx, bh, snapshotName); err != nil {
		return
	}

	if record == nil {
		err = moerr.NewInternalErrorf(ctx, "snapshot %s does not exist", snapshotName)
		return
	}

	return &pbplan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: record.ts},
		Tenant: &pbplan.SnapshotTenant{
			TenantName: record.accountName,
			TenantID:   fromAccountId,
		},
	}, nil
}

// dropDb delete related pubs before drops the database
func dropDb(ctx context.Context, bh BackgroundExec, dbName string) (err error) {
	// drop pub first
	pubInfos, err := getPubInfosByDbname(ctx, bh, dbName)
	if err != nil {
		return err
	}
	for _, pubInfo := range pubInfos {
		if err = dropPublication(ctx, bh, true, pubInfo.PubAccountName, pubInfo.PubName); err != nil {
			return
		}
	}

	// drop db
	return bh.Exec(ctx, dropDatabaseIfExistsSQL(dbName))
}

// checkTableIsMaster check if the table is master table
func checkTableIsMaster(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	tblName string) (bool, error) {
	sql := fmt.Sprintf(checkTableIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(tblName))
	getLogger(sid).Debug(fmt.Sprintf("[%s] check table is master or not sql: %s", snapshotName, sql))

	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return false, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

// Validate live dependencies before deleting foreign-key tables or replacing the database.
func validateRestoreDatabaseTarget(ctx context.Context, sid string, bh BackgroundExec, restoreName, dbName string, accountID uint32) error {
	ctx = defines.AttachAccountId(ctx, accountID)
	referenced, err := checkDatabaseIsMaster(ctx, sid, bh, restoreName, dbName)
	if err != nil {
		return err
	}
	if referenced {
		return newRestoreDatabaseForeignKeyError(ctx, dbName)
	}
	return nil
}

func validateRestoreTableTarget(ctx context.Context, sid string, bh BackgroundExec, restoreName, dbName, tblName string, accountID uint32) error {
	toCtx := defines.AttachAccountId(ctx, accountID)
	referenced, err := checkTableIsMaster(toCtx, sid, bh, restoreName, dbName, tblName)
	if err != nil {
		return err
	}
	if referenced {
		return newRestoreTableForeignKeyError(ctx, dbName, tblName)
	}
	return nil
}

func newRestoreDatabaseForeignKeyError(ctx context.Context, dbName string) error {
	return moerr.NewNotSupportedf(ctx, "can not restore database '%s' referenced by a foreign key constraint from another database", dbName)
}

// checkDatabaseIsMaster check if the database is master database
func checkDatabaseIsMaster(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string) (bool, error) {
	sql := fmt.Sprintf(checkDatabaseIsMasterFormat, quoteSQLStringLiteral(dbName), quoteSQLStringLiteral(dbName))
	getLogger(sid).Debug(fmt.Sprintf("[%s] check database is master or not sql: %s", snapshotName, sql))

	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return false, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

// only used in restore cluster
func restorePubsWithSnapshotName(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	restoreTs int64,
) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restorePub, restore timestamp %d", snapshotName, restoreTs))

	var pubInfos []*pubsub.PubInfo
	if pubInfos, err = getAllPubInfosBySnapshotName(ctx, bh, snapshotName, restoreTs); err != nil {
		return
	}

	return createPubs(ctx, sid, bh, snapshotName, pubInfos)
}

// createPub create pub after the database is created
func createPubs(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	pubInfos []*pubsub.PubInfo,
) (err error) {
	if len(pubInfos) == 0 {
		return nil
	}
	_, targetAccounts, err := getAccounts(ctx, bh, false)
	if err != nil {
		return err
	}

	for _, pubInfo := range pubInfos {
		targetAccount := targetAccounts[pubInfo.PubAccountName]
		if targetAccount == nil || targetAccount.Id < 0 {
			return moerr.NewInternalErrorf(ctx, "cannot restore publication %s: target account %s does not exist",
				pubInfo.PubName, pubInfo.PubAccountName)
		}
		// Account IDs change on recreation. User and role IDs are retained by
		// this branch's account catalog clone, unlike the account identity.
		toCtx := defines.AttachAccount(ctx, uint32(targetAccount.Id), pubInfo.Creator, pubInfo.Owner)
		var ts int64
		state := queryPublicationRestoreState(ctx)
		if state != nil {
			ts = state.ts
		}
		if err = createPublicationFromRestoreInfo(toCtx, bh, pubInfo, ts); err != nil {
			return err
		}
		if state != nil && pubInfo.IsQuery() {
			if state.replayedPublishers == nil {
				state.replayedPublishers = make(map[queryPublicationRestoreSource]uint32)
			}
			state.replayedPublishers[queryPublicationRestoreSource{account: pubInfo.PubAccountId, table: pubInfo.PubName}] = uint32(targetAccount.Id)
		}
	}
	return
}

// canReplaySubscription uses the historical alias to locate the publication,
// then checks the current grant to the recipient that will run CREATE DATABASE.
func canReplaySubscription(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	restoreName string,
	subName string,
	restoreTS int64,
	sourceAccount uint32,
) (bool, error) {
	sourceCtx := defines.AttachAccountId(ctx, sourceAccount)
	subInfos, err := getSubInfosFromSubWithSnapshot(sourceCtx, sid, bh, restoreName, subName, restoreTS)
	if err != nil {
		return false, err
	}
	if len(subInfos) == 0 {
		return false, moerr.NewInternalErrorf(ctx, "there is no subscription for database %s", subName)
	}
	sub := subInfos[0]
	pub, err := readPublicationForSubscriptionRestore(ctx, bh, sub.PubAccountName, sub.PubName)
	if err != nil {
		return false, err
	}
	state := queryPublicationRestoreState(ctx)
	historicalPublisher := uint32(sub.PubAccountId)
	samePublisher := pub != nil && pub.PubAccountId == historicalPublisher
	if state != nil && pub != nil && !samePublisher {
		remapped, ok := state.replayedPublishers[queryPublicationRestoreSource{account: historicalPublisher, table: sub.PubName}]
		samePublisher = ok && remapped == pub.PubAccountId
	}
	if samePublisher && pub.InvalidScope {
		return true, nil
	}
	if pub == nil || !samePublisher || !pub.IsQuery() {
		if state != nil && sub.PubTables == "" {
			historicalQuery, err := isHistoricalQuerySubscription(ctx, bh, sub, restoreTS)
			if err != nil {
				return false, err
			}
			if historicalQuery {
				target, err := defines.GetAccountId(ctx)
				if err != nil {
					return false, err
				}
				state.rememberSubscriptionAlias(target, subName, queryPublicationRestoreAlias{})
				return false, nil
			}
		}
		// Preserve physical publication replay. An unverified identity may
		// never substitute a current QUERY publication for a historical alias.
		return pub != nil && !pub.IsQuery(), nil
	}
	targetAccount, err := defines.GetAccountId(ctx)
	if err != nil {
		return false, err
	}
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	query := fmt.Sprintf("select account_name from mo_catalog.mo_account where account_id = %d", targetAccount)
	recipients, err := getStringColsList(system, bh, query, 0)
	if err != nil {
		return false, err
	}
	if len(recipients) != 1 {
		return false, moerr.NewInternalErrorf(ctx, "cannot resolve subscription restore target account %d", targetAccount)
	}
	replayable := false
	if pub.InSubAccounts(recipients[0][0]) {
		// Take the same name lock as CREATE even if this database is absent.
		// Both paths acquire the database name before the subscription row.
		if err := lockRestoreSubscriptionDatabase(ctx, bh, subName); err != nil {
			return false, err
		}
		// ALTER/DROP modify this same row. Hold its exact key before normal
		// CREATE checks the grant and claims the empty subscription slot.
		query := fmt.Sprintf("select pub_name from mo_catalog.mo_subs where pub_account_name = %s and pub_name = %s and sub_account_id = %d and pub_account_id = %d and status = %d for update",
			sqlquote.String(sub.PubAccountName), sqlquote.String(sub.PubName), targetAccount, pub.PubAccountId, pubsub.SubStatusNormal)
		grant, err := getStringColsList(defines.WithExactCatalogRows(system), bh, query, 0)
		if err != nil {
			return false, err
		}
		if len(grant) > 1 {
			return false, moerr.NewInternalErrorf(ctx, "ambiguous subscription restore grant for %s.%s", sub.PubAccountName, sub.PubName)
		}
		replayable = len(grant) == 1
	}
	if state := queryPublicationRestoreState(ctx); state != nil {
		var alias queryPublicationRestoreAlias
		if replayable {
			// The outer dependency planner cannot see an alias rebuilt in the
			// open restore transaction. Only its schema-only pass uses these columns.
			alias.meta = &plan.SubscriptionMeta{
				SubName: subName, Name: pub.PubName, AccountId: int32(pub.PubAccountId), AccountName: pub.PubAccountName,
				DbName: pub.DbName, QueryDefinition: pub.QueryDefinition,
			}
			alias.recipient = recipients[0][0]
		}
		state.rememberSubscriptionAlias(targetAccount, subName, alias)
	}
	return replayable, nil
}

func isHistoricalQuerySubscription(ctx context.Context, bh BackgroundExec, sub *pubsub.SubInfo, ts int64) (bool, error) {
	hasCatalog, err := hasTableQueryPublicationCatalog(ctx, bh, ts)
	if err != nil || !hasCatalog {
		return false, err
	}
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf("select pub_name from mo_catalog.mo_pubs {MO_TS = %d} where account_id = %d and pub_name = %s and scope_kind = %d",
		ts, sub.PubAccountId, sqlquote.String(sub.PubName), pubsub.PublicationScopeQuery)
	rows, err := getStringColsList(system, bh, sql, 0)
	if err != nil {
		return false, err
	}
	return len(rows) == 1, nil
}

func lockRestoreSubscriptionDatabase(ctx context.Context, bh BackgroundExec, database string) error {
	locker, ok := bh.(catalogLockBackgroundExec)
	if !ok {
		return moerr.NewInternalError(ctx, "subscription restore requires a native background executor")
	}
	return locker.execWithProcessHook(ctx, "select 1", func(ctx context.Context, proc *process.Process) error {
		if proc == nil || proc.GetSessionInfo() == nil {
			return moerr.NewInternalError(ctx, "subscription restore background process is unavailable")
		}
		return compile.LockSubscriptionDatabaseName(proc.GetSessionInfo().StorageEngine, proc, database)
	})
}

func getSubInfosFromSubWithSnapshot(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	subName string,
	timestampTs int64,
) (subInfo []*pubsub.SubInfo, err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to get sub info from sub with snapshot", snapshotName))
	subAccountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	var getSubSqlString string
	if timestampTs > 0 {
		getSubSqlString = fmt.Sprintf(fmt.Sprintf(getSubsSqlFmt, "{MO_TS = %d}"), timestampTs)
	} else {
		getSubSqlString = fmt.Sprintf(getSubsSqlFmt, "")
	}

	sql := getSubSqlString + fmt.Sprintf(" and sub_account_id = %d", subAccountId)
	if len(subName) > 0 {
		sql += fmt.Sprintf(" and sub_name = '%s'", subName)
	}

	getLogger(sid).Debug(fmt.Sprintf("[%s] get sub info from sub with snapshot sql: %s", snapshotName, sql))
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return extractSubInfosFromExecResult(ctx, erArray)
}

func readPublicationForSubscriptionRestore(
	ctx context.Context,
	bh BackgroundExec,
	pubAccountName, pubName string,
) (*pubsub.PubInfo, error) {
	system := defines.AttachAccountId(ctx, catalog.System_Account)
	sql, err := getSqlForAccountIdAndStatus(system, pubAccountName, true)
	if err != nil {
		return nil, err
	}
	rows, err := executeSQLInBackgroundSession(system, bh, sql)
	if err != nil || !execResultArrayHasData(rows) {
		return nil, err
	}
	account, err := rows[0].GetInt64(system, 0, 0)
	if err != nil {
		return nil, err
	}
	return getPubInfo(defines.AttachAccountId(ctx, uint32(account)), bh, pubName)
}

func checkDbWhetherSub(ctx context.Context, createDbsql string) (bool, error) {
	var (
		err error
		ast []tree.Statement
	)
	ast, err = mysql.Parse(ctx, createDbsql, 1)
	if err != nil {
		return false, err
	}

	if createDb, ok := ast[0].(*tree.CreateDatabase); ok {
		if createDb.SubscriptionOption != nil {
			return true, nil
		}
	}
	return false, nil
}

func getAccountRecordByTs(ctx context.Context, ses *Session, bh BackgroundExec, snapshotName string, ts int64, accountName string) (*accountRecord, error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to get account %s record by ts", snapshotName, accountName))
	sql := fmt.Sprintf("select account_id, account_name, admin_name, comments from mo_catalog.mo_account {MO_TS = %d } where account_name = '%s';", ts, accountName)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return &accountRecord{}, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return &accountRecord{}, err
	}

	if execResultArrayHasData(erArray) {
		var account accountRecord
		if account.accountId, err = erArray[0].GetUint64(ctx, 0, 0); err != nil {
			return &accountRecord{}, err
		}
		if account.accountName, err = erArray[0].GetString(ctx, 0, 1); err != nil {
			return &accountRecord{}, err
		}
		if account.adminName, err = erArray[0].GetString(ctx, 0, 2); err != nil {
			return &accountRecord{}, err
		}
		if account.comments, err = erArray[0].GetString(ctx, 0, 3); err != nil {
			return &accountRecord{}, err
		}
		account.pwd = "111"
		return &account, nil
	}

	return &accountRecord{}, moerr.NewInternalErrorf(ctx, "no such account, snapshot name: %v, ts: %v", snapshotName, ts)
}

func getAccountFromPublication(ctx context.Context, bh BackgroundExec, pubAccountName string, pubName string, currentAccount string) (accountID uint64, accountName string, err error) {
	// Query mo_pubs to get publication info and verify permission
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	queryPubSQL := fmt.Sprintf(`SELECT account_id, account_name, pub_name, database_name, database_id, table_list, account_list 
			FROM mo_catalog.mo_pubs 
			WHERE account_name = '%s' AND pub_name = '%s'`, strings.ReplaceAll(pubAccountName, "'", "''"), strings.ReplaceAll(pubName, "'", "''"))

	if scope, definition := publicationCatalogColumns(ctx, bh, 0); scope != "" {
		queryPubSQL = strings.Replace(queryPubSQL, "table_list, account_list", "table_list, account_list, "+scope+", "+definition, 1)
	}

	bh.ClearExecResultSet()
	err = bh.Exec(systemCtx, queryPubSQL)
	if err != nil {
		return 0, "", moerr.NewInternalErrorf(ctx, "failed to query publication info: %v", err)
	}

	erArray, err := getResultSet(systemCtx, bh)
	if err != nil {
		return 0, "", err
	}

	if !execResultArrayHasData(erArray) {
		return 0, "", moerr.NewInternalErrorf(ctx, "publication %s.%s does not exist", pubAccountName, pubName)
	}

	if err := rejectPhysicalQueryPublication(ctx, erArray[0], 7); err != nil {
		return 0, "", err
	}

	// Get publication info
	var accountList string
	for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
		accountID, err = erArray[0].GetUint64(ctx, i, 0)
		if err != nil {
			return 0, "", err
		}
		accountName, err = erArray[0].GetString(ctx, i, 1)
		if err != nil {
			return 0, "", err
		}
		accountList, err = erArray[0].GetString(ctx, i, 6)
		if err != nil {
			return 0, "", err
		}
	}

	// Check if current account has permission to access this publication
	pubInfo := &pubsub.PubInfo{
		SubAccountsStr: accountList,
	}
	if !pubInfo.InSubAccounts(currentAccount) {
		return 0, "", moerr.NewInternalErrorf(ctx, "account %s does not have permission to access publication %s.%s", currentAccount, pubAccountName, pubName)
	}

	return
}

// handleGetSnapshotTs handles the internal command getsnapshotts
// It checks permission via publication and returns snapshot ts
func handleGetSnapshotTs(ses FeSession, execCtx *ExecCtx, ic *InternalCmdGetSnapshotTs) error {
	ctx := execCtx.reqCtx
	if err := ensurePublicationInternalCmdAccess(ctx, ses, "get_snapshot_ts"); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Get current account name
	currentAccount := ses.GetTenantInfo().GetTenant()

	// Step 1: Check permission via publication and get authorized account
	accountID, _, err := GetAccountIDFromPublication(ctx, bh, ic.accountName, ic.publicationName, currentAccount)
	if err != nil {
		return err
	}

	// Step 2: Get snapshot ts using authorized account context
	snapshotCtx := defines.AttachAccountId(ctx, uint32(accountID))
	snapshotTs, err := GetSnapshotTsByName(snapshotCtx, bh, ic.snapshotName)
	if err != nil {
		return err
	}

	// Step 3: Build result set
	col := new(MysqlColumn)
	col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	col.SetName("snapshotts")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(col)

	row := make([]interface{}, 1)
	row[0] = snapshotTs
	mrs.AddRow(row)

	return nil
}

// handleGetDatabases handles the internal command getdatabases
// It checks permission via publication and returns database names covered by the snapshot
func handleGetDatabases(ses FeSession, execCtx *ExecCtx, ic *InternalCmdGetDatabases) error {
	ctx := execCtx.reqCtx
	if err := ensurePublicationInternalCmdAccess(ctx, ses, "get_databases"); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Get current account name
	currentAccount := ses.GetTenantInfo().GetTenant()

	// Step 1: Check permission via publication and get authorized account
	accountID, _, err := GetAccountIDFromPublication(ctx, bh, ic.accountName, ic.publicationName, currentAccount)
	if err != nil {
		return err
	}

	// Step 2: Get snapshot ts using authorized account context - if snapshot name is empty or "-", use current timestamp (0)
	snapshotCtx := defines.AttachAccountId(ctx, uint32(accountID))
	var snapshotTs int64
	if ic.snapshotName == "" || ic.snapshotName == "-" {
		// Use 0 to indicate current timestamp
		snapshotTs = 0
	} else {
		snapshotTs, err = GetSnapshotTsByName(snapshotCtx, bh, ic.snapshotName)
		if err != nil {
			return err
		}
	}

	// Step 3: Build result set based on level, dbName, tableName
	col := new(MysqlColumn)
	col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col.SetName("datname")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(col)

	// For database or table level, directly use the provided dbName
	// Note: "-" is used as placeholder for empty dbName in internal command
	if ic.level == "database" || ic.level == "table" {
		dbNameValue := ic.dbName
		if dbNameValue == "-" {
			dbNameValue = ""
		}
		row := make([]interface{}, 1)
		row[0] = dbNameValue
		mrs.AddRow(row)
		return nil
	}

	// For account level, query mo_database using the snapshot timestamp
	var dbSql string
	if snapshotTs == 0 {
		// Use current timestamp - no MO_TS hint
		dbSql = fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database WHERE account_id = %d", accountID)
	} else {
		dbSql = fmt.Sprintf("SELECT datname FROM mo_catalog.mo_database{MO_TS = %d} WHERE account_id = %d", snapshotTs, accountID)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(snapshotCtx, dbSql); err != nil {
		return moerr.NewInternalErrorf(ctx, "failed to query databases: %v", err)
	}

	erArray, err := getResultSet(snapshotCtx, bh)
	if err != nil {
		return err
	}

	// Add each database name as a row, skipping system databases
	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			dbName, err := erArray[0].GetString(ctx, i, 0)
			if err != nil {
				return err
			}
			// Skip system databases
			if slices.Contains(catalog.SystemDatabases, strings.ToLower(dbName)) {
				continue
			}
			row := make([]interface{}, 1)
			row[0] = dbName
			mrs.AddRow(row)
		}
	}

	return nil
}

// handleGetMoIndexes handles the internal command getmoindexes
// It checks permission via publication and returns mo_indexes records at the snapshot timestamp
func handleGetMoIndexes(ses FeSession, execCtx *ExecCtx, ic *InternalCmdGetMoIndexes) error {
	ctx := execCtx.reqCtx
	if err := ensurePublicationInternalCmdAccess(ctx, ses, "get_mo_indexes"); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Get current account name
	currentAccount := ses.GetTenantInfo().GetTenant()

	// Step 1: Check permission via publication and get authorized account
	accountID, _, err := GetAccountIDFromPublication(ctx, bh, ic.subscriptionAccountName, ic.publicationName, currentAccount)
	if err != nil {
		return err
	}

	// Step 2: Get snapshot ts using authorized account context - if snapshot name is empty or "-", use current timestamp (0)
	snapshotCtx := defines.AttachAccountId(ctx, uint32(accountID))
	var snapshotTs int64
	if ic.snapshotName == "" || ic.snapshotName == "-" {
		// Use 0 to indicate current timestamp
		snapshotTs = 0
	} else {
		snapshotTs, err = GetSnapshotTsByName(snapshotCtx, bh, ic.snapshotName)
		if err != nil {
			return err
		}
	}

	// Step 3: Query mo_indexes using the snapshot timestamp
	var indexSql string
	if snapshotTs == 0 {
		// Use current timestamp - no MO_TS hint
		indexSql = fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes WHERE table_id = %d", ic.tableId)
	} else {
		indexSql = fmt.Sprintf("SELECT table_id, name, algo_table_type, index_table_name FROM mo_catalog.mo_indexes{MO_TS = %d} WHERE table_id = %d", snapshotTs, ic.tableId)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(snapshotCtx, indexSql); err != nil {
		return moerr.NewInternalErrorf(ctx, "failed to query mo_indexes: %v", err)
	}

	erArray, err := getResultSet(snapshotCtx, bh)
	if err != nil {
		return err
	}

	// Step 4: Build result set
	colTableId := new(MysqlColumn)
	colTableId.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	colTableId.SetName("table_id")

	colName := new(MysqlColumn)
	colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	colName.SetName("name")

	colAlgoTableType := new(MysqlColumn)
	colAlgoTableType.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	colAlgoTableType.SetName("algo_table_type")

	colIndexTableName := new(MysqlColumn)
	colIndexTableName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	colIndexTableName.SetName("index_table_name")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(colTableId)
	mrs.AddColumn(colName)
	mrs.AddColumn(colAlgoTableType)
	mrs.AddColumn(colIndexTableName)

	// Add each index record as a row
	if execResultArrayHasData(erArray) {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			tableId, err := erArray[0].GetUint64(ctx, i, 0)
			if err != nil {
				return err
			}
			name, err := erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return err
			}
			algoTableType, err := erArray[0].GetString(ctx, i, 2)
			if err != nil {
				return err
			}
			indexTableName, err := erArray[0].GetString(ctx, i, 3)
			if err != nil {
				return err
			}
			row := make([]interface{}, 4)
			row[0] = tableId
			row[1] = name
			row[2] = algoTableType
			row[3] = indexTableName
			mrs.AddRow(row)
		}
	}

	return nil
}

// handleInternalGetDdl handles the internal command getddl
// It checks permission via publication and returns DDL records using the provided level, dbName, tableName
func handleInternalGetDdl(ses FeSession, execCtx *ExecCtx, ic *InternalCmdGetDdl) error {
	var err error
	ctx := execCtx.reqCtx
	if err = ensurePublicationInternalCmdAccess(ctx, ses, "get_ddl"); err != nil {
		return err
	}
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Get current account name
	currentAccount := ses.GetTenantInfo().GetTenant()

	// Step 1: Check permission via publication and get authorized account ID
	accountID, _, err := GetAccountIDFromPublication(ctx, bh, ic.subscriptionAccountName, ic.publicationName, currentAccount)
	if err != nil {
		return err
	}

	// Query mo_snapshots using the authorized account context
	snapshotCtx := defines.AttachAccountId(ctx, uint32(accountID))

	// Step 2: Get snapshot timestamp - if snapshot name is empty or "-", use current timestamp (0)
	var snapshotTs int64
	if ic.snapshotName == "" || ic.snapshotName == "-" {
		// Use 0 to indicate current timestamp
		snapshotTs = 0
	} else {
		snapshotTs, err = GetSnapshotTsByName(snapshotCtx, bh, ic.snapshotName)
		if err != nil {
			return err
		}
	}

	// Step 3: Get engine, mpool, and txn from session
	session := ses.(*Session)
	eng := session.GetTxnHandler().GetStorage()
	if eng == nil {
		return moerr.NewInternalError(ctx, "engine is nil")
	}
	mp := session.GetMemPool()
	if mp == nil {
		return moerr.NewInternalError(ctx, "mpool is nil")
	}

	txn := session.GetTxnHandler().GetTxn()
	if txn == nil && session.GetProc() != nil {
		txn = session.GetProc().GetTxnOperator()
	}
	if txn == nil {
		return moerr.NewInternalError(ctx, "transaction is required for internal getddl")
	}

	// Step 4: Compute DDL batch with snapshot timestamp using provided dbName and tableName
	// Note: "-" is used as placeholder for empty values in internal command
	dbNameValue := ic.dbName
	if dbNameValue == "-" {
		dbNameValue = ""
	}
	tableNameValue := ic.tableName
	if tableNameValue == "-" {
		tableNameValue = ""
	}
	resultBatch, err := ComputeDdlBatchWithSnapshot(snapshotCtx, dbNameValue, tableNameValue, eng, mp, txn, snapshotTs)
	if err != nil {
		return err
	}
	defer resultBatch.Clean(mp)

	// Step 5: Build MySQL result set
	mrs := ses.GetMysqlResultSet()
	BuildDdlMysqlResultSet(mrs)

	// Step 6: Fill result set from batch
	FillDdlMysqlResultSet(resultBatch, mrs)

	return nil
}
