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
	cryptorand "crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	icebergsql "github.com/matrixorigin/matrixone/pkg/sql/iceberg"
	sqlmongodb "github.com/matrixorigin/matrixone/pkg/sql/mongodb"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type tableType string

const view tableType = "VIEW"
const materializedView tableType = "MATERIALIZED VIEW"

const clusterTable tableType = "CLUSTER TABLE"

// restoreBeforeViewMetadataLifecycleFault pauses a whole-catalog restore after
// it has taken the feature-registry catalog identity and before the remaining
// lifecycle gates. It is inert unless a test explicitly installs the fault
// point and observes the metadata lock ordering at this boundary.
const restoreBeforeViewMetadataLifecycleFault = "restore-before-view-metadata-lifecycle"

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

	restoreTableDataByNameFmt = "create table %s clone %s {SNAPSHOT = %s}"

	getPastAccountsFmt = "select account_id, account_name, admin_name, comments from mo_catalog.mo_account {MO_TS = %d } ORDER BY account_id ASC;"

	getCurrentExistsAccountsFmt = "select account_id, account_name from mo_catalog.mo_account;"

	getSubsSqlFmt = "select sub_account_id, sub_account_name, sub_name, sub_time, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status from mo_catalog.mo_subs %s where 1=1"

	checkTableIsMasterFormat = "select db_name, table_name from mo_catalog.mo_foreign_keys where refer_db_name = %s and refer_table_name = %s"

	checkDatabaseIsMasterFormat = "select db_name from mo_catalog.mo_foreign_keys where refer_db_name = %s and db_name != %s"
)

var (
	skipDbs = []string{"mysql", "system", "system_metrics", "mo_task", "mo_debug", "information_schema", moCatalog}

	// systemCatalogRestorePolicies is the ownership boundary for mo_catalog
	// restore semantics. Most catalog tables are either rebuilt by normal DDL or
	// can be copied verbatim. Tables containing object IDs must opt into an
	// owner rebuild instead of relying on incidental physical-ID equality.
	systemCatalogRestorePolicies = map[string]systemCatalogRestorePolicy{
		// Database DDL recreates defaults with the target database ID.
		catalog.MODatabaseDefaults: systemCatalogRestoreSkip,
		"mo_database":              systemCatalogRestoreSkip,
		"mo_tables":                systemCatalogRestoreSkip,
		"mo_columns":               systemCatalogRestoreSkip,
		"mo_table_partitions":      systemCatalogRestoreSkip,
		"mo_foreign_keys":          systemCatalogRestoreSkip,
		"mo_indexes":               systemCatalogRestoreSkip,
		"mo_account":               systemCatalogRestoreSkip,

		catalog.MOVersionTable:       systemCatalogRestoreSkip,
		catalog.MOUpgradeTable:       systemCatalogRestoreSkip,
		catalog.MOUpgradeTenantTable: systemCatalogRestoreSkip,
		catalog.MOAutoIncrTable:      systemCatalogRestoreSkip,
		catalog.MO_VIEW_DEPENDENCIES: systemCatalogRestoreSkip,
		catalog.MO_VIEW_REFRESH:      systemCatalogRestoreSkip,

		"mo_user":                       systemCatalogRestoreCopy,
		"mo_role":                       systemCatalogRestoreCopy,
		"mo_user_grant":                 systemCatalogRestoreCopy,
		"mo_role_grant":                 systemCatalogRestoreRebuild,
		"mo_role_privs":                 systemCatalogRestoreRebuild,
		"mo_role_rule":                  systemCatalogRestoreCopy,
		"mo_user_defined_function":      systemCatalogRestoreCopy,
		"mo_function_revisions":         systemCatalogRestoreCopy,
		"mo_stored_procedure":           systemCatalogRestoreCopy,
		"mo_mysql_compatibility_mode":   systemCatalogRestoreSkip,
		"mo_stages":                     systemCatalogRestoreCopy,
		catalog.MO_PUBS:                 systemCatalogRestoreSkip,
		catalog.MO_SUBS:                 systemCatalogRestoreSkip,
		catalog.MOShards:                systemCatalogRestoreCopy,
		catalog.MOShardsMetadata:        systemCatalogRestoreCopy,
		catalog.MO_CDC_TASK:             systemCatalogRestoreCopy,
		catalog.MO_CDC_WATERMARK:        systemCatalogRestoreCopy,
		catalog.MO_CDC_SNAPSHOT:         systemCatalogRestoreCopy,
		catalog.MO_TABLE_STATS:          systemCatalogRestoreCopy,
		catalog.MO_ACCOUNT_LOCK:         systemCatalogRestoreCopy,
		catalog.MO_MERGE_SETTINGS:       systemCatalogRestoreCopy,
		catalog.MO_ISCP_LOG:             systemCatalogRestoreSkip,
		catalog.MO_INDEX_UPDATE:         systemCatalogRestoreCopy,
		catalog.MO_BRANCH_ORIGIN:        systemCatalogRestoreSkip,
		catalog.MO_BRANCH_METADATA:      systemCatalogRestoreSkip, // Shared lineage is preserved during account restore.
		catalog.MO_FEATURE_LIMIT:        systemCatalogRestoreCopy,
		catalog.MO_FEATURE_REGISTRY:     systemCatalogRestoreCopy,
		catalog.MO_CCPR_LOG:             systemCatalogRestoreSkip,
		catalog.MO_CCPR_TABLES:          systemCatalogRestoreSkip,
		catalog.MO_CCPR_DBS:             systemCatalogRestoreSkip,
		icebergsql.TableCatalogs:        systemCatalogRestoreCopy,
		icebergsql.TablePrincipalMap:    systemCatalogRestoreCopy,
		icebergsql.TableResidencyPolicy: systemCatalogRestoreCopy,
		icebergsql.TableTables:          systemCatalogRestoreCopy,
		icebergsql.TableRefs:            systemCatalogRestoreCopy,
		icebergsql.TablePublishJobs:     systemCatalogRestoreCopy,
		icebergsql.TableOrphanFiles:     systemCatalogRestoreCopy,
		icebergsql.TableMaintenanceJobs: systemCatalogRestoreCopy,
		catalog.HiveCatalogs:            systemCatalogRestoreCopy,
		sqlmongodb.TableConnections:     systemCatalogRestoreCopy,

		"mo_sessions":       systemCatalogRestoreSkip,
		"mo_configurations": systemCatalogRestoreSkip,
		"mo_locks":          systemCatalogRestoreSkip,
		"mo_variables":      systemCatalogRestoreSkip,
		"mo_transactions":   systemCatalogRestoreSkip,
		"mo_cache":          systemCatalogRestoreSkip,

		catalog.MO_SNAPSHOTS: systemCatalogRestoreSkip,
		catalog.MO_PITR:      systemCatalogRestoreSkip,

		catalog.MOPartitionMetadata: systemCatalogRestoreSkip,
		catalog.MOPartitionTables:   systemCatalogRestoreSkip,

		// MongoDB external tables are deliberately skipped by bulk restore.
		// Their table-ID keyed mappings must follow the same policy; cloning a
		// historical row without its external table creates an orphan that can
		// permanently block DROP MONGODB CONNECTION. Snapshot and PITR share this
		// system-table policy.
		sqlmongodb.TableMappings: systemCatalogRestoreSkip,
	}
)

func restoreTableDataByTsSQL(dbName, tableName string, snapshotTS int64) string {
	qualifiedName := qualifiedTableName(dbName, tableName)
	return fmt.Sprintf(restoreTableDataByTsFmt, qualifiedName, qualifiedName, snapshotTS)
}

func restoreTableDataByNameSQL(dbName, tableName, snapshotName string) string {
	qualifiedName := qualifiedTableName(dbName, tableName)
	return fmt.Sprintf(restoreTableDataByNameFmt,
		qualifiedName, qualifiedName, escapeSQLString(snapshotName))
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

func dropRestoreViewIfExistsSQL(tblInfo *tableInfo) string {
	if _, ok := materializedViewCreateSQL(tblInfo); ok {
		return "drop materialized view if exists " + quoteIdentifierForSQL(tblInfo.tblName)
	}
	return dropViewIfExistsSQL(tblInfo.tblName)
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
	viewDef                string
	createSql              string
	mvState                bool
	sourceAccount          uint32
	batchCloneIndexCatalog bool
	parallelClone          bool
	// unservable marks a view whose stored definition can never run -- the #27027 refusal,
	// raised while the dependency sort plans it. Such a view is still visited by the restore
	// loop so the object it would replace is DROPped; only the CREATE is skipped. Set by
	// sortedViewInfos and the PITR sort, read by restoreViews and restoreViewsWithPitr.
	unservable bool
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

// snapshotBackgroundTxnOperator is the production binding for the statement
// transaction's background operator; unit tests substitute it (the
// resolveBranchSubscriptionMeta precedent) so the create path runs against a
// mocked operator.
var snapshotBackgroundTxnOperator = backgroundExecTxnOperator

// resolvePublicationSnapshotDatabaseID reads the routed target database's
// persisted identity under the statement transaction (finding 5 keying stays
// in the caller); tests substitute it to drive the coverage database id.
var resolvePublicationSnapshotDatabaseID = func(ctx context.Context, ses *Session, bh BackgroundExec, databaseName string) (uint64, error) {
	db, err := ses.proc.GetSessionInfo().StorageEngine.Database(ctx, databaseName, snapshotBackgroundTxnOperator(bh))
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(db.GetDatabaseId(ctx), 10, 64)
}

func snapshotTableIdentifiers(ctx context.Context, object tree.ObjectInfo) (string, string, error) {
	if object.DatabaseName != "" && object.TableName != "" {
		return string(object.DatabaseName), string(object.TableName), nil
	}
	// Keep compatibility with statements constructed before the parser retained
	// the two components separately.
	objects := strings.Split(string(object.ObjName), ".")
	if len(objects) != 2 {
		return "", "", moerr.NewInternalErrorf(ctx, "invalid table name %s", object.ObjName)
	}
	return objects[0], objects[1], nil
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

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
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
	ownerAccountID := tenantInfo.GetTenantID()
	snapshotLevel = stmt.Object.SLevel.Level

	pubAccountName := string(stmt.Object.AccountName)
	pubName := string(stmt.Object.PubName)

	fromPublication := pubAccountName != "" && pubName != ""
	snapshotName = string(stmt.Name)
	checkAccessAndName := func() error {
		if err := doCheckCreateSnapshotPriv(ctx, currentAccount, stmt); err != nil {
			return err
		}
		var checkErr error
		snapshotExist, checkErr = checkSnapShotExistOrNot(ctx, bh, snapshotName)
		if checkErr != nil {
			return checkErr
		}
		if snapshotExist && !stmt.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "snapshot %s already exists", snapshotName)
		}
		return nil
	}
	// Install the quota/catalog frontier before the lifecycle write. Advancing
	// the transaction snapshot after that write can expose both workspace
	// versions of the feature-registry gate row to the quota query.
	localSnapshot := snapshotLevel == tree.SNAPSHOTLEVELDATABASE || snapshotLevel == tree.SNAPSHOTLEVELTABLE
	var pubBinding *snapshotPublicationBinding
	var aliasSubDb string
	var aliasSubDbID uint64
	if localSnapshot {
		if snapshotLevel == tree.SNAPSHOTLEVELDATABASE {
			databaseName = string(stmt.Object.ObjName)
		} else {
			databaseName, tableName, err = snapshotTableIdentifiers(ctx, stmt.Object)
			if err != nil {
				return err
			}
		}
		if !fromPublication && snapshotLevel == tree.SNAPSHOTLEVELTABLE {
			// Subscription alias form (design §4.1/§4.4): classify N.t. A
			// visible operand rewrites the statement to the explicit
			// publication form over the physical database D, and captures
			// the subscriber binding facts the admission revalidates after
			// the catalog frontier (finding 12). Local and out-of-publication
			// operands keep today's behavior and errors.
			operand, outOfScope, clsErr := classifySubscriptionOperand(
				ctx, ses, ses.GetTxnHandler().GetTxn(), bh, databaseName, tableName)
			if clsErr != nil {
				return clsErr
			}
			if outOfScope {
				return newBranchOperandOutsidePublicationScopeError(ctx, databaseName, tableName)
			}
			if !operand.local {
				aliasSubDb = databaseName
				aliasSubDbID, _, err = getDbIdAndTypeForAccount(ctx, bh, aliasSubDb, tenantInfo.GetTenantID())
				if err != nil {
					return err
				}
				pubAccountName = operand.pubAccount
				pubName = operand.pubName
				fromPublication = true
				databaseName = operand.physDb
			}
		}
	}
	// The alias classification above rewrites a visible subscription operand
	// into the explicit publication form, so both publication forms arrive
	// here with fromPublication set and skip the statement-account duplicate
	// check exactly like today's explicit form; the recorded artifact lives
	// under the physical owner (design §4.4 step 8).
	if !fromPublication {
		if err = checkAccessAndName(); err != nil || snapshotExist {
			return err
		}
	}
	if localSnapshot {
		if fromPublication {
			// The publisher identity is provisional until the P row is locked
			// and checked again after the applied catalog frontier.
			pubBinding, err = resolveSnapshotPublicationBinding(
				ctx, bh, tenantInfo.GetTenantID(), tenantInfo.GetTenant(), pubAccountName, pubName)
			if err != nil {
				return err
			}
			pubBinding.aliasDb = aliasSubDb
			pubBinding.aliasDbID = aliasSubDbID
			ownerAccountID = pubBinding.physID
			currentAccount = pubBinding.physName
			ctx = defines.AttachAccountId(ctx, ownerAccountID)
		}
		// Assign to the shared err: := would shadow the named return until
		// the end of this block, silently dropping an admission failure.
		var accountID uint32
		accountID, err = defines.GetAccountId(ctx)
		if err != nil {
			return err
		}
		publicationName := ""
		if pubAccountName != "" && pubName != "" {
			publicationName = pubName
		}
		databaseMode := lock.LockMode_Shared
		if snapshotLevel == tree.SNAPSHOTLEVELDATABASE {
			databaseMode = lock.LockMode_Exclusive
		}
		if fromPublication {
			// Split-identity admission (design §4.4 step 3): D/T/Q under the
			// physical source owner, P under the publication account; the
			// alias form prepends the subscriber database key (S, N).
			err = admitPublicationLifecycleRC(ctx, ses, bh,
				pubBinding.subscriberID, pubBinding.aliasDb,
				pubBinding.physID, pubBinding.row.accountID,
				databaseName, snapshotLevel.String(), databaseMode, pubName, tableName)
		} else {
			err = admitLocalLifecycleRC(ctx, ses, bh, accountID, databaseName,
				snapshotLevel.String(), databaseMode, publicationName, tableName)
		}
		if err == nil && !fromPublication {
			snapshotExist, err = checkSnapShotExistOrNot(ctx, bh, snapshotName)
			if err == nil && snapshotExist {
				if stmt.IfNotExists {
					return nil
				}
				return moerr.NewInternalErrorf(ctx, "snapshot %s already exists", snapshotName)
			}
		}
	} else if snapshotLevel != tree.SNAPSHOTLEVELCLUSTER {
		err = admitFeatureLimitedLineageOwnerMutation(ctx, ses, bh)
	} else {
		// Cluster snapshots have no quota state to refresh, but still serialize
		// timestamp choice and owner-row publication with COPY ALTER.
		err = lockDataBranchLineageOwnerLifecycle(ctx, bh)
	}
	if err != nil {
		return err
	}
	if fromPublication {
		if localSnapshot {
			if err = checkPublicationSubscriberGeneration(ctx, bh, tenantInfo.GetTenant(), tenantInfo.GetTenantID()); err != nil {
				return err
			}
			// Post-frontier revalidation (design §4.4 step 5): the locked
			// publication row and, for the alias form, the subscriber
			// binding are re-derived after the applied catalog frontier;
			// drift fails closed before any write.
			if err = revalidateSnapshotPublicationBinding(ctx, bh, pubBinding); err != nil {
				return err
			}
		} else {
			// Account/cluster scope keeps the existing broad publication gate.
			accountID, accountName, pubErr := lockAccountFromPublication(
				ctx, bh, pubAccountName, pubName, tenantInfo.GetTenant(), tenantInfo.GetTenantID(),
			)
			if pubErr != nil {
				return pubErr
			}
			currentAccount = accountName
			ownerAccountID = uint32(accountID)
			ctx = defines.AttachAccountId(ctx, ownerAccountID)
		}
		if err = checkAccessAndName(); err != nil || snapshotExist {
			return err
		}
	}
	if snapshotLevel == tree.SNAPSHOTLEVELACCOUNT {
		snapshotForAccount = string(stmt.Object.ObjName)
		if snapshotForAccount == "" {
			snapshotForAccount = currentAccount
		}
		if currentAccount == sysAccountName && snapshotForAccount != sysAccountName {
			lookupSQL, lookupErr := getSqlForCheckTenant(ctx, snapshotForAccount)
			if lookupErr != nil {
				return lookupErr
			}
			bh.ClearExecResultSet()
			if err = bh.Exec(ctx, lookupSQL); err != nil {
				return err
			}
			results, lookupErr := getResultSet(ctx, bh)
			if lookupErr != nil {
				return lookupErr
			}
			if !execResultArrayHasData(results) {
				return moerr.NewInternalErrorf(ctx, "account %s does not exist", snapshotForAccount)
			}
			accountID, lookupErr := results[0].GetUint64(ctx, 0, 0)
			if lookupErr != nil {
				return lookupErr
			}
			ownerAccountID = uint32(accountID)
		}
	}
	// Keep quota admission and snapshot publication in the same serialized
	// transaction. Otherwise concurrent creators can all observe the old count
	// before any of them publishes its mo_snapshots row.
	if snapshotLevel != tree.SNAPSHOTLEVELCLUSTER {
		ownerName := currentAccount
		if snapshotLevel == tree.SNAPSHOTLEVELACCOUNT {
			ownerName = snapshotForAccount
		}
		if err = checkSnapshotQuota(ctx, ses, bh, ownerName, ownerAccountID, 1, snapshotLevel.String()); err != nil {
			return err
		}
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
	snapshotTxnOp := ses.proc.GetTxnOperator()
	if localSnapshot {
		snapshotTxnOp = snapshotBackgroundTxnOperator(bh)
	}
	if snapshotTS, err = tryToIncreaseTxnPhysicalTS(ctx, snapshotTxnOp); err != nil {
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
		objId = uint64(ownerAccountID)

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
	if localSnapshot && pubAccountName != "" && pubName != "" {
		databaseID, idErr := resolvePublicationSnapshotDatabaseID(ctx, ses, bh, databaseName)
		if idErr != nil {
			return idErr
		}
		if snapshotLevel == tree.SNAPSHOTLEVELDATABASE && objId != databaseID {
			return moerr.NewTxnNeedRetryWithDefChanged(ctx)
		}
		// The mo_pubs query is keyed on the publication account (finding 5):
		// the publisher argument stays P_pub while the compared database id
		// was resolved under the physical source owner (design §4.4 step 7).
		if err = checkSnapshotPublicationCoverage(ctx, bh, pubBinding.row.accountID,
			pubAccountName, pubName, tenantInfo.GetTenant(), databaseName, tableName,
			databaseID); err != nil {
			return err
		}
	}

	// Test-only failure-injection seam (snapshot_record_fault.go): inert
	// unless a hook is armed. A fired fault takes the identical rollback path
	// as a failed insert: the statement transaction consumes no quota and
	// records nothing before finishTxn rolls it back.
	if err = fireSnapshotRecordWriteFault(); err != nil {
		return err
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
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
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
	if err = lockDataBranchLineageOwnerLifecycle(ctx, bh); err != nil {
		return err
	}

	// Handle publication-based drop
	pubAccountName := string(stmt.AccountName)
	pubName := string(stmt.PubName)

	var dropPubRow *snapshotPublicationRow
	var dropPhysID uint32
	if len(pubAccountName) > 0 && len(pubName) > 0 {
		tenantInfo := ses.GetTenantInfo()
		currentAccount := tenantInfo.GetTenant()
		// The authorization spine is unchanged (generation + the FOR UPDATE
		// membership row); the resolved owner is the shape-aware physical
		// source with the shared foreign-source gate (design §4.5 step 1).
		dropPubRow, dropPhysID, err = lockPublicationSnapshotOwner(
			ctx, bh, pubAccountName, pubName, currentAccount, tenantInfo.GetTenantID())
		if err != nil {
			return err
		}
		ctx = defines.AttachAccountId(ctx, dropPhysID)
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
		if dropPubRow != nil {
			// Coverage-and-identity scope binding (design §4.5 step 2, I7): a
			// publication-routed drop deletes only a fully bound record; any
			// record outside the publication's scope fails closed and stays.
			pubRecordIface, pubRecordErr := getSnapshotByName(ctx, bh, string(stmt.Name))
			if pubRecordErr != nil {
				return pubRecordErr
			}
			if err = bindPublicationSnapshotRecordForDrop(
				ctx, bh, dropPubRow, dropPhysID, pubRecordIface); err != nil {
				return err
			}
		}
		var viewMetadataEnabled bool
		if viewMetadataEnabled, err = prepareViewMetadataMutation(ctx, bh, ses.GetService()); err != nil {
			return err
		}
		if viewMetadataEnabled {
			var record *snapshotRecord
			if record, err = getSnapshotByName(ctx, bh, string(stmt.Name)); err != nil {
				return err
			}
			var boundSnapshot *pbplan.Snapshot
			if boundSnapshot, err = planSnapshotFromRecord(ctx, record); err != nil {
				return err
			}
			var snapshotData []byte
			if snapshotData, err = json.Marshal(boundSnapshot); err != nil {
				return err
			}
			var invalidateTimestampBindings bool
			if invalidateTimestampBindings, err = shouldInvalidateTimestampSnapshotBindings(
				ctx, bh, record.snapshotId, record.ts); err != nil {
				return err
			}
			systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			if err = lockViewMetadataLifecycle(systemCtx, bh); err != nil {
				return err
			}
			if err = bh.Exec(process.WithSystemCTELimits(systemCtx), compile.SnapshotViewMetadataInvalidationSQL(
				string(snapshotData), record.ts, invalidateTimestampBindings,
				uint64(time.Now().UnixNano()))); err != nil {
				return err
			}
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

func shouldInvalidateTimestampSnapshotBindings(
	ctx context.Context,
	bh BackgroundExec,
	droppedSnapshotID string,
	snapshotTS int64,
) (bool, error) {
	query := fmt.Sprintf(
		"select snapshot_id from mo_catalog.mo_snapshots where ts = %d order by snapshot_id for update;",
		snapshotTS)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, query); err != nil {
		return false, err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	for _, result := range results {
		for row := uint64(0); row < result.GetRowCount(); row++ {
			snapshotID, getErr := result.GetString(ctx, row, 0)
			if getErr != nil {
				return false, getErr
			}
			if snapshotID != droppedSnapshotID {
				return false, nil
			}
		}
	}
	return true, nil
}

func rebindRestoredPitrs(ctx context.Context, ses *Session, bh BackgroundExec, at int64, verifiedPolicy string) error {
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	verify := func(sql string) (map[string]bool, error) {
		rows, err := historicalLineageQuery(sysCtx, bh, sql)
		if err != nil || !execResultArrayHasData(rows) {
			return nil, err
		}
		versions := make(map[string]map[uint64]bool)
		sources := make(map[string]restorePolicySource)
		for _, result := range rows {
			for i := uint64(0); i < result.GetRowCount(); i++ {
				policy, err := result.GetString(sysCtx, i, 0)
				if err != nil {
					return nil, err
				}
				id, err := result.GetUint64(sysCtx, i, 1)
				if err != nil {
					return nil, err
				}
				logical, err := result.GetUint64(sysCtx, i, 2)
				if err != nil {
					return nil, err
				}
				account, err := result.GetUint64(sysCtx, i, 3)
				if err != nil {
					return nil, err
				}
				db, err := result.GetString(sysCtx, i, 4)
				if err != nil {
					return nil, err
				}
				table, err := result.GetString(sysCtx, i, 5)
				if err != nil {
					return nil, err
				}
				sources[policy] = restorePolicySource{recoveryTableName{uint32(account), db, table}, id, logical}
				versions[policy] = make(map[uint64]bool)
			}
		}
		end := backgroundExecTxnOperator(bh).SnapshotTS().PhysicalTime - 1
		if err := collectPitrVersions(sysCtx, ses, bh, at, end, versions); err != nil {
			return nil, err
		}
		return verifyRestoreSources(sysCtx, ses, bh, at, end, sources, versions)
	}
	return compile.RebindRestoredPitrs(ctx, verifiedPolicy, at, time.Now().UnixNano(), restoreHistoryBatchLimit(ctx), verify, func(sql string) error {
		bh.ClearExecResultSet()
		return bh.Exec(sysCtx, sql)
	})
}

// upgradeRestoreTarget upgrades the catalog of another account before a restore
// into it. The snapshot can have catalog tables that the account only gets by its
// upgrade, and no login to it may have done that yet. The transaction of the
// restore must not have begun, because the upgrade is a transaction of its own.
func upgradeRestoreTarget(ctx context.Context, ses *Session, bh BackgroundExec, stmt *tree.RestoreSnapShot) error {
	if len(stmt.ToAccountName) == 0 || !ses.GetTenantInfo().IsSysTenant() {
		return nil
	}
	id, found, err := findAccountId(ctx, bh, string(stmt.ToAccountName))
	if err != nil || !found {
		return err // The restore reports a missing account.
	}
	return ses.rm.baseService.CheckTenantUpgrade(ctx, int64(id))
}

func doRestoreSnapshot(ctx context.Context, ses *Session, stmt *tree.RestoreSnapShot) (stats statistic.StatsArray, err error) {
	ctx = trackQueryPublicationRestore(ctx)
	ctx, _ = compile.WithSchemaEvolutionDeferredBatch(ctx)
	opts := &BackgroundExecOption{
		forcePessimisticRC: true,
		txnUnlockWait:      publicationTxnUnlockWait,
	}
	bh := ses.GetBackgroundExec(ctx, opts)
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

	var snapshot *snapshotRecord
	var restoreAccount uint32
	var toAccountId uint32
	var retiredMongoDBAccountIDs []uint32
	if err = upgradeRestoreTarget(ctx, ses, bh, stmt); err != nil {
		return stats, err
	}
	// restore as a txn
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return stats, err
	}
	defer func() {
		if err == nil {
			err = flushRestoredBranchOrigins(ctx, bh)
		}
		if err == nil {
			err = rebindRestoredPitrs(ctx, ses, bh, snapshot.ts, "")
		}
		err = finishTxnAndRetireMongoDBAccounts(ctx, bh, ses.GetService(), retiredMongoDBAccountIDs, err)
	}()
	// Whole-catalog restore can replace the lineage-owner catalogs. Cross the
	// same stable boundary as snapshot/PITR publication and lineage GC before
	// reading owner state, so every participant has one catalog lock order.
	if err = lockRestoreLineageOwnerLifecycle(ctx, bh, stmt.Level); err != nil {
		return stats, err
	}
	// Serialize catalog restore with View metadata recovery before either path
	// locks a target View. The restore admission above owns the feature-registry
	// catalog identity before its SNAPSHOT row can be retained while relation
	// identities are rebuilt.
	if err = lockViewMetadataLifecycle(ctx, bh); err != nil {
		return stats, err
	}

	// Only an account restore may consume a snapshot held by sys on the
	// tenant's behalf. Keep local names authoritative, including on errors.
	var target *TenantInfo
	if stmt.Level == tree.RESTORELEVELACCOUNT && !ses.GetTenantInfo().IsSysTenant() {
		target = ses.GetTenantInfo()
	}
	snapshot, err = lookupSnapshotByName(ctx, bh, snapshotName, target)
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
	if target != nil && snapshot.level == tree.SNAPSHOTLEVELACCOUNT.String() {
		// Nested SHOW, clone and view planning resolve the same name again.
		// Pin the admitted record without changing the caller's account.
		ctx = context.WithValue(ctx, restoreAccountSnapshotKey{}, snapshot)
	}
	// Validate every database identity before resolving the target account.
	// Target resolution may create a dropped account, and account restore later
	// invalidates view metadata, so neither may happen before capability admission.
	if err = preflightRestoreSnapshotEntry(ctx, ses, bh, stmt, *snapshot); err != nil {
		return stats, err
	}

	// default restore to src account
	restoreAccount, toAccountId, err = getFromAccountIdAndToAccountId(ctx, ses, bh, stmt, *snapshot)
	if err != nil {
		return stats, err
	}
	if err = ensureRestoreObjectTxn(ctx, bh, stmt.Level); err != nil {
		return stats, err
	}
	if stmt.Level == tree.RESTORELEVELTABLE {
		if err = validateRestoreTableTarget(ctx, ses.GetService(), bh, snapshotName, dbName, tblName, toAccountId); err != nil {
			return stats, err
		}
	}
	if restoreAccount == toAccountId {
		ctx = compile.WithPitrRestore(ctx)
	}
	if ctx, err = withRestoreBranchHistory(ctx, bh, snapshot.ts); err != nil {
		return stats, err
	}

	if stmt.Level == tree.RESTORELEVELCLUSTER || stmt.Level == tree.RESTORELEVELDATABASE && restoreAccount == toAccountId {
		var owner *uint32
		if stmt.Level != tree.RESTORELEVELCLUSTER {
			owner = &restoreAccount
		}
		if err = loadQueryPublicationRestoreDependencies(ctx, bh, snapshot.ts, owner, dbName); err != nil {
			return stats, err
		}
	}
	if stmt.Level == tree.RESTORELEVELACCOUNT {
		if err = invalidateAccountViewMetadata(ctx, ses, bh, toAccountId); err != nil {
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
		if err = verifyRestoredSchema(ctx, ses, bh); err != nil {
			return stats, err
		}
		markMongoDBAccountForRetirement(&retiredMongoDBAccountIDs, toAccountId)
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

	var source *partialRestoreSource
	var selected map[restoreObjectName]struct{}
	if dbName != "" {
		source, selected, err = preparePartialRestoreSource(ctx, ses, bh, snapshotName, tempSnap, sourceTableInfos, restoreAccount, toAccountId)
		if err != nil {
			return stats, err
		}
	}
	if stmt.Level == tree.RESTORELEVELTABLE {
		if ctx, err = prepareTableQueryPublicationRestore(ctx, ses, bh, restoreAccount, toAccountId, dbName, tblName, snapshot.ts); err != nil {
			return stats, err
		}
	}
	ownershipCtx, err := prepareRestoreOwnership(ctx, bh, snapshot.ts, restoreAccount, toAccountId, dbName, tblName, selected)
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
		if stmt.Level == tree.RESTORELEVELTABLE {
			ctx = partialPrivileges.markPublicationReplacement(ctx, source)
		}
	}

	var accountPubs []*pubsub.PubInfo
	if stmt.Level == tree.RESTORELEVELACCOUNT {
		accountPubs, err = prepareAccountPublicationRestore(ctx, bh, restoreAccount, toAccountId, snapshot.ts)
		if err != nil {
			return stats, err
		}
	}

	// drop foreign key related tables first
	if err = deleteCurFkTables(ctx, ses.GetService(), bh, dbName, tblName, toAccountId); err != nil {
		return
	}

	// get topo sorted tables with foreign key
	sortedFkTbls, err := fkTablesTopoSort(ctx, bh, tempSnap, dbName, tblName, sourceTableInfos)
	if err != nil {
		return
	}

	// get foreign key table infos
	fkTableMap, err := getTableInfoMap(ctx, ses.GetService(), bh, tempSnap, dbName, tblName, sortedFkTbls, source)
	if err != nil {
		return
	}

	// collect views and tables during table restoration
	viewMap := make(map[string]*tableInfo)
	databaseRecreated := false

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

		if databaseRecreated, err = restoreToDatabase(ctx,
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
			nil, source); err != nil {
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
			restoreAccount, source); err != nil {
			return stats, err
		}
	}

	if len(fkTableMap) > 0 {
		if err = restoreTablesWithFk(
			ctx, ses.GetService(), bh, snapshotName, sortedFkTbls,
			fkTableMap, toAccountId, snapshot.ts,
			stmt.Level == tree.RESTORELEVELTABLE,
		); err != nil {
			return
		}
	}

	if stmt.Level == tree.RESTORELEVELACCOUNT || (stmt.Level == tree.RESTORELEVELDATABASE && databaseRecreated) {
		if err = restorePropertyGraphs(ctx, bh, snapshot.ts, restoreAccount, toAccountId, dbName); err != nil {
			return stats, err
		}
	}

	viewCtx := ctx
	if stmt.Level == tree.RESTORELEVELDATABASE && databaseRecreated {
		// Routines before views: re-creating a view binds the functions it
		// calls, in this uncommitted restore transaction.
		if err = restoreDatabaseRoutineCatalogs(ctx, ses.GetService(), bh, dbName, snapshot.ts, toAccountId); err != nil {
			return stats, err
		}
		viewCtx = withResolveUdfInCallerTxn(ctx)
	}

	if len(viewMap) > 0 {
		var sortedView []string
		if source != nil {
			sortedView = source.sortedViews
		} else {
			sortedView, err = sortedViewInfos(ctx, ses, bh, snapshotName, nil, viewMap, restoreAccount, toAccountId)
			if err != nil {
				return
			}
		}

		if err = restoreViews(
			viewCtx, ses, bh, snapshotName, viewMap, toAccountId, sortedView, false,
		); err != nil {
			return
		}
	}

	completion := restoreCompletion{
		level: stmt.Level, name: snapshotName, ts: snapshot.ts, fromSnapshot: true,
		sourceAccount: restoreAccount, targetAccount: toAccountId,
		database: dbName, replayDatabase: databaseRecreated,
		accountPubs: accountPubs, views: viewMap, privileges: partialPrivileges,
	}
	if err = completion.finish(ctx, ses, bh); err != nil {
		return stats, err
	}

	// checks if the given context has been canceled.
	if err = CancelCheck(ctx); err != nil {
		return
	}

	return
}

// A missing target can be recreated by restore. Only an explicit clone to
// a different account may write to an existing, different identity.
func checkRestoreAccountIdentity(ctx context.Context, source, target string, objectID uint64, targetID uint32, exists bool) error {
	if exists && source == target && objectID != uint64(targetID) {
		return moerr.NewInternalErrorf(ctx, "cannot restore account %s: account identity changed", target)
	}
	return nil
}

func preflightRestoreSnapshotEntry(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	stmt *tree.RestoreSnapShot,
	snapshot snapshotRecord,
) error {
	switch stmt.Level {
	case tree.RESTORELEVELCLUSTER:
		// Cluster restore builds and validates its complete account plan before
		// the first account mutation.
		return nil
	case tree.RESTORELEVELACCOUNT:
		// A cluster snapshot has no account obj_id. Resolve its source at the snapshot timestamp.
		sourceID := snapshot.objId
		if snapshot.level == tree.RESTORELEVELCLUSTER.String() {
			account, err := getAccountRecordByTs(
				ctx, ses, bh, snapshot.snapshotName, snapshot.ts, string(stmt.AccountName),
			)
			if err != nil {
				return err
			}
			sourceID = account.accountId
		}
		sourceAccount := uint32(sourceID)
		targetName := string(stmt.ToAccountName)
		if targetName == "" {
			targetName = string(stmt.AccountName)
		}
		targetAccount, targetExists, err := restoreTargetAccountID(ctx, bh, targetName)
		if err != nil {
			return err
		}
		if err = checkRestoreAccountIdentity(ctx, string(stmt.AccountName), targetName, sourceID, targetAccount, targetExists); err != nil {
			return err
		}
		if err = checkAccountPublicationRestoreGeneration(ctx, bh, string(stmt.AccountName), targetName, sourceAccount, targetAccount, targetExists, snapshot.ts); err != nil {
			return err
		}
		if err = preflightRestoreAccountMetadata(ctx, bh, snapshot.ts, sourceAccount, targetAccount, targetExists); err != nil {
			return err
		}
		if snapshot.level == tree.RESTORELEVELCLUSTER.String() {
			return preflightLogicalRestoreAccountFromTS(
				ctx, ses.GetService(), bh, snapshot.ts, sourceAccount, sourceAccount,
			)
		}
		return preflightLogicalRestoreAccountFromSnapshot(
			ctx, ses.GetService(), bh, snapshot.snapshotName, snapshot.ts, sourceAccount,
		)
	case tree.RESTORELEVELDATABASE, tree.RESTORELEVELTABLE:
		if err := preflightIcebergPartialRestore(ctx, bh, snapshot.ts, ses.GetTenantInfo().GetTenantID(), string(stmt.DatabaseName), string(stmt.TableName)); err != nil {
			return err
		}
		return preflightLogicalRestoreDatabases(
			ctx,
			[]string{string(stmt.DatabaseName)},
			currentProtocolVersionForService(bh.Service()),
			func(dbName string) (logicalRestoreDatabaseDefinition, error) {
				return getCreateDatabaseSql(
					ctx, ses.GetService(), bh, snapshot.snapshotName, snapshot.ts,
					dbName, ses.GetTenantInfo().GetTenantID(),
				)
			},
		)
	default:
		return nil
	}
}

func restoreReplacesLineageOwnerCatalogs(level tree.RestoreLevel) bool {
	return level == tree.RESTORELEVELCLUSTER || level == tree.RESTORELEVELACCOUNT
}

// Account creation commits independently. Re-enter the restore lifecycle
// before any object mutations when the background transaction was closed.
func ensureRestoreObjectTxn(ctx context.Context, bh BackgroundExec, level tree.RestoreLevel) error {
	back, ok := bh.(*backExec)
	if !ok || back.backSes.GetTxnHandler().GetTxn() != nil {
		return nil
	}
	if err := bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	if err := lockRestoreLineageOwnerLifecycle(ctx, bh, level); err != nil {
		return err
	}
	return lockViewMetadataLifecycle(ctx, bh)
}

func lockRestoreLineageOwnerLifecycle(
	ctx context.Context,
	bh BackgroundExec,
	level tree.RestoreLevel,
) error {
	if !restoreReplacesLineageOwnerCatalogs(level) {
		return nil
	}
	// The feature-registry relation owns the SNAPSHOT lifecycle row below and
	// is itself copied during cluster/system-account restore. Acquire its
	// stable catalog identity before the SNAPSHOT row so a CN heartbeat cannot
	// hold shared metadata for the relation while waiting on SNAPSHOT as
	// restore later upgrades that metadata to replace the relation.
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, catalog.FeatureRegistryCatalogGateSQL); err != nil {
		return err
	}
	results, err := getResultSet(systemCtx, bh)
	bh.ClearExecResultSet()
	if err != nil {
		return err
	}
	if !execResultArrayHasData(results) {
		return moerr.NewNoSuchTable(systemCtx, catalog.MO_CATALOG, catalog.MO_FEATURE_REGISTRY)
	}
	fault.TriggerFaultWithContext(ctx, restoreBeforeViewMetadataLifecycleFault)
	return lockDataBranchLineageOwnerLifecycle(ctx, bh)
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
		if snapshot.level == tree.RESTORELEVELDATABASE.String() && snapshot.databaseName != string(stmt.DatabaseName) {
			return moerr.NewInternalErrorf(ctx, "databaseName(%v) does not match snapshot.databaseName(%v)", string(stmt.DatabaseName), snapshot.databaseName)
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
			if err = bh.Exec(ctx, dropTableIfExistsSQL(tblInfo.dbName, tblInfo.tblName)); err != nil {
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

	var currentDBNames, restoreDBNames []string
	toCtx := defines.AttachAccountId(ctx, toAccountId)

	if restoreDBNames, err = showDatabases(ctx, sid, bh, snapshotName); err != nil {
		return
	}

	// delete current dbs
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
			// getLogger(sid).Debug(fmt.Sprintf("[%s]skip drop db: %v", snapshotName, dbName))
			continue
		}

		getLogger(sid).Debug(fmt.Sprintf("[%s]drop current exists db: %v", snapshotName, dbName))
		if err = dropDb(toCtx, bh, dbName); err != nil {
			return
		}
	}

	// restore dbs
	for _, dbName := range restoreDBNames {
		if _, err = restoreToDatabase(ctx,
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
			subDbToRestore, nil); err != nil {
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

func preflightLogicalRestoreAccountFromSnapshot(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	snapshotTS int64,
	sourceAccount uint32,
) error {
	databaseNames, err := showDatabases(ctx, sid, bh, snapshotName)
	if err != nil {
		return err
	}
	return preflightLogicalRestoreDatabases(
		ctx,
		databaseNames,
		currentProtocolVersionForService(bh.Service()),
		func(dbName string) (logicalRestoreDatabaseDefinition, error) {
			return getCreateDatabaseSql(ctx, sid, bh, snapshotName, snapshotTS, dbName, sourceAccount)
		},
	)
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
	source *partialRestoreSource,
) (databaseRecreated bool, err error) {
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
		subDbToRestore, source)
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
	restoreAccount uint32,
	source *partialRestoreSource,
) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore table: %v, restore timestamp: %d", snapshotName, tblName, snapshotTs))
	_, err = restoreToDatabaseOrTable(ctx,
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
		nil, source)
	return err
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
	source *partialRestoreSource,
) (databaseRecreated bool, err error) {
	if needSkipDb(dbName) {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v", snapshotName, dbName))
		return
	}

	var definition logicalRestoreDatabaseDefinition
	var isSubDb bool
	definition, err = getCreateDatabaseSql(ctx, sid, bh, snapshotName, snapshotTs, dbName, restoreAccount)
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
	restoreToTbl := tblName != ""
	// Only a database-level branch must regain live lineage. Ordinary
	// databases may contain table branches with separate PICK history.
	if !restoreToTbl && restoreAccount == toAccountId && definition.databaseType == catalog.SystemDBTypeDataBranch &&
		ctx.Value(tree.CloneLevelCtxKey{}) == tree.RestoreCloneLevelDatabase {
		if history, ok := ctx.Value(restoreBranchHistoryKey{}).(*restoreBranchHistory); ok {
			history.branchDatabase = dbName
		}
	}

	// if restore to table, check if the db is sub db
	isSubDb, err = checkDbWhetherSub(toCtx, createDbSql)
	if err != nil {
		return
	}
	if isSubDb && restoreToTbl {
		return false, moerr.NewInternalError(ctx, "can't restore to table for sub db")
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
			return false, err
		}
		if isMasterDb {
			if source != nil {
				return false, newRestoreDatabaseForeignKeyError(toCtx, dbName)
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
		return restoreSubscriptionDatabase(toCtx, sid, bh, snapshotName,
			NewSubDbRestoreRecord(dbName, restoreAccount, toAccountId, createDbSql, snapshotTs), false)
	} else {
		createDbSql = appendDatabaseDefaultsSQL(createDatabaseIfNotExistsSQL(dbName), definition.defaults)
		// create db
		getLogger(sid).Debug(fmt.Sprintf("[%s] start to create db: %v, create db sql: %s", snapshotName, dbName, createDbSql))
		if err = execRestoreCreateDatabase(toCtx, bh, dbName, createDbSql); err != nil {
			return
		}
	}

	databaseRecreated = !restoreToTbl

	tempSnap := &plan.Snapshot{
		TS:     &timestamp.Timestamp{PhysicalTime: snapshotTs},
		Tenant: &plan.SnapshotTenant{TenantID: restoreAccount},
	}

	var tableInfos []*tableInfo
	if source != nil {
		tableInfos = source.tables
	} else {
		tableInfos, err = getTableInfos(ctx, sid, bh, tempSnap, dbName, tblName)
		if err != nil {
			return
		}
	}

	// if restore to table, expect only one table here
	if restoreToTbl {
		if len(tableInfos) == 0 {
			return false, moerr.NewInternalErrorf(ctx, "table %s not exists at snapshot %s", tblName, snapshotName)
		} else if len(tableInfos) != 1 {
			return false, moerr.NewInternalErrorf(ctx, "find %v tableInfos by name %s at snapshot %s, expect only 1", len(tableInfos), tblName, snapshotName)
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
				return false, newExternalTableRestoreError(ctx, tblInfo, "snapshot")
			}
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore external table: %v.%v", snapshotName, tblInfo.dbName, tblInfo.tblName))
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

		if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, toAccountId, snapshotTs, restoreToTbl); err != nil {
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
		// Sequences need their definition; routine catalogs need the source
		// schema to preserve revision metadata. Other schemas belong to CLONE.
		if isSequence(tblInfo) || isCurrentSchemaUserDefinedFunctionCatalog(tblInfo) || isCurrentFunctionRevisionCatalog(tblInfo) {
			tblInfo.createSql, err = getCreateTableSql(ctx, bh, tempSnap, dbName, tblInfo.tblName)
			if err != nil {
				return err
			}
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, toAccountId, snapshotTs, false); err != nil {
			return
		}
	}
	return
}

// Cluster replay defers subscription DDL until publications have been restored.
func restoreToSubDb(ctx context.Context, sid string, bh BackgroundExec, snapshotName string, subDb *subDbRestoreRecord) error {
	_, err := restoreSubscriptionDatabase(ctx, sid, bh, snapshotName, subDb, true)
	return err
}

func restoreSubscriptionDatabase(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	subDb *subDbRestoreRecord,
	prepareClusterOwnership bool,
) (bool, error) {
	// Historical subscriptions belong to the source account. CREATE runs in
	// the target account, whose ID can change during a cluster restore.
	sourceCtx := defines.AttachAccountId(ctx, subDb.sourceAccount)
	sub, publication, err := findSnapshotSubscriptionToRestore(sourceCtx, sid, bh, snapshotName, subDb.dbName, subDb.snapshotTs)
	if err != nil {
		return false, err
	}
	if publication == nil {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, no publication", snapshotName, subDb.dbName))
		return false, nil
	}
	historical, err := lookupSnapshotSubscriptionPublication(sourceCtx, bh, sub, subDb.snapshotTs)
	if err != nil {
		return false, err
	}
	if historical != nil && historical.InvalidScope {
		return false, moerr.NewInvalidInputf(ctx, "historical publication %s is unavailable", sub.PubName)
	}
	targetCtx := defines.AttachAccountId(ctx, subDb.targetAccount)
	historicalQuery := historical != nil && historical.IsQuery()
	if !publication.InvalidScope && (historicalQuery || publication.IsQuery()) {
		// An alias can keep its name across a publication replacement.
		// Check historical status and current recipients for either QUERY scope.
		if sub.Status != pubsub.SubStatusNormal {
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, subscription was inactive", snapshotName, subDb.dbName))
			return false, nil
		}
		targetName, err := resolveAccountNameByID(targetCtx, bh, subDb.targetAccount)
		if err != nil {
			return false, err
		}
		if !publication.InSubAccounts(targetName) {
			getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, target account is no longer authorized", snapshotName, subDb.dbName))
			return false, nil
		}
	}
	var queryDefinitionID string
	if historicalQuery {
		definition, err := pubsub.DecodeQueryPublication(historical.QueryDefinition)
		if err != nil {
			return false, err
		}
		queryDefinitionID = definition.ID
	}
	if !publication.InvalidScope && publication.QueryUnavailable && !matchesQueryPublicationDefinition(publication, queryDefinitionID) {
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore db: %v, unavailable publication has no matching historical QUERY definition", snapshotName, subDb.dbName))
		return false, nil
	}

	if prepareClusterOwnership {
		targetCtx, err = prepareRestoreOwnership(targetCtx, bh, subDb.snapshotTs, subDb.sourceAccount, subDb.targetAccount, "", "", nil)
		if err != nil {
			return false, err
		}
	}
	if sub.Status == pubsub.SubStatusNormal {
		targetCtx = context.WithValue(targetCtx, subscriptionRestoreReplayKey{}, subscriptionRestoreReplay{
			accountID:         subDb.targetAccount,
			database:          sub.SubName,
			publisher:         sub.PubAccountName,
			name:              sub.PubName,
			queryDefinitionID: queryDefinitionID,
		})
	}
	getLogger(sid).Debug(fmt.Sprintf("[%s] account %d start to create sub db: %v, create db sql: %s", snapshotName, subDb.targetAccount, subDb.dbName, subDb.createSql))
	if err = execRestoreCreateDatabase(targetCtx, bh, subDb.dbName, subDb.createSql); err != nil {
		return false, err
	}
	return true, nil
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
	tableInfos, err := showFullTables(ctx, sid, bh, nil, moCatalog, "")
	if err != nil {
		return
	}

	for _, tblInfo := range tableInfos {
		if toAccountId == 0 && tblInfo.typ == clusterTable {
			if tblInfo.tblName == catalog.MO_VIEW_DEPENDENCIES || tblInfo.tblName == catalog.MO_VIEW_REFRESH {
				// Keep these catalogs in place. Rewriting DELETE to TRUNCATE
				// would leave branch snapshots behind on each cluster restore.
				if err = bh.Exec(ctx, fmt.Sprintf("delete from %s.%s where true", moCatalog, tblInfo.tblName)); err != nil {
					return
				}
				continue
			}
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
	toAccountId uint32,
	snapshotTs int64,
	rejectMasterTable bool) (err error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop fk related tables", snapshotName))

	// recreate tables as topo order
	for _, key := range sortedFkTbls {
		// if tblInfo is nil, means that table is not in this restoration task, ignore
		// e.g. t1.pk <- t2.fk, we only want to restore t2, fkTableMap[t1.key] is nil, ignore t1
		if tblInfo := fkTableMap[key]; tblInfo != nil {
			getLogger(sid).Debug(fmt.Sprintf("[%s] start to restore table with fk: %v, restore timestamp: %d", snapshotName, tblInfo.tblName, snapshotTs))
			if err = recreateTable(ctx, sid, bh, snapshotName, tblInfo, toAccountId, snapshotTs, rejectMasterTable); err != nil {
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

			if skipUnservableViewInRestore(ses, snapshotName, tblInfo) {
				continue
			}

			if err = bh.Exec(toCtx, dropRestoreViewIfExistsSQL(tblInfo)); err != nil {
				return err
			}

			getLogger(ses.GetService()).Debug(fmt.Sprintf(
				"[%s] start to create view: %v, create view sql: %s",
				snapshotName, tblInfo.tblName, tblInfo.createSql))

			if err = executeViewCreateSQLForRestore(toCtx, bh, tblInfo); err != nil {
				// A view whose MATCH() no FULLTEXT index can serve cannot be re-created
				// (ValidateViewDefinition refuses it), but such views could be
				// created before that guard existed, so a snapshot may well contain one.
				// The view has already been dropped above, and aborting here would leave
				// the whole account unrestorable over a single object that never worked.
				// Skip it regardless of skipIfDependencyMissing -- RESTORE ACCOUNT passes
				// false, so gating on that flag would not help the case that matters.
				if isUnservableViewError(err) {
					getLogger(ses.GetService()).Warn(fmt.Sprintf(
						"[%s] skip restore view %v.%v: its definition can never run (%v); "+
							"the view is NOT present in the restored account",
						snapshotName, tblInfo.dbName, tblInfo.tblName, err))
					continue
				}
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

// markUnservableViewInSort is the #27027 tolerance shared by every view-restore dependency
// sort: restoreViews' sortedViewInfos, restoreViewsWithPitr, and restoreViewsFromTS.
//
// The sort plans every stored definition BEFORE the create loop, so the refusal lands here
// first and would abort the whole restore. Returns true when err is that refusal, having
// marked the view and KEPT its vertex — dropped from the graph, the restore loop would never
// visit it, and dependents would lose their ordering against it. No edges are added: its plan
// never built, so its dependencies are unknown; a view that depends on this one plans the same
// definition through it and is marked here too.
//
// It exists as one function because it was three near-verbatim copies, and the third
// (restoreViewsFromTS, the cluster-snapshot path) was missed entirely — that restore still
// aborted on a view the other two paths tolerated.
func markUnservableViewInSort(ses *Session, label string, viewEntry *tableInfo, g *toposort, key string, err error) bool {
	if !isUnservableViewError(err) {
		return false
	}
	getLogger(ses.GetService()).Warn(fmt.Sprintf(
		"[%s] view %v.%v will not be restored: its definition can never run (%v)",
		label, viewEntry.dbName, viewEntry.tblName, err))
	viewEntry.unservable = true
	g.addVertex(key)
	return true
}

// skipUnservableViewInRestore reports whether the create loop must leave this view alone.
//
// Alone means ALONE: not re-created, and NOT DROPPED either. The snapshot may hold an
// unservable definition while the target holds a WORKING view of that name, because the
// FULLTEXT index it needs was recreated after the snapshot was taken. Dropping what cannot be
// re-created would delete a working view and put nothing back, reporting success. A stale
// object is an inconsistency; deleting a working one is data loss.
//
// The same reasoning covers a false positive of isUnservableViewError, which must match on
// message text because the background executor strips the moerr code: a misclassification now
// costs a skipped view rather than a deleted one.
func skipUnservableViewInRestore(ses *Session, label string, tblInfo *tableInfo) bool {
	if !tblInfo.unservable {
		return false
	}
	getLogger(ses.GetService()).Warn(fmt.Sprintf(
		"[%s] view %v.%v left untouched and NOT restored: its stored definition can never run; "+
			"any existing object of that name is kept", label, tblInfo.dbName, tblInfo.tblName))
	return true
}

// isUnservableViewError reports whether err is the #27027 refusal: a view definition whose
// MATCH() no FULLTEXT index can serve.
//
// Checks the code AND the text on purpose. Restore executes the stored CREATE VIEW through
// the background executor, which reconstructs the error on the way back, so the moerr code
// is lost and only the message survives -- verified end to end: a PITR restore aborted with
// ERROR 1191 while an IsMoErrCode-only guard sat right there and did not fire. The unit
// tests injected the error directly and could not see this. canSkipRestoreViewError pairs
// its code checks with text checks for the same reason.
func isUnservableViewError(err error) bool {
	if err == nil {
		return false
	}
	if moerr.IsMoErrCode(err, moerr.ErrFtMatchingKeyNotFound) {
		return true
	}
	return strings.Contains(err.Error(), moerr.FtMatchingKeyNotFoundMsg)
}

func canSkipRestoreViewError(err error) bool {
	if err == nil {
		return false
	}
	if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB) {
		return true
	}
	// A clone of information_schema cannot own the views whose table function
	// is private to information_schema; it is created without them.
	if plan.IsPrivateMetadataFunctionError(err) {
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

	var (
		err         error
		snapshot    *plan.Snapshot
		sortedViews []string
	)

	if inputSnapshot != nil {
		snapshot = inputSnapshot
	} else if len(snapshotName) != 0 {
		snapshot, err = getSnapshotPlanWithSharedBh(ctx, bh, fromAccountId, snapshotName)
		if err != nil {
			return nil, err
		}
	}
	if len(viewMap) == 0 {
		return nil, nil
	}

	// Plan source views with the source account and an isolated mutable binder.
	// A tenant-only subscription snapshot has no TS, so SetSnapshot alone does
	// not move DatabaseExists/GetSubscriptionMeta to the publisher account.
	compCtx, closeCompCtx, err := ses.GetTxnCompileCtx().NewViewDescriptionCompilerContext(
		defines.AttachAccountId(ctx, fromAccountId),
	)
	if err != nil {
		return nil, err
	}
	defer closeCompCtx()
	viewCtx := compCtx.(*TxnCompilerContext)
	if snapshot != nil {
		compCtx.SetSnapshot(snapshot)
	}

	g := toposort{next: make(map[string][]string)}
	for key, viewEntry := range viewMap {
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore view: %v", snapshotName, viewEntry.tblName))
		stmts, err := parseViewCreateSQLForRestore(ctx, viewEntry, 1)
		if err != nil {
			return nil, err
		}
		materializedDeps := restoreMaterializedViewDependencies(stmts, viewEntry.dbName, viewMap)

		viewCtx.SetDatabase(viewEntry.dbName)
		// build create sql to find dependent views
		_, err = buildViewCreatePlanForRestore(compCtx, viewEntry, stmts[0])
		freeStatements(stmts)
		if err != nil {
			getLogger(ses.GetService()).Debug(fmt.Sprintf("try to build view %v failed, try to build it again", viewEntry.tblName))
			stmts, err = parseViewCreateSQLForRestore(ctx, viewEntry, 0)
			if err != nil {
				return nil, err
			}
			materializedDeps = restoreMaterializedViewDependencies(stmts, viewEntry.dbName, viewMap)
			_, err = buildViewCreatePlanForRestore(compCtx, viewEntry, stmts[0])
			freeStatements(stmts)
			if err != nil {
				// The dependency sort plans every view BEFORE the restore loop, so the
				// #27027 refusal lands here first and would abort the whole restore -- the
				// skip further down never gets a chance.
				//
				// Preserve the vertex and classification for execution. A marked
				// view reaches neither DROP nor CREATE; an existing live view
				// survives when its database is retained.
				if markUnservableViewInSort(ses, snapshotName, viewEntry, &g, key, err) {
					continue
				}
				return nil, err
			}
		}

		g.addVertex(key)
		for _, depView := range compCtx.GetViews() {
			depView, err = normalizeViewDependencyKey(depView)
			if err != nil {
				return nil, err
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
		return nil, err
	}

	return sortedViews, nil
}

// The binder reports VIEW dependencies, but a materialized view is bound as a
// table. Record direct FROM dependencies that are materialized views in this
// restore set so a dependent ordinary view is recreated after its source.
func restoreMaterializedViewDependencies(stmts []tree.Statement, defaultDB string, viewMap map[string]*tableInfo) []string {
	if len(stmts) != 1 {
		return nil
	}
	create, ok := stmts[0].(*tree.CreateView)
	if !ok || create.AsSource == nil {
		return nil
	}
	var deps []string
	var walkSelect func(tree.SelectStatement)
	var walkTable func(tree.TableExpr)
	var walkExpr func(tree.Expr)
	walkTable = func(expr tree.TableExpr) {
		switch t := expr.(type) {
		case *tree.TableName:
			db := string(t.SchemaName)
			if db == "" {
				db = defaultDB
			}
			key := genKey(db, string(t.ObjectName))
			if dep, found := viewMap[key]; found && dep.typ == materializedView {
				deps = append(deps, key)
			}
		case *tree.AliasedTableExpr:
			walkTable(t.Expr)
		case *tree.ParenTableExpr:
			walkTable(t.Expr)
		case *tree.Subquery:
			walkSelect(t.Select)
		case *tree.Select:
			walkSelect(t)
		case *tree.JoinTableExpr:
			walkTable(t.Left)
			walkTable(t.Right)
			if on, ok := t.Cond.(*tree.OnJoinCond); ok {
				walkExpr(on.Expr)
			}
			walkExpr(t.Tolerance)
		}
	}
	walkExpr = func(expr tree.Expr) {
		switch e := expr.(type) {
		case *tree.Subquery:
			walkSelect(e.Select)
		case *tree.ParenExpr:
			walkExpr(e.Expr)
		case *tree.BinaryExpr:
			walkExpr(e.Left)
			walkExpr(e.Right)
		case *tree.UnaryExpr:
			walkExpr(e.Expr)
		case *tree.ComparisonExpr:
			walkExpr(e.Left)
			walkExpr(e.Right)
			walkExpr(e.Escape)
		case *tree.RangeCond:
			walkExpr(e.Left)
			walkExpr(e.From)
			walkExpr(e.To)
		case *tree.AndExpr:
			walkExpr(e.Left)
			walkExpr(e.Right)
		case *tree.XorExpr:
			walkExpr(e.Left)
			walkExpr(e.Right)
		case *tree.OrExpr:
			walkExpr(e.Left)
			walkExpr(e.Right)
		case *tree.NotExpr:
			walkExpr(e.Expr)
		case *tree.IsNullExpr:
			walkExpr(e.Expr)
		case *tree.IsNotNullExpr:
			walkExpr(e.Expr)
		case *tree.IsUnknownExpr:
			walkExpr(e.Expr)
		case *tree.IsNotUnknownExpr:
			walkExpr(e.Expr)
		case *tree.IsTrueExpr:
			walkExpr(e.Expr)
		case *tree.IsNotTrueExpr:
			walkExpr(e.Expr)
		case *tree.IsFalseExpr:
			walkExpr(e.Expr)
		case *tree.IsNotFalseExpr:
			walkExpr(e.Expr)
		case *tree.CastExpr:
			walkExpr(e.Expr)
		case *tree.BitCastExpr:
			walkExpr(e.Expr)
		case *tree.Tuple:
			for _, item := range e.Exprs {
				walkExpr(item)
			}
		case *tree.CaseExpr:
			walkExpr(e.Expr)
			for _, when := range e.Whens {
				walkExpr(when.Cond)
				walkExpr(when.Val)
			}
			walkExpr(e.Else)
		case *tree.IntervalExpr:
			walkExpr(e.Expr)
		case *tree.FuncExpr:
			for _, arg := range e.Exprs {
				walkExpr(arg)
			}
			for _, item := range e.OrderBy {
				walkExpr(item.Expr)
			}
		case *tree.SampleExpr:
			columns, _ := e.GetColumns()
			for _, column := range columns {
				walkExpr(column)
			}
		case *tree.ExprList:
			for _, item := range e.Exprs {
				walkExpr(item)
			}
		}
	}
	walkSelect = func(stmt tree.SelectStatement) {
		switch s := stmt.(type) {
		case *tree.SelectClause:
			for _, expr := range s.Exprs {
				walkExpr(expr.Expr)
			}
			if s.Where != nil {
				walkExpr(s.Where.Expr)
			}
			if s.Having != nil {
				walkExpr(s.Having.Expr)
			}
			if s.GroupBy != nil {
				for _, exprs := range s.GroupBy.GroupByExprsList {
					for _, expr := range exprs {
						walkExpr(expr)
					}
				}
				for _, expr := range s.GroupBy.GroupingSet {
					walkExpr(expr)
				}
			}
			if s.From != nil {
				for _, table := range s.From.Tables {
					walkTable(table)
				}
			}
		case *tree.Select:
			if s.With != nil {
				for _, cte := range s.With.CTEs {
					if nested, ok := cte.Stmt.(tree.SelectStatement); ok {
						walkSelect(nested)
					}
				}
			}
			walkSelect(s.Select)
			for _, item := range s.OrderBy {
				walkExpr(item.Expr)
			}
		case *tree.ParenSelect:
			walkSelect(s.Select)
		case *tree.UnionClause:
			walkSelect(s.Left)
			walkSelect(s.Right)
		}
	}
	walkSelect(create.AsSource)
	return deps
}

func recreateTable(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	tblInfo *tableInfo,
	toAccountId uint32,
	snapshotTs int64,
	rejectMasterTable bool,
) (err error) {
	if isExternalTable(tblInfo) {
		return newExternalTableRestoreError(ctx, tblInfo, "snapshot")
	}
	if isCurrentSchemaRoutineCatalog(tblInfo) {
		curAccountID, accountErr := defines.GetAccountId(ctx)
		if accountErr != nil {
			return accountErr
		}
		sourceSnapshot := fmt.Sprintf(" {MO_TS = %d}", snapshotTs)
		if curAccountID != toAccountId {
			sourceSnapshot = fmt.Sprintf(" {SNAPSHOT = %s}", escapeSQLString(snapshotName))
		}
		return restoreRoutineCatalogWithCurrentSchema(
			ctx, bh, tblInfo.tblName, sourceSnapshot, curAccountID, toAccountId, tblInfo.createSql,
		)
	}
	if isCurrentFunctionRevisionCatalog(tblInfo) {
		curAccountID, accountErr := defines.GetAccountId(ctx)
		if accountErr != nil {
			return accountErr
		}
		sourceSnapshot := fmt.Sprintf(" {MO_TS = %d}", snapshotTs)
		if curAccountID != toAccountId {
			sourceSnapshot = fmt.Sprintf(" {SNAPSHOT = %s}", escapeSQLString(snapshotName))
		}
		return restoreFunctionRevisionCatalogWithCurrentSchema(
			ctx, bh, sourceSnapshot, curAccountID, toAccountId, tblInfo.createSql,
		)
	}
	ctx, err = restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if isSequence(tblInfo) {
		if _, accountErr := defines.GetAccountId(ctx); accountErr != nil {
			return accountErr
		}
		// The historical source is not necessarily the SQL invoker: sys can
		// restore a tenant snapshot in place or into another account.
		return restoreSequence(
			ctx,
			bh,
			tblInfo.createSql,
			tblInfo.dbName,
			tblInfo.tblName,
			tblInfo.dbName,
			tblInfo.tblName,
			timestamp.Timestamp{PhysicalTime: snapshotTs},
			tblInfo.sourceAccount,
			toAccountId,
		)
	}

	getLogger(sid).Debug(
		fmt.Sprintf("[%s] start to restore table: %v, restore timestamp: %d",
			snapshotName, tblInfo.tblName, snapshotTs))

	curAccountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}

	ctx = defines.AttachAccountId(ctx, toAccountId)

	isMasterTable, err := checkTableIsMaster(ctx, sid, bh, snapshotName, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if isMasterTable {
		if rejectMasterTable {
			return newRestoreTableForeignKeyError(ctx, tblInfo.dbName, tblInfo.tblName)
		}
		// skip restore the table which is master table
		getLogger(sid).Debug(fmt.Sprintf("[%s] skip restore master table: %v.%v", snapshotName, tblInfo.dbName, tblInfo.tblName))
		return
	}

	if err = bh.Exec(ctx, useDatabaseSQL(tblInfo.dbName)); err != nil {
		return
	}

	getLogger(sid).Debug(fmt.Sprintf("[%s] start to drop table: %v,", snapshotName, tblInfo.tblName))
	sql := dropTableIfExistsSQL("", tblInfo.tblName)
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	insertIntoSQL := restoreTableDataByTsSQL(tblInfo.dbName, tblInfo.tblName, snapshotTs)
	if curAccountId != toAccountId {
		insertIntoSQL = restoreTableDataByNameSQL(tblInfo.dbName, tblInfo.tblName, snapshotName)
	}
	beginTime := time.Now()
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to insert select table: %v, insert sql: %s", snapshotName, tblInfo.tblName, insertIntoSQL))
	receipt, err := executeRestoreTableClone(ctx, tblInfo.dbName, func(cloneCtx context.Context) error {
		if curAccountId != toAccountId {
			return bh.ExecRestore(cloneCtx, insertIntoSQL, curAccountId, toAccountId)
		}
		return bh.Exec(cloneCtx, insertIntoSQL)
	})
	if err != nil {
		if curAccountId == toAccountId && tblInfo.dbName != moCatalog &&
			moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) && !strings.Contains(err.Error(), tblInfo.tblName) {
			if err := repairRestoredIcebergCatalogSchema(ctx, bh, tblInfo); err != nil {
				return err
			}
			recordQueryPublicationRestoreTable(ctx, bh, tblInfo.sourceAccount, toAccountId, tblInfo)
			return nil
		}
		return err
	}
	getLogger(sid).Debug(fmt.Sprintf("[%s] insert select table: %v, cost: %v", snapshotName, tblInfo.tblName, time.Since(beginTime)))
	if err = recordRestoredBranchOrigin(ctx, bh, toAccountId, tblInfo.dbName, tblInfo.tblName, receipt); err != nil {
		return err
	}
	if receipt != nil && curAccountId == toAccountId && ctx.Value(tree.CloneLevelCtxKey{}) == tree.RestoreCloneLevelDatabase {
		if err := restoreDatabaseBranchLineage(ctx, bh, receipt.SourcePhysicalID, snapshotTs, toAccountId, tblInfo); err != nil {
			return err
		}
	}
	if err := repairRestoredIcebergCatalogSchema(ctx, bh, tblInfo); err != nil {
		return err
	}
	// A SYS restore can read a tenant's named snapshot. Publication tracking
	// uses the historical table's account, independent of the SQL invoker.
	recordQueryPublicationRestoreTable(ctx, bh, tblInfo.sourceAccount, toAccountId, tblInfo)
	return recordTableQueryPublicationClone(ctx, tblInfo.sourceAccount, toAccountId, tblInfo)
}

func needSkipDb(dbName string) bool {
	return slices.Contains(skipDbs, dbName)
}

func needSkipTable(accountId uint32, dbName string, tblName string) bool {
	if accountId == sysAccountID {
		policy, registered := systemCatalogRestorePolicies[tblName]
		return dbName == moCatalog && registered && policy.skipsBulkRestore()
	} else {
		if dbName == moCatalog {
			if policy, ok := systemCatalogRestorePolicies[tblName]; ok {
				return policy.skipsBulkRestore()
			} else {
				return true
			}
		}
	}
	return false
}

func needSkipSystemTable(accountId uint32, tblinfo *tableInfo) bool {
	if accountId == sysAccountID {
		policy, registered := systemCatalogRestorePolicies[tblinfo.tblName]
		return tblinfo.dbName == moCatalog && registered && policy.skipsBulkRestore()
	} else {
		policy, registered := systemCatalogRestorePolicies[tblinfo.tblName]
		return tblinfo.dbName == moCatalog && (tblinfo.typ == clusterTable || registered && policy.skipsBulkRestore())
	}
}

func isExternalTable(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.relKind == catalog.SystemExternalRel
}

func shouldSkipRestoreTableInBulk(tblInfo *tableInfo) bool {
	// Database clone follows the same bulk-restore policy as snapshot and PITR.
	return isExternalTable(tblInfo)
}

// Check live inbound foreign keys even when the referenced table did not
// exist at the restore point: replacing the database would still drop it.
func validateRestoreDatabaseTarget(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	restoreName string,
	dbName string,
	toAccountId uint32,
) error {
	toCtx := defines.AttachAccountId(ctx, toAccountId)
	referenced, err := checkDatabaseIsMaster(toCtx, sid, bh, restoreName, dbName)
	if err != nil {
		return err
	}
	if referenced {
		return newRestoreDatabaseForeignKeyError(ctx, dbName)
	}
	return nil
}

func newRestoreDatabaseForeignKeyError(ctx context.Context, dbName string) error {
	return moerr.NewNotSupportedf(ctx, "can not restore database '%s' referenced by a foreign key constraint from another database", dbName)
}

func validateRestoreTableTarget(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	dbName string,
	tblName string,
	toAccountId uint32,
) error {
	toCtx := defines.AttachAccountId(ctx, toAccountId)
	isMasterTable, err := checkTableIsMaster(toCtx, sid, bh, snapshotName, dbName, tblName)
	if err != nil {
		return err
	}
	if isMasterTable {
		return newRestoreTableForeignKeyError(ctx, dbName, tblName)
	}
	return nil
}

func newRestoreTableForeignKeyError(ctx context.Context, dbName, tblName string) error {
	return moerr.NewNotSupportedf(ctx, "can not restore table '%s.%s' referenced by some foreign key constraint", dbName, tblName)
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
	return lookupSnapshotByName(ctx, bh, snapshotName, nil)
}

func lookupSnapshotByName(ctx context.Context, bh BackgroundExec, snapshotName string, target *TenantInfo) (*snapshotRecord, error) {
	if err := inputNameIsInvalid(ctx, snapshotName); err != nil {
		return nil, err
	}

	sql := fmt.Sprintf("%s where sname = '%s'", getSnapshotFormat, snapshotName)
	records, err := getSnapshotRecords(ctx, bh, sql)
	if err != nil {
		return nil, err
	}
	if len(records) == 0 && target != nil && target.GetTenantID() != sysAccountID {
		// Match the physical owner checks used by snapshotQuotaUsage. A
		// dropped and recreated account has the same name but a new ID.
		sql = fmt.Sprintf("%s where sname = %s and level = 'account' and obj_id = %d and account_name = %s and kind != '%s' and sname not like 'ccpr_%%'",
			getSnapshotFormat, sqlquote.String(snapshotName), target.GetTenantID(), sqlquote.String(target.GetTenant()), branchSnapshotKind)
		records, err = getSnapshotRecords(defines.AttachAccountId(ctx, sysAccountID), bh, sql)
		if err != nil {
			return nil, err
		}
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

type restoreAccountSnapshotKey struct{}

func resolveSnapshotRecord(ctx context.Context, bh BackgroundExec, name string) (*snapshotRecord, error) {
	if pinned, ok := ctx.Value(restoreAccountSnapshotKey{}).(*snapshotRecord); ok && pinned.snapshotName == name {
		if id, err := defines.GetAccountId(ctx); err == nil && uint64(id) == pinned.objId {
			return pinned, nil
		}
	}
	return getSnapshotByName(ctx, bh, name)
}

func doResolveSnapshotWithSnapshotName(ctx context.Context, ses FeSession, snapshotName string) (snapshot *pbplan.Snapshot, err error) {
	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	var record *snapshotRecord
	if record, err = resolveSnapshotRecord(ctx, bh, snapshotName); err != nil {
		return
	}

	if record == nil {
		err = moerr.NewInternalErrorf(ctx, "snapshot %s does not exist", snapshotName)
		return
	}

	return planSnapshotFromRecord(ctx, record)
}

func planSnapshotFromRecord(ctx context.Context, record *snapshotRecord) (*pbplan.Snapshot, error) {
	var accountId uint32
	var err error
	// cluster level record has no accountName, so accountId is 0
	if len(record.accountName) != 0 {
		if record.level == tree.RESTORELEVELACCOUNT.String() {
			accountId = uint32(record.objId)
		} else {
			accountId, err = defines.GetAccountId(ctx)
			if err != nil {
				return nil, err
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
	return fmt.Sprintf(insertIntoMoSnapshots, snapshotId, snapshotName, ts, level, accountName,
		databaseName, sqlquote.EscapeString(tableName), objectId), nil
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
		typ := tableType(cols[1])
		relKind := cols[2]
		if relKind == catalog.SystemViewRel && isMaterializedViewDefinition(cols[3]) {
			typ = materializedView
			relKind = catalog.SystemMaterializedRel
		}
		ans[i] = &tableInfo{
			dbName: dbName, tblName: cols[0], typ: typ, relKind: relKind, viewDef: cols[3], sourceAccount: accountId,
		}
	}
	if err := annotateMaterializedViewStates(ans, dbName, ts, accountId,
		func(query string, indices ...uint64) ([][]string, error) {
			return getStringColsList(newCtx, bh, query, indices...)
		}); err != nil {
		return nil, err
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
		"select relname, case when relkind = %s then 'VIEW' when relkind = %s then 'CLUSTER TABLE' else 'BASE TABLE' end as table_type, relkind, viewdef from %s.mo_tables%s where %s",
		quoteSQLStringLiteral(catalog.SystemViewRel),
		quoteSQLStringLiteral(catalog.SystemClusterRel),
		moCatalog, snapshotSpec, whereClause,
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
	accountClause := util.AccountClause("", accountId, mustShowTable+clusterTableClause)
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
	// Graphs are restored separately by restorePropertyGraphs.
	return fmt.Sprintf("relkind not in (%s) and %s and relkind != %s and relkind != %s",
		strings.Join(quoted, ", "), catalog.NonTemporaryTableSQLPredicate(""),
		quoteSQLStringLiteral(catalog.SystemPartitionRel), quoteSQLStringLiteral(catalog.SystemGraphRel))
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

	return getCreateSQLsForTableInfos(ctx, sid, bh, snapshot, tableInfos)
}

func getCreateSQLsForTableInfos(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshot *plan.Snapshot,
	tableInfos []*tableInfo,
) ([]*tableInfo, error) {
	return fillTableCreateSQLsForRestore(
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
			if sql, ok := materializedViewCreateSQL(tblInfo); ok {
				return sql, nil
			}
			return getCreateTableSql(ctx, bh, snapshot, tblInfo.dbName, tblInfo.tblName)
		},
	)
}

type restoreStringRows func(context.Context, string, ...uint64) ([][]string, error)

func isSequence(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.relKind == catalog.SystemSequenceRel
}

func classifyMaterializedViewInfos(tableInfos []*tableInfo) {
	for _, tblInfo := range tableInfos {
		if tblInfo != nil && tblInfo.relKind == catalog.SystemViewRel && isMaterializedViewDefinition(tblInfo.viewDef) {
			tblInfo.typ = materializedView
		}
	}
}

func isViewLike(tblInfo *tableInfo) bool {
	return tblInfo != nil && (tblInfo.typ == view || tblInfo.typ == materializedView)
}

func isMaterializedViewState(tblInfo *tableInfo) bool {
	return tblInfo != nil && tblInfo.mvState
}

// annotateMaterializedViewStates authenticates the auxiliary-state identity
// from the catalog constraint payload. The name prefix is only a cheap query
// filter; it is deliberately not an identity claim because ordinary Views may
// legally use that prefix.
func annotateMaterializedViewStates(
	tableInfos []*tableInfo,
	dbName string,
	ts timestamp.Timestamp,
	accountID uint32,
	query func(string, ...uint64) ([][]string, error),
) error {
	for _, tblInfo := range tableInfos {
		if tblInfo == nil || !mvdefinition.IsStateName(tblInfo.tblName) {
			continue
		}
		stateSQL := fmt.Sprintf(
			"select cast(rel_id as char), hex(`constraint`) from %s.mo_tables%s where reldatabase = %s and relname = %s and account_id = %d",
			moCatalog,
			snapshotSpecForRestore(ts),
			quoteSQLStringLiteral(dbName),
			quoteSQLStringLiteral(tblInfo.tblName),
			accountID,
		)
		rows, err := query(stateSQL, 0, 1)
		if err != nil {
			return err
		}
		if len(rows) == 1 && materializedViewStateOwnerValid(rows[0][0], rows[0][1]) {
			tblInfo.mvState = true
		}
	}
	return nil
}

func snapshotSpecForRestore(ts timestamp.Timestamp) string {
	return moTimestampSQL(ts)
}

func materializedViewStateOwnerValid(relID, encodedConstraint string) bool {
	id, err := strconv.ParseUint(relID, 10, 64)
	if err != nil || id == 0 || encodedConstraint == "" {
		return false
	}
	constraintBytes, err := hex.DecodeString(encodedConstraint)
	if err != nil {
		return false
	}
	constraint := &engine.ConstraintDef{}
	if err = constraint.UnmarshalBinary(constraintBytes); err != nil {
		return false
	}
	for _, item := range constraint.Cts {
		configs, ok := item.(*engine.StreamConfigsDef)
		if !ok {
			continue
		}
		for _, property := range configs.Configs {
			if property == nil || property.Key != mvdefinition.OwnerProperty {
				continue
			}
			stateDef := &pbplan.TableDef{
				TblId: id, TableType: "i",
				Props: []*pbplan.PropertyDef{{Key: property.Key, Value: property.Value}},
			}
			_, err = mvdefinition.StateOwner(stateDef)
			return err == nil
		}
	}
	return false
}

func materializedViewCreateSQL(tblInfo *tableInfo) (string, bool) {
	if tblInfo == nil || !isMaterializedViewDefinition(tblInfo.viewDef) {
		return "", false
	}
	var data struct{ Stmt string }
	if json.Unmarshal([]byte(tblInfo.viewDef), &data) != nil {
		return "", false
	}
	stmt := strings.TrimSpace(data.Stmt)
	if !strings.HasPrefix(strings.ToLower(stmt), "create materialized view ") {
		return "", false
	}
	return stmt, true
}

func isMaterializedViewDefinition(viewDef string) bool {
	var data struct{ Stmt string }
	if json.Unmarshal([]byte(viewDef), &data) != nil {
		return false
	}
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(data.Stmt)), "create materialized view ")
}

func getCreateSequenceSQL(
	ctx context.Context,
	snapshotTS timestamp.Timestamp,
	dbName string,
	tblName string,
	query restoreStringRows,
) (string, error) {
	snapshotSpec := moTimestampSQL(snapshotTS)

	typeSQL := fmt.Sprintf(
		"select mo_show_visible_bin(atttyp, 2) from %s.mo_columns%s where att_database = %s and att_relname = %s and attname = %s",
		moCatalog,
		snapshotSpec,
		quoteSQLStringLiteral(dbName),
		quoteSQLStringLiteral(tblName),
		quoteSQLStringLiteral(plan.Sequence_cols_name[0]),
	)
	typeRows, err := query(ctx, typeSQL, 0)
	if err != nil {
		return "", err
	}
	if len(typeRows) != 1 || len(typeRows[0]) != 1 || typeRows[0][0] == "" {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}

	stateSQL := fmt.Sprintf(
		"select %s, %s, %s, %s, %s from %s%s",
		quoteIdentifierForSQL(plan.Sequence_cols_name[1]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[2]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[3]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[4]),
		quoteIdentifierForSQL(plan.Sequence_cols_name[5]),
		qualifiedTableName(dbName, tblName),
		snapshotSpec,
	)
	stateRows, err := query(ctx, stateSQL, 0, 1, 2, 3, 4)
	if err != nil {
		return "", err
	}
	if len(stateRows) != 1 || len(stateRows[0]) != 5 {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}

	cycleSQL := "no cycle"
	switch strings.ToLower(stateRows[0][4]) {
	case "1", "true":
		cycleSQL = "cycle"
	case "0", "false":
	default:
		return "", moerr.NewInternalErrorf(ctx,
			"invalid cycle state %q for sequence %s.%s", stateRows[0][4], dbName, tblName)
	}

	return fmt.Sprintf(
		"create sequence %s as %s increment by %s minvalue %s maxvalue %s start with %s %s",
		qualifiedTableName(dbName, tblName),
		typeRows[0][0],
		stateRows[0][3],
		stateRows[0][0],
		stateRows[0][1],
		stateRows[0][2],
		cycleSQL,
	), nil
}

func dropCurrentRestoreObject(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	tblName string,
) error {
	tableInfos, err := showFullTables(ctx, "", bh, nil, dbName, tblName)
	if err != nil {
		return err
	}
	if len(tableInfos) == 0 {
		return nil
	}
	if len(tableInfos) != 1 {
		return moerr.NewInternalErrorf(ctx,
			"found %d current objects named %s.%s during restore", len(tableInfos), dbName, tblName)
	}

	current := tableInfos[0]
	name := qualifiedTableName(dbName, tblName)
	var dropSQL string
	switch current.relKind {
	case catalog.SystemSequenceRel:
		dropSQL = "drop sequence if exists " + name
	case catalog.SystemViewRel:
		dropSQL = "drop view if exists " + name
	case catalog.SystemMaterializedRel:
		dropSQL = "drop materialized view if exists " + name
	default:
		dropSQL = dropTableIfExistsSQL(dbName, tblName)
	}
	return bh.Exec(ctx, dropSQL)
}

func restoreSequence(
	ctx context.Context,
	bh BackgroundExec,
	createSQL string,
	srcDBName string,
	srcTblName string,
	dstDBName string,
	dstTblName string,
	snapshotTS timestamp.Timestamp,
	fromAccountID uint32,
	toAccountID uint32,
) error {
	toCtx := defines.AttachAccountId(ctx, toAccountID)
	dstName := qualifiedTableName(dstDBName, dstTblName)
	if err := dropCurrentRestoreObject(toCtx, bh, dstDBName, dstTblName); err != nil {
		return err
	}
	if err := bh.Exec(toCtx, createSQL); err != nil {
		return err
	}
	if err := bh.Exec(toCtx, "delete from "+dstName+" where true"); err != nil {
		return err
	}

	snapshotSpec := moTimestampSQL(snapshotTS)
	copySQL := fmt.Sprintf(
		"insert into %s select * from %s%s",
		dstName,
		qualifiedTableName(srcDBName, srcTblName),
		snapshotSpec,
	)
	return bh.ExecRestore(toCtx, copySQL, fromAccountID, toAccountID)
}

func fillTableCreateSQLsForRestore(
	sid string,
	restoreSource string,
	tableInfos []*tableInfo,
	getCreateSQL func(*tableInfo) (string, error),
) ([]*tableInfo, error) {
	sequences := make([]*tableInfo, 0)
	restorable := make([]*tableInfo, 0, len(tableInfos))
	for _, tblInfo := range tableInfos {
		// Restore has the original binding metadata as well as the SQL.
		// Public SHOW cannot carry that metadata into standalone CREATE.
		if tblInfo.typ == view && tblInfo.viewDef != "" {
			var data plan.ViewData
			if err := json.Unmarshal([]byte(tblInfo.viewDef), &data); err != nil {
				return nil, err
			}
			if data.NeedsDateCastReplayCheck() {
				tblInfo.createSql = data.Stmt
				restorable = append(restorable, tblInfo)
				continue
			}
		}
		createSQL, err := getCreateSQL(tblInfo)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) {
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
	return append(sequences, restorable...), nil
}

const legacyViewParserSQLModeForRestore = "PIPES_AS_CONCAT"

func parseViewCreateSQLForRestore(ctx context.Context, tblInfo *tableInfo, lowerCaseTableNames int64) ([]tree.Statement, error) {
	parserSQLMode, err := viewParserSQLModeForRestore(tblInfo.viewDef)
	if err != nil {
		return nil, err
	}

	ctx = plan.WithRestoredViewDefinition(ctx, tblInfo.dbName, tblInfo.tblName, tblInfo.viewDef, tblInfo.createSql)
	lowerCaseTableNames, err = plan.RestoredViewLowerCaseTableNames(ctx, tblInfo.createSql, lowerCaseTableNames)
	if err != nil {
		return nil, err
	}
	return parsers.ParseWithSQLMode(ctx, dialect.MYSQL, tblInfo.createSql, lowerCaseTableNames, parserSQLMode)
}

// The three restore dependency sorts own isolated mutable compiler contexts.
// Their dependency discovery must use the same creation environment as replay.
func buildViewCreatePlanForRestore(compCtx plan.CompilerContext, tblInfo *tableInfo, stmt tree.Statement) (*pbplan.Plan, error) {
	original := compCtx.GetContext()
	compCtx.SetContext(plan.WithRestoredViewDefinition(original, tblInfo.dbName, tblInfo.tblName, tblInfo.viewDef, tblInfo.createSql))
	defer compCtx.SetContext(original)
	return plan.BuildPlan(compCtx, stmt, false, nil)
}

func executeViewCreateSQLForRestore(ctx context.Context, bh BackgroundExec, tblInfo *tableInfo) error {
	ctx, err := restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if err := requirePersistedViewProtocolForRestore(ctx, bh, tblInfo); err != nil {
		return err
	}
	parserSQLMode, err := viewParserSQLModeForRestore(tblInfo.viewDef)
	if err != nil {
		return err
	}
	ctx = plan.WithRestoredViewDefinition(ctx, tblInfo.dbName, tblInfo.tblName, tblInfo.viewDef, tblInfo.createSql)
	return bh.ExecWithSQLMode(ctx, tblInfo.createSql, parserSQLMode)
}

// requirePersistedViewProtocolForRestore closes the restore path's local SQL
// execution boundary. A restore BackgroundExec has no planner process, but it
// does carry the CN service identity used to read the runtime protocol gate.
// Missing markers remain backward compatible; malformed or future markers fail
// closed before CREATE VIEW can be submitted.
func requirePersistedViewProtocolForRestore(
	ctx context.Context,
	bh BackgroundExec,
	tblInfo *tableInfo,
) error {
	if tblInfo == nil || tblInfo.viewDef == "" {
		return nil
	}
	var data plan.ViewData
	if err := json.Unmarshal([]byte(tblInfo.viewDef), &data); err != nil {
		return err
	}
	if data.RequiredProtocolVersion == nil {
		return nil
	}
	if *data.RequiredProtocolVersion < 0 {
		return moerr.NewInvalidInput(ctx, "invalid persisted view protocol version")
	}
	service := ""
	if bh != nil {
		service = bh.Service()
	}
	return plan.RequirePersistedProtocolVersionForService(
		ctx, service, *data.RequiredProtocolVersion)
}

func viewParserSQLModeForRestore(viewDef string) (string, error) {
	if viewDef == "" {
		return legacyViewParserSQLModeForRestore, nil
	}

	var data plan.ViewData
	if err := json.Unmarshal([]byte(viewDef), &data); err != nil {
		return "", err
	}
	if data.SQLMode == nil {
		return legacyViewParserSQLModeForRestore, nil
	}
	return *data.SQLMode, nil
}

func getCreateDatabaseSql(ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	dbName string,
	accountId uint32) (logicalRestoreDatabaseDefinition, error) {

	sql := "select datname, dat_createsql, dat_type from mo_catalog.mo_database"
	if snapshotTs > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", snapshotTs)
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
	definition, err := newLogicalRestoreDatabaseDefinition(ctx, dbName, colsList[0])
	if err != nil {
		return logicalRestoreDatabaseDefinition{}, err
	}
	definition.defaults, err = readDatabaseDefaultsForRestore(ctx, bh, dbName, accountId, timestamp.Timestamp{PhysicalTime: snapshotTs})
	return definition, err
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

	newCtx := ctx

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
	accountId, found, err := queryAccountId(ctx, bh, sql)
	if err == nil && !found {
		err = moerr.NewInternalErrorf(ctx, "no such account, account name: %v", accountName)
	}
	return accountId, err
}

func queryAccountId(ctx context.Context, bh BackgroundExec, sql string) (id uint32, found bool, err error) {
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return 0, false, err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil || !execResultArrayHasData(erArray) {
		return 0, false, err
	}
	accountId, err := erArray[0].GetInt64(ctx, 0, 0)
	if err != nil {
		return 0, false, err
	}
	return uint32(accountId), true, nil
}

func getAccountId(
	ctx context.Context,
	bh BackgroundExec,
	accountName string,
) (uint32, error) {
	accountId, found, err := findAccountId(ctx, bh, accountName)
	if err == nil && !found {
		err = moerr.NewInternalErrorf(ctx, "no such account, account name: %v", accountName)
	}
	return accountId, err
}

// findAccountId is getAccountId, but a missing account is not an error.
func findAccountId(ctx context.Context, bh BackgroundExec, accountName string) (id uint32, found bool, err error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := getAccountIdNamesSql
	if len(accountName) > 0 {
		sql += fmt.Sprintf(" and account_name = '%s'", accountName)
	}
	return queryAccountId(ctx, bh, sql)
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
	source *partialRestoreSource,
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

		if source != nil {
			if info, ok := source.byName[restoreObjectName{d, t}]; ok {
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

func readTableDefinitionFKDeps(
	ctx context.Context, tableInfos []*tableInfo, inspect func(*tableInfo, *tree.CreateTable),
) (map[string][]string, error) {
	deps := make(map[string][]string)
	for _, info := range tableInfos {
		if info == nil || isViewLike(info) || isSequence(info) || info.createSql == "" {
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

// takeSubscriptionViews partitions one account's views. Follow reverse edges
// once, including cross-database chains. The usual restore sort and DDL checks
// still run on each partition with the original source snapshot.
func takeSubscriptionViews(
	ctx context.Context,
	views map[string]*tableInfo,
	subDBs map[string]*subDbRestoreRecord,
	lower int64,
) map[string]*tableInfo {
	subscriptions := make(map[string]bool, len(subDBs))
	for _, db := range subDBs {
		subscriptions[tree.NewCStr(db.dbName, lower).Compare()] = true
	}
	dependents := make(map[string][]string)
	deferred := make(map[string]*tableInfo)
	var queue []string
	move := func(key string) {
		if v := views[key]; v != nil {
			delete(views, key)
			deferred[key] = v
			queue = append(queue, cloneDatabaseObjectKey(v.dbName, v.tblName, lower))
		}
	}
	for key, v := range views {
		add := func(db, name string) {
			if subscriptions[tree.NewCStr(db, lower).Compare()] {
				move(key)
				return
			}
			dep := cloneDatabaseObjectKey(db, name, lower)
			dependents[dep] = append(dependents[dep], key)
		}
		var data plan.ViewData
		if v.viewDef != "" && json.Unmarshal([]byte(v.viewDef), &data) != nil {
			// Leave malformed definitions to the existing restore checks.
			continue
		}
		if len(data.Dependencies) > 0 {
			for _, dep := range data.Dependencies {
				if dep.SubscriptionName != "" {
					add(dep.SubscriptionName, dep.RelationName)
				} else {
					add(dep.DatabaseName, dep.RelationName)
				}
			}
			continue
		}
		// Older definitions lack bound dependencies. Use the SQL walker
		// with the original default database and SQL mode. This is only
		// scheduling, so do not impose publication restrictions on views.
		data.Stmt = v.createSql
		if refs, err := collectViewRelationRefs(ctx, &data, v.dbName, v.tblName, lower, nil); err == nil {
			for _, ref := range refs {
				add(ref.database, ref.relation)
			}
		}
	}
	for i := 0; i < len(queue); i++ {
		for _, key := range dependents[queue[i]] {
			move(key)
		}
	}
	return deferred
}

// Recreating a missing account commits separately from object replay.
// A subscriber view bound to the lost account cannot be admitted against
// its replacement. Reject this combination before any account is changed.
// Do not restrict ordinary views or accounts that only subscribe.
func preflightRecreatedSubscriber(ctx context.Context, bh BackgroundExec, ts int64, source uint32) error {
	sourceCtx := defines.AttachAccountId(ctx, source)
	sql := fmt.Sprintf(
		"select reldatabase, relname, viewdef from mo_catalog.mo_tables {MO_TS = %d} where account_id = %d and relkind = %s and viewdef like %s",
		ts, source, quoteSQLStringLiteral(catalog.SystemViewRel), quoteSQLStringLiteral(`%"subscription_name"%`))
	rows, err := getStringColsList(sourceCtx, bh, sql, 0, 1, 2)
	if err != nil {
		return err
	}
	for _, row := range rows {
		var def plan.ViewData
		if err := json.Unmarshal([]byte(row[2]), &def); err != nil {
			return err
		}
		for _, dep := range def.Dependencies {
			if dep.SubscriptionName != "" {
				return moerr.NewNotSupportedf(ctx,
					"cluster restore cannot rebind view %s.%s over subscription %s after subscriber account %d was removed",
					row[0], row[1], dep.SubscriptionName, source)
			}
		}
	}
	return nil
}

// clusterSubscriptionRestore collects work whose prerequisites can span
// accounts. Each replay uses the original account's restore ownership context.
type clusterSubscriptionRestore struct {
	databases   []*subDbRestoreRecord
	replayViews []func() error
}

func restoreToCluster(ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	retiredMongoDBAccountIDs *[]uint32,
) (err error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore cluster, restore timestamp: %d", snapshotName, snapshotTs))

	var subscriptions clusterSubscriptionRestore
	catalogRestores := make([]catalogRestoreAccountPair, 0)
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
	currentIDs := make(map[string]uint32, len(currentExistsAccount))
	for _, account := range currentExistsAccount {
		currentIDs[account.accountName] = uint32(account.accountId)
	}
	// Validate every source account before dropping an account that is absent
	// from the snapshot. Account drop terminates sessions and sends cross-CN
	// kill requests that a catalog transaction rollback cannot undo.
	for _, account := range pastExistsAccount {
		accountID := uint32(account.accountId)
		targetID, exists := currentIDs[account.accountName]
		if !exists || targetID != accountID {
			if err = preflightRecreatedSubscriber(ctx, bh, snapshotTs, accountID); err != nil {
				return err
			}
		}
		if err = preflightRestoreAccountMetadata(ctx, bh, snapshotTs, accountID, targetID, exists); err != nil {
			return err
		}
		if err = preflightLogicalRestoreAccountFromTS(
			ctx, ses.GetService(), bh, snapshotTs, accountID, accountID,
		); err != nil {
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

	// drop account
	for _, account := range toDropAccount {
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to drop account: %v, account id: %d", snapshotName, account.accountName, account.accountId))
		err = dropExistsAccount(ctx, ses, bh, snapshotName, account)
		if err != nil {
			return err
		}
		markMongoDBAccountForRetirement(retiredMongoDBAccountIDs, uint32(account.accountId))
	}

	// Account creation owns and commits its transaction. Finish all account
	// creation before restoring any objects so deferred admission records never
	// outlive the database locks that establish their private catalog contents.
	// restore droped accounts

	for _, account := range dropedAccounts {
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] cluster restore start to restore droped account: %v, account id: %d", snapshotName, account.accountName, account.accountId))

		// create dropped account
		err = createDroppedAccount(ctx, ses, bh, snapshotName, account)
		if err != nil {
			return err
		}
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] create account %v  success", snapshotName, account.accountName))

	}

	if err = ensureRestoreObjectTxn(ctx, bh, tree.RESTORELEVELCLUSTER); err != nil {
		return err
	}

	// get restore accounts exists in snapshot
	// restore to each account
	for _, account := range toRestoreAccount {
		isNeedToCleanToDatabase = true
		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] cluster restore start to restore account: %v, account id: %d", snapshotName, account.accountName, account.accountId))
		// the account id may change
		var newAccountId uint32
		newAccountId, err = getAccountId(ctx, bh, account.accountName)
		if err != nil {
			return err
		}

		if err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, account, uint64(newAccountId), &subscriptions, isNeedToCleanToDatabase); err != nil {
			return err
		}
		catalogRestores = append(catalogRestores, catalogRestoreAccountPair{
			sourceAccount: uint32(account.accountId),
			targetAccount: newAccountId,
		})
		markMongoDBAccountForRetirement(retiredMongoDBAccountIDs, newAccountId)

		getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] restore account: %v, account id: %d success", snapshotName, account.accountName, account.accountId))
	}

	// Restore the newly created accounts in the same object transaction.
	for _, account := range dropedAccounts {
		// restore to account
		// 1.0 get new create Account id
		var newAccountId uint32
		newAccountId, err = getAccountId(ctx, bh, account.accountName)
		if err != nil {
			return err
		}

		isNeedToCleanToDatabase = false

		// 2.0 restore droped account to new account
		err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, account, uint64(newAccountId), &subscriptions, isNeedToCleanToDatabase)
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
	// The restored subscription databases depend on publication catalog rows,
	// but their database-name locks must be acquired before publication admission.
	subDBs := subscriptions.databases
	slices.SortFunc(subDBs, func(a, b *subDbRestoreRecord) int {
		if a.targetAccount < b.targetAccount {
			return -1
		}
		if a.targetAccount > b.targetAccount {
			return 1
		}
		return strings.Compare(a.dbName, b.dbName)
	})
	for _, subDB := range subDBs {
		if err = lockDatabaseCatalogRow(ctx, ses, bh, subDB.targetAccount, subDB.dbName, lock.LockMode_Exclusive); err != nil {
			return err
		}
	}
	if err = restorePubsWithSnapshotName(ctx, ses.GetService(), bh, snapshotName, snapshotTs); err != nil {
		return err
	}
	for _, subDb := range subDBs {
		if err = restoreToSubDb(ctx, ses.GetService(), bh, snapshotName, subDb); err != nil {
			return err
		}
	}
	for _, replay := range subscriptions.replayViews {
		if err = replay(); err != nil {
			return err
		}
	}
	for _, account := range catalogRestores {
		if err = restoreSystemCatalogsAfterObjects(
			ctx,
			ses.GetService(),
			bh,
			snapshotTs,
			account.sourceAccount,
			account.targetAccount,
		); err != nil {
			return err
		}
	}
	if err = seedMissingViewMetadataAfterCatalogReset(ctx, ses, bh); err != nil {
		return err
	}

	// All accounts and subscriptions share one batch. Both snapshot and
	// PITR cluster restores must verify it before the transaction can commit.
	return verifyRestoredSchema(ctx, ses, bh)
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

	err = restoreAccountUsingClusterSnapshotToNew(ctx, ses, bh, snapshotName, snapshotTs, *ar, uint64(toAccountId), nil, isNeedToCleanToDatabase)
	if err != nil {
		return err
	}
	if err = reconcileAccountViewMetadata(ctx, ses, bh, toAccountId); err != nil {
		return err
	}
	if toAccountId == catalog.System_Account {
		if err = seedMissingViewMetadataAfterCatalogReset(ctx, ses, bh); err != nil {
			return err
		}
	}
	return err
}

func seedMissingViewMetadataAfterCatalogReset(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) error {
	enabled, err := prepareViewMetadataMutation(ctx, bh, ses.GetService())
	if err != nil || !enabled {
		return err
	}
	systemCtx := process.WithSystemCTELimits(defines.AttachAccountId(ctx, catalog.System_Account))
	return bh.Exec(systemCtx, compile.SeedMissingViewMetadataSQL(uint64(time.Now().UnixNano())))
}

func invalidateAccountViewMetadata(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
) error {
	enabled, err := prepareViewMetadataMutation(ctx, bh, ses.GetService())
	if err != nil || !enabled {
		return err
	}
	return invalidateAccountViewMetadataEnabled(ctx, bh, accountID)
}

func invalidateAccountViewMetadataEnabled(
	ctx context.Context,
	bh BackgroundExec,
	accountID uint32,
) error {
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	if err := lockViewMetadataLifecycle(systemCtx, bh); err != nil {
		return err
	}
	return bh.Exec(process.WithSystemCTELimits(systemCtx),
		compile.AccountViewMetadataInvalidationSQL(accountID, uint64(time.Now().UnixNano())))
}

func reconcileAccountViewMetadata(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	accountID uint32,
) error {
	enabled, err := prepareViewMetadataMutation(ctx, bh, ses.GetService())
	if err != nil || !enabled {
		return err
	}
	return reconcileAccountViewMetadataEnabled(ctx, bh, accountID)
}

func reconcileAccountViewMetadataEnabled(
	ctx context.Context,
	bh BackgroundExec,
	accountID uint32,
) error {
	systemCtx := process.WithSystemCTELimits(defines.AttachAccountId(ctx, catalog.System_Account))
	if err := lockViewMetadataLifecycle(systemCtx, bh); err != nil {
		return err
	}
	for _, sql := range compile.ReconcileAccountViewMetadataSQL(accountID, uint64(time.Now().UnixNano())) {
		if err := bh.Exec(systemCtx, sql); err != nil {
			return err
		}
	}
	return nil
}

func lockViewMetadataLifecycle(ctx context.Context, bh BackgroundExec) error {
	// The gates are global catalog rows; mo_feature_registry exists only in sys.
	// Change resolution for these reads without changing the caller's transaction.
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	return catalog.LockViewMetadataLifecycle(func(sql string) error {
		return bh.Exec(systemCtx, sql)
	})
}

func lockViewMetadataLifecycleShared(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) error {
	// Account creation observes the global lifecycle state but writes only its
	// own marker, so it shares both gates with other account creations. Acquire
	// the physical rows locally before running the verification SELECTs: an old
	// remote pipeline may drop new statement metadata, but it can only re-enter
	// this transaction's already admitted generation.
	if err := acquireAccountLifecycleSharedGates(
		ctx,
		ses,
		bh,
		accountLifecycleSnapshotGate,
		accountLifecycleViewGate,
	); err != nil {
		return err
	}
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	return catalog.LockViewMetadataLifecycleShared(func(sql string) error {
		return bh.Exec(systemCtx, sql)
	})
}

func lockSnapshotLifecycleShared(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
) error {
	// The SNAPSHOT gate is a global catalog row and must be resolved in sys.
	// Perform owner-atomic writer-fair admission before the SQL pipeline.
	if err := acquireAccountLifecycleSharedGates(
		ctx,
		ses,
		bh,
		accountLifecycleSnapshotGate,
	); err != nil {
		return err
	}
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	return bh.Exec(systemCtx, catalog.SnapshotLifecycleSharedGateSQL)
}

func prepareViewMetadataMutation(
	ctx context.Context,
	bh BackgroundExec,
	serviceID string,
) (bool, error) {
	if compile.ViewMetadataRefreshEnabled(serviceID) {
		return true, nil
	}
	systemCtx := process.WithSystemCTELimits(defines.AttachAccountId(ctx, catalog.System_Account))
	for _, sql := range compile.ViewMetadataRequireRevalidationSQL() {
		if err := bh.Exec(systemCtx, sql); err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNoSuchTable) || moerr.IsMoErrCode(err, moerr.ErrBadDB) {
				return false, nil
			}
			return false, err
		}
	}
	return false, nil
}

func createDroppedAccount(ctx context.Context, ses *Session, bh BackgroundExec, snapshotName string, account accountRecord) (err error) {
	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to re-create dropped account: %v, account id: %d", snapshotName, account.accountName, account.accountId))

	createAccountSql := makeCreateAccountSqlByAccountRecord(account)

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
	err = InitGeneralTenant(ctx, bh, ses, stmt)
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

func restoreAccountUsingClusterSnapshotToNew(ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	account accountRecord,
	toAccountId uint64,
	subscriptions *clusterSubscriptionRestore,
	isNeedToCleanToDatabase bool,
) (err error) {

	// Creating a missing account commits its own transaction. Restore objects
	// and the deferred admission checks in a single new transaction afterwards.
	if err = ensureRestoreObjectTxn(ctx, bh, tree.RESTORELEVELACCOUNT); err != nil {
		return err
	}

	getLogger(ses.GetService()).Debug(fmt.Sprintf("[%s] start to restore dropped account: %v, account id: %d to new account id: %d, restore timestamp: %d", snapshotName, account.accountName, account.accountId, toAccountId, snapshotTs))
	fromAccount := account.accountId
	ownershipCtx, err := prepareRestoreOwnership(ctx, bh, snapshotTs, uint32(fromAccount), uint32(toAccountId), "", "", nil)
	if err != nil {
		return err
	}
	ctx = ownershipCtx

	isRestoreCluster := subscriptions != nil
	var subDbToRestore map[string]*subDbRestoreRecord
	if isRestoreCluster {
		subDbToRestore = make(map[string]*subDbRestoreRecord)
	}
	var accountPubs []*pubsub.PubInfo
	if !isRestoreCluster {
		accountPubs, err = prepareAccountPublicationRestore(ctx, bh, uint32(fromAccount), uint32(toAccountId), snapshotTs)
		if err != nil {
			return err
		}
	}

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

	if err = restorePropertyGraphs(ctx, bh, snapshotTs, uint32(fromAccount), uint32(toAccountId), ""); err != nil {
		return err
	}

	// Keep ordinary views available for publication validation. A local
	// view over a subscription (and views above it) must wait for CREATE
	// DATABASE ... FROM ... PUBLICATION, even if its publisher is restored first.
	if len(subDbToRestore) > 0 {
		for _, db := range subDbToRestore {
			subscriptions.databases = append(subscriptions.databases, db)
		}
		if len(viewMap) > 0 {
			deferred := takeSubscriptionViews(ctx, viewMap, subDbToRestore, ses.GetTxnCompileCtx().GetLowerCaseTableNames())
			if len(deferred) > 0 {
				subscriptions.replayViews = append(subscriptions.replayViews, func() error {
					return restoreViewsFromTS(ctx, ses, bh, snapshotTs, uint32(fromAccount), uint32(toAccountId), deferred, account.accountName)
				})
			}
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
		pubReplayCtx := ctx
		if batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx); batch != nil && batch.HasEvolvedTables() {
			pubReplayCtx = withSchemaEvolutionExclusiveAdmission(pubReplayCtx)
		}
		if err = createPubs(pubReplayCtx, ses.GetService(), bh, snapshotName, snapshotTs, accountPubs, publicationOmittedViews(viewMap)); err != nil {
			return err
		}
		if err = restoreSystemCatalogsAfterObjects(
			ctx,
			ses.GetService(),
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

// newSnapshotRestoreTempPassword returns a CSPRNG-generated one-shot
// password for the account bootstrap performed inside the snapshot/PITR
// restore pipeline. The catalog (mo_account) stores no password material, so
// a dropped account is first re-created with this temporary password and the
// real credentials land later when the snapshot's mo_user rows are restored.
// #30752: the previous constant "111" was the shipped factory default of
// every MatrixOne instance, making the restored account loginable with a
// widely-known credential for the whole restore window — and leaving a
// permanent backdoor admin whenever the restore failed after the account
// creation step. The random value is never logged, never returned to any
// client, and never leaves the pipeline in plaintext.
// snapshotRestoreRandRead exists so tests can exercise the entropy-failure
// branch; in production it is always crypto/rand.Read.
var snapshotRestoreRandRead = cryptorand.Read

func newSnapshotRestoreTempPassword() (string, error) {
	var buf [24]byte
	if _, err := snapshotRestoreRandRead(buf[:]); err != nil {
		return "", moerr.NewInternalErrorNoCtxf("generate snapshot restore temp password: %v", err)
	}
	// 48 lowercase hex characters: safe to embed in a single-quoted SQL
	// literal, and 192 bits of entropy make it unguessable.
	return hex.EncodeToString(buf[:]), nil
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

			account.pwd, err = newSnapshotRestoreTempPassword()
			if err != nil {
				return nil, err
			}

			accounts = append(accounts, account)
		}
	}
	return
}

func getSnapshotPlanWithSharedBh(ctx context.Context, bh BackgroundExec, fromAccountId uint32, snapshotName string) (snapshot *pbplan.Snapshot, err error) {
	var record *snapshotRecord
	if record, err = resolveSnapshotRecord(ctx, bh, snapshotName); err != nil {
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

	if back, ok := bh.(*backExec); ok && back.backSes.GetTxnHandler().GetTxn() == nil {
		if err = bh.Exec(ctx, "begin;"); err != nil {
			return err
		}
	}

	var pubInfos []*pubsub.PubInfo
	if pubInfos, err = getAllPubInfosBySnapshotName(ctx, bh, snapshotName, restoreTs); err != nil {
		return
	}
	// Recreating a dropped account commits its own background transaction.
	// Publication replay must start a transaction before taking its database
	// lock, so the lock remains held through the publication catalog write.
	if len(pubInfos) > 0 {
		back := bh.(*backExec)
		if back.backSes.GetTxnHandler().GetTxn() == nil {
			if err = bh.Exec(ctx, "begin;"); err != nil {
				return err
			}
		}
	}

	if batch := compile.SchemaEvolutionDeferredBatchFromContext(ctx); batch != nil && batch.HasEvolvedTables() {
		ctx = withSchemaEvolutionExclusiveAdmission(ctx)
	}
	return createPubs(ctx, sid, bh, snapshotName, restoreTs, pubInfos, nil)
}

// createPub create pub after the database is created
func createPubs(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	snapshotTs int64,
	pubInfos []*pubsub.PubInfo,
	omittedViews map[restoreObjectName]struct{},
) (err error) {
	if len(pubInfos) == 0 {
		return nil
	}
	_, targetAccounts, err := getAccounts(ctx, bh, false)
	if err != nil {
		return err
	}
	principalMaps := make(map[catalogRestoreAccountPair]*catalogRestorePrincipalIdentityMap)
	var batch publicationReplayBatch

	for _, pubInfo := range pubInfos {
		targetAccount, ok := targetAccounts[pubInfo.PubAccountName]
		if !ok || targetAccount == nil || targetAccount.Id < 0 {
			return moerr.NewInternalErrorf(
				ctx,
				"cannot restore publication %s: target account %s does not exist",
				pubInfo.PubName,
				pubInfo.PubAccountName,
			)
		}
		accountPair := catalogRestoreAccountPair{
			sourceAccount: pubInfo.PubAccountId,
			targetAccount: uint32(targetAccount.Id),
		}
		principalMap, ok := principalMaps[accountPair]
		if !ok {
			principalMap, err = loadCatalogRestorePrincipalIdentityMap(&systemCatalogRestoreContext{
				ctx:           ctx,
				sid:           sid,
				bh:            bh,
				snapshotTS:    snapshotTs,
				sourceAccount: accountPair.sourceAccount,
				targetAccount: accountPair.targetAccount,
			})
			if err != nil {
				return err
			}
			principalMaps[accountPair] = principalMap
		}
		var identity publicationRestoreIdentity
		identity, err = resolvePublicationRestoreIdentity(ctx, pubInfo, targetAccounts, principalMap)
		if err != nil {
			return err
		}
		toCtx := defines.AttachAccount(ctx, identity.accountID, identity.userID, identity.roleID)
		getLogger(sid).Debug(fmt.Sprintf("[%s] recreate publication %s for database %s", snapshotName, pubInfo.PubName, pubInfo.DbName))
		// The CREATE statement carries the stable database name. createPublication
		// resolves it inside the target tenant and persists the current database
		// ID, so the historical PubInfo.DbId must not be replayed.
		err = createPublicationFromRestoreInfo(toCtx, bh, pubInfo, snapshotTs, omittedViews, &batch)
		if err != nil {
			return
		}
	}
	return batch.write(ctx, bh)
}

func findSnapshotSubscriptionToRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	snapshotName string,
	subName string,
	timestampTs int64,
) (*pubsub.SubInfo, *pubsub.PubInfo, error) {
	getLogger(sid).Debug(fmt.Sprintf("[%s] start to check pub exist or not", snapshotName))
	subInfos, err := getSubInfosFromSubWithSnapshot(ctx, sid, bh, snapshotName, subName, timestampTs)
	if err != nil {
		return nil, nil, err
	}
	if len(subInfos) == 0 {
		return nil, nil, moerr.NewInternalErrorf(ctx, "there is no subscription for database %s", subName)
	}

	sub := subInfos[0]
	pub, err := lookupSubscriptionPublication(ctx, sid, bh, sub.PubAccountName, sub.PubName)
	if err != nil {
		return nil, nil, err
	}
	return sub, pub, nil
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
		sql += fmt.Sprintf(" and sub_name = '%s'", sanitizeSQLInput(subName))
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

// lookupSnapshotSubscriptionPublication reads the publisher recorded by the
// historical alias from the same catalog snapshot as the subscription row.
func lookupSnapshotSubscriptionPublication(
	ctx context.Context, bh BackgroundExec, sub *pubsub.SubInfo, ts int64,
) (*pubsub.PubInfo, error) {
	if ts <= 0 {
		return nil, nil
	}
	sql := getAllPubInfoSql + fmt.Sprintf(" {MO_TS = %d} where account_id = %d and pub_name = '%s'",
		ts, uint32(sub.PubAccountId), sanitizeSQLInput(sub.PubName))
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, publicationCatalogProjection(systemCtx, bh, sql, ts)); err != nil {
		return nil, err
	}
	results, err := getResultSet(systemCtx, bh)
	if err != nil {
		return nil, err
	}
	publications, err := extractPubInfosFromExecResult(systemCtx, results)
	if err != nil || len(publications) == 0 {
		return nil, err
	}
	return publications[0], nil
}

func lookupSubscriptionPublication(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pubAccountName, pubName string,
) (*pubsub.PubInfo, error) {
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	sql, err := getSqlForAccountIdAndStatus(systemCtx, pubAccountName, true)
	if err != nil {
		return nil, err
	}

	getLogger(sid).Debug(fmt.Sprintf("check subscription %s exist or not: get account id sql: %s", pubName, sql))
	bh.ClearExecResultSet()
	if err = bh.Exec(systemCtx, sql); err != nil {
		return nil, err
	}
	results, err := getResultSet(systemCtx, bh)
	if err != nil || !execResultArrayHasData(results) {
		return nil, err
	}
	accountID, err := results[0].GetInt64(systemCtx, 0, 0)
	if err != nil {
		return nil, err
	}
	return getPubInfo(defines.AttachAccountId(ctx, uint32(accountID)), bh, pubName)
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
		if account.pwd, err = newSnapshotRestoreTempPassword(); err != nil {
			return &accountRecord{}, err
		}
		return &account, nil
	}

	return &accountRecord{}, moerr.NewInternalErrorf(ctx, "no such account, snapshot name: %v, ts: %v", snapshotName, ts)
}

func getAccountFromPublication(ctx context.Context, bh BackgroundExec, pubAccountName string, pubName string, currentAccount string) (accountID uint64, accountName string, err error) {
	return resolveAccountFromPublication(ctx, bh, pubAccountName, pubName, currentAccount, false)
}

func lockAccountFromPublication(ctx context.Context, bh BackgroundExec, pubAccountName string, pubName string, currentAccount string, currentAccountID uint32) (accountID uint64, accountName string, err error) {
	// DROP/CREATE ACCOUNT shares the outer SNAPSHOT gate with snapshot DDL.
	// Match the authenticated session's generation after that gate: a retired
	// session must not inherit a recreated account's publication membership.
	if err = checkPublicationSubscriberGeneration(ctx, bh, currentAccount, currentAccountID); err != nil {
		return 0, "", err
	}
	return resolveAccountFromPublication(ctx, bh, pubAccountName, pubName, currentAccount, true)
}

func checkPublicationSubscriberGeneration(ctx context.Context, bh BackgroundExec, currentAccount string, currentAccountID uint32) error {
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	query := fmt.Sprintf("select account_id from mo_catalog.mo_account where account_name = '%s'", strings.ReplaceAll(currentAccount, "'", "''"))
	if err := bh.Exec(systemCtx, query); err != nil {
		return err
	}
	results, readErr := getResultSet(systemCtx, bh)
	if readErr != nil {
		return readErr
	}
	if !execResultArrayHasData(results) {
		return moerr.NewInternalErrorf(ctx, "account %s session is no longer active", currentAccount)
	}
	liveID, readErr := results[0].GetUint64(systemCtx, 0, 0)
	if readErr != nil {
		return readErr
	}
	if liveID != uint64(currentAccountID) {
		return moerr.NewInternalErrorf(ctx, "account %s session is no longer active", currentAccount)
	}
	return nil
}

func checkSnapshotPublicationCoverage(
	ctx context.Context, bh BackgroundExec, publisherID uint32,
	publisherName, publicationName, subscriberName, databaseName, tableName string,
	databaseID uint64,
) error {
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(
		"select account_name, database_name, database_id, table_list, account_list from mo_catalog.mo_pubs where account_id = %d and pub_name = '%s'",
		publisherID, strings.ReplaceAll(publicationName, "'", "''"),
	)
	if scope, definition := publicationCatalogColumns(ctx, bh, 0); scope != "" {
		sql = strings.Replace(sql, "table_list, account_list", "table_list, account_list, "+scope+", "+definition, 1)
	}

	bh.ClearExecResultSet()
	if err := bh.Exec(systemCtx, sql); err != nil {
		return err
	}
	results, err := getResultSet(systemCtx, bh)
	if err != nil {
		return err
	}
	if len(results) != 1 || results[0].GetRowCount() != 1 {
		return moerr.NewInternalError(ctx, "snapshot publication is missing or ambiguous")
	}
	row := results[0]
	if row.GetColumnCount() >= 7 {
		scope, scopeErr := row.GetUint64(systemCtx, 0, 5)
		empty, defErr := row.ColumnIsNull(systemCtx, 0, 6)
		if scopeErr != nil || defErr != nil || scope != pubsub.PublicationScopeTables || !empty {
			return moerr.NewNotSupported(ctx, "physical coverage of a query publication")
		}
	}

	account, err := row.GetString(systemCtx, 0, 0)
	if err != nil {
		return err
	}
	pubDatabase, err := row.GetString(systemCtx, 0, 1)
	if err != nil {
		return err
	}
	pubDatabaseID, err := row.GetUint64(systemCtx, 0, 2)
	if err != nil {
		return err
	}
	tables, err := row.GetString(systemCtx, 0, 3)
	if err != nil {
		return err
	}
	subscribers, err := row.GetString(systemCtx, 0, 4)
	if err != nil {
		return err
	}
	if account != publisherName || !(&pubsub.PubInfo{SubAccountsStr: subscribers}).InSubAccounts(subscriberName) ||
		!((pubDatabase == pubsub.TableAll && pubDatabaseID == 0) ||
			(pubDatabase == databaseName && pubDatabaseID == databaseID)) ||
		(tables != pubsub.TableAll && (tableName == "" ||
			!slices.Contains(strings.Split(tables, pubsub.Sep), tableName))) {
		return moerr.NewInternalError(ctx, "snapshot target is outside current publication coverage")
	}
	return nil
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
