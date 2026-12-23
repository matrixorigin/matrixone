// Copyright 2021 Matrix Origin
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
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/publication"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/lockop"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// sanitizeSQLInput escapes a string for safe SQL interpolation WITHOUT wrapping in quotes.
// This differs from escapeSQLString() in rewrite_rule.go which adds surrounding quotes.
func sanitizeSQLInput(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, "'", "''")
	return s
}

const (
	// account
	getAccountIdNamesSql = "select account_id, account_name, status, version, suspended_time from mo_catalog.mo_account where 1=1"
	// pub
	insertIntoMoPubsFormat         = `insert into mo_catalog.mo_pubs (account_id, account_name, pub_name, database_name, database_id, all_table, table_list, account_list, created_time, owner, creator, comment) values (%d, '%s', '%s', '%s', %d, %t, '%s', '%s', now(), %d, %d, '%s');`
	getAllPubInfoSql               = "select account_id, account_name, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment from mo_catalog.mo_pubs"
	getPubInfoSqlOld               = "select account_id, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment from mo_catalog.mo_pubs where account_id = %d"
	getPubInfoSql                  = getAllPubInfoSql + " where account_id = %d"
	updatePubInfoFormat            = `update mo_catalog.mo_pubs set account_list = '%s', comment = '%s', database_name = '%s', database_id = %d, update_time = now(), table_list = '%s' where account_id = %d and pub_name = '%s';`
	updatePubInfoAccountListFormat = `update mo_catalog.mo_pubs set account_list = '%s' where account_id = %d and pub_name = '%s';`
	dropPubFormat                  = `delete from mo_catalog.mo_pubs where account_id = %d and pub_name = '%s';`
	getDbPubCountFormat            = `select count(1) from mo_catalog.mo_pubs where account_id = %d and database_name = '%s';`
	// sub
	insertIntoMoSubsFormat                  = "insert into mo_catalog.mo_subs (sub_account_id, sub_account_name, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status) values (%d, '%s', %d, '%s', '%s', '%s', '%s', now(), '%s', %d)"
	batchInsertIntoMoSubsFormat             = "insert into mo_catalog.mo_subs (sub_account_id, sub_account_name, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status) values %s"
	batchUpdateMoSubsFormat                 = "update mo_catalog.mo_subs set pub_database='%s', pub_tables='%s', pub_time=now(), pub_comment='%s', status=%d where pub_account_name = '%s' and pub_name = '%s' and sub_account_id in (%s)"
	batchDeleteMoSubsFormat                 = "delete from mo_catalog.mo_subs where pub_account_name = '%s' and pub_name = '%s' and sub_account_id in (%s)"
	getSubsSqlOld                           = "select sub_account_id, sub_name, sub_time, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status from mo_catalog.mo_subs where 1=1"
	getSubsSql                              = "select sub_account_id, sub_account_name, sub_name, sub_time, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status from mo_catalog.mo_subs where 1=1"
	deleteMoSubsRecordsBySubAccountIdFormat = "delete from mo_catalog.mo_subs where sub_account_id = %d"
	// database
	getDbIdAndTypFormat            = `select dat_id,dat_type from mo_catalog.mo_database where datname = '%s' and account_id = %d;`
	getDbAccountIdAndTypByIdFormat = `select account_id,dat_type from mo_catalog.mo_database where dat_id = %d and datname = '%s';`
)

// publicationShowResultColumns is shared by PREPARE metadata and execution.
// Return fresh definitions so metadata consumers cannot mutate another query.
func publicationShowResultColumns(stmt tree.Statement) []*plan.ColDef {
	var columns []*plan.ColDef
	switch stmt.(type) {
	case *tree.ShowPublications:
		columns = []*plan.ColDef{
			{Name: "publication", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "database", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "tables", Typ: plan.Type{Id: int32(types.T_text)}},
			{Name: "sub_account", Typ: plan.Type{Id: int32(types.T_text)}},
			{Name: "subscribed_accounts", Typ: plan.Type{Id: int32(types.T_text)}},
			{Name: "create_time", Typ: plan.Type{Id: int32(types.T_timestamp)}},
			{Name: "update_time", Typ: plan.Type{Id: int32(types.T_timestamp)}},
			{Name: "comments", Typ: plan.Type{Id: int32(types.T_text)}},
		}
	case *tree.ShowPublicationCoverage:
		columns = []*plan.ColDef{
			{Name: "Database", Typ: plan.Type{Id: int32(types.T_varchar)}},
			{Name: "Table", Typ: plan.Type{Id: int32(types.T_varchar)}},
		}
	}
	for _, column := range columns {
		column.OriginName = column.Name
	}
	return columns
}

var (
	showSubscriptionsOutputColumns = [9]Column{
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_name",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_account",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_database",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_tables",
				columnType: defines.MYSQL_TYPE_TEXT,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_comment",
				columnType: defines.MYSQL_TYPE_TEXT,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "pub_time",
				columnType: defines.MYSQL_TYPE_TIMESTAMP,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "sub_name",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "sub_time",
				columnType: defines.MYSQL_TYPE_TIMESTAMP,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "status",
				columnType: defines.MYSQL_TYPE_TINY,
			},
		},
	}

	showCcprSubscriptionsOutputColumns = [7]Column{
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "task_id",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "database_name",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "table_name",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "sync_level",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "state",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "error_message",
				columnType: defines.MYSQL_TYPE_VARCHAR,
			},
		},
		&MysqlColumn{
			ColumnImpl: ColumnImpl{
				name:       "watermark",
				columnType: defines.MYSQL_TYPE_TIMESTAMP,
			},
		},
	}
)

// Bound only the wait for remote lock cleanup. The lock service retains locks
// until their owners acknowledge the already-decided transaction outcome.
const publicationTxnUnlockWait = time.Second

func doCreatePublication(ctx context.Context, ses *Session, cp *tree.CreatePublication) (err error) {
	start := time.Now()
	defer func() {
		v2.CreatePubHistogram.Observe(time.Since(start).Seconds())
	}()

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{
		forcePessimisticRC: true,
		internalExecution:  true,
		txnUnlockWait:      publicationTxnUnlockWait,
	})
	defer bh.Close()

	tenantInfo := ses.GetTenantInfo()
	if !tenantInfo.IsAdminRole() {
		return moerr.NewInternalError(ctx, "only admin can create publication")
	}

	lowerCaseTableNames, err := publicationSessionLowerCaseTableNames(ctx, ses)
	if err != nil {
		return
	}

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	ctx = defines.AttachAccount(ctx, tenantInfo.TenantID, tenantInfo.GetUserID(), tenantInfo.GetDefaultRoleID())
	return createPublication(ctx, bh, cp, lowerCaseTableNames)
}

// publicationCreateValidatesTableScope reports whether createPublication runs
// validatePublicationTableScope for this CREATE: only a non-account-level
// publication that names an explicit table list certifies its views' relation
// dependencies under the caller-provided lower_case_table_names mode.
// Account-level publications (DATABASE *) reject tables outright and TABLE *
// selects every relation of the database by construction, so neither reaches
// scope validation and neither consumes a mode. Replay callers (PITR and
// snapshot restore) resolve the replay executor's mode only when this
// predicate holds, so replaying a publication that certifies nothing cannot
// be refused by a replay executor unable to name a mode it would never use.
func publicationCreateValidatesTableScope(cp *tree.CreatePublication) bool {
	return len(cp.Table) > 0 &&
		string(cp.Database) != pubsub.TableAll &&
		!pubTablesAllSelected(cp.Table)
}

// createPublication creates a publication, bh should be in a transaction
func createPublication(ctx context.Context, bh BackgroundExec, cp *tree.CreatePublication, sessionLowerCaseTableNames int64) (err error) {
	return createPublicationWithTableSelection(ctx, bh, cp, cp.Query == nil && len(cp.Table) == 0, sessionLowerCaseTableNames)
}

// Public CREATE retains the omitted-TABLE-means-ALL contract. Restore also
// admits an explicit empty selection left by DROP TABLE, without widening it
// to ALL or bypassing the usual database/account checks and subscriber updates.
func createPublicationWithTableSelection(ctx context.Context, bh BackgroundExec, cp *tree.CreatePublication, allTables bool, sessionLowerCaseTableNames int64) error {
	return preparePublicationCreate(ctx, bh, cp, allTables, sessionLowerCaseTableNames, nil, nil)
}

func preparePublicationCreate(
	ctx context.Context, bh BackgroundExec, cp *tree.CreatePublication, allTables bool, sessionLowerCaseTableNames int64,
	batch *publicationReplayBatch, queryReplay *pubsub.QueryPublicationDefinition,
) (err error) {
	var (
		sql             string
		dbId            uint64
		dbType          string
		accountNamesStr string
	)

	accIdInfoMap, accNameInfoMap, err := getAccounts(ctx, bh, false)
	if err != nil {
		return
	}
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	accountInfo, ok := accIdInfoMap[int32(accountId)]
	if !ok || accountInfo == nil {
		return moerr.NewInternalErrorf(ctx, "account %d does not exist", accountId)
	}
	accountName := accountInfo.Name
	// delete current tenant
	delete(accIdInfoMap, int32(accountId))

	// Check if trying to publish to self (before validating other accounts)
	if !cp.AccountsSet.All {
		for _, acc := range cp.AccountsSet.SetAccounts {
			if string(acc) == accountName {
				return moerr.NewInternalError(ctx, "can't publish to self")
			}
		}
	}

	var subAccounts map[int32]*pubsub.AccountInfo
	if cp.AccountsSet.All {
		if accountId != sysAccountID && !pubsub.CanPubToAll(accountName, getPu(bh.Service()).SV.PubAllAccounts) {
			return moerr.NewInternalError(ctx, "only sys account and authorized normal accounts can publish to all accounts")
		}
		subAccounts = accIdInfoMap
		accountNamesStr = pubsub.AccountAll
	} else {
		if subAccounts, err = getSetAccounts(ctx, cp.AccountsSet.SetAccounts, accNameInfoMap, accountName); err != nil {
			return err
		}
		accountNamesStr = pubsub.JoinAccounts(subAccounts)
	}

	pubName := string(cp.Name)
	var skippedRecipientLocks bool
	if cp.IfNotExists {
		// Use the early lookup only to avoid locking recipients for a no-op.
		pub, err := getPubInfo(ctx, bh, pubName)
		if err != nil {
			return err
		}
		skippedRecipientLocks = pub != nil
	}
	if !skippedRecipientLocks {
		if err = lockPublicationTargetAccounts(ctx, bh, subAccounts, cp.AccountsSet.All); err != nil {
			return err
		}
	}
	if cp.Query != nil && skippedRecipientLocks {
		pub, lookupErr := getPubInfo(ctx, bh, pubName)
		if lookupErr != nil || pub != nil {
			return lookupErr
		}
		return moerr.NewTxnNeedRetry(ctx)
	}

	dbName := string(cp.Database)
	comment := cp.Comment

	// Check if this is account level publication (DATABASE *)
	isAccountLevel := dbName == pubsub.TableAll

	if cp.Query != nil && (isAccountLevel || len(cp.Table) != 0) {
		return moerr.NewInvalidInput(ctx, "QUERY requires one named database")
	}

	// For account level publication, skip database validation
	if !isAccountLevel {
		if _, ok := sysDatabases[dbName]; ok {
			err = moerr.NewInternalErrorf(ctx, "Unknown database name '%s', not support publishing system database", dbName)
			return
		}

		targetAccountIDs := make([]uint32, 0, len(cp.AccountsSet.SetAccounts))
		if !cp.AccountsSet.All {
			for _, accName := range cp.AccountsSet.SetAccounts {
				if accInfo, ok := accNameInfoMap[string(accName)]; ok {
					targetAccountIDs = append(targetAccountIDs, uint32(accInfo.Id))
				}
			}
		}

		if cp.Query != nil {
			dbId, _, err = getDbIdAndTypeForAccount(ctx, bh, dbName, accountId)
		} else {
			ctx, dbId, _, err = resolvePublicationDatabaseByName(ctx, bh, dbName, targetAccountIDs)
		}
		if err != nil {
			return
		}
		if dbType, err = lockPublicationDatabase(ctx, bh, dbName, dbId); err != nil {
			return
		}
		if !isUserDatabaseType(dbType, currentProtocolVersionForService(bh.Service())) {
			return moerr.NewInternalErrorf(ctx, "database '%s' is not a user database", cp.Database)
		}
	} else {
		// Account level publication: dbId is 0 (special value for account level)
		dbId = 0
	}

	tablesStr := pubsub.TableAll
	if cp.Query != nil {
		tablesStr = ""
	} else if !allTables {
		if isAccountLevel {
			// Account level publication cannot specify tables
			err = moerr.NewInternalErrorf(ctx, "account level publication (DATABASE *) cannot specify tables")
			return
		}
		if pubTablesAllSelected(cp.Table) {
			// TABLE * selects every relation of the database, so every view
			// dependency is inside the publication scope by construction.
			tablesStr = pubsub.TableAll
		} else {
			var tableNames []string
			if tableNames, err = resolvePubTableNames(ctx, bh, dbName, cp.Table); err != nil {
				return
			}
			targetAccountIDs := publicationTargetAccountIDs(subAccounts)
			if cp.AccountsSet.All {
				// ACCOUNT ALL includes accounts created after the publication;
				// judge system-relation availability for a general subscriber.
				targetAccountIDs = []uint32{publicationTargetAnyGeneralAccount}
			}
			if err = validatePublicationTableScope(ctx, bh, dbName, tableNames, targetAccountIDs, sessionLowerCaseTableNames); err != nil {
				return
			}
			tablesStr = strings.Join(tableNames, pubsub.Sep)
		}
	}

	sql, err = getSqlForInsertIntoMoPubs(ctx, accountId, accountName, pubName, dbName, dbId, allTables, tablesStr, accountNamesStr, comment, true)
	if err != nil {
		return
	}

	if cp.IfNotExists {
		// Source validation can observe newer commits and switch to the source
		// account. Decide the no-op now, using the publisher's namespace.
		pub, err := getPubInfo(defines.AttachAccountId(ctx, accountId), bh, pubName)
		if err != nil {
			return err
		}
		if pub != nil {
			return nil
		}
		if skippedRecipientLocks {
			// The original publication disappeared. Restart to lock recipients
			// before the source database, as on every grant-writing path.
			return moerr.NewTxnNeedRetry(ctx)
		}
	}

	var (
		querySes  FeSession
		queryMeta *plan.SubscriptionMeta
		queryDef  *pubsub.QueryPublicationDefinition
	)
	if cp.Query != nil {
		querySes = queryPublicationSessionFromExec(bh)
		if querySes == nil {
			return moerr.NewInternalError(ctx, "query publication binding requires a SQL transaction")
		}
		queryMeta = &plan.SubscriptionMeta{Name: pubName, DbName: dbName, AccountId: int32(accountId), QueryDatabaseId: dbId}
		if queryReplay != nil {
			queryDef = queryReplay
		} else {
			binding := InitTxnCompilerContext(dbName)
			binding.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: querySes})
			var mode string
			divPrecision := function.DefaultDivPrecisionIncrement
			if owner := upstreamUserSession(querySes); owner != nil {
				rawMode, _ := owner.GetSessionSysVar("sql_mode")
				mode, _ = rawMode.(string)
				rawPrecision, _ := owner.GetSessionSysVar("div_precision_increment")
				if value, ok := rawPrecision.(int64); ok {
					divPrecision = int32(value)
				}
			}
			var bindErr error
			queryDef, bindErr = plan2.BuildQueryPublicationDefinition(binding, plan2.DeepCopySelect(cp.Query), queryMeta, sessionLowerCaseTableNames, mode, divPrecision)
			if bindErr != nil {
				return bindErr
			}
		}
	}

	ifNotExists := cp.IfNotExists
	query := cp.Query
	if queryReplay != nil {
		// The replay verifier parses the frozen definition independently.
		query = nil
	}
	finish := func() error {
		return finishPublicationCreate(ctx, bh, ifNotExists, sql, accountId, accountName, pubName,
			dbId, dbName, tablesStr, comment, sessionLowerCaseTableNames, subAccounts, querySes, query, queryMeta, queryDef, queryReplay != nil)
	}
	if batch != nil {
		batch.add(queryMeta, queryDef, finish)
		return nil
	}
	if err = lockQueryPublicationSources(ctx, bh, queryMeta, queryDef); err != nil {
		return err
	}
	return finish()
}

func finishPublicationCreate(
	ctx context.Context, bh BackgroundExec, ifNotExists bool, sql string, accountId uint32,
	accountName, pubName string, dbId uint64, dbName, tablesStr, comment string, lowerCaseTableNames int64,
	subAccounts map[int32]*pubsub.AccountInfo,
	querySes FeSession, query *tree.Select, queryMeta *plan.SubscriptionMeta, queryDef *pubsub.QueryPublicationDefinition, replay bool,
) (err error) {
	if err = lockPublicationSchemaEvolution(ctx, bh); err != nil {
		return err
	}

	if queryDef != nil {
		var encoded []byte
		if replay {
			if err = verifyQueryPublicationForReplay(ctx, querySes, queryMeta, queryDef); err != nil {
				return err
			}
			encoded, err = pubsub.MarshalQueryPublication(queryDef)
			if err != nil {
				return err
			}
			if len(encoded) > pubsub.MaxStoredQueryPublicationDefinitionBytes {
				return moerr.NewInvalidInput(ctx, "query publication definition is too large")
			}
		} else {
			if err = verifyQueryPublicationForCreate(ctx, querySes, query, queryMeta, queryDef); err != nil {
				return err
			}
			encoded, err = pubsub.MarshalNewQueryPublication(queryDef)
			if err != nil {
				return err
			}
		}
		sql = strings.Replace(sql, "creator, comment) values", "creator, comment, scope_kind, query_definition) values", 1)
		sql = fmt.Sprintf("%s, %d, unhex('%s'));", strings.TrimSuffix(sql, ");"),
			pubsub.PublicationScopeQuery, hex.EncodeToString(encoded))
	} else {
		if err = rejectEvolvedPublicationTables(ctx, bh, accountId, dbId, dbName, tablesStr, lowerCaseTableNames); err != nil {
			return err
		}
	}

	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
		if ifNotExists && moerr.IsMoErrCode(err, moerr.ErrDuplicateEntry) {
			return nil
		}
		return
	}

	subInfos, err := getSubInfosFromPub(ctx, bh, accountName, pubName, false)
	if err != nil {
		return err
	}

	updateNotAuthSubAccounts := make([]int32, 0, len(subInfos))
	updateNormalSubAccounts := make([]int32, 0, len(subInfos))
	for subAccId, subInfo := range subInfos {
		if subInfo.Status != pubsub.SubStatusDeleted {
			err = moerr.NewInternalErrorf(ctx, "unexpected subInfo.Status, actual: %v, expect: %v", subInfo.Status, pubsub.SubStatusDeleted)
			return
		}

		if _, ok := subAccounts[subAccId]; !ok {
			// if it's recreated but not authed, update status -> not authorized
			updateNotAuthSubAccounts = append(updateNotAuthSubAccounts, subAccId)
		} else {
			// if it's recreated and authed, update status -> normal
			updateNormalSubAccounts = append(updateNormalSubAccounts, subAccId)
		}
	}

	if err = batchUpdateMoSubs(
		ctx, bh,
		dbName, tablesStr, comment,
		pubsub.SubStatusNotAuthorized,
		accountName, pubName,
		updateNotAuthSubAccounts,
	); err != nil {
		return
	}

	if err = batchUpdateMoSubs(
		ctx, bh,
		dbName, tablesStr, comment,
		pubsub.SubStatusNormal,
		accountName, pubName,
		updateNormalSubAccounts,
	); err != nil {
		return
	}

	insertSubAccounts := make([]int32, 0, len(subAccounts))
	for accId := range subAccounts {
		// if it's not existed, insert
		if _, ok := subInfos[accId]; !ok {
			insertSubAccounts = append(insertSubAccounts, accId)
		}
	}
	if err = batchInsertMoSubs(
		ctx, bh,
		int32(accountId), accountName,
		pubName, dbName, tablesStr, comment,
		insertSubAccounts, subAccounts,
	); err != nil {
		return
	}

	return
}

// Keep the recipient and physical source locks first. The shared admission
// lock is held by the background transaction through the catalog write.
var lockPublicationSchemaEvolution = func(ctx context.Context, bh BackgroundExec) error {
	locker, ok := bh.(catalogLockBackgroundExec)
	if !ok {
		return moerr.NewInternalError(ctx, "publication admission requires a native background executor")
	}
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	defer bh.ClearExecResultSet()
	err := locker.execWithProcessHook(systemCtx, catalog.SchemaEvolutionAdmissionSQL, func(ctx context.Context, proc *process.Process) error {
		// Cluster restore can already hold a covering mo_tables lock. Reuse
		// that protection without widening a normal publication's request.
		eng := proc.GetSessionInfo().StorageEngine
		db, err := eng.Database(ctx, catalog.MO_CATALOG, proc.GetTxnOperator())
		if err != nil {
			return err
		}
		rel, err := db.Relation(ctx, catalog.MO_TABLES, nil)
		if err != nil {
			return err
		}
		keys, err := cloneCatalogLockBatch(proc, catalog.System_Account, catalog.MO_CATALOG, catalog.MO_PUBS)
		if err != nil {
			return err
		}
		defer keys.Vecs[0].Free(proc.Mp())
		if useExclusiveSchemaEvolutionAdmission(ctx) {
			if err := lockop.LockRowsForSnapshotRefresh(eng, proc, rel, rel.GetTableID(ctx),
				keys, 0, *keys.Vecs[0].GetType(), lock.LockMode_Exclusive, lock.Sharding_None, catalog.System_Account); err != nil {
				return err
			}
		} else {
			if err := lockop.LockSharedRowsForSnapshotRefresh(eng, proc, rel, rel.GetTableID(ctx),
				keys, 0, *keys.Vecs[0].GetType(), catalog.System_Account); err != nil {
				return err
			}
		}
		if barrier, ok := eng.(engine.LogtailReadBarrier); ok {
			frontier, err := barrier.AcquireLogtailReadBarrier(ctx)
			if err != nil {
				return err
			}
			if ws := proc.GetTxnOperator().GetWorkspace(); ws != nil {
				if err := ws.AdvanceSnapshot(ctx, frontier); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	results, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if !execResultArrayHasData(results) {
		return moerr.NewInternalError(ctx, "schema evolution admission row is missing")
	}
	return nil
}

// lockAndRevalidatePublicationForAlter locks the target mo_pubs row and
// re-reads it after the schema-evolution admission wait (which can advance the
// RC snapshot). A concurrent DROP or ALTER during the wait must not leave
// orphaned mo_subs grants or overwrite newer publication fields.
func lockAndRevalidatePublicationForAlter(ctx context.Context, bh BackgroundExec, expected *pubsub.PubInfo) error {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	lockSQL := fmt.Sprintf(
		"select pub_name from mo_catalog.mo_pubs where account_id = %d and pub_name = '%s' for update",
		accountId, sanitizeSQLInput(expected.PubName),
	)
	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), lockSQL); err != nil {
		return err
	}
	bh.ClearExecResultSet()

	current, err := getPubInfo(ctx, bh, expected.PubName)
	if err != nil {
		return err
	}
	if current == nil {
		return moerr.NewInternalErrorf(ctx, "publication '%s' does not exist", expected.PubName)
	}
	if current.DbName != expected.DbName ||
		current.DbId != expected.DbId ||
		current.TablesStr != expected.TablesStr ||
		current.SubAccountsStr != expected.SubAccountsStr ||
		current.Comment != expected.Comment {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func doAlterPublication(ctx context.Context, ses *Session, ap *tree.AlterPublication) (err error) {
	start := time.Now()
	defer func() {
		v2.AlterPubHistogram.Observe(time.Since(start).Seconds())
	}()

	var (
		accountNamesStr string
		dbType          string
		sql             string
	)
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{
		forcePessimisticRC: true,
		internalExecution:  true,
		txnUnlockWait:      publicationTxnUnlockWait,
	})
	defer bh.Close()

	tenantInfo := ses.GetTenantInfo()
	if !tenantInfo.IsAdminRole() {
		return moerr.NewInternalError(ctx, "only admin can alter publication")
	}

	lowerCaseTableNames, err := publicationSessionLowerCaseTableNames(ctx, ses)
	if err != nil {
		return
	}

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	accIdInfoMap, accNameInfoMap, err := getAccounts(ctx, bh, false)
	if err != nil {
		return
	}
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	accountName := accIdInfoMap[int32(accountId)].Name
	// delete current tenant
	delete(accIdInfoMap, int32(accountId))

	pubName := string(ap.Name)
	pub, err := getPubInfo(ctx, bh, pubName)
	if err != nil {
		return
	}
	if pub == nil {
		err = moerr.NewInternalErrorf(ctx, "publication '%s' does not exist", pubName)
		return
	}
	if (pub.IsQuery() || pub.InvalidScope) && (ap.DbName != "" || len(ap.Table) > 0) {
		return moerr.NewNotSupported(ctx, "altering the source of a query publication")
	}
	if ap.AccountsSet != nil || ap.DbName != "" || len(ap.Table) > 0 {
		if err = invalidatePublicationViewMetadata(ctx, bh, ses.GetService(), pub); err != nil {
			return err
		}
	}

	// alter account
	var oldSubAccounts, newSubAccounts map[int32]*pubsub.AccountInfo
	if pub.SubAccountsStr == pubsub.AccountAll {
		oldSubAccounts = accIdInfoMap
		accountNamesStr = pubsub.AccountAll
	} else {
		oldSubAccounts = make(map[int32]*pubsub.AccountInfo)
		for _, accountName := range pub.GetSubAccountNames() {
			if accInfo, ok := accNameInfoMap[accountName]; ok {
				oldSubAccounts[accInfo.Id] = accInfo
			}
		}
		accountNamesStr = pubsub.JoinAccounts(oldSubAccounts)
	}
	newSubAccounts = oldSubAccounts

	if ap.AccountsSet != nil {
		switch {
		case ap.AccountsSet.All:
			if accountId != sysAccountID && !pubsub.CanPubToAll(accountName, getPu(ses.GetService()).SV.PubAllAccounts) {
				return moerr.NewInternalError(ctx, "only sys account and authorized normal accounts can publish to all accounts")
			}
			newSubAccounts = accIdInfoMap
			accountNamesStr = pubsub.AccountAll
		case len(ap.AccountsSet.SetAccounts) > 0:
			if newSubAccounts, err = getSetAccounts(ctx, ap.AccountsSet.SetAccounts, accNameInfoMap, accountName); err != nil {
				return
			}
			accountNamesStr = pubsub.JoinAccounts(newSubAccounts)
		case len(ap.AccountsSet.DropAccounts) > 0:
			if pub.SubAccountsStr == pubsub.AccountAll {
				err = moerr.NewInternalError(ctx, "cannot drop accounts from all account option")
				return
			}
			if newSubAccounts, err = getDropAccounts(ap.AccountsSet.DropAccounts, oldSubAccounts, accNameInfoMap); err != nil {
				return
			}
			accountNamesStr = pubsub.JoinAccounts(newSubAccounts)
		case len(ap.AccountsSet.AddAccounts) > 0:
			if pub.SubAccountsStr == pubsub.AccountAll {
				err = moerr.NewInternalError(ctx, "cannot add account from all account option")
				return
			}
			if newSubAccounts, err = getAddAccounts(ctx, ap.AccountsSet.AddAccounts, oldSubAccounts, accNameInfoMap, accountName); err != nil {
				return
			}
			accountNamesStr = pubsub.JoinAccounts(newSubAccounts)
		}
	}

	all := pub.SubAccountsStr == pubsub.AccountAll
	if ap.AccountsSet != nil {
		all = ap.AccountsSet.All
	}
	if err = lockPublicationTargetAccounts(ctx, bh, newSubAccounts, all); err != nil {
		return err
	}
	// alter comment
	comment := pub.Comment
	if ap.Comment != "" {
		comment = ap.Comment
	}

	// alter db
	dbName := pub.DbName
	if ap.DbName != "" {
		dbName = ap.DbName
	}
	databaseCtx := ctx
	var (
		dbId                     uint64
		queryAlterSes            FeSession
		queryAlterMeta           *plan.SubscriptionMeta
		queryAlterDef            *pubsub.QueryPublicationDefinition
		queryAlterPrePhysicalIDs map[string]uint64
		queryAlterPreHealthy     bool
	)
	if pub.IsQuery() || pub.InvalidScope {
		dbId = pub.DbId
		if alterQueryPublicationNeedsSourceValidation(pub, ap, accountNamesStr, newSubAccounts, oldSubAccounts) {
			if pub.InvalidScope {
				return moerr.NewInvalidInputf(ctx, "publication %s is unavailable", pub.PubName)
			}
			queryAlterDef, err = pubsub.DecodeQueryPublication(pub.QueryDefinition)
			if err != nil || queryAlterDef.Unavailable {
				return moerr.NewInvalidInputf(ctx, "query publication result %s is unavailable", pub.PubName)
			}
			queryAlterSes = queryPublicationSessionFromExec(bh)
			if queryAlterSes == nil {
				return moerr.NewInternalError(ctx, "query publication binding requires a SQL transaction")
			}
			databaseCtx = defines.AttachAccountId(ctx, pub.PubAccountId)
			if dbType, err = lockPublicationDatabase(databaseCtx, bh, dbName, dbId); err != nil {
				return err
			}
			if !isUserDatabaseType(dbType, currentProtocolVersionForService(bh.Service())) {
				return moerr.NewInternalErrorf(ctx, "database '%s' is not a user database", dbName)
			}
			queryAlterMeta = &plan.SubscriptionMeta{
				Name:            pubName,
				DbName:          dbName,
				AccountId:       int32(pub.PubAccountId),
				QueryDatabaseId: dbId,
			}
			if err = lockQueryPublicationSources(databaseCtx, bh, queryAlterMeta, queryAlterDef); err != nil {
				return err
			}
			queryAlterPrePhysicalIDs, queryAlterPreHealthy, err = observeQueryPublicationSourcePhysicalIDs(
				databaseCtx, queryAlterSes, queryAlterMeta, queryAlterDef,
			)
			if err != nil {
				return err
			}
		}
	} else if dbName != pubsub.TableAll {
		if _, ok := sysDatabases[dbName]; ok {
			return moerr.NewInternalErrorf(ctx, "Unknown database name '%s', not support publishing system database", dbName)
		}

		if ap.DbName == "" {
			var databaseAccountID uint32
			if databaseAccountID, _, err = getDbAccountIdAndTypeById(ctx, bh, dbName, pub.DbId); err != nil {
				return err
			}
			// The inherited source database keeps its physical owner; the
			// same foreign-source authorization CREATE enforces applies to
			// every ALTER that keeps or reuses that database, judged on the
			// ALTER's final account set: the sys account and the owner stay
			// permitted, and any other publisher keeps the source only while
			// the final targets grant no account visibility the owner lacks.
			publisherAccountID, accErr := defines.GetAccountId(ctx)
			if accErr != nil {
				return accErr
			}
			authorized := publisherAccountID == databaseAccountID ||
				publisherAccountID == sysAccountID
			if !authorized && accountNamesStr != pubsub.AccountAll {
				finalTargets := make([]uint32, 0, len(newSubAccounts))
				for accountID := range newSubAccounts {
					finalTargets = append(finalTargets, uint32(accountID))
				}
				authorized = publicationSourceOwnerAuthorized(publisherAccountID, databaseAccountID, finalTargets)
			}
			if !authorized {
				return publicationForeignSourceUnauthorizedError(ctx, publisherAccountID, databaseAccountID, dbName)
			}
			dbId = pub.DbId
			databaseCtx = defines.AttachAccountId(ctx, databaseAccountID)
		} else {
			targetAccountIDs := make([]uint32, 0, len(newSubAccounts))
			if accountNamesStr != pubsub.AccountAll {
				for accountID := range newSubAccounts {
					targetAccountIDs = append(targetAccountIDs, uint32(accountID))
				}
				slices.Sort(targetAccountIDs)
			}
			if databaseCtx, dbId, _, err = resolvePublicationDatabaseByName(ctx, bh, dbName, targetAccountIDs); err != nil {
				return err
			}
		}
		if dbType, err = lockPublicationDatabase(databaseCtx, bh, dbName, dbId); err != nil {
			return err
		}
		if !isUserDatabaseType(dbType, currentProtocolVersionForService(bh.Service())) {
			return moerr.NewInternalErrorf(ctx, "database '%s' is not a user database", dbName)
		}
	} else {
		// Account-level publications have no database catalog row.
		dbId = 0
	}

	// alter tables
	targetAccountIDs := publicationTargetAccountIDs(newSubAccounts)
	if accountNamesStr == pubsub.AccountAll {
		// The final account set is ALL: judge system-relation availability for
		// the general accounts that may subscribe, including future ones.
		targetAccountIDs = []uint32{publicationTargetAnyGeneralAccount}
	}
	tablesStr := pub.TablesStr
	if len(ap.Table) > 0 {
		if pubTablesAllSelected(ap.Table) {
			tablesStr = pubsub.TableAll
		} else {
			var tableNames []string
			if tableNames, err = resolvePubTableNames(databaseCtx, bh, dbName, ap.Table); err != nil {
				return
			}
			if err = validatePublicationTableScope(databaseCtx, bh, dbName, tableNames, targetAccountIDs, lowerCaseTableNames); err != nil {
				return
			}
			tablesStr = strings.Join(tableNames, pubsub.Sep)
		}
	} else if !pub.IsQuery() && !pub.InvalidScope && (ap.DbName != "" || ap.AccountsSet != nil) &&
		dbName != pubsub.TableAll && pub.TablesStr != pubsub.TableAll {
		// The explicit table list is inherited while the source database or
		// the account set changes; validate the final effective scope so an
		// account-only ALTER cannot widen the publication to subscribers that
		// cannot resolve a published view's relations.
		if ap.DbName == "" && ap.AccountsSet != nil &&
			publicationAccountsReduceOnly(accountNamesStr, newSubAccounts, oldSubAccounts) {
			// An account-only change that cannot add authorization must not be
			// blocked by a view the publisher has since broken: revocation is
			// an authorization reduction, and refusing it would strand the
			// removed account's access behind the broken view. ACCOUNT ALL can
			// add authorization - subscription rights extend to accounts
			// created after the change - so it keeps validating below, as do
			// expansions and source changes.
		} else {
			inheritedTables := splitPublicationPersistedTableList(pub.TablesStr)
			if err = validatePublicationTableScope(databaseCtx, bh, dbName, inheritedTables, targetAccountIDs, lowerCaseTableNames); err != nil {
				return
			}
		}
	}

	// ALTER also writes the source fields when it inherits them from the
	// previous publication, so it uses the same admission lock as CREATE.
	if err = lockPublicationSchemaEvolution(databaseCtx, bh); err != nil {
		return err
	}
	if pub.ScopePersisted {
		if err = lockPublicationForAlter(ctx, bh, pub); err != nil {
			return err
		}
	} else if err = lockAndRevalidatePublicationForAlter(ctx, bh, pub); err != nil {
		return err
	}
	if queryAlterDef != nil {
		if err = verifyQueryPublicationForAlter(
			databaseCtx, queryAlterSes, pub, queryAlterMeta, queryAlterDef,
			queryAlterPrePhysicalIDs, queryAlterPreHealthy,
		); err != nil {
			return err
		}
	} else if !pub.IsQuery() && !pub.InvalidScope &&
		(ap.DbName != "" || len(ap.Table) > 0 ||
			(ap.AccountsSet != nil && !publicationAccountsReduceOnly(accountNamesStr, newSubAccounts, oldSubAccounts))) {
		if err = rejectEvolvedPublicationTables(databaseCtx, bh, accountId, dbId, dbName, tablesStr, lowerCaseTableNames); err != nil {
			return err
		}
	}

	if pub.IsQuery() || pub.InvalidScope {
		sql = fmt.Sprintf("update mo_catalog.mo_pubs set account_list = '%s', comment = '%s', update_time = now() where account_id = %d and pub_name = '%s';",
			sanitizeSQLInput(accountNamesStr), sanitizeSQLInput(comment), accountId, sanitizeSQLInput(pubName))
	} else if sql, err = getSqlForUpdatePubInfo(ctx, string(ap.Name), accountNamesStr, comment, dbName, dbId, tablesStr, false); err != nil {
		return
	}
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
		return
	}

	// subAccountName -> SubInfo map
	subInfos, err := getSubInfosFromPub(ctx, bh, accountName, pubName, false)
	if err != nil {
		return err
	}

	deleteSubAccounts := make([]int32, 0, len(subInfos))
	updateNotAuthSubAccounts := make([]int32, 0, len(subInfos))
	updateNormalSubAccounts := make([]int32, 0, len(subInfos))
	for accName, subInfo := range subInfos {
		if subInfo.Status == pubsub.SubStatusDeleted {
			err = moerr.NewInternalErrorf(ctx, "unexpected subInfo.Status: %v", subInfo.Status)
			return
		}

		if _, ok := newSubAccounts[accName]; !ok {
			if len(subInfo.SubName) == 0 {
				// if it's unsubscribed and not authorized, delete it
				deleteSubAccounts = append(deleteSubAccounts, subInfo.SubAccountId)
				continue
			}
			updateNotAuthSubAccounts = append(updateNotAuthSubAccounts, subInfo.SubAccountId)
		} else {
			updateNormalSubAccounts = append(updateNormalSubAccounts, subInfo.SubAccountId)
		}
	}

	if err = batchUpdateMoSubs(
		ctx, bh,
		dbName, tablesStr, comment,
		pubsub.SubStatusNotAuthorized,
		accountName, pubName,
		updateNotAuthSubAccounts,
	); err != nil {
		return
	}

	if err = batchUpdateMoSubs(
		ctx, bh,
		dbName, tablesStr, comment,
		pubsub.SubStatusNormal,
		accountName, pubName,
		updateNormalSubAccounts,
	); err != nil {
		return
	}

	if err = batchDeleteMoSubs(
		ctx, bh,
		accountName, pubName,
		deleteSubAccounts,
	); err != nil {
		return
	}

	insertSubAccounts := make([]int32, 0, len(newSubAccounts))
	for accId := range newSubAccounts {
		// if it's not existed, insert
		if _, ok := subInfos[accId]; !ok {
			insertSubAccounts = append(insertSubAccounts, accId)
		}
	}
	if err = batchInsertMoSubs(
		ctx, bh,
		int32(accountId), accountName,
		pubName, dbName, tablesStr, comment,
		insertSubAccounts, newSubAccounts,
	); err != nil {
		return
	}

	return
}

func isUserDatabaseType(databaseType string, protocolVersion int64) bool {
	return databaseType == "" || dataBranchDatabaseIdentityActive(databaseType, protocolVersion)
}

func doDropPublication(ctx context.Context, ses *Session, dp *tree.DropPublication) (err error) {
	start := time.Now()
	defer func() {
		v2.DropPubHistogram.Observe(time.Since(start).Seconds())
	}()

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true, internalExecution: true})
	defer bh.Close()

	tenantInfo := ses.GetTenantInfo()
	if !tenantInfo.IsAdminRole() {
		return moerr.NewInternalError(ctx, "only admin can drop publication")
	}

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	pub, err := getPubInfo(ctx, bh, string(dp.Name))
	if err != nil {
		return err
	}
	if pub != nil {
		if err = invalidatePublicationViewMetadata(ctx, bh, ses.GetService(), pub); err != nil {
			return err
		}
	}
	return dropPublication(ctx, bh, dp.IfExists, tenantInfo.Tenant, string(dp.Name))
}

var invalidatePublicationViewMetadata = func(
	ctx context.Context,
	bh BackgroundExec,
	service string,
	pub *pubsub.PubInfo,
) error {
	enabled, err := prepareViewMetadataMutation(ctx, bh, service)
	if err != nil || !enabled {
		return err
	}
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	if err := lockViewMetadataLifecycle(systemCtx, bh); err != nil {
		return err
	}
	return bh.Exec(process.WithSystemCTELimits(systemCtx), compile.PublicationViewMetadataInvalidationSQL(
		pub.PubAccountId, pub.DbId, uint64(time.Now().UnixNano())))
}

func doDropCcprSubscription(ctx context.Context, ses *Session, dcs *tree.DropCcprSubscription) (err error) {
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
	defer bh.Close()

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Switch to system account context to update mo_catalog
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	taskID := dcs.TaskID
	escapedTaskID := strings.ReplaceAll(taskID, "'", "''")

	// Check if subscription exists
	checkSQL := fmt.Sprintf(
		"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		checkSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, checkSQL); err != nil {
		return err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	var count int64
	if execResultArrayHasData(erArray) {
		count, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
	}

	if count == 0 {
		if !dcs.IfExists {
			return moerr.NewInternalErrorf(ctx, "subscription with task_id '%s' does not exist", taskID)
		}
		return nil
	}

	// Update mo_ccpr_log to set drop_at = now() and state = 3 (dropped)
	updateSQL := fmt.Sprintf(
		"UPDATE mo_catalog.mo_ccpr_log SET drop_at = now(), state = 3 WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		updateSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	if err = bh.Exec(ctx, updateSQL); err != nil {
		return err
	}

	return nil
}

func doResumeCcprSubscription(ctx context.Context, ses *Session, rcs *tree.ResumeCcprSubscription) (err error) {
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
	defer bh.Close()

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Switch to system account context to update mo_catalog
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	taskID := rcs.TaskID
	escapedTaskID := strings.ReplaceAll(taskID, "'", "''")

	// Check if subscription exists
	checkSQL := fmt.Sprintf(
		"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		checkSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, checkSQL); err != nil {
		return err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	var count int64
	if execResultArrayHasData(erArray) {
		count, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
	}

	if count == 0 {
		return moerr.NewInternalErrorf(ctx, "subscription with task_id '%s' does not exist", taskID)
	}

	// Update mo_ccpr_log: set state to running (0), set iteration_state to completed (2) so it will be scheduled
	// The scheduler only picks tasks where state=running AND iteration_state=completed
	updateSQL := fmt.Sprintf(
		"UPDATE mo_catalog.mo_ccpr_log SET state = 0, iteration_state = 2, error_message = NULL WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		updateSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	if err = bh.Exec(ctx, updateSQL); err != nil {
		return err
	}

	return nil
}

func doPauseCcprSubscription(ctx context.Context, ses *Session, pcs *tree.PauseCcprSubscription) (err error) {
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
	defer bh.Close()

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Switch to system account context to update mo_catalog
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	taskID := pcs.TaskID
	escapedTaskID := strings.ReplaceAll(taskID, "'", "''")

	// Check if subscription exists
	checkSQL := fmt.Sprintf(
		"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		checkSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, checkSQL); err != nil {
		return err
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	var count int64
	if execResultArrayHasData(erArray) {
		count, err = erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
	}

	if count == 0 {
		return moerr.NewInternalErrorf(ctx, "subscription with task_id '%s' does not exist", taskID)
	}

	// Update mo_ccpr_log: set state to pause (2)
	updateSQL := fmt.Sprintf(
		"UPDATE mo_catalog.mo_ccpr_log SET state = 2 WHERE task_id = '%s' AND drop_at IS NULL",
		escapedTaskID,
	)
	if accountId != catalog.System_Account {
		updateSQL += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	if err = bh.Exec(ctx, updateSQL); err != nil {
		return err
	}

	return nil
}

// dropPublication drops a publication, bh should be in a transaction
func dropPublication(ctx context.Context, bh BackgroundExec, ifExists bool, accountName string, pubName string) (err error) {
	var sql string

	pub, err := getPubInfo(ctx, bh, pubName)
	if err != nil {
		return err
	}
	if pub == nil {
		if !ifExists {
			err = moerr.NewInternalErrorf(ctx, "publication '%s' does not exist", pubName)
		}
		return
	}

	if sql, err = getSqlForDropPubInfo(ctx, pubName, false); err != nil {
		return
	}
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
		return
	}

	// subAccountName -> SubInfo map
	subInfos, err := getSubInfosFromPub(ctx, bh, accountName, pubName, false)
	if err != nil {
		return err
	}

	deleteSubAccounts := make([]int32, 0, len(subInfos))
	updateDeletedAccounts := make([]int32, 0, len(subInfos))
	for _, subInfo := range subInfos {
		if subInfo.Status == pubsub.SubStatusDeleted {
			err = moerr.NewInternalErrorf(ctx, "unexpected subInfo.Status: %v", subInfo.Status)
			return
		}

		if len(subInfo.SubName) == 0 {
			// if it's unsubscribed, delete it
			deleteSubAccounts = append(deleteSubAccounts, subInfo.SubAccountId)
		} else {
			updateDeletedAccounts = append(updateDeletedAccounts, subInfo.SubAccountId)
		}
	}

	if err = batchUpdateMoSubs(
		ctx, bh,
		"", "", "",
		pubsub.SubStatusDeleted,
		accountName, pubName,
		updateDeletedAccounts,
	); err != nil {
		return
	}

	if err = batchDeleteMoSubs(
		ctx, bh,
		accountName, pubName,
		deleteSubAccounts,
	); err != nil {
		return
	}

	return
}

func getAccounts(ctx context.Context, bh BackgroundExec, forUpdate bool) (idInfoMap map[int32]*pubsub.AccountInfo, nameInfoMap map[string]*pubsub.AccountInfo, err error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := getAccountIdNamesSql
	if forUpdate {
		sql += " for update"
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	var (
		id            int64
		name          string
		status        string
		version       uint64
		suspendedTime string
		isNull        bool
	)
	idInfoMap = make(map[int32]*pubsub.AccountInfo)
	nameInfoMap = make(map[string]*pubsub.AccountInfo)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			// column[0]: account_id
			if id, err = result.GetInt64(ctx, i, 0); err != nil {
				return
			}
			// column[1]: account_name
			if name, err = result.GetString(ctx, i, 1); err != nil {
				return
			}
			// column[2]: status
			if status, err = result.GetString(ctx, i, 2); err != nil {
				return
			}
			// column[3]: version
			if version, err = result.GetUint64(ctx, i, 3); err != nil {
				return
			}
			// column[4]: suspended_time
			if isNull, err = result.ColumnIsNull(ctx, i, 4); err != nil {
				return
			} else if !isNull {
				if suspendedTime, err = result.GetString(ctx, i, 4); err != nil {
					return
				}
			} else {
				suspendedTime = ""
			}
			accountInfo := &pubsub.AccountInfo{
				Id:            int32(id),
				Name:          name,
				Status:        status,
				Version:       version,
				SuspendedTime: suspendedTime,
			}
			idInfoMap[int32(id)] = accountInfo
			nameInfoMap[name] = accountInfo
		}
	}
	return
}

func extractPubInfosFromExecResultOld(ctx context.Context, erArray []ExecResult) (pubInfos []*pubsub.PubInfo, err error) {
	var (
		accountId       int64
		pubName         string
		dbName          string
		dbId            uint64
		tablesStr       string
		accountNamesStr string
		createTime      string
		updateTime      string
		owner           uint64
		creator         uint64
		comment         string
		isNull          bool
	)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			if accountId, err = result.GetInt64(ctx, i, 0); err != nil {
				return
			}
			if pubName, err = result.GetString(ctx, i, 1); err != nil {
				return
			}
			if dbName, err = result.GetString(ctx, i, 2); err != nil {
				return
			}
			if dbId, err = result.GetUint64(ctx, i, 3); err != nil {
				return
			}
			if tablesStr, err = result.GetString(ctx, i, 4); err != nil {
				return
			}
			if accountNamesStr, err = result.GetString(ctx, i, 5); err != nil {
				return
			}
			if createTime, err = result.GetString(ctx, i, 6); err != nil {
				return
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 7); err != nil {
				return
			} else if !isNull {
				if updateTime, err = result.GetString(ctx, i, 7); err != nil {
					return
				}
			} else {
				updateTime = ""
			}
			if owner, err = result.GetUint64(ctx, i, 8); err != nil {
				return
			}
			if creator, err = result.GetUint64(ctx, i, 9); err != nil {
				return
			}
			if comment, err = result.GetString(ctx, i, 10); err != nil {
				return
			}

			pubInfos = append(pubInfos, &pubsub.PubInfo{
				PubAccountId:   uint32(accountId),
				PubName:        pubName,
				DbName:         dbName,
				DbId:           dbId,
				TablesStr:      tablesStr,
				SubAccountsStr: accountNamesStr,
				CreateTime:     createTime,
				UpdateTime:     updateTime,
				Owner:          uint32(owner),
				Creator:        uint32(creator),
				Comment:        comment,
			})
		}
	}
	return
}

func extractPubInfosFromExecResult(ctx context.Context, erArray []ExecResult) (pubInfos []*pubsub.PubInfo, err error) {
	var (
		accountId       int64
		accountName     string
		pubName         string
		dbName          string
		dbId            uint64
		tablesStr       string
		accountNamesStr string
		createTime      string
		updateTime      string
		owner           uint64
		creator         uint64
		comment         string
		isNull          bool
	)
	for _, result := range erArray {
		rowCount := result.GetRowCount()
		if rowCount == 0 {
			continue
		}
		scopePersisted := result.GetColumnCount() >= 15
		for i := uint64(0); i < rowCount; i++ {
			if accountId, err = result.GetInt64(ctx, i, 0); err != nil {
				return
			}
			if accountName, err = result.GetString(ctx, i, 1); err != nil {
				return
			}
			if pubName, err = result.GetString(ctx, i, 2); err != nil {
				return
			}
			if dbName, err = result.GetString(ctx, i, 3); err != nil {
				return
			}
			if dbId, err = result.GetUint64(ctx, i, 4); err != nil {
				return
			}
			if tablesStr, err = result.GetString(ctx, i, 5); err != nil {
				return
			}
			if accountNamesStr, err = result.GetString(ctx, i, 6); err != nil {
				return
			}
			if createTime, err = result.GetString(ctx, i, 7); err != nil {
				return
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 8); err != nil {
				return
			} else if !isNull {
				if updateTime, err = result.GetString(ctx, i, 8); err != nil {
					return
				}
			} else {
				updateTime = ""
			}
			if owner, err = result.GetUint64(ctx, i, 9); err != nil {
				return
			}
			if creator, err = result.GetUint64(ctx, i, 10); err != nil {
				return
			}
			if comment, err = result.GetString(ctx, i, 11); err != nil {
				return
			}

			var scope uint64
			var definition string
			var invalid, unavailable bool
			if scopePersisted {
				scope, err = result.GetUint64(ctx, i, 13)
				if err != nil {
					return
				}
				isNull, err = result.ColumnIsNull(ctx, i, 14)
				if err != nil {
					return
				}
				if !isNull {
					definition, err = result.GetString(ctx, i, 14)
					if err != nil {
						return
					}
				}
				switch scope {
				case pubsub.PublicationScopeTables:
					invalid = !isNull
				case pubsub.PublicationScopeQuery:
					all, readErr := result.GetInt64(ctx, i, 12)
					decoded, decodeErr := pubsub.DecodeQueryPublication(definition)
					invalid = readErr != nil || all != 0 || tablesStr != "" || dbId == 0 || dbName == pubsub.TableAll || decodeErr != nil
					if !invalid {
						unavailable = decoded.Unavailable
					}
				default:
					invalid = true
				}
				if invalid || scope == pubsub.PublicationScopeQuery {
					tablesStr = ""
				}
			}
			pubInfos = append(pubInfos, &pubsub.PubInfo{
				PubAccountId:   uint32(accountId),
				PubAccountName: accountName,
				PubName:        pubName,
				DbName:         dbName,
				DbId:           dbId,
				TablesStr:      tablesStr,
				SubAccountsStr: accountNamesStr,
				CreateTime:     createTime,
				UpdateTime:     updateTime,
				Owner:          uint32(owner),
				Creator:        uint32(creator),
				Comment:        comment,
				ScopeKind:      uint8(scope), ScopePersisted: scopePersisted, QueryDefinition: definition, QueryUnavailable: unavailable, InvalidScope: invalid,
			})
		}
	}
	return
}

var getPubInfo = func(ctx context.Context, bh BackgroundExec, pubName string) (pubInfo *pubsub.PubInfo, err error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}

	accountNameColExists, err := checkColExists(ctx, bh, "mo_catalog", "mo_pubs", "account_name")
	if err != nil {
		return
	}

	var sql string
	if accountNameColExists {
		sql = fmt.Sprintf(getPubInfoSql, accountId) + fmt.Sprintf(" and pub_name = '%s'", sanitizeSQLInput(pubName))
	} else {
		sql = fmt.Sprintf(getPubInfoSqlOld, accountId) + fmt.Sprintf(" and pub_name = '%s'", sanitizeSQLInput(pubName))
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	var pubInfos []*pubsub.PubInfo
	if accountNameColExists {
		if pubInfos, err = extractPubInfosFromExecResult(ctx, erArray); err != nil {
			return
		}
	} else {
		if pubInfos, err = extractPubInfosFromExecResultOld(ctx, erArray); err != nil {
			return
		}
	}
	if len(pubInfos) > 0 {
		pubInfo = pubInfos[0]
	}
	return
}

// getPubInfosByName gets all publication infos by name only, without filtering by
// account_id. This allows non-sys tenants to query publications created by any
// account (e.g., sys tenant). Publication names are unique per account (the
// primary key of mo_pubs is (account_id, pub_name)) but not across accounts, so
// callers must resolve which same-named publication applies to them.
func getPubInfosByName(ctx context.Context, bh BackgroundExec, pubName string) (pubInfos []*pubsub.PubInfo, err error) {
	accountNameColExists, err := checkColExists(ctx, bh, "mo_catalog", "mo_pubs", "account_name")
	if err != nil {
		return
	}

	// Query by pub_name only, without account_id filter
	var sql string
	if accountNameColExists {
		sql = getAllPubInfoSql + fmt.Sprintf(" where pub_name = '%s'", sanitizeSQLInput(pubName))
	} else {
		// For old schema without account_name column
		sql = "select account_id, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment from mo_catalog.mo_pubs" +
			fmt.Sprintf(" where pub_name = '%s'", sanitizeSQLInput(pubName))
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	if accountNameColExists {
		if pubInfos, err = extractPubInfosFromExecResult(ctx, erArray); err != nil {
			return
		}
	} else {
		if pubInfos, err = extractPubInfosFromExecResultOld(ctx, erArray); err != nil {
			return
		}
	}
	return
}

func getPubInfos(ctx context.Context, bh BackgroundExec, like string) (pubInfos []*pubsub.PubInfo, err error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}
	sql := fmt.Sprintf(getPubInfoSql, accountId)
	if len(like) > 0 {
		sql += " and pub_name like " + escapeSQLString(like) + " order by pub_name"
	} else {
		sql += " order by update_time desc, created_time desc"
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return extractPubInfosFromExecResult(ctx, erArray)
}

func getPubInfosToAllAccounts(ctx context.Context, bh BackgroundExec) (pubInfos []*pubsub.PubInfo, err error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}
	sql := fmt.Sprintf(getPubInfoSql, accountId) + fmt.Sprintf(" and account_list = '%s'", pubsub.AccountAll)

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return extractPubInfosFromExecResult(ctx, erArray)
}

func getPubInfosByDbname(ctx context.Context, bh BackgroundExec, dbName string) (pubInfo []*pubsub.PubInfo, err error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}
	sql := fmt.Sprintf(getPubInfoSql, accountId) + fmt.Sprintf(" and database_name = '%s'", sanitizeSQLInput(dbName))

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, 0)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return extractPubInfosFromExecResult(ctx, erArray)
}

func getAllPubInfosBySnapshotName(ctx context.Context, bh BackgroundExec, snapshotName string, restoreTs int64) (pubInfo []*pubsub.PubInfo, err error) {
	getLogger("").Info("getAllPubInfosBySnapshotName", zap.String("snapshotName", snapshotName), zap.Int64("restoreTs", restoreTs))
	sql := getAllPubInfoSql + fmt.Sprintf(" {MO_TS = %d}", restoreTs)

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), publicationCatalogProjection(ctx, bh, sql, restoreTs)); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return extractPubInfosFromExecResult(ctx, erArray)
}

func extractSubInfosFromExecResultOld(ctx context.Context, erArray []ExecResult) (subInfos []*pubsub.SubInfo, err error) {
	var (
		subAccountId   int64
		subName        string
		subTime        string
		pubAccountName string
		pubName        string
		pubDbName      string
		pubTables      string
		pubTime        string
		pubComment     string
		status         int64
		isNull         bool
	)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			if err = context.Cause(ctx); err != nil {
				return
			}
			if subAccountId, err = result.GetInt64(ctx, i, 0); err != nil {
				return
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 1); err != nil {
				return
			} else if !isNull {
				if subName, err = result.GetString(ctx, i, 1); err != nil {
					return
				}
			} else {
				subName = ""
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 2); err != nil {
				return
			} else if !isNull {
				if subTime, err = result.GetString(ctx, i, 2); err != nil {
					return
				}
			} else {
				subTime = ""
			}
			if pubAccountName, err = result.GetString(ctx, i, 3); err != nil {
				return
			}
			if pubName, err = result.GetString(ctx, i, 4); err != nil {
				return
			}
			if pubDbName, err = result.GetString(ctx, i, 5); err != nil {
				return
			}
			if pubTables, err = result.GetString(ctx, i, 6); err != nil {
				return
			}
			if pubTime, err = result.GetString(ctx, i, 7); err != nil {
				return
			}
			if pubComment, err = result.GetString(ctx, i, 8); err != nil {
				return
			}
			if status, err = result.GetInt64(ctx, i, 9); err != nil {
				return
			}

			subInfos = append(subInfos, &pubsub.SubInfo{
				SubAccountId:   int32(subAccountId),
				SubName:        subName,
				SubTime:        subTime,
				PubAccountName: pubAccountName,
				PubName:        pubName,
				PubDbName:      pubDbName,
				PubTables:      pubTables,
				PubTime:        pubTime,
				PubComment:     pubComment,
				Status:         pubsub.SubStatus(status),
			})
		}
	}
	return
}

func extractSubInfosFromExecResult(ctx context.Context, erArray []ExecResult) (subInfos []*pubsub.SubInfo, err error) {
	var (
		subAccountId   int64
		subAccountName string
		subName        string
		subTime        string
		pubAccountId   int64
		pubAccountName string
		pubName        string
		pubDbName      string
		pubTables      string
		pubTime        string
		pubComment     string
		status         int64
		isNull         bool
	)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			if err = context.Cause(ctx); err != nil {
				return
			}
			if subAccountId, err = result.GetInt64(ctx, i, 0); err != nil {
				return
			}
			if subAccountName, err = result.GetString(ctx, i, 1); err != nil {
				return
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 2); err != nil {
				return
			} else if !isNull {
				if subName, err = result.GetString(ctx, i, 2); err != nil {
					return
				}
			} else {
				subName = ""
			}
			if isNull, err = result.ColumnIsNull(ctx, i, 3); err != nil {
				return
			} else if !isNull {
				if subTime, err = result.GetString(ctx, i, 3); err != nil {
					return
				}
			} else {
				subTime = ""
			}
			if pubAccountId, err = result.GetInt64(ctx, i, 4); err != nil {
				return
			}
			if pubAccountName, err = result.GetString(ctx, i, 5); err != nil {
				return
			}
			if pubName, err = result.GetString(ctx, i, 6); err != nil {
				return
			}
			if pubDbName, err = result.GetString(ctx, i, 7); err != nil {
				return
			}
			if pubTables, err = result.GetString(ctx, i, 8); err != nil {
				return
			}
			if pubTime, err = result.GetString(ctx, i, 9); err != nil {
				return
			}
			if pubComment, err = result.GetString(ctx, i, 10); err != nil {
				return
			}
			if status, err = result.GetInt64(ctx, i, 11); err != nil {
				return
			}

			subInfos = append(subInfos, &pubsub.SubInfo{
				SubAccountId:   int32(subAccountId),
				SubAccountName: subAccountName,
				SubName:        subName,
				SubTime:        subTime,
				PubAccountId:   int32(pubAccountId),
				PubAccountName: pubAccountName,
				PubName:        pubName,
				PubDbName:      pubDbName,
				PubTables:      pubTables,
				PubTime:        pubTime,
				PubComment:     pubComment,
				Status:         pubsub.SubStatus(status),
			})
		}
	}
	return
}

// getSubInfosFromPub return subAccountId -> subInfo map for given (pubAccountName, pubName)
func getSubInfosFromPub(ctx context.Context, bh BackgroundExec, pubAccountName, pubName string, subscribed bool) (subInfoMap map[int32]*pubsub.SubInfo, err error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := getSubsSql
	if len(pubAccountName) > 0 {
		sql += fmt.Sprintf(" and pub_account_name = '%s'", sanitizeSQLInput(pubAccountName))
	}
	if len(pubName) > 0 {
		sql += fmt.Sprintf(" and pub_name = '%s'", sanitizeSQLInput(pubName))
	}
	if subscribed {
		sql += " and sub_name is not null"
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	subInfos, err := extractSubInfosFromExecResult(ctx, erArray)
	if err != nil {
		return
	}

	subInfoMap = make(map[int32]*pubsub.SubInfo)
	for _, subInfo := range subInfos {
		subInfoMap[subInfo.SubAccountId] = subInfo
	}
	return
}

// getSubInfosFromSub return subInfo map for given subName
func getSubInfosFromSub(ctx context.Context, bh BackgroundExec, subName string) (subInfo []*pubsub.SubInfo, err error) {
	subInfo, _, err = getSubInfosFromSubWithOptions(ctx, bh, subName, false, 0)
	return
}

// getActiveSubInfosFromSubBounded admits catalog candidates before the caller
// allocates metadata or builds the subscriber-visibility query. The SQL reads
// at most maxCandidates+1 rows so overflow can fail closed without returning a
// partial subscription set.
func getActiveSubInfosFromSubBounded(
	ctx context.Context,
	bh BackgroundExec,
	maxCandidates int,
) ([]*pubsub.SubInfo, error) {
	if maxCandidates < 0 {
		return nil, moerr.NewInvalidInput(ctx, "negative subscription metadata candidate budget")
	}
	subInfos, legacyCatalog, err := getSubInfosFromSubWithOptions(
		ctx, bh, "", true, maxCandidates+1,
	)
	if err != nil {
		return nil, err
	}
	if len(subInfos) > maxCandidates {
		return nil, moerr.NewInvalidInputf(
			ctx,
			"information_schema.statistics subscription candidate enumeration exceeds planning budget of %d branches; reduce active subscriptions or STATISTICS occurrences",
			maxCandidates,
		)
	}
	// Old mo_subs rows have pub_account_name but no pub_account_id. Resolve the
	// missing identity only after the candidate-count admission above, through
	// this same BackgroundExec, so current and historical requests use the same
	// transaction snapshot. The fixed-size batches keep the compatibility path
	// bounded even if this helper is reused with a larger caller budget.
	if legacyCatalog {
		if err := resolveMissingSubscriptionPublisherAccountIDs(ctx, bh, subInfos); err != nil {
			return nil, err
		}
	}
	return subInfos, nil
}

const subscriptionPublisherAccountLookupBatchSize = 64

func subscriptionPublisherAccountLookupSQL(accountNames []string) string {
	literals := make([]string, 0, len(accountNames))
	for _, accountName := range accountNames {
		literals = append(literals, escapeSQLString(accountName))
	}
	return fmt.Sprintf(
		"select account_id, account_name from mo_catalog.mo_account where account_name in (%s) order by account_name limit %d",
		strings.Join(literals, ","), len(accountNames)+1,
	)
}

func resolveMissingSubscriptionPublisherAccountIDs(
	ctx context.Context,
	bh BackgroundExec,
	subInfos []*pubsub.SubInfo,
) error {
	missing := make(map[string]struct{})
	for _, subInfo := range subInfos {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if subInfo == nil || subInfo.PubAccountId != int32(sysAccountID) {
			continue
		}
		if strings.EqualFold(subInfo.PubAccountName, sysAccountName) {
			continue
		}
		if subInfo.PubAccountName == "" {
			return moerr.NewInternalErrorf(
				ctx, "cannot resolve empty publication account for subscription %s", subInfo.SubName,
			)
		}
		missing[subInfo.PubAccountName] = struct{}{}
	}
	if len(missing) == 0 {
		return nil
	}

	accountNames := make([]string, 0, len(missing))
	for accountName := range missing {
		accountNames = append(accountNames, accountName)
	}
	slices.Sort(accountNames)

	resolved := make(map[string]int32, len(accountNames))
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	for start := 0; start < len(accountNames); start += subscriptionPublisherAccountLookupBatchSize {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		end := min(start+subscriptionPublisherAccountLookupBatchSize, len(accountNames))
		batchNames := accountNames[start:end]
		batchRequested := make(map[string]struct{}, len(batchNames))
		for _, accountName := range batchNames {
			batchRequested[accountName] = struct{}{}
		}

		sql := subscriptionPublisherAccountLookupSQL(batchNames)
		bh.ClearExecResultSet()
		if err := bh.Exec(systemCtx, sql); err != nil {
			return err
		}
		results, err := getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		for _, result := range results {
			for row := uint64(0); row < result.GetRowCount(); row++ {
				if err := context.Cause(ctx); err != nil {
					return err
				}
				accountID, getErr := result.GetInt64(ctx, row, 0)
				if getErr != nil {
					return getErr
				}
				accountName, getErr := result.GetString(ctx, row, 1)
				if getErr != nil {
					return getErr
				}
				if _, ok := batchRequested[accountName]; !ok {
					return moerr.NewInternalErrorf(
						ctx, "unexpected publication account %s while resolving subscription metadata", accountName,
					)
				}
				if accountID <= int64(sysAccountID) || accountID > int64(1<<31-1) {
					return moerr.NewInternalErrorf(
						ctx, "invalid publication account id %d for account %s", accountID, accountName,
					)
				}
				if _, duplicate := resolved[accountName]; duplicate {
					return moerr.NewInternalErrorf(
						ctx, "ambiguous publication account %s while resolving subscription metadata", accountName,
					)
				}
				resolved[accountName] = int32(accountID)
			}
		}
	}

	for _, accountName := range accountNames {
		if _, ok := resolved[accountName]; !ok {
			return moerr.NewInternalErrorf(
				ctx, "cannot resolve publication account %s for subscription metadata", accountName,
			)
		}
	}
	// Do not mutate any candidate until every requested identity has been
	// resolved and validated, so an error cannot leave a usable partial set.
	for _, subInfo := range subInfos {
		if subInfo == nil || subInfo.PubAccountId != int32(sysAccountID) ||
			strings.EqualFold(subInfo.PubAccountName, sysAccountName) {
			continue
		}
		subInfo.PubAccountId = resolved[subInfo.PubAccountName]
	}
	return nil
}

func getSubInfosFromSubWithOptions(
	ctx context.Context,
	bh BackgroundExec,
	subName string,
	activeOnly bool,
	limit int,
) (subInfo []*pubsub.SubInfo, legacyCatalog bool, err error) {
	subAccountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}

	subAccountNameColExists, err := checkColExists(ctx, bh, "mo_catalog", "mo_subs", "sub_account_name")
	if err != nil {
		return
	}

	var sql string
	if subAccountNameColExists {
		sql = getSubsSql
	} else {
		sql = getSubsSqlOld
	}
	sql += fmt.Sprintf(" and sub_account_id = %d", subAccountId)
	if len(subName) > 0 {
		sql += fmt.Sprintf(" and sub_name = '%s'", sanitizeSQLInput(subName))
	}
	if activeOnly {
		sql += fmt.Sprintf(
			" and status = %d and sub_name is not null and sub_name <> ''",
			pubsub.SubStatusNormal,
		)
	}
	if limit > 0 {
		sql += fmt.Sprintf(" limit %d", limit)
	}

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	if subAccountNameColExists {
		subInfo, err = extractSubInfosFromExecResult(ctx, erArray)
		return
	}
	legacyCatalog = true
	subInfo, err = extractSubInfosFromExecResultOld(ctx, erArray)
	return
}

// showPublicationsLike reads the current execution's binding without mutating
// the reusable prepared AST. The empty pattern retains the literal SHOW behavior.
func showPublicationsLike(ctx context.Context, sp *tree.ShowPublications, proc *process.Process) (string, error) {
	if sp.Like == nil {
		return "", nil
	}
	switch pattern := sp.Like.Right.(type) {
	case *tree.NumVal:
		if pattern.Kind() == tree.Str {
			return pattern.String(), nil
		}
	case *tree.ParamExpr:
		if proc == nil || proc.GetPrepareParams() == nil || pattern.Offset != 1 || proc.GetPrepareParams().Length() != 1 {
			return "", moerr.NewInvalidInput(ctx, "SHOW PUBLICATIONS LIKE parameter has no execution value")
		}
		params := proc.GetPrepareParams()
		typ := types.T_any
		if typed := proc.GetTypedPrepareParam(0); typed != nil {
			typ = typed.GetType().Oid
		}
		if params.IsNull(0) || !params.GetType().Oid.IsMySQLString() ||
			(typ != types.T_any && !typ.IsMySQLString()) {
			return "", moerr.NewInvalidInput(ctx, "SHOW PUBLICATIONS LIKE parameter must be a non-NULL string")
		}
		return params.GetStringAt(0), nil
	}
	return "", moerr.NewInvalidInput(ctx, "SHOW PUBLICATIONS LIKE requires a string literal or parameter marker")
}

func doShowPublications(ctx context.Context, ses *Session, sp *tree.ShowPublications) (err error) {
	start := time.Now()
	defer func() {
		v2.ShowPubHistogram.Observe(time.Since(start).Seconds())
	}()

	like, err := showPublicationsLike(ctx, sp, ses.GetProc())
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	tenantInfo := ses.GetTenantInfo()
	pubInfos, err := getPubInfos(ctx, bh, like)
	if err != nil {
		return
	}

	accIdInfoMap, _, err := getAccounts(ctx, bh, false)
	if err != nil {
		return
	}

	var rs = &MysqlResultSet{}
	for _, column := range publicationShowResultColumns(sp) {
		mysqlColumn, err := colDef2MysqlColumn(ctx, column)
		if err != nil {
			return err
		}
		rs.AddColumn(mysqlColumn)
	}
	for _, pubInfo := range pubInfos {
		var updateTime interface{}
		if len(pubInfo.UpdateTime) > 0 {
			updateTime = pubInfo.UpdateTime
		}

		subAccountsStr := pubInfo.SubAccountsStr
		if subAccountsStr == pubsub.AccountAll {
			subAccountsStr = pubsub.AccountAllOutput
		}

		var subscribedAccountNames []string
		subscribedInfos, err := getSubInfosFromPub(ctx, bh, tenantInfo.Tenant, pubInfo.PubName, true)
		if err != nil {
			return err
		}
		missingAccounts := 0
		for _, subInfo := range subscribedInfos {
			accountInfo := accIdInfoMap[subInfo.SubAccountId]
			if accountInfo == nil {
				// A stale subscription must not hide this or other publications.
				// Do not fall back to the stored name: it may belong to a new ID.
				missingAccounts++
				continue
			}
			subscribedAccountNames = append(subscribedAccountNames, accountInfo.Name)
		}
		if missingAccounts > 0 {
			ses.Warnf(ctx, "SHOW PUBLICATIONS: publication %q has %d subscribed account IDs absent from the account lookup; omitted from subscribed_accounts", pubInfo.PubName, missingAccounts)
		}
		slices.Sort(subscribedAccountNames)

		rs.AddRow([]interface{}{
			pubInfo.PubName,
			pubInfo.DbName,
			pubInfo.DisplayTables(),
			subAccountsStr,
			strings.Join(subscribedAccountNames, pubsub.Sep),
			pubInfo.CreateTime,
			updateTime,
			pubInfo.Comment,
		})
	}
	ses.SetMysqlResultSet(rs)

	return trySaveQueryResult(ctx, ses, rs)
}

func doShowSubscriptions(ctx context.Context, ses *Session, ss *tree.ShowSubscriptions) (err error) {
	start := time.Now()
	defer func() {
		v2.ShowSubHistogram.Observe(time.Since(start).Seconds())
	}()

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	sql := getSubsSql + fmt.Sprintf(" and sub_account_id = %d", accountId)
	if !ss.All {
		sql += " and sub_name is not null"
	}

	like := ss.Like
	if like != nil {
		right, ok := like.Right.(*tree.NumVal)
		if !ok || right.Kind() != tree.Str {
			err = moerr.NewInternalError(ctx, "like clause must be a string")
			return
		}
		sql += fmt.Sprintf(" and pub_name like '%s' order by pub_name;", right.String())
	} else {
		sql += " order by sub_time desc, pub_time desc;"
	}

	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	subInfos, err := extractSubInfosFromExecResult(ctx, erArray)
	if err != nil {
		return
	}

	var rs = &MysqlResultSet{}
	for _, column := range showSubscriptionsOutputColumns {
		rs.AddColumn(column)
	}
	queryDisplays := make(map[[2]string]string)
	for _, subInfo := range subInfos {
		var pubDbName, pubTables, pubComment, pubTime interface{}
		if subInfo.Status == pubsub.SubStatusNormal {
			pubDbName = subInfo.PubDbName
			pubTables = subInfo.PubTables
			if pubTables == "" && subInfo.Status == pubsub.SubStatusNormal && subInfo.PubAccountId >= 0 {
				key := [2]string{subInfo.PubAccountName, subInfo.PubName}
				display, found := queryDisplays[key]
				if !found {
					pub, lookupErr := getPubInfo(defines.AttachAccountId(ctx, uint32(subInfo.PubAccountId)), bh, subInfo.PubName)
					if lookupErr != nil {
						return lookupErr
					}
					if pub != nil && pub.IsQuery() && !pub.InvalidScope && !pub.QueryUnavailable {
						display = pub.PubName
					}
					queryDisplays[key] = display
				}
				pubTables = display
			}
			pubComment = subInfo.PubComment
			pubTime = subInfo.PubTime
		}

		var subName, subTime interface{}
		if len(subInfo.SubName) > 0 {
			subName = subInfo.SubName
		}
		if len(subInfo.SubTime) > 0 {
			subTime = subInfo.SubTime
		}

		rs.AddRow([]interface{}{
			subInfo.PubName,
			subInfo.PubAccountName,
			pubDbName,
			pubTables,
			pubComment,
			pubTime,
			subName,
			subTime,
			int8(subInfo.Status),
		})
	}
	ses.SetMysqlResultSet(rs)

	return trySaveQueryResult(ctx, ses, rs)
}

// maskPasswordInUri masks the password in a MySQL URI
// Format: mysql://[account#]user:password@host:port
// Returns: mysql://[account#]user:***@host:port
func maskPasswordInUri(uri string) string {
	const uriPrefix = "mysql://"
	if !strings.HasPrefix(uri, uriPrefix) {
		return uri
	}

	rest := uri[len(uriPrefix):]
	parts := strings.Split(rest, "@")
	if len(parts) != 2 {
		return uri
	}

	credPart := parts[0]
	hostPortPart := parts[1]

	// Check if there's a # separator for account
	var userPassPart string
	if strings.Contains(credPart, "#") {
		credParts := strings.SplitN(credPart, "#", 2)
		accountPart := credParts[0]
		userPassPart = credParts[1]
		// Replace password with ***
		if strings.Contains(userPassPart, ":") {
			userPassParts := strings.SplitN(userPassPart, ":", 2)
			user := userPassParts[0]
			maskedCredPart := accountPart + "#" + user + ":***"
			return uriPrefix + maskedCredPart + "@" + hostPortPart
		}
	} else {
		// Replace password with ***
		if strings.Contains(credPart, ":") {
			userPassParts := strings.SplitN(credPart, ":", 2)
			user := userPassParts[0]
			maskedCredPart := user + ":***"
			return uriPrefix + maskedCredPart + "@" + hostPortPart
		}
	}

	return uri
}

// extractWatermarkFromContext extracts watermark timestamp from context JSON
func extractWatermarkFromContext(contextJSON string) interface{} {
	if contextJSON == "" {
		return nil
	}

	var contextData map[string]interface{}
	if err := json.Unmarshal([]byte(contextJSON), &contextData); err != nil {
		return nil
	}

	// Try to find watermark in various possible locations
	if watermark, ok := contextData["watermark"]; ok {
		if ts, ok := watermark.(float64); ok {
			// Convert timestamp to time.Time
			return time.Unix(0, int64(ts))
		}
		if tsStr, ok := watermark.(string); ok {
			// Try parsing as timestamp string
			if t, err := time.Parse(time.RFC3339, tsStr); err == nil {
				return t
			}
		}
	}

	// Check for current_snapshot_ts as watermark
	if snapshotData, ok := contextData["current_snapshot_ts"]; ok {
		if ts, ok := snapshotData.(float64); ok {
			return time.Unix(0, int64(ts))
		}
	}

	return nil
}

func doShowCcprSubscriptions(ctx context.Context, ses *Session, scs *tree.ShowCcprSubscriptions) (err error) {
	start := time.Now()
	defer func() {
		v2.ShowSubHistogram.Observe(time.Since(start).Seconds())
	}()

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Switch to system account context to query mo_catalog
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return err
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	// Build SQL query (show all subscriptions, state will show 'dropped' for deleted ones)
	sql := "SELECT task_id, db_name, table_name, sync_level, state, error_message, watermark FROM mo_catalog.mo_ccpr_log WHERE 1=1"

	// Filter by task_id if specified
	if scs.TaskId != "" {
		escapedTaskId := strings.ReplaceAll(scs.TaskId, "'", "''")
		sql += fmt.Sprintf(" AND task_id = '%s'", escapedTaskId)
	}

	// Filter by account_id: sys account sees all, others see only their own
	if accountId != catalog.System_Account {
		sql += fmt.Sprintf(" AND account_id = %d", accountId)
	}

	sql += " ORDER BY created_at DESC;"

	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	var rs = &MysqlResultSet{}
	for _, column := range showCcprSubscriptionsOutputColumns {
		rs.AddColumn(column)
	}

	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			var (
				taskId         string
				dbName         string
				tableName      string
				syncLevel      string
				iterationState int64
				errorMessage   string
				watermarkTs    int64
				isNull         bool
			)

			// Extract values from result
			// SELECT task_id, db_name, table_name, sync_level, iteration_state, error_message, watermark
			if taskId, err = result.GetString(ctx, i, 0); err != nil {
				return err
			}
			// Handle nullable db_name
			if isNull, err = result.ColumnIsNull(ctx, i, 1); err != nil {
				return err
			}
			if !isNull {
				if dbName, err = result.GetString(ctx, i, 1); err != nil {
					return err
				}
			}
			// Handle nullable table_name
			if isNull, err = result.ColumnIsNull(ctx, i, 2); err != nil {
				return err
			}
			if !isNull {
				if tableName, err = result.GetString(ctx, i, 2); err != nil {
					return err
				}
			}
			if syncLevel, err = result.GetString(ctx, i, 3); err != nil {
				return err
			}
			if iterationState, err = result.GetInt64(ctx, i, 4); err != nil {
				return err
			}
			// Handle nullable error_message
			if isNull, err = result.ColumnIsNull(ctx, i, 5); err != nil {
				return err
			}
			if !isNull {
				if errorMessage, err = result.GetString(ctx, i, 5); err != nil {
					return err
				}
			}
			// Handle nullable watermark
			if isNull, err = result.ColumnIsNull(ctx, i, 6); err != nil {
				return err
			}
			if !isNull {
				if watermarkTs, err = result.GetInt64(ctx, i, 6); err != nil {
					return err
				}
			}

			// Map iteration_state to state string (0=running, 1=error, 2=pause, 3=dropped)
			var stateStr string
			switch int8(iterationState) {
			case 0:
				stateStr = "running"
			case 1:
				stateStr = "error"
			case 2:
				stateStr = "pause"
			case 3:
				stateStr = "dropped"
			default:
				stateStr = "unknown"
			}

			// Convert watermark timestamp to time string
			var watermark interface{}
			if watermarkTs > 0 {
				// watermarkTs is physical timestamp in nanoseconds
				watermark = time.Unix(0, watermarkTs).Format("2006-01-02 15:04:05")
			}

			// Handle NULL values for db_name and table_name
			var dbNameVal interface{}
			if dbName != "" {
				dbNameVal = dbName
			}

			var tableNameVal interface{}
			if tableName != "" {
				tableNameVal = tableName
			}

			rs.AddRow([]interface{}{
				taskId,       // task_id
				dbNameVal,    // database_name
				tableNameVal, // table_name
				syncLevel,    // sync_level
				stateStr,     // state
				errorMessage, // error_message
				watermark,    // watermark
			})
		}
	}

	ses.SetMysqlResultSet(rs)

	return trySaveQueryResult(ctx, ses, rs)
}

// newAmbiguousPublicationCoverageError reports that a bare publication name
// matches several publications accessible to the caller, so SHOW PUBLICATION
// COVERAGE cannot resolve it deterministically. The owner list is sorted to
// keep the message independent of catalog row order.
func newAmbiguousPublicationCoverageError(ctx context.Context, pubName, accountName string, accessible []*pubsub.PubInfo) error {
	owners := make([]string, 0, len(accessible))
	for _, candidate := range accessible {
		if candidate.PubAccountName != "" {
			owners = append(owners, fmt.Sprintf("'%s'", candidate.PubAccountName))
		} else {
			owners = append(owners, fmt.Sprintf("account_id %d", candidate.PubAccountId))
		}
	}
	slices.Sort(owners)
	return moerr.NewInternalErrorf(ctx,
		"publication name '%s' is ambiguous: %d publications with this name owned by accounts %s are accessible to account '%s'",
		pubName, len(accessible), strings.Join(owners, ", "), accountName)
}

func doShowPublicationCoverage(ctx context.Context, ses *Session, spc *tree.ShowPublicationCoverage) (err error) {
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// Get current account name from session
	tenantInfo := ses.GetTenantInfo()
	if tenantInfo == nil {
		return moerr.NewInternalError(ctx, "failed to get tenant info")
	}
	accountName := tenantInfo.GetTenant()

	// Get candidate publications by name only (without filtering by current
	// account_id). This allows non-sys tenants to query publications created
	// by any account (e.g., sys tenant).
	pubInfos, err := getPubInfosByName(ctx, bh, spc.Name)
	if err != nil {
		return err
	}
	if len(pubInfos) == 0 {
		return moerr.NewInternalErrorf(ctx, "publication '%s' does not exist", spc.Name)
	}

	// Resolve which same-named publication the statement refers to and
	// authorize the access in one pass. The publication's owning account wins
	// over subscriber access: the mo_pubs primary key (account_id, pub_name)
	// makes that match unique. Otherwise every candidate the caller may access
	// is collected: any publication for the sys account, otherwise the ones
	// whose subscriber list contains the caller. Exactly one accessible
	// candidate resolves the reference; several make the name ambiguous because
	// the statement cannot qualify the owning account, so a deterministic
	// result is impossible; none rejects the caller, and an identically named
	// publication it cannot access must not shadow one it can.
	var pubInfo *pubsub.PubInfo
	var accessible []*pubsub.PubInfo
	for _, candidate := range pubInfos {
		if candidate.PubAccountId == tenantInfo.TenantID {
			pubInfo = candidate
			break
		}
		if tenantInfo.TenantID == catalog.System_Account || candidate.InSubAccounts(accountName) {
			accessible = append(accessible, candidate)
		}
	}
	if pubInfo == nil {
		switch len(accessible) {
		case 1:
			pubInfo = accessible[0]
		case 0:
			// pubInfo stays nil; the caller is rejected below.
		default:
			return newAmbiguousPublicationCoverageError(ctx, spc.Name, accountName, accessible)
		}
	}
	if pubInfo == nil {
		return moerr.NewInternalErrorf(ctx, "account '%s' is not allowed to access publication '%s'", accountName, spc.Name)
	}

	// Build result set with columns: Database, Table
	var rs = &MysqlResultSet{}
	for _, column := range publicationShowResultColumns(spc) {
		mysqlColumn, err := colDef2MysqlColumn(ctx, column)
		if err != nil {
			return err
		}
		rs.AddColumn(mysqlColumn)
	}

	if pubInfo.IsQuery() || pubInfo.InvalidScope {
		ses.SetMysqlResultSet(rs)
		return trySaveQueryResult(ctx, ses, rs)
	}

	// Get database name
	dbName := pubInfo.DbName

	// Check if this is account level (dbName == "*") or database level (dbName is specific but tables is "*")
	isAccountLevel := dbName == pubsub.TableAll
	isDatabaseLevel := dbName != pubsub.TableAll && pubInfo.TablesStr == pubsub.TableAll

	// Add marker row for account level or database level
	if isAccountLevel {
		// Account level: add db * table *
		rs.AddRow([]interface{}{pubsub.TableAll, pubsub.TableAll})
	} else if isDatabaseLevel {
		// Database level: add db dbname table *
		rs.AddRow([]interface{}{dbName, pubsub.TableAll})
	}

	// Get table list
	if pubInfo.TablesStr == pubsub.TableAll {
		// If table_list is "*", query all tables from mo_tables
		// For account level, we don't query tables since dbName is "*"
		if !isAccountLevel {
			systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
			querySQL := fmt.Sprintf(
				`SELECT relname FROM mo_catalog.mo_tables WHERE reldatabase = '%s' AND account_id = %d AND relkind != '%s' ORDER BY relname`,
				dbName, pubInfo.PubAccountId, catalog.SystemViewRel,
			)

			bh.ClearExecResultSet()
			if err = bh.Exec(systemCtx, querySQL); err != nil {
				return err
			}

			erArray, err := getResultSet(systemCtx, bh)
			if err != nil {
				return err
			}

			for _, result := range erArray {
				for i := uint64(0); i < result.GetRowCount(); i++ {
					tableName, err := result.GetString(systemCtx, i, 0)
					if err != nil {
						return err
					}
					rs.AddRow([]interface{}{dbName, tableName})
				}
			}
		}
	} else {
		// If table_list is specific tables, split by comma
		tableNames := strings.Split(pubInfo.TablesStr, pubsub.Sep)
		for _, tableName := range tableNames {
			tableName = strings.TrimSpace(tableName)
			if tableName != "" {
				rs.AddRow([]interface{}{dbName, tableName})
			}
		}
	}

	ses.SetMysqlResultSet(rs)
	return trySaveQueryResult(ctx, ses, rs)
}

func getDbIdAndType(ctx context.Context, bh BackgroundExec, dbName string) (dbId uint64, dbType string, err error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return 0, "", err
	}

	sql, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(accountId))
	if err != nil {
		return
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	if !execResultArrayHasData(erArray) {
		err = moerr.NewInternalErrorf(ctx, "database '%s' does not exist", dbName)
		return
	}

	if dbId, err = erArray[0].GetUint64(ctx, 0, 0); err != nil {
		return
	}

	if dbType, err = erArray[0].GetString(ctx, 0, 1); err != nil {
		return
	}

	return
}

// publicationSourceOwnerAuthorized reports whether publisherAccountID may
// publish a database physically owned by ownerAccountID under the given
// final target account ids. An ordinary publication publishes the
// publisher's own database; the sys account, the one cross-account actor
// every flow already trusts, may source any account's database. Any other
// publisher may source another account's database only when the publication
// grants no account visibility the owner lacks: its entire target set is the
// owner itself. A wider target set would let a general administrator expose
// the owner's data to third accounts without the owner granting anything,
// so it is rejected here at CREATE, ALTER and subscription admission, and
// runtime resolution keeps the publisher identity for such rows, which
// fails closed.
func publicationSourceOwnerAuthorized(publisherAccountID, ownerAccountID uint32, targetAccountIDs []uint32) bool {
	ownerOnly := true
	for _, targetAccountID := range targetAccountIDs {
		if targetAccountID != ownerAccountID {
			ownerOnly = false
			break
		}
	}
	return pubsub.PublicationSourceOwnerAuthorized(publisherAccountID, ownerAccountID, ownerOnly)
}

// publicationForeignSourceUnauthorizedError is the stable rejection of a
// foreign source that would expose the owner's database beyond the owner.
func publicationForeignSourceUnauthorizedError(
	ctx context.Context,
	publisherAccountID, ownerAccountID uint32,
	dbName string,
) error {
	return moerr.NewInternalErrorf(ctx,
		"account %d cannot publish database '%s' owned by account %d: a foreign source may be published by the sys account, or to the owner account alone",
		publisherAccountID, dbName, ownerAccountID)
}

// publicationTargetsAdmitForeignSource reports whether a persisted
// publication's target accounts keep a general publisher's foreign source
// inside the owner's existing visibility: every target must be the physical
// owner itself. An ACCOUNT ALL publication includes every account, so it
// never admits a general publisher's foreign source.
func publicationTargetsAdmitForeignSource(
	ctx context.Context,
	bh BackgroundExec,
	pubInfo *pubsub.PubInfo,
	ownerAccountID uint32,
) (bool, error) {
	if pubInfo.SubAccountsStr == pubsub.AccountAll {
		return false, nil
	}
	for _, accountName := range pubInfo.GetSubAccountNames() {
		accountID, _, err := getAccountIdAndStatusByName(
			defines.AttachAccountId(ctx, catalog.System_Account), bh, accountName)
		if err != nil {
			return false, err
		}
		if uint32(accountID) != ownerAccountID {
			return false, nil
		}
	}
	return true, nil
}

// resolvePublicationDatabaseByName resolves the publication's source database.
// The publisher's own database wins; only when it does not exist is the
// database searched among the target accounts, and such a foreign source is
// restricted by publicationSourceOwnerAuthorized.
func resolvePublicationDatabaseByName(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	targetAccountIDs []uint32,
) (databaseCtx context.Context, dbId uint64, dbType string, err error) {
	databaseCtx = ctx
	dbId, dbType, err = getDbIdAndType(ctx, bh, dbName)
	if err == nil {
		return
	}

	publisherAccountID, pubErr := defines.GetAccountId(ctx)
	if pubErr != nil {
		err = pubErr
		return
	}
	for _, accountID := range targetAccountIDs {
		dbId, dbType, err = getDbIdAndTypeForAccount(ctx, bh, dbName, accountID)
		if err == nil {
			if !publicationSourceOwnerAuthorized(publisherAccountID, accountID, targetAccountIDs) {
				err = publicationForeignSourceUnauthorizedError(ctx, publisherAccountID, accountID, dbName)
				return
			}
			databaseCtx = defines.AttachAccountId(ctx, accountID)
			return
		}
	}
	return
}

// lockPublicationDatabase pins the resolved physical source until the
// publication transaction commits. DROP DATABASE takes the same catalog key
// exclusively, then checks publication references after refreshing its RC
// snapshot. A replacement under the same name must not inherit this reference.
var lockPublicationDatabase = func(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	expectedID uint64,
) (dbType string, err error) {
	accountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	back, ok := bh.(*backExec)
	if !ok || back.backSes.upstream == nil {
		return "", moerr.NewInternalError(ctx, "publication database lock requires a session-backed executor")
	}
	if err = lockDatabaseCatalogRow(ctx, back.backSes.upstream, bh, accountID, dbName, lock.LockMode_Shared); err != nil {
		return "", err
	}
	sql, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(accountID))
	if err != nil {
		return "", err
	}
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return "", err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return "", err
	}
	if !execResultArrayHasData(erArray) {
		return "", moerr.NewInternalErrorf(ctx, "database '%s' does not exist", dbName)
	}
	id, err := erArray[0].GetUint64(ctx, 0, 0)
	if err != nil {
		return "", err
	}
	if id != expectedID {
		return "", moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	return erArray[0].GetString(ctx, 0, 1)
}

// getDbAccountIdAndTypeById resolves the exact database row already owned by a
// publication. Database IDs are allocated globally, while the stored name
// prevents a stale publication from binding to a renamed or replaced row.
func getDbAccountIdAndTypeById(
	ctx context.Context,
	bh BackgroundExec,
	dbName string,
	dbId uint64,
) (accountId uint32, dbType string, err error) {
	if err = inputNameIsInvalid(ctx, dbName); err != nil {
		return
	}

	sql := fmt.Sprintf(getDbAccountIdAndTypByIdFormat, dbId, sanitizeSQLInput(dbName))
	systemCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err = bh.Exec(systemCtx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(systemCtx, bh)
	if err != nil {
		return 0, "", err
	}
	if !execResultArrayHasData(erArray) {
		return 0, "", moerr.NewInternalErrorf(ctx, "database '%s' does not exist", dbName)
	}

	accountIdValue, err := erArray[0].GetUint64(systemCtx, 0, 0)
	if err != nil {
		return 0, "", err
	}
	if accountIdValue > uint64(^uint32(0)) {
		return 0, "", moerr.NewInternalErrorf(ctx, "invalid account id %d for database '%s'", accountIdValue, dbName)
	}
	if dbType, err = erArray[0].GetString(systemCtx, 0, 1); err != nil {
		return 0, "", err
	}
	return uint32(accountIdValue), dbType, nil
}

// getDbIdAndTypeForAccount tries to find database in the specified account
func getDbIdAndTypeForAccount(ctx context.Context, bh BackgroundExec, dbName string, accountId uint32) (dbId uint64, dbType string, err error) {
	sql, err := getSqlForGetDbIdAndType(ctx, dbName, true, uint64(accountId))
	if err != nil {
		return
	}

	// Use System_Account context to query mo_catalog.mo_database, as it's a system table
	// but filter by the specified accountId in SQL
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	if !execResultArrayHasData(erArray) {
		return 0, "", moerr.NewInternalErrorf(ctx, "database '%s' does not exist", dbName)
	}

	if dbId, err = erArray[0].GetUint64(ctx, 0, 0); err != nil {
		return
	}

	if dbType, err = erArray[0].GetString(ctx, 0, 1); err != nil {
		return
	}

	return
}

func showTablesFromDb(ctx context.Context, bh BackgroundExec, dbName string) (tables map[string]bool, err error) {
	sql := "show tables from " + sqlquote.Ident(dbName)

	bh.ClearExecResultSet()
	// A foreign-source publication stamps this read to the database owner's
	// account while a SHOW TABLES plan additionally applies the DDL session's
	// role metadata-visibility filter, which never contains that foreign
	// owner's objects - the read would come back empty and every explicit
	// table list would fail with "table not exists". Publication admission
	// already authorized the statement, so the read is trusted internal
	// discovery, like the other catalog-inspection paths.
	if err = bh.Exec(defines.AttachInternalExecutor(ctx), sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	tables = make(map[string]bool)
	for _, result := range erArray {
		for i := uint64(0); i < result.GetRowCount(); i++ {
			table, err := result.GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			tables[table] = true
		}
	}

	return
}

// pubTablesAllSelected reports whether an explicit table list selects every
// relation of the database (TABLE *).
func pubTablesAllSelected(table tree.TableNames) bool {
	return len(table) == 1 && string(table[0].ObjectName) == pubsub.TableAll
}

func resolvePubTableNames(ctx context.Context, bh BackgroundExec, dbName string, table tree.TableNames) (tablesNames []string, err error) {
	tablesInDb, err := showTablesFromDb(ctx, bh, dbName)
	if err != nil {
		return
	}

	tablesNames = make([]string, 0, len(table))
	seenTables := make(map[string]struct{}, len(table))
	for _, tableName := range table {
		tblName := string(tableName.ObjectName)
		if !tablesInDb[tblName] {
			err = moerr.NewInternalErrorf(ctx, "table '%s' not exists", tblName)
			return
		}
		if _, duplicate := seenTables[tblName]; duplicate {
			continue
		}
		seenTables[tblName] = struct{}{}
		tablesNames = append(tablesNames, tblName)
	}
	slices.Sort(tablesNames)

	return
}

// splitPublicationPersistedTableList reproduces the exact name sequence of a
// persisted publication table list. The list is written by strings.Join with
// pubsub.Sep and no filler bytes, and publication and subscription statements
// accept quoted identifiers whose bytes include leading or trailing spaces:
// the parser preserves those bytes, resolvePubTableNames stores them verbatim,
// and the subscriber's InSubMetaTables compares the exact names. Splitting
// must preserve every byte too - trimming here would validate a different
// name than the one published (' t' becomes 't', which fails admission or
// silently inspects a same-named trimmed relation instead) - so only
// genuinely empty segments are dropped.
func splitPublicationPersistedTableList(tables string) []string {
	names := make([]string, 0, 4)
	for _, name := range strings.Split(tables, pubsub.Sep) {
		if name != "" {
			names = append(names, name)
		}
	}
	return names
}

func getSetAccounts(
	ctx context.Context,
	setAccounts tree.IdentifierList,
	accNameInfoMap map[string]*pubsub.AccountInfo,
	curAccName string,
) (map[int32]*pubsub.AccountInfo, error) {
	accountMap := make(map[int32]*pubsub.AccountInfo)
	for _, acc := range setAccounts {
		accName := string(acc)

		accInfo, ok := accNameInfoMap[accName]
		if !ok {
			return nil, moerr.NewInternalErrorf(ctx, "not existed account name '%s'", accName)
		}
		accountMap[accInfo.Id] = accInfo
	}
	return accountMap, nil
}

func getAddAccounts(
	ctx context.Context,
	addAccounts tree.IdentifierList,
	oldSubAccounts map[int32]*pubsub.AccountInfo,
	accNameInfoMap map[string]*pubsub.AccountInfo,
	curAccName string,
) (map[int32]*pubsub.AccountInfo, error) {
	accountMap := make(map[int32]*pubsub.AccountInfo)
	for _, acc := range oldSubAccounts {
		accountMap[acc.Id] = acc
	}

	for _, acc := range addAccounts {
		accName := string(acc)

		accInfo, ok := accNameInfoMap[accName]
		if !ok {
			return nil, moerr.NewInternalErrorf(ctx, "not existed account name '%s'", accName)
		}
		accountMap[accInfo.Id] = accInfo
	}
	return accountMap, nil
}

func getDropAccounts(
	dropAccounts tree.IdentifierList,
	oldSubAccounts map[int32]*pubsub.AccountInfo,
	accNameInfoMap map[string]*pubsub.AccountInfo,
) (map[int32]*pubsub.AccountInfo, error) {
	accountMap := make(map[int32]*pubsub.AccountInfo)
	for _, acc := range oldSubAccounts {
		accountMap[acc.Id] = acc
	}

	for _, acc := range dropAccounts {
		accName := string(acc)
		if accInfo, ok := accNameInfoMap[accName]; ok {
			delete(accountMap, accInfo.Id)
		}
	}
	return accountMap, nil
}

func getSqlForUpdatePubInfo(ctx context.Context, pubName string, accountList string, comment string, dbName string, dbId uint64, tablesStr string, checkNameValid bool) (string, error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	if checkNameValid {
		if err = inputNameIsInvalid(ctx, pubName); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf(updatePubInfoFormat, sanitizeSQLInput(accountList), sanitizeSQLInput(comment), sanitizeSQLInput(dbName), dbId, sanitizeSQLInput(tablesStr), accountId, sanitizeSQLInput(pubName)), nil
}

func insertMoSubs(ctx context.Context, bh BackgroundExec, subInfo *pubsub.SubInfo) (err error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(insertIntoMoSubsFormat, subInfo.SubAccountId, sanitizeSQLInput(subInfo.SubAccountName), subInfo.PubAccountId, sanitizeSQLInput(subInfo.PubAccountName), sanitizeSQLInput(subInfo.PubName), sanitizeSQLInput(subInfo.PubDbName), sanitizeSQLInput(subInfo.PubTables), sanitizeSQLInput(subInfo.PubComment), subInfo.Status)
	return bh.Exec(ctx, sql)
}

// Keep the resolved subscriber IDs alive through catalog fanout. A name can be
// dropped and recreated between target selection and the mo_subs insert.
func lockPublicationTargetAccounts(ctx context.Context, bh BackgroundExec, targets map[int32]*pubsub.AccountInfo, all bool) error {
	if len(targets) == 0 {
		return nil
	}
	ids := make([]int32, 0, len(targets))
	for id := range targets {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	sql := "select account_id from mo_catalog.mo_account where account_id in (" + pubsub.JoinAccountIds(ids) + ")"
	var err error
	if all {
		err = bh.Exec(sysCtx, sql+" for share")
	} else {
		err = execWithExplicitPublicationAccountLocks(sysCtx, bh, sql, ids)
	}
	if err != nil {
		return err
	}
	rs, err := getResultSet(sysCtx, bh)
	if err != nil {
		return err
	}
	var n uint64
	for _, r := range rs {
		n += r.GetRowCount()
	}
	if n != uint64(len(ids)) {
		return moerr.NewTxnNeedRetry(ctx)
	}
	return nil
}

func batchInsertMoSubs(
	ctx context.Context,
	bh BackgroundExec,
	pubAccountId int32, pubAccountName,
	pubName, pubDbName, pubTables, pubComment string,
	accIds []int32,
	accIdInfoMap map[int32]*pubsub.AccountInfo,
) (err error) {
	if len(accIds) == 0 {
		return
	}

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	values := make([]string, 0, len(accIds))
	// sub_account_id, sub_account_name, pub_account_id, pub_account_name, pub_name, pub_database, pub_tables, pub_time, pub_comment, status
	valuesFormat := "(%d, '%s', %d, '%s', '%s', '%s', '%s', now(), '%s', %d)"
	escapedAccount := sanitizeSQLInput(pubAccountName)
	escapedName := sanitizeSQLInput(pubName)
	escapedDB := sanitizeSQLInput(pubDbName)
	escapedTables := sanitizeSQLInput(pubTables)
	escapedComment := sanitizeSQLInput(pubComment)
	for _, accId := range accIds {
		values = append(values, fmt.Sprintf(valuesFormat,
			accId, sanitizeSQLInput(accIdInfoMap[accId].Name),
			pubAccountId, escapedAccount,
			escapedName, escapedDB, escapedTables, escapedComment,
			pubsub.SubStatusNormal,
		))
	}
	sql := fmt.Sprintf(batchInsertIntoMoSubsFormat, strings.Join(values, ","))
	return bh.Exec(ctx, sql)
}

func batchUpdateMoSubs(
	ctx context.Context,
	bh BackgroundExec,
	pubDbName, pubTables, pubComment string,
	status pubsub.SubStatus,
	pubAccountName, pubName string,
	accIds []int32,
) (err error) {
	if len(accIds) == 0 {
		return
	}

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(batchUpdateMoSubsFormat,
		sanitizeSQLInput(pubDbName), sanitizeSQLInput(pubTables), sanitizeSQLInput(pubComment),
		status,
		sanitizeSQLInput(pubAccountName), sanitizeSQLInput(pubName),
		pubsub.JoinAccountIds(accIds),
	)
	return bh.Exec(ctx, sql)
}

func deleteMoSubsBySubAccountId(ctx context.Context, bh BackgroundExec) (err error) {
	subAccountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(deleteMoSubsRecordsBySubAccountIdFormat, subAccountId)
	return bh.Exec(ctx, sql)
}

func batchDeleteMoSubs(
	ctx context.Context,
	bh BackgroundExec,
	pubAccountName, pubName string,
	accIds []int32,
) (err error) {
	if len(accIds) == 0 {
		return
	}

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	sql := fmt.Sprintf(batchDeleteMoSubsFormat,
		sanitizeSQLInput(pubAccountName), sanitizeSQLInput(pubName),
		pubsub.JoinAccountIds(accIds),
	)
	return bh.Exec(ctx, sql)
}

func getSubscriptionMeta(ctx context.Context, dbName string, ses FeSession, txn TxnOperator, bh BackgroundExec) (*plan.SubscriptionMeta, error) {
	dbMeta, err := getPu(ses.GetService()).StorageEngine.Database(ctx, dbName, txn)
	if err != nil {
		// ExpectedEOB means the database is not visible at the current snapshot
		// (e.g., cross-CN visibility race). A non-visible database cannot be a
		// subscription — return (nil, nil) so callers proceed normally and the
		// actual database access in getRelation() handles the error with proper context.
		if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
			return nil, nil
		}
		ses.Errorf(ctx, "Get Subscription database %s meta error: %s", dbName, err.Error())
		return nil, moerr.NewNoDB(ctx)
	}

	if dbMeta.IsSubscription(ctx) {
		return checkSubscriptionValid(ctx, ses, dbName, bh)
	}
	return nil, nil
}

// getAccountIdAndStatusByName resolves one account's id and status through
// the system account's catalog, so the caller's own tenant context cannot
// hide the account. The publication metadata paths resolve the publisher
// account id this way.
func getAccountIdAndStatusByName(ctx context.Context, bh BackgroundExec, pubAccountName string) (accId int64, accStatus string, err error) {
	sql, err := getSqlForAccountIdAndStatus(ctx, pubAccountName, true)
	if err != nil {
		return
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	if !execResultArrayHasData(erArray) {
		err = moerr.NewInternalErrorf(ctx, "there is no publication account %s", pubAccountName)
		return
	}
	if accId, err = erArray[0].GetInt64(ctx, 0, 0); err != nil {
		return
	}

	if accStatus, err = erArray[0].GetString(ctx, 0, 1); err != nil {
		return
	}

	if accStatus == tree.AccountStatusSuspend.String() {
		err = moerr.NewInternalErrorf(ctx, "the account %s is suspended", pubAccountName)
		return
	}

	return
}

type subscriptionRestoreReplayKey struct{}

// subscriptionRestoreReplay permits admission of one historical subscription
// alias. CREATE must still consume an authorized mo_subs row for this account.
type subscriptionRestoreReplay struct {
	accountID         uint32
	database          string
	publisher         string
	name              string
	queryDefinitionID string
}

func (replay subscriptionRestoreReplay) matches(ctx context.Context, database, publisher, name string) bool {
	accountID, err := defines.GetAccountId(ctx)
	return err == nil && replay.accountID == accountID &&
		replay.database == database && replay.publisher == publisher && replay.name == name
}

func matchesQueryPublicationDefinition(publication *pubsub.PubInfo, definitionID string) bool {
	if definitionID == "" || !publication.IsQuery() || publication.InvalidScope {
		return false
	}
	definition, err := pubsub.DecodeQueryPublication(publication.QueryDefinition)
	return err == nil && definition.ID == definitionID
}

func checkSubscriptionValidCommon(ctx context.Context, ses FeSession, subName, pubAccountName, pubName string, bh BackgroundExec) (*plan.SubscriptionMeta, error) {
	var subscriber string
	if tenant := ses.GetTenantInfo(); tenant != nil {
		subscriber = tenant.GetTenant()
	}
	return checkPublicationForSubscriber(ctx, ses, subscriber, subName, pubAccountName, pubName, bh, "")
}

func checkPublicationForSubscriber(ctx context.Context, ses FeSession, subscriber, subName, pubAccountName, pubName string, bh BackgroundExec, historicalQueryDefinitionID string) (subMeta *plan.SubscriptionMeta, err error) {
	start := time.Now()
	defer func() {
		v2.CheckSubValidDurationHistogram.Observe(time.Since(start).Seconds())
	}()

	if subscriber != "" && pubAccountName == subscriber {
		err = moerr.NewInternalError(ctx, "can not subscribe to self")
		return
	}

	newCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	//get pubAccountId from publication info
	var accId int64
	if accId, _, err = getAccountIdAndStatusByName(newCtx, bh, pubAccountName); err != nil {
		return
	}

	//check the publication is already exist or not
	newCtx = defines.AttachAccountId(ctx, uint32(accId))
	pubInfo, err := getPubInfo(newCtx, bh, pubName)
	if err != nil {
		return
	}
	if pubInfo == nil {
		err = moerr.NewInternalErrorf(newCtx, "there is no publication %s", pubName)
		return
	}

	if subscriber != "" && !pubInfo.InSubAccounts(subscriber) {
		ses.Error(ctx,
			"checkSubscriptionValidCommon",
			zap.String("subName", subName),
			zap.String("pubAccountName", pubAccountName),
			zap.String("pubName", pubName),
			zap.String("databaseName", pubInfo.DbName),
			zap.String("accountList", pubInfo.SubAccountsStr),
			zap.String("tenant", subscriber))
		err = moerr.NewInternalErrorf(newCtx, "the account %s is not allowed to subscribe the publication %s", subscriber, pubName)
		return
	}

	// A publisher restore may rebind physical source IDs. Only the same
	// logical definition can justify recreating an unavailable QUERY alias.
	if pubInfo.InvalidScope || (pubInfo.QueryUnavailable && !matchesQueryPublicationDefinition(pubInfo, historicalQueryDefinitionID)) {
		return nil, moerr.NewInvalidInputf(ctx, "publication %s is unavailable", pubName)
	}

	subMeta = &plan.SubscriptionMeta{
		Name:        pubName,
		AccountId:   int32(accId),
		DbName:      pubInfo.DbName,
		AccountName: pubAccountName,
		SubName:     subName,
		Tables:      pubInfo.TablesStr,
	}
	if pubInfo.IsQuery() {
		subMeta.QueryDatabaseId = pubInfo.DbId
		subMeta.QueryDefinition = pubInfo.QueryDefinition
		return subMeta, nil
	}

	if pubInfo.DbId != 0 {
		// The subscription must resolve its published objects in the account
		// that physically owns the published database - the same identity
		// CREATE, ALTER and subscription admission validate. It coincides
		// with the publisher for ordinary publications; a publication can
		// also source a database owned by one of its target accounts, and
		// those relations must resolve against that account at query, SHOW
		// and clone time too, because every consumer of this metadata
		// routes relations through it. Legacy publications without a
		// persisted database identity keep resolving through the publisher.
		// Foreign sources follow publicationSourceOwnerAuthorized: the sys
		// account and owner-only target sets resolve through the physical
		// owner, and any other general-publisher row is rejected with the
		// stable authorization error instead of silently resolving a
		// same-named publisher database.
		sourceAccountID, _, dbErr := getDbAccountIdAndTypeById(newCtx, bh, pubInfo.DbName, pubInfo.DbId)
		if dbErr != nil {
			err = dbErr
			return
		}
		resolvePhysicalSource := pubsub.PublicationSourceOwnerAuthorized(uint32(accId), sourceAccountID, false)
		if !resolvePhysicalSource {
			admitted, admErr := publicationTargetsAdmitForeignSource(newCtx, bh, pubInfo, sourceAccountID)
			if admErr != nil {
				err = admErr
				return
			}
			resolvePhysicalSource = pubsub.PublicationSourceOwnerAuthorized(uint32(accId), sourceAccountID, admitted)
		}
		if !resolvePhysicalSource {
			// Keeping the publisher identity would silently resolve a
			// same-named database of the publisher instead of the persisted
			// source, so the unauthorized row fails closed with the stable
			// authorization error on every statement path (query, USE, SHOW,
			// clone) and subscription admission alike.
			err = publicationForeignSourceUnauthorizedError(newCtx, uint32(accId), sourceAccountID, pubInfo.DbName)
			return
		}
		subMeta.AccountId = int32(sourceAccountID)
	}
	return
}

// checkSubscriptionValidForCreate is the admission path of CREATE DATABASE
// ... FROM account PUBLICATION: besides the runtime metadata checks it
// revalidates the publication's explicit table list against the subscribing
// account. Publications created before scope validation existed, or whose
// views were redefined after creation, may otherwise hand the subscriber a
// database with unusable views. Runtime resolves (query, USE) keep the
// metadata-only checks of checkSubscriptionValidCommon so one broken view
// cannot fail queries of healthy tables in the same subscription.
func checkSubscriptionValidForCreate(
	ctx context.Context,
	ses FeSession,
	subName, pubAccountName, pubName string,
	bh BackgroundExec,
) (subMeta *plan.SubscriptionMeta, err error) {
	replay, restoring := ctx.Value(subscriptionRestoreReplayKey{}).(subscriptionRestoreReplay)
	if restoring && replay.matches(ctx, subName, pubAccountName, pubName) {
		// A background CREATE can run for another account or without a session
		// tenant. Evaluate the current publication against the target subscriber.
		var subscriber string
		if tenant := ses.GetTenantInfo(); tenant != nil && tenant.GetTenantID() == replay.accountID {
			subscriber = tenant.GetTenant()
		} else {
			subscriber, err = resolveAccountNameByID(ctx, bh, replay.accountID)
			if err != nil {
				return nil, err
			}
		}
		subMeta, err = checkPublicationForSubscriber(ctx, ses, subscriber, subName, pubAccountName, pubName, bh, replay.queryDefinitionID)
	} else {
		subMeta, err = checkSubscriptionValidCommon(ctx, ses, subName, pubAccountName, pubName, bh)
	}
	if err != nil || subMeta == nil {
		return
	}
	// Whole-database publications carry no explicit list to revalidate. The
	// source-owner authorization of checkSubscriptionValidCommon has already
	// run at this point: an unauthorized persisted foreign source fails there,
	// before this early return can admit a subscription to it.
	if subMeta.QueryDefinition != "" || strings.ToLower(subMeta.Tables) == pubsub.TableAll {
		return
	}
	subscriberAccountID, err := defines.GetAccountId(ctx)
	if err != nil {
		return
	}
	tableNames := splitPublicationPersistedTableList(subMeta.Tables)
	// The publication owner is not necessarily the owner of the published
	// database: CREATE and ALTER resolve the source database into one of the
	// target accounts and keep its physical identity in the catalog. Resolve
	// that identity the same way ALTER does, and validate the table list in
	// the physical source account - the same catalog those paths validated.
	// The publication row itself stays readable through its publisher, whose
	// id the subscription metadata carried before the physical identity was
	// resolved into it.
	publisherAccountID, _, accErr := getAccountIdAndStatusByName(
		defines.AttachAccountId(ctx, catalog.System_Account), bh, pubAccountName)
	if accErr != nil {
		err = accErr
		return
	}
	pubInfo, err := getPubInfo(defines.AttachAccountId(ctx, uint32(publisherAccountID)), bh, pubName)
	if err != nil {
		return
	}
	if pubInfo == nil {
		err = moerr.NewInternalErrorf(ctx, "publication '%s' is no longer valid", pubName)
		return
	}
	sourceAccountID := uint32(subMeta.AccountId)
	if pubInfo.DbId != 0 {
		physicalAccountID, _, dbErr := getDbAccountIdAndTypeById(ctx, bh, pubInfo.DbName, pubInfo.DbId)
		if dbErr != nil {
			err = dbErr
			return
		}
		// Foreign sources follow publicationSourceOwnerAuthorized even for
		// rows created before the CREATE-time rule existed: the sys account
		// and owner-only target sets stay admitted, and a general publisher's
		// row that would expose the owner's database beyond the owner is
		// rejected here instead of creating an unusable subscription.
		authorized := pubsub.PublicationSourceOwnerAuthorized(uint32(publisherAccountID), physicalAccountID, false)
		if !authorized {
			ownerOnly, admitErr := publicationTargetsAdmitForeignSource(ctx, bh, pubInfo, physicalAccountID)
			if admitErr != nil {
				err = admitErr
				return
			}
			authorized = pubsub.PublicationSourceOwnerAuthorized(uint32(publisherAccountID), physicalAccountID, ownerOnly)
		}
		if !authorized {
			err = publicationForeignSourceUnauthorizedError(ctx, uint32(publisherAccountID), physicalAccountID, pubInfo.DbName)
			return
		}
		sourceAccountID = physicalAccountID
	}
	var lowerCaseTableNames int64
	if lowerCaseTableNames, err = publicationSessionLowerCaseTableNames(ctx, ses); err != nil {
		return
	}
	err = validatePublicationTableScope(
		defines.AttachAccountId(ctx, sourceAccountID), bh, pubInfo.DbName, tableNames,
		[]uint32{subscriberAccountID}, lowerCaseTableNames)
	return
}

// resolveSubscriptionSourceAccounts rewrites the account identity of every
// subscription metadata entry to the account that physically owns its
// published database, the same identity checkSubscriptionValidCommon resolves
// for the direct statement paths. The metadata enumeration path feeds every
// subscription-aware metadata consumer - the INFORMATION_SCHEMA.STATISTICS
// publisher branches, SHOW and snapshot recovery - so those consumers must
// read the physical source catalog too, or a foreign-source publication would
// answer data queries from its owner while reporting statistics from a
// same-named database of the publisher. Authorization follows
// publicationSourceOwnerAuthorized: ordinary publications keep the publisher
// (which is also the owner) and admitted foreign sources resolve to the
// physical owner. An unauthorized foreign-source row is dropped from the
// enumeration rather than left on the publisher identity, which would let a
// same-named publisher database substitute its objects for the persisted
// source; that subscription already fails closed on every statement path.
// The authorized entries are returned.
func resolveSubscriptionSourceAccounts(
	ctx context.Context,
	bh BackgroundExec,
	metas []*plan.SubscriptionMeta,
) ([]*plan.SubscriptionMeta, error) {
	pubInfos := make(map[uint32]map[string]*pubsub.PubInfo)
	owners := make(map[uint64]uint32)
	authorized := make([]*plan.SubscriptionMeta, 0, len(metas))
	for _, meta := range metas {
		if meta == nil {
			continue
		}
		publisherAccountID := uint32(meta.AccountId)
		byName, ok := pubInfos[publisherAccountID]
		if !ok {
			byName = make(map[string]*pubsub.PubInfo)
			pubInfos[publisherAccountID] = byName
		}
		pubInfo, ok := byName[meta.Name]
		if !ok {
			var pubErr error
			pubInfo, pubErr = getPubInfo(defines.AttachAccountId(ctx, publisherAccountID), bh, meta.Name)
			if pubErr != nil {
				return nil, pubErr
			}
			byName[meta.Name] = pubInfo
		}
		if pubInfo != nil && (pubInfo.IsQuery() || pubInfo.InvalidScope) {
			// This provider serves physical catalog branches, such as
			// STATISTICS. Logical metadata is emitted separately.
			continue
		}
		if pubInfo == nil || pubInfo.DbId == 0 {
			// Account-level publications and rows whose publication vanished
			// keep the publisher identity; nothing is substituted.
			authorized = append(authorized, meta)
			continue
		}
		owner, ok := owners[pubInfo.DbId]
		if !ok {
			var dbErr error
			owner, _, dbErr = getDbAccountIdAndTypeById(ctx, bh, pubInfo.DbName, pubInfo.DbId)
			if dbErr != nil {
				return nil, dbErr
			}
			owners[pubInfo.DbId] = owner
		}
		resolveOwner := pubsub.PublicationSourceOwnerAuthorized(publisherAccountID, owner, false)
		if !resolveOwner {
			admittedByTargets, admErr := publicationTargetsAdmitForeignSource(ctx, bh, pubInfo, owner)
			if admErr != nil {
				return nil, admErr
			}
			resolveOwner = pubsub.PublicationSourceOwnerAuthorized(publisherAccountID, owner, admittedByTargets)
		}
		if !resolveOwner {
			// An unauthorized foreign source must not enumerate through the
			// publisher identity: a same-named publisher database would
			// substitute its objects for the persisted source.
			continue
		}
		meta.AccountId = int32(owner)
		authorized = append(authorized, meta)
	}
	return authorized, nil
}

func readSubscriptionAlias(ctx context.Context, bh BackgroundExec, dbName string) (*pubsub.SubInfo, error) {
	subInfos, err := getSubInfosFromSub(ctx, bh, dbName)
	if err != nil {
		return nil, err
	} else if len(subInfos) == 0 {
		return nil, moerr.NewInternalErrorf(ctx, "there is no subscription for database %s", dbName)
	}

	return subInfos[0], nil
}

func checkSubscriptionValid(ctx context.Context, ses FeSession, dbName string, data BackgroundExec) (meta *plan.SubscriptionMeta, err error) {
	subInfo, err := readSubscriptionAlias(ctx, data, dbName)
	if err != nil {
		return nil, err
	}
	// The alias was read at data T. Its publication is a current access
	// boundary, not data: an older SI transaction must not revive membership,
	// table scope or a withdrawn publication. Reuse the statement's admitted
	// authorization snapshot and the canonical publication resolver.
	authority := data
	if owner := upstreamUserSession(ses); owner != nil && authorizationEpochFor(ctx, owner) != nil {
		authorityCtx := defines.AttachAccountId(ctx, owner.GetTenantInfo().GetTenantID())
		opts, optionErr := authorizationReadOption(authorityCtx, owner, &BackgroundExecOption{})
		if optionErr != nil {
			return nil, optionErr
		}
		authority = owner.GetBackgroundExec(authorityCtx, opts)
		defer authority.Close()
		if err = authority.Exec(authorityCtx, "begin;"); err != nil {
			return nil, err
		}
		defer func() { err = finishTxn(authorityCtx, authority, err) }()
	}
	return queryPublicationSubscriptionAtStatement(ctx, ses, subInfo, data, authority)
}

// The data namespace supplies the alias and subscriber identity; the caller
// still controls whether a cross-account snapshot can be accessed.
func checkBoundSubscription(ctx context.Context, ses FeSession, sub *pubsub.SubInfo, authority BackgroundExec) (*plan.SubscriptionMeta, error) {
	subscriberID := uint32(sub.SubAccountId)
	if tenant := ses.GetTenantInfo(); tenant != nil && subscriberID != tenant.GetTenantID() {
		if !tenant.IsSysTenant() || !tenant.IsAdminRole() {
			return nil, moerr.NewInternalError(ctx, "cross-account subscription metadata requires system administrator")
		}
		subscriber, err := resolveAccountNameByID(ctx, authority, subscriberID)
		if err != nil {
			return nil, err
		}
		return checkPublicationForSubscriber(ctx, ses, subscriber, sub.SubName, sub.PubAccountName, sub.PubName, authority, "")
	}
	return checkSubscriptionValidCommon(ctx, ses, sub.SubName, sub.PubAccountName, sub.PubName, authority)
}

func isDbPublishing(ctx context.Context, dbName string, ses FeSession) (ok bool, err error) {
	if _, isSysDb := sysDatabases[dbName]; isSysDb {
		return
	}

	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	var (
		sql     string
		erArray []ExecResult
		count   int64
	)

	if sql, err = getSqlForDbPubCount(ctx, dbName); err != nil {
		return
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
		return
	}

	if erArray, err = getResultSet(ctx, bh); err != nil {
		return
	}
	if !execResultArrayHasData(erArray) {
		err = moerr.NewInternalErrorf(ctx, "there is no publication for database %s", dbName)
		return
	}

	count, err = erArray[0].GetInt64(ctx, 0, 0)
	ok = count > 0
	return
}

func dropSubAccountNameInSubAccounts(ctx context.Context, bh BackgroundExec, pubAccountId int32, pubName, subAccountName string) (err error) {
	pubInfo, err := getPubInfo(defines.AttachAccountId(ctx, uint32(pubAccountId)), bh, pubName)
	if err != nil {
		return err
	} else if pubInfo == nil {
		return
	}

	accountNames := pubInfo.GetSubAccountNames()
	idx := slices.Index(accountNames, subAccountName)
	// if not in accountNames, return
	if idx == -1 {
		return
	}

	var str string
	str1 := strings.Join(accountNames[:idx], pubsub.Sep)
	str2 := strings.Join(accountNames[idx+1:], pubsub.Sep)
	if len(str1) == 0 {
		str = str2
	} else if len(str2) == 0 {
		str = str1
	} else {
		str = str1 + pubsub.Sep + str2
	}
	sql := fmt.Sprintf(updatePubInfoAccountListFormat, str, pubAccountId, sanitizeSQLInput(pubName))

	return bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql)
}

func getSqlForInsertIntoMoPubs(ctx context.Context, accountId uint32, accountName string, pubName, databaseName string, databaseId uint64, allTable bool, tableList, accountList string, comment string, checkNameValid bool) (string, error) {
	if checkNameValid {
		if err := inputNameIsInvalid(ctx, pubName, databaseName); err != nil {
			return "", err
		}
	}

	return fmt.Sprintf(insertIntoMoPubsFormat, accountId, sanitizeSQLInput(accountName), sanitizeSQLInput(pubName), sanitizeSQLInput(databaseName), databaseId, allTable, sanitizeSQLInput(tableList), sanitizeSQLInput(accountList), defines.GetRoleId(ctx), defines.GetUserId(ctx), sanitizeSQLInput(comment)), nil
}

func getSqlForGetDbIdAndType(ctx context.Context, dbName string, checkNameValid bool, accountId uint64) (string, error) {
	if checkNameValid {
		if err := inputNameIsInvalid(ctx, dbName); err != nil {
			return "", err
		}
	}
	return fmt.Sprintf(getDbIdAndTypFormat, sanitizeSQLInput(dbName), accountId), nil
}

func getSqlForDropPubInfo(ctx context.Context, pubName string, checkNameValid bool) (string, error) {
	if checkNameValid {
		if err := inputNameIsInvalid(ctx, pubName); err != nil {
			return "", err
		}
	}

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(dropPubFormat, accountId, sanitizeSQLInput(pubName)), nil
}

func getSqlForDbPubCount(ctx context.Context, dbName string) (string, error) {
	if err := inputNameIsInvalid(ctx, dbName); err != nil {
		return "", err
	}

	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getDbPubCountFormat, accountId, sanitizeSQLInput(dbName)), nil
}

func checkColExists(ctx context.Context, bh BackgroundExec, dbName, tblName, colName string) (exists bool, err error) {
	// These compatibility checks describe sys-owned catalog tables, not the
	// tenant rows stored in them. Include the leading catalog primary-key part
	// so a check does not scan every tenant's column metadata.
	sql := fmt.Sprintf("select 1 from mo_catalog.mo_columns where account_id = %d and att_database = '%s' and att_relname = '%s' and attname = '%s'", catalog.System_Account, dbName, tblName, colName)

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}

	return execResultArrayHasData(erArray), nil
}

// parseSubscriptionUri parses URI in format: mysql://<account>#<user>:<password>@<host>:<port>
// Returns account, user, password, host, port
func parseSubscriptionUri(uri string) (account, user, password, host string, port int, err error) {
	const uriPrefix = "mysql://"
	if !strings.HasPrefix(uri, uriPrefix) {
		return "", "", "", "", 0, moerr.NewInternalErrorNoCtx("invalid URI format, must start with mysql://")
	}

	rest := uri[len(uriPrefix):]
	// Split by @ to separate credentials from host:port
	parts := strings.Split(rest, "@")
	if len(parts) != 2 {
		return "", "", "", "", 0, moerr.NewInternalErrorNoCtx("invalid URI format, missing @ separator")
	}

	// Parse credentials part: account#user:password or user:password
	credPart := parts[0]
	var accountPart, userPassPart string
	if strings.Contains(credPart, "#") {
		credParts := strings.SplitN(credPart, "#", 2)
		accountPart = credParts[0]
		userPassPart = credParts[1]
	} else {
		userPassPart = credPart
	}

	// Parse user:password
	userPassParts := strings.SplitN(userPassPart, ":", 2)
	if len(userPassParts) != 2 {
		return "", "", "", "", 0, moerr.NewInternalErrorNoCtx("invalid URI format, missing password")
	}
	user = userPassParts[0]
	password = userPassParts[1]

	// Parse host:port
	hostPortPart := parts[1]
	hostPortParts := strings.Split(hostPortPart, ":")
	if len(hostPortParts) != 2 {
		return "", "", "", "", 0, moerr.NewInternalErrorNoCtx("invalid URI format, missing port")
	}
	host = hostPortParts[0]
	portInt, err := strconv.Atoi(hostPortParts[1])
	if err != nil {
		return "", "", "", "", 0, moerr.NewInternalErrorNoCtx(fmt.Sprintf("invalid port: %v", err))
	}
	port = portInt

	return accountPart, user, password, host, port, nil
}

// newUpstreamExecutorFunc is a variable to allow mocking in tests
var newUpstreamExecutorFunc = publication.NewUpstreamExecutor

// checkUpstreamPublicationCoverage checks if the database/table is covered by the publication in upstream cluster
func checkUpstreamPublicationCoverage(
	ctx context.Context,
	account, user, password, host string,
	port int,
	pubName string,
	syncLevel string,
	dbName string,
	tableName string,
) error {
	// Create upstream executor to connect to upstream cluster
	upstreamExecutor, err := newUpstreamExecutorFunc(account, user, password, host, port, 3, 30*time.Second, "30s", publication.NewUpstreamConnectionClassifier())
	if err != nil {
		return moerr.NewInternalErrorf(ctx, "failed to connect to upstream cluster: %v", err)
	}
	defer upstreamExecutor.Close()

	// Execute SHOW PUBLICATION COVERAGE on upstream
	coverageSQL := fmt.Sprintf("SHOW PUBLICATION COVERAGE `%s`", strings.ReplaceAll(pubName, "`", "``"))
	result, cancel, err := upstreamExecutor.ExecSQL(ctx, nil, publication.InvalidAccountID, coverageSQL, false, false, 0)
	if err != nil {
		return moerr.NewInternalErrorf(ctx, "failed to check publication coverage on upstream: %v", err)
	}
	defer cancel()
	defer result.Close()
	// Read coverage results
	coverageMap := make(map[string]map[string]bool) // dbName -> tableName -> exists
	for result.Next() {
		var coverageDbName, coverageTableName string
		if err := result.Scan(&coverageDbName, &coverageTableName); err != nil {
			return moerr.NewInternalErrorf(ctx, "failed to read coverage results: %v", err)
		}

		if coverageMap[coverageDbName] == nil {
			coverageMap[coverageDbName] = make(map[string]bool)
		}
		coverageMap[coverageDbName][coverageTableName] = true
	}

	// Check for errors during iteration
	if err := result.Err(); err != nil {
		return moerr.NewInternalErrorf(ctx, "error while reading coverage results: %v", err)
	}

	// Check if the requested database/table is covered based on sync level
	if syncLevel == "account" {
		// For account level, must find db * table * marker row
		if tables, exists := coverageMap[pubsub.TableAll]; !exists || !tables[pubsub.TableAll] {
			return moerr.NewInternalErrorf(ctx, "publication '%s' is not account level in upstream cluster", pubName)
		}
	} else if syncLevel == "database" {
		// For database level, must find db dbname table * marker row
		if tables, exists := coverageMap[dbName]; !exists || !tables[pubsub.TableAll] {
			return moerr.NewInternalErrorf(ctx, "database '%s' is not covered by publication '%s' in upstream cluster", dbName, pubName)
		}
	} else if syncLevel == "table" {
		// Check if table is covered
		if tables, exists := coverageMap[dbName]; !exists {
			return moerr.NewInternalErrorf(ctx, "database '%s' is not covered by publication '%s' in upstream cluster", dbName, pubName)
		} else if !tables[tableName] {
			return moerr.NewInternalErrorf(ctx, "table '%s.%s' is not covered by publication '%s' in upstream cluster", dbName, tableName, pubName)
		}
	}

	return nil
}

func subscriptionSyncLevel(cs *tree.CreateSubscription) string {
	if !cs.IsDatabase {
		return "table"
	}
	if cs.DbName == "" {
		return "account"
	}
	return "database"
}

func doCreateSubscription(ctx context.Context, ses *Session, cs *tree.CreateSubscription) (err error) {
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{internalExecution: true})
	defer bh.Close()

	tenantInfo := ses.GetTenantInfo()
	if !tenantInfo.IsAdminRole() {
		return moerr.NewInternalError(ctx, "only admin can create subscription")
	}

	if err = bh.Exec(ctx, "begin;"); err != nil {
		return
	}
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()

	ctx = defines.AttachAccount(ctx, tenantInfo.TenantID, tenantInfo.GetUserID(), tenantInfo.GetDefaultRoleID())
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return err
	}

	// Parse URI
	account, user, password, host, port, err := parseSubscriptionUri(cs.FromUri)
	if err != nil {
		return err
	}

	// Initialize AES key for encryption (similar to CDC)
	// Query the data key from mo_data_key table
	querySql := cdc.CDCSQLBuilder.GetDataKeySQL(uint64(catalog.System_Account), cdc.InitKeyId)
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, querySql); err != nil {
		return err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if len(erArray) == 0 || erArray[0].GetRowCount() == 0 {
		return moerr.NewInternalError(ctx, "no data key")
	}
	encryptedKey, err := erArray[0].GetString(ctx, 0, 0)
	if err != nil {
		return err
	}
	// Get KeyEncryptionKey from service
	pu := getPu(ses.GetService())
	aesKey, err := cdc.AesCFBDecodeWithKey(
		ctx,
		encryptedKey,
		[]byte(pu.SV.KeyEncryptionKey),
	)
	if err != nil {
		return err
	}

	// Create UriInfo and encrypt password
	uriInfo := cdc.UriInfo{
		User:     user,
		Password: password,
		Ip:       host,
		Port:     port,
	}
	encodedPassword, err := cdc.AesCFBEncodeWithKey([]byte(uriInfo.Password), []byte(aesKey))
	if err != nil {
		return err
	}

	// Build encrypted URI (similar to CDC format)
	// Format: mysql://account#user:encrypted_password@host:port
	// Always use account#user format for consistency, even if account is empty
	var encryptedUri string
	if account != "" {
		encryptedUri = fmt.Sprintf("mysql://%s#%s:%s@%s:%d", account, user, encodedPassword, host, port)
	} else {
		// Use empty account prefix for consistency
		encryptedUri = fmt.Sprintf("mysql://#%s:%s@%s:%d", user, encodedPassword, host, port)
	}

	syncLevel := subscriptionSyncLevel(cs)

	// Validate level and corresponding names
	if syncLevel == "account" {
		// For account level, dbName and tableName should be empty
		// No validation needed as they are already empty
		// Use current account ID (already set above)
	} else if syncLevel == "database" {
		// For database level, check dbName is not empty
		if string(cs.DbName) == "" {
			return moerr.NewInternalError(ctx, "database name cannot be empty for database level subscription")
		}
	} else {
		// For table level, check tableName is not empty
		if cs.TableName == "" {
			return moerr.NewInternalError(ctx, "table name cannot be empty for table level subscription")
		}
	}

	// Build sync_config JSON
	syncConfig := map[string]interface{}{}
	if cs.SyncInterval > 0 {
		syncConfig["sync_interval"] = cs.SyncInterval
	}
	syncConfigJSON, err := json.Marshal(syncConfig)
	if err != nil {
		return err
	}

	// Build INSERT SQL
	var dbName, tableName string
	if syncLevel == "account" {
		// For account level, both dbName and tableName should be empty
		dbName = ""
		tableName = ""
	} else if syncLevel == "database" {
		// For database level, dbName is required, tableName is empty
		dbName = string(cs.DbName)
		tableName = ""
	} else {
		// For table level, both dbName and tableName are required
		tableName = cs.TableName
		// First try to use database name from table name (e.g., `t`.`t`)
		if string(cs.DbName) != "" {
			dbName = string(cs.DbName)
		} else {
			// Fall back to current database context if not specified in table name
			dbName = ses.GetDatabaseName()
		}
		// For table level, check dbName is not empty after getting current database
		if dbName == "" {
			return moerr.NewInternalError(ctx, "database name cannot be empty for table level subscription")
		}
	}

	// Check upstream publication coverage before inserting into mo_ccpr_log
	if err = checkUpstreamPublicationCoverage(ctx, account, user, password, host, port, string(cs.PubName), syncLevel, dbName, tableName); err != nil {
		return err
	}

	// Query upstream DDL and create local DB/Table using internal commands
	// Returns: tableIDs map[dbName.tableName] -> tableID, indexTableMappings map[upstreamIndexTableName] -> downstreamIndexTableName
	tableIDs, indexTableMappings, err := queryUpstreamAndCreateLocalDBTables(ctx, ses, bh, account, user, password, host, port, syncLevel, dbName, tableName, accountId, string(cs.PubName), cs.SubscriptionAccountName)
	if err != nil {
		return err
	}

	// Build context JSON with tableIDs and indexTableMappings
	contextJSON, err := buildSubscriptionContextJSON(tableIDs, indexTableMappings)
	if err != nil {
		return err
	}

	// Check for duplicate CCPR task based on sync level
	// - account level: check if same account_id exists
	// - database level: check if same account_id + db_name exists
	// - table level: check if same account_id + db_name + table_name exists
	var duplicateCheckSQL string
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	switch syncLevel {
	case "account":
		duplicateCheckSQL = fmt.Sprintf(
			"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE account_id = %d AND drop_at IS NULL",
			accountId,
		)
	case "database":
		escapedDbName := strings.ReplaceAll(dbName, "'", "''")
		// Check if account level subscription exists OR same db_name subscription exists
		duplicateCheckSQL = fmt.Sprintf(
			"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE account_id = %d AND (db_name = '' OR db_name = '%s') AND drop_at IS NULL",
			accountId, escapedDbName,
		)
	case "table":
		escapedDbName := strings.ReplaceAll(dbName, "'", "''")
		escapedTableName := strings.ReplaceAll(tableName, "'", "''")
		// Check if account level subscription exists OR same db level subscription exists OR same table subscription exists
		duplicateCheckSQL = fmt.Sprintf(
			"SELECT COUNT(1) FROM mo_catalog.mo_ccpr_log WHERE account_id = %d AND (db_name = '' OR (db_name = '%s' AND table_name = '') OR (db_name = '%s' AND table_name = '%s')) AND drop_at IS NULL",
			accountId, escapedDbName, escapedDbName, escapedTableName,
		)
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, duplicateCheckSQL); err != nil {
		return err
	}
	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}
	if len(erArray) > 0 && erArray[0].GetRowCount() > 0 {
		count, err := erArray[0].GetInt64(ctx, 0, 0)
		if err != nil {
			return err
		}
		if count > 0 {
			switch syncLevel {
			case "account":
				return moerr.NewInternalErrorf(ctx, "a subscription with account level for account_id %d already exists", accountId)
			case "database":
				return moerr.NewInternalErrorf(ctx, "a subscription with database level for account_id %d and database '%s' already exists", accountId, dbName)
			case "table":
				return moerr.NewInternalErrorf(ctx, "a subscription with table level for account_id %d and table '%s.%s' already exists", accountId, dbName, tableName)
			}
		}
	}

	// iteration_state: 2 = complete (based on design.md: 0='pending', 1='running', 2='complete', 3='error', 4='cancel')
	iterationState := int8(2) // complete
	// state: 0 = running (subscription state: 0=running, 1=error, 2=pause, 3=dropped)
	subscriptionState := int8(0) // running

	// Generate task_id first for ccpr_db and ccpr_table records
	taskID := uuid.New().String()

	sql := fmt.Sprintf(
		`INSERT INTO mo_catalog.mo_ccpr_log (
			task_id,
			subscription_name,
			subscription_account_name,
			sync_level,
			account_id,
			db_name,
			table_name,
			upstream_conn,
			sync_config,
			state,
			iteration_state,
			iteration_lsn,
			context
		) VALUES (
			'%s',
			'%s',
			'%s',
			'%s',
			%d,
			'%s',
			'%s',
			'%s',
			'%s',
			%d,
			%d,
			0,
			'%s'
		)`,
		sanitizeSQLInput(taskID),
		sanitizeSQLInput(string(cs.PubName)),
		sanitizeSQLInput(cs.SubscriptionAccountName),
		sanitizeSQLInput(syncLevel),
		accountId,
		sanitizeSQLInput(dbName),
		sanitizeSQLInput(tableName),
		sanitizeSQLInput(encryptedUri),
		sanitizeSQLInput(string(syncConfigJSON)),
		subscriptionState,
		iterationState,
		sanitizeSQLInput(contextJSON),
	)

	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	if err = bh.Exec(ctx, sql); err != nil {
		return err
	}

	// Insert records into mo_ccpr_dbs and mo_ccpr_tables
	if err = insertCCPRDbAndTableRecords(ctx, bh, tableIDs, taskID, accountId); err != nil {
		return err
	}

	return nil
}

// TableIDInfo contains table ID and database ID information
type TableIDInfo struct {
	TableID   uint64
	DbID      uint64
	DbName    string
	TableName string
}

// queryUpstreamAndCreateLocalDBTables queries upstream for DDL using internal commands and creates local DB/Tables
// Uses GetDatabasesSQL and GetDdlSQL internal commands with level, dbName, tableName parameters
// Returns: tableIDs map[dbName.tableName] -> TableIDInfo, indexTableMappings map[upstreamIndexTableName] -> downstreamIndexTableName
func queryUpstreamAndCreateLocalDBTables(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	account, user, password, host string,
	port int,
	syncLevel string,
	dbName string,
	tableName string,
	accountId uint32,
	pubName string,
	subscriptionAccountName string,
) (map[string]TableIDInfo, map[string]string, error) {
	tableIDs := make(map[string]TableIDInfo)
	indexTableMappings := make(map[string]string)

	// Create upstream executor to connect to upstream cluster
	upstreamExecutor, err := newUpstreamExecutorFunc(account, user, password, host, port, 3, 30*time.Second, "30s", publication.NewUpstreamConnectionClassifier())
	if err != nil {
		return nil, nil, moerr.NewInternalErrorf(ctx, "failed to connect to upstream cluster: %v", err)
	}
	defer upstreamExecutor.Close()

	// Set context for downstream operations
	downstreamCtx := defines.AttachAccountId(ctx, accountId)

	// Use "-" as snapshot name placeholder - frontend will use current timestamp if snapshot is "-"
	snapshotName := "-"

	// Step 1: Get databases from upstream using internal command
	getDatabasesSQL := publication.PublicationSQLBuilder.GetDatabasesSQL(snapshotName, subscriptionAccountName, pubName, syncLevel, dbName, tableName)
	dbResult, cancelDb, err := upstreamExecutor.ExecSQL(ctx, nil, publication.InvalidAccountID, getDatabasesSQL, false, true, time.Minute)
	if err != nil {
		return nil, nil, moerr.NewInternalErrorf(ctx, "failed to get databases from upstream: %v", err)
	}
	defer cancelDb()
	defer dbResult.Close()

	// Collect database names and check/create locally
	createdDbs := make(map[string]uint64) // dbName -> dbID
	for dbResult.Next() {
		var upstreamDbName string
		if err := dbResult.Scan(&upstreamDbName); err != nil {
			return nil, nil, moerr.NewInternalErrorf(ctx, "failed to scan database result: %v", err)
		}

		// Skip system databases
		if slices.Contains(catalog.SystemDatabases, strings.ToLower(upstreamDbName)) {
			continue
		}

		// Check if database exists locally
		dbExists, err := checkDatabaseExists(downstreamCtx, bh, upstreamDbName)
		if err != nil {
			return nil, nil, err
		}

		if dbExists && (syncLevel == "account" || syncLevel == "database") {
			return nil, nil, moerr.NewInternalErrorf(ctx, "db '%s' already exists locally", upstreamDbName)
		}

		// Get CREATE DATABASE DDL from upstream and create locally
		createDbSQL := fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", upstreamDbName)
		if err = bh.Exec(downstreamCtx, createDbSQL); err != nil {
			return nil, nil, moerr.NewInternalErrorf(ctx, "failed to create database '%s': %v", upstreamDbName, err)
		}

		// Get database ID
		dbID, err := getDatabaseID(downstreamCtx, bh, upstreamDbName)
		if err != nil {
			return nil, nil, err
		}
		createdDbs[upstreamDbName] = dbID
	}

	// Step 2: Get DDL from upstream using internal command
	// GetDdlSQL returns: dbname, tablename, tableid, tablesql
	getDdlSQL := publication.PublicationSQLBuilder.GetDdlSQL(snapshotName, subscriptionAccountName, pubName, syncLevel, dbName, tableName)
	ddlResult, cancelDdl, err := upstreamExecutor.ExecSQL(ctx, nil, publication.InvalidAccountID, getDdlSQL, false, true, time.Minute)
	if err != nil {
		return nil, nil, moerr.NewInternalErrorf(ctx, "failed to get DDL from upstream: %v", err)
	}
	defer cancelDdl()
	defer ddlResult.Close()

	// Iterate through DDL results and create tables locally
	for ddlResult.Next() {
		var upstreamDbName, upstreamTableName, tableSQL string
		var upstreamTableID int64
		if err := ddlResult.Scan(&upstreamDbName, &upstreamTableName, &upstreamTableID, &tableSQL); err != nil {
			return nil, nil, moerr.NewInternalErrorf(ctx, "failed to scan DDL result: %v", err)
		}

		// Skip system databases
		if slices.Contains(catalog.SystemDatabases, strings.ToLower(upstreamDbName)) {
			continue
		}

		// Skip if table SQL is empty (might be system table or filtered out)
		if tableSQL == "" {
			continue
		}

		// Check if table exists locally
		tableExists, err := checkTableExists(downstreamCtx, bh, upstreamDbName, upstreamTableName)
		if err != nil {
			return nil, nil, err
		}

		if tableExists {
			return nil, nil, moerr.NewInternalErrorf(ctx, "table '%s.%s' already exists locally", upstreamDbName, upstreamTableName)
		}

		// Create table locally (need to switch to the database first)
		useDbSQL := fmt.Sprintf("USE `%s`", upstreamDbName)
		if err = bh.Exec(downstreamCtx, useDbSQL); err != nil {
			return nil, nil, moerr.NewInternalErrorf(ctx, "failed to use database '%s': %v", upstreamDbName, err)
		}

		if err = bh.Exec(downstreamCtx, tableSQL); err != nil {
			return nil, nil, moerr.NewInternalErrorf(ctx, "failed to create table '%s.%s': %v", upstreamDbName, upstreamTableName, err)
		}

		// Get local table ID
		localTableID, err := getTableID(downstreamCtx, bh, upstreamDbName, upstreamTableName)
		if err != nil {
			return nil, nil, err
		}

		// Get database ID (should already be in createdDbs)
		dbID, ok := createdDbs[upstreamDbName]
		if !ok {
			dbID, err = getDatabaseID(downstreamCtx, bh, upstreamDbName)
			if err != nil {
				return nil, nil, err
			}
		}

		key := fmt.Sprintf("%s.%s", upstreamDbName, upstreamTableName)
		tableIDs[key] = TableIDInfo{TableID: localTableID, DbID: dbID, DbName: upstreamDbName, TableName: upstreamTableName}

		// Get index table mappings (upstream index table name -> downstream index table name)
		upstreamIndexTables, err := getUpstreamIndexTables(ctx, upstreamExecutor, uint64(upstreamTableID), subscriptionAccountName, pubName, snapshotName)
		if err != nil {
			return nil, nil, err
		}

		downstreamIndexTables, err := getDownstreamIndexTables(downstreamCtx, bh, upstreamDbName, upstreamTableName)
		if err != nil {
			return nil, nil, err
		}

		// Match index tables by index name
		for upstreamIndexTable, upstreamIndexName := range upstreamIndexTables {
			for downstreamIndexTable, downstreamIndexName := range downstreamIndexTables {
				if upstreamIndexName == downstreamIndexName {
					indexTableMappings[upstreamIndexTable] = downstreamIndexTable
				}
			}
		}
	}

	return tableIDs, indexTableMappings, nil
}

// checkTableExists checks if a table exists locally
func checkTableExists(ctx context.Context, bh BackgroundExec, dbName, tableName string) (bool, error) {
	sql := fmt.Sprintf(
		"SELECT 1 FROM mo_catalog.mo_tables WHERE reldatabase = '%s' AND relname = '%s' LIMIT 1",
		strings.ReplaceAll(dbName, "'", "''"),
		strings.ReplaceAll(tableName, "'", "''"),
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return false, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}
	return len(erArray) > 0 && erArray[0].GetRowCount() > 0, nil
}

// getDatabaseID gets the database ID
func getDatabaseID(ctx context.Context, bh BackgroundExec, dbName string) (uint64, error) {
	sql := fmt.Sprintf("SELECT dat_id FROM mo_catalog.mo_database WHERE datname = '%s'", strings.ReplaceAll(dbName, "'", "''"))
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return 0, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	if len(erArray) == 0 || erArray[0].GetRowCount() == 0 {
		return 0, moerr.NewInternalErrorf(ctx, "database '%s' not found", dbName)
	}
	return erArray[0].GetUint64(ctx, 0, 0)
}

// getTableID gets the table ID
func getTableID(ctx context.Context, bh BackgroundExec, dbName, tableName string) (uint64, error) {
	sql := fmt.Sprintf(
		"SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase = '%s' AND relname = '%s'",
		strings.ReplaceAll(dbName, "'", "''"),
		strings.ReplaceAll(tableName, "'", "''"),
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return 0, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return 0, err
	}
	if len(erArray) == 0 || erArray[0].GetRowCount() == 0 {
		return 0, moerr.NewInternalErrorf(ctx, "table '%s.%s' not found", dbName, tableName)
	}
	return erArray[0].GetUint64(ctx, 0, 0)
}

// getUpstreamIndexTables gets index tables from upstream for a given table using internal command
// Uses __++__internal_get_mo_indexes <tableId> <subscriptionAccountName> <publicationName> <snapshotName>
// Returns map[indexTableName] -> indexName
func getUpstreamIndexTables(ctx context.Context, executor publication.SQLExecutor, tableID uint64, subscriptionAccountName, pubName, snapshotName string) (map[string]string, error) {
	indexTables := make(map[string]string)

	// Query mo_indexes using internal command
	sql := publication.PublicationSQLBuilder.QueryMoIndexesSQL(tableID, subscriptionAccountName, pubName, snapshotName)
	result, cancel, err := executor.ExecSQL(ctx, nil, publication.InvalidAccountID, sql, false, false, 0)
	if err != nil {
		return nil, moerr.NewInternalErrorf(ctx, "failed to query upstream index tables: %v", err)
	}
	if cancel != nil {
		defer cancel()
	}
	defer result.Close()

	// QueryMoIndexesSQL returns: table_id, name, algo_table_type, index_table_name
	for result.Next() {
		var resTableID int64
		var indexName, algoTableType, indexTableName string
		if err := result.Scan(&resTableID, &indexName, &algoTableType, &indexTableName); err != nil {
			return nil, moerr.NewInternalErrorf(ctx, "failed to scan upstream index table result: %v", err)
		}
		if indexTableName != "" {
			indexTables[indexTableName] = indexName
		}
	}

	return indexTables, nil
}

// getDownstreamIndexTables gets index tables from downstream for a given table
// Returns map[indexTableName] -> indexName
func getDownstreamIndexTables(ctx context.Context, bh BackgroundExec, dbName, tableName string) (map[string]string, error) {
	indexTables := make(map[string]string)

	// First get table_id from mo_tables
	tableIdSql := fmt.Sprintf(
		"SELECT rel_id FROM mo_catalog.mo_tables WHERE reldatabase = '%s' AND relname = '%s'",
		strings.ReplaceAll(dbName, "'", "''"),
		strings.ReplaceAll(tableName, "'", "''"),
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, tableIdSql); err != nil {
		return nil, err
	}
	tableIdResult, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if len(tableIdResult) == 0 || tableIdResult[0].GetRowCount() == 0 {
		// Table not found, return empty map
		return indexTables, nil
	}

	tableId, err := tableIdResult[0].GetInt64(ctx, 0, 0)
	if err != nil {
		return nil, err
	}

	// Query mo_indexes using table_id
	sql := fmt.Sprintf(
		"SELECT index_table_name, name FROM mo_catalog.mo_indexes WHERE table_id = %d AND index_table_name != ''",
		tableId,
	)
	bh.ClearExecResultSet()
	if err := bh.Exec(ctx, sql); err != nil {
		return nil, err
	}
	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	if len(erArray) > 0 {
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			indexTableName, err := erArray[0].GetString(ctx, i, 0)
			if err != nil {
				return nil, err
			}
			indexName, err := erArray[0].GetString(ctx, i, 1)
			if err != nil {
				return nil, err
			}
			indexTables[indexTableName] = indexName
		}
	}

	return indexTables, nil
}

// buildSubscriptionContextJSON builds the context JSON for mo_ccpr_log
func buildSubscriptionContextJSON(tableIDs map[string]TableIDInfo, indexTableMappings map[string]string) (string, error) {
	// Convert tableIDs map to string keys for JSON serialization
	tableIDsForJSON := make(map[string]uint64)
	for key, info := range tableIDs {
		tableIDsForJSON[key] = info.TableID
	}

	contextData := map[string]interface{}{
		"table_ids":            tableIDsForJSON,
		"index_table_mappings": indexTableMappings,
		"aobject_map":          map[string]interface{}{}, // Empty initially
	}

	contextBytes, err := json.Marshal(contextData)
	if err != nil {
		return "", err
	}

	return string(contextBytes), nil
}

// insertCCPRDbAndTableRecords inserts records into mo_ccpr_dbs and mo_ccpr_tables
func insertCCPRDbAndTableRecords(ctx context.Context, bh BackgroundExec, tableIDs map[string]TableIDInfo, taskID string, accountId uint32) error {
	// Track which database IDs we've already inserted
	insertedDbIDs := make(map[uint64]bool)

	for _, info := range tableIDs {
		// Insert into mo_ccpr_dbs if not already inserted
		if !insertedDbIDs[info.DbID] {
			sql := fmt.Sprintf(
				"INSERT INTO %s.%s (dbid, taskid, dbname, account_id) VALUES (%d, '%s', '%s', %d)",
				catalog.MO_CATALOG,
				catalog.MO_CCPR_DBS,
				info.DbID,
				sanitizeSQLInput(taskID),
				sanitizeSQLInput(info.DbName),
				accountId,
			)
			if err := bh.Exec(ctx, sql); err != nil {
				return moerr.NewInternalErrorf(ctx, "failed to insert ccpr db record: %v", err)
			}
			insertedDbIDs[info.DbID] = true
		}

		// Insert into mo_ccpr_tables
		sql := fmt.Sprintf(
			"INSERT INTO %s.%s (tableid, taskid, dbname, tablename, account_id) VALUES (%d, '%s', '%s', '%s', %d)",
			catalog.MO_CATALOG,
			catalog.MO_CCPR_TABLES,
			info.TableID,
			sanitizeSQLInput(taskID),
			sanitizeSQLInput(info.DbName),
			sanitizeSQLInput(info.TableName),
			accountId,
		)
		if err := bh.Exec(ctx, sql); err != nil {
			return moerr.NewInternalErrorf(ctx, "failed to insert ccpr table record: %v", err)
		}
	}

	return nil
}
