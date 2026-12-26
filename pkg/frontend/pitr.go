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
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

var (
	insertIntoMoPitr = `insert into mo_catalog.mo_pitr(
		pitr_id,
		pitr_name,
		create_account,
		create_time,
		modified_time,
		level,
		account_id,
		account_name,
		database_name,
		table_name,
		obj_id,
		pitr_length,
		pitr_unit,
        pitr_status_changed_time) values ('%s', '%s', %d, %d, %d, '%s', %d, '%s', '%s', '%s', %d, %d, '%s', %d);`

	checkPitrFormat = `select pitr_id from mo_catalog.mo_pitr where pitr_name = "%s" and create_account = %d order by pitr_id;`

	dropPitrFormat = `delete from mo_catalog.mo_pitr where pitr_name = '%s' and create_account = %d order by pitr_id;`

	alterPitrFormat = `update mo_catalog.mo_pitr set modified_time = %d, pitr_length = %d, pitr_unit = '%s' where pitr_name = '%s' and create_account = %d;`

	getPitrFormat = `select * from mo_catalog.mo_pitr`

	checkDupPitrFormat = `select pitr_id from mo_catalog.mo_pitr where create_account = %d and obj_id = %d;`

	getSqlForCheckDatabaseFmt = `select dat_id from mo_catalog.mo_database {MO_TS = %d} where datname = '%s';`

	getSqlForCheckTableFmt = `select rel_id from mo_catalog.mo_tables {MO_TS = %d} where reldatabase = '%s' and relname = '%s';`

	getSqlForCheckAccountFmt = `select account_id from mo_catalog.mo_account {MO_TS = %d} where account_name = '%s';`

	// The layout must stay in sync with extractPubInfosFromExecResult: the
	// parser reads account_id and account_name first. A projection starting
	// at pub_name fed the pub name into ParseInt and aborted database
	// restores for published databases (#30607).
	getPubInfoWithPitrFormat = `select account_id, account_name, pub_name, database_name, database_id, table_list, account_list, created_time, update_time, owner, creator, comment from mo_catalog.mo_pubs {MO_TS = %d} where account_id = %d and database_name = '%s';`

	// update mo_pitr object id
	updateMoPitrAccountObjectIdFmt = `update mo_catalog.mo_pitr set pitr_status = 0, pitr_status_changed_time = %d where account_name = '%s' and pitr_status = 1 and obj_id = %d;`
)

type pitrRecord struct {
	pitrId        string
	pitrName      string
	createAccount uint64
	createTime    int64
	modifiedTime  int64
	level         string
	accountId     uint64
	accountName   string
	databaseName  string
	tableName     string
	objId         uint64
	pitrValue     uint64
	pitrUnit      string
	pitrStatus    uint8
	hasStatus     bool
}

const (
	SYSMOCATALOGPITR = "sys_mo_catalog_pitr"
)

func getSqlForCreatePitr(
	ctx context.Context,
	pitrId, pitrName string,
	createAcc uint64,
	createTime int64,
	level string,
	accountId uint64,
	accountName, databaseName, tableName string,
	objectId uint64,
	pitrLength uint8,
	pitrValue string,

) (string, error) {

	err := inputNameIsInvalid(ctx, pitrName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		insertIntoMoPitr,
		pitrId, pitrName, createAcc,
		createTime, createTime,
		level, accountId, accountName,
		databaseName, sqlquote.EscapeString(tableName), objectId,
		pitrLength, pitrValue, createTime,
	), nil
}

func getSqlForCheckPitr(ctx context.Context, pitr string, accountId uint64) (string, error) {
	err := inputNameIsInvalid(ctx, pitr)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(checkPitrFormat, pitr, accountId), nil
}

func getSqlForDropPitr(pitrName string, accountId uint64) string {
	return fmt.Sprintf(dropPitrFormat, pitrName, accountId)
}

func getSqlForAlterPitr(modifiedTime int64, pitrLength uint8, pitrUnit string, pitrName string, accountId uint64) string {
	return fmt.Sprintf(alterPitrFormat, modifiedTime, pitrLength, pitrUnit, pitrName, accountId)
}

func getSqlForCheckDatabaseWithPitr(ctx context.Context, ts int64, dbName string) (string, error) {
	err := inputNameIsInvalid(ctx, dbName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getSqlForCheckDatabaseFmt, ts, dbName), nil
}

func getSqlForCheckTableWithPitr(ctx context.Context, ts int64, dbName, tblName string) (string, error) {
	if err := inputNameIsInvalid(ctx, dbName); err != nil {
		return "", err
	}
	// The resolved table name is a catalog value and can contain identifier quotes.
	return fmt.Sprintf(getSqlForCheckTableFmt, ts, dbName, sqlquote.EscapeString(tblName)), nil
}

func getSqlForCheckAccountWithPitr(ctx context.Context, ts int64, accountName string) (string, error) {
	err := inputNameIsInvalid(ctx, accountName)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(getSqlForCheckAccountFmt, ts, accountName), nil
}

func getSqlForCheckDupPitrFormat(accountId, objId uint64) string {
	return fmt.Sprintf(checkDupPitrFormat, accountId, objId)
}

func getPubInfoWithPitr(ts int64, accountId uint32, dbName string) string {
	return fmt.Sprintf(getPubInfoWithPitrFormat, ts, accountId, sqlquote.EscapeString(dbName))
}

func getSqlForUpdateMoPitrAccountObjectId(accountName string, objId uint64, ts int64) string {
	return fmt.Sprintf(updateMoPitrAccountObjectIdFmt, ts, sqlquote.EscapeString(accountName), objId)
}

func checkPitrDup(ctx context.Context, bh BackgroundExec, createAccount string, createAccountId uint64, stmt *tree.CreatePitr) (bool, error) {
	sql := getSqlForCheckPitrDup(createAccount, createAccountId, stmt)

	var newCtx = ctx
	if createAccountId != sysAccountID {
		newCtx = defines.AttachAccountId(newCtx, sysAccountID)
	}

	bh.ClearExecResultSet()
	err := bh.Exec(newCtx, sql)
	if err != nil {
		return false, err
	}

	erArray, err := getResultSet(newCtx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

// @param pitrLevel
// if level is cluster, check whether has a pitr which level is cluster
// if level is account, check whether has a pitr which account_name is the same
// if level is database, check whether has a pitr which account_name and db_name is the same
// if level is table, check whether has a pitr which account_name db_name and tbl_name is the same
// @return sql
func getSqlForCheckPitrDup(createAccount string, createAccountId uint64, stmt *tree.CreatePitr) string {
	sql := "select pitr_id from mo_catalog.mo_pitr where create_account = %d"
	switch stmt.Level {
	case tree.PITRLEVELCLUSTER:
		return getSqlForCheckDupPitrFormat(createAccountId, math.MaxUint64)
	case tree.PITRLEVELACCOUNT:
		if len(stmt.AccountName) > 0 {
			return fmt.Sprintf(sql, createAccountId) + fmt.Sprintf(" and account_name = '%s' and level = 'account' and pitr_status = 1;", sqlquote.EscapeString(string(stmt.AccountName)))
		} else {
			return fmt.Sprintf(sql, createAccountId) + fmt.Sprintf(" and account_name = '%s' and level = 'account' and pitr_status = 1;", sqlquote.EscapeString(createAccount))
		}
	case tree.PITRLEVELDATABASE:
		return fmt.Sprintf(sql, createAccountId) + fmt.Sprintf(" and database_name = '%s' and level = 'database' and pitr_status = 1;", sqlquote.EscapeString(string(stmt.DatabaseName)))
	case tree.PITRLEVELTABLE:
		return fmt.Sprintf(sql, createAccountId) + fmt.Sprintf(" and database_name = '%s' and table_name = '%s' and level = 'table' and pitr_status = 1;", sqlquote.EscapeString(string(stmt.DatabaseName)), sqlquote.EscapeString(string(stmt.TableName)))
	}
	return sql
}

func checkPitrExistOrNot(ctx context.Context, bh BackgroundExec, pitrName string, accountId uint64) (bool, error) {
	var (
		sql     string
		erArray []ExecResult
		err     error
	)
	sql, err = getSqlForCheckPitr(ctx, pitrName, accountId)
	if err != nil {
		return false, err
	}
	var newCtx = ctx
	if accountId != sysAccountID {
		newCtx = defines.AttachAccountId(newCtx, sysAccountID)
	}

	bh.ClearExecResultSet()
	err = bh.Exec(newCtx, sql)
	if err != nil {
		return false, err
	}

	erArray, err = getResultSet(newCtx, bh)
	if err != nil {
		return false, err
	}

	if execResultArrayHasData(erArray) {
		return true, nil
	}
	return false, nil
}

func doCreatePitr(ctx context.Context, ses *Session, stmt *tree.CreatePitr) (err error) {
	var (
		pitrLevel      tree.PitrLevel
		pitrForAccount string
		pitrName       string
		pitrExist      bool
		accountName    string
		databaseName   string
		tableName      string
		sql            string
		isDup          bool
		erArray        []ExecResult
		newUUid        uuid.UUID
	)

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()

	// check create pitr priv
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

	// 2.only sys can create cluster level pitr
	tenantInfo := ses.GetTenantInfo()
	currentAccount := tenantInfo.GetTenant()
	pitrLevel = stmt.Level
	if pitrLevel == tree.PITRLEVELDATABASE || pitrLevel == tree.PITRLEVELTABLE {
		databaseName = string(stmt.DatabaseName)
		// The exclusive target name also serializes the per-object duplicate
		// check, whose mo_pitr key is the caller-chosen PITR name.
		err = admitLocalLifecycleRC(ctx, ses, bh, tenantInfo.GetTenantID(),
			databaseName, "", lock.LockMode_Exclusive, "", "")
	} else {
		// Account and cluster PITR still span more than one database.
		err = lockDataBranchLineageOwnerLifecycle(ctx, bh)
	}
	if err != nil {
		return err
	}
	if pitrLevel == tree.PITRLEVELCLUSTER && currentAccount != sysAccountName {
		return moerr.NewInternalError(ctx, "only sys tenant can create cluster level pitr")
	}

	// 3.only sys can create tenant level pitr for other tenant
	if pitrLevel == tree.PITRLEVELACCOUNT {
		if len(stmt.AccountName) > 0 && currentAccount != sysAccountName {
			return moerr.NewInternalError(ctx, "only sys tenant can create tenant level pitr for other tenant")
		}
	}

	// 4.check pitr value [0, 100]
	pitrVal := stmt.PitrValue
	if pitrVal <= 0 || pitrVal > 100 {
		return moerr.NewInternalErrorf(ctx, "invalid pitr value %d", pitrVal)
	}

	// 5.check pitr unit
	pitrUnit := strings.ToLower(stmt.PitrUnit)
	if pitrUnit != "h" && pitrUnit != "d" && pitrUnit != "mo" && pitrUnit != "y" {
		return moerr.NewInternalErrorf(ctx, "invalid pitr unit %s", pitrUnit)
	}

	// 6.check pitr exists or not
	pitrName = string(stmt.Name)
	if pitrName == SYSMOCATALOGPITR {
		return moerr.NewInternalError(ctx, "pitr name is reserved")
	}

	pitrExist, err = checkPitrExistOrNot(ctx, bh, pitrName, uint64(tenantInfo.GetTenantID()))
	if err != nil {
		return err
	}
	if pitrExist {
		if !stmt.IfNotExists {
			return moerr.NewInternalErrorf(ctx, "pitr %s already exists", pitrName)
		} else {
			return nil
		}
	}

	// insert record to the system table
	// 1. get pitr id
	newUUid, err = uuid.NewV7()
	if err != nil {
		return err
	}

	// 2. get create account
	createAcc := tenantInfo.GetTenantID()

	switch pitrLevel {
	case tree.PITRLEVELCLUSTER:
		isDup, err = checkPitrDup(ctx, bh, currentAccount, uint64(createAcc), stmt)
		if err != nil {
			return err
		}
		if isDup {
			return moerr.NewInternalError(ctx, "cluster level pitr already exists")
		}
		sql, err = getSqlForCreatePitr(
			ctx,
			newUUid.String(),
			pitrName,
			uint64(createAcc),
			time.Now().UTC().UnixNano(),
			pitrLevel.String(),
			0,
			accountName,
			databaseName,
			tableName,
			math.MaxUint64,
			uint8(pitrVal),
			pitrUnit)
		if err != nil {
			return err
		}
	case tree.PITRLEVELACCOUNT:
		// sys create pitr for other account
		if len(stmt.AccountName) > 0 {
			pitrForAccount = string(stmt.AccountName)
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

			accountId, rntErr := getAccountIdFunc(pitrForAccount)
			if rntErr != nil {
				return rntErr
			}

			isDup, err = checkPitrDup(ctx, bh, currentAccount, uint64(createAcc), stmt)
			if err != nil {
				return err
			}
			if isDup {
				return moerr.NewInternalError(ctx, fmt.Sprintf("account `%s` already has a pitr", pitrForAccount))
			}

			sql, err = getSqlForCreatePitr(
				ctx,
				newUUid.String(),
				pitrName,
				uint64(createAcc),
				time.Now().UTC().UnixNano(),
				pitrLevel.String(),
				accountId,
				pitrForAccount,
				databaseName,
				tableName,
				accountId,
				uint8(pitrVal),
				pitrUnit)
			if err != nil {
				return err
			}
		} else {
			// create pitr for current account
			isDup, err = checkPitrDup(ctx, bh, currentAccount, uint64(createAcc), stmt)
			if err != nil {
				return err
			}
			if isDup {
				return moerr.NewInternalError(ctx, fmt.Sprintf("account `%s` already has a pitr", currentAccount))
			}
			sql, err = getSqlForCreatePitr(
				ctx,
				newUUid.String(),
				pitrName,
				uint64(createAcc),
				time.Now().UTC().UnixNano(),
				pitrLevel.String(),
				uint64(createAcc),
				currentAccount,
				databaseName,
				tableName,
				uint64(createAcc),
				uint8(pitrVal),
				pitrUnit)
			if err != nil {
				return err
			}
		}

	case tree.PITRLEVELDATABASE:
		// create database level pitr for current account
		databaseName = string(stmt.DatabaseName)
		var dbId uint64
		if len(databaseName) > 0 && needSkipDb(databaseName) {
			return moerr.NewInternalError(ctx, fmt.Sprintf("can not create pitr for current database %s", databaseName))
		}
		getDatabaseIdFunc := func(dbName string) (dbId uint64, rtnErr error) {
			var erArray []ExecResult
			sql, rtnErr = getSqlForCheckDatabaseByAccount(ctx, dbName)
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

			var (
				rowCount uint64
				dbResult ExecResult
			)
			for _, er := range erArray {
				rowCount += er.GetRowCount()
				if er.GetRowCount() > 0 {
					dbResult = er
				}
			}
			if rowCount == 0 {
				return 0, moerr.NewInternalErrorf(ctx, "database %s does not exist", dbName)
			}
			if rowCount != 1 {
				return 0, moerr.NewInternalErrorf(ctx, "find %v database records by name(%v), expect only 1", rowCount, dbName)
			}
			dbId, rtnErr = dbResult.GetUint64(ctx, 0, 0)
			return dbId, rtnErr
		}
		dbId, err = getDatabaseIdFunc(databaseName)
		if err != nil {
			return err
		}

		isDup, err = checkPitrDup(ctx, bh, currentAccount, uint64(createAcc), stmt)
		if err != nil {
			return err
		}
		if isDup {
			return moerr.NewInternalError(ctx, fmt.Sprintf("database `%s` already has a pitr", databaseName))
		}

		sql, err = getSqlForCreatePitr(
			ctx,
			newUUid.String(),
			pitrName,
			uint64(createAcc),
			time.Now().UTC().UnixNano(),
			pitrLevel.String(),
			uint64(createAcc),
			currentAccount,
			databaseName,
			tableName,
			dbId,
			uint8(pitrVal),
			pitrUnit)

		if err != nil {
			return err
		}

	case tree.PITRLEVELTABLE:
		// create table level pitr for current account
		var tblId uint64
		databaseName = string(stmt.DatabaseName)
		tableName = string(stmt.TableName)
		if len(databaseName) > 0 && needSkipDb(databaseName) {
			return moerr.NewInternalError(ctx, fmt.Sprintf("can not create pitr for current table %s.%s", databaseName, tableName))
		}
		getTableIdFunc := func(dbName, tblName string) (tblId uint64, rtnErr error) {
			var erArray []ExecResult
			// PITR, like INTERNAL CREATE, protects the physical generation.
			sql = fmt.Sprintf("select rel_id from mo_catalog.mo_tables where relname = %s and reldatabase = %s and account_id = %d;",
				escapeSQLString(tblName), escapeSQLString(dbName), createAcc)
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
		tblId, err = getTableIdFunc(databaseName, tableName)
		if err != nil {
			return err
		}

		isDup, err = checkPitrDup(ctx, bh, currentAccount, uint64(createAcc), stmt)
		if err != nil {
			return err
		}
		if isDup {
			return moerr.NewInternalError(ctx, fmt.Sprintf("database `%s` table `%s` already has a pitr", databaseName, tableName))
		}

		sql, err = getSqlForCreatePitr(
			ctx,
			newUUid.String(),
			pitrName,
			uint64(createAcc),
			time.Now().UTC().UnixNano(),
			pitrLevel.String(),
			uint64(createAcc),
			currentAccount,
			databaseName,
			tableName,
			tblId,
			uint8(pitrVal),
			pitrUnit)

		if err != nil {
			return err
		}
	}

	// execute sql
	// chenge to sys tenant
	if currentAccount != sysAccountName {
		ctx = defines.AttachAccountId(ctx, sysAccountID)
		defer func() {
			ctx = defines.AttachAccountId(ctx, tenantInfo.GetTenantID())
		}()
	}
	getLogger(ses.GetService()).Info("create pitr", zap.String("sql", sql))
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}

	// handle sys_mo_catalog_pitr
	sql = fmt.Sprintf(getPitrFormat+" where pitr_name = '%s';", SYSMOCATALOGPITR)
	getLogger(ses.GetService()).Info("get system account mo_catalog pitr", zap.String("sql", sql))
	bh.ClearExecResultSet()
	err = bh.Exec(ctx, sql)
	if err != nil {
		return err
	}

	erArray, err = getResultSet(ctx, bh)
	if err != nil {
		return err
	}

	if execResultArrayHasData(erArray) {
		var (
			sysPitrValue uint64
			sysPitrUnit  string
		)
		for i := uint64(0); i < erArray[0].GetRowCount(); i++ {
			sysPitrValue, err = erArray[0].GetUint64(ctx, i, 11)
			if err != nil {
				return err
			}
			sysPitrUnit, err = erArray[0].GetString(ctx, i, 12)
			if err != nil {
				return err
			}
		}

		mergedValue, mergedUnit, err := databranchutils.MergePitrRetentionRanges(
			int(sysPitrValue),
			sysPitrUnit,
			int(pitrVal),
			pitrUnit,
		)
		if err != nil {
			return err
		}

		if mergedValue != int(sysPitrValue) || mergedUnit != sysPitrUnit {
			// update sysMoCatalogPitr
			sql = fmt.Sprintf("update mo_catalog.mo_pitr set pitr_length = %d, pitr_unit = '%s' where pitr_name = '%s';", mergedValue, mergedUnit, SYSMOCATALOGPITR)
			getLogger(ses.GetService()).Info("update sys mo_catalog pitr", zap.String("sql", sql))
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
	} else {
		// insert sysMoCatalogPitr
		getDatabaseIdFunc := func(dbName string) (dbId uint64, rtnErr error) {
			var erArray []ExecResult
			sql, rtnErr = getSqlForCheckDatabase(ctx, dbName)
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
					dbId, rtnErr = erArray[0].GetUint64(ctx, i, 0)
					if rtnErr != nil {
						return 0, rtnErr
					}
				}
			} else {
				return 0, moerr.NewInternalErrorf(ctx, "database %s does not exist", dbName)
			}
			return dbId, rtnErr
		}
		var (
			dbId        uint64
			mocatalogId uuid.UUID
		)
		dbId, err = getDatabaseIdFunc(catalog.MO_CATALOG)
		if err != nil {
			return err
		}

		mocatalogId, err = uuid.NewV7()
		if err != nil {
			return err
		}
		sql, err = getSqlForCreatePitr(
			ctx,
			mocatalogId.String(),
			SYSMOCATALOGPITR,
			sysAccountID,
			time.Now().UTC().UnixNano(),
			tree.PITRLEVELDATABASE.String(),
			sysAccountID,
			sysAccountName,
			catalog.MO_CATALOG,
			"",
			dbId,
			uint8(pitrVal),
			pitrUnit)

		if err != nil {
			return err
		}

		getLogger(ses.GetService()).Info("create sys mo_catalog pitr", zap.String("sql", sql))
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
	}

	return err
}

func doDropPitr(ctx context.Context, ses *Session, stmt *tree.DropPitr) (err error) {
	var (
		sql       string
		pitrExist bool
		erArray   []ExecResult
	)

	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()

	// check drop pitr priv
	// only admin can drop pitr for himself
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

	// check pitr exists or not
	tenantInfo := ses.GetTenantInfo()
	pitrExist, err = checkPitrExistOrNot(ctx, bh, string(stmt.Name), uint64(tenantInfo.GetTenantID()))
	if err != nil {
		return err
	}

	if !pitrExist {
		if !stmt.IfExists {
			return moerr.NewInternalErrorf(ctx, "pitr %s does not exist", string(stmt.Name))
		} else {
			// do nothing
			return err
		}
	} else {
		sql = getSqlForDropPitr(
			string(stmt.Name),
			uint64(tenantInfo.GetTenantID()))

		if tenantInfo.GetTenant() != sysAccountName {
			ctx = defines.AttachAccountId(ctx, sysAccountID)
			defer func() {
				ctx = defines.AttachAccountId(ctx, tenantInfo.GetTenantID())
			}()
		}
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}

		// handle sys_mo_catalog_pitr
		sql = fmt.Sprintf(getPitrFormat+" where pitr_name != '%s';", SYSMOCATALOGPITR)
		getLogger(ses.GetService()).Info("get system account mo_catalog pitr", zap.String("sql", sql))
		bh.ClearExecResultSet()
		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
		erArray, err = getResultSet(ctx, bh)
		if err != nil {
			return err
		}
		if !execResultArrayHasData(erArray) {
			// drop sysMoCatalogPitr
			sql = getSqlForDropPitr(SYSMOCATALOGPITR, sysAccountID)
			getLogger(ses.GetService()).Info("drop sys mo_catalog pitr", zap.String("sql", sql))
			err = bh.Exec(ctx, sql)
			if err != nil {
				return err
			}
		}
		if err = compactHistoricalAlterLineageWithBH(ctx, bh, time.Now().UTC()); err != nil {
			return err
		}
	}
	return err
}

func doAlterPitr(ctx context.Context, ses *Session, stmt *tree.AlterPitr) (err error) {
	var (
		sql       string
		pitrExist bool
	)
	bh := ses.GetBackgroundExec(ctx, &BackgroundExecOption{forcePessimisticRC: true})
	defer bh.Close()

	// check alter pitr priv
	// only admin can alter pitr for himself
	err = doCheckRole(ctx, ses)
	if err != nil {
		return err
	}

	// check pitr value
	if stmt.PitrValue <= 0 || stmt.PitrValue > 100 {
		return moerr.NewInternalErrorf(ctx, "invalid pitr value %d", stmt.PitrValue)
	}

	// check pitr unit
	pitrUnit := strings.ToLower(stmt.PitrUnit)
	if pitrUnit != "h" && pitrUnit != "d" && pitrUnit != "mo" && pitrUnit != "y" {
		return moerr.NewInternalErrorf(ctx, "invalid pitr unit %s", pitrUnit)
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

	// check pitr exists or not
	tenantInfo := ses.GetTenantInfo()
	pitrExist, err = checkPitrExistOrNot(ctx, bh, string(stmt.Name), uint64(tenantInfo.GetTenantID()))
	if err != nil {
		return err
	}

	if !pitrExist {
		if !stmt.IfExists {
			return moerr.NewInternalErrorf(ctx, "pitr %s does not exist", string(stmt.Name))
		} else {
			// do nothing
			return err
		}
	} else {
		currentPitr, getErr := getPitrByName(
			ctx,
			bh,
			string(stmt.Name),
			uint64(tenantInfo.GetTenantID()),
		)
		if getErr != nil {
			return getErr
		}
		if currentPitr.hasStatus && currentPitr.pitrStatus != 1 {
			return moerr.NewNotSupportedf(ctx, "cannot alter inactive pitr %s", stmt.Name)
		}
		doesNotExpand, rangeErr := databranchutils.PitrRetentionRangeDoesNotExpand(
			int(currentPitr.pitrValue),
			currentPitr.pitrUnit,
			int(stmt.PitrValue),
			pitrUnit,
		)
		if rangeErr != nil {
			return rangeErr
		}
		if !doesNotExpand {
			return moerr.NewNotSupportedf(
				ctx,
				"cannot expand PITR %s recovery range from %d %s to %d %s; create a new PITR instead",
				string(stmt.Name),
				currentPitr.pitrValue,
				currentPitr.pitrUnit,
				stmt.PitrValue,
				pitrUnit,
			)
		}

		alterTime := time.Now().UTC()
		sql = getSqlForAlterPitr(
			alterTime.UnixNano(),
			uint8(stmt.PitrValue),
			pitrUnit,
			string(stmt.Name),
			uint64(tenantInfo.GetTenantID()))

		if tenantInfo.GetTenant() != sysAccountName {
			ctx = defines.AttachAccountId(ctx, sysAccountID)
			defer func() {
				ctx = defines.AttachAccountId(ctx, tenantInfo.GetTenantID())
			}()
		}

		err = bh.Exec(ctx, sql)
		if err != nil {
			return err
		}
		if err = compactHistoricalAlterLineageWithBH(ctx, bh, alterTime); err != nil {
			return err
		}
	}
	return err
}

func doRestorePitr(ctx context.Context, ses *Session, stmt *tree.RestorePitr) (stats statistic.StatsArray, err error) {
	ctx = trackQueryPublicationRestore(ctx)
	ctx, evoBatch := compile.WithSchemaEvolutionDeferredBatch(ctx)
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

	var (
		restoreLevel             tree.RestoreLevel
		ts                       int64
		verifiedPolicy           string
		pitrExist                bool
		sortedFkTbls             []string
		fkTableMap               map[string]*tableInfo
		accountRecord            *accountRecord
		retiredMongoDBAccountIDs []uint32
	)
	// resolve timestamp
	ts, err = resolvePitrRestoreTimestamp(ctx, stmt.TimeStamp, ses.GetTimeZone())
	if err != nil {
		return stats, err
	}

	// get pitr name
	pitrName := string(stmt.Name)
	accountName := string(stmt.AccountName)
	dbName := string(stmt.DatabaseName)
	tblName := string(stmt.TableName)

	isClusterRestore := false
	isNeedToCleanToDatabase := true

	// restore as a txn
	if err = bh.Exec(ctx, "begin;"); err != nil {
		return stats, err
	}
	defer func() {
		if err == nil {
			err = flushRestoredBranchOrigins(ctx, bh)
		}
		if err == nil {
			err = rebindRestoredPitrs(ctx, ses, bh, ts, verifiedPolicy)
		}
		err = finishTxnAndRetireMongoDBAccounts(ctx, bh, ses.GetService(), retiredMongoDBAccountIDs, err)
	}()
	if err = lockRestoreLineageOwnerLifecycle(ctx, bh, stmt.Level); err != nil {
		return stats, err
	}
	if err = lockViewMetadataLifecycle(ctx, bh); err != nil {
		return stats, err
	}

	// check if the pitr exists
	tenantInfo := ses.GetTenantInfo()
	pitrExist, err = checkPitrExistOrNot(ctx, bh, pitrName, uint64(tenantInfo.GetTenantID()))
	if err != nil {
		return stats, err
	}

	if !pitrExist {
		return stats, moerr.NewInternalErrorf(ctx, "pitr %s does not exist", pitrName)
	}

	// check if the database can be restore
	if len(dbName) != 0 && needSkipDb(dbName) {
		return stats, moerr.NewInternalErrorf(ctx, "database %s can not be restore", dbName)
	}

	// get pitr Record
	var pitr *pitrRecord
	if pitr, err = getPitrByName(ctx, bh, pitrName, uint64(tenantInfo.GetTenantID())); err != nil {
		return stats, err
	}

	// check the restore level and the pitr level
	if err = checkPitrValidOrNot(pitr, stmt, tenantInfo); err != nil {
		return stats, err
	}

	// check the ts is valid or not
	if err = checkPitrInValidDurtion(ts, pitr, ses.GetTimeZone(), time.Now()); err != nil {
		return stats, err
	}
	// At SHOW's first valid instant CREATE may not have committed yet.
	// In that gap require a binding from the UUID's change history.
	if pitr.hasStatus && (pitr.level == "database" || pitr.level == "table") {
		source, id, logical := compile.PitrRestoreSource(pitr.level == "database", ts)
		sysCtx := defines.AttachAccountId(ctx, sysAccountID)
		rows, err := historicalLineageQuery(sysCtx, bh, fmt.Sprintf(
			"select if(h.obj_id is null,ifnull(%s,0),0), ifnull(%s,0) from mo_catalog.mo_pitr p %s"+
				"where p.create_account = %d and p.pitr_id = '%s' and (p.pitr_status = 1 or p.pitr_status_changed_time >= %d) "+
				"and (%s is null or h.obj_id is null or h.obj_id in (%s,%s))",
			id, logical, source, pitr.createAccount, sqlquote.EscapeString(pitr.pitrId), ts, id, id, logical))
		if err != nil {
			return stats, err
		}
		if !execResultArrayHasData(rows) {
			return stats, moerr.NewInternalErrorf(ctx, "pitr %s was not active at the requested timestamp", pitrName)
		}
		sourceID, err := rows[0].GetUint64(sysCtx, 0, 0)
		if err != nil {
			return stats, err
		}
		if sourceID != 0 && sourceID != pitr.objId {
			logicalID, err := rows[0].GetUint64(sysCtx, 0, 1)
			if err != nil {
				return stats, err
			}
			versions := map[uint64]bool{pitr.objId: true}
			if err = collectPitrVersions(sysCtx, ses, bh, ts, backgroundExecTxnOperator(bh).SnapshotTS().PhysicalTime-1, map[string]map[uint64]bool{pitr.pitrId: versions}); err != nil {
				return stats, err
			}
			if !versions[sourceID] && !versions[logicalID] {
				return stats, moerr.NewInternalErrorf(ctx, "pitr %s was not active at the requested timestamp", pitrName)
			}
			verifiedPolicy = pitr.pitrId
		}
	}

	if stmt.Level == tree.RESTORELEVELACCOUNT && len(accountName) > 0 {
		fromAccount := string(stmt.SrcAccountName)
		if len(fromAccount) == 0 {
			fromAccount = pitr.accountName
		}
		accountRecord, err = getAccountRecordByTs(ctx, ses, bh, pitrName, ts, fromAccount)
		if err != nil {
			return stats, err
		}
		if err = preflightRestorePitrEntry(
			ctx, ses.GetService(), bh, pitrName, ts, stmt.Level, "", uint32(accountRecord.accountId),
		); err != nil {
			return stats, err
		}
		targetAccount, targetExists, err := restoreTargetAccountID(ctx, bh, accountName)
		if err != nil {
			return stats, err
		}
		// A name lookup after reuse can resolve the new account even at the
		// requested timestamp. The policy must still describe the source.
		if pitr.level == tree.PITRLEVELACCOUNT.String() && pitr.objId != accountRecord.accountId {
			return stats, moerr.NewInternalErrorf(ctx, "cannot restore account %s: account identity changed", fromAccount)
		}
		if err = checkRestoreAccountIdentity(ctx, fromAccount, accountName, accountRecord.accountId, targetAccount, targetExists); err != nil {
			return stats, err
		}
		if err = checkAccountPublicationRestoreGeneration(ctx, bh, fromAccount, accountName, uint32(accountRecord.accountId), targetAccount, targetExists, ts); err != nil {
			return stats, err
		}
		if err = preflightIcebergAccountRestore(ctx, bh, ts, uint32(accountRecord.accountId), targetAccount, targetExists); err != nil {
			return stats, err
		}
		if targetExists && targetAccount == uint32(accountRecord.accountId) {
			ctx = compile.WithPitrRestore(ctx)
		}
		if ctx, err = withRestoreBranchHistory(ctx, bh, ts); err != nil {
			return stats, err
		}

		restoreOtherAccount := func() (rtnErr error) {
			var (
				toAccountId uint32
			)

			if fromAccount == accountName {
				getLogger(ses.GetService()).Info("restore to the same account", zap.String("fromAccount", accountName), zap.String("toAccount", accountName))
				toAccountId, rtnErr = getAccountId(ctx, bh, accountName)
				if rtnErr != nil {
					if rtnErr = createDroppedAccount(ctx, ses, bh, pitrName, *accountRecord); rtnErr != nil {
						return
					}

					if toAccountId, rtnErr = getAccountId(ctx, bh, accountRecord.accountName); rtnErr != nil {
						return
					}
				}
			} else {
				getLogger(ses.GetService()).Info("restore to another account", zap.String("fromAccount", fromAccount), zap.String("toAccount", accountName))
				toAccountId, rtnErr = getAccountId(ctx, bh, accountName)
				if rtnErr != nil {
					return rtnErr
				}
			}

			if rtnErr = invalidateAccountViewMetadata(ctx, ses, bh, toAccountId); rtnErr != nil {
				return rtnErr
			}

			// check account exists or not
			ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelAccount)
			rtnErr = restoreAccountUsingClusterSnapshotToNew(
				ctx,
				ses,
				bh,
				pitrName,
				ts,
				*accountRecord,
				uint64(toAccountId),
				nil,
				isClusterRestore,
				isNeedToCleanToDatabase,
			)
			if rtnErr != nil {
				return rtnErr
			}
			if rtnErr = flushSchemaEvolutionDeferredBatch(ctx, bh, evoBatch, parserLowerCaseTableNames(ses)); rtnErr != nil {
				return rtnErr
			}
			if rtnErr = reconcileAccountViewMetadata(ctx, ses, bh, toAccountId); rtnErr != nil {
				return rtnErr
			}

			if rtnErr = CancelCheck(ctx); rtnErr != nil {
				return
			}
			markMongoDBAccountForRetirement(&retiredMongoDBAccountIDs, toAccountId)
			return rtnErr
		}

		err = restoreOtherAccount()
		if err != nil {
			return stats, err
		}
		return stats, err
	}

	ctx = compile.WithPitrRestore(ctx)
	restoreLevel = stmt.Level

	// restore self account
	// check account exists or not
	var accountExist bool
	if accountExist, err = doCheckAccountExistsInPitrRestore(ctx, ses.GetService(), bh, pitrName, ts, tenantInfo.GetTenant(), tenantInfo.GetTenantID()); err != nil {
		return stats, err
	}
	if !accountExist {
		return stats, moerr.NewInternalErrorf(ctx, "account `%s` does not exists at timestamp: %v", tenantInfo.GetTenant(), nanoTimeFormat(ts))
	}

	if restoreLevel == tree.RESTORELEVELCLUSTER || restoreLevel == tree.RESTORELEVELDATABASE {
		owner := &tenantInfo.TenantID
		if restoreLevel == tree.RESTORELEVELCLUSTER {
			owner = nil
		}
		if err = loadQueryPublicationRestoreDependencies(ctx, bh, ts, owner, dbName); err != nil {
			return stats, err
		}
	}
	if restoreLevel == tree.RESTORELEVELCLUSTER {
		if ctx, err = withRestoreBranchHistory(ctx, bh, ts); err != nil {
			return stats, err
		}
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelCluster)
		if err = restoreToCluster(ctx, ses, bh, pitrName, ts, &retiredMongoDBAccountIDs); err != nil {
			return stats, err
		}
		return stats, nil
	}
	if restoreLevel == tree.RESTORELEVELDATABASE || restoreLevel == tree.RESTORELEVELTABLE {
		if err = preflightIcebergPartialRestore(ctx, bh, ts, tenantInfo.TenantID, dbName, tblName); err != nil {
			return stats, err
		}
	}
	if err = preflightRestorePitrEntry(
		ctx, ses.GetService(), bh, pitrName, ts, restoreLevel, dbName, tenantInfo.TenantID,
	); err != nil {
		// The preflight reads the source database at the restore timestamp.
		// If it is absent, the requested table is absent at that point too.
		if restoreLevel == tree.RESTORELEVELTABLE && moerr.IsMoErrCode(err, moerr.ErrBadDB) {
			return stats, missingPitrTable(ctx, dbName, tblName, ts)
		}
		return stats, err
	}
	if restoreLevel == tree.RESTORELEVELACCOUNT {
		if err = preflightIcebergAccountRestore(ctx, bh, ts, tenantInfo.TenantID, tenantInfo.TenantID, true); err != nil {
			return stats, err
		}
	}
	if ctx, err = withRestoreBranchHistory(ctx, bh, ts); err != nil {
		return stats, err
	}
	if restoreLevel == tree.RESTORELEVELACCOUNT {
		if err = invalidateAccountViewMetadata(ctx, ses, bh, tenantInfo.TenantID); err != nil {
			return stats, err
		}
	}

	sourceSnapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: ts}, Tenant: &plan.SnapshotTenant{TenantID: tenantInfo.TenantID}}
	sourceTableInfos, err := collectRestoreSourceTableInfos(
		dbName,
		tblName,
		func() ([]string, error) {
			return showDatabasesWithPitr(ctx, ses.GetService(), bh, pitrName, ts)
		},
		func(sourceDBName string, sourceTblName string) ([]*tableInfo, error) {
			return getTableInfoWithPitr(ctx, ses.GetService(), bh, pitrName, ts, sourceDBName, sourceTblName)
		},
	)
	if err != nil {
		return
	}

	var source *partialRestoreSource
	var selected map[restoreObjectName]struct{}
	if dbName != "" {
		source, selected, err = preparePartialRestoreSource(ctx, ses, bh, pitrName, sourceSnapshot, sourceTableInfos, tenantInfo.TenantID, tenantInfo.TenantID)
		if err != nil {
			return stats, err
		}
	}
	if restoreLevel == tree.RESTORELEVELTABLE {
		if ctx, err = prepareTableQueryPublicationRestore(ctx, ses, bh, tenantInfo.TenantID, tenantInfo.TenantID, dbName, tblName, ts); err != nil {
			return stats, err
		}
	}
	ownershipCtx, ownershipErr := prepareRestoreOwnership(ctx, bh, ts, tenantInfo.TenantID, tenantInfo.TenantID, dbName, tblName, selected)
	if ownershipErr != nil {
		return stats, ownershipErr
	}
	ctx = ownershipCtx
	switch restoreLevel {
	case tree.RESTORELEVELDATABASE:
		err = validateRestoreDatabaseTarget(ctx, ses.GetService(), bh, pitrName, dbName, tenantInfo.TenantID)
	case tree.RESTORELEVELTABLE:
		err = validateRestoreTableTarget(ctx, ses.GetService(), bh, pitrName, dbName, tblName, tenantInfo.TenantID)
	}
	if err != nil {
		return stats, err
	}
	var partialPrivileges *partialRestorePrivileges
	if restoreLevel == tree.RESTORELEVELDATABASE || restoreLevel == tree.RESTORELEVELTABLE {
		partialPrivileges, err = capturePartialRestorePrivileges(ctx, bh, tenantInfo.TenantID, dbName, tblName)
		if err != nil {
			return stats, err
		}
	}

	var accountPubs []*pubsub.PubInfo
	if restoreLevel == tree.RESTORELEVELACCOUNT {
		accountPubs, err = prepareAccountPublicationRestore(ctx, bh, tenantInfo.TenantID, tenantInfo.TenantID, ts)
		if err != nil {
			return stats, err
		}
	}

	//drop foreign key related tables first
	if err = deleteCurFkTableInPitrRestore(ctx, ses.GetService(), bh, pitrName, dbName, tblName); err != nil {
		return
	}

	// get topo sorted tables with foreign key
	sortedFkTbls, err = fkTablesTopoSortInPitrRestore(ctx, bh, ts, dbName, tblName, sourceTableInfos)
	if err != nil {
		return
	}

	// get foreign key table infos
	fkTableMap, err = getTableInfoMapInPitrRestore(ctx, ses.GetService(), bh, pitrName, ts, dbName, tblName, sortedFkTbls, source)
	if err != nil {
		return
	}

	// collect views and tables during table restoration
	viewMap := make(map[string]*tableInfo)
	databaseRecreated := false

	// restore according the restore level
	switch restoreLevel {
	case tree.RESTORELEVELACCOUNT:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelAccount)
		if err = restoreToAccountWithPitr(ctx, ses.GetService(), bh, pitrName, ts, fkTableMap, viewMap, tenantInfo.TenantID); err != nil {
			return
		}
		markMongoDBAccountForRetirement(&retiredMongoDBAccountIDs, tenantInfo.TenantID)
	case tree.RESTORELEVELDATABASE:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelDatabase)
		if databaseRecreated, err = restoreToDatabaseWithPitr(ctx, ses.GetService(), bh, pitrName, ts, dbName, fkTableMap, viewMap, tenantInfo.TenantID, source); err != nil {
			return
		}
	case tree.RESTORELEVELTABLE:
		ctx = context.WithValue(ctx, tree.CloneLevelCtxKey{}, tree.RestoreCloneLevelTable)
		if err = restoreToTableWithPitr(ctx, ses.service, bh, pitrName, ts, dbName, tblName, fkTableMap, viewMap, tenantInfo.TenantID, source); err != nil {
			return
		}

	default:
		return stats, moerr.NewInternalErrorf(ctx, "unknown restore level %v", restoreLevel)
	}

	if len(fkTableMap) > 0 {
		if err = restoreTablesWithFkByPitr(ctx, ses.GetService(), bh, pitrName, ts, sortedFkTbls, fkTableMap, restoreLevel == tree.RESTORELEVELTABLE); err != nil {
			return
		}
	}

	// A database restore that left the database alone must leave its graphs
	// alone too.
	if restoreLevel == tree.RESTORELEVELACCOUNT || (restoreLevel == tree.RESTORELEVELDATABASE && databaseRecreated) {
		if err = restorePropertyGraphs(ctx, bh, ts, tenantInfo.TenantID, tenantInfo.TenantID, dbName); err != nil {
			return
		}
	}

	viewCtx := ctx
	if restoreLevel == tree.RESTORELEVELDATABASE && databaseRecreated {
		// Routines before views: re-creating a view binds the functions it
		// calls, in this uncommitted restore transaction.
		if err = restoreDatabaseRoutineCatalogs(ctx, ses.GetService(), bh, dbName, ts, tenantInfo.TenantID); err != nil {
			return
		}
		viewCtx = withResolveUdfInCallerTxn(ctx)
	}

	if len(viewMap) > 0 {
		if source != nil {
			err = restoreViews(viewCtx, ses, bh, pitrName, viewMap, tenantInfo.TenantID, source.sortedViews, false)
		} else {
			err = restoreViewsWithPitr(viewCtx, ses, bh, pitrName, ts, viewMap, tenantInfo.GetTenant(), tenantInfo.GetTenantID())
		}
		if err != nil {
			return
		}
	}

	pubReplayCtx := ctx
	if evoBatch.HasEvolvedTables() {
		pubReplayCtx = withSchemaEvolutionExclusiveAdmission(pubReplayCtx)
	}
	if queryPublicationRestoreState(ctx).pitrReplayDB {
		if err = createPubByPitr(pubReplayCtx, ses.GetService(), bh, pitrName, dbName, tenantInfo.TenantID, ts, publicationOmittedViews(viewMap)); err != nil {
			return stats, err
		}
	}
	if restoreLevel == tree.RESTORELEVELTABLE {
		if err = flushSchemaEvolutionDeferredBatch(ctx, bh, evoBatch, parserLowerCaseTableNames(ses)); err != nil {
			return stats, err
		}
	}
	if err = rebindTableQueryPublicationsAfterRestore(ctx, bh); err != nil {
		return stats, err
	}

	if restoreLevel == tree.RESTORELEVELACCOUNT {
		if err = createPubs(pubReplayCtx, ses.GetService(), bh, pitrName, ts, accountPubs, publicationOmittedViews(viewMap)); err != nil {
			return stats, err
		}
	}
	if restoreLevel != tree.RESTORELEVELTABLE {
		if err = flushSchemaEvolutionDeferredBatch(ctx, bh, evoBatch, parserLowerCaseTableNames(ses)); err != nil {
			return stats, err
		}
	}
	if restoreLevel == tree.RESTORELEVELACCOUNT {
		// Account PITR recreates databases and relations just like snapshot
		// restore. Run the same catalog-owner phase only after FK tables and
		// views exist, so every physical or logical source ID has a final target
		// identity to bind to. Database/table PITR intentionally does not replace
		// account-level authorization catalogs and therefore skips this phase.
		if err = restoreSystemCatalogsAfterObjects(
			ctx,
			ses.GetService(),
			bh,
			ts,
			tenantInfo.GetTenantID(),
			tenantInfo.GetTenantID(),
		); err != nil {
			return
		}
		if err = reconcileAccountViewMetadata(ctx, ses, bh, tenantInfo.GetTenantID()); err != nil {
			return
		}
	}
	if partialPrivileges != nil {
		if err = partialPrivileges.rebind(ctx, bh); err != nil {
			return stats, err
		}
	}

	if err != nil {
		return
	}
	return

}

func preflightRestorePitrEntry(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	level tree.RestoreLevel,
	dbName string,
	sourceAccount uint32,
) error {
	sourceCtx := defines.AttachAccountId(ctx, sourceAccount)
	var databaseNames []string
	var err error
	switch level {
	case tree.RESTORELEVELACCOUNT:
		if err = preflightHistoricalCDCAccountRestore(ctx, bh, ts, sourceAccount); err != nil {
			return err
		}
		databaseNames, err = showDatabasesWithPitr(sourceCtx, sid, bh, pitrName, ts)
		if err != nil {
			return err
		}
	case tree.RESTORELEVELDATABASE, tree.RESTORELEVELTABLE:
		databaseNames = []string{dbName}
	default:
		return nil
	}
	return preflightLogicalRestoreDatabases(
		sourceCtx,
		databaseNames,
		currentProtocolVersionForService(bh.Service()),
		func(sourceDBName string) (logicalRestoreDatabaseDefinition, error) {
			return getCreateDatabaseSqlInPitr(
				sourceCtx, sid, bh, pitrName, sourceDBName, sourceAccount, ts,
			)
		},
	)
}

func restoreToAccountWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	curAccount uint32,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to restore account '%d', restore timestamp : %d", pitrName, curAccount, ts))

	var currentDBNames, restoreDBNames []string
	if restoreDBNames, err = showDatabasesWithPitr(ctx, sid, bh, pitrName, ts); err != nil {
		return
	}

	// delete current dbs
	if currentDBNames, err = showDatabases(ctx, sid, bh, ""); err != nil {
		return
	}

	for _, dbName := range currentDBNames {
		if needSkipDb(dbName) {
			// drop existing cluster table
			if curAccount == 0 && dbName == moCatalog {
				if err = dropClusterTable(ctx, sid, bh, "", curAccount); err != nil {
					return
				}
			}
			getLogger(sid).Info(fmt.Sprintf("[%s]skip drop db: %v", pitrName, dbName))
			continue
		}

		getLogger(sid).Info(fmt.Sprintf("[%s]drop current exists db: %v", pitrName, dbName))
		if err = dropDb(ctx, bh, dbName); err != nil {
			return
		}
	}

	// restore dbs
	for _, dbName := range restoreDBNames {
		if _, err = restoreToDatabaseWithPitr(
			ctx,
			sid,
			bh,
			pitrName,
			ts,
			dbName,
			fkTableMap,
			viewMap,
			curAccount, nil); err != nil {
			return
		}
	}

	//restore system db
	if err = restoreSystemDatabaseWithPitr(
		ctx,
		sid,
		bh,
		pitrName,
		ts,
		curAccount); err != nil {
		return
	}
	return
}

func restoreToDatabaseWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	curAccount uint32,
	source *partialRestoreSource,
) (databaseRecreated bool, err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to restore db: '%s', restore timestamp: %d", pitrName, dbName, ts))

	var databaseExist bool
	if databaseExist, err = doCheckDatabaseExistsInPitrRestore(ctx, sid, bh, pitrName, ts, dbName); err != nil {
		return false, err
	}
	if !databaseExist {
		return false, moerr.NewInternalErrorf(ctx, "database '%s' does not exists at timestamp: %v", dbName, nanoTimeFormat(ts))
	}

	return restoreToDatabaseOrTableWithPitr(
		ctx,
		sid,
		bh,
		pitrName,
		ts,
		dbName,
		"",
		fkTableMap,
		viewMap,
		curAccount, source)
}

func missingPitrTable(ctx context.Context, dbName, tblName string, ts int64) error {
	return moerr.NewInternalErrorf(ctx, "database '%s' table '%s' does not exists at timestamp: %v", dbName, tblName, nanoTimeFormat(ts))
}

func restoreToTableWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	tblName string,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	curAccount uint32,
	source *partialRestoreSource,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s]  start to restore table: '%v' at timestamp %d", pitrName, tblName, ts))

	var TableExist bool
	if TableExist, err = doCheckTableExistsInPitrRestore(ctx, sid, bh, pitrName, ts, dbName, tblName); err != nil {
		return err
	}
	if !TableExist {
		return missingPitrTable(ctx, dbName, tblName, ts)
	}
	_, err = restoreToDatabaseOrTableWithPitr(
		ctx,
		sid,
		bh,
		pitrName,
		ts,
		dbName,
		tblName,
		fkTableMap,
		viewMap,
		curAccount, source)
	return err
}

// restoreToDatabaseOrTableWithPitr reports whether it recreated the database.
// System and unavailable subscription databases can be skipped. An explicit
// database restore rejects inbound dependencies even if one appeared after the
// entry check. Property graphs are replayed only in a recreated database.
func restoreToDatabaseOrTableWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	tblName string,
	fkTableMap map[string]*tableInfo,
	viewMap map[string]*tableInfo,
	curAccount uint32,
	source *partialRestoreSource,
) (databaseRecreated bool, err error) {
	if needSkipDb(dbName) {
		getLogger(sid).Info(fmt.Sprintf("[%s] skip restore db: '%v'", pitrName, dbName))
		return
	}

	var (
		definition logicalRestoreDatabaseDefinition
		tableInfos []*tableInfo
		isSubDb    bool
	)
	definition, err = getCreateDatabaseSqlInPitr(ctx, sid, bh, pitrName, dbName, curAccount, ts)
	if err != nil {
		return
	}
	createDbSql := definition.createSQL
	ctx, err = prepareLogicalRestoreDatabase(
		ctx, dbName, definition, currentProtocolVersionForService(bh.Service()),
	)
	if err != nil {
		return
	}

	restoreToTbl := tblName != ""

	// if restore to table, check if the db is sub db
	isSubDb, err = checkDbWhetherSub(ctx, createDbSql)
	if err != nil {
		return
	}
	if isSubDb && restoreToTbl {
		return databaseRecreated, moerr.NewInternalError(ctx, "can't restore to table for sub db")
	}

	// if restore to db, delete the same name db first
	if !restoreToTbl {
		// check whether the db is master db
		var isMasterDb bool
		isMasterDb, err = checkDatabaseIsMaster(ctx, sid, bh, pitrName, dbName)
		if err != nil {
			return databaseRecreated, err
		}
		if isMasterDb {
			if source != nil {
				return false, newRestoreDatabaseForeignKeyError(ctx, dbName)
			}
			getLogger(sid).Info(fmt.Sprintf("[%s] skip restore master db: %v, which has been referenced by foreign keys", pitrName, dbName))
			return
		}
		// drop db
		getLogger(sid).Info(fmt.Sprintf("[%s] start to drop database: '%v'", pitrName, dbName))
		if err = dropDb(ctx, bh, dbName); err != nil {
			return
		}
	}

	getLogger(sid).Info(fmt.Sprintf("[%s] start to create database: '%v'", pitrName, dbName))
	if isSubDb {
		return restoreSubscriptionDatabase(ctx, sid, bh, pitrName,
			NewSubDbRestoreRecord(dbName, curAccount, curAccount, createDbSql, ts), false)
	} else {
		createDbSql = appendDatabaseDefaultsSQL(createDatabaseIfNotExistsSQL(dbName), definition.defaults)
		// create db
		getLogger(sid).Info(fmt.Sprintf("[%s] start to create db: %v, create db sql: %s", pitrName, dbName, createDbSql))
		if err = execRestoreCreateDatabase(ctx, bh, dbName, createDbSql); err != nil {
			return
		}
		databaseRecreated = !restoreToTbl
	}

	if source != nil {
		tableInfos = source.tables
	} else {
		tableInfos, err = getTableInfoWithPitr(ctx, sid, bh, pitrName, ts, dbName, tblName)
		if err != nil {
			return
		}
	}

	// if restore to table, expect only one table here
	if restoreToTbl {
		if len(tableInfos) == 0 {
			return databaseRecreated, moerr.NewInternalErrorf(ctx, "table '%s' not exists at pitr '%s'", tblName, pitrName)
		} else if len(tableInfos) != 1 {
			return databaseRecreated, moerr.NewInternalErrorf(ctx, "find %v tableInfos by name '%s' at pitr '%s', expect only 1", len(tableInfos), tblName, pitrName)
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
				return databaseRecreated, newExternalTableRestoreError(ctx, tblInfo, "pitr")
			}
			getLogger(sid).Info(fmt.Sprintf("[%s] skip restore external table: %v.%v", pitrName, tblInfo.dbName, tblInfo.tblName))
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

		if err = reCreateTableWithPitr(ctx,
			sid,
			bh,
			pitrName,
			ts,
			tblInfo, restoreToTbl); err != nil {
			return
		}
	}

	// A subscription restore returns from its own branch above. An account
	// restore replays all of its publications together after restoring views.
	if state := queryPublicationRestoreState(ctx); state != nil && ctx.Value(tree.CloneLevelCtxKey{}) == tree.RestoreCloneLevelDatabase {
		state.pitrReplayDB = databaseRecreated
	}

	return
}

func reCreateTableWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	tblInfo *tableInfo,
	rejectMasterTable bool,
) (err error) {
	if isExternalTable(tblInfo) {
		return newExternalTableRestoreError(ctx, tblInfo, "pitr")
	}
	if isCurrentSchemaRoutineCatalog(tblInfo) {
		accountID, accountErr := defines.GetAccountId(ctx)
		if accountErr != nil {
			return accountErr
		}
		return restoreRoutineCatalogWithCurrentSchema(
			ctx,
			bh,
			tblInfo.tblName,
			fmt.Sprintf(" {MO_TS = %d}", ts),
			accountID,
			accountID,
			tblInfo.createSql,
		)
	}
	if isCurrentFunctionRevisionCatalog(tblInfo) {
		accountID, accountErr := defines.GetAccountId(ctx)
		if accountErr != nil {
			return accountErr
		}
		return restoreFunctionRevisionCatalogWithCurrentSchema(
			ctx,
			bh,
			fmt.Sprintf(" {MO_TS = %d}", ts),
			accountID,
			accountID,
			tblInfo.createSql,
		)
	}
	ctx, err = restoreDDLContext(ctx, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		return err
	}
	if isSequence(tblInfo) {
		accountID, accountErr := defines.GetAccountId(ctx)
		if accountErr != nil {
			return accountErr
		}
		return restoreSequence(
			ctx,
			bh,
			tblInfo.createSql,
			tblInfo.dbName,
			tblInfo.tblName,
			tblInfo.dbName,
			tblInfo.tblName,
			timestamp.Timestamp{PhysicalTime: ts},
			accountID,
			accountID,
		)
	}

	getLogger(sid).Info(fmt.Sprintf("[%s] start to restore table: '%v' at timestamp %d", pitrName, tblInfo.tblName, ts))

	var isMasterTable bool
	isMasterTable, err = checkTableIsMaster(ctx, sid, bh, pitrName, tblInfo.dbName, tblInfo.tblName)
	if err != nil {
		// A failed FK/master-table lookup must not allow destructive restore DDL.
		return err
	}
	if isMasterTable {
		if rejectMasterTable {
			return newRestoreTableForeignKeyError(ctx, tblInfo.dbName, tblInfo.tblName)
		}
		// skip restore the table which is master table
		getLogger(sid).Info(fmt.Sprintf("[%s] skip restore master table: %v.%v", pitrName, tblInfo.dbName, tblInfo.tblName))
		return
	}

	if err = bh.Exec(ctx, useDatabaseSQL(tblInfo.dbName)); err != nil {
		return
	}

	getLogger(sid).Info(fmt.Sprintf("[%s] start to drop table: '%v',", pitrName, tblInfo.tblName))
	if err = bh.Exec(ctx, dropTableIfExistsSQL("", tblInfo.tblName)); err != nil {
		return
	}

	accountID, accountErr := defines.GetAccountId(ctx)
	if accountErr != nil {
		return accountErr
	}
	// insert data
	insertIntoSql := restoreTableDataByTsSQL(tblInfo.dbName, tblInfo.tblName, ts)
	beginTime := time.Now()
	getLogger(sid).Info(fmt.Sprintf("[%s] start to insert select table: '%v', insert sql: %s", pitrName, tblInfo.tblName, insertIntoSql))
	receipt, err := executeRestoreTableClone(ctx, tblInfo.dbName, func(cloneCtx context.Context) error {
		return bh.Exec(cloneCtx, insertIntoSql)
	})
	if err != nil {
		return
	}
	getLogger(sid).Info(fmt.Sprintf("[%s] insert select table: %v, cost: %v", pitrName, tblInfo.tblName, time.Since(beginTime)))

	if err = recordRestoredBranchOrigin(ctx, bh, accountID, tblInfo.dbName, tblInfo.tblName, receipt); err != nil {
		return err
	}
	if err := repairRestoredIcebergCatalogSchema(ctx, bh, tblInfo); err != nil {
		return err
	}
	recordQueryPublicationRestoreTable(ctx, bh, accountID, accountID, tblInfo)
	return recordTableQueryPublicationClone(ctx, accountID, accountID, tblInfo)
}

func getTableInfoWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	tblName string) ([]*tableInfo, error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to get table info: datatabse `%s`, table `%s`, ts %d", pitrName, dbName, tblName, ts))
	var (
		tableInfos []*tableInfo
		err        error
	)
	tableInfos, err = showFullTablesWitsTs(ctx,
		sid,
		bh,
		pitrName,
		ts,
		dbName,
		tblName)
	if err != nil {
		return nil, err
	}

	return fillTableCreateSQLsForRestore(
		sid,
		pitrName,
		tableInfos,
		func(tblInfo *tableInfo) (string, error) {
			if isSequence(tblInfo) {
				return getCreateSequenceSQL(
					ctx,
					timestamp.Timestamp{PhysicalTime: ts},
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
			return getCreateTableSqlWithTs(ctx, bh, ts, tblInfo.dbName, tblInfo.tblName)
		},
	)
}

func showFullTablesWitsTs(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	tblName string) ([]*tableInfo, error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return nil, err
	}
	sql := buildTableInfoListSQL(dbName, tblName, timestamp.Timestamp{PhysicalTime: ts}, accountId)
	getLogger(sid).Info(fmt.Sprintf("[%s] show full table `%s.%s` sql: %s ", pitrName, dbName, tblName, sql))
	// cols: table name, table type, relkind, view definition
	colsList, err := getStringColsList(ctx, bh, sql, 0, 1, 2, 3)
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

	if err := annotateMaterializedViewStates(ans, dbName, timestamp.Timestamp{PhysicalTime: ts}, accountId,
		func(query string, indices ...uint64) ([][]string, error) {
			return getStringColsList(ctx, bh, query, indices...)
		}); err != nil {
		return nil, err
	}
	getLogger(sid).Info(fmt.Sprintf("[%s] show full table `%s.%s`, get table number `%d`", pitrName, dbName, tblName, len(ans)))
	return ans, nil
}

func getCreateTableSqlWithTs(ctx context.Context, bh BackgroundExec, ts int64, dbName string, tblName string) (string, error) {
	sql := showCreateTableSQL(dbName, tblName)
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}

	// cols: table_name, create_sql
	colsList, err := getStringColsList(ctx, bh, sql, 1)
	if err != nil {
		return "", err
	}
	if len(colsList) == 0 || len(colsList[0]) == 0 {
		return "", moerr.NewNoSuchTable(ctx, dbName, tblName)
	}
	return colsList[0][0], nil
}

func showDatabasesWithPitr(ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64) ([]string, error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to get all database ", pitrName))
	sql := "show databases"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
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

// func for fk table
func deleteCurFkTableInPitrRestore(ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	dbName string,
	tblName string) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to drop cur fk tables", pitrName))
	var (
		sortedFkTbls  []string
		curFkTableMap map[string]*tableInfo
		isMasterTable bool
	)

	// get topo sorted tables with foreign key
	sortedFkTbls, err = fkTablesTopoSortInPitrRestore(ctx, bh, 0, dbName, tblName, nil)
	if err != nil {
		return
	}
	// collect table infos which need to be dropped in current state; snapshotName must set to empty
	curFkTableMap, err = getTableInfoMap(ctx, sid, bh, nil, dbName, tblName, sortedFkTbls, nil)
	if err != nil {
		return
	}

	// drop tables as anti-topo order
	for i := len(sortedFkTbls) - 1; i >= 0; i-- {
		key := sortedFkTbls[i]
		if tblInfo := curFkTableMap[key]; tblInfo != nil {
			isMasterTable, err = checkTableIsMaster(ctx, sid, bh, "", tblInfo.dbName, tblInfo.tblName)
			if err != nil {
				return err
			}
			if isMasterTable {
				if tblName != "" {
					return newRestoreTableForeignKeyError(ctx, tblInfo.dbName, tblInfo.tblName)
				}
				continue
			}

			getLogger(sid).Info(fmt.Sprintf("start to drop table: %v", tblInfo.tblName))
			if err = bh.Exec(ctx, dropTableIfExistsSQL(tblInfo.dbName, tblInfo.tblName)); err != nil {
				return
			}
		}
	}
	return
}

func fkTablesTopoSortInPitrRestore(
	ctx context.Context,
	bh BackgroundExec,
	ts int64,
	dbName string,
	tblName string,
	tableInfos []*tableInfo,
) (sortedTbls []string, err error) {
	fkDeps, err := getFkDepsInPitrRestore(ctx, bh, ts, dbName, tblName)
	if err != nil {
		return
	}
	return topoSortRestoreFkDeps(ctx, fkDeps, tableInfos)
}

func restoreTablesWithFkByPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	sortedFkTbls []string,
	fkTableMap map[string]*tableInfo,
	rejectMasterTable bool,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to drop fk related tables", pitrName))

	// recreate tables as topo order
	for _, key := range sortedFkTbls {
		// if tblInfo is nil, means that table is not in this restoration task, ignore
		// e.g. t1.pk <- t2.fk, we only want to restore t2, fkTableMap[t1.key] is nil, ignore t1
		if tblInfo := fkTableMap[key]; tblInfo != nil {
			getLogger(sid).Info(fmt.Sprintf("[%s] start to restore table with fk: %v, restore timestamp: %d", pitrName, tblInfo.tblName, ts))
			if err = reCreateTableWithPitr(ctx, sid, bh, pitrName, ts, tblInfo, rejectMasterTable); err != nil {
				return
			}
		}
	}
	return
}

func restoreViewsWithPitr(
	ctx context.Context,
	ses *Session,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	viewMap map[string]*tableInfo,
	accountName string,
	curAccount uint32) error {
	getLogger(ses.GetService()).Info(fmt.Sprintf("[%s] start to restore views", pitrName))
	var (
		err         error
		sortedViews []string
		snapshot    *pbplan.Snapshot
		oldSnapshot *pbplan.Snapshot
	)
	snapshot = &pbplan.Snapshot{
		TS: &timestamp.Timestamp{PhysicalTime: ts},
		Tenant: &pbplan.SnapshotTenant{
			TenantName: accountName,
			TenantID:   curAccount,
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
		getLogger(ses.GetService()).Info(fmt.Sprintf("[%s] start to restore view: %v", pitrName, viewEntry.tblName))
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
			stmts, err = parseViewCreateSQLForRestore(ctx, viewEntry, 0)
			if err != nil {
				return err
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
				if markUnservableViewInSort(ses, pitrName, viewEntry, &g, key, err) {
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

	// topsort
	sortedViews, err = g.sort()
	if err != nil {
		return err
	}

	// create views

	for _, key := range sortedViews {
		// if not ok, means that view is not in this restoration task, ignore
		if tblInfo, ok := viewMap[key]; ok {
			getLogger(ses.GetService()).Info(fmt.Sprintf("[%s] start to restore view: %v, restore timestamp: %d", pitrName, tblInfo.tblName, ts))

			if err = bh.Exec(ctx, useDatabaseSQL(tblInfo.dbName)); err != nil {
				return err
			}

			if skipUnservableViewInRestore(ses, pitrName, tblInfo) {
				continue
			}

			if err = bh.Exec(ctx, dropRestoreViewIfExistsSQL(tblInfo)); err != nil {
				return err
			}

			if err = executeViewCreateSQLForRestore(ctx, bh, tblInfo); err != nil {
				// Same reasoning as restoreViews: the view was dropped just above, and an
				// unrunnable legacy definition must not make the entire PITR restore fail.
				// This path has no skip flag at all, so the tolerance is unconditional.
				if isUnservableViewError(err) {
					getLogger(ses.GetService()).Warn(fmt.Sprintf(
						"[%s] skip restore view %v.%v: its definition can never run (%v); "+
							"the view is NOT present after the restore",
						pitrName, tblInfo.dbName, tblInfo.tblName, err))
					continue
				}
				return err
			}
		}
	}
	return nil
}

func restoreSystemDatabaseWithPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	accountId uint32,
) (err error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to restore system database: %s", pitrName, moCatalog))
	var (
		dbName     = moCatalog
		tableInfos []*tableInfo
	)

	tableInfos, err = showFullTablesWitsTs(ctx, sid, bh, pitrName, ts, dbName, "")
	if err != nil {
		return err
	}

	for _, tblInfo := range tableInfos {
		if needSkipSystemTable(accountId, tblInfo) {
			// TODO skip tables which should not to be restored
			getLogger(sid).Info(fmt.Sprintf("[%s] skip restore system table: %v.%v, table type: %v", pitrName, moCatalog, tblInfo.tblName, tblInfo.typ))
			continue
		}

		getLogger(sid).Info(fmt.Sprintf("[%s] start to restore system table: %v.%v", pitrName, moCatalog, tblInfo.tblName))
		// Sequences need their definition; routine catalogs need the source
		// schema to preserve revision metadata. Other schemas belong to CLONE.
		if isSequence(tblInfo) || isCurrentSchemaUserDefinedFunctionCatalog(tblInfo) || isCurrentFunctionRevisionCatalog(tblInfo) {
			tblInfo.createSql, err = getCreateTableSqlWithTs(ctx, bh, ts, dbName, tblInfo.tblName)
			if err != nil {
				return err
			}
		}

		// checks if the given context has been canceled.
		if err = CancelCheck(ctx); err != nil {
			return
		}

		if err = reCreateTableWithPitr(ctx, sid, bh, pitrName, ts, tblInfo, false); err != nil {
			return
		}
	}
	return
}

func getPitrRecords(ctx context.Context, bh BackgroundExec, sql string) ([]*pitrRecord, error) {
	var erArray []ExecResult
	var err error

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return nil, err
	}

	if erArray, err = getResultSet(ctx, bh); err != nil {
		return nil, err
	}

	var records []*pitrRecord
	if execResultArrayHasData(erArray) {
		for _, er := range erArray {
			var record pitrRecord
			for row := uint64(0); row < er.GetRowCount(); row++ {
				if record.pitrId, err = er.GetString(ctx, row, 0); err != nil {
					return nil, err
				}
				if record.pitrName, err = er.GetString(ctx, row, 1); err != nil {
					return nil, err
				}
				if record.createAccount, err = er.GetUint64(ctx, row, 2); err != nil {
					return nil, err
				}
				if record.createTime, err = er.GetInt64(ctx, row, 3); err != nil {
					return nil, err
				}
				if record.modifiedTime, err = er.GetInt64(ctx, row, 4); err != nil {
					return nil, err
				}
				var level string
				if level, err = er.GetString(ctx, row, 5); err != nil {
					return nil, err
				}
				record.level = strings.ToLower(level)
				if record.accountId, err = er.GetUint64(ctx, row, 6); err != nil {
					return nil, err
				}
				if record.accountName, err = er.GetString(ctx, row, 7); err != nil {
					return nil, err
				}
				if record.databaseName, err = er.GetString(ctx, row, 8); err != nil {
					return nil, err
				}
				if record.tableName, err = er.GetString(ctx, row, 9); err != nil {
					return nil, err
				}
				if record.objId, err = er.GetUint64(ctx, row, 10); err != nil {
					return nil, err
				}
				if record.pitrValue, err = er.GetUint64(ctx, row, 11); err != nil {
					return nil, err
				}
				if record.pitrUnit, err = er.GetString(ctx, row, 12); err != nil {
					return nil, err
				}
				// pitr_status was appended to the legacy 13-column schema before
				// pitr_status_changed_time. Parse it as soon as it is present so a
				// partially upgraded catalog cannot make an inactive PITR look
				// active. The changed-time column is not needed by ALTER and has
				// had different types across catalog versions, so do not read it.
				if er.GetColumnCount() > 13 {
					status, statusErr := er.GetUint64(ctx, row, 13)
					if statusErr != nil {
						return nil, statusErr
					}
					if status > math.MaxUint8 {
						return nil, moerr.NewInvalidInputf(ctx, "invalid PITR status %d", status)
					}
					record.pitrStatus = uint8(status)
					record.hasStatus = true
				}
			}
			records = append(records, &record)
		}
		return records, nil
	}
	return nil, err
}

func getPitrByName(ctx context.Context, bh BackgroundExec, pitrName string, accountId uint64) (*pitrRecord, error) {
	newCtx := ctx
	if accountId != sysAccountID {
		newCtx = defines.AttachAccountId(ctx, sysAccountID)
	}
	if err := inputNameIsInvalid(newCtx, pitrName); err != nil {
		return nil, err
	}

	sql := fmt.Sprintf("%s where pitr_name = '%s' and create_account = %d", getPitrFormat, pitrName, accountId)
	if records, err := getPitrRecords(newCtx, bh, sql); err != nil {
		return nil, err
	} else if len(records) != 1 {
		return nil, moerr.NewInternalErrorf(ctx, "find %v pitr records by name(%v), expect only 1", len(records), pitrName)
	} else {
		return records[0], nil
	}
}

func resolvePitrRestoreTimestamp(ctx context.Context, timeStamp string, loc *time.Location) (int64, error) {
	ts, err := doResolveTimeStampInLocation(timeStamp, loc)
	if err != nil {
		return 0, moerr.NewInvalidInputf(ctx, "PITR timestamp (default session time zone, optional Z or ±HH:MM): %v", err)
	}
	return ts, nil
}

// change string timeStamp which is local time to utc timeStamp
func doResolveTimeStamp(timeStamp string) (ts int64, err error) {
	return doResolveTimeStampInLocation(timeStamp, time.Local)
}

func doResolveTimeStampInLocation(timeStamp string, loc *time.Location) (int64, error) {
	return plan.ParseTimeTravelTimestamp(timeStamp, loc)
}

// convert utc nano time to Local format string
// @param ts: the utc nano time
// @return the local time string
func nanoTimeFormat(ts int64) string {
	t := time.Unix(0, ts)
	return t.Format("2006-01-02 15:04:05")
}

// The creation instant is excluded, while the retention lower bound and now
// are both inclusive. Use the same clock sample for validation and diagnostics.
func checkPitrInValidDurtion(ts int64, record *pitrRecord, loc *time.Location, now time.Time) error {
	lower, err := databranchutils.PitrRetentionLowerBound(now, int(record.pitrValue), record.pitrUnit)
	if err != nil {
		return err
	}
	if ts > record.createTime && ts >= lower && ts <= now.UnixNano() {
		return nil
	}
	left := "["
	if record.createTime >= lower {
		lower = record.createTime
		left = "("
	}
	if loc == nil {
		loc = time.Local
	}
	instant := time.Unix(0, ts)
	return moerr.NewInternalErrorNoCtxf(
		"input timestamp %s (default session time zone %s) outside PITR valid window %s%s, %s]",
		instant.UTC().Format(time.RFC3339Nano), instant.In(loc).Format("-07:00"),
		left, time.Unix(0, lower).UTC().Format(time.RFC3339Nano), now.UTC().Format(time.RFC3339Nano))
}

func checkPitrValidOrNot(pitrRecord *pitrRecord, stmt *tree.RestorePitr, tenantInfo *TenantInfo) (err error) {
	restoreLevel := stmt.Level
	switch restoreLevel {
	case tree.RESTORELEVELCLUSTER:
		// check the level
		// if the pitr level is account/ database/table, return err
		if pitrRecord.level == tree.PITRLEVELACCOUNT.String() || pitrRecord.level == tree.PITRLEVELDATABASE.String() || pitrRecord.level == tree.PITRLEVELTABLE.String() {
			return moerr.NewInternalErrorNoCtxf("restore level %v is not allowed for cluster restore", pitrRecord.level)
		}
		// if the accout not sys account, return err
		if tenantInfo.GetTenantID() != sysAccountID {
			return moerr.NewInternalErrorNoCtxf("account %s is not allowed to restore cluster level pitr %s", tenantInfo.GetTenant(), pitrRecord.pitrName)
		}
	case tree.RESTORELEVELACCOUNT:
		// restore self account
		if len(stmt.AccountName) == 0 {
			// check the level
			if pitrRecord.level == tree.PITRLEVELDATABASE.String() || pitrRecord.level == tree.PITRLEVELTABLE.String() || pitrRecord.level == tree.PITRLEVELCLUSTER.String() {
				return moerr.NewInternalErrorNoCtxf("restore level %v is not allowed for account restore", pitrRecord.level)
			}
			if pitrRecord.level == tree.PITRLEVELACCOUNT.String() &&
				(pitrRecord.accountId != uint64(tenantInfo.TenantID) || pitrRecord.objId != uint64(tenantInfo.TenantID)) {
				return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore account %v", pitrRecord.pitrName, tenantInfo.GetTenant())
			}
		} else {
			// sys restore other account's pitr
			// if the accout not sys account, return err
			if tenantInfo.GetTenantID() != sysAccountID {
				return moerr.NewInternalErrorNoCtxf("account %s is not allowed to restore other account %s", tenantInfo.GetTenant(), string(stmt.AccountName))
			}

			// if the pitr level is database or table, return err
			if pitrRecord.level == tree.PITRLEVELDATABASE.String() || pitrRecord.level == tree.PITRLEVELTABLE.String() {
				return moerr.NewInternalErrorNoCtxf("can not restore account %s by pitr %s", string(stmt.AccountName), pitrRecord.pitrName)
			}

			if len(stmt.SrcAccountName) == 0 {
				if stmt.AccountName == sysAccountName {
					return moerr.NewInternalErrorNoCtxf("can not restore sys account to new account %s by pitr %s", string(stmt.AccountName), pitrRecord.pitrName)
				}
				// if the pitr level is cluster and src account is empty, return err
				if pitrRecord.level == tree.PITRLEVELCLUSTER.String() {
					return moerr.NewInternalErrorNoCtxf("can not restore account %s by pitr %s, source account is empty", string(stmt.AccountName), pitrRecord.pitrName)
				}
				// if the pitr level is account, can not restore sys account
				if pitrRecord.level == tree.PITRLEVELACCOUNT.String() {
					if pitrRecord.accountName == sysAccountName {
						return moerr.NewInternalErrorNoCtxf("can not restore sys account to new account %s by pitr %s", string(stmt.AccountName), pitrRecord.pitrName)
					}
				}
			} else {
				// if src account is not empty, and the pitr level is not cluster, return err
				if pitrRecord.level != tree.PITRLEVELCLUSTER.String() {
					return moerr.NewInternalErrorNoCtxf("can not restore account %s by pitr %s, the pitr level is not cluster", string(stmt.SrcAccountName), pitrRecord.pitrName)
				}
				if stmt.SrcAccountName == sysAccountName && stmt.AccountName != sysAccountName {
					return moerr.NewInternalErrorNoCtxf("can not restore sys account to new account %s by pitr %s", string(stmt.AccountName), pitrRecord.pitrName)
				}
				if stmt.SrcAccountName != sysAccountName && stmt.AccountName == sysAccountName {
					return moerr.NewInternalErrorNoCtxf("can not restore account %s to sys account by pitr %s", string(stmt.SrcAccountName), pitrRecord.pitrName)
				}
			}
		}
	case tree.RESTORELEVELDATABASE:
		// check the level
		if pitrRecord.level == tree.PITRLEVELCLUSTER.String() {
			return moerr.NewInternalErrorNoCtxf("cluster level pitr `%v` is not allowed for database restore", pitrRecord.level)
		}
		if pitrRecord.level == tree.PITRLEVELTABLE.String() {
			return moerr.NewInternalErrorNoCtxf("restore level %v is not allowed for database restore", pitrRecord.level)
		}
		if len(stmt.AccountName) > 0 && string(stmt.AccountName) != tenantInfo.GetTenant() {
			return moerr.NewInternalErrorNoCtxf("account %s is not allowed to restore database %v", string(stmt.AccountName), string(stmt.DatabaseName))
		}
		if pitrRecord.level == tree.PITRLEVELACCOUNT.String() && pitrRecord.accountId != uint64(tenantInfo.TenantID) {
			return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore account %v database %v", pitrRecord.pitrName, tenantInfo.GetTenant(), string(stmt.DatabaseName))
		}
		if pitrRecord.level == tree.PITRLEVELDATABASE.String() && (pitrRecord.accountId != uint64(tenantInfo.TenantID) || pitrRecord.databaseName != string(stmt.DatabaseName)) {
			return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore database %v", pitrRecord.pitrName, string(stmt.DatabaseName))
		}
	case tree.RESTORELEVELTABLE:
		// check the level
		if pitrRecord.level == tree.PITRLEVELCLUSTER.String() {
			return moerr.NewInternalErrorNoCtxf("cluster level pitr `%v` is not allowed for table restore", pitrRecord.level)
		}
		if len(stmt.AccountName) > 0 && string(stmt.AccountName) != tenantInfo.GetTenant() {
			return moerr.NewInternalErrorNoCtxf("account %s is not allowed to restore table %v.%v", string(stmt.AccountName), string(stmt.DatabaseName), string(stmt.TableName))
		}
		if pitrRecord.level == tree.PITRLEVELACCOUNT.String() && pitrRecord.accountId != uint64(tenantInfo.TenantID) {
			return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore account %v database %v table %v", pitrRecord.pitrName, tenantInfo.GetTenant(), string(stmt.DatabaseName), string(stmt.TableName))
		}
		if pitrRecord.level == tree.PITRLEVELDATABASE.String() && (pitrRecord.accountId != uint64(tenantInfo.TenantID) || pitrRecord.databaseName != string(stmt.DatabaseName)) {
			return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore database %v table %v", pitrRecord.pitrName, string(stmt.DatabaseName), string(stmt.TableName))
		}
		if pitrRecord.level == tree.PITRLEVELTABLE.String() && (pitrRecord.accountId != uint64(tenantInfo.TenantID) || pitrRecord.databaseName != string(stmt.DatabaseName) || pitrRecord.tableName != string(stmt.TableName)) {
			return moerr.NewInternalErrorNoCtxf("pitr %s is not allowed to restore table %v.%v", pitrRecord.pitrName, string(stmt.DatabaseName), string(stmt.TableName))
		}
	default:
		return moerr.NewInternalErrorNoCtxf("unknown restore level %v", restoreLevel.String())
	}
	return nil

}
func getFkDepsInPitrRestore(
	ctx context.Context,
	bh BackgroundExec,
	ts int64,
	dbName string,
	tblName string) (ans map[string][]string, err error) {
	sql := "select db_name, table_name, refer_db_name, refer_table_name from mo_catalog.mo_foreign_keys"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}
	if len(dbName) > 0 {
		sql += fmt.Sprintf(" where db_name = %s", quoteSQLStringLiteral(dbName))
		if len(tblName) > 0 {
			sql += fmt.Sprintf(" and table_name = %s", quoteSQLStringLiteral(tblName))
		}
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return
	}

	resultSet, err := getResultSet(ctx, bh)
	if err != nil {
		return nil, err
	}

	ans = make(map[string][]string)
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

func getTableInfoMapInPitrRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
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
		if tblInfoMap[key], err = getTableInfoInPitrRestore(ctx, sid, bh, pitrName, ts, d, t); err != nil {
			return
		}
	}
	return
}

func getTableInfoInPitrRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName,
	tblName string) (*tableInfo, error) {
	tableInfos, err := getTableInfoWithPitr(ctx,
		sid,
		bh,
		pitrName,
		ts,
		dbName,
		tblName)
	if err != nil {
		return nil, err
	}

	// if table doesn't exist, return nil
	if len(tableInfos) == 0 {
		return nil, nil
	}
	return tableInfos[0], nil
}

func doCheckDatabaseExistsInPitrRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string) (bool, error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to check if db '%v' exists at timestamp %d", pitrName, dbName, ts))

	sql, err := getSqlForCheckDatabaseWithPitr(ctx, ts, dbName)
	if err != nil {
		return false, err
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return false, err
	}

	resultSet, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if !execResultArrayHasData(resultSet) {
		return false, nil
	}
	return true, nil
}

func doCheckTableExistsInPitrRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	dbName string,
	tblName string) (bool, error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to check if table '%v.%v' exists at timestamp %d", pitrName, dbName, tblName, ts))

	sql, err := getSqlForCheckTableWithPitr(ctx, ts, dbName, tblName)
	if err != nil {
		return false, err
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(ctx, sql); err != nil {
		return false, err
	}

	resultSet, err := getResultSet(ctx, bh)
	if err != nil {
		return false, err
	}

	if !execResultArrayHasData(resultSet) {
		return false, nil
	}
	return true, nil
}

func doCheckAccountExistsInPitrRestore(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	ts int64,
	accountName string,
	accountId uint32) (bool, error) {
	getLogger(sid).Info(fmt.Sprintf("[%s] start to check if account '%v' exists at timestamp %d", pitrName, accountName, ts))

	newCtx := ctx
	if accountId != sysAccountID {
		newCtx = defines.AttachAccountId(ctx, sysAccountID)
	}
	sql, err := getSqlForCheckAccountWithPitr(newCtx, ts, accountName)
	if err != nil {
		return false, err
	}

	bh.ClearExecResultSet()
	if err = bh.Exec(newCtx, sql); err != nil {
		return false, err
	}

	resultSet, err := getResultSet(newCtx, bh)
	if err != nil {
		return false, err
	}

	if !execResultArrayHasData(resultSet) {
		return false, nil
	}
	return true, nil
}

func getCreateDatabaseSqlInPitr(ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName string,
	dbName string,
	accountId uint32,
	ts int64,
) (logicalRestoreDatabaseDefinition, error) {

	sql := "select datname, dat_createsql, dat_type from mo_catalog.mo_database"
	if ts > 0 {
		sql += fmt.Sprintf(" {MO_TS = %d}", ts)
	}
	sql += fmt.Sprintf(" where datname = '%s' and account_id = %d", dbName, accountId)
	getLogger(sid).Info(fmt.Sprintf("[%s] get create database `%s` sql: %s", pitrName, dbName, sql))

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
	definition.defaults, err = readDatabaseDefaultsForRestore(ctx, bh, dbName, accountId, timestamp.Timestamp{PhysicalTime: ts})
	return definition, err
}

// createPubByPitr replays a restored database's publications after its tables and views exist.
func createPubByPitr(
	ctx context.Context,
	sid string,
	bh BackgroundExec,
	pitrName,
	dbName string,
	toAccountId uint32,
	ts int64,
	omittedViews map[restoreObjectName]struct{}) (err error) {
	// read pub info from mo_pubs
	sql := publicationCatalogProjection(ctx, bh, getPubInfoWithPitr(ts, toAccountId, dbName), ts)
	getLogger(sid).Info(fmt.Sprintf("[%s] create pub: get pub info sql: %s", pitrName, sql))

	bh.ClearExecResultSet()
	if err = bh.Exec(defines.AttachAccountId(ctx, catalog.System_Account), sql); err != nil {
		return
	}

	erArray, err := getResultSet(ctx, bh)
	if err != nil {
		return
	}
	pubInfos, err := extractPubInfosFromExecResult(ctx, erArray)
	if err != nil {
		return err
	}

	var batch publicationReplayBatch
	for _, pubInfo := range pubInfos {
		// mo_pubs stores the role in owner and the user in creator.  AttachAccount
		// takes the user before the role, so keep the historical publication
		// identities in their respective context slots while replaying the CREATE.
		toCtx := defines.AttachAccount(ctx, toAccountId, pubInfo.Creator, pubInfo.Owner)
		getLogger(sid).Info(fmt.Sprintf("[%s] recreate publication %s for database %s", pitrName, pubInfo.PubName, pubInfo.DbName))
		if err = createPublicationFromRestoreInfo(toCtx, bh, pubInfo, ts, omittedViews, &batch); err != nil {
			return
		}
	}
	return batch.write(ctx, bh)
}

// updatePitrObjectId
// if mo_pitr table contains the same account name create account, then update the obj_id of mo_pitr
// otherwise, skip it
func updatePitrObjectId(ctx context.Context,
	bh BackgroundExec,
	accountName string,
	objId uint64,
	ts int64,
) (err error) {
	sql := getSqlForUpdateMoPitrAccountObjectId(
		accountName,
		objId,
		ts,
	)
	err = bh.Exec(ctx, sql)
	if err != nil {
		return
	}
	return
}
