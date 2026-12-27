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

package function

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/functionUtil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	AllColumns = "*"
)

// XXX Porting mo functions to function2.
// Mo function unit tests are not ported, because it is too heavy and does not test enough cases.
// Mo functions are better tested with bvt.

const (
	MoTableRowsSizeForceUpdateVarName    = "mo_table_stats.force_update"
	MoTableRowSizeUseOldImplVarName      = "mo_table_stats.use_old_impl"
	MoTableRowSizeResetUpdateTimeVarName = "mo_table_stats.reset_update_time"
)

func GetUseOldImplVariable(proc *process.Process) bool {
	var (
		err        error
		useOldImpl interface{}
	)

	if proc == nil || proc.Base == nil || proc.GetResolveVariableFunc() == nil {
		return false
	}

	if useOldImpl, err = proc.GetResolveVariableFunc()(
		MoTableRowSizeUseOldImplVarName, true, false); err != nil {
		logutil.Info("get sys variable failed",
			zap.String("variable", MoTableRowSizeUseOldImplVarName),
			zap.Error(err))

		return false
	}

	if useOldImpl == nil {
		return false
	}

	return strings.ToLower(useOldImpl.(string)) == "yes"
}

func GetForceUpdateVariable(proc *process.Process) bool {
	var (
		err         error
		forceUpdate interface{}
	)

	if proc == nil || proc.Base == nil || proc.GetResolveVariableFunc() == nil {
		return false
	}

	if forceUpdate, err = proc.GetResolveVariableFunc()(
		MoTableRowsSizeForceUpdateVarName, true, false); err != nil {
		logutil.Info("get sys variable failed",
			zap.String("variable", MoTableRowsSizeForceUpdateVarName),
			zap.Error(err))

		return false
	}

	return strings.ToLower(forceUpdate.(string)) == "yes"
}

func GetResetUpdateTimeVariable(proc *process.Process) bool {
	var (
		err             error
		resetUpdateTime interface{}
	)

	if proc == nil || proc.Base == nil || proc.GetResolveVariableFunc() == nil {
		return false
	}

	if resetUpdateTime, err = proc.GetResolveVariableFunc()(
		MoTableRowSizeResetUpdateTimeVarName, true, false); err != nil {
		logutil.Info("get sys variable failed",
			zap.String("variable", MoTableRowSizeResetUpdateTimeVarName),
			zap.Error(err))

		return false
	}

	return strings.ToLower(resetUpdateTime.(string)) == "yes"
}

func MoTableSize(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) (err error) {

	useOldStr := GetUseOldImplVariable(proc)
	if useOldStr {
		// the old implement
		return MoTableSizeOld(iVecs, result, proc, length, selectList)
	}

	return MoTableSizeNew(iVecs, result, proc, length, selectList)
}

func MoTableRows(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) (err error) {

	useOldStr := GetUseOldImplVariable(proc)
	if useOldStr {
		// the old implement
		return MoTableRowsOld(iVecs, result, proc, length, selectList)
	}

	return MoTableRowsNew(iVecs, result, proc, length, selectList)
}

//#region MoTableSizeRows New Implements

// MoTableSize/Rows get the estimated table size/rows in bytes
// an account can only query these tables that belongs to it.
// some special cases:
// 1. cluster table

// MoTableStatsResolver is synchronous and must not be retained by the executor.
type MoTableStatsResolver = func() (accs, dbs, tbls []uint64, err error)

// GetMoTableSizeRowsFuncType dispatches to the caller engine. A nil error
// with handled=false requests the existing old SQL implementation.
type GetMoTableSizeRowsFuncType = func(
	context.Context, engine.Engine, MoTableStatsResolver, bool, bool) (values []uint64, err error, handled bool)

var GetMoTableSizeFunc atomic.Pointer[GetMoTableSizeRowsFuncType]
var GetMoTableRowsFunc atomic.Pointer[GetMoTableSizeRowsFuncType]

type subscription struct {
	valid bool

	oriAccId      uint64
	oriDatabaseId uint64
	oriTableId    uint64

	oriTableName    string
	oriDatabaseName string
}

func (s subscription) String() string {
	return fmt.Sprintf("valid: %v, oriAcc(%d), oriDatabase(%d-%s), oriTable(%d-%s)",
		s.valid,
		s.oriAccId,
		s.oriDatabaseId,
		s.oriDatabaseName,
		s.oriTableId,
		s.oriTableName)
}

func isSubscribedTable(
	proc *process.Process,
	reqAcc uint32,
	db engine.Database,
	dbName, tblName string,
) (sub subscription, err error) {

	var (
		sql  string
		ret  [][]interface{}
		meta *plan.SubscriptionMeta
	)

	if db.IsSubscription(proc.Ctx) {
		defer func() {
			if err != nil {
				sub.valid = false

				metaInfo := ""
				if meta != nil {
					metaInfo = fmt.Sprintf("ACC(%s,%d)-DB(%s)-TBLS(%s)",
						meta.AccountName, meta.AccountId, meta.DbName, meta.Tables)
				}

				logutil.Error("MO_TABLE_SIZE/ROWS",
					zap.String("source", "isSubscribedTable"),
					zap.Error(err),
					zap.String("sub meta", metaInfo),
					zap.Uint32("request acc", reqAcc),
					zap.String("db name", dbName),
					zap.String("tbl name", tblName),
					zap.String("subscription", sub.String()),
					zap.String("sql", commonutil.Abbreviate(sql, 500)),
				)
			}
		}()

		meta, err = proc.GetSessionInfo().SqlHelper.GetSubscriptionMeta(dbName)
		if err != nil {
			return sub,
				moerr.NewInternalErrorNoCtx(fmt.Sprintf("get subscription meta failed, err: %v", err))
		}

		if meta.Tables != pubsub.TableAll && !strings.Contains(meta.Tables, tblName) {
			return sub, moerr.NewInternalErrorNoCtx("no such subscribed table")
		}

		// check passed, get acc, db, tbl info
		ctx, cancel := context.WithTimeout(proc.Ctx, time.Minute)
		defer cancel()
		ctx = defines.AttachAccount(ctx, catalog.System_Account, catalog.System_User, catalog.System_Role)

		sql = fmt.Sprintf(`
					select 
    					reldatabase_id, rel_id 
					from 
					    mo_catalog.mo_tables 
					where 
					    account_id = %d and reldatabase = '%s' and relname = '%s';`,
			meta.AccountId, meta.DbName, tblName)

		ret, err = proc.GetSessionInfo().SqlHelper.ExecSqlWithCtx(ctx, sql)
		if err != nil {
			return sub,
				moerr.NewInternalErrorNoCtx(fmt.Sprintf("exec get subscribed tbl info sql failed, err: %v", err))
		}

		if len(ret) != 1 {
			return sub,
				moerr.NewInternalErrorNoCtx(fmt.Sprintf("get the subscribed tbl info empty: %s", tblName))
		}

		sub.valid = true
		sub.oriAccId = uint64(meta.AccountId)
		sub.oriDatabaseId = ret[0][0].(uint64)
		sub.oriTableId = ret[0][1].(uint64)
		sub.oriTableName = tblName
		sub.oriDatabaseName = meta.DbName

		return sub, nil
	}

	sub.valid = false
	return sub, nil
}

func MoTableSizeRowsHelper(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
	executor *atomic.Pointer[GetMoTableSizeRowsFuncType],
	fallback executeLogicOfOverload,
) (err error) {

	var (
		ok  bool
		db  engine.Database
		rel engine.Relation

		dbNull, tblNull   bool
		dbBytes, tblBytes []byte

		dbName, tblName string

		eng engine.Engine
		txn client.TxnOperator

		ret                   []uint64
		positions             []int
		accIds, dbIds, tblIds []uint64

		forceUpdate     = GetForceUpdateVariable(proc)
		resetUpdateTime = GetResetUpdateTimeVariable(proc)

		rs   *vector.FunctionResult[int64]
		dbs  vector.FunctionParameterWrapper[types.Varlena]
		tbls vector.FunctionParameterWrapper[types.Varlena]
	)

	rs = vector.MustFunctionResult[int64](result)
	dbs = vector.GenerateFunctionStrParameter(iVecs[0])
	tbls = vector.GenerateFunctionStrParameter(iVecs[1])

	eng = proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	if eng == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableSizeRows: mo table engine is nil")
	}

	if proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableSizeRows: txn operator is nil")
	}

	accountId := proc.Ctx.Value(defines.TenantIDKey{}).(uint32)

	decodeNames := func(i uint64) (string, string, bool) {
		dbBytes, dbNull = dbs.GetStrValue(i)
		tblBytes, tblNull = tbls.GetStrValue(i)
		if dbNull || tblNull {
			return "", "", false
		}
		return string(dbBytes), string(tblBytes), true
	}

	defer func() {
		if err != nil {
			var names []string
			for i := uint64(0); i < uint64(length); i++ {
				d, t, _ := decodeNames(i)
				names = append(names, fmt.Sprintf("[%s-%s]; ", d, t))
			}

			logutil.Error("MoTableSizeRows",
				zap.Error(err),
				zap.String("db", dbName),
				zap.String("table", tblName),
				zap.Uint32("account id", accountId),
				zap.String("tbl list", strings.Join(names, ",")))
		}
	}()

	txn = proc.GetTxnOperator()

	resolve := func() ([]uint64, []uint64, []uint64, error) {
		positions = make([]int, length)

		for i := uint64(0); i < uint64(length); i++ {
			if dbName, tblName, ok = decodeNames(i); !ok {
				positions[i] = -1 // NULL
				continue
			}

			if ok, err = specialTableFilterForNonSys(proc.Ctx, dbName, tblName); ok && err == nil {
				positions[i] = -2 // special table
				continue
			}

			if err != nil {
				return nil, nil, nil, err
			}

			if db, err = eng.Database(proc.Ctx, dbName, txn); err != nil {
				if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
					return nil, nil, nil, moerr.NewInternalErrorNoCtxf("db not exist: %s(%s)",
						dbName, "OkExpectedEOB")
				}
				return nil, nil, nil, err
			}

			positions[i] = len(tblIds)
			var sub subscription
			if sub, err = isSubscribedTable(
				proc, accountId, db, dbName, tblName); err != nil {
				return nil, nil, nil, err
			} else if sub.valid {
				// is subscription
				accIds = append(accIds, sub.oriAccId)
				dbIds = append(dbIds, sub.oriDatabaseId)
				tblIds = append(tblIds, sub.oriTableId)
			} else {
				if rel, err = db.Relation(proc.Ctx, tblName, nil); err != nil {
					if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
						return nil, nil, nil, moerr.NewInternalErrorNoCtxf("tbl not exist: %s-%s(%s)",
							dbName, tblName, "OkExpectedEOB")
					}
					return nil, nil, nil, err
				}

				accIds = append(accIds, uint64(accountId))
				dbIds = append(dbIds, uint64(rel.GetDBID(proc.Ctx)))
				tblIds = append(tblIds, uint64(rel.GetTableID(proc.Ctx)))
			}
		}

		return accIds, dbIds, tblIds, nil
	}

	fn := executor.Load()
	if fn == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableSizeRows: statistics executor is nil")
	}
	var handled bool
	ret, err, handled = (*fn)(
		proc.Ctx, eng, resolve,
		forceUpdate,
		resetUpdateTime)

	if err != nil {
		return err
	}

	if !handled {
		if err := proc.Ctx.Err(); err != nil {
			return err
		}
		return fallback(iVecs, result, proc, length, selectList)
	}
	if len(ret) != len(tblIds) {
		return moerr.NewInternalError(proc.Ctx, "MoTableSizeRows: invalid statistics cardinality")
	}
	for _, position := range positions {
		var value int64
		if position >= 0 {
			value = int64(ret[position])
		}
		if err = rs.Append(value, position == -1); err != nil {
			return err
		}
	}

	return nil
}

func MoTableSizeNew(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) (err error) {

	return MoTableSizeRowsHelper(iVecs, result, proc, length, selectList, &GetMoTableSizeFunc, MoTableSizeOld)
}

func MoTableRowsNew(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
	selectList *FunctionSelectList,
) (err error) {

	return MoTableSizeRowsHelper(iVecs, result, proc, length, selectList, &GetMoTableRowsFunc, MoTableRowsOld)
}

//#endregion MoTableSizeRows New Implements

//#region MoTableSizeRows Old Implements

func MoTableRowsOld(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) (err error) {
	rs := vector.MustFunctionResult[int64](result)
	dbs := vector.GenerateFunctionStrParameter(ivecs[0])
	tbls := vector.GenerateFunctionStrParameter(ivecs[1])

	// XXX WTF
	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	if proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableRows: txn operator is nil")
	}
	txn := proc.GetTxnOperator()

	var ok bool
	// XXX old code starts a new transaction.   why?
	for i := uint64(0); i < uint64(length); i++ {
		foolCtx := proc.Ctx

		db, dbnull := dbs.GetStrValue(i)
		tbl, tblnull := tbls.GetStrValue(i)
		if dbnull || tblnull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
		} else {
			var rel engine.Relation
			dbStr, tblStr := string(db), string(tbl)

			if ok, err = specialTableFilterForNonSys(foolCtx, dbStr, tblStr); ok && err == nil {
				if err = rs.Append(int64(0), false); err != nil {
					return err
				}
				continue
			}

			if err != nil {
				return err
			}

			var dbo engine.Database
			dbo, err = e.Database(foolCtx, dbStr, txn)
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
					var buf bytes.Buffer
					for j := uint64(0); j < uint64(length); j++ {
						db2, _ := dbs.GetStrValue(j)
						tbl2, _ := tbls.GetStrValue(j)

						dbStr2 := functionUtil.QuickBytesToStr(db2)
						tblStr2 := functionUtil.QuickBytesToStr(tbl2)

						buf.WriteString(fmt.Sprintf("%s-%s; ", dbStr2, tblStr2))
					}

					logutil.Error(fmt.Sprintf("db not found when mo_table_size: %s-%s, extra: %s", dbStr, tblStr, buf.String()))
					return moerr.NewInvalidArgNoCtx("db not found when mo_table_size", fmt.Sprintf("%s-%s", dbStr, tblStr))
				}
				return err
			}

			var accId uint32
			accId, err = defines.GetAccountId(foolCtx)
			if err != nil {
				return err
			}

			var sub subscription
			if sub, err = isSubscribedTable(
				proc, accId, dbo, dbStr, tblStr); err != nil {
				logutil.Error("MoTableRowsOld",
					zap.String("source", "isSubscribeTable"),
					zap.Error(err))
				return err
			} else if sub.valid {
				// subscription
				foolCtx = defines.AttachAccountId(foolCtx, uint32(sub.oriAccId))
				dbo, err = e.Database(foolCtx, sub.oriDatabaseName, txn)
				if err != nil {
					return err
				}
			}

			rel, err = dbo.Relation(foolCtx, tblStr, nil)
			if err != nil {
				return err
			}

			var rows uint64
			if rows, err = rel.Rows(foolCtx); err != nil {
				return err
			}

			if err = rs.Append(int64(rows), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func MoTableSizeOld(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) (err error) {
	rs := vector.MustFunctionResult[int64](result)
	dbs := vector.GenerateFunctionStrParameter(ivecs[0])
	tbls := vector.GenerateFunctionStrParameter(ivecs[1])

	e := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	if proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableSize: txn operator is nil")
	}
	txn := proc.GetTxnOperator()

	var ok bool
	// XXX old code starts a new transaction.   why?
	for i := uint64(0); i < uint64(length); i++ {
		foolCtx := proc.Ctx

		db, dbnull := dbs.GetStrValue(i)
		tbl, tblnull := tbls.GetStrValue(i)
		if dbnull || tblnull {
			if err = rs.Append(0, true); err != nil {
				return err
			}
		} else {
			var rel engine.Relation
			dbStr, tblStr := string(db), string(tbl)

			if ok, err = specialTableFilterForNonSys(foolCtx, dbStr, tblStr); ok && err == nil {
				if err = rs.Append(int64(0), false); err != nil {
					return err
				}
				continue
			}

			if err != nil {
				return err
			}

			var dbo engine.Database
			dbo, err = e.Database(foolCtx, dbStr, txn)
			if err != nil {
				if moerr.IsMoErrCode(err, moerr.OkExpectedEOB) {
					var buf bytes.Buffer
					for j := uint64(0); j < uint64(length); j++ {
						db2, _ := dbs.GetStrValue(j)
						tbl2, _ := tbls.GetStrValue(j)

						dbStr2 := functionUtil.QuickBytesToStr(db2)
						tblStr2 := functionUtil.QuickBytesToStr(tbl2)

						buf.WriteString(fmt.Sprintf("%s#%s; ", dbStr2, tblStr2))
					}

					originalAccId, _ := defines.GetAccountId(proc.Ctx)
					attachedAccId, _ := defines.GetAccountId(foolCtx)

					logutil.Error(
						fmt.Sprintf("db not found when mo_table_size: %s#%s, acc: %d-%d, extra: %s",
							dbStr, tblStr, attachedAccId, originalAccId, buf.String()))
					return moerr.NewInvalidArgNoCtx("db not found when mo_table_size", fmt.Sprintf("%s-%s", dbStr, tblStr))
				}
				return err
			}

			var accId uint32
			accId, err = defines.GetAccountId(foolCtx)
			if err != nil {
				return err
			}

			var sub subscription
			if sub, err = isSubscribedTable(
				proc, accId, dbo, dbStr, tblStr); err != nil {
				logutil.Error("MoTableSizeOld",
					zap.String("source", "isSubscribeTable"),
					zap.Error(err))
				return err
			} else if sub.valid {
				// subscription
				foolCtx = defines.AttachAccountId(foolCtx, uint32(sub.oriAccId))
				dbo, err = e.Database(foolCtx, sub.oriDatabaseName, txn)
				if err != nil {
					return err
				}
			}

			rel, err = dbo.Relation(foolCtx, tblStr, nil)
			if err != nil {
				return err
			}

			var oSize, iSize uint64
			if oSize, err = originalTableSize(foolCtx, dbo, rel); err != nil {
				return err
			}
			if iSize, err = indexesTableSize(foolCtx, dbo, rel); err != nil {
				return err
			}

			if err = rs.Append(int64(oSize+iSize), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func originalTableSize(ctx context.Context, db engine.Database, rel engine.Relation) (size uint64, err error) {
	return getTableSize(ctx, db, rel)
}

func getTableSize(ctx context.Context, db engine.Database, rel engine.Relation) (size uint64, err error) {
	return rel.Size(ctx, AllColumns)
}

func indexesTableSize(ctx context.Context, db engine.Database, rel engine.Relation) (totalSize uint64, err error) {
	var irel engine.Relation
	var size uint64
	for _, idef := range rel.GetTableDef(ctx).Indexes {
		if irel, err = db.Relation(ctx, idef.IndexTableName, nil); err != nil {
			logutil.Info("indexesTableSize->Relation",
				zap.String("originTable", rel.GetTableName()),
				zap.String("indexTableName", idef.IndexTableName),
				zap.Error(err))
			continue
		}

		if size, err = getTableSize(ctx, db, irel); err != nil {
			logutil.Info("indexesTableSize->getTableSize",
				zap.String("originTable", rel.GetTableName()),
				zap.String("indexTableName", idef.IndexTableName),
				zap.Error(err))
			continue
		}

		totalSize += size
	}

	// this is a quick fix for the issue of the indexTableName is empty.
	// the empty indexTableName causes the `SQL parser err: table "" does not exist` err and
	// then the mo_table_size call will fail.
	// this fix does not fix the issue but only avoids the failure caused by it.
	err = nil
	return totalSize, err
}

//#endregion

var specialRegexp = regexp.MustCompile(fmt.Sprintf("%s|%s|%s",
	catalog.MO_TABLES, catalog.MO_DATABASE, catalog.MO_COLUMNS))

func specialTableFilterForNonSys(ctx context.Context, dbStr, tblStr string) (bool, error) {
	accountId, err := defines.GetAccountId(ctx)
	if err != nil {
		return false, err
	}

	if accountId == sysAccountID || dbStr != catalog.MO_CATALOG {
		return false, nil
	}

	if specialRegexp.MatchString(tblStr) || isClusterTable(dbStr, tblStr) {
		return true, nil
	}

	return false, nil
}

// MoTableColMax return the max value of the column
func MoTableColMax(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return moTableColMaxMinImpl("mo_table_col_max", ivecs, result, proc, length, selectList)
}

// MoTableColMax return the max value of the column
func MoTableColMin(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return moTableColMaxMinImpl("mo_table_col_min", ivecs, result, proc, length, selectList)
}

func moTableColMaxMinImpl(fnName string, parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	e, ok := proc.Ctx.Value(defines.EngineKey{}).(engine.Engine)
	if !ok || proc.GetTxnOperator() == nil {
		return moerr.NewInternalError(proc.Ctx, "MoTableColMaxMin: txn operator is nil")
	}
	txn := proc.GetTxnOperator()

	dbNames := vector.GenerateFunctionStrParameter(parameters[0])
	tableNames := vector.GenerateFunctionStrParameter(parameters[1])
	columnNames := vector.GenerateFunctionStrParameter(parameters[2])

	minMaxIdx := 0
	if fnName == "mo_table_col_max" {
		minMaxIdx = 1
	}

	rs := vector.MustFunctionResult[types.Varlena](result)

	sysAccountCtx := proc.Ctx
	if accountId, err := defines.GetAccountId(proc.Ctx); err != nil {
		return err
	} else if accountId != uint32(sysAccountID) {
		sysAccountCtx = defines.AttachAccountId(proc.Ctx, uint32(sysAccountID))
	}

	for i := uint64(0); i < uint64(length); i++ {
		db, null1 := dbNames.GetStrValue(i)
		table, null2 := tableNames.GetStrValue(i)
		column, null3 := columnNames.GetStrValue(i)
		if null1 || null2 || null3 {
			if appendErr := rs.AppendMustNullForBytesResult(); appendErr != nil {
				return appendErr
			}
		} else {
			dbStr, tableStr, columnStr := string(db), string(table), string(column)

			// Magic code. too confused.
			if tableStr == "mo_database" || tableStr == "mo_tables" || tableStr == "mo_columns" || tableStr == "sys_async_task" {
				return moerr.NewInvalidInputf(proc.Ctx, "%s has bad input table %s", fnName, tableStr)
			}
			if columnStr == "__mo_rowid" {
				return moerr.NewInvalidInputf(proc.Ctx, "%s has bad input column %s", fnName, columnStr)
			}

			ctx := proc.Ctx
			if isClusterTable(dbStr, tableStr) {
				//if it is the cluster table in the general account, switch into the sys account
				ctx = sysAccountCtx
			}

			db, err := e.Database(ctx, dbStr, txn)
			if err != nil {
				return err
			}

			if db.IsSubscription(ctx) {
				// get sub info
				var sub *plan.SubscriptionMeta
				if sub, err = proc.GetSessionInfo().SqlHelper.GetSubscriptionMeta(dbStr); err != nil {
					return err
				}
				if sub != nil && !pubsub.InSubMetaTables(sub, tableStr) {
					return moerr.NewInternalErrorf(ctx, "table %s not found in publication %s", tableStr, sub.Name)
				}

				// replace with pub account id
				ctx = defines.AttachAccountId(ctx, uint32(sub.AccountId))
				// replace with real dbname(sub.DbName)
				if db, err = e.Database(ctx, sub.DbName, txn); err != nil {
					return err
				}
			}

			rel, err := db.Relation(ctx, tableStr, nil)
			if err != nil {
				return err
			}
			val, scale, found, err := tableColumnExtrema(ctx, rel, columnStr, minMaxIdx)
			if err != nil {
				return err
			}
			if found {
				strval := getValueInStr(val, scale)
				if err = rs.AppendMustBytesValue(functionUtil.QuickStrToBytes(strval)); err != nil {
					return err
				}
			} else if appendErr := rs.AppendMustNullForBytesResult(); appendErr != nil {
				return appendErr
			}
		}
	}
	return nil
}

func tableColumnExtrema(
	ctx context.Context,
	rel engine.Relation,
	columnStr string,
	minMaxIdx int,
) (any, int32, bool, error) {
	if combined, ok := rel.(interface {
		CombinedRelations(context.Context) ([]engine.Relation, bool, error)
	}); ok {
		children, isCombined, err := combined.CombinedRelations(ctx)
		if err != nil {
			return nil, 0, false, err
		}
		if isCombined {
			var best any
			var bestScale int32
			hasBest := false
			for _, child := range children {
				val, scale, found, err := relationColumnExtrema(ctx, child, columnStr, minMaxIdx)
				if err != nil {
					return nil, 0, false, err
				}
				if !found {
					continue
				}
				if !hasBest {
					best, bestScale, hasBest = val, scale, true
					continue
				}
				cmp := types.CompareValue(val, best)
				if (minMaxIdx == 0 && cmp < 0) || (minMaxIdx == 1 && cmp > 0) {
					best, bestScale = val, scale
				}
			}
			return best, bestScale, hasBest, nil
		}
	}
	return relationColumnExtrema(ctx, rel, columnStr, minMaxIdx)
}

func relationColumnExtrema(
	ctx context.Context,
	rel engine.Relation,
	columnStr string,
	minMaxIdx int,
) (any, int32, bool, error) {
	planner := rel.GetTableDef(ctx)
	var attrs []*engine.Attribute
	source, ok := rel.(interface{ MaxAndMinValuesUsePlannerColumns() bool })
	usePlanner := planner != nil && ok && source.MaxAndMinValuesUsePlannerColumns()
	if !usePlanner {
		var err error
		attrs, err = rel.TableColumns(ctx)
		if err != nil {
			return nil, 0, false, err
		}
	}
	ranges, err := rel.Ranges(ctx, engine.DefaultRangesParam)
	if err != nil {
		return nil, 0, false, err
	}
	if ranges.DataCnt() == 0 {
		return nil, 0, false, nil
	}
	if ranges.DataCnt() == 1 {
		first := ranges.GetBlockInfo(0)
		if first.IsMemBlk() {
			return nil, 0, false, nil
		}
	}
	// BUG: if user delete the max or min value within the same txn, the result will be wrong.
	tValues, _, err := rel.MaxAndMinValues(ctx)
	if err != nil {
		return nil, 0, false, err
	}
	// BUG: if user drop the col and add it back with the same name within the same txn, the result will be wrong.
	var columnIndex int
	if usePlanner {
		columnIndex = plannerExtremaColumnIndex(planner.Cols, columnStr, len(tValues))
	} else {
		columnIndex = -1
		for j := range attrs[:min(len(attrs), len(tValues))] {
			if sqlcompat.EqualFold(attrs[j].Name, columnStr) {
				columnIndex = j
				break
			}
		}
	}
	if columnIndex < 0 {
		return nil, 0, false, nil
	}
	val := tValues[columnIndex][minMaxIdx]
	if val == nil {
		return nil, 0, false, nil
	}
	var scale int32
	if usePlanner {
		scale = planner.Cols[columnIndex].Typ.Scale
	} else {
		scale = attrs[columnIndex].Type.Scale
	}
	return val, scale, true, nil
}

// MaxAndMinValues omits the trailing physical row ID. Keep the planner's
// positions because hidden data columns still occupy slots in the result.
func plannerExtremaColumnIndex(cols []*plan.ColDef, name string, valueCount int) int {
	for i, col := range cols[:min(len(cols), valueCount)] {
		if sqlcompat.EqualFold(col.OriginName, name) {
			return i
		}
	}
	return -1
}

func getValueInStr(value any, scale int32) string {
	switch v := value.(type) {
	case bool:
		if v {
			return "true"
		} else {
			return "false"
		}
	case uint8:
		return strconv.FormatUint(uint64(v), 10)
	case uint16:
		return strconv.FormatUint(uint64(v), 10)
	case uint32:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(uint64(v), 10)
	case int8:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int64:
		return strconv.FormatInt(int64(v), 10)
	case float32:
		return strconv.FormatFloat(float64(v), 'f', -1, 32)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 32)
	case string:
		return v
	case []byte:
		return string(v)
	case []float32:
		// Used by zonemap Min,Max
		// Used by MO_TABLE_COL_MAX
		return types.ArrayToString[float32](v)
	case []float64:
		return types.ArrayToString[float64](v)
	case int:
		return strconv.FormatInt(int64(v), 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case types.Date:
		return v.String()
	case types.Time:
		return v.String()
	case types.Datetime:
		return v.String()
	case types.Timestamp:
		return v.String()
	case bytejson.ByteJson:
		return v.String()
	case types.Uuid:
		return v.String()
	case types.Decimal64:
		return v.Format(scale)
	case types.Decimal128:
		return v.Format(scale)
	case types.Enum:
		return v.String()
	default:
		return ""
	}
}

func isClusterTable(dbName, name string) bool {
	if dbName == moCatalog {
		//if it is neither among the tables nor the index table,
		//it is the cluster table.
		if _, ok := predefinedTables[name]; !ok && !isIndexTable(name) {
			return true
		}
	}
	return false
}

func isIndexTable(name string) bool {
	return strings.HasPrefix(name, catalog.IndexTableNamePrefix)
}

const (
	moCatalog    = "mo_catalog"
	sysAccountID = 0
)

var (
	predefinedTables = map[string]int8{
		"mo_database":                 0,
		"mo_tables":                   0,
		"mo_columns":                  0,
		"mo_account":                  0,
		"mo_user":                     0,
		"mo_role":                     0,
		"mo_user_grant":               0,
		"mo_role_grant":               0,
		"mo_role_privs":               0,
		"mo_user_defined_function":    0,
		"mo_stored_procedure":         0,
		"mo_mysql_compatibility_mode": 0,
		catalog.MOAutoIncrTable:       0,
		catalog.MOAutoIncrGC:          0,
		"mo_indexes":                  0,
		"mo_pubs":                     0,
		"mo_stages":                   0,
		"mo_snapshots":                0,
		"mo_pitr":                     0,
		catalog.MO_TABLE_STATS:        0,
		catalog.MO_MERGE_SETTINGS:     0,
		catalog.MO_BRANCH_METADATA:    0,
		catalog.MO_BRANCH_ORIGIN:      0,
		catalog.MO_CCPR_LOG:           0,
		catalog.MO_CCPR_TABLES:        0,
		catalog.MO_CCPR_DBS:           0,

		catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME: 0,
		catalog.MO_FEATURE_LIMIT:                      0,
		catalog.MO_FEATURE_REGISTRY:                   0,
	}
)

// enumDomainParameter owns a decoded constant domain for the current batch.
// The optional third argument is an explicit codec tag; two-argument plans
// always retain the legacy interpretation, even for framing-looking payloads.
type enumDomainParameter struct {
	payload   vector.FunctionParameterWrapper[types.Varlena]
	encoding  *vector.Vector
	encodings []int64
	constant  bool
	members   types.EnumMembers
	null      bool
}

func (p *enumDomainParameter) init(ivecs []*vector.Vector, length int) error {
	var encoding *vector.Vector
	if len(ivecs) >= 3 {
		encoding = ivecs[2]
	}
	return p.initVectors(ivecs[0], encoding, length)
}

func (p *enumDomainParameter) initVectors(payload, encoding *vector.Vector, length int) error {
	*p = enumDomainParameter{
		payload:  vector.GenerateFunctionStrParameter(payload),
		constant: payload.IsConst(),
	}
	if encoding != nil {
		p.encoding = encoding
		if !encoding.IsConstNull() {
			p.encodings = vector.MustFixedColWithTypeCheck[int64](encoding)
		}
		p.constant = p.constant && encoding.IsConst()
	}
	if p.constant && length > 0 {
		var err error
		p.members, p.null, err = p.decode(0)
		return err
	}
	return nil
}

func (p *enumDomainParameter) decode(row uint64) (types.EnumMembers, bool, error) {
	payload, isNull := p.payload.GetStrValue(row)
	if isNull {
		return nil, true, nil
	}
	var encoding int64
	if p.encoding != nil {
		if p.encoding.IsNull(row) {
			return nil, true, nil
		}
		if p.encoding.IsConst() {
			encoding = p.encodings[0]
		} else {
			encoding = p.encodings[row]
		}
		if encoding < 0 || encoding > int64(types.EnumEncodingFramed) {
			return nil, false, moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", encoding)
		}
	}
	// Empty legacy physical types are not complete ENUM domains. Preserve the
	// old two-argument coercion boundary; a new empty label uses framing.
	if encoding == 0 && len(payload) == 0 {
		return nil, false, nil
	}
	members, err := types.DecodeEnumMembers(functionUtil.QuickBytesToStr(payload), uint32(encoding))
	return members, false, err
}

func (p *enumDomainParameter) get(row uint64) (types.EnumMembers, bool, error) {
	if p.constant {
		return p.members, p.null, nil
	}
	return p.decode(row)
}

// CastIndexToValue renders stored ordinals. Ordinal zero is the error member,
// distinct from a declared empty label at a nonzero ordinal.
func CastIndexToValue(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	var domain enumDomainParameter
	if err := domain.init(ivecs, length); err != nil {
		return err
	}
	indexes := vector.GenerateFunctionFixedTypeParameter[types.Enum](ivecs[1])
	for i := uint64(0); i < uint64(length); i++ {
		members, domainNull, err := domain.get(i)
		if err != nil {
			return err
		}
		index, valueNull := indexes.GetValue(i)
		if domainNull || valueNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}
		var value string
		if index != 0 {
			value, err = members.Value(index)
			if err != nil {
				return err
			}
		}
		if err := rs.AppendBytes(functionUtil.QuickStrToBytes(value), false); err != nil {
			return err
		}
	}
	return nil
}

// enumAssignmentTarget owns the target lookup for the batch. Old expression
// shapes omit collation and continue to use legacy member matching.
type enumAssignmentTarget struct {
	domain     enumDomainParameter
	identities *vector.Vector
	idValues   []int64
	constant   bool
	lookup     types.EnumLookup
	null       bool
}

func (t *enumAssignmentTarget) init(args []*vector.Vector, rows int) error {
	if err := t.domain.init(args, rows); err != nil {
		return err
	}
	t.constant = t.domain.constant
	if len(args) >= 4 {
		t.identities = args[3]
		if !args[3].IsConstNull() {
			t.idValues = vector.MustFixedColWithTypeCheck[int64](args[3])
		}
		t.constant = t.constant && args[3].IsConst()
	}
	if t.constant && rows > 0 {
		return t.decode(0, rows)
	}
	return nil
}

func (t *enumAssignmentTarget) decode(row uint64, rows int) error {
	members, null, err := t.domain.get(row)
	if err != nil {
		return err
	}
	t.null = null
	var id int64
	if t.identities != nil {
		if t.identities.IsNull(row) {
			t.null = true
			return nil
		}
		if t.identities.IsConst() {
			id = t.idValues[0]
		} else {
			id = t.idValues[row]
		}
		if id < 0 || id > int64(^uint32(0)) {
			return moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
		}
	}
	t.lookup, err = types.NewEnumLookup(members, uint32(id), shouldIndexEnumDomain(members, rows))
	return err
}

func (t *enumAssignmentTarget) at(row uint64) error {
	if !t.constant {
		return t.decode(row, 1)
	}
	return nil
}

func CastValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	var target enumAssignmentTarget
	if err := target.init(ivecs, length); err != nil {
		return err
	}
	rs := vector.MustFunctionResult[types.Enum](result)
	values := vector.GenerateFunctionStrParameter(ivecs[1])
	paramKind := ivecs[1].GetPrepareParamKind()
	if len(ivecs) == 5 {
		paramKind = ivecs[4].GetPrepareParamKind()
	}
	var truncation enumTruncation
	for i := uint64(0); i < uint64(length); i++ {
		if err := target.at(i); err != nil {
			return err
		}
		value, null := values.GetStrValue(i)
		null = null || target.null || selectList.Contains(i)
		var ordinal types.Enum
		if !null {
			var invalid bool
			input := functionUtil.QuickBytesToStr(value)
			if !paramKind.IsString() {
				number, parseErr := preparedEnumSetNumber(input, paramKind)
				if parseErr != nil || number > types.MaxEnumLen {
					invalid = true
				} else {
					members, _, domainErr := target.domain.get(i)
					if domainErr != nil {
						return domainErr
					}
					if !members.ValidOrdinal(number) {
						invalid = true
					} else {
						ordinal = types.Enum(number)
					}
				}
			} else {
				var ok bool
				ordinal, ok = target.lookup.TryParse(input)
				invalid = !ok
			}
			if invalid {
				if err := truncation.record(proc, input); err != nil {
					return err
				}
				ordinal = 0
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	return nil
}

// castReleasedValueToIndex executes the two- and three-argument expressions
// persisted by 4.2.9. Their numeric strings used Go's base-0 interpretation;
// newly bound assignments use the four-argument overload instead. Check the
// full ordinal before narrowing so an overflowing old default cannot wrap.
func castReleasedValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	var target enumAssignmentTarget
	if err := target.init(ivecs, length); err != nil {
		return err
	}
	rs := vector.MustFunctionResult[types.Enum](result)
	values := vector.GenerateFunctionStrParameter(ivecs[1])
	var truncation enumTruncation
	for i := uint64(0); i < uint64(length); i++ {
		if err := target.at(i); err != nil {
			return err
		}
		value, null := values.GetStrValue(i)
		null = null || target.null || selectList.Contains(i)
		var ordinal types.Enum
		if !null {
			input := functionUtil.QuickBytesToStr(value)
			var ok bool
			ordinal, ok = target.lookup.TryParseReleased(input)
			if !ok {
				if err := truncation.record(proc, input); err != nil {
					return err
				}
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	return nil
}

// The typed overload takes target members, the source ordinal, target codec
// and collation, then source members and codec. Only nonzero ordinals have a
// source label. A corrupt source ordinal is a read error, even under IGNORE.
func castEnumToEnum(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	var target enumAssignmentTarget
	if err := target.init(ivecs, length); err != nil {
		return err
	}
	var source enumDomainParameter
	if err := source.initVectors(ivecs[4], ivecs[5], length); err != nil {
		return err
	}
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](ivecs[1])
	rs := vector.MustFunctionResult[types.Enum](result)
	var truncation enumTruncation
	for i := uint64(0); i < uint64(length); i++ {
		if err := target.at(i); err != nil {
			return err
		}
		members, sourceNull, err := source.get(i)
		if err != nil {
			return err
		}
		value, null := values.GetValue(i)
		null = null || sourceNull || target.null || selectList.Contains(i)
		var ordinal types.Enum
		if !null && value != 0 {
			label, err := members.Value(value)
			if err != nil {
				return err
			}
			var ok bool
			ordinal, ok = target.lookup.TryParse(label)
			if !ok {
				if err := truncation.record(proc, label); err != nil {
					return err
				}
				ordinal = 0
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	return nil
}

// EnumDisplayToIndex recovers an ordinal from a value rendered by the same
// ENUM domain. Exact bytes matter here: case-folded lookup can select another
// member and change the displayed result. An empty display without an empty
// member represents the error ordinal zero.
func EnumDisplayToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Enum](result)
	var domain enumDomainParameter
	if err := domain.init(ivecs, length); err != nil {
		return err
	}
	values := vector.GenerateFunctionStrParameter(ivecs[1])
	var exact map[string]types.Enum
	if domain.constant && !domain.null && shouldIndexEnumDomain(domain.members, length) {
		exact = make(map[string]types.Enum, len(domain.members))
		for i, member := range domain.members {
			if _, exists := exact[member]; !exists {
				exact[member] = types.Enum(i + 1)
			}
		}
	}
	for i := uint64(0); i < uint64(length); i++ {
		if selectList.Contains(i) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		members, domainNull, err := domain.get(i)
		if err != nil {
			return err
		}
		value, valueNull := values.GetStrValue(i)
		if domainNull || valueNull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		name := functionUtil.QuickBytesToStr(value)
		var index types.Enum
		if exact != nil {
			index = exact[name]
		} else {
			for j, member := range members {
				if member == name {
					index = types.Enum(j + 1)
					break
				}
			}
		}
		if index == 0 && name != "" {
			return moerr.NewInternalErrorNoCtxf("ENUM display value %q is not in its source domain", name)
		}
		if err := rs.Append(index, false); err != nil {
			return err
		}
	}
	return nil
}

const (
	enumValueIndexMinRows   = 64
	enumValueIndexMinLabels = 8
)

// Hash/fold setup does not amortize for short domains or small batches.
// Count actual decoded labels; commas inside a label are not members.
func shouldIndexEnumDomain(members types.EnumMembers, rows int) bool {
	return rows >= enumValueIndexMinRows && len(members) >= enumValueIndexMinLabels
}

// CastIndexValueToIndex checks a numeric input against the actual member count.
func CastIndexValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return castNumericToEnum[uint16](ivecs, result, proc, length, selectList)
}

func castNumericToEnum[T uint16 | int64 | uint64 | float64](ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Enum](result)
	var domain enumDomainParameter
	if err := domain.init(ivecs, length); err != nil {
		return err
	}
	values := vector.GenerateFunctionFixedTypeParameter[T](ivecs[1])
	var truncation enumTruncation
	for i := uint64(0); i < uint64(length); i++ {
		members, domainNull, err := domain.get(i)
		if err != nil {
			return err
		}
		value, valueNull := values.GetValue(i)
		if domainNull || valueNull || selectList.Contains(i) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		var index types.Enum
		// All valid ENUM ordinals fit exactly in float64. Comparing before
		// conversion avoids wraparound, overflow, and rounding fractional input.
		if numeric := float64(value); numeric >= 1 && numeric < float64(len(members)+1) {
			index = types.Enum(numeric)
		} else if err := truncation.record(proc, value); err != nil {
			return err
		}
		if err := rs.Append(index, false); err != nil {
			return err
		}
	}
	return nil
}

// Resolve the session policy only on the first invalid value of this
// evaluation. VALUES can invoke the cast once per cell, and a prepared
// expression can run again with a different sql_mode.
type enumTruncation struct {
	warnings        *process.WarningDiagnosticBatch
	allowAdjustment bool
	resolved        bool
}

func (t *enumTruncation) record(proc *process.Process, value any) error {
	if !t.resolved {
		t.warnings, t.allowAdjustment = enumAssignmentWarnings(proc)
		t.resolved = true
	}
	return RecordEnumTruncation(proc, t.warnings, t.allowAdjustment, value)
}

func enumAssignmentWarnings(proc *process.Process) (*process.WarningDiagnosticBatch, bool) {
	if proc == nil || proc.Base == nil {
		return nil, false
	}
	if statementIgnore(proc) {
		return proc.GetWarningDiagnosticBatch(), true
	}
	if warnings := proc.GetWarningDiagnosticBatch(); warnings != nil {
		if proc.StrictDataWrite() {
			return nil, false
		}
		return warnings, true
	}
	if profile := proc.GetStmtProfile(); profile != nil {
		stmt, query, _ := profile.GetStatementRuntimeProfile()
		if (query == "DML" || stmt == "Create Table" || stmt == "Alter Table") && !isStrictSqlMode(proc) {
			return nil, true
		}
	}
	return nil, false
}

// RecordEnumTruncation is shared by assignment expressions and LOAD DATA.
// Message formatting and copying happen only for a retained warning or error.
func RecordEnumTruncation(proc *process.Process, warnings *process.WarningDiagnosticBatch, allowAdjustment bool, value any) error {
	return recordMemberTruncation(proc, warnings, allowAdjustment, "ENUM", value)
}

func recordMemberTruncation(proc *process.Process, warnings *process.WarningDiagnosticBatch, allowAdjustment bool, kind string, value any) error {
	if allowAdjustment && warnings == nil {
		return nil
	}
	message := func() string {
		text, ok := value.(string)
		if !ok {
			text = fmt.Sprint(value)
		}
		return fmt.Sprintf("Data truncated for %s value %q", kind, process.BoundWarningMessage(text))
	}
	if allowAdjustment {
		if warnings != nil {
			warnings.AddWarning(moerr.WARN_DATA_TRUNCATED, message)
		}
		return nil
	}
	ctx := context.Background()
	if proc != nil && proc.Ctx != nil {
		ctx = proc.Ctx
	}
	return moerr.NewEnumSetValueTruncated(ctx, message())
}

// SET expressions persisted by 4.2.9 have two arguments and use the released
// lookup semantics. Newly authored expressions carry an explicit identity.
type setCollationArg struct {
	values vector.FunctionParameterWrapper[int64]
}

func newSetCollationArg(ivecs []*vector.Vector, index int) setCollationArg {
	if len(ivecs) > index {
		return setCollationArg{values: vector.GenerateFunctionFixedTypeParameter[int64](ivecs[index])}
	}
	return setCollationArg{}
}

func (p setCollationArg) get(row uint64, inputNull bool) (uint32, bool, error) {
	if inputNull {
		return 0, true, nil
	}
	if p.values == nil {
		return types.EnumCollationLegacy, false, nil
	}
	value, null := p.values.GetValue(row)
	if null {
		return 0, true, nil
	}
	if value < 0 || value > int64(^uint32(0)) {
		return 0, false, moerr.NewInvalidInputNoCtxf("unsupported SET collation %d", value)
	}
	return uint32(value), false, nil
}

// set("a","b","c") -> CastSetIndexToValue(3) -> "a,b"
func CastSetIndexToValue(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	indexes := vector.GenerateFunctionFixedTypeParameter[uint64](ivecs[1])
	collations := newSetCollationArg(ivecs, 2)

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		indexVal, indexNull := indexes.GetValue(i)
		identity, null, err := collations.get(i, typeSetNull || indexNull || selectList.Contains(i))
		if err != nil {
			return err
		}
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		setValue, err := types.ParseSetIndex(functionUtil.QuickBytesToStr(typeSet), indexVal, identity)
		if err != nil {
			return err
		}
		if err = rs.AppendBytes([]byte(setValue), false); err != nil {
			return err
		}
	}
	return nil
}

// set("a","b","c") -> CastSetValueToIndex("a,b") -> 3
func CastSetValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[uint64](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	setValues := vector.GenerateFunctionStrParameter(ivecs[1])
	paramKind := ivecs[1].GetPrepareParamKind()
	collationIndex := 2
	if len(ivecs) == 4 {
		paramKind = ivecs[2].GetPrepareParamKind()
		collationIndex = 3
	}
	collations := newSetCollationArg(ivecs, collationIndex)
	ignore := statementIgnore(proc)
	parseNumeric := setNumericParser(ignore)

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		setValue, setValueNull := setValues.GetStrValue(i)
		identity, null, err := collations.get(i, typeSetNull || setValueNull || selectList.Contains(i))
		if err != nil {
			return err
		}
		if null {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}

		definition := functionUtil.QuickBytesToStr(typeSet)
		input := functionUtil.QuickBytesToStr(setValue)
		if !paramKind.IsString() {
			bits, err := preparedEnumSetNumber(input, paramKind)
			if err != nil {
				if !ignore {
					return moerr.NewOutOfRangeNoCtx("SET", input)
				}
				bits = 0
			}
			bits, err = parseNumeric(definition, bits, identity)
			if err != nil {
				return err
			}
			if err := rs.Append(bits, false); err != nil {
				return err
			}
			continue
		}
		domain, err := types.GetSetDomain(definition, identity)
		if err != nil {
			return err
		}
		index, err := domain.Parse(input)
		if err != nil {
			// Retain the original semantics of persisted two-argument expressions.
			if len(ivecs) == 2 {
				if !ignore {
					return err
				}
			} else {
				warnings, adjust := enumAssignmentWarnings(proc)
				if err := recordMemberTruncation(proc, warnings, adjust, "SET", input); err != nil {
					return err
				}
			}
			index = 0
			for _, member := range strings.Split(input, ",") {
				if len(ivecs) == 2 {
					if bits, e := domain.Parse(member); e == nil {
						index |= bits
					}
				} else if bits, ok := domain.ParseMembers(member); ok {
					index |= bits
				}
			}
		}
		if err = rs.Append(index, false); err != nil {
			return err
		}
	}
	return nil
}

// castSetToSet maps source members without passing through their potentially
// ambiguous display string. Constant domains share one mapping per batch.
func castSetToSet(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	if len(ivecs) != 5 {
		return moerr.NewInvalidInputNoCtx("invalid SET domain mapping arguments")
	}
	targets := vector.GenerateFunctionStrParameter(ivecs[0])
	values := vector.GenerateFunctionFixedTypeParameter[uint64](ivecs[1])
	sources := vector.GenerateFunctionStrParameter(ivecs[2])
	targetCollation := newSetCollationArg(ivecs, 3)
	sourceCollation := newSetCollationArg(ivecs, 4)
	rs := vector.MustFunctionResult[uint64](result)
	constant := ivecs[0].IsConst() && ivecs[2].IsConst() && ivecs[3].IsConst() && ivecs[4].IsConst()
	ignore := statementIgnore(proc)
	var mapping types.SetMapping
	mappedDomain := false
	for i := uint64(0); i < uint64(length); i++ {
		target, targetNull := targets.GetStrValue(i)
		value, valueNull := values.GetValue(i)
		source, sourceNull := sources.GetStrValue(i)
		inputNull := targetNull || valueNull || sourceNull || selectList.Contains(i)
		targetIdentity, targetIdentityNull, err := targetCollation.get(i, inputNull)
		if err != nil {
			return err
		}
		sourceIdentity, sourceIdentityNull, err := sourceCollation.get(i, inputNull)
		if err != nil {
			return err
		}
		if targetIdentityNull || sourceIdentityNull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		if !mappedDomain || !constant {
			var err error
			mapping, err = types.NewSetMapping(functionUtil.QuickBytesToStr(source), functionUtil.QuickBytesToStr(target), sourceIdentity, targetIdentity)
			if err != nil {
				return err
			}
			mappedDomain = true
		}
		mapped, err := mapping.Convert(value, ignore)
		if err != nil {
			return err
		}
		if err = rs.Append(mapped, false); err != nil {
			return err
		}
	}
	return nil
}

// ENUM and SET use the signed integer value of floating-point and decimal
// assignments. Signed integers keep their bits so SET can mask them under IGNORE.
func preparedEnumSetNumber(input string, kind vector.PrepareParamKind) (uint64, error) {
	switch kind {
	case vector.PrepareParamInteger:
		number, _, err := preparedIntegerToBit(input, 64)
		return number, err
	case vector.PrepareParamBoolean:
		number, _, err := preparedBooleanToBit(input)
		return number, err
	case vector.PrepareParamFloat, vector.PrepareParamFloat32, vector.PrepareParamDecimal:
		// MySQL's ENUM and SET assignment converts DECIMAL through DOUBLE
		// before truncating, including rounding at the binary64 boundary.
		number, err := parsePreparedFloat(input, kind)
		if err != nil {
			return 0, err
		}
		bits, ok := EnumSetFloatToUint64(number)
		if !ok {
			return 0, moerr.NewInvalidInputNoCtxf("invalid numeric ENUM or SET assignment %q", input)
		}
		return bits, nil
	default:
		return 0, moerr.NewInvalidInputNoCtx("unsupported numeric ENUM or SET parameter kind")
	}
}

// EnumSetFloatToUint64 truncates a numeric ENUM/SET value to the signed
// 64-bit range and retains its bits; NaN has no valid integer representation.
func EnumSetFloatToUint64(number float64) (uint64, bool) {
	const signedLimit = 1 << 63
	switch {
	case math.IsNaN(number):
		return 0, false
	case number >= signedLimit:
		return math.MaxInt64, true
	case number <= -signedLimit:
		return signedLimit, true
	default:
		return uint64(int64(number)), true
	}
}

func statementIgnore(proc *process.Process) bool {
	return proc != nil && proc.GetStmtProfile() != nil && proc.GetStmtProfile().GetStatementIgnore()
}

func setNumericParser(ignore bool) func(string, uint64, uint32) (uint64, error) {
	if ignore {
		return types.MaskSetValue
	}
	return types.ParseSetValue
}

// set("a","b","c") -> CastSetIndexValueToIndex(3) -> 3
func CastSetIndexValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[uint64](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	setIndexValues := vector.GenerateFunctionFixedTypeParameter[uint64](ivecs[1])
	collations := newSetCollationArg(ivecs, 2)
	parseNumeric := setNumericParser(statementIgnore(proc))

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		setIndexValue, setIndexNull := setIndexValues.GetValue(i)
		identity, null, err := collations.get(i, typeSetNull || setIndexNull || selectList.Contains(i))
		if err != nil {
			return err
		}
		if null {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}

		index, err := parseNumeric(functionUtil.QuickBytesToStr(typeSet), setIndexValue, identity)
		if err != nil {
			return err
		}
		if err = rs.Append(index, false); err != nil {
			return err
		}
	}
	return nil
}

func castNumericToSet[T int64 | float64](ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[uint64](result)
	domains := vector.GenerateFunctionStrParameter(ivecs[0])
	values := vector.GenerateFunctionFixedTypeParameter[T](ivecs[1])
	collations := newSetCollationArg(ivecs, 2)
	ignore := statementIgnore(proc)
	parseNumeric := setNumericParser(ignore)
	for i := uint64(0); i < uint64(length); i++ {
		domain, domainNull := domains.GetStrValue(i)
		value, valueNull := values.GetValue(i)
		identity, null, err := collations.get(i, domainNull || valueNull || selectList.Contains(i))
		if err != nil {
			return err
		}
		if null {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		var bits uint64
		switch n := any(value).(type) {
		case int64:
			bits = uint64(n)
		case float64:
			var ok bool
			bits, ok = EnumSetFloatToUint64(n)
			if !ok && !ignore {
				return moerr.NewOutOfRangeNoCtx("SET", fmt.Sprint(n))
			}
		}
		bits, err = parseNumeric(functionUtil.QuickBytesToStr(domain), bits, identity)
		if err != nil {
			return err
		}
		if err = rs.Append(bits, false); err != nil {
			return err
		}
	}
	return nil
}

// CastGeometryToSubtype validates a geometry value against a column's subtype
// constraint and normalizes the stored bytes to bare WKB. The first argument is
// the column subtype name (e.g. "POINT", or empty for a generic GEOMETRY
// column); SRID is enforced at bind time from the value/column types, not here,
// because the WKB payload does not carry an SRID.
func CastGeometryToSubtype(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return opBinaryBytesBytesToBytesWithErrorCheck(ivecs, result, proc, length, func(targetSubtype, payload []byte) ([]byte, error) {
		columnSubtype := strings.ToUpper(strings.TrimSpace(functionUtil.QuickBytesToStr(targetSubtype)))
		// A "32:" prefix marks a GEOMETRY32 (float32-coordinate) column.
		float32Column := false
		if strings.HasPrefix(columnSubtype, "32:") {
			float32Column = true
			columnSubtype = strings.TrimPrefix(columnSubtype, "32:")
		}
		// Tolerate any legacy "SUBTYPE;SRID=n" metadata: keep only the subtype.
		if idx := strings.IndexByte(columnSubtype, ';'); idx >= 0 {
			columnSubtype = strings.TrimSpace(columnSubtype[:idx])
		}
		if strings.HasPrefix(columnSubtype, "SRID=") {
			columnSubtype = ""
		}
		return NormalizeGeometryForStorage(proc, payload, columnSubtype, float32Column)
	}, selectList)
}

// NormalizeGeometryForStorage validates a geometry payload (WKB or legacy WKT)
// against a column's subtype constraint and returns the bare WKB to store:
// float32-coordinate WKB when float32Column is set, float64 otherwise. It is the
// shared core of the cast_geometry_to_subtype runtime cast and the external-table
// CSV loader, so both produce byte-identical, validated geometry. columnSubtype is
// the upper-cased subtype keyword (e.g. "POINT"); "" or "GEOMETRY" accepts any
// subtype. SRID is enforced at bind time from the value/column types, not here,
// because the WKB payload does not carry an SRID.
func NormalizeGeometryForStorage(proc *process.Process, payload []byte, columnSubtype string, float32Column bool) ([]byte, error) {
	wkt, valueSubtype, _, _, err := validateGeometryPayload(payload, maxPointsInGeometryLimit(proc))
	if err != nil {
		return nil, err
	}
	if columnSubtype != "" && columnSubtype != "GEOMETRY" && valueSubtype != "GEOMETRY" && valueSubtype != columnSubtype {
		return nil, moerr.NewInvalidInputNoCtxf("cannot store %s in %s column", valueSubtype, columnSubtype)
	}
	if float32Column {
		return encodeGeometryPayloadFloat32(wkt), nil
	}
	return encodeGeometryPayload(wkt, 0, false), nil
}

func CastJsonToArray(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return opBinaryBytesBytesToBytesWithErrorCheck(ivecs, result, proc, length, func(targetArrayType, payload []byte) ([]byte, error) {
		declaredType := strings.TrimSpace(functionUtil.QuickBytesToStr(targetArrayType))
		elemSpec, err := parseTypedArrayElementSpec(declaredType)
		if err != nil {
			return nil, err
		}

		bj := types.DecodeJson(payload)
		if bj.Type != bytejson.TpCodeArray {
			return nil, moerr.NewInvalidInputNoCtxf("cannot store JSON %s in %s column", bj.TYPE(), declaredType)
		}
		if !typedArrayElementsCompatible(elemSpec, bj) {
			return nil, moerr.NewInvalidInputNoCtxf("cannot store JSON value with incompatible element type in %s column", declaredType)
		}
		return payload, nil
	}, selectList)
}

type typedArrayElementSpec struct {
	raw      string
	name     string
	width    int
	unsigned bool
	nested   *typedArrayElementSpec
}

func parseTypedArrayElementSpec(declaredType string) (typedArrayElementSpec, error) {
	arraySpec, err := parseTypedArrayTypeSpec(declaredType)
	if err != nil {
		return typedArrayElementSpec{}, err
	}
	if arraySpec.nested == nil {
		return typedArrayElementSpec{}, moerr.NewInvalidInputNoCtxf("invalid ARRAY type metadata %s", declaredType)
	}
	return *arraySpec.nested, nil
}

func parseTypedArrayTypeSpec(declaredType string) (typedArrayElementSpec, error) {
	raw := strings.TrimSpace(declaredType)
	lower := strings.ToLower(raw)
	if !strings.HasPrefix(lower, "array(") || !strings.HasSuffix(raw, ")") {
		return typedArrayElementSpec{}, moerr.NewInvalidInputNoCtxf("invalid ARRAY type metadata %s", declaredType)
	}
	elem, err := parseTypedArrayScalarSpec(strings.TrimSpace(raw[len("array(") : len(raw)-1]))
	if err != nil {
		return typedArrayElementSpec{}, err
	}
	return typedArrayElementSpec{raw: raw, name: "array", nested: &elem}, nil
}

func parseTypedArrayScalarSpec(rawType string) (typedArrayElementSpec, error) {
	raw := strings.TrimSpace(rawType)
	if raw == "" {
		return typedArrayElementSpec{}, moerr.NewInvalidInputNoCtx("invalid ARRAY element type metadata")
	}
	if strings.HasPrefix(strings.ToLower(raw), "array(") {
		return parseTypedArrayTypeSpec(raw)
	}

	lower := strings.ToLower(raw)
	unsigned := false
	if strings.HasSuffix(lower, " unsigned") {
		unsigned = true
		lower = strings.TrimSpace(strings.TrimSuffix(lower, " unsigned"))
	} else if strings.HasSuffix(lower, " signed") {
		lower = strings.TrimSpace(strings.TrimSuffix(lower, " signed"))
	}

	name := lower
	params := ""
	if idx := strings.IndexByte(lower, '('); idx >= 0 {
		if !strings.HasSuffix(lower, ")") {
			return typedArrayElementSpec{}, moerr.NewInvalidInputNoCtxf("invalid ARRAY element type metadata %s", rawType)
		}
		name = strings.TrimSpace(lower[:idx])
		params = strings.TrimSpace(lower[idx+1 : len(lower)-1])
	}

	spec := typedArrayElementSpec{raw: raw, name: normalizeTypedArrayElementName(name), width: -1, unsigned: unsigned}
	if params != "" {
		if width, ok := parseFirstArrayTypeParam(params); ok {
			spec.width = width
		}
	}
	if spec.name == "" {
		return typedArrayElementSpec{}, moerr.NewInvalidInputNoCtxf("unsupported ARRAY element type %s", rawType)
	}
	return spec, nil
}

func normalizeTypedArrayElementName(name string) string {
	switch strings.TrimSpace(name) {
	case "bool", "boolean":
		return "bool"
	case "int1":
		return "tinyint"
	case "int2":
		return "smallint"
	case "int3":
		return "mediumint"
	case "int4":
		return "int"
	case "int8":
		return "bigint"
	case "tinyint", "smallint", "int", "integer", "mediumint", "bigint":
		if name == "integer" {
			return "int"
		}
		return name
	case "float", "double", "real":
		return "float"
	case "decimal", "numeric", "dec":
		return "decimal"
	case "char", "varchar", "text":
		return name
	case "binary", "varbinary", "blob":
		return name
	case "json", "date", "time", "datetime", "timestamp", "year", "uuid":
		return name
	default:
		return ""
	}
}

func parseFirstArrayTypeParam(params string) (int, bool) {
	first := strings.TrimSpace(strings.Split(params, ",")[0])
	if first == "" {
		return -1, false
	}
	width, err := strconv.Atoi(first)
	if err != nil {
		return -1, false
	}
	return width, true
}

func typedArrayElementsCompatible(spec typedArrayElementSpec, array bytejson.ByteJson) bool {
	for i := 0; i < array.GetElemCnt(); i++ {
		if !typedArrayElementCompatible(spec, array.GetArrayElem(i)) {
			return false
		}
	}
	return true
}

func typedArrayElementCompatible(spec typedArrayElementSpec, elem bytejson.ByteJson) bool {
	if elem.IsNull() {
		return true
	}

	switch spec.name {
	case "array":
		return elem.Type == bytejson.TpCodeArray && spec.nested != nil && typedArrayElementsCompatible(*spec.nested, elem)
	case "json":
		return true
	case "bool":
		return elem.Type == bytejson.TpCodeLiteral && elem.Data[0] != bytejson.LiteralNull
	case "tinyint":
		return jsonIntegerFits(elem, -128, 127, spec.unsigned, 255)
	case "smallint":
		return jsonIntegerFits(elem, -32768, 32767, spec.unsigned, 65535)
	case "mediumint", "int":
		return jsonIntegerFits(elem, -2147483648, 2147483647, spec.unsigned, 4294967295)
	case "bigint":
		return jsonIntegerFits(elem, -1<<63, 1<<63-1, spec.unsigned, ^uint64(0))
	case "float", "decimal":
		return jsonNumberCompatible(elem)
	case "char", "varchar":
		return elem.Type == bytejson.TpCodeString && jsonStringFitsWidth(elem, spec.width)
	case "text":
		return elem.Type == bytejson.TpCodeString
	case "binary", "varbinary":
		return (elem.Type == bytejson.TpCodeString || elem.Type == bytejson.TpCodeBlob || elem.Type == bytejson.TpCodeOpaque || elem.Type == bytejson.TpCodeBit) && jsonBinaryStringFitsWidth(elem, spec.width)
	case "blob":
		return elem.Type == bytejson.TpCodeString || elem.Type == bytejson.TpCodeBlob || elem.Type == bytejson.TpCodeOpaque || elem.Type == bytejson.TpCodeBit
	case "date":
		return elem.Type == bytejson.TpCodeDate || jsonStringParses(elem, func(s string) bool {
			_, err := types.ParseDateCast(s)
			return err == nil
		})
	case "time":
		return elem.Type == bytejson.TpCodeTime || jsonStringParses(elem, func(s string) bool {
			_, err := types.ParseTime(s, 6)
			return err == nil
		})
	case "datetime":
		return elem.Type == bytejson.TpCodeDatetime || elem.Type == bytejson.TpCodeDate || jsonStringParses(elem, func(s string) bool {
			_, err := types.ParseDatetime(s, 6)
			return err == nil
		})
	case "timestamp":
		return elem.Type == bytejson.TpCodeDatetime || jsonStringParses(elem, func(s string) bool {
			_, err := types.ParseTimestamp(time.UTC, s, 6)
			return err == nil
		})
	case "year":
		return jsonYearCompatible(elem)
	case "uuid":
		return jsonStringParses(elem, func(s string) bool {
			_, err := types.ParseUuid(s)
			return err == nil
		})
	default:
		return false
	}
}

func jsonIntegerFits(elem bytejson.ByteJson, signedMin, signedMax int64, unsigned bool, unsignedMax uint64) bool {
	switch elem.Type {
	case bytejson.TpCodeInt64:
		v := elem.GetInt64()
		if unsigned {
			return v >= 0 && uint64(v) <= unsignedMax
		}
		return v >= signedMin && v <= signedMax
	case bytejson.TpCodeUint64:
		v := elem.GetUint64()
		if unsigned {
			return v <= unsignedMax
		}
		return v <= uint64(signedMax)
	default:
		return false
	}
}

func jsonNumberCompatible(elem bytejson.ByteJson) bool {
	switch elem.Type {
	case bytejson.TpCodeInt64, bytejson.TpCodeUint64, bytejson.TpCodeFloat64, bytejson.TpCodeDecimal:
		return true
	default:
		return false
	}
}

func jsonStringFitsWidth(elem bytejson.ByteJson, width int) bool {
	if width < 0 {
		return true
	}
	return utf8.RuneCount(elem.GetString()) <= width
}

func jsonBinaryStringFitsWidth(elem bytejson.ByteJson, width int) bool {
	if width < 0 {
		return true
	}
	if length, ok := bytejson.BinaryJSONPayloadLen(elem); ok {
		return length <= width
	}
	s, err := elem.Unquote()
	if err != nil {
		return false
	}
	return len(s) <= width
}

func jsonStringParses(elem bytejson.ByteJson, parse func(string) bool) bool {
	if elem.Type != bytejson.TpCodeString {
		return false
	}
	s, err := elem.Unquote()
	return err == nil && parse(s)
}

func jsonYearCompatible(elem bytejson.ByteJson) bool {
	switch elem.Type {
	case bytejson.TpCodeInt64:
		return elem.GetInt64() >= 0 && elem.GetInt64() <= 9999
	case bytejson.TpCodeUint64:
		return elem.GetUint64() <= 9999
	case bytejson.TpCodeString:
		s, err := elem.Unquote()
		if err != nil {
			return false
		}
		year, err := strconv.ParseUint(s, 10, 16)
		return err == nil && year <= 9999
	default:
		return false
	}
}

// CastNanoToTimestamp returns timestamp string according to the nano
func CastNanoToTimestamp(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	nanos := vector.GenerateFunctionFixedTypeParameter[int64](ivecs[0])

	layout := "2006-01-02 15:04:05.999999999"
	for i := uint64(0); i < uint64(length); i++ {
		nano, null := nanos.GetValue(i)
		if null {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
		} else {
			t := time.Unix(0, nano).UTC()
			if err := rs.AppendBytes([]byte(t.Format(layout)), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// CastRangeValueUnit returns the value in hour unit according to the range value and unit
func CastRangeValueUnit(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, selectList *FunctionSelectList) error {
	return opBinaryFixedStrToFixedWithErrorCheck[uint8, int64](ivecs, result, proc, length,
		castRangevalueUnitToHourUnit, selectList)
}

func castRangevalueUnitToHourUnit(value uint8, unit string) (int64, error) {
	switch unit {
	case "h":
		return int64(value), nil
	case "d":
		return int64(value) * 24, nil
	case "mo":
		return int64(value) * 24 * 30, nil
	case "y":
		return int64(value) * 24 * 365, nil
	default:
		return -1, moerr.NewInvalidArgNoCtx("invalid pitr time unit %s", unit)
	}
}

func moLogtailAppliedTime(_ []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int, _ *FunctionSelectList) error {
	if remote, _ := proc.Ctx.Value(defines.RemoteRunContext{}).(bool); remote {
		return moerr.NewNotSupported(proc.Ctx, "mo_logtail_applied_time must run on the connection coordinator")
	}
	eng, ok := proc.Ctx.Value(defines.EngineKey{}).(engine.LogtailAdmissionWatermark)
	if !ok {
		return moerr.NewInternalError(proc.Ctx, "logtail apply watermark: storage engine is unavailable")
	}
	frontier, err := eng.LatestLogtailAdmissionTime(proc.Ctx)
	if err != nil {
		return err
	}
	value := []byte(frontier.DebugString())
	rs := vector.MustFunctionResult[types.Varlena](result)
	for i := 0; i < length; i++ {
		if err := rs.AppendBytes(value, false); err != nil {
			return err
		}
	}
	return nil
}
