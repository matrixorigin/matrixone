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
	"regexp"
	"slices"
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
) (err error) {

	useOldStr := GetUseOldImplVariable(proc)
	if useOldStr {
		// the old implement
		return MoTableSizeOld(iVecs, result, proc, length)
	}

	return MoTableSizeNew(iVecs, result, proc, length)
}

func MoTableRows(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
) (err error) {

	useOldStr := GetUseOldImplVariable(proc)
	if useOldStr {
		// the old implement
		return MoTableRowsOld(iVecs, result, proc, length)
	}

	return MoTableRowsNew(iVecs, result, proc, length)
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
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		ctx = defines.AttachAccountId(ctx, uint32(sysAccountID))
		defer cancel()

		sql = fmt.Sprintf(`
					select 
    					reldatabase_id, rel_id 
					from 
					    mo_catalog.mo_tables 
					where 
					    account_id = %d and reldatabase = '%s' and relname = '%s';`,
			meta.AccountId, meta.DbName, tblName)

		ctx = process.ContextWithWarningSink(ctx, proc.WarningSink)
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

// checkSubscribedIndexRelation resolves the published relation in the
// publisher's account using the executing statement's transaction. The
// subscription metadata gives IDs but not the relation kind, and an older
// index relation may have been renamed outside the reserved namespace.
func checkSubscribedIndexRelation(proc *process.Process, eng engine.Engine, txn client.TxnOperator, sub subscription) error {
	ctx := defines.AttachAccountId(proc.Ctx, uint32(sub.oriAccId))
	db, err := eng.Database(ctx, sub.oriDatabaseName, txn)
	if err != nil {
		return err
	}
	rel, err := db.Relation(ctx, sub.oriTableName, nil)
	if err != nil {
		return err
	}
	if rel.GetDBID(ctx) != sub.oriDatabaseId || rel.GetTableID(ctx) != sub.oriTableId {
		return moerr.NewInternalError(proc.Ctx, "subscription relation changed during statistics lookup")
	}
	return process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), rel.GetTableDef(ctx))
}

func MoTableSizeRowsHelper(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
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

			if err = process.CheckIndexRelationAccess(proc, tblName, "", 0); err != nil {
				return nil, nil, nil, err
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
				if err = checkSubscribedIndexRelation(proc, eng, txn, sub); err != nil {
					return nil, nil, nil, err
				}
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

				if err = process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), rel.GetTableDef(proc.Ctx)); err != nil {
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
		return fallback(iVecs, result, proc, length)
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
) (err error) {
	return MoTableSizeRowsHelper(iVecs, result, proc, length, &GetMoTableSizeFunc, MoTableSizeOld)
}

func MoTableRowsNew(
	iVecs []*vector.Vector,
	result vector.FunctionResultWrapper,
	proc *process.Process,
	length int,
) (err error) {
	return MoTableSizeRowsHelper(iVecs, result, proc, length, &GetMoTableRowsFunc, MoTableRowsOld)
}

//#endregion MoTableSizeRows New Implements

//#region MoTableSizeRows Old Implements

func MoTableRowsOld(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) (err error) {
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
			if err = process.CheckIndexRelationAccess(proc, tblStr, "", 0); err != nil {
				return err
			}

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
			if err = process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), rel.GetTableDef(foolCtx)); err != nil {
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

func MoTableSizeOld(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) (err error) {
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
			if err = process.CheckIndexRelationAccess(proc, tblStr, "", 0); err != nil {
				return err
			}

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
			if err = process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), rel.GetTableDef(foolCtx)); err != nil {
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
		if idef == nil {
			continue
		}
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
func MoTableColMax(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return moTableColMaxMinImpl("mo_table_col_max", ivecs, result, proc, length)
}

// MoTableColMax return the max value of the column
func MoTableColMin(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return moTableColMaxMinImpl("mo_table_col_min", ivecs, result, proc, length)
}

func moTableColMaxMinImpl(fnName string, parameters []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
		getValueFailed := false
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
			planner := rel.GetTableDef(ctx)
			if err = process.CheckIndexRelationDefinitionAccess(proc, rel.GetTableName(), planner); err != nil {
				return err
			}
			var attrs []*engine.Attribute
			source, ok := rel.(interface{ MaxAndMinValuesUsePlannerColumns() bool })
			usePlanner := planner != nil && ok && source.MaxAndMinValuesUsePlannerColumns()
			if !usePlanner {
				attrs, err = rel.TableColumns(ctx)
				if err != nil {
					return err
				}
			}
			ranges, err := rel.Ranges(ctx, engine.DefaultRangesParam)
			if err != nil {
				return err
			}

			if ranges.DataCnt() == 0 {
				getValueFailed = true
			} else if ranges.DataCnt() == 1 {
				first := ranges.GetBlockInfo(0)
				if first.IsMemBlk() {
					getValueFailed = true
				}
			} else {
				getValueFailed = true
				// BUG： if user delete the max or min value within the same txn, the result will be wrong.
				tValues, _, er := rel.MaxAndMinValues(ctx)
				if er != nil {
					return er
				}

				// BUG: if user drop the col and add it back with the same name within the same txn, the result will be wrong.
				var columnIndex int
				if usePlanner {
					columnIndex = plannerExtremaColumnIndex(planner.Cols, columnStr, len(tValues))
				} else {
					columnIndex = -1
					for j := range attrs[:min(len(attrs), len(tValues))] {
						if strings.EqualFold(attrs[j].Name, columnStr) {
							columnIndex = j
							break
						}
					}
				}
				if columnIndex >= 0 {
					strval := getValueInStr(tValues[columnIndex][minMaxIdx])
					if err = rs.AppendMustBytesValue(functionUtil.QuickStrToBytes(strval)); err != nil {
						return err
					}
					getValueFailed = false
				}
			}
			if getValueFailed {
				if appendErr := rs.AppendMustNullForBytesResult(); appendErr != nil {
					return appendErr
				}
			}
		}
	}
	return nil
}

// MaxAndMinValues omits the trailing physical row ID. Keep the planner's
// positions because hidden data columns still occupy slots in the result.
func plannerExtremaColumnIndex(cols []*plan.ColDef, name string, valueCount int) int {
	for i, col := range cols[:min(len(cols), valueCount)] {
		if strings.EqualFold(col.OriginName, name) {
			return i
		}
	}
	return -1
}

func getValueInStr(value any) string {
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
		return v.Format(0)
	case types.Decimal128:
		return v.Format(0)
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
		catalog.MODatabaseDefaults:    0,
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
		"mo_indexes":                  0,
		"mo_pubs":                     0,
		"mo_stages":                   0,
		"mo_snapshots":                0,
		"mo_pitr":                     0,
		catalog.MO_TABLE_STATS:        0,
		catalog.MO_MERGE_SETTINGS:     0,
		catalog.MO_BRANCH_METADATA:    0,
		catalog.MO_CCPR_LOG:           0,
		catalog.MO_CCPR_TABLES:        0,
		catalog.MO_CCPR_DBS:           0,

		catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME: 0,
		catalog.MO_FEATURE_LIMIT:                      0,
		catalog.MO_FEATURE_REGISTRY:                   0,
	}
)

// The binary comparison key is transient. Stored ENUM and index values remain ordinals.
func enumGeneralCIKey(args []*vector.Vector, result vector.FunctionResultWrapper, _ *process.Process, rows int) error {
	input := vector.GenerateFunctionStrParameter(args[0])
	out := vector.MustFunctionResult[types.Varlena](result)
	var scratch []byte
	for row := 0; row < rows; row++ {
		value, null := input.GetStrValue(uint64(row))
		scratch = scratch[:0]
		if !null {
			scratch = types.AppendEnumGeneralCIKey(scratch, bytes.TrimRight(value, " "))
		}
		if err := out.AppendBytes(scratch, null); err != nil {
			return err
		}
	}
	return nil
}

// The optional third argument is an explicit codec tag; two-argument plans
// always retain the legacy interpretation, even for framing-looking payloads.
type enumDomainParameter struct {
	payload  *vector.Vector
	encoding *vector.Vector
	constant bool
	ready    bool
	members  types.EnumMembers
	null     bool
}

func (p *enumDomainParameter) init(ivecs []*vector.Vector) {
	var encoding *vector.Vector
	if len(ivecs) >= 3 {
		encoding = ivecs[2]
	}
	p.initVectors(ivecs[0], encoding)
}

func (p *enumDomainParameter) initVectors(payload, encoding *vector.Vector) {
	*p = enumDomainParameter{
		payload: payload, encoding: encoding,
		constant: payload.IsConst() && (encoding == nil || encoding.IsConst()),
	}
}

func (p *enumDomainParameter) decode(row uint64) (types.EnumMembers, bool, error) {
	if p.payload.IsNull(row) {
		return nil, true, nil
	}
	var encoding int64
	if p.encoding != nil {
		if p.encoding.IsNull(row) {
			return nil, true, nil
		}
		encoding = vector.GetFixedAtNoTypeCheck[int64](p.encoding, int(row))
		if encoding < 0 || encoding > int64(types.EnumEncodingFramed) {
			return nil, false, moerr.NewInvalidInputNoCtxf("unsupported ENUM member encoding %d", encoding)
		}
	}
	members, err := types.DecodeEnumMembers(functionUtil.QuickBytesToStr(p.payload.GetBytesAt(int(row))), uint32(encoding))
	return members, false, err
}

func (p *enumDomainParameter) get(row uint64) (types.EnumMembers, bool, error) {
	if !p.constant {
		return p.decode(row)
	}
	if !p.ready {
		var err error
		p.members, p.null, err = p.decode(row)
		if err != nil {
			return nil, false, err
		}
		p.ready = true
	}
	return p.members, p.null, nil
}

// CastIndexToValue renders stored ordinals. Ordinal zero is the error member,
// distinct from a declared empty label at a nonzero ordinal.
func CastIndexToValue(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	var domain enumDomainParameter
	domain.init(ivecs)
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
	rows       int
	ready      bool
	domain     enumDomainParameter
	identities *vector.Vector
	constant   bool
	members    types.EnumMembers
	identity   uint32
	legacy     *enumValueIndex
	collated   *types.EnumCollatedIndex
	null       bool
}

func (t *enumAssignmentTarget) init(args []*vector.Vector, rows int) {
	t.rows = rows
	t.domain.init(args)
	t.constant = t.domain.constant
	if len(args) >= 4 {
		t.identities = args[3]
		t.constant = t.constant && args[3].IsConst()
	}
}

func (t *enumAssignmentTarget) decode(row uint64, rows int) error {
	members, null, err := t.domain.get(row)
	if err != nil {
		return err
	}
	t.null = null
	// An absent codec leaves the interpretation unknown and the conversion
	// NULL. A NULL member list with a known codec still validates its identity.
	if null && t.domain.encoding != nil && t.domain.encoding.IsNull(row) {
		return nil
	}
	var id int64
	if t.identities != nil {
		if t.identities.IsNull(row) {
			t.null = true
			return nil
		}
		id = vector.GetFixedAtNoTypeCheck[int64](t.identities, int(row))
		if id < 0 || id > int64(^uint32(0)) {
			return moerr.NewInvalidInputNoCtxf("unsupported ENUM collation %d", id)
		}
	}
	t.members, t.identity = members, uint32(id)
	if err := types.ValidateEnumCollation(t.identity); err != nil {
		return err
	}
	if !t.null && rows >= enumValueIndexMinRows && len(members) >= enumValueIndexMinLabels {
		if t.identity == types.EnumCollationLegacy {
			t.legacy = newEnumValueIndex(members)
		} else {
			t.collated, err = types.NewEnumCollatedIndex(members, t.identity)
		}
	}
	return err
}

func (t *enumAssignmentTarget) at(row uint64) error {
	if !t.constant {
		return t.decode(row, 1)
	}
	if !t.ready {
		if err := t.decode(row, t.rows); err != nil {
			return err
		}
		t.ready = true
	}
	return nil
}

func (t *enumAssignmentTarget) assign(proc *process.Process, warnings *process.WarningAccumulator, adjust bool, label string) (types.Enum, error) {
	var ordinal types.Enum
	var truncated bool
	var err error
	switch {
	case t.legacy != nil:
		ordinal, truncated, err = t.legacy.parse(label)
	case t.collated != nil:
		ordinal, truncated, err = t.collated.Parse(label)
	default:
		ordinal, truncated, err = t.members.Assign(label, t.identity)
	}
	if err == nil && truncated {
		err = recordEnumSetTruncation(proc, warnings, adjust, "ENUM", label)
	}
	return ordinal, err
}

func CastValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	var target enumAssignmentTarget
	target.init(ivecs, length)
	rs := vector.MustFunctionResult[types.Enum](result)
	values := vector.GenerateFunctionStrParameter(ivecs[1])
	adjust := allowEnumSetAdjustment(proc)
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := uint64(0); i < uint64(length); i++ {
		if ivecs[1].IsNull(i) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		if err := target.at(i); err != nil {
			return err
		}
		value, null := values.GetStrValue(i)
		null = null || target.null
		var ordinal types.Enum
		if !null {
			var err error
			ordinal, err = target.assign(proc, &warnings, adjust, functionUtil.QuickBytesToStr(value))
			if err != nil {
				return err
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// castRuntimeEnumAssignment fuses a SQL-authored label conversion with its
// assignment when a parameter or expression supplies source metadata.
func castRuntimeEnumAssignment(args []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	var source, target enumAssignmentTarget
	source.init(args[:4], length)
	target.init([]*vector.Vector{args[4], args[1], args[5], args[6]}, length)
	values := vector.GenerateFunctionStrParameter(args[1])
	rs := vector.MustFunctionResult[types.Enum](result)
	adjust := allowEnumSetAdjustment(proc)
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := uint64(0); i < uint64(length); i++ {
		label, null := values.GetStrValue(i)
		var ordinal types.Enum
		if !null {
			if err := source.at(i); err != nil {
				return err
			}
			if err := target.at(i); err != nil {
				return err
			}
			null = source.null || target.null
			if !null {
				var err error
				ordinal, err = source.assign(proc, &warnings, adjust, functionUtil.QuickBytesToStr(label))
				if err != nil {
					return err
				}
				if ordinal != 0 && (source.identity != target.identity || !slices.Equal(source.members, target.members)) {
					ordinal, err = target.assign(proc, &warnings, adjust, source.members[ordinal-1])
					if err != nil {
						return err
					}
				}
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// The typed overload takes target members, the source ordinal, target codec
// and collation, then source members and codec. Only nonzero ordinals have a
// source label. A corrupt source ordinal is a read error, even under IGNORE.
func castEnumToEnum(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	var target enumAssignmentTarget
	target.init(ivecs, length)
	var source enumDomainParameter
	source.initVectors(ivecs[4], ivecs[5])
	values := vector.GenerateFunctionFixedTypeParameter[types.Enum](ivecs[1])
	rs := vector.MustFunctionResult[types.Enum](result)
	// A schema copy must not turn a previously valid row into error ordinal
	// zero. Ordinary DML retains the session's warning and IGNORE semantics.
	adjust := allowEnumSetAdjustment(proc) && proc.Ctx.Value(defines.AlterCopyOpt{}) == nil
	var warnings process.WarningAccumulator
	defer warnings.Reset()
	for i := uint64(0); i < uint64(length); i++ {
		if ivecs[1].IsNull(i) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		if err := target.at(i); err != nil {
			return err
		}
		members, sourceNull, err := source.get(i)
		if err != nil {
			return err
		}
		value, null := values.GetValue(i)
		null = null || sourceNull || target.null
		var ordinal types.Enum
		if !null && value != 0 {
			label, err := members.Value(value)
			if err != nil {
				return err
			}
			ordinal, err = target.assign(proc, &warnings, adjust, label)
			if err != nil {
				return err
			}
		}
		if err := rs.Append(ordinal, null); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// EnumDisplayToIndex recovers an ordinal from a value rendered by the same
// ENUM domain. Exact bytes matter here: case-folded lookup can select another
// member and change the displayed result. An empty display without an empty
// member represents the error ordinal zero.
func EnumDisplayToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[types.Enum](result)
	var domain enumDomainParameter
	domain.init(ivecs)
	values := vector.GenerateFunctionStrParameter(ivecs[1])
	var exact map[string]types.Enum
	for i := uint64(0); i < uint64(length); i++ {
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
		if exact == nil && domain.constant && (length >= enumValueIndexMinRows && len(domain.members) >= enumValueIndexMinLabels) {
			exact = make(map[string]types.Enum, len(domain.members))
			for i, member := range domain.members {
				if _, exists := exact[member]; !exists {
					exact[member] = types.Enum(i + 1)
				}
			}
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

// Small batches and short definitions stay on ParseEnum's existing linear
// path: benchmarks show that hash/fold overhead does not amortize for fewer
// than eight labels, especially for numeric and case-insensitive inputs. The
// index is reserved for batches large enough to amortize both maps.
// enumValueIndex makes every label lookup O(1) after Unicode case folding. The
// exact map keeps the planner-generated display-to-index path allocation-free
// per row, while foldedIndexes preserves ParseEnum's case-insensitive behavior.
type enumValueIndex struct {
	values        []string
	exactIndexes  map[string]types.Enum
	foldedIndexes map[string]types.Enum
	// trimmedIndexes is non-nil only when a stored label has trailing spaces.
	trimmedIndexes map[string]types.Enum
}

func newEnumValueIndex(values []string) *enumValueIndex {
	if len(values) > types.MaxEnumLen {
		return nil
	}
	index := &enumValueIndex{
		values:        values,
		exactIndexes:  make(map[string]types.Enum, len(values)),
		foldedIndexes: make(map[string]types.Enum, len(values)),
	}
	for i, value := range values {
		foldKey := commonutil.EqualFoldKey(value)
		firstIndex, ok := index.foldedIndexes[foldKey]
		if !ok {
			firstIndex = types.Enum(i + 1)
			index.foldedIndexes[foldKey] = firstIndex
		}
		index.exactIndexes[value] = firstIndex
		if strings.HasSuffix(value, " ") && index.trimmedIndexes == nil {
			// Only definitions stored before CREATE-time trimming carry
			// padded labels; ordinary domains skip the trimmed-label map.
			index.trimmedIndexes = make(map[string]types.Enum, len(values))
		}
	}
	if index.trimmedIndexes != nil {
		for i, value := range values {
			key := commonutil.EqualFoldKey(strings.TrimRight(value, " "))
			if _, ok := index.trimmedIndexes[key]; !ok {
				index.trimmedIndexes[key] = types.Enum(i + 1)
			}
		}
	}
	return index
}

// parse follows types.ParseEnum precedence: raw labels first, then the value
// without trailing spaces, then padded stored labels compared trimmed.
func (index *enumValueIndex) parse(value string) (types.Enum, bool, error) {
	if enumIndex := index.lookupRaw(value); enumIndex != 0 {
		return enumIndex, false, nil
	}
	trimmed := strings.TrimRight(value, " ")
	if trimmed != value {
		if enumIndex := index.lookupRaw(trimmed); enumIndex != 0 {
			return enumIndex, false, nil
		}
	}
	if index.trimmedIndexes != nil {
		if enumIndex := index.trimmedIndexes[commonutil.EqualFoldKey(trimmed)]; enumIndex != 0 {
			return enumIndex, false, nil
		}
	}
	return types.ParseEnumNumericText(trimmed, len(index.values))
}

func (index *enumValueIndex) lookupRaw(value string) types.Enum {
	if enumIndex := index.exactIndexes[value]; enumIndex != 0 {
		return enumIndex
	}
	return index.foldedIndexes[commonutil.EqualFoldKey(value)]
}

// enum("a","b","c") -> CastIndexValueToIndex(1) -> 1
// CastIndexValueToIndex returns enum type index according to the index value
func CastIndexValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return castIntegerToEnum[uint16](ivecs, result, proc, length)
}

func castIntegerToEnum[T uint16 | uint64 | int64](ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[types.Enum](result)
	var domain enumDomainParameter
	domain.init(ivecs)
	enumIndexValues := vector.GenerateFunctionFixedTypeParameter[T](ivecs[1])
	allowAdjustment := allowEnumSetAdjustment(proc)
	var warnings process.WarningAccumulator
	defer warnings.Reset()

	for i := uint64(0); i < uint64(length); i++ {
		if ivecs[1].IsNull(i) {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}
		members, typeEnumNull, err := domain.get(i)
		if err != nil {
			return err
		}
		enumValueIndex, enumValNull := enumIndexValues.GetValue(i)
		if typeEnumNull || enumValNull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
		} else {
			index := types.Enum(enumValueIndex)
			truncated := enumValueIndex == 0 || uint64(enumValueIndex) > uint64(len(members))
			if truncated {
				index = 0
			}
			if truncated {
				if err := recordEnumSetTruncation(proc, &warnings, allowAdjustment, "ENUM", enumValueIndex); err != nil {
					return err
				}
			}

			if err = rs.Append(index, false); err != nil {
				return err
			}
		}
	}
	warnings.Flush(proc)
	return nil
}

// set("a","b","c") -> CastSetIndexToValue(3) -> "a,b"
func CastSetIndexToValue(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[types.Varlena](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	indexes := vector.GenerateFunctionFixedTypeParameter[uint64](ivecs[1])

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		indexVal, indexNull := indexes.GetValue(i)
		if typeSetNull || indexNull {
			if err := rs.AppendBytes(nil, true); err != nil {
				return err
			}
			continue
		}

		setValue, err := types.ParseSetIndex(functionUtil.QuickBytesToStr(typeSet), indexVal)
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
func CastSetValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[uint64](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	setValues := vector.GenerateFunctionStrParameter(ivecs[1])
	allowAdjustment := allowEnumSetAdjustment(proc)
	var warnings process.WarningAccumulator
	defer warnings.Reset()

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		setValue, setValueNull := setValues.GetStrValue(i)
		if typeSetNull || setValueNull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}

		input := functionUtil.QuickBytesToStr(setValue)
		index, truncated, err := types.ParseSetAssignment(functionUtil.QuickBytesToStr(typeSet), input)
		if err != nil {
			return err
		}
		if truncated {
			if err := recordEnumSetTruncation(proc, &warnings, allowAdjustment, "SET", input); err != nil {
				return err
			}
		}
		if err = rs.Append(index, false); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

func statementIgnore(proc *process.Process) bool {
	return proc != nil && proc.Base != nil && proc.GetStmtProfile().GetStatementIgnore()
}

func allowEnumSetAdjustment(proc *process.Process) bool {
	return proc != nil && proc.Base != nil && (statementIgnore(proc) || !isStrictSqlMode(proc))
}

func recordEnumSetTruncation(proc *process.Process, warnings *process.WarningAccumulator, allowAdjustment bool, typ string, value any) error {
	if allowAdjustment {
		if warnings.Total == 0 {
			warnings.SetWarningRetentionForProcess(proc)
		}
		if !warnings.NeedsDiagnostic() {
			warnings.AddCount()
			return nil
		}
	}
	text, ok := value.(string)
	if !ok {
		text = fmt.Sprint(value)
	}
	// BoundWarningMessage caps bytes, clips at UTF-8 boundaries and clones
	// borrowed input so a retained diagnostic cannot pin a large source vector.
	message := fmt.Sprintf("Data truncated for %s value: '%s'", typ, process.BoundWarningMessage(text, 128))
	if allowAdjustment {
		warnings.Add(moerr.WARN_DATA_TRUNCATED, message)
		return nil
	}
	ctx := moerr.Context()
	if proc != nil && proc.Ctx != nil {
		ctx = proc.Ctx
	}
	return moerr.NewEnumSetValueTruncated(ctx, message)
}

// set("a","b","c") -> CastSetIndexValueToIndex(3) -> 3
func CastSetIndexValueToIndex(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return castIntegerToSet[uint64](ivecs, result, proc, length)
}

func castIntegerToSet[T uint64 | int64](ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	rs := vector.MustFunctionResult[uint64](result)
	typeSets := vector.GenerateFunctionStrParameter(ivecs[0])
	setIndexValues := vector.GenerateFunctionFixedTypeParameter[T](ivecs[1])
	allowAdjustment := allowEnumSetAdjustment(proc)
	var warnings process.WarningAccumulator
	defer warnings.Reset()

	for i := uint64(0); i < uint64(length); i++ {
		typeSet, typeSetNull := typeSets.GetStrValue(i)
		setIndexValue, setIndexNull := setIndexValues.GetValue(i)
		if typeSetNull || setIndexNull {
			if err := rs.Append(0, true); err != nil {
				return err
			}
			continue
		}

		bitmap, err := types.SetValidBitmap(functionUtil.QuickBytesToStr(typeSet))
		if err != nil {
			return err
		}
		index := uint64(setIndexValue) & bitmap
		if index != uint64(setIndexValue) {
			if err := recordEnumSetTruncation(proc, &warnings, allowAdjustment, "SET", setIndexValue); err != nil {
				return err
			}
		}
		if err = rs.Append(index, false); err != nil {
			return err
		}
	}
	warnings.Flush(proc)
	return nil
}

// CastGeometryToSubtype validates a geometry value against a column's subtype
// constraint and normalizes the stored bytes to bare WKB. The first argument is
// the column subtype name (e.g. "POINT", or empty for a generic GEOMETRY
// column); SRID is enforced at bind time from the value/column types, not here,
// because the WKB payload does not carry an SRID.
func CastGeometryToSubtype(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
	})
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
		return encodeGeometryPayloadFloat32(wkt)
	}
	return encodeGeometryPayload(wkt, 0, false), nil
}

func CastJsonToArray(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
	})
}

type typedArrayElementSpec struct {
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
	return typedArrayElementSpec{name: "array", nested: &elem}, nil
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

	spec := typedArrayElementSpec{name: normalizeTypedArrayElementName(name), width: -1, unsigned: unsigned}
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
	first, _, _ := strings.Cut(params, ",")
	first = strings.TrimSpace(first)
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
	case "mediumint":
		return jsonIntegerFits(elem, -1<<23, 1<<23-1, spec.unsigned, 1<<24-1)
	case "int":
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
func CastNanoToTimestamp(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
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
func CastRangeValueUnit(ivecs []*vector.Vector, result vector.FunctionResultWrapper, proc *process.Process, length int) error {
	return opBinaryFixedStrToFixedWithErrorCheck[uint8, int64](ivecs, result, proc, length,
		castRangevalueUnitToHourUnit)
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
