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
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"reflect"
	gotrace "runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/pubsub"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	commonutil "github.com/matrixorigin/matrixone/pkg/common/util"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/constant"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/models"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/explain"
	"github.com/matrixorigin/matrixone/pkg/sql/schedule"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	txnTrace "github.com/matrixorigin/matrixone/pkg/txn/trace"
	"github.com/matrixorigin/matrixone/pkg/util"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
	"github.com/matrixorigin/matrixone/pkg/util/metric"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/route"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const schedulingPreviewTimeout = 100 * time.Millisecond

func createDropDatabaseErrorInfo() string {
	return "CREATE/DROP of database is not supported in transactions"
}

func onlyCreateStatementErrorInfo() string {
	return "Only CREATE of DDL is supported in transactions"
}

func administrativeCommandIsUnsupportedInTxnErrorInfo() string {
	return "administrative command is unsupported in transactions"
}

func unclassifiedStatementInUncommittedTxnErrorInfo() string {
	return "unclassified statement appears in uncommitted transaction"
}

func dataBranchMergePickTxnErrorInfo() string {
	return "DATA BRANCH MERGE/PICK is not supported in transactions"
}

func dataBranchMergeTxnNotAllowed(ses *Session) bool {
	return ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT) &&
		!ses.proc.GetTxnOperator().TxnOptions().ByBegin
}

func dataBranchPickTxnNotAllowed(ses *Session) bool {
	return ses.GetTxnHandler().InMultiStmtTransactionMode() ||
		ses.proc.GetTxnOperator().TxnOptions().ByBegin
}

func writeWriteConflictsErrorInfo() string {
	return "Write conflicts detected. Previous transaction need to be aborted."
}

const (
	prefixPrepareStmtName       = "__mo_stmt_id"
	prefixPrepareStmtSessionVar = "__mo_stmt_var"
)

func getPrepareStmtName(stmtID uint32) string {
	var buf [32]byte
	b := append(buf[:0], prefixPrepareStmtName...)
	b = append(b, '_')
	b = strconv.AppendUint(b, uint64(stmtID), 10)
	return string(b)
}

func parsePrepareStmtID(s string) uint32 {
	if strings.HasPrefix(s, prefixPrepareStmtName) {
		ss := strings.Split(s, "_")
		v, err := strconv.ParseUint(ss[len(ss)-1], 10, 64)
		if err != nil {
			return 0
		}
		return uint32(v)
	}
	return 0
}

func GetPrepareStmtID(ctx context.Context, name string) (int, error) {
	idx := len(prefixPrepareStmtName) + 1
	if idx >= len(name) {
		return -1, moerr.NewInternalError(ctx, "can not get Prepare stmtID")
	}
	return strconv.Atoi(name[idx:])
}

func transferSessionConnType2StatisticConnType(c ConnType) statistic.ConnType {
	switch c {
	case ConnTypeUnset:
		return statistic.ConnTypeUnknown
	case ConnTypeInternal:
		return statistic.ConnTypeInternal
	case ConnTypeExternal:
		return statistic.ConnTypeExternal
	default:
		panic("unknown connection type")
	}
}

func transferSessionConnType2ResourceConnType(c ConnType) resource.ConnType {
	switch c {
	case ConnTypeInternal:
		return resource.ConnInternal
	case ConnTypeExternal:
		return resource.ConnExternal
	default:
		return resource.ConnUnknown
	}
}

var RecordStatement = func(ctx context.Context, ses *Session, proc *process.Process, cw ComputationWrapper, envBegin time.Time, envStmt, sqlType string, useEnv bool) (context.Context, error) {
	// set StatementID
	var stmID uuid.UUID
	var statement tree.Statement = nil
	envStmt = redactUserSQLForLogging(ses, envStmt)
	text := envStmt
	if cw != nil {
		copy(stmID[:], cw.GetUUID())
		statement = cw.GetAst()
		envStmt = redactStatementTextForLogging(statement, envStmt)

		ses.ast = statement
		binExec, prepareName := cw.BinaryExecute()
		execSql := makeExecuteSql(ctx, ses, statement, binExec, prepareName)
		text = envStmt
		if len(execSql) != 0 {
			text += " // " + execSql
		}
		// Same-session derived SQL is implementation work of the client command.
		if !ses.IsDerivedStmt() {
			ses.setProcessListInfo(text)
		}
	} else {
		u, _ := util.FastUuid()
		stmID = uuid.UUID(u)
	}
	text = commonutil.Abbreviate(text, int(getPu(ses.GetService()).SV.LengthOfQueryPrinted))
	ses.SetStmtId(stmID)
	stmtTyp := getStatementType(statement).GetStatementType()
	queryTyp := getStatementType(statement).GetQueryType()
	ses.SetStmtType(stmtTyp)
	ses.SetQueryType(queryTyp)
	ses.SetSqlSourceType(sqlType)
	ses.SetSqlOfStmt(text)
	if proc != nil {
		// RecordStatement mutates the session profile in place; refresh the
		// process view so statement-dependent cached decisions are recomputed.
		proc.SetStmtProfile(&ses.stmtProfile)
	}
	ses.stmtProfile.SetStatementRuntimeProfile(stmtTyp, queryTyp, isIgnoreStatement(statement))

	//note: txn id here may be empty
	// add by #9907, set the result of last_query_id(), this will pass those isCmdFieldListSql() from client.
	// fixme: this op leads all internal/background executor got NULL result if call last_query_id().
	if sqlType != constant.InternalSql {
		ses.pushQueryId(types.Uuid(stmID).String())
	}

	// -------------------------------------
	// Gen StatementInfo
	// -------------------------------------

	if !motrace.GetTracerProvider().IsEnable() {
		return ctx, nil
	}
	if sqlType == constant.InternalSql && envStmt == "" {
		// case: exec `set @ t= 2;` will trigger an internal query with the same session, like: `select 2 from dual`
		// ignore internal EMPTY query.
		return ctx, nil
	}
	// A same-session derived statement is implementation work of the visible
	// client statement. Keep its independent StatsInfo, but share the existing
	// resource root and StatementInfo lifecycle instead of replacing either.
	if ses.IsDerivedStmt() && resource.RootFromContext(ctx) != nil {
		return ctx, nil
	}

	// Only a StatementInfo owns and closes the statement memory epoch. Create
	// the root and epoch after every path that deliberately skips recording.
	root := resource.NewRoot(transferSessionConnType2ResourceConnType(ses.connType))
	ctx = resource.ContextWithRoot(ctx, root)
	var resourceMPeakEpoch *mpool.ResourcePeakEpoch
	if proc != nil {
		pool := proc.Mp()
		if pool != nil {
			resourceMPeakEpoch = pool.StartResourcePeakEpoch()
		}
		root.SetMemoryPeakPreview(func() (uint64, bool) {
			if pool == nil || resourceMPeakEpoch == nil {
				return 0, false
			}
			return pool.ResourcePeakLiveBytes(resourceMPeakEpoch)
		})
	}

	tenant := ses.GetTenantInfo()
	if tenant == nil {
		tenant, _ = GetTenantInfo(ctx, "internal") // pls task care of mce.GetDoQueryFunc() call case.
	}
	stm := motrace.NewStatementInfo()
	// set TransactionID
	var txn TxnOperator
	var err error
	// fixme: use ses.GetTxnId to simple.
	if handler := ses.GetTxnHandler(); handler.InActiveTxn() {
		txn = handler.GetTxn()
		if err != nil {
			return nil, err
		}
		stm.SetTxnID(txn.Txn().ID)
	}
	// set SessionID
	copy(stm.SessionID[:], ses.GetUUID())
	copy(stm.StatementID[:], stmID[:])
	requestAt := envBegin
	if !useEnv {
		requestAt = time.Now()
	}

	stm.ConnectionId = ses.GetConnectionID()
	stm.Account = tenant.GetTenant()
	stm.AccountID = tenant.GetTenantID()
	stm.RoleId = tenant.GetDefaultRoleID()
	//stm.RoleId = proc.GetSessionInfo().RoleId
	stm.User = tenant.GetUser()
	stm.Host = ses.respr.GetStr(PEER)
	stm.Database = ses.respr.GetStr(DBNAME)
	stm.StatementFingerprint = "" // fixme= (Reserved)
	stm.StatementTag = ""         // fixme= (Reserved)
	stm.SqlSourceType = sqlType
	stm.RequestAt = requestAt
	stm.StatementType = getStatementType(statement).GetStatementType()
	stm.QueryType = getStatementType(statement).GetQueryType()
	stm.ConnType = transferSessionConnType2StatisticConnType(ses.connType)
	stm.SetResourceRoot(root)
	// Direct MySQL connections leave connType unset. Client ownership comes
	// from the routine, independently of the proxy's connection-class flag.
	if sqlType != constant.InternalSql && !ses.IsDerivedStmt() && ses.GetFromRealUser() && !ses.GetIsInternal() {
		if rm := ses.getRoutineManager(); rm != nil {
			stm.SetLockReadLimiter(rm.lockReadLimiter)
		}
	}
	if proc != nil {
		stm.SetResourceMemoryPoolEpoch(proc.Mp(), resourceMPeakEpoch)
	}
	if sqlType == constant.InternalSql && isCmdFieldListSql(envStmt) {
		// fix original issue #8165
		stm.User = ""
	}
	if ses.disableAgg {
		stm.DisableAgg()
	}
	// RecordStatementSql need to be the last calling before Report
	stm.RecordStatementSql(text, envStmt)
	stm.Report(ctx) // pls keep it simple: Only call Report twice at most.
	ses.SetTStmt(stm)

	return ctx, nil
}

func redactUserSQLForLogging(ses *Session, text string) string {
	if !mysql.ContainsIdentified(text) {
		return text
	}
	return mysql.RedactAccountPasswords(text, mysql.ParseSQLModeFlags(sessionSQLModeForParser(ses)))
}

func redactStatementTextForLogging(statement tree.Statement, text string) string {
	switch stmt := statement.(type) {
	case *tree.CreateIcebergCatalog, *tree.AlterIcebergCatalog,
		*tree.CreateMongoDBConnection, *tree.AlterMongoDBConnection:
		return tree.String(statement, dialect.MYSQL)
	case *tree.CreateTable:
		// A datastream external table's WITH options may carry an 'apikey'
		// secret, and an ESQL/SQL foreign table's inline 'config' carries
		// credentials; re-rendering the AST redacts them
		// (DataStreamOption.Format / ForeignTableOption.Format), so the raw
		// CREATE text never reaches statement logging.
		if stmt.DataStreamParam != nil || stmt.ForeignParam != nil || stmt.KafkaParam != nil {
			return tree.String(statement, dialect.MYSQL)
		}
		return text
	default:
		return text
	}
}

func isIgnoreStatement(statement tree.Statement) bool {
	return compile.StatementIgnoresErrors(statement)
}

func refreshProcessStmtProfileForPreparedStmt(proc *process.Process, statement tree.Statement) {
	compile.BindStatementRuntimeProfile(proc, statement)
}

var RecordParseErrorStatement = func(ctx context.Context, ses *Session, proc *process.Process, envBegin time.Time,
	envStmt []string, sqlTypes []string, err error) (context.Context, error) {
	retErr := moerr.NewParseError(ctx, err.Error())
	/*
		!!!NOTE: the sql may be empty string.
		So, the sqlTypes may be empty slice.
	*/
	sqlType := ""
	if len(sqlTypes) > 0 {
		sqlType = sqlTypes[0]
	} else {
		sqlType = constant.ExternSql
	}
	finishParseError := func(last bool) {
		if last && ses.deferStatementCompletion(retErr) {
			return
		}
		if ses.tStmt != nil {
			ses.tStmt.EndStatement(ctx, retErr, 0, 0, 0)
		}
		ses.SetTStmt(nil)
	}
	if len(envStmt) > 0 {
		for i, sql := range envStmt {
			sqlType = constant.ExternSql
			if i < len(sqlTypes) {
				sqlType = sqlTypes[i]
			}
			ctx, err = RecordStatement(ctx, ses, proc, nil, envBegin, sql, sqlType, true)
			if err != nil {
				return nil, err
			}
			finishParseError(i == len(envStmt)-1)
		}
	} else {
		ctx, err = RecordStatement(ctx, ses, proc, nil, envBegin, "", sqlType, true)
		if err != nil {
			return nil, err
		}
		finishParseError(true)
	}

	tenant := ses.GetTenantInfo()
	if tenant == nil {
		tenant, _ = GetTenantInfo(ctx, "internal")
	}
	incStatementErrorsCounter(tenant.GetTenant(), tenant.GetTenantID(), nil)
	return ctx, nil
}

// RecordStatementTxnID record txnID after TxnBegin or Compile(autocommit=1)
var RecordStatementTxnID = func(ctx context.Context, fses FeSession) error {
	var ses *Session
	var ok bool
	if ses, ok = fses.(*Session); !ok {
		return nil
	}
	var txn TxnOperator
	var err error
	if ses == nil {
		return nil
	}

	if stm := ses.tStmt; stm != nil && stm.IsZeroTxnID() {
		if handler := ses.GetTxnHandler(); handler.InActiveTxn() {
			// simplify the logic of TxnOperator. refer to https://github.com/matrixorigin/matrixone/pull/13436#pullrequestreview-1779063200
			txn = handler.GetTxn()
			if err != nil {
				return err
			}
			stm.SetTxnID(txn.Txn().ID)
			ses.SetTxnId(txn.Txn().ID)
		}
		// simplify the logic of query's CollectionTxnOperator. refer to https://github.com/matrixorigin/matrixone/pull/13625
		// only call at the beginning / or the end of query's life-cycle.
		// stm.Report(ctx)
	}

	// set frontend statement's txn-id
	if upSes := ses.upstream; upSes != nil && upSes.tStmt != nil && upSes.tStmt.IsZeroTxnID() /* not record txn-id */ {
		// background session has valid txn
		if handler := ses.GetTxnHandler(); handler.InActiveTxn() {
			txn = handler.GetTxn()
			if err != nil {
				return err
			}
			// set upstream (the frontend session) statement's txn-id
			// PS: only skip ONE txn
			if stmt := upSes.tStmt; stmt.NeedSkipTxn() /* normally set by determineUserHasPrivilegeSet */ {
				// need to skip the whole txn, so it records the skipped txn-id
				stmt.SetSkipTxn(false)
				stmt.SetSkipTxnId(txn.Txn().ID)
			} else if txnId := txn.Txn().ID; !stmt.SkipTxnId(txnId) {
				upSes.tStmt.SetTxnID(txnId)
			}
		}
	}
	return nil
}

func handleShowTableStatus(ses *Session, execCtx *ExecCtx, stmt *tree.ShowTableStatus) error {
	var db engine.Database
	var err error

	txnOp := ses.GetTxnHandler().GetTxn()
	ctx := execCtx.reqCtx

	bh := ses.GetShareTxnBackgroundExec(ctx, false)
	defer bh.Close()

	subMeta, err := getSubscriptionMeta(ctx, stmt.DbName, ses, txnOp, bh)
	if err != nil {
		return err
	}

	dbName := stmt.DbName
	if subMeta != nil {
		if subMeta.QueryDefinition != "" {
			// There are no source statistics or physical relations in this
			// namespace. The planner's physical table-status query is empty.
			return nil
		}
		dbName = subMeta.DbName
		ctx = context.WithValue(ctx, defines.TenantIDKey{}, uint32(subMeta.AccountId))
	}

	if db, err = ses.GetTxnHandler().GetStorage().Database(ctx, dbName, txnOp); err != nil {
		return err
	}

	getRoleName := func(roleId uint32) (roleName any, err error) {
		accountId, err := defines.GetAccountId(ctx)
		if err != nil {
			return
		}

		if accountId != sysAccountID && roleId == moAdminRoleID {
			roleName = accountAdminRoleName
			return
		}

		sql := getSqlForRoleNameOfRoleId(int64(roleId))

		var rets []ExecResult
		if rets, err = executeSQLInBackgroundSession(ctx, bh, sql); err != nil {
			return "", err
		}

		if !execResultArrayHasData(rets) {
			return nil, moerr.NewInternalError(ctx, "get role name failed")
		}
		return rets[0].GetString(ctx, 0, 0)
	}

	needRowsAndSizeTableTypes := []string{catalog.SystemOrdinaryRel, catalog.SystemMaterializedRel}

	// The stats cache in 4.2 interpolates names into its write SQL. Read the
	// relation directly when its name needs SQL literal escaping.
	directStats := func(name string) bool {
		return strings.ContainsAny(dbName, "'\\") || strings.ContainsAny(name, "'\\")
	}

	getTableStats := func(tblNames []string) (rows, sizes map[string]int64, err error) {
		rows = make(map[string]int64, len(tblNames))
		sizes = make(map[string]int64, len(tblNames))
		cachedNames := make([]string, 0, len(tblNames))
		for _, name := range tblNames {
			if !directStats(name) {
				cachedNames = append(cachedNames, name)
				continue
			}
			rel, readErr := db.Relation(ctx, name, nil)
			if readErr != nil {
				return nil, nil, readErr
			}
			rowCount, readErr := rel.Rows(ctx)
			if readErr != nil {
				return nil, nil, readErr
			}
			size, readErr := rel.Size(ctx, disttae.AllColumns)
			if readErr != nil {
				return nil, nil, readErr
			}
			rows[name], sizes[name] = int64(rowCount), int64(size)
		}
		if len(cachedNames) == 0 {
			return
		}

		// set session variable
		if err = ses.SetSessionSysVar(ctx, "mo_table_stats.force_update", "yes"); err != nil {
			return
		}
		defer func() {
			_ = ses.SetSessionSysVar(ctx, "mo_table_stats.force_update", "no")
		}()

		sqlBuilder := strings.Builder{}
		sqlBuilder.WriteString("select tbl, mo_table_rows(db, tbl), mo_table_size(db, tbl) from (values ")
		for i, tblName := range cachedNames {
			if i != 0 {
				sqlBuilder.WriteString(", ")
			}
			sqlBuilder.WriteString(fmt.Sprintf("row(%s, %s)", sqlquote.String(dbName), sqlquote.String(tblName)))
		}
		sqlBuilder.WriteString(") as tmp(db, tbl)")

		// get table stats
		var rets []ExecResult
		if rets, err = ExeSqlInBgSes(ctx, bh, sqlBuilder.String()); err != nil {
			return
		}

		var tblName string
		for _, result := range rets {
			for i := uint64(0); i < result.GetRowCount(); i++ {
				if tblName, err = result.GetString(ctx, i, 0); err != nil {
					return
				}
				if rows[tblName], err = result.GetInt64(ctx, i, 1); err != nil {
					return
				}
				if sizes[tblName], err = result.GetInt64(ctx, i, 2); err != nil {
					return
				}
			}
		}
		return
	}

	getIndexSizes := func(indexTableNames []string) (map[string]int64, error) {
		sizes := make(map[string]int64, len(indexTableNames))
		cachedNames := make([]string, 0, len(indexTableNames))
		for _, name := range indexTableNames {
			if !directStats(name) {
				cachedNames = append(cachedNames, name)
				continue
			}
			rel, err := db.Relation(ctx, name, nil)
			if err != nil {
				return nil, err
			}
			size, err := rel.Size(ctx, disttae.AllColumns)
			if err != nil {
				return nil, err
			}
			sizes[name] = int64(size)
		}
		if len(cachedNames) == 0 {
			return sizes, nil
		}
		sqlBuilder := strings.Builder{}
		sqlBuilder.WriteString("select tbl, mo_table_size(db, tbl) from (values ")
		for i, tblName := range cachedNames {
			if i != 0 {
				sqlBuilder.WriteString(", ")
			}
			sqlBuilder.WriteString(fmt.Sprintf("row(%s, %s)", sqlquote.String(dbName), sqlquote.String(tblName)))
		}
		sqlBuilder.WriteString(") as tmp(db, tbl)")
		rets, err := ExeSqlInBgSes(ctx, bh, sqlBuilder.String())
		if err != nil {
			return nil, err
		}
		var tblName string
		for _, result := range rets {
			for r := uint64(0); r < result.GetRowCount(); r++ {
				if tblName, err = result.GetString(ctx, r, 0); err != nil {
					return nil, err
				}
				if sizes[tblName], err = result.GetInt64(ctx, r, 1); err != nil {
					return nil, err
				}
			}
		}
		return sizes, nil
	}

	// For some system tables (for example `system.statement_info`), tenant queries
	// are rewritten to sys account with account-level filtering. mo_table_rows/size
	// does not reflect that rewritten visibility in all cases, so fallback to
	// count(*) for Rows when mo_table_rows is empty/zero to keep SHOW TABLE STATUS
	// consistent with SELECT semantics without paying the extra cost when stats are
	// already populated.
	getSpecialTableRows := func(tblNames []string, tableRows map[string]int64) (map[string]int64, error) {
		rows := make(map[string]int64)
		if len(tblNames) == 0 {
			return rows, nil
		}
		accountId, err := defines.GetAccountId(ctx)
		if err != nil {
			return nil, err
		}
		if accountId == sysAccountID {
			return rows, nil
		}

		escapeIdent := func(name string) string {
			return strings.ReplaceAll(name, "`", "``")
		}

		for _, tblName := range tblNames {
			if !ShouldSwitchToSysAccount(dbName, tblName) {
				continue
			}
			if currentRows, ok := tableRows[tblName]; ok && currentRows > 0 {
				continue
			}
			sql := fmt.Sprintf("select count(*) from `%s`.`%s`", escapeIdent(dbName), escapeIdent(tblName))
			rets, err := ExeSqlInBgSes(ctx, bh, sql)
			if err != nil {
				return nil, err
			}
			if !execResultArrayHasData(rets) {
				continue
			}
			cnt, err := rets[0].GetInt64(ctx, 0, 0)
			if err != nil {
				return nil, err
			}
			rows[tblName] = cnt
		}

		return rows, nil
	}

	var tblNames []string
	var tblIdxes []int
	// baseTable -> index table names (secondary/unique only), for Index_length
	type baseIndexPair struct{ base, index string }
	var baseIndexPairs []baseIndexPair
	indexTableSet := make(map[string]struct{})

	mrs := ses.GetMysqlResultSet()
	for i, row := range ses.data {
		tableName := string(row[0].([]byte))
		// check if the table is in the subscription meta
		if subMeta != nil && !pubsub.InSubMetaTables(subMeta, tableName) {
			continue
		}

		r, err := db.Relation(ctx, tableName, nil)
		if err != nil {
			return err
		}

		tableDef := r.GetTableDef(ctx)
		isView := tableDef.TableType == catalog.SystemViewRel
		if subMeta != nil && isView {
			// Published view status rows already had their final values when
			// the SHOW predicate ran. Only legacy rows need decoration below.
			mrs.AddRow(row)
			continue
		}
		if !isView && len(row) > showTableStatusCollationIdx {
			if col := showTableStatusCollation(ctx, tableDef); col != "" {
				row[showTableStatusCollationIdx] = col
			}
		}
		if slices.Contains(needRowsAndSizeTableTypes, tableDef.TableType) {
			tblNames = append(tblNames, tableName)
			tblIdxes = append(tblIdxes, i)
			for _, idx := range tableDef.GetIndexes() {
				itn := idx.GetIndexTableName()
				if strings.HasPrefix(itn, catalog.UniqueIndexTableNamePrefix) || strings.HasPrefix(itn, catalog.SecondaryIndexTableNamePrefix) {
					baseIndexPairs = append(baseIndexPairs, baseIndexPair{tableName, itn})
					indexTableSet[itn] = struct{}{}
				}
			}
		} else if isView {
			for i := 0; i < 16; i++ {
				// only remain name and created_time
				if i == 0 || i == 10 {
					continue
				}
				row[i] = nil
			}
			// comment
			row[16] = "VIEW"
		}
		roleId := row[17].(uint32)
		// role name
		if tableName == catalog.MO_DATABASE || tableName == catalog.MO_TABLES || tableName == catalog.MO_COLUMNS {
			row[18] = moAdminRoleName
		} else {
			if row[18], err = getRoleName(roleId); err != nil {
				return err
			}
		}
		mrs.AddRow(row)
	}

	// calculate table row and size
	rows, sizes, err := getTableStats(tblNames)
	if err != nil {
		return err
	}
	specialRows, err := getSpecialTableRows(tblNames, rows)
	if err != nil {
		return err
	}

	indexLengths := make(map[string]int64, len(tblNames))
	if len(indexTableSet) > 0 {
		indexTableNames := make([]string, 0, len(indexTableSet))
		for k := range indexTableSet {
			indexTableNames = append(indexTableNames, k)
		}
		indexSizes, err := getIndexSizes(indexTableNames)
		if err != nil {
			return err
		}
		for _, p := range baseIndexPairs {
			indexLengths[p.base] += indexSizes[p.index]
		}
	}

	for i, tblName := range tblNames {
		idx := tblIdxes[i]
		if cnt, ok := specialRows[tblName]; ok {
			ses.data[idx][3] = cnt
		} else {
			ses.data[idx][3] = rows[tblName]
		}
		if rows[tblName] > 0 {
			ses.data[idx][4] = sizes[tblName] / rows[tblName]
		} else {
			ses.data[idx][4] = int64(0)
		}
		ses.data[idx][5] = sizes[tblName]
		ses.data[idx][7] = indexLengths[tblName]
	}
	return nil
}

const showTableStatusCollationIdx = 13

func showTableStatusCollation(ctx context.Context, tableDef *plan.TableDef) string {
	if tableDef == nil {
		return ""
	}
	if unsupported := tableDef.GetEnumUnsupportedDefault(); unsupported != nil {
		if col := strings.TrimSpace(unsupported.GetCollation()); col != "" {
			return strings.ToLower(col)
		}
		if cs := strings.TrimSpace(unsupported.GetCharset()); cs != "" {
			return defaultCollationForCharset(cs)
		}
	}
	if name := types.EnumCollationName(tableDef.GetDefaultCharset()); name != "" {
		return name
	}
	if createSQL := tableDef.GetCreatesql(); createSQL != "" {
		if col := collationFromCreateTableSQL(ctx, createSQL); col != "" {
			return col
		}
	}
	return ""
}

func defaultCollationForCharset(charset string) string {
	cs := strings.ToLower(strings.TrimSpace(charset))
	switch cs {
	case "utf8mb4", "utf8":
		return "utf8mb4_bin"
	case "utf8mb3":
		return "utf8mb3_general_ci"
	case "binary":
		return "binary"
	case "latin1":
		return "latin1_swedish_ci"
	case "ascii":
		return "ascii_general_ci"
	case "ucs2":
		return "ucs2_general_ci"
	case "utf16":
		return "utf16_general_ci"
	case "utf32":
		return "utf32_general_ci"
	}
	for _, c := range Collations {
		if strings.EqualFold(c.charset, cs) && strings.EqualFold(c.isDefault, "YES") {
			return c.collationName
		}
	}
	return ""
}

func collationFromCreateTableSQL(ctx context.Context, createSQL string) string {
	upper := strings.ToUpper(createSQL)
	if !strings.Contains(upper, "COLLATE") && !strings.Contains(upper, "CHARSET") && !strings.Contains(upper, "CHARACTER") {
		return ""
	}
	stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, createSQL, 1)
	if err != nil {
		return ""
	}
	defer stmt.Free()
	ct, ok := stmt.(*tree.CreateTable)
	if !ok {
		return ""
	}
	var charset, collate string
	for _, option := range ct.Options {
		switch opt := option.(type) {
		case *tree.TableOptionCharset:
			charset = strings.TrimSpace(opt.Charset)
		case *tree.TableOptionCollate:
			collate = strings.TrimSpace(opt.Collate)
		}
	}
	if collate != "" {
		return strings.ToLower(collate)
	}
	if charset != "" {
		return defaultCollationForCharset(charset)
	}
	return ""
}

// getDataFromPipeline: extract the data from the pipeline.
// obj: session
func getDataFromPipeline(obj FeSession, execCtx *ExecCtx, bat *batch.Batch, crs *perfcounter.CounterSet) error {
	_, task := gotrace.NewTask(context.TODO(), "frontend.WriteDataToClient")
	defer task.End()
	ses := obj.(*Session)

	begin := time.Now()
	err := ses.GetResponser().RespResult(execCtx, crs, bat)
	if err != nil {
		return err
	}
	tTime := time.Since(begin)
	n := 0
	if !isPerformStatement(execCtx.stmt) && bat != nil {
		n = bat.RowCount()
		ses.sentRows.Add(int64(n))
	}

	ses.Debugf(execCtx.reqCtx, "rowCount %v \n"+
		"time of getDataFromPipeline : %s \n",
		n,
		tTime)

	stats := statistic.StatsInfoFromContext(execCtx.reqCtx)
	stats.AddOutputTimeConsumption(tTime)
	return nil
}

func doUse(ctx context.Context, ses FeSession, db string) (err error) {
	defer RecordStatementTxnID(ctx, ses)

	// In order to be compatible with various GUI clients and BI tools, lower case db name if it's a mysql system db
	if slices.Contains(mysql.CaseInsensitiveDbs, strings.ToLower(db)) {
		db = strings.ToLower(db)
	}

	var dbMeta engine.Database
	txnHandler := ses.GetTxnHandler()
	txn := txnHandler.GetTxn()
	//TODO: check meta data
	if dbMeta, err = getPu(ses.GetService()).StorageEngine.Database(ctx, db, txn); err != nil {
		//echo client. no such database
		return moerr.NewBadDB(ctx, db)
	}

	if dbMeta.IsSubscription(ctx) {
		bh := ses.GetShareTxnBackgroundExec(ctx, false)
		defer bh.Close()
		if _, err = checkSubscriptionValid(ctx, ses, db, bh); err != nil {
			return
		}
	}
	oldDB := ses.GetDatabaseName()
	ses.SetDatabaseName(db)

	ses.Debugf(ctx, "User %s change database from [%s] to [%s]", ses.GetUserName(), oldDB, ses.GetDatabaseName())
	return
}

func handleChangeDB(ses FeSession, execCtx *ExecCtx, db string) error {
	return doUse(execCtx.reqCtx, ses, db)
}

func handleDump(ses FeSession, execCtx *ExecCtx, dump *tree.MoDump) error {
	return doDumpQueryResult(execCtx.reqCtx, ses.(*Session), dump.ExportParams)
}

func doCmdFieldList(reqCtx context.Context, ses *Session, _ *InternalCmdFieldList) error {
	dbName := ses.GetDatabaseName()
	if dbName == "" {
		return moerr.NewNoDB(reqCtx)
	}

	//Get table infos for the database from the cube
	//case 1: there are no table infos for the db
	//case 2: db changed
	//NOTE: it costs too much time.
	//It just reduces the information in the auto-completion (auto-rehash) of the mysql client.
	//var attrs []ColumnInfo
	//
	//if tableInfos == nil || db != dbName {
	//	txnHandler := ses.GetTxnHandler()
	//	eng := ses.GetStorage()
	//	db, err := eng.Database(reqCtx, dbName, txnHandler.GetTxn())
	//	if err != nil {
	//		return err
	//	}
	//
	//	names, err := db.Relations(reqCtx)
	//	if err != nil {
	//		return err
	//	}
	//	for _, name := range names {
	//		table, err := db.Relation(reqCtx, name)
	//		if err != nil {
	//			return err
	//		}
	//
	//		defs, err := table.TableDefs(reqCtx)
	//		if err != nil {
	//			return err
	//		}
	//		for _, def := range defs {
	//			if attr, ok := def.(*engine.AttributeDef); ok {
	//				attrs = append(attrs, &engineColumnInfo{
	//					name: attr.Attr.Name,
	//					typ:  attr.Attr.Type,
	//				})
	//			}
	//		}
	//	}
	//
	//	if tableInfos == nil {
	//		tableInfos = make(map[string][]ColumnInfo)
	//	}
	//	tableInfos[tableName] = attrs
	//}
	//
	//cols, ok := tableInfos[tableName]
	//if !ok {
	//	//just give the empty info when there is no such table.
	//	attrs = make([]ColumnInfo, 0)
	//} else {
	//	attrs = cols
	//}
	//
	//for _, c := range attrs {
	//	col := new(MysqlColumn)
	//	col.SetName(c.GetName())
	//	err = convertEngineTypeToMysqlType(c.GetType(), col)
	//	if err != nil {
	//		return err
	//	}
	//
	//	/*
	//		mysql CMD_FIELD_LIST response: send the column definition per column
	//	*/
	//	err = proto.SendColumnDefinitionPacket(col, int(COM_FIELD_LIST))
	//	if err != nil {
	//		return err
	//	}
	//}
	return nil
}

/*
handle cmd CMD_FIELD_LIST
*/
func handleCmdFieldList(ses FeSession, execCtx *ExecCtx, icfl *InternalCmdFieldList) error {
	var err error

	ses.SetMysqlResultSet(nil)
	err = doCmdFieldList(execCtx.reqCtx, ses.(*Session), icfl)
	if err != nil {
		return err
	}

	return err
}

// Later RHS expressions can read earlier validated system-variable assignments.
// Prepared and stored-procedure SET also populate user to expose earlier
// user-variable assignments left to right; direct text SET leaves user nil so
// user-variable reads observe pre-statement values and types.
type setVariableOverlay struct {
	user                 map[string]*UserDefinedVar
	session              map[string]any
	global               map[string]any
	timeZone             *time.Location
	unoverriddenUnixTime int64
}

func (staged *setVariableOverlay) stageUser(ses *Session, name string, value any, sql string, valueType types.Type) error {
	name = sqlcompat.ToLower(name)
	previous := staged.user[name]
	if previous == nil && valueType.Oid == types.T_any {
		var err error
		previous, err = ses.lookupUserDefinedVar(name)
		if err != nil {
			return err
		}
	}
	staged.user[name] = newUserDefinedVar(value, sql, valueType, previous)
	return nil
}

func doSetVar(
	ses *Session,
	execCtx *ExecCtx,
	sv *tree.SetVar,
	sql string,
	preparedExpression bool,
) error {
	assignments := sv.Assignments
	if execCtx.migrationRuntimeVars != nil {
		var err error
		assignments, err = migrationSetAssignmentsForReplay(sv, execCtx.migrationSkipTimestamp)
		if err != nil {
			return err
		}
	}
	// Bind locking subqueries before any earlier expression can have effects.
	// Bare SET names and DEFAULT are values, not SELECT expressions.
	if sv.HasForUpdate && len(assignments) > 1 && readOnlyTxn(ses) {
		for _, assign := range assignments {
			switch assign.Value.(type) {
			case *tree.UnresolvedName, *tree.DefaultVal, *tree.NumVal:
				continue
			}
			if _, err := evalScalarExpression(assign.Value, ses, execCtx, preparedExpression, scalarCheckReadOnly, nil); err != nil {
				return err
			}
		}
	}
	type setValue struct {
		value              any
		session            sessionSysVarValue
		userType           types.Type
		charset, collation string
		nextAccessMode     tree.AccessModeType
		nextTxnIsolation   tree.IsolationLevelType
		skipGlobal         bool
		useDefault         bool
	}
	stmtUnixTime, restoreStmtClock := latchUnoverriddenStatementUnixTime(ses, execCtx)
	defer restoreStmtClock()

	// Evaluate left to right while keeping all assignment targets staged.
	// Direct text SET reads pre-statement user-variable values and types
	// (#34587), while prepared SET keeps left-to-right user-variable
	// visibility (#26685).
	values := make([]setValue, len(assignments))
	var staged *setVariableOverlay
	if len(assignments) > 1 {
		staged = &setVariableOverlay{
			session:              make(map[string]any),
			global:               make(map[string]any),
			unoverriddenUnixTime: stmtUnixTime,
		}
		if preparedExpression {
			staged.user = make(map[string]*UserDefinedVar)
		}
		previous := execCtx.setVariables
		execCtx.setVariables = staged
		defer func() { execCtx.setVariables = previous }()
	}
	evaluate := func(assign *tree.VarAssignmentExpr, pending *setValue) error {
		// System SET accepts bare values such as character_set_results=utf8.
		// A user variable RHS instead resolves a bare name as a column.
		if !assign.System && !assign.SetNames {
			if col, ok := assign.Value.(*tree.UnresolvedName); ok && col.NumParts == 1 {
				return moerr.NewBadFieldError(execCtx.reqCtx, col.ColNameOrigin(), "field list")
			}
		}
		_, useDefault := assign.Value.(*tree.DefaultVal)
		pending.useDefault = useDefault
		if assign.SetNames {
			charset, collation, useDefault, err := resolveSetNamesAssignment(ses, execCtx.reqCtx, assign, useDefault, staged)
			if err != nil {
				return err
			}
			pending.charset, pending.collation, pending.useDefault = charset, collation, useDefault
			return nil
		}

		var err error
		if assign.System && useDefault {
			name := canonicalSystemVariableName(assign.Name)
			def, exists := gSysVarsDefs[name]
			if !exists {
				return moerr.NewInternalErrorNoCtx(errorSystemVariableDoesNotExist())
			}
			pending.value = def.Default
			if setsNextTransactionIsolation(assign) {
				var found bool
				if staged != nil {
					pending.value, found = staged.session[name]
				}
				if !found {
					pending.value, err = ses.GetSessionSysVar(name)
				}
			} else if !assign.Global && def.Scope == ScopeBoth {
				var found bool
				if staged != nil {
					pending.value, found = staged.global[name]
				}
				if !found {
					pending.value, err = ses.sessionSysVarDefault(execCtx.reqCtx, name)
				}
			}
		} else {
			pending.value, err = getExprValueWithPrepareMeta(assign.Value, ses, execCtx, preparedExpression, &pending.userType)
		}
		if err != nil {
			return err
		}
		if assign.System {
			name := canonicalSystemVariableName(assign.Name)
			if assign.SetsNextTransactionReadOnly() {
				mode, err := transactionReadOnlyValue(execCtx.reqCtx, name, pending.value)
				if err != nil {
					return err
				}
				pending.nextAccessMode = tree.ACCESS_MODE_READ_WRITE
				if mode == 1 {
					pending.nextAccessMode = tree.ACCESS_MODE_READ_ONLY
				}
				return nil
			}
			if setsNextTransactionIsolation(assign) {
				pending.nextTxnIsolation, err = transactionIsolationValue(execCtx.reqCtx, pending.value)
				return err
			}
			if name == "transaction_read_only" {
				converted, err := transactionReadOnlyValue(execCtx.reqCtx, name, pending.value)
				if err != nil {
					return err
				}
				pending.value = converted
			}
			if assign.Global {
				if name == "clear_privilege_cache" {
					pending.skipGlobal = true
					return nil
				}
				if err := doCheckRole(execCtx.reqCtx, ses); err != nil {
					return err
				}
				pending.value, err = ses.prepareGlobalSysVar(execCtx.reqCtx, name, pending.value)
			} else {
				pending.session, err = ses.prepareSessionSysVar(execCtx.reqCtx, name, pending.value)
			}
		}
		return err
	}
	var globals []globalSysVarAssignment
	for i, assign := range assignments {
		pending := &values[i]
		if err := evaluate(assign, pending); err != nil {
			return err
		}
		if assign.System && assign.Global {
			if pending.skipGlobal {
				continue
			}
			name := canonicalSystemVariableName(assign.Name)
			globals = append(globals, globalSysVarAssignment{name: name, value: pending.value})
			if staged != nil {
				staged.global[name] = pending.value
			}
			continue
		}
		if setsNextTransactionCharacteristic(assign) {
			continue
		}
		if staged == nil {
			continue
		}
		switch {
		case assign.SetNames:
			for _, name := range []string{"character_set_client", "character_set_connection", "character_set_results"} {
				staged.session[name] = pending.charset
			}
			staged.session["collation_connection"] = pending.collation
		case assign.System:
			name := canonicalSystemVariableName(assign.Name)
			staged.session[name] = pending.session.value
			if name == "timestamp" {
				if _, overridden := sessionTimestampOverrideValue(pending.session.value); !overridden && staged.unoverriddenUnixTime == 0 {
					staged.unoverriddenUnixTime = time.Now().UnixNano()
				}
			}
			if pending.session.timeZone != nil {
				staged.timeZone = pending.session.timeZone
			}
		default:
			if staged.user != nil {
				if err := staged.stageUser(ses, assign.Name, pending.value, sql, pending.userType); err != nil {
					return err
				}
			}
		}
	}
	// Plan the first autocommit transition before making either transaction
	// durable. A catalog commit cannot be atomic with a separate active txn.
	var autocommit, autocommitSeen, autocommitChanged, enableAutocommit, commit bool
	var pkCheckByDN, commitPKCheck *int8
	for i, assign := range assignments {
		if !assign.System || assign.Global || assign.SetNames || setsNextTransactionCharacteristic(assign) {
			continue
		}
		name := canonicalSystemVariableName(assign.Name)
		if name == "mo_pk_check_by_dn" {
			value := values[i].session.value.(int8)
			pkCheckByDN = &value
			continue
		}
		if name != "autocommit" {
			continue
		}
		if !autocommitSeen {
			var err error
			autocommit, err = autocommitValue(ses)
			if err != nil {
				return err
			}
			autocommitSeen = true
		}
		next := SystemVariableBoolType{}.IsTrue(values[i].session.value)
		enableAutocommit = enableAutocommit || next
		if !autocommit && next && !commit {
			commit = true
			commitPKCheck = pkCheckByDN
		}
		autocommitChanged = autocommitChanged || autocommit != next
		autocommit = next
	}

	handler := ses.GetTxnHandler()
	if !commit && len(globals) > 0 && enableAutocommit && handler.InActiveTxn() && !handler.InMultiStmtTransactionMode() {
		// Finish this autocommit statement before publishing GLOBAL values.
		commit = true
		commitPKCheck = pkCheckByDN
	}
	var commitSession func() error
	if commit {
		commitSession = func() error { return handler.commitForSetAutocommit(execCtx, commitPKCheck) }
	}
	if err := ses.applyGlobalSysVars(execCtx.reqCtx, globals, commitSession); err != nil {
		return err
	}
	if autocommitChanged {
		ses.GetTxnHandler().initAutocommit(autocommit)
	}
	nextMode := tree.ACCESS_MODE_NONE
	nextIsolation := tree.ISOLATION_LEVEL_NONE
	for i, assign := range assignments {
		pending := values[i]
		switch {
		case assign.SetNames:
			ses.applySetNames(pending.charset, pending.collation)
		case assign.Global && assign.System:
			if !pending.skipGlobal {
				name := canonicalSystemVariableName(assign.Name)
				applySetSystemVariableEffects(ses, execCtx, name, pending.value, true)
			}
			continue
		case assign.SetsNextTransactionReadOnly():
			nextMode = pending.nextAccessMode
			continue
		case setsNextTransactionIsolation(assign):
			nextIsolation = pending.nextTxnIsolation
			continue
		case assign.System:
			name := canonicalSystemVariableName(assign.Name)
			ses.applySessionSysVar(name, pending.session)
			applySetSystemVariableEffects(ses, execCtx, name, pending.session.value, false)
		default:
			if err := ses.setUserDefinedVarWithType(assign.Name, pending.value, sql, pending.userType); err != nil {
				return err
			}
			continue
		}
		if pending.useDefault && (!assign.System || assign.Global || canonicalSystemVariableName(assign.Name) != "timestamp") {
			ses.hasSessionDefault.Store(true)
		}
		if assign.IsTransactionReadOnly() && !assign.Global {
			nextMode = tree.ACCESS_MODE_NONE
		}
		if isTransactionIsolationAssignment(assign) && !assign.Global {
			nextIsolation = tree.ISOLATION_LEVEL_NONE
		}
	}
	execCtx.txnOpt.nextAccessMode = nextMode
	execCtx.txnOpt.nextTxnIsolation = nextIsolation
	return nil
}

func resolveSetNamesAssignment(ses *Session, ctx context.Context, assign *tree.VarAssignmentExpr, useDefault bool, staged *setVariableOverlay) (string, string, bool, error) {
	var charset string
	if useDefault {
		var value any
		var found bool
		if staged != nil {
			value, found = staged.global["character_set_client"]
		}
		if !found {
			var err error
			value, err = ses.sessionSysVarDefault(ctx, "character_set_client")
			if err != nil {
				return "", "", false, err
			}
		}
		charset, _ = value.(string)
	} else {
		charset = assign.Value.String()
	}
	var collation string
	_, defaultCollation := assign.Reserved.(*tree.DefaultVal)
	explicitCollation := assign.Reserved != nil && !defaultCollation
	if explicitCollation {
		collation = assign.Reserved.String()
	}
	charset, collation, err := ses.resolveSetNames(ctx, charset, collation, explicitCollation, staged)
	return charset, collation, useDefault || defaultCollation, err
}

func applySetSystemVariableEffects(ses *Session, execCtx *ExecCtx, name string, value any, global bool) {
	// Side effects must observe the value accepted by the variable's setter.
	// A scalar expression (e.g. TRUE) can have a different Go type.
	switch name {
	case "transaction_isolation":
		if !global {
			if th := ses.GetTxnHandler(); th != nil {
				th.mu.Lock()
				th.nextTxnIsolation = tree.ISOLATION_LEVEL_NONE
				th.mu.Unlock()
			}
		}
	case "transaction_read_only":
		if !global {
			ses.GetTxnHandler().setNextAccessMode(tree.ACCESS_MODE_NONE)
		}
	case "runtime_filter_limit_in", "runtime_filter_limit_bloom_filter":
		if execCtx.migrationRuntimeVars != nil {
			execCtx.migrationRuntimeVars[name] = value
		} else {
			runtime.ServiceRuntime(ses.service).SetGlobalVariables(name, value)
		}
	case "clear_privilege_cache", "enable_privilege_cache":
		on := SystemVariableBoolType{}.IsTrue(value)
		if (name == "clear_privilege_cache" && on) || (name == "enable_privilege_cache" && !on) {
			if cache := ses.GetPrivilegeCache(); cache != nil {
				cache.invalidate()
			}
		}
	case "disable_agg_statement":
		ses.disableAgg = SystemVariableBoolType{}.IsTrue(value)
	}
}

/*
handle setvar
*/
func executeDo(ses *Session, execCtx *ExecCtx, stmt *tree.Do) error {
	prepared := preparedSetExpression(execCtx)
	if !prepared && stmt.HasParameterMarkers {
		return moerr.NewParseError(execCtx.reqCtx, "parameter markers are only allowed in prepared statements")
	}
	_, restoreStmtClock := latchUnoverriddenStatementUnixTime(ses, execCtx)
	defer restoreStmtClock()
	if stmt.HasForUpdate && len(stmt.Exprs) > 1 && readOnlyTxn(ses) {
		for _, item := range stmt.Exprs {
			if _, err := evalScalarExpression(item.Expr, ses, execCtx, prepared, scalarCheckReadOnly, nil); err != nil {
				return err
			}
		}
	}
	for _, item := range stmt.Exprs {
		var valueType types.Type
		var resultType *types.Type
		mode := scalarDiscard
		if item.Target != nil {
			mode = scalarValue
			resultType = &valueType
		}
		value, err := evalScalarExpression(item.Expr, ses, execCtx, prepared, mode, resultType)
		if err != nil {
			return err
		}
		if item.Target != nil {
			if err := ses.setUserDefinedVarWithType(item.Target.Name, value, execCtx.sqlOfStmt, valueType); err != nil {
				return err
			}
		}
	}
	return nil
}

func handleSetVar(ses FeSession, execCtx *ExecCtx, sv *tree.SetVar, sql string) error {
	err := doSetVar(
		ses.(*Session), execCtx, sv, sql, preparedSetExpression(execCtx))
	if err != nil {
		return err
	}

	return nil
}

func preparedSetExpression(execCtx *ExecCtx) bool {
	if execCtx == nil {
		return false
	}
	cw, ok := execCtx.cw.(*TxnComputationWrapper)
	return ok && cw.ifIsExeccute
}

func doShowErrors(ses *Session, execCtx *ExecCtx, errorsOnly bool) error {
	var countOnly bool
	var limit *tree.Limit
	switch stmt := execCtx.stmt.(type) {
	case *tree.ShowErrors:
		countOnly, limit = stmt.Count, stmt.Limit
	case *tree.ShowWarnings:
		countOnly, limit = stmt.Count, stmt.Limit
	}
	if countOnly {
		return doShowDiagnosticCount(ses, execCtx, errorsOnly)
	}
	offset, rowCount, err := parseDiagnosticLimit(execCtx.reqCtx, limit)
	if err != nil {
		return err
	}

	levelCol := new(MysqlColumn)
	levelCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	levelCol.SetName("Level")

	CodeCol := new(MysqlColumn)
	CodeCol.SetColumnType(defines.MYSQL_TYPE_SHORT)
	CodeCol.SetName("Code")

	MsgCol := new(MysqlColumn)
	MsgCol.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	MsgCol.SetName("Message")

	mrs := ses.GetMysqlResultSet()

	mrs.AddColumn(levelCol)
	mrs.AddColumn(CodeCol)
	mrs.AddColumn(MsgCol)

	info := ses.diagnosticsSnapshot()
	var skipped, added uint64
	for _, condition := range info.records {
		if errorsOnly && condition.Level != "Error" {
			continue
		}
		if skipped < offset {
			skipped++
			continue
		}
		if added >= rowCount {
			break
		}
		added++
		row := make([]interface{}, 3)
		row[0] = condition.Level
		row[1] = int16(condition.Code)
		row[2] = condition.Message
		mrs.AddRow(row)
	}
	return trySaveQueryResult(execCtx.reqCtx, ses, mrs)
}

func doShowDiagnosticCount(ses *Session, execCtx *ExecCtx, errorsOnly bool) error {
	warningCount, errorCount := ses.diagnosticCounts()
	name := "@@session.warning_count"
	value := warningCount
	if errorsOnly {
		name = "@@session.error_count"
		value = errorCount
	}

	column := new(MysqlColumn)
	column.SetName(name)
	column.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	column.SetSigned(false)

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(column)
	mrs.AddRow([]interface{}{value})
	return trySaveQueryResult(execCtx.reqCtx, ses, mrs)
}

func parseDiagnosticLimit(ctx context.Context, limit *tree.Limit) (offset, rowCount uint64, err error) {
	if limit == nil {
		return 0, math.MaxUint64, nil
	}
	if limit.Count == nil {
		return 0, 0, moerr.NewInvalidInput(ctx, "SHOW diagnostics LIMIT requires a row count")
	}
	if limit.Offset != nil {
		offset, err = parseDiagnosticLimitExpr(ctx, limit.Offset, "offset")
		if err != nil {
			return 0, 0, err
		}
	}
	rowCount, err = parseDiagnosticLimitExpr(ctx, limit.Count, "row count")
	if err != nil {
		return 0, 0, err
	}
	return offset, rowCount, nil
}

func parseDiagnosticLimitExpr(ctx context.Context, expr tree.Expr, part string) (uint64, error) {
	switch value := expr.(type) {
	case *tree.ParenExpr:
		return parseDiagnosticLimitExpr(ctx, value.Expr, part)
	case *tree.UnaryExpr:
		if value.Op == tree.UNARY_PLUS {
			return parseDiagnosticLimitExpr(ctx, value.Expr, part)
		}
		return 0, moerr.NewInvalidInputf(ctx,
			"SHOW diagnostics LIMIT %s must be a non-negative integer", part)
	case *tree.NumVal:
		switch value.ValType {
		case tree.P_int64:
			v, ok := value.Int64()
			if ok && v >= 0 && !value.Negative() {
				return uint64(v), nil
			}
		case tree.P_uint64:
			v, ok := value.Uint64()
			if ok && !value.Negative() {
				return v, nil
			}
		}
	}
	return 0, moerr.NewInvalidInputf(ctx,
		"SHOW diagnostics LIMIT %s must be a non-negative integer", part)
}

func handleShowErrors(ses FeSession, execCtx *ExecCtx, errorsOnly bool) error {
	session := ses.(*Session)
	err := doShowErrors(session, execCtx, errorsOnly)
	if err != nil && isTopLevelClientStatement(session, execCtx, execCtx.input) {
		// Only a successful diagnostic statement preserves the previous
		// area. The ERR packet will record this statement's own condition.
		session.resetDiagnostics()
	}
	return err
}

func isDiagnosticsStatement(stmt tree.Statement) bool {
	switch stmt.(type) {
	case *tree.ShowErrors, *tree.ShowWarnings:
		return true
	default:
		return false
	}
}

func (ses *Session) mysqlDDLCompat() bool {
	if ses == nil || ses.GetIsInternal() || ses.sqlModeHasMatrixOneNative() {
		return false
	}
	value, err := ses.GetSessionSysVar("mo_mysql_ddl_compat")
	if err != nil {
		return false
	}
	enabled, err := valueIsBoolTrue(value)
	return err == nil && enabled
}

func (ses *Session) updateChangedRows() bool {
	if ses == nil || ses.GetIsInternal() {
		return false
	}
	value, err := ses.GetSessionSysVar("mo_update_changed_rows")
	if err != nil {
		return false
	}
	enabled, err := valueIsBoolTrue(value)
	return err == nil && enabled
}

// Temporary tables do not end the current transaction. Keep transactional
// CREATE TABLE for native mode and MO-specific table kinds.
func requiresClientDDLCommit(ses *Session, stmt tree.Statement) bool {
	switch t := stmt.(type) {
	case *tree.TruncateTable, *tree.CheckTableStmt, *tree.OptimizeTableStmt, *tree.RepairTableStmt:
		// Preserve MySQL's default implicit-commit boundary, while letting native
		// clients keep explicit transactions intact.
		return !ses.sqlModeHasMatrixOneNative()
	case *tree.CreateTable:
		return !t.Temporary && !t.IsClusterTable && t.Param == nil && t.IcebergParam == nil &&
			t.MongoDBParam == nil && t.DataStreamParam == nil && t.ForeignParam == nil && t.KafkaParam == nil &&
			t.SubscriptionOption == nil && ses.mysqlDDLCompat()
	}
	return false
}

func isTopLevelClientStatement(ses *Session, execCtx *ExecCtx, input *UserInput) bool {
	return ses != nil && execCtx != nil && input != nil &&
		!input.isInternal() && !execCtx.inMigration && !ses.IsDerivedStmt()
}

func resetDiagnosticsForStatement(ses *Session, execCtx *ExecCtx, input *UserInput, stmt tree.Statement) {
	if isTopLevelClientStatement(ses, execCtx, input) {
		if !isDiagnosticsStatement(stmt) {
			ses.resetDiagnostics()
			beginJSONMergeWarningStatement(ses, execCtx, input, stmt)
		}
		return
	}
	if ses != nil && !ses.IsDerivedStmt() {
		suppressJSONMergeWarningStatement(ses, execCtx)
	}
}

func appendJSONTablePolicyWarnings(ses *Session, count uint64) {
	const message = "Specifying an ON EMPTY clause after the ON ERROR clause in a JSON_TABLE column definition is deprecated syntax and will be removed in a future release. Specify ON EMPTY before ON ERROR instead."
	for range count {
		ses.AppendWarningDiagnostic(moerr.ER_WARN_DEPRECATED_SYNTAX, message)
	}
}

func doShowVariables(ses *Session, execCtx *ExecCtx, sv *tree.ShowVariables) error {
	if sv.Like != nil && sv.Where != nil {
		return moerr.NewSyntaxError(execCtx.reqCtx, "like clause and where clause cannot exist at the same time")
	}

	var err error
	useGlobal := sv.Global
	if useGlobal {
		bh := ses.GetBackgroundExec(execCtx.reqCtx)
		defer bh.Close()
		if err = ses.refreshGlobalSysVars(execCtx.reqCtx, bh); err != nil {
			return err
		}
	}

	col1 := new(MysqlColumn)
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col1.SetName("Variable_name")

	col2 := new(MysqlColumn)
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col2.SetName("Value")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(col1)
	mrs.AddColumn(col2)

	var hasLike = false
	var likePattern = ""
	var isIlike = false
	if sv.Like != nil {
		hasLike = true
		if sv.Like.Op == tree.ILIKE {
			isIlike = true
		}
		likePattern = sqlcompat.ToLower(sv.Like.Right.String())
	}

	rows := make([][]interface{}, 0, len(gSysVarsDefs))
	for name, def := range gSysVarsDefs {
		if hasLike {
			s := name
			if isIlike {
				s = sqlcompat.ToLower(s)
			}
			if !WildcardMatch(likePattern, s) {
				continue
			}
		}

		var value interface{}
		if name == ProtectedDatabases && ses.GetFromRealUser() {
			value, err = protectedPolicyValueForStatement(execCtx.reqCtx, ses)
			if err != nil {
				return err
			}
		} else if useGlobal {
			if value, err = ses.GetGlobalSysVar(name); err != nil {
				continue
			}
		} else {
			if value, err = ses.GetSessionSysVar(name); err != nil {
				continue
			}
		}

		if boolType, ok := def.GetType().(SystemVariableBoolType); ok {
			if boolType.IsTrue(value) {
				value = "on"
			} else {
				value = "off"
			}
		}
		rows = append(rows, []interface{}{name, value})
	}

	if sv.Where != nil {
		bat, _, err := convertRowsIntoBatch(execCtx.proc.Mp(), mrs.Columns, rows)
		defer cleanBatch(execCtx.proc.Mp(), bat)
		if err != nil {
			return err
		}
		binder := plan2.NewDefaultBinder(execCtx.reqCtx, nil, nil, plan2.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, []string{"variable_name", "value"})
		planExpr, err := binder.BindExpr(sv.Where.Expr, 0, false)
		if err != nil {
			return err
		}

		executor, err := colexec.NewExpressionExecutor(execCtx.proc, planExpr)
		if err != nil {
			return err
		}
		vec, err := executor.Eval(execCtx.proc, []*batch.Batch{bat}, nil)
		if err != nil {
			executor.Free()
			return err
		}

		bs := vector.MustFixedColWithTypeCheck[bool](vec)
		sels := vector.GetSels()
		for i, b := range bs {
			if b {
				sels = append(sels, int64(i))
			}
		}
		executor.Free()

		bat.Shrink(sels, false)
		vector.PutSels(sels)

		v0 := vector.GenerateFunctionStrParameter(bat.Vecs[0])
		v1 := vector.GenerateFunctionStrParameter(bat.Vecs[1])
		rows = rows[:bat.Vecs[0].Length()]
		for i := range rows {
			s0, isNull := v0.GetStrValue(uint64(i))
			if isNull {
				rows[i][0] = ""
			} else {
				rows[i][0] = string(s0)
			}
			s1, isNull := v1.GetStrValue(uint64(i))
			if isNull {
				rows[i][1] = ""
			} else {
				rows[i][1] = string(s1)
			}
		}
	}

	//sort by name
	slices.SortFunc(rows, func(a, b []interface{}) int {
		return cmp.Compare(a[0].(string), b[0].(string))
	})

	for _, row := range rows {
		mrs.AddRow(row)
	}

	return trySaveQueryResult(execCtx.reqCtx, ses, mrs)
}

/*
handle show variables
*/
func handleShowVariables(ses FeSession, execCtx *ExecCtx, sv *tree.ShowVariables) error {
	return doShowVariables(ses.(*Session), execCtx, sv)
}

func handleAnalyzeStmt(ses *Session, execCtx *ExecCtx, stmt *tree.AnalyzeStmt) error {
	ses.EnterFPrint(FPHandleAnalyzeStmt)
	defer ses.ExitFPrint(FPHandleAnalyzeStmt)
	// Collect the visible column NDVs and optional index-prefix statistics in one scan.
	prevInsideStmt := ses.ReplaceDerivedStmt(true)
	defer ses.ReplaceDerivedStmt(prevInsideStmt)
	if tcc := ses.GetTxnCompileCtx(); tcc != nil {
		defer tcc.SetExecCtx(execCtx)
		tcc.SetExecCtx(execCtx)
	}

	if len(stmt.Entries) == 0 {
		return moerr.NewInternalError(execCtx.reqCtx, "ANALYZE TABLE requires at least one table")
	}

	useMySQLStatus := true
	for _, entry := range stmt.Entries {
		if len(entry.Cols) > 0 {
			useMySQLStatus = false
			break
		}
	}

	var results []ExecResult
	var statusRows [][4]string
	if useMySQLStatus {
		statusRows = make([][4]string, 0, len(stmt.Entries))
	} else {
		results = make([]ExecResult, 0, len(stmt.Entries))
	}
	for _, entry := range stmt.Entries {
		cols := entry.Cols
		var obj *plan.ObjectRef
		var def *plan.TableDef
		var measurement analyzeIndexMeasurement
		if len(cols) == 0 {
			// Restore tcc.execCtx to the outer execCtx; the inner doComQuery
			// call below may have left it pointing at a closed tempExecCtx
			// from a previous iteration (Close() nils out reqCtx).
			if tcc := ses.GetTxnCompileCtx(); tcc != nil {
				tcc.SetExecCtx(execCtx)
			}
			var err error
			obj, def, err = resolveAnalyzeTableFunc(ses, execCtx.reqCtx, entry.Table)
			if err != nil {
				return err
			}
			for _, col := range def.Cols {
				if !col.Hidden {
					cols = append(cols, tree.Identifier(col.GetOriginCaseName()))
				}
			}
			if len(cols) == 0 {
				return moerr.NewInternalErrorf(execCtx.reqCtx, "ANALYZE TABLE: no visible columns found for table %s", entry.Table.Name())
			}
			// Rewrites may analyze a role-filtered projection of the table.
			_, hinted := leadingHintContent(execCtx.sqlOfStmt)
			if !execCtx.rewriteEnabled && !hinted &&
				obj != nil && obj.PubInfo == nil && obj.SubscriptionName == "" &&
				entry.Table.AtTsExpr == nil && !ses.GetTxnHandler().InMultiStmtTransactionMode() {
				measurement = analyzeIndexMeasurement{table: def, prefixes: plan2.AnalyzeIndexPrefixes(def), visible: len(cols)}
			}
		}
		sql := buildAnalyzeDerivedSQL(entry, cols, measurement.prefixes...)
		sql = inheritAnalyzeRewriteHint(execCtx.sqlOfStmt, sql)
		result, err := executeAnalyzeDerivedQuery(ses, execCtx, sql, measurement)
		if err != nil {
			return err
		}
		if useMySQLStatus {
			statusRows = append(statusRows, [4]string{
				formatAnalyzeStatusTableName(ses, entry.Table, obj, def),
				"analyze",
				"status",
				"OK",
			})
		} else {
			results = append(results, result)
		}
	}
	if useMySQLStatus {
		execCtx.results = []ExecResult{buildAnalyzeStatusResultSet(statusRows)}
	} else {
		execCtx.results = results
	}
	return nil
}

func formatAnalyzeStatusTableName(ses *Session, tbl *tree.TableName, obj *plan.ObjectRef, def *plan.TableDef) string {
	dbName := ""
	if obj != nil && obj.SchemaName != "" {
		dbName = obj.SchemaName
	} else if tcc := ses.GetTxnCompileCtx(); tcc != nil && tbl != nil {
		dbName = resolveAnalyzeDatabase(tcc, tbl)
	}
	tblName := ""
	if def != nil && def.Name != "" {
		tblName = def.Name
	} else if tbl != nil {
		tblName = string(tbl.Name())
	}
	if dbName != "" {
		return dbName + "." + tblName
	}
	return tblName
}

func buildAnalyzeStatusResultSet(rows [][4]string) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, colName := range []string{"Table", "Op", "Msg_type", "Msg_text"} {
		col := new(MysqlColumn)
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
		col.SetName(colName)
		mrs.AddColumn(col)
	}
	for _, r := range rows {
		mrs.AddRow([]any{r[0], r[1], r[2], r[3]})
	}
	return mrs
}

func inheritAnalyzeRewriteHint(outerSQL, derivedSQL string) string {
	content, ok := leadingHintContent(outerSQL)
	if !ok || !strings.HasPrefix(strings.TrimSpace(content), "{") {
		return derivedSQL
	}
	return "/*+" + content + "*/ " + derivedSQL
}

func executeAnalyzeDerivedQuery(ses *Session, outerExecCtx *ExecCtx, sql string, measurement analyzeIndexMeasurement) (*MysqlResultSet, error) {
	liveResponder := ses.GetResponser()
	proto := &analyzeDerivedProtocol{
		internalProtocol: &internalProtocol{
			result:      &internalExecResult{},
			stashResult: true,
		},
		live:        liveResponder,
		measurement: measurement,
	}
	ses.ReplaceResponser(&analyzeDerivedResponder{
		MysqlResp: NewMysqlResp(proto),
		live:      liveResponder,
	})
	defer ses.ReplaceResponser(liveResponder)

	tempExecCtx := ExecCtx{ses: ses, reqCtx: outerExecCtx.reqCtx, analyzeDerived: true}
	tempExecCtx.inheritAuthorizationSnapshot(outerExecCtx)
	defer func() {
		tempExecCtx.Close()
		if tcc := ses.GetTxnCompileCtx(); tcc != nil {
			tcc.SetExecCtx(outerExecCtx)
		}
	}()
	policy := &rewritePolicySnapshot{enabled: outerExecCtx.rewriteEnabled}
	if outerExecCtx.input != nil && outerExecCtx.input.rewritePolicy != nil {
		policy = outerExecCtx.input.rewritePolicy
	}
	derivedInput := &UserInput{
		sql:                       sql,
		rewritePolicy:             policy,
		rewritePolicyMaterialized: true,
	}
	if outerExecCtx.input != nil {
		derivedInput.internalSQLSource = outerExecCtx.input.internalSQLSource
	}
	if err := doComQuery(ses, &tempExecCtx, derivedInput); err != nil {
		return nil, err
	}
	result := proto.swapOutResult().resultSet
	if len(proto.measurement.prefixes) > 0 {
		if err := proto.measurement.publish(ses, outerExecCtx.reqCtx, result); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// analyzeDerivedProtocol keeps the internal protocol's output sink while exposing
// the live connection properties to code executing the derived statement.
type analyzeDerivedProtocol struct {
	*internalProtocol
	live        Responser
	measurement analyzeIndexMeasurement
}

func (p *analyzeDerivedProtocol) Write(execCtx *ExecCtx, crs *perfcounter.CounterSet, bat *batch.Batch) error {
	if len(p.measurement.prefixes) > 0 && bat.RowCount() > 0 {
		p.measurement.capture(execCtx)
	}
	return p.internalProtocol.Write(execCtx, crs, bat)
}

var _ MysqlRrWr = (*analyzeDerivedProtocol)(nil)

func (p *analyzeDerivedProtocol) GetStr(id PropertyID) string { return p.live.GetStr(id) }
func (p *analyzeDerivedProtocol) GetU32(id PropertyID) uint32 { return p.live.GetU32(id) }
func (p *analyzeDerivedProtocol) GetU8(id PropertyID) uint8   { return p.live.GetU8(id) }
func (p *analyzeDerivedProtocol) GetBool(id PropertyID) bool  { return p.live.GetBool(id) }
func (p *analyzeDerivedProtocol) ConnectionID() uint32 {
	if live, ok := p.live.MysqlRrWr().(interface{ ConnectionID() uint32 }); ok {
		return live.ConnectionID()
	}
	return p.live.GetU32(CONNID)
}
func (p *analyzeDerivedProtocol) Peer() string {
	if live, ok := p.live.MysqlRrWr().(interface{ Peer() string }); ok {
		return live.Peer()
	}
	return p.live.GetStr(PEER)
}
func (p *analyzeDerivedProtocol) GetCapability() uint32 {
	if live, ok := p.live.MysqlRrWr().(interface{ GetCapability() uint32 }); ok {
		return live.GetCapability()
	}
	return p.live.GetU32(CAPABILITY)
}
func (p *analyzeDerivedProtocol) GetSequenceId() uint8 {
	if live, ok := p.live.MysqlRrWr().(interface{ GetSequenceId() uint8 }); ok {
		return live.GetSequenceId()
	}
	return p.live.GetU8(SEQUENCEID)
}
func (p *analyzeDerivedProtocol) IsEstablished() bool {
	if live, ok := p.live.MysqlRrWr().(interface{ IsEstablished() bool }); ok {
		return live.IsEstablished()
	}
	return p.live.GetBool(ESTABLISHED)
}
func (p *analyzeDerivedProtocol) IsTlsEstablished() bool {
	if live, ok := p.live.MysqlRrWr().(interface{ IsTlsEstablished() bool }); ok {
		return live.IsTlsEstablished()
	}
	return p.live.GetBool(TLS_ESTABLISHED)
}

type analyzeDerivedResponder struct {
	*MysqlResp
	live Property
}

var _ Responser = (*analyzeDerivedResponder)(nil)
var _ queryResultFinalizer = (*analyzeDerivedResponder)(nil)

func (r *analyzeDerivedResponder) GetStr(id PropertyID) string { return r.live.GetStr(id) }
func (r *analyzeDerivedResponder) GetU32(id PropertyID) uint32 { return r.live.GetU32(id) }
func (r *analyzeDerivedResponder) GetU8(id PropertyID) uint8   { return r.live.GetU8(id) }
func (r *analyzeDerivedResponder) GetBool(id PropertyID) bool  { return r.live.GetBool(id) }

func buildAnalyzeDerivedSQL(entry *tree.AnalyzeTableEntry, cols tree.IdentifierList, prefixes ...plan2.AnalyzeIndexPrefix) string {
	ctx := tree.NewFmtCtx(dialect.MYSQL, tree.WithQuoteIdentifier())
	ctx.WriteString("select ")
	for i, ident := range cols {
		if i > 0 {
			ctx.WriteByte(',')
		}
		ctx.WriteString("approx_count_distinct(")
		ctx.WriteIdentifier(ident)
		ctx.WriteByte(')')
	}
	for _, prefix := range prefixes {
		ctx.WriteString(",_index_prefix_frequencies(serial_full(")
		for i, col := range prefix.Columns {
			if i > 0 {
				ctx.WriteByte(',')
			}
			ctx.WriteIdentifier(tree.Identifier(col.GetOriginCaseName()))
		}
		ctx.WriteString("))")
	}
	ctx.WriteString(" from ")
	entry.Table.Format(ctx)
	return ctx.String()
}

func resolveAnalyzeDatabase(tcc *TxnCompilerContext, tbl *tree.TableName) string {
	if dbName := string(tbl.Schema()); dbName != "" {
		return dbName
	}
	return tcc.DefaultDatabase()
}

var resolveAnalyzeTableFunc = resolveAnalyzeTable

func resolveAnalyzeTable(ses *Session, ctx context.Context, tbl *tree.TableName) (*plan.ObjectRef, *plan.TableDef, error) {
	tcc := ses.GetTxnCompileCtx()
	dbName := resolveAnalyzeDatabase(tcc, tbl)
	if dbName == "" {
		return nil, nil, moerr.NewNoDB(ctx)
	}
	tblName := string(tbl.Name())

	snapshot, err := resolveSnapshot(ses, tbl.AtTsExpr)
	if err != nil {
		return nil, nil, err
	}

	obj, tableDef, err := tcc.Resolve(dbName, tblName, snapshot)
	if err != nil {
		return nil, nil, err
	}
	if tableDef == nil {
		return nil, nil, moerr.NewNoSuchTable(ctx, dbName, tblName)
	}

	return obj, tableDef, nil
}

func handleShowProfileStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.ShowProfileStmt) error {
	msg := "SHOW PROFILE is not supported in MatrixOne"
	if stmt.ForQuery > 0 {
		msg = fmt.Sprintf("SHOW PROFILE FOR QUERY %d is not supported in MatrixOne", stmt.ForQuery)
	}
	return moerr.NewNotSupported(execCtx.reqCtx, msg)
}

func doExplainStmt(reqCtx context.Context, ses *Session, stmt *tree.ExplainStmt, statementSQL ...string) error {

	//1. generate the plan
	es, err := getExplainOption(reqCtx, stmt.Options)
	if err != nil {
		return err
	}
	exPlan, err := buildPlanWithAuthorization(reqCtx, ses, ses.GetTxnCompileCtx(), stmt)
	if err != nil {
		return err
	}
	if exPlan.GetDcl() != nil && exPlan.GetDcl().GetExecute() != nil {
		//replace the plan of the EXECUTE by the plan generated by the PREPARE
		execPlan := exPlan.GetDcl().GetExecute()
		replaced, _, err := ses.GetTxnCompileCtx().InitExecuteStmtParam(execPlan)
		if err != nil {
			return err
		}

		exPlan = replaced
		paramVals := ses.GetTxnCompileCtx().tcw.ParamVals()
		if len(paramVals) > 0 {
			//replace the param var in the plan by the param value
			exPlan, err = plan2.FillValuesOfParamsInPlan(withSessionNoUnsignedSubtraction(reqCtx, ses), exPlan, paramVals)
			if err != nil {
				return err
			}
			if exPlan == nil {
				return moerr.NewInternalError(reqCtx, "failed to copy exPlan")
			}
		}
	}
	rawSQL := ""
	if len(statementSQL) > 0 {
		rawSQL = statementSQL[0]
	}
	return writeExplainResult(reqCtx, ses, stmt, exPlan, es, rawSQL, nil)
}

func writeExplainResult(
	reqCtx context.Context,
	ses *Session,
	stmt *tree.ExplainStmt,
	exPlan *plan.Plan,
	es *explain.ExplainOptions,
	rawSQL string,
	sqlMode *string,
) error {
	if exPlan.GetQuery() == nil {
		return moerr.NewNotSupported(reqCtx, "the sql query plan does not support explain.")
	}
	if len(exPlan.GetQuery().GetQueryPublicationReferences()) != 0 {
		return moerr.NewNotSupported(reqCtx, "EXPLAIN for a query publication")
	}

	txnHaveDDL := sessionTxnHaveDDL(ses)
	// generator query explain
	explainQuery := explain.NewExplainQueryImpl(exPlan.GetQuery())

	// build explain data buffer
	buffer := explain.NewExplainDataBuffer()
	err := explainQuery.ExplainPlan(reqCtx, buffer, es)
	if err != nil {
		return err
	}
	if es.Format != explain.EXPLAIN_FORMAT_JSON &&
		es.Format != explain.EXPLAIN_FORMAT_TRADITIONAL &&
		explainSchedulingEnabled(ses) {
		if rawSQL == "" {
			rawSQL = ses.GetSql()
		}
		// EXPLAIN EXECUTE replaces the outer EXECUTE plan with the prepared
		// query above. Its scheduling intent belongs to that same inner SQL,
		// not to the outer EXPLAIN fragment.
		if execute, ok := stmt.Statement.(*tree.Execute); ok {
			if prepared, getErr := ses.GetPrepareStmt(reqCtx, string(execute.Name)); getErr == nil {
				rawSQL = prepared.Sql
				sqlMode = &prepared.schedulingSQLMode
			}
		}
		schedulingPreview := previewQuerySchedulingWithSQLMode(
			reqCtx, ses, exPlan.GetQuery(), txnHaveDDL, rawSQL, sqlMode)
		appendSchedulingExplain(buffer, schedulingPreview)
		if es.Format == explain.EXPLAIN_FORMAT_TREE && len(buffer.Lines) > 1 {
			buffer.Lines = []string{strings.Join(buffer.Lines, "\n")}
		}
	}
	if err = reqCtx.Err(); err != nil {
		return err
	}

	mrs := ses.GetMysqlResultSet()
	if es.Format == explain.EXPLAIN_FORMAT_TRADITIONAL {
		for _, colDef := range explainTraditionalColDefs() {
			col, colErr := colDef2MysqlColumn(reqCtx, colDef)
			if colErr != nil {
				return colErr
			}
			mrs.AddColumn(col)
		}
		for _, row := range buffer.TraditionalRows {
			mrs.AddRow(row.ToValues())
		}
		return trySaveQueryResult(reqCtx, ses, mrs)
	}

	//2. fill the result set
	//column
	explainColName := plan2.GetPlanTitle(explainQuery.QueryPlan, txnHaveDDL)
	if es.Format == explain.EXPLAIN_FORMAT_JSON || es.Format == explain.EXPLAIN_FORMAT_TREE {
		explainColName = "EXPLAIN"
	}
	col1 := new(MysqlColumn)
	col1.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col1.SetName(explainColName)
	if es.Format == explain.EXPLAIN_FORMAT_JSON || es.Format == explain.EXPLAIN_FORMAT_TREE {
		col1.SetLength(math.MaxUint32)
	}
	if es.Format == explain.EXPLAIN_FORMAT_TREE {
		col1.SetOrgName(explainColName)
		setCharacter(col1)
	}

	mrs.AddColumn(col1)

	for _, line := range buffer.Lines {
		mrs.AddRow([]any{line})
	}

	return trySaveQueryResult(reqCtx, ses, mrs)
}

func previewQueryScheduling(
	ctx context.Context,
	ses *Session,
	query *plan.Query,
	txnHaveDDL bool,
	statementSQL ...string,
) schedule.Trace {
	rawSQL := ""
	if ses != nil {
		rawSQL = ses.GetSql()
	}
	if len(statementSQL) > 0 {
		rawSQL = statementSQL[0]
	}
	return previewQuerySchedulingWithSQLMode(ctx, ses, query, txnHaveDDL, rawSQL, nil)
}

func previewQuerySchedulingWithSQLMode(
	ctx context.Context,
	ses *Session,
	query *plan.Query,
	txnHaveDDL bool,
	rawSQL string,
	sqlMode *string,
) schedule.Trace {
	if ctx == nil {
		ctx = context.Background()
	}
	previewCtx, cancel := context.WithTimeout(ctx, schedulingPreviewTimeout)
	defer cancel()
	if ses == nil {
		return compile.PreviewQueryScheduling(compile.SchedulingPreviewRequest{
			Context: previewCtx,
			Query:   query,
		})
	}
	tenant := ""
	if info := ses.GetTenantInfo(); info != nil {
		tenant = info.GetTenant()
	}
	intent := querySchedulingIntentForStatement(ses, rawSQL)
	if sqlMode != nil {
		intent = querySchedulingIntentForStatementWithSQLMode(ses, rawSQL, *sqlMode)
	}
	return compile.PreviewQueryScheduling(compile.SchedulingPreviewRequest{
		Context:    previewCtx,
		Query:      query,
		Engine:     ses.GetTxnHandler().GetStorage(),
		Process:    ses.GetProc(),
		Address:    currentCNPipelineAddress(ses),
		IsInternal: ses.GetIsInternal(),
		Tenant:     tenant,
		Username:   ses.GetUserName(),
		CNLabel:    ses.getCNLabels(),
		Intent:     intent,
		TxnHasDDL:  txnHaveDDL,
	})
}

func appendSchedulingExplain(buffer *explain.ExplainDataBuffer, trace schedule.Trace) {
	if buffer == nil {
		return
	}
	for _, line := range schedule.ExplainLines(trace) {
		buffer.PushNewLine(line, false, 0)
	}
}

func explainSchedulingEnabled(ses *Session) bool {
	if ses == nil {
		return false
	}
	value, err := ses.GetSessionSysVar(enableExplainScheduling)
	if err != nil {
		return false
	}
	boolType, ok := gSysVarsDefs[enableExplainScheduling].Type.(SystemVariableBoolType)
	return ok && boolType.IsTrue(value)
}

// Note: for pass the compile quickly. We will remove the comments in the future.
func handleExplainStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.ExplainStmt) error {
	rawSQL := execCtx.sqlOfStmt
	if carrier, ok := execCtx.cw.(interface{ SchedulingSQL() string }); ok && carrier.SchedulingSQL() != "" {
		rawSQL = carrier.SchedulingSQL()
	}
	if txnCW, ok := execCtx.cw.(*TxnComputationWrapper); ok && txnCW.ifIsExeccute {
		es, err := getExplainOption(execCtx.reqCtx, stmt.Options)
		if err != nil {
			return err
		}
		exPlan, err := preparedExplainPlan(withSessionNoUnsignedSubtraction(execCtx.reqCtx, ses), txnCW)
		if err != nil {
			return err
		}
		if preparedSQL := txnCW.preparedSchedulingSQL; preparedSQL != "" {
			rawSQL = preparedSQL
		}
		var sqlMode *string
		if txnCW.hasPreparedSchedulingSQLMode {
			sqlMode = &txnCW.preparedSchedulingSQLMode
		}
		return writeExplainResult(execCtx.reqCtx, ses.(*Session), stmt, exPlan, es, rawSQL, sqlMode)
	}
	return doExplainStmt(execCtx.reqCtx, ses.(*Session), stmt, rawSQL)
}

func preparedExplainPlan(ctx context.Context, txnCW *TxnComputationWrapper) (*plan.Plan, error) {
	exPlan := txnCW.Plan()
	if exPlan == nil {
		return nil, moerr.NewInternalError(ctx, "prepared EXPLAIN has no plan")
	}
	if paramVals := txnCW.ParamVals(); len(paramVals) > 0 {
		return plan2.FillValuesOfParamsInPlan(ctx, exPlan, paramVals)
	}
	return exPlan, nil
}

func extractPrepareStmtSQL(ctx context.Context, sql, sqlMode string) (string, error) {
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mysql.ParseSQLModeFlags(sqlMode))
	defer mysql.PutScanner(scanner)

	if token, _ := scanner.Scan(); token != mysql.PREPARE {
		return "", moerr.NewInvalidInput(ctx, "invalid PREPARE statement")
	}
	if token, _ := scanner.Scan(); token == mysql.EofChar() || token == mysql.LEX_ERROR {
		return "", moerr.NewInvalidInput(ctx, "invalid PREPARE statement name")
	}
	if token, _ := scanner.Scan(); token != mysql.FROM {
		return "", moerr.NewInvalidInput(ctx, "invalid PREPARE statement delimiter")
	}

	preparedStart := scanner.Pos
	preparedSQL := sql[preparedStart:]
	if scanner.CommentFlag {
		scanner.TakeExecutableCommentEnd()
		var commentEnd int
		for commentEnd == 0 {
			previousPos := scanner.Pos
			token, _ := scanner.Scan()
			commentEnd = scanner.TakeExecutableCommentEnd()
			if commentEnd == 0 &&
				(token == mysql.EofChar() || token == mysql.LEX_ERROR || scanner.Pos == previousPos) {
				return "", moerr.NewInvalidInput(ctx, "invalid PREPARE executable comment")
			}
		}
		insideComment := strings.TrimSpace(sql[preparedStart : commentEnd-2])
		afterComment := strings.TrimLeftFunc(sql[commentEnd:], unicode.IsSpace)
		switch {
		case insideComment == "":
			preparedSQL = afterComment
		case afterComment == "":
			preparedSQL = insideComment
		default:
			preparedSQL = insideComment + " " + afterComment
		}
	}

	return strings.TrimLeftFunc(preparedSQL, unicode.IsSpace), nil
}

func doPrepareStmt(execCtx *ExecCtx, ses *Session, st *tree.PrepareStmt, sql string, paramTypes []byte) (*PrepareStmt, error) {
	return doPrepareStmtInSession(execCtx, ses, ses, st, sql, paramTypes)
}

func doPrepareStmtInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	st *tree.PrepareStmt,
	sql string,
	paramTypes []byte,
) (*PrepareStmt, error) {
	sqlMode := effectivePreparedSQLMode(owner, executionSes)
	var originSql string
	var err error
	back, inProcedure := executionSes.(*backSession)
	if inProcedure && back.procedure != nil && execCtx.input != nil && execCtx.input.useParserSQLMode &&
		mysql.ParseSQLModeFlags(execCtx.input.parserSQLMode) != mysql.ParseSQLModeFlags(sqlMode) {
		// Inline PREPARE's AST came from the procedure's formatted SQL. Store
		// an equivalent inner SQL text that can be parsed under the saved mode.
		originSql = tree.StringWithOpts(st.Stmt, dialect.MYSQL, sqlFormatOptions(sqlMode)...)
	} else {
		originSql, err = extractPrepareStmtSQL(execCtx.reqCtx, sql, sqlMode)
		if err != nil {
			return nil, err
		}
	}
	if execCtx.rewriteEnabled {
		if execCtx.input != nil && !execCtx.input.rewritePolicyMaterialized {
			originSql, err = rewriteSQLFromMaterializedPolicy(
				execCtx.reqCtx, sql, originSql, optionalRewritesEnabled(execCtx, owner))
			if err != nil {
				return nil, err
			}
		}
		if err = addStatementRewriteHints(execCtx.reqCtx, []tree.Statement{st.Stmt}, originSql, sqlMode, execCtx.input); err != nil {
			return nil, err
		}
	}
	prepareStmt, err := createPrepareStmtInSession(execCtx, owner, executionSes, originSql, st, st.Stmt, sqlMode)
	if err != nil {
		return nil, err
	}
	if len(paramTypes) > 0 {
		prepareStmt.ParamTypes = paramTypes
	}

	if err = owner.SetPrepareStmt(execCtx.reqCtx, prepareStmt.Name, prepareStmt); err != nil {
		prepareStmt.Close()
		return nil, err
	}
	return prepareStmt, nil
}

// handlePrepareStmt
func handlePrepareStmt(ses FeSession, execCtx *ExecCtx, st *tree.PrepareStmt, sql string) (*PrepareStmt, error) {
	return doPrepareStmt(execCtx, ses.(*Session), st, sql, execCtx.executeParamTypes)
}

func handlePrepareVar(ses *Session, execCtx *ExecCtx, st *tree.PrepareVar) (*PrepareStmt, error) {
	return doPrepareVarInSession(ses, ses, execCtx, st)
}

func prepareSQLFromUserVar(ses FeSession, name string) (string, error) {
	p, err := ses.GetUserDefinedVar(name)
	if err != nil {
		return "", err
	}
	// MySQL converts numeric and NULL user variables to statement text so that
	// the SQL parser reports the invalid statement consistently.
	if p.Value == nil {
		return "NULL", nil
	}
	return fmt.Sprint(p.Value), nil
}

func doPrepareVarInSession(owner *Session, executionSes FeSession, execCtx *ExecCtx, st *tree.PrepareVar) (*PrepareStmt, error) {
	wrapper := &tree.PrepareString{
		Name: st.Name,
		Sql:  st.Var,
	}
	prepareSQL, err := prepareSQLFromUserVar(owner, st.Var)
	if err != nil {
		return nil, err
	}
	wrapper.Sql = prepareSQL

	return doPrepareStringInSession(owner, executionSes, execCtx, wrapper)
}

func doPrepareString(ses *Session, execCtx *ExecCtx, st *tree.PrepareString) (*PrepareStmt, error) {
	return doPrepareStringInSession(ses, ses, execCtx, st)
}

func doPrepareStringInSession(owner *Session, executionSes FeSession, execCtx *ExecCtx, st *tree.PrepareString) (*PrepareStmt, error) {
	sqlMode := effectivePreparedSQLMode(owner, executionSes)
	nonuser := executionSes.GetStmtProfile().GetSqlSourceType() == constant.CloudNoUserSql ||
		statementSQLSource(st.Sql, sqlMode) == constant.CloudNoUserSql
	rewritten, innerStmt, remapDb, paramCount, err := prepareStringStatement(execCtx, owner, st.Sql, sqlMode)
	if err != nil {
		return nil, err
	}
	// buildPrepare only understands PrepareStmt and otherwise reparses the
	// original PrepareString text. Pass the already rewritten/remapped AST so
	// authorization and planning see the same policy snapshot that is saved for
	// later EXECUTE and schema-change rebuilds.
	prepareNode := tree.NewPrepareStmt(st.Name, innerStmt)
	prepareNode.Parameters = &tree.ParameterRange{First: 1, Count: paramCount}
	defer prepareNode.Free()

	previousRemapDb := execCtx.remapDb
	execCtx.remapDb = remapDb
	prepareStmt, err := createPrepareStmtInSession(execCtx, owner, executionSes, rewritten, prepareNode, innerStmt, sqlMode)
	execCtx.remapDb = previousRemapDb
	if err != nil {
		innerStmt.Free()
		return nil, err
	}
	prepareStmt.IsCloudNonuser = nonuser

	if err = owner.SetPrepareStmt(execCtx.reqCtx, prepareStmt.Name, prepareStmt); err != nil {
		prepareStmt.Close()
		return nil, err
	}
	return prepareStmt, nil
}

func optionalRewritesEnabled(execCtx *ExecCtx, ses *Session) bool {
	if execCtx.input != nil && execCtx.input.rewritePolicy != nil {
		return execCtx.input.rewritePolicy.sessionEnabled
	}
	return ses.rewriteEnabled.Load()
}

func prepareStringStatement(execCtx *ExecCtx, ses *Session, sql string, sqlMode string) (string, tree.Statement, map[string]string, int, error) {
	rewritten := sql
	var err error
	if execCtx.rewriteEnabled {
		rewritten, err = rewriteSQLFromMaterializedPolicy(execCtx.reqCtx, execCtx.sqlOfStmt, sql, optionalRewritesEnabled(execCtx, ses))
		if err != nil {
			return sql, nil, nil, 0, err
		}
	}

	v, err := ses.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		return rewritten, nil, nil, 0, err
	}

	stmts, diagnostics, err := mysql.ParseWithSQLModeAndDiagnostics(
		execCtx.reqCtx,
		rewritten,
		v.(int64),
		sqlMode,
	)
	if err != nil {
		if _, ok := err.(*moerr.Error); !ok {
			err = moerr.NewRawParseError(execCtx.reqCtx, err.Error())
		}
		return rewritten, nil, nil, 0, err
	}
	if len(stmts) != 1 {
		for _, stmt := range stmts {
			stmt.Free()
		}
		return rewritten, nil, nil, 0, moerr.NewInvalidInput(execCtx.reqCtx,
			"prepared statement must contain exactly one statement")
	}

	var remapDb map[string]string
	if execCtx.rewriteEnabled {
		if err = addStatementRewriteHints(execCtx.reqCtx, stmts, rewritten, sqlMode, execCtx.input); err != nil {
			stmts[0].Free()
			return rewritten, nil, nil, 0, err
		}
		remaps, err := extractRemapDbByStatementWithSQLMode(execCtx.reqCtx, rewritten, sqlMode)
		if err != nil {
			stmts[0].Free()
			return rewritten, nil, nil, 0, err
		}
		if err = applyRemapDbByStatement(execCtx.reqCtx, stmts, remaps); err != nil {
			stmts[0].Free()
			return rewritten, nil, nil, 0, err
		}
		remapDb = remaps[0]
	}
	if execCtx.ses == ses && isTopLevelClientStatement(ses, execCtx, execCtx.input) {
		appendJSONTablePolicyWarnings(ses, diagnostics.JSONTablePolicyWarnings[0])
	}
	return rewritten, stmts[0], remapDb, diagnostics.ParamCount, nil
}

// handlePrepareString
func handlePrepareString(ses FeSession, execCtx *ExecCtx, st *tree.PrepareString) (*PrepareStmt, error) {
	return doPrepareString(ses.(*Session), execCtx, st)
}

func createPrepareStmt(
	execCtx *ExecCtx,
	ses *Session,
	originSQL string,
	stmt tree.Statement,
	saveStmt tree.Statement) (*PrepareStmt, error) {
	return createPrepareStmtInSession(execCtx, ses, ses, originSQL, stmt, saveStmt, sessionSQLModeForParser(ses))
}

func createPrepareStmtInSession(
	execCtx *ExecCtx,
	owner *Session,
	executionSes FeSession,
	originSQL string,
	stmt tree.Statement,
	saveStmt tree.Statement,
	sqlMode string) (*PrepareStmt, error) {
	// Check the parsed payload of both protocol and SQL PREPARE before planning.
	if owner != nil && executionSes == owner {
		if err := owner.checkExecutionAccountStatement(execCtx.reqCtx, saveStmt); err != nil {
			return nil, err
		}
	}
	// MySQL rejects preparing user DDL with ER_UNSUPPORTED_PS. PDO uses
	// this specific diagnostic to retry the statement via the text protocol.
	switch saveStmt.(type) {
	case *tree.CreateUser, *tree.AlterUser:
		return nil, moerr.NewUnsupportedPS(execCtx.reqCtx)
	}
	if isTableMaintenanceStmt(saveStmt) {
		return nil, moerr.NewUnsupportedPS(execCtx.reqCtx)
	}
	// Nested planning may change the session's current statement. Capture the
	// owner statement now; neighboring statements in the request are irrelevant.
	nonuser := executionSes.GetStmtProfile().GetSqlSourceType() == constant.CloudNoUserSql
	// A preceding statement may have run nested/background SQL and left the
	// compiler context pointing at a temporary ExecCtx that has already been
	// closed. PREPARE plans synchronously against the current request context.
	if execCtx.proc != nil {
		executionSes.GetTxnCompileCtx().SetExecCtx(execCtx)
	}

	cloneSQL := preparedCloneSQL(saveStmt, executionSes.GetTxnCompileCtx().DefaultDatabase())
	executionProc := owner.proc
	if executionSes.IsBackgroundSession() {
		executionProc = execCtx.proc
	}
	var preparePlan *plan.Plan
	var protected *publishedViewAttempt
	var manifestChanged bool
	protocolVersion := currentProtocolVersion(executionProc)
	var keys plan2.PreparedIntegerEqualities
	err := execCtx.withRootSQL(originSQL, sqlMode, func() (err error) {
		if parsed, ok := stmt.(*tree.PrepareStmt); ok {
			previous := execCtx.reqCtx
			execCtx.reqCtx = plan2.WithPreparedIntegerEqualities(previous, parsed.Parameters, nil, &keys)
			defer func() { execCtx.reqCtx = previous }()
		}
		preparePlan, protected, manifestChanged, err = tryBuildPublishedViewPrepare(execCtx, executionSes, stmt)
		if err != nil {
			return err
		}
		if protected != nil {
			stats, err := protected.authorizePrepared(execCtx.reqCtx, owner, saveStmt, protected.bound.Plan)
			statistic.StatsInfoFromContext(execCtx.reqCtx).PermissionAuth.Add(&stats)
			return err
		}
		if preparePlan != nil {
			return authorizeBuiltPlan(execCtx.reqCtx, executionSes, stmt, preparePlan, statistic.StatsInfoFromContext(executionSes.GetTxnCompileCtx().GetContext()))
		}
		preparePlan, err = buildPlanWithAuthorization(execCtx.reqCtx, executionSes, executionSes.GetTxnCompileCtx(), stmt)
		return err
	})
	if err != nil {
		return nil, err
	}
	prepareTs := currentTxnSnapshotTSForProcess(executionProc)

	prepareSchedulingIntent := querySchedulingIntentForStatementWithSQLMode(
		owner, originSQL, sqlMode)
	var comp *compile.Compile
	groupConcatMaxLen := sessionGroupConcatMaxLen(owner)
	prepareControl := preparePlan.GetDcl().GetPrepare()
	legacyIDs, err := legacyEmptyResultScanIDs(prepareControl.GetPlan())
	if err != nil {
		return nil, err
	}
	if len(legacyIDs) != 0 {
		// PREPARE exposes the saved column definitions before EXECUTE runs the
		// ordinary result-scan privilege check.
		authStats, err := checkPrivilege(owner.GetService(), legacyIDs, execCtx.reqCtx, owner)
		if err != nil {
			return nil, err
		}
		statistic.StatsInfoFromContext(execCtx.reqCtx).PermissionAuth.Add(&authStats)
	}
	_, isQueryPlan := prepareControl.Plan.Plan.(*plan.Plan_Query)
	var roleRules *roleRuleCache
	var optionalRewrites bool
	if execCtx.input != nil && execCtx.input.rewritePolicy != nil {
		roleRules = execCtx.input.rewritePolicy.roleRules
		optionalRewrites = execCtx.input.rewritePolicy.sessionEnabled
	}
	if !manifestChanged && !executionSes.IsBackgroundSession() &&
		isQueryPlan && canCachePreparedMetadataCompile(saveStmt) &&
		shouldCachePrepareCompile(prepareControl.Plan) &&
		(!prepareSchedulingIntent.Explicit ||
			schedule.ValidateSchedulingIntent(prepareSchedulingIntent) != "") {
		//only DQL & DML will pre compile
		comp, err = createCompile(execCtx, executionSes, executionProc, originSQL, originSQL, &sqlMode, saveStmt, prepareControl.Plan, owner.GetOutputCallback(execCtx), true, groupConcatMaxLen, nil, nil)
		if err != nil {
			if !moerr.IsMoErrCode(err, moerr.ErrCantCompileForPrepare) {
				return nil, err
			}
		}
		// do not save ap query now()
		if comp != nil && !comp.IsTpQuery() {
			comp.SetIsPrepare(false)
			comp.Release()
			comp = nil
		}
	}

	prepareStmt := &PrepareStmt{
		Name:                  preparePlan.GetDcl().GetPrepare().GetName(),
		Sql:                   originSQL,
		compile:               comp,
		groupConcatMaxLen:     groupConcatMaxLen,
		PreparePlan:           preparePlan,
		PrepareStmt:           saveStmt,
		rebindPublishedView:   protected != nil,
		recheckPublishedView:  manifestChanged,
		NativeMode:            mysql.HasMatrixOneNativeSQLMode(sqlMode),
		NoUnsignedSubtraction: mysql.HasSQLMode(sqlMode, mysql.SQLModeNoUnsignedSubtraction),
		OnlyFullGroupBy:       mysql.HasSQLMode(sqlMode, "ONLY_FULL_GROUP_BY"),
		onlyFullGroupBySet:    true,
		NoBackslashEscapes:    mysql.HasSQLMode(sqlMode, "NO_BACKSLASH_ESCAPES"),
		noBackslashEscapesSet: true,
		timeZone:              executionSes.GetTimeZone(),
		remapDb:               maps.Clone(execCtx.remapDb),
		defaultDatabase:       executionSes.GetTxnCompileCtx().GetDatabase(),
		tempTableVersion:      owner.GetTempTableVersion(),
		ddlVersion:            owner.getDDLVersion(),
		cloneSQL:              cloneSQL,
		protocolVersion:       protocolVersion,
		getFromSendLongData:   make(map[int]struct{}),
		schedulingSQLMode:     sqlMode,
		countChangedRows:      owner.updateChangedRows(),
		roleRules:             roleRules,
		optionalRewrites:      optionalRewrites,
	}
	if parsed, ok := stmt.(*tree.PrepareStmt); ok {
		prepareStmt.parameters = parsed.Parameters
		prepareStmt.integerEqualities = keys
	}
	if cw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
		prepareStmt.userVariableTypes = append([]userVariableTypeDependency(nil), cw.userVarTypes...)
	}

	_, ok := preparePlan.GetDcl().Control.(*plan.DataControl_Prepare)
	if ok {
		resper := execCtx.resper
		if executionSes.IsBackgroundSession() {
			resper = owner.GetResponser()
		}
		writer := resper.MysqlRrWr()
		if showMetaColumns(saveStmt) != nil {
			// SQL PREPARE publishes no columns. Defer catalog checks to EXECUTE.
			if mp, ok := writer.(*MysqlProtocolImpl); ok && owner.GetCmd() == COM_STMT_PREPARE {
				prepareStmt.ColDefData, err = mp.prepareShowMeta(execCtx.reqCtx, owner, saveStmt)
				if err != nil {
					return nil, err
				}
			}
		} else {
			columns := getPreparedResultColumns(prepareStmt, sessionTxnHaveDDL(executionSes))
			if prepareStmt.ColDefData, err = writer.MakeColumnDefData(execCtx.reqCtx, columns, preparedResultOriginsQuery(prepareStmt.PrepareStmt, preparePlan)); err != nil {
				logutil.Errorf("Error make column def data for prepare statement: %v", err)
			}
		}
	}
	prepareStmt.IsCloudNonuser = nonuser
	prepareStmt.Ts = prepareTs
	return prepareStmt, nil
}

func preparedCloneSQL(stmt tree.Statement, defaultDatabase string) string {
	clone, ok := stmt.(*tree.CloneTable)
	if !ok {
		return ""
	}
	executionClone := *clone
	executionClone.SrcTable = clone.SrcTable
	executionClone.CreateTable = clone.CreateTable
	if executionClone.SrcTable.SchemaName == "" {
		executionClone.SrcTable.SchemaName = tree.Identifier(defaultDatabase)
	}
	executionClone.SrcTable.ExplicitSchema = true
	if executionClone.CreateTable.Table.SchemaName == "" && executionClone.ToAccountOpt == nil {
		executionClone.CreateTable.Table.SchemaName = tree.Identifier(defaultDatabase)
	}
	executionClone.CreateTable.Table.ExplicitSchema =
		executionClone.CreateTable.Table.SchemaName != ""
	return tree.StringWithOpts(
		&executionClone,
		dialect.MYSQL,
		tree.WithQuoteIdentifier(),
		tree.WithSingleQuoteString(),
	)
}

func freshPreparedCloneStatement(
	ctx context.Context,
	prepareStmt *PrepareStmt,
) (tree.Statement, bool, error) {
	if prepareStmt == nil {
		return nil, false, moerr.NewInternalError(ctx, "prepared statement is nil")
	}
	if prepareStmt.cloneSQL == "" {
		return prepareStmt.PrepareStmt, false, nil
	}
	stmts, err := mysql.ParseWithSQLMode(ctx, prepareStmt.cloneSQL, 0, prepareStmt.schedulingSQLMode)
	if err != nil {
		return nil, false, err
	}
	if len(stmts) != 1 {
		for _, stmt := range stmts {
			stmt.Free()
		}
		return nil, false, moerr.NewInternalError(ctx, "prepared clone SQL must contain exactly one statement")
	}
	if _, ok := stmts[0].(*tree.CloneTable); !ok {
		stmts[0].Free()
		return nil, false, moerr.NewInternalError(ctx, "prepared clone SQL did not parse as CLONE TABLE")
	}
	return stmts[0], true, nil
}

func doDeallocate(ses *Session, execCtx *ExecCtx, st *tree.Deallocate) error {
	return doDeallocateInSession(ses, ses, execCtx, st)
}

func doDeallocateInSession(owner *Session, executionSes FeSession, execCtx *ExecCtx, st *tree.Deallocate) error {
	deallocatePlan, err := buildPlanWithAuthorization(execCtx.reqCtx, executionSes, executionSes.GetTxnCompileCtx(), st)
	if err != nil {
		return err
	}
	name := deallocatePlan.GetDcl().GetDeallocate().GetName()
	if !owner.RemovePrepareStmt(name) {
		return moerr.NewUnknownStmtHandler(execCtx.reqCtx, name, "DEALLOCATE PREPARE")
	}
	return nil
}

func doReset(ctx context.Context, ses *Session, st *tree.Reset) error {
	prepareStmt, err := ses.GetPrepareStmt(ctx, string(st.Name))
	if err != nil {
		return err
	}
	prepareStmt.resetBinaryParamState()
	return nil
}

// handleDeallocate
func handleDeallocate(ses FeSession, execCtx *ExecCtx, st *tree.Deallocate) error {
	return doDeallocate(ses.(*Session), execCtx, st)
}

// handleReset
func handleReset(ses FeSession, execCtx *ExecCtx, st *tree.Reset) error {
	return doReset(execCtx.reqCtx, ses.(*Session), st)
}

func handleCreatePublication(ses FeSession, execCtx *ExecCtx, cp *tree.CreatePublication) error {
	return doCreatePublication(execCtx.reqCtx, ses.(*Session), cp)
}

func handleCreateSubscription(ses FeSession, execCtx *ExecCtx, cs *tree.CreateSubscription) error {
	return doCreateSubscription(execCtx.reqCtx, ses.(*Session), cs)
}

func handleAlterPublication(ses FeSession, execCtx *ExecCtx, ap *tree.AlterPublication) error {
	return doAlterPublication(execCtx.reqCtx, ses.(*Session), ap)
}

func handleDropPublication(ses FeSession, execCtx *ExecCtx, dp *tree.DropPublication) error {
	return doDropPublication(execCtx.reqCtx, ses.(*Session), dp)
}

func handleDropCcprSubscription(ses FeSession, execCtx *ExecCtx, dcs *tree.DropCcprSubscription) error {
	return doDropCcprSubscription(execCtx.reqCtx, ses.(*Session), dcs)
}

func handleResumeCcprSubscription(ses FeSession, execCtx *ExecCtx, rcs *tree.ResumeCcprSubscription) error {
	return doResumeCcprSubscription(execCtx.reqCtx, ses.(*Session), rcs)
}

func handlePauseCcprSubscription(ses FeSession, execCtx *ExecCtx, pcs *tree.PauseCcprSubscription) error {
	return doPauseCcprSubscription(execCtx.reqCtx, ses.(*Session), pcs)
}

func handleCreateStage(ses FeSession, execCtx *ExecCtx, cs *tree.CreateStage) error {
	return doCreateStage(execCtx.reqCtx, ses.(*Session), cs)
}

func handleAlterStage(ses FeSession, execCtx *ExecCtx, as *tree.AlterStage) error {
	return doAlterStage(execCtx.reqCtx, ses.(*Session), as)
}

func handleDropStage(ses FeSession, execCtx *ExecCtx, ds *tree.DropStage) error {
	return doDropStage(execCtx.reqCtx, ses.(*Session), ds)
}

func handleRemoveStageFiles(ses FeSession, execCtx *ExecCtx, rs *tree.RemoveStageFiles) error {
	return doRemoveStageFiles(execCtx.reqCtx, ses.(*Session), rs)
}

func handleCreateSnapshot(ses *Session, execCtx *ExecCtx, ct *tree.CreateSnapShot) error {
	return doCreateSnapshot(execCtx.reqCtx, ses, ct)
}

func handleDropSnapshot(ses *Session, execCtx *ExecCtx, ct *tree.DropSnapShot) error {
	return doDropSnapshot(execCtx.reqCtx, ses, ct)
}

func handleRestoreSnapshot(ses *Session, execCtx *ExecCtx, rs *tree.RestoreSnapShot) (statistic.StatsArray, error) {
	return doRestoreSnapshot(execCtx.reqCtx, ses, rs)
}

func handleCreatePitr(ses *Session, execCtx *ExecCtx, cp *tree.CreatePitr) error {
	return doCreatePitr(execCtx.reqCtx, ses, cp)
}

func handleDropPitr(ses *Session, execCtx *ExecCtx, dp *tree.DropPitr) error {
	return doDropPitr(execCtx.reqCtx, ses, dp)
}

func handleAlterPitr(ses *Session, execCtx *ExecCtx, ap *tree.AlterPitr) error {
	return doAlterPitr(execCtx.reqCtx, ses, ap)
}

func handleRestorePitr(ses *Session, execCtx *ExecCtx, rp *tree.RestorePitr) (statistic.StatsArray, error) {
	return doRestorePitr(execCtx.reqCtx, ses, rp)
}

// handleCreateAccount creates a new user-level tenant in the context of the tenant SYS
// which has been initialized.
func handleCreateAccount(ses FeSession, execCtx *ExecCtx, ca *tree.CreateAccount, proc *process.Process) error {
	//step1 : create new account.
	var err error
	create := &createAccount{
		IfNotExists:  ca.IfNotExists,
		IdentTyp:     ca.AuthOption.IdentifiedType.Typ,
		StatusOption: ca.StatusOption,
		Comment:      ca.Comment,
	}

	b := strParamBinder{
		ctx:    execCtx.reqCtx,
		params: proc.GetPrepareParams(),
	}
	create.Name = b.bind(ca.Name)
	create.AdminName = b.bind(ca.AuthOption.AdminName)
	create.IdentStr = b.bindIdentStr(&ca.AuthOption.IdentifiedType)
	if b.err != nil {
		return b.err
	}

	bh := ses.GetBackgroundExec(execCtx.reqCtx)
	defer bh.Close()

	err = bh.Exec(execCtx.reqCtx, "begin;")
	defer func() {
		err = finishTxn(execCtx.reqCtx, bh, err)
	}()
	if err != nil {
		return err
	}

	return InitGeneralTenant(execCtx.reqCtx, bh, ses.(*Session), create)
}

func handleDropAccount(ses FeSession, execCtx *ExecCtx, da *tree.DropAccount, proc *process.Process) error {
	var err error
	drop := &dropAccount{
		IfExists: da.IfExists,
	}

	b := strParamBinder{
		ctx:    execCtx.reqCtx,
		params: proc.GetPrepareParams(),
	}
	drop.Name = b.bind(da.Name)
	if b.err != nil {
		return b.err
	}

	bh := ses.GetBackgroundExec(execCtx.reqCtx, &BackgroundExecOption{
		forcePessimisticRC: true,
		catalogMaintenance: true,
	})
	defer bh.Close()

	err = bh.Exec(execCtx.reqCtx, "begin;")
	defer func() {
		err = finishTxn(execCtx.reqCtx, bh, err)
	}()
	if err != nil {
		return err
	}

	return doDropAccount(execCtx.reqCtx, bh, ses.(*Session), drop)
}

// handleDropAccount drops a new user-level tenant
func handleAlterAccount(ses FeSession, execCtx *ExecCtx, st *tree.AlterAccount, proc *process.Process) error {
	aa := &alterAccount{
		IfExists:     st.IfExists,
		StatusOption: st.StatusOption,
		Comment:      st.Comment,
	}

	b := strParamBinder{
		ctx:    execCtx.reqCtx,
		params: proc.GetPrepareParams(),
	}

	aa.Name = b.bind(st.Name)
	if st.AuthOption.Exist {
		aa.AuthExist = true
		aa.AdminName = b.bind(st.AuthOption.AdminName)
		aa.IdentTyp = st.AuthOption.IdentifiedType.Typ
		aa.IdentStr = b.bindIdentStr(&st.AuthOption.IdentifiedType)
	}
	if b.err != nil {
		return b.err
	}

	return doAlterAccount(execCtx.reqCtx, ses.(*Session), aa)
}

// handleAlterDatabaseConfig alter a database's mysql_compatibility_mode
func handleAlterDataBaseConfig(ses FeSession, execCtx *ExecCtx, ad *tree.AlterDataBaseConfig) error {
	return doAlterDatabaseConfig(execCtx.reqCtx, ses.(*Session), ad)
}

// handleAlterAccountConfig alter a account's mysql_compatibility_mode
func handleAlterAccountConfig(ses FeSession, execCtx *ExecCtx, st *tree.AlterDataBaseConfig) error {
	return doAlterAccountConfig(execCtx.reqCtx, ses.(*Session), st)
}

// applyUserDDL validates the entire user list before changing any accounts.
// These spellings select the existing password path. Report a translation
// only if the DDL succeeded, and never claim support for a new wire plugin.
func applyUserDDL(ctx context.Context, ses *Session, users []*tree.User, apply func() error) error {
	var aliases []string
	for _, u := range users {
		auth := u.AuthOption
		if auth == nil || auth.Plugin == nil {
			continue
		}
		switch plugin := strings.ToLower(*auth.Plugin); plugin {
		case AuthNativePassword:
		case "caching_sha2_password", "sha256_password":
			aliases = append(aliases, plugin)
		default:
			err := moerr.NewNotSupported(ctx, "authentication plugin in IDENTIFIED WITH")
			return moerr.WithMySQLDiagnostic(err, moerr.ER_PLUGIN_IS_NOT_LOADED, moerr.MySQLDefaultSqlState)
		}
	}
	if err := apply(); err != nil {
		return err
	}
	for _, plugin := range aliases {
		ses.AppendWarningDiagnostic(moerr.ER_WARN_LEGACY_SYNTAX_CONVERTED,
			fmt.Sprintf("Authentication plugin '%s' was translated to '%s' for this statement", plugin, AuthNativePassword))
	}
	return nil
}

// handleCreateUser creates the user for the tenant
func handleCreateUser(ses FeSession, execCtx *ExecCtx, st *tree.CreateUser) error {
	tenant := ses.GetTenantInfo()

	cu := &createUser{
		IfNotExists:        st.IfNotExists,
		Role:               st.Role,
		Users:              make([]*user, 0, len(st.Users)),
		MiscOpt:            st.MiscOpt,
		CommentOrAttribute: st.CommentOrAttribute,
	}

	for _, u := range st.Users {
		v := user{
			Username: u.Username,
			Hostname: u.Hostname,
		}
		if u.AuthOption != nil {
			v.AuthExist = true
			v.IdentTyp = u.AuthOption.Typ
			switch v.IdentTyp {
			case tree.AccountIdentifiedByPassword,
				tree.AccountIdentifiedWithSSL:
				var err error
				v.IdentStr, err = unboxExprStr(execCtx.reqCtx, u.AuthOption.Str)
				if err != nil {
					return err
				}
			}
		}
		cu.Users = append(cu.Users, &v)
	}

	session := ses.(*Session)
	return applyUserDDL(execCtx.reqCtx, session, st.Users, func() error {
		return InitUser(execCtx.reqCtx, session, tenant, cu)
	})
}

// handleDropUser drops the user for the tenant
func handleDropUser(ses FeSession, execCtx *ExecCtx, du *tree.DropUser) error {
	return doDropUser(execCtx.reqCtx, ses.(*Session), du)
}

func handleAlterUser(ses FeSession, execCtx *ExecCtx, st *tree.AlterUser) error {
	au := &alterUser{
		IfExists: st.IfExists,
		Users:    make([]*user, 0, len(st.Users)),
		Role:     st.Role,
		MiscOpt:  st.MiscOpt,

		CommentOrAttribute: st.CommentOrAttribute,
	}

	for _, su := range st.Users {
		u := &user{
			Username: su.Username,
			Hostname: su.Hostname,
		}
		if su.AuthOption != nil {
			u.AuthExist = true
			u.IdentTyp = su.AuthOption.Typ
			switch u.IdentTyp {
			case tree.AccountIdentifiedByPassword,
				tree.AccountIdentifiedWithSSL:
				var err error
				u.IdentStr, err = unboxExprStr(execCtx.reqCtx, su.AuthOption.Str)
				if err != nil {
					return err
				}
			}
		}
		au.Users = append(au.Users, u)
	}
	session := ses.(*Session)
	return applyUserDDL(execCtx.reqCtx, session, st.Users, func() error {
		return doAlterUser(execCtx.reqCtx, session, au)
	})
}

// handleCreateRole creates the new role
func handleCreateRole(ses FeSession, execCtx *ExecCtx, cr *tree.CreateRole) error {
	tenant := ses.GetTenantInfo()

	//step1 : create the role
	return InitRole(execCtx.reqCtx, ses.(*Session), tenant, cr)
}

// handleDropRole drops the role
func handleDropRole(ses FeSession, execCtx *ExecCtx, dr *tree.DropRole) error {
	return doDropRole(execCtx.reqCtx, ses.(*Session), dr)
}

// handleAlterRole renames the role
func handleAlterRole(ses FeSession, execCtx *ExecCtx, ar *tree.AlterRole) error {
	return doAlterRole(execCtx.reqCtx, ses.(*Session), ar)
}

func handleCreateFunction(ses FeSession, execCtx *ExecCtx, cf *tree.CreateFunction) error {
	tenant := ses.GetTenantInfo()
	return InitFunction(ses.(*Session), execCtx, tenant, cf)
}

func handleDropFunction(ses FeSession, execCtx *ExecCtx, df *tree.DropFunction, proc *process.Process) error {
	return doDropFunction(execCtx.reqCtx, ses.(*Session), df, func(path string) error {
		return proc.Base.FileService.Delete(execCtx.reqCtx, path)
	})
}
func handleCreateProcedure(ses FeSession, execCtx *ExecCtx, cp *tree.CreateProcedure) error {
	tenant := ses.GetTenantInfo()

	return InitProcedure(execCtx.reqCtx, ses.(*Session), tenant, cp)
}

func handleDropProcedure(ses FeSession, execCtx *ExecCtx, dp *tree.DropProcedure) error {
	return doDropProcedure(execCtx.reqCtx, ses.(*Session), dp)
}

func handleCallProcedure(ses FeSession, execCtx *ExecCtx, call *tree.CallStmt, bg bool) error {
	var affectedRows int64
	var diagnostics *Session
	switch caller := ses.(type) {
	case *Session:
		if isTopLevelClientStatement(caller, execCtx, execCtx.input) {
			diagnostics = caller
		}
	case *backSession:
		if caller.procedure != nil {
			diagnostics = caller.procedure.diagnostics
		}
	}
	var scope *procedureExecutionScope
	if diagnostics != nil {
		scope = &procedureExecutionScope{diagnostics: diagnostics, foundRows: execCtx.proc.GetFoundRows()}
	}
	results, err := doInterpretCall(
		execCtx.reqCtx,
		ses,
		call,
		bg,
		procedureCallerAffectedRows(execCtx),
		&affectedRows,
		scope,
	)
	if err != nil {
		return err
	}
	if scope != nil && execCtx.proc != nil {
		// Delay caller publication until the whole CALL has succeeded.
		execCtx.proc.StageFoundRows(scope.foundRows)
	}
	execCtx.runResult = &util.RunResult{AffectRows: normalizeProcedureAffectedRows(affectedRows)}

	ses.SetMysqlResultSet(nil)
	execCtx.results = results
	return nil
}

func procedureCallerAffectedRows(execCtx *ExecCtx) int64 {
	if execCtx.proc == nil {
		return 0
	}
	return execCtx.proc.GetAffectedRows()
}

func normalizeProcedureAffectedRows(affectedRows int64) uint64 {
	if affectedRows < 0 {
		return 0
	}
	return uint64(affectedRows)
}

// handleGrantRole grants the role
func handleGrantRole(ses FeSession, execCtx *ExecCtx, gr *tree.GrantRole) error {
	return doGrantRole(execCtx.reqCtx, ses.(*Session), gr)
}

// handleRevokeRole revokes the role
func handleRevokeRole(ses FeSession, execCtx *ExecCtx, rr *tree.RevokeRole) error {
	return doRevokeRole(execCtx.reqCtx, ses.(*Session), rr)
}

// handleGrantRole grants the privilege to the role
func handleGrantPrivilege(ses FeSession, execCtx *ExecCtx, gp *tree.GrantPrivilege) (err error) {
	ctx := execCtx.reqCtx
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	return doGrantPrivilege(ctx, ses, gp, bh)
}

// handleRevokePrivilege revokes the privilege from the user or role
func handleRevokePrivilege(ses FeSession, execCtx *ExecCtx, rp *tree.RevokePrivilege) (err error) {
	ctx := execCtx.reqCtx
	bh := ses.GetBackgroundExec(ctx)
	defer bh.Close()

	// put it into the single transaction
	err = bh.Exec(ctx, "begin;")
	defer func() {
		err = finishTxn(ctx, bh, err)
	}()
	if err != nil {
		return err
	}

	return doRevokePrivilege(ctx, ses, rp, bh)
}

// handleSwitchRole switches the role to another role
func handleSwitchRole(ses FeSession, execCtx *ExecCtx, sr *tree.SetRole) error {
	return doSwitchRole(execCtx.reqCtx, ses.(*Session), sr)
}

func doKill(ses *Session, execCtx *ExecCtx, k *tree.Kill) error {
	var err error
	//true: kill a connection
	//false: kill a query in a connection
	idThatKill := uint64(ses.GetConnectionID())
	if !k.Option.Exist || k.Option.Typ == tree.KillTypeConnection {
		err = getRtMgr(ses.GetService()).kill(execCtx.reqCtx, true, idThatKill, k.ConnectionId, "")
	} else {
		err = getRtMgr(ses.GetService()).kill(execCtx.reqCtx, false, idThatKill, k.ConnectionId, k.StmtOption.StatementId)
	}
	return err
}

// handleKill kill a connection or query
func handleKill(ses *Session, execCtx *ExecCtx, k *tree.Kill) error {
	err := doKill(ses, execCtx, k)
	if err != nil {
		return err
	}
	return err
}

// handleShowAccounts lists the info of accounts
func handleShowAccounts(ses FeSession, execCtx *ExecCtx, sa *tree.ShowAccounts) error {
	err := doShowAccounts(execCtx.reqCtx, ses.(*Session), sa)
	if err != nil {
		return err
	}
	return err
}

// handleShowRecoveryWindow lists the info of recovery window
func handleShowRecoveryWindow(ses FeSession, execCtx *ExecCtx, srw *tree.ShowRecoveryWindow) error {
	err := doShowRecoveryWindow(execCtx.reqCtx, ses.(*Session), srw)
	if err != nil {
		return err
	}
	return err
}

// A prepared SHOW COLLATION has a compiled catalog query. Stream its rows
// using the prepared column types instead of sending a text-protocol result.
type preparedShowCollation struct{ *tree.ShowCollation }

func (*preparedShowCollation) StmtKind() tree.StmtKind {
	return tree.MakeStmtKind(tree.OUTPUT_RESULT_ROW, tree.RESP_STREAM_RESULT_ROW, tree.EXEC_IN_ENGINE)
}

// handleShowCollation lists the info of collation
func handleShowCollation(ses FeSession, execCtx *ExecCtx, sc *tree.ShowCollation) error {
	err := doShowCollation(ses.(*Session), execCtx, execCtx.proc, sc)
	if err != nil {
		return err
	}
	return err
}

func doShowCollation(ses *Session, execCtx *ExecCtx, proc *process.Process, sc *tree.ShowCollation) error {
	var err error
	var bat *batch.Batch
	// var outputBatches []*batch.Batch

	// Construct the columns.
	col1 := new(MysqlColumn)
	col1.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col1.SetName("Collation")

	col2 := new(MysqlColumn)
	col2.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col2.SetName("Charset")

	col3 := new(MysqlColumn)
	col3.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	col3.SetName("Id")

	col4 := new(MysqlColumn)
	col4.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col4.SetName("Default")

	col5 := new(MysqlColumn)
	col5.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col5.SetName("Compiled")

	col6 := new(MysqlColumn)
	col6.SetColumnType(defines.MYSQL_TYPE_LONG)
	col6.SetName("Sortlen")

	col7 := new(MysqlColumn)
	col7.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	col7.SetName("Pad_attribute")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)
	mrs.AddColumn(col5)
	mrs.AddColumn(col6)
	mrs.AddColumn(col7)

	var hasLike = false
	var likePattern = ""
	var isIlike = false
	if sc.Like != nil {
		hasLike = true
		if sc.Like.Op == tree.ILIKE {
			isIlike = true
		}
		likePattern = sqlcompat.ToLower(sc.Like.Right.String())
	}

	// Construct the rows.
	rows := make([][]interface{}, 0, len(Collations))
	for _, collation := range Collations {
		if hasLike {
			s := collation.collationName
			if isIlike {
				s = sqlcompat.ToLower(s)
			}
			if !WildcardMatch(likePattern, s) {
				continue
			}
		}
		row := make([]interface{}, 7)
		row[0] = collation.collationName
		row[1] = collation.charset
		row[2] = collation.id
		row[3] = collation.isDefault
		row[4] = collation.isCompiled
		row[5] = collation.sortLen
		row[6] = collation.padAttribute
		rows = append(rows, row)
	}

	bat, _, err = convertRowsIntoBatch(ses.GetMemPool(), mrs.Columns, rows)
	defer cleanBatch(ses.GetMemPool(), bat)
	if err != nil {
		return err
	}

	if sc.Where != nil {
		binder := plan2.NewDefaultBinder(execCtx.reqCtx, nil, nil, plan2.Type{Id: int32(types.T_varchar), Width: types.MaxVarcharLen}, []string{"collation", "charset", "id", "default", "compiled", "sortlen", "pad_attribute"})
		planExpr, err := binder.BindExpr(sc.Where.Expr, 0, false)
		if err != nil {
			return err
		}

		executor, err := colexec.NewExpressionExecutor(proc, planExpr)
		if err != nil {
			return err
		}
		vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			executor.Free()
			return err
		}

		bs := vector.MustFixedColWithTypeCheck[bool](vec)
		sels := vector.GetSels()
		for i, b := range bs {
			if b {
				sels = append(sels, int64(i))
			}
		}
		executor.Free()

		bat.Shrink(sels, false)
		vector.PutSels(sels)
		v0, area0 := vector.MustVarlenaRawData(bat.Vecs[0])
		v1, area1 := vector.MustVarlenaRawData(bat.Vecs[1])
		v2 := vector.MustFixedColWithTypeCheck[int64](bat.Vecs[2])
		v3, area3 := vector.MustVarlenaRawData(bat.Vecs[3])
		v4, area4 := vector.MustVarlenaRawData(bat.Vecs[4])
		v5 := vector.MustFixedColWithTypeCheck[int32](bat.Vecs[5])
		v6, area6 := vector.MustVarlenaRawData(bat.Vecs[6])
		rows = rows[:len(v0)]
		for i := range v0 {
			rows[i][0] = v0[i].GetString(area0)
			rows[i][1] = v1[i].GetString(area1)
			rows[i][2] = v2[i]
			rows[i][3] = v3[i].GetString(area3)
			rows[i][4] = v4[i].GetString(area4)
			rows[i][5] = v5[i]
			rows[i][6] = v6[i].GetString(area6)
		}
	}

	//sort by name
	slices.SortFunc(rows, func(a, b []interface{}) int {
		return cmp.Compare(a[0].(string), b[0].(string))
	})

	for _, row := range rows {
		mrs.AddRow(row)
	}

	ses.SetMysqlResultSet(mrs)

	if canSaveQueryResult(execCtx.reqCtx, ses) {
		//already have the batch
		ses.rs, _, _, err = mysqlColDef2PlanResultColDef(mrs.Columns)
		if err != nil {
			return err
		}

		// save query result
		err = saveQueryResult(execCtx.reqCtx, ses,
			func() ([]*batch.Batch, error) {
				return []*batch.Batch{bat}, nil
			},
			nil,
		)
		if err != nil {
			return err
		}
	}

	return err
}

func handleShowPublications(ses FeSession, execCtx *ExecCtx, sp *tree.ShowPublications) error {
	return doShowPublications(execCtx.reqCtx, ses.(*Session), sp)
}

func handleShowSubscriptions(ses FeSession, execCtx *ExecCtx, ss *tree.ShowSubscriptions) error {
	return doShowSubscriptions(execCtx.reqCtx, ses.(*Session), ss)
}

func handleShowPublicationCoverage(ses FeSession, execCtx *ExecCtx, spc *tree.ShowPublicationCoverage) error {
	return doShowPublicationCoverage(execCtx.reqCtx, ses.(*Session), spc)
}

func handleShowCcprSubscriptions(ses FeSession, execCtx *ExecCtx, scs *tree.ShowCcprSubscriptions) error {
	return doShowCcprSubscriptions(execCtx.reqCtx, ses.(*Session), scs)
}

func doShowBackendServers(ses *Session, execCtx *ExecCtx) error {
	// Construct the columns.
	col1 := new(MysqlColumn)
	col1.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col1.SetName("UUID")

	col2 := new(MysqlColumn)
	col2.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col2.SetName("Address")

	col3 := new(MysqlColumn)
	col3.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col3.SetName("Work State")

	col4 := new(MysqlColumn)
	col4.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	col4.SetName("Labels")

	mrs := ses.GetMysqlResultSet()
	mrs.AddColumn(col1)
	mrs.AddColumn(col2)
	mrs.AddColumn(col3)
	mrs.AddColumn(col4)

	var filterLabels = func(labels map[string]string) map[string]string {
		var reservedLabels = map[string]struct{}{
			"os_user":      {},
			"os_sudouser":  {},
			"program_name": {},
		}
		for k := range labels {
			if _, ok := reservedLabels[k]; ok || strings.HasPrefix(k, "_") {
				delete(labels, k)
			}
		}
		return labels
	}

	var appendFn = func(s *metadata.CNService) {
		row := make([]interface{}, 4)
		row[0] = s.ServiceID
		row[1] = s.SQLAddress
		row[2] = s.WorkState.String()
		var labelStr string
		for key, value := range s.Labels {
			labelStr += fmt.Sprintf("%s:%s;", key, strings.Join(value.Labels, ","))
		}
		row[3] = labelStr
		mrs.AddRow(row)
	}

	tenant := ses.GetTenantInfo().GetTenant()
	var se clusterservice.Selector
	labels, err := ParseLabel(getLabelPart(ses.GetUserName()))
	if err != nil {
		return err
	}
	labels["account"] = tenant
	se = clusterservice.NewSelector().SelectByLabel(
		filterLabels(labels), clusterservice.Contain)
	moc := clusterservice.GetMOCluster(ses.GetService())
	moc.ForceRefresh(true)
	if isSysTenant(tenant) {
		u := ses.GetTenantInfo().GetUser()
		// For super use dump and root, we should list all servers.
		if isSuperUser(u) {
			moc.GetCNService(
				clusterservice.NewSelectAll(), func(s metadata.CNService) bool {
					appendFn(&s)
					return true
				})
		} else {
			route.RouteForSuperTenant(
				ses.GetService(),
				se,
				u,
				nil,
				appendFn,
			)
		}
	} else {
		route.RouteForCommonTenant(ses.GetService(), se, nil, appendFn)
	}

	return trySaveQueryResult(execCtx.reqCtx, ses, mrs)
}

func handleShowBackendServers(ses FeSession, execCtx *ExecCtx) error {
	var err error
	if err := doShowBackendServers(ses.(*Session), execCtx); err != nil {
		return err
	}
	return err
}

func handleEmptyStmt(ses FeSession, execCtx *ExecCtx, stmt *tree.EmptyStmt) error {
	var err error
	return err
}

func getExplainOption(reqCtx context.Context, options []tree.OptionElem) (*explain.ExplainOptions, error) {
	return getExplainOptionWithMode(reqCtx, options, "")
}

func getExplainOptionWithMode(reqCtx context.Context, options []tree.OptionElem, mode string) (*explain.ExplainOptions, error) {
	parsed, err := tree.ParseExplainOptions(reqCtx, options, mode)
	if err != nil {
		return nil, err
	}
	return explainOptionsFromParsed(parsed), nil
}

func explainOptionsFromParsed(parsed tree.ParsedExplainOptions) *explain.ExplainOptions {
	es := explain.NewExplainDefaultOptions()
	es.Verbose = parsed.Verbose
	es.Analyze = parsed.Analyze
	es.CheckExpr = parsed.CheckExpr
	switch parsed.Format {
	case "json":
		es.Format = explain.EXPLAIN_FORMAT_JSON
	case "tree":
		es.Format = explain.EXPLAIN_FORMAT_TREE
	case "traditional":
		es.Format = explain.EXPLAIN_FORMAT_TRADITIONAL
	default:
		es.Format = explain.EXPLAIN_FORMAT_TEXT
	}
	return es
}

func buildMoExplainQuery(execCtx *ExecCtx, explainColName string, buffer *explain.ExplainDataBuffer, session *Session, fill outputCallBackFunc) error {
	bat := batch.New([]string{explainColName})
	rs := buffer.Lines
	vs := make([][]byte, len(rs))

	count := 0
	for _, r := range rs {
		str := []byte(r)
		vs[count] = str
		count++
	}
	vs = vs[:count]
	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(session.GetMemPool())
	vector.AppendBytesList(vec, vs, nil, session.GetMemPool())
	bat.Vecs[0] = vec
	bat.SetRowCount(count)

	err := fill(session, execCtx, bat, nil)
	if err != nil {
		return err
	}
	// to trigger save result meta
	err = fill(session, execCtx, nil, nil)
	return err
}

func buildMoExplainPhyPlan(
	execCtx *ExecCtx,
	explainColName string,
	reader *bufio.Reader,
	session *Session,
	fill outputCallBackFunc,
	trace schedule.Trace,
) error {
	bat := batch.New([]string{explainColName})
	vs := make([][]byte, 0)
	count := 0
	for {
		line, err := reader.ReadString('\n')
		if err == io.EOF && len(line) > 0 {
			vs = append(vs, []byte(strings.TrimSuffix(line, "\n")))
			count++
			break
		}
		if err != nil {
			return moerr.NewInvalidInputf(execCtx.reqCtx, "Error when read explain phyplan buffer: %s", err.Error())
		}

		vs = append(vs, []byte(strings.TrimSuffix(line, "\n")))
		count++
	}
	for _, line := range schedule.ExplainLines(trace) {
		vs = append(vs, []byte(line))
		count++
	}

	vs = vs[:count]
	vec := vector.NewVec(types.T_varchar.ToType())
	defer vec.Free(session.GetMemPool())
	vector.AppendBytesList(vec, vs, nil, session.GetMemPool())
	bat.Vecs[0] = vec
	bat.SetRowCount(count)

	err := fill(session, execCtx, bat, nil)
	if err != nil {
		return err
	}
	// to trigger save result meta
	err = fill(session, execCtx, nil, nil)
	return err
}

func buildPlan(
	reqCtx context.Context,
	ses FeSession,
	ctx plan2.CompilerContext,
	stmt tree.Statement,
) (*plan2.Plan, error) {
	return buildPlanWithPrepareMode(reqCtx, ses, ctx, stmt, false)
}

func buildPlanWithPrepareMode(
	reqCtx context.Context,
	ses FeSession,
	ctx plan2.CompilerContext,
	stmt tree.Statement,
	forcePrepare bool,
) (*plan2.Plan, error) {
	return buildPlanWithPrepareOptions(reqCtx, ses, ctx, stmt, forcePrepare, forcePrepare, nil)
}

func buildPlanWithPrepareOptions(
	reqCtx context.Context,
	ses FeSession,
	ctx plan2.CompilerContext,
	stmt tree.Statement,
	forcePrepare bool,
	normalizeParams bool,
	explainSelect *tree.Select,
) (ret *plan2.Plan, err error) {
	// Prepared SHOW rebuilding refreshes admission. Admit that exact statement
	// before planning, so neither a stale decision nor a legacy plan is reused.
	target := authorizationStatement(stmt)
	prepared, isPrepare := target.(*tree.PrepareStmt)
	if isPrepare {
		target = authorizationStatement(prepared.Stmt)
	}
	bindShowMetadataDatabase(target, ctx.DefaultDatabase)
	show, showTables := target.(*tree.ShowTables)
	objectAdmission := showMetadataObjectAdmission(target)
	needsAdmission := showTables && show.Admission == tree.ShowTablesUnadmitted
	if isPrepare && objectAdmission != nil {
		// Rebuild may borrow the stored AST. Discard the preceding admission
		// even when the new privilege check takes a trusted-session bypass.
		*objectAdmission = false
		_, _, _, needsAdmission = showMetadataTarget(target)
	}
	if needsAdmission && ses != nil && !ses.IsBackgroundSession() {
		owner, err := preparedStatementOwner(reqCtx, ses)
		if err != nil {
			return nil, err
		}
		if _, err := authenticateUserCanExecuteStatement(reqCtx, owner, target); err != nil {
			return nil, err
		}
		// Trusted/bypass sessions return before ordinary privilege evaluation.
		if showTables && show.Admission == tree.ShowTablesUnadmitted {
			show.Admission = tree.ShowTablesDatabaseAdmitted
		}
	}
	namedObject := objectAdmission != nil && *objectAdmission
	if namedObject || showTables && show.Admission == tree.ShowTablesObjectAdmitted {
		if owner, ok := ses.(*Session); ok {
			compiler := owner.GetTxnCompileCtx()
			if err := compiler.execCtx.useShowMetadataAuthorizationView(reqCtx, owner, namedObject); err != nil {
				return nil, err
			}
		}
	}
	finishBuild := beginStatementPlanBuild(ctx, ses)
	defer func() { finishBuild(err) }()

	isPrepareStmt := forcePrepare
	if ses != nil {
		accId, err := defines.GetAccountId(reqCtx)
		if err != nil {
			return nil, err
		}
		ses.SetAccountId(accId)

		if len(ses.GetSql()) > 8 {
			prefix := strings.ToLower(ses.GetSql()[:8])
			isPrepareStmt = isPrepareStmt || prefix == "execute " || prefix == "prepare "
		}
	}
	// Handle specific statement types
	if s, ok := stmt.(*tree.Insert); ok {
		if _, ok := s.Rows.Select.(*tree.ValuesClause); ok {
			ret, err = plan2.BuildPlan(ctx, stmt, isPrepareStmt)
			if err != nil {
				return nil, err
			}
		}
	}
	if ret == nil {
		switch stmt := stmt.(type) {
		case *tree.Select, *tree.ParenSelect, *tree.ValuesStatement,
			*tree.Update, *tree.Delete, *tree.Insert,
			*tree.ShowDatabases, *tree.ShowTables, *tree.ShowSequences, *tree.ShowColumns, *tree.ShowColumnNumber,
			*tree.ShowTableNumber, *tree.ShowCreateDatabase, *tree.ShowCreateTable, *tree.ShowIndex,
			*tree.ExplainStmt, *tree.ExplainAnalyze, *tree.ExplainPhyPlan:
			opt := plan2.NewBaseOptimizer(ctx)
			var optimized *plan2.Query
			if explainSelect != nil {
				optimized, err = opt.OptimizeExplainSelect(explainSelect, isPrepareStmt)
			} else {
				optimized, err = opt.Optimize(stmt, isPrepareStmt)
			}
			if err != nil {
				return nil, err
			}
			ret = &plan2.Plan{Plan: &plan2.Plan_Query{Query: optimized}}
		default:
			ret, err = plan2.BuildPlan(ctx, stmt, isPrepareStmt)
		}
	}
	if ret != nil {
		ret.IsPrepare = isPrepareStmt
		if normalizeParams && err == nil {
			err = plan2.NormalizePrepareParamRefs(reqCtx, ret)
		}
	}
	return ret, err
}

// beginStatementPlanBuild starts a new planner generation for both the
// standard planner (including retries) and the foreground SELECT binder.
func beginStatementPlanBuild(ctx plan2.CompilerContext, ses FeSession) func(error) {
	// Reset the same wrapper that IndexPrefixStats records dependencies on.
	if tcc, ok := ctx.(*TxnCompilerContext); ok && tcc.execCtx != nil {
		if cw, ok := tcc.execCtx.cw.(*TxnComputationWrapper); ok {
			cw.indexStats = nil
			cw.userVarTypes = nil
			cw.hasConnectionCollation = false
			cw.protocolVersion = currentProtocolVersion(cw.proc)
		}
	}
	txnOp := ctx.GetProcess().GetTxnOperator()
	start := time.Now()
	seq := uint64(0)
	if txnOp != nil {
		seq = txnOp.NextSequence()
		txnTrace.GetService(ses.GetService()).AddTxnDurationAction(
			txnOp,
			client.BuildPlanEvent,
			seq,
			0,
			0,
			nil)
	}

	finishTrace := func(err error) {
		cost := time.Since(start)
		if txnOp != nil {
			txnTrace.GetService(ses.GetService()).AddTxnDurationAction(
				txnOp,
				client.BuildPlanEvent,
				seq,
				0,
				cost,
				err)
		}
		v2.TxnStatementBuildPlanDurationHistogram.Observe(cost.Seconds())
	}

	// The planner uses the context on CompilerContext, not the request context.
	baseContext := ctx.GetContext()
	if baseContext == nil {
		baseContext = context.Background()
	}
	warningOrigin, ok := plan2.JSONMergeWarningOriginFromContext(baseContext)
	if !ok {
		warningOrigin = plan2.JSONMergeWarningUser
	}
	var warningSink plan2.JSONMergeWarningSink
	if ses != nil && warningOrigin == plan2.JSONMergeWarningUser {
		warningSink, _ = ses.(plan2.JSONMergeWarningSink)
	}
	planContext := plan2.AttachJSONMergeWarningContext(baseContext, warningSink, warningOrigin)
	stats := statistic.StatsInfoFromContext(planContext)
	stats.PlanStart()

	crs := new(perfcounter.CounterSet)
	planContext = perfcounter.AttachBuildPlanMarkKey(planContext, crs)
	ctx.SetContext(planContext)
	return func(err error) {
		stats.AddBuildPlanS3Request(statistic.S3Request{
			List:      crs.FileService.S3.List.Load(),
			Head:      crs.FileService.S3.Head.Load(),
			Put:       crs.FileService.S3.Put.Load(),
			Get:       crs.FileService.S3.Get.Load(),
			Delete:    crs.FileService.S3.Delete.Load(),
			DeleteMul: crs.FileService.S3.DeleteMulti.Load(),
		})
		stats.PlanEnd()
		current := ctx.GetContext()
		if current == planContext {
			ctx.SetContext(baseContext)
		} else {
			// Preserve catalog scope selected by rewrites such as SHOW PITR.
			previous, _ := baseContext.Value(perfcounter.BuildPlanMarkKey{}).(*perfcounter.CounterSet)
			ctx.SetContext(perfcounter.AttachBuildPlanMarkKey(current, previous))
		}
		finishTrace(err)
	}
}

// buildPlanWithAuthorization wraps the buildPlan function to perform permission checks
// after the plan has been successfully built.
var buildPlanWithAuthorization = func(reqCtx context.Context, ses FeSession, ctx plan2.CompilerContext, stmt tree.Statement) (*plan2.Plan, error) {
	planContext := ctx.GetContext()
	stats := statistic.StatsInfoFromContext(planContext)

	var explainSelect *tree.Select
	if explain, ok := stmt.(*tree.ExplainStmt); ok {
		// Authorize the inner SELECT before checking whether its plan can
		// be shown. EXPLAIN EXECUTE still builds and authorizes EXECUTE.
		stmt = explain.Statement
		explainSelect, _ = stmt.(*tree.Select)
	}
	plan, err := buildPlanWithPrepareOptions(reqCtx, ses, ctx, stmt, false, false, explainSelect)
	if err != nil {
		return nil, err
	}

	if err := authorizeBuiltPlan(reqCtx, ses, stmt, plan, stats); err != nil {
		return nil, err
	}
	return plan, nil
}

func authorizeBuiltPlan(reqCtx context.Context, ses FeSession, stmt tree.Statement, plan *plan2.Plan, stats *statistic.StatsInfo) error {
	if ses != nil && ses.GetTenantInfo() != nil && !ses.IsBackgroundSession() {
		authStats, err := authenticateCanExecuteStatementAndPlan(reqCtx, ses.(*Session), stmt, plan)
		if err != nil {
			return err
		}
		// record permission statistics.
		stats.PermissionAuth.Add(&authStats)
	}
	return nil
}

func checkModify(plan0 *plan.Plan, resolveFn func(string, string, *plan2.Snapshot) (*plan2.ObjectRef, *plan2.TableDef, error)) (bool, error) {
	if plan0 == nil {
		return true, nil
	}

	changed := func(db, name string, snapshot *plan.Snapshot, id uint64, version uint32) (bool, error) {
		_, current, err := resolveFn(db, name, snapshot)
		return err != nil || current == nil || current.TblId != id || current.Version != version, err
	}
	checkFn := func(ref *plan.ObjectRef, def *plan.TableDef) (bool, error) {
		if ref == nil || def == nil {
			return true, nil
		}
		return changed(ref.SchemaName, def.Name, nil, def.TblId, def.Version)
	}
	switch p := plan0.Plan.(type) {
	case *plan.Plan_Query:
		for _, dep := range p.Query.GetCatalogDependencies() {
			if stale, err := changed(dep.GetSchemaName(), dep.GetObjName(), dep.GetSnapshot(),
				uint64(dep.GetObj()), uint32(dep.GetServer())); stale {
				return true, err
			}
		}
		for i := range p.Query.Nodes {
			if def := p.Query.Nodes[i].TableDef; def != nil {
				flag, err := checkFn(p.Query.Nodes[i].ObjRef, def)
				if err != nil || flag {
					return true, err
				}
			}
			if ctx := p.Query.Nodes[i].InsertCtx; ctx != nil {
				flag, err := checkFn(ctx.Ref, ctx.TableDef)
				if err != nil || flag {
					return true, err
				}
			}
			if ctx := p.Query.Nodes[i].DeleteCtx; ctx != nil {
				flag, err := checkFn(ctx.Ref, ctx.TableDef)
				if err != nil || flag {
					return true, err
				}
			}
			if ctx := p.Query.Nodes[i].PreInsertCtx; ctx != nil {
				flag, err := checkFn(ctx.Ref, ctx.TableDef)
				if err != nil || flag {
					return true, err
				}
			}
		}
	default:
	}
	return false, nil
}

func cachedPlanForInput(ses *Session, input *UserInput) *cachedPlan {
	if !input.canUsePlanCache() {
		return nil
	}
	if containsJSONMergeCallWithSQLMode(input.getSql(), sqlModeForJSONMergeScan(ses, input)) {
		// A pre-existing entry may have been created before this compatibility
		// guard was reached. Remove it so a later request cannot bypass binding
		// and silently lose warning 1287.
		ses.removeCachedPlan(input.getHash())
		return nil
	}
	return ses.getCachedPlan(input.getHash())
}

var GetComputationWrapper = func(execCtx *ExecCtx, db string, user string, eng engine.Engine, proc *process.Process, ses *Session) ([]ComputationWrapper, error) {
	// Client query and prepare inputs carry the policy captured at their
	// protocol boundary.
	if execCtx.input.rewritePolicy != nil {
		execCtx.rewriteEnabled = execCtx.input.rewritePolicy.enabled
	} else {
		execCtx.rewriteEnabled = ses.rewriteEnabled.Load()
	}
	parserSQLMode := sessionSQLModeForParser(ses)
	internalSource := execCtx.input.isInternalSQLSource(ses)
	// Reset the per-statement database remap; it is (re)populated below only when
	// the rewrite feature is enabled and a remapdb is configured.
	execCtx.remapDb = nil
	var cws []ComputationWrapper = nil
	var statementRemaps []map[string]string
	if preparePlan := execCtx.input.getPreparePlan(); preparePlan != nil {
		execCtx.input.genSqlSourceType(ses)
		tcw := InitTxnComputationWrapper(ses, execCtx.input.stmt, proc)
		tcw.plan = preparePlan.GetDcl().GetPrepare().Plan
		tcw.binaryPrepare = execCtx.input.isBinaryProtExecute
		tcw.prepareName = execCtx.input.stmtName
		if tcw.binaryPrepare {
			// COM_STMT_EXECUTE borrows the AST retained by PrepareStmt. Mark it
			// before Compile so every early error path keeps the shared AST alive.
			tcw.stmtBorrowed = true
		}
		tcw.SetRemapDb(execCtx.input.remapDb)
		cws = append(cws, tcw)
		return cws, nil
	} else if cached := cachedPlanForInput(ses, execCtx.input); cached != nil {
		var remapErr error
		statementSchedulingSQL, sources, schedulingErr := schedulingSQLByStatementWithSQLMode(
			execCtx.reqCtx, execCtx.input.getSql(), parserSQLMode, internalSource)
		if schedulingErr != nil {
			return nil, schedulingErr
		}
		if len(statementSchedulingSQL) != len(cached.statements) || len(sources) != len(cached.statements) {
			return nil, moerr.NewInternalError(execCtx.reqCtx, "the count of scheduling policies is not equal to cached statements")
		}
		statementRemaps, remapErr = extractRemapDbByStatementWithSQLMode(execCtx.reqCtx, execCtx.input.getSql(), parserSQLMode)
		if remapErr != nil {
			return nil, remapErr
		}
		if len(statementRemaps) != len(cached.statements) {
			return nil, moerr.NewInternalError(execCtx.reqCtx, "the count of remapdb policies is not equal to cached statements")
		}
		execCtx.input.setSqlSourceTypes(ses, sources)
		for i := range cached.statements {
			stmt := &cached.statements[i]
			tcw := InitTxnComputationWrapper(ses, stmt.stmt, proc)
			tcw.indexStats = stmt.indexStats
			tcw.userVarTypes = stmt.userVarTypes
			tcw.connectionCollation = stmt.connectionCollation
			tcw.hasConnectionCollation = stmt.hasConnectionCollation
			tcw.stmtBorrowed = true
			tcw.plan = stmt.plan
			tcw.protocolVersion = cached.protocolVersion
			tcw.SetRemapDb(statementRemaps[i])
			tcw.SetSchedulingSQL(statementSchedulingSQL[i])
			cws = append(cws, tcw)
		}

		return cws, nil
	}

	var stmts []tree.Statement = nil
	var cmdFieldStmt *InternalCmdFieldList
	var cmdGetSnapshotTsStmt *InternalCmdGetSnapshotTs
	var cmdGetDatabasesStmt *InternalCmdGetDatabases
	var cmdGetMoIndexesStmt *InternalCmdGetMoIndexes
	var cmdGetDdlStmt *InternalCmdGetDdl
	var cmdGetObjectStmt *InternalCmdGetObject
	var cmdObjectListStmt *InternalCmdObjectList
	var jsonTablePolicyWarnings map[int]uint64
	var err error
	// if the input is an option ast, we should use it directly
	if execCtx.input.getStmt() != nil {
		stmts = append(stmts, execCtx.input.getStmt())
		// A derived SELECT arrives as an AST, without a SQL hint to parse.
		// Carry its parent's policy through installStatementRemap as well.
		statementRemaps = []map[string]string{execCtx.input.remapDb}
	} else if isCmdFieldListSql(execCtx.input.getSql()) {
		cmdFieldStmt, err = parseCmdFieldList(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdFieldStmt)
	} else if isCmdGetSnapshotTsSql(execCtx.input.getSql()) {
		cmdGetSnapshotTsStmt, err = parseCmdGetSnapshotTs(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetSnapshotTsStmt)
	} else if isCmdGetDatabasesSql(execCtx.input.getSql()) {
		cmdGetDatabasesStmt, err = parseCmdGetDatabases(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetDatabasesStmt)
	} else if isCmdGetMoIndexesSql(execCtx.input.getSql()) {
		cmdGetMoIndexesStmt, err = parseCmdGetMoIndexes(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetMoIndexesStmt)
	} else if isCmdGetDdlSql(execCtx.input.getSql()) {
		cmdGetDdlStmt, err = parseCmdGetDdl(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetDdlStmt)
	} else if isCmdGetObjectSql(execCtx.input.getSql()) {
		cmdGetObjectStmt, err = parseCmdGetObject(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdGetObjectStmt)
	} else if isCmdObjectListSql(execCtx.input.getSql()) {
		cmdObjectListStmt, err = parseCmdObjectList(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdObjectListStmt)
	} else if isCmdCheckSnapshotFlushedSql(execCtx.input.getSql()) {
		cmdCheckSnapshotFlushedStmt, err := parseCmdCheckSnapshotFlushed(execCtx.reqCtx, execCtx.input.getSql())
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, cmdCheckSnapshotFlushedStmt)
	} else {
		parser := ses.GetMySQLParser()
		stmts, err = parseSql(execCtx, parser)
		if err != nil {
			return nil, err
		}
		jsonTablePolicyWarnings = parser.JSONTablePolicyWarnings()
		if execCtx.rewriteEnabled {
			err = addStatementRewriteHints(execCtx.reqCtx, stmts, execCtx.input.getSql(), parserSQLMode, execCtx.input)
			if err != nil {
				freeStatements(stmts)
				return nil, err
			}
			// Apply remapdb (database-name substitution) on the parsed AST
			// before privilege checks and planning resolve the original
			// database. The effective remapdb (role rules carry none, the
			// session variable and any inline hint are merged by rewriteSQL
			// into the leading hint) is read back from the statement text and
			// applied to qualified references in SELECT and INSERT/UPDATE/
			// DELETE alike. Only the remapdb field is decoded here, so layered
			// (array-form) rewrites in the merged hint do not interfere. Each map
			// travels with its computation wrapper and is installed on execCtx
			// before authorization/planning, so DefaultDatabase can remap the
			// current database for UNQUALIFIED references (USE is not remapped).
			statementRemaps, err = extractRemapDbByStatementWithSQLMode(execCtx.reqCtx, execCtx.input.getSql(), parserSQLMode)
			if err != nil {
				return nil, err
			}
			// COM_STMT_PREPARE rewrites the statement before wrapping it in
			// PREPARE ... FROM. The wrapper SQL no longer starts with the hint,
			// so use the policy captured on UserInput for its single nested stmt.
			if len(execCtx.input.remapDb) > 0 && len(statementRemaps) == 1 {
				statementRemaps[0] = execCtx.input.remapDb
			}
			// Text EXECUTE similarly contains no original hint. Restore the policy
			// saved with the prepared statement before authorization/planning.
			for i, stmt := range stmts {
				if execute, ok := stmt.(*tree.Execute); ok {
					if prepared, getErr := ses.GetPrepareStmt(execCtx.reqCtx, string(execute.Name)); getErr == nil {
						statementRemaps[i] = prepared.remapDb
					}
				}
			}
			if err = applyRemapDbByStatement(execCtx.reqCtx, stmts, statementRemaps); err != nil {
				return nil, err
			}
		}
	}

	var statementSchedulingSQL []string
	var sources []string
	if execCtx.input.getStmt() != nil {
		statementSchedulingSQL = []string{execCtx.input.getSql()}
		source := constant.InternalSql
		if !internalSource {
			source = statementSQLSource(execCtx.input.getSql(), parserSQLMode)
		}
		sources = []string{source}
	} else {
		statementSchedulingSQL, sources, err = schedulingSQLByStatementWithSQLMode(
			execCtx.reqCtx, execCtx.input.getSql(), parserSQLMode, internalSource)
		if err != nil {
			return nil, err
		}
	}
	if len(statementSchedulingSQL) != len(stmts) || len(sources) != len(stmts) {
		return nil, moerr.NewInternalError(execCtx.reqCtx, "the count of scheduling policies is not equal to statements")
	}
	execCtx.input.setSqlSourceTypes(ses, sources)
	for i, stmt := range stmts {
		tcw := InitTxnComputationWrapper(ses, stmt, proc)
		tcw.jsonTablePolicyWarnings = jsonTablePolicyWarnings[i]
		tcw.SetSchedulingSQL(statementSchedulingSQL[i])
		if len(statementRemaps) == len(stmts) {
			tcw.SetRemapDb(statementRemaps[i])
		}
		cws = append(cws, tcw)
	}
	return cws, nil
}

func parseSql(execCtx *ExecCtx, p *mysql.MySQLParser) (stmts []tree.Statement, err error) {
	return p.ParseWithSQLMode(
		execCtx.reqCtx,
		execCtx.input.getSql(),
		parserLowerCaseTableNames(execCtx.ses),
		sessionSQLModeForParser(execCtx.ses),
	)
}

func sqlModeValue(v interface{}, err error) string {
	if err != nil {
		return ""
	}
	mode, ok := v.(string)
	if !ok {
		return ""
	}
	return mode
}

func sessionSQLMode(ses FeSession) string {
	return sqlModeValue(ses.GetSessionSysVar("sql_mode"))
}

func sessionSQLModeForParser(ses FeSession) string {
	mode := sessionSQLMode(ses)
	return mysql.SessionSQLModeForParser(mode)
}

func activeProcedureScope(ses FeSession) *procedureExecutionScope {
	if back, ok := ses.(*backSession); ok {
		return back.procedure
	}
	return nil
}

// A prepared statement belongs to the client, but a user-origin procedure
// prepares and executes it using the mode saved with the active routine.
func effectivePreparedSQLMode(owner FeSession, executionSes FeSession) string {
	if scope := activeProcedureScope(executionSes); scope != nil {
		return mysql.SessionSQLModeForParser(scope.sqlMode)
	}
	return sessionSQLModeForParser(owner)
}

func refreshStatementScopedSessionInfo(ses FeSession, proc *process.Process) {
	refreshStatementScopedSessionInfoWithSQLMode(sessionSQLMode(ses), proc)
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.SessionInfo.CurrentRoleContext = process.CurrentRoleContext{}
	// SessionInfo is reused across statements.  Role changes update the
	// session's TenantInfo, so refresh the trusted names at the same boundary
	// as the other statement-scoped fields before planning or execution.
	if ses != nil {
		proc.Base.SessionInfo.Database = ses.GetDatabaseName()
		proc.Base.SessionInfo.TimeZone = ses.GetTimeZone()
		if tenant := ses.GetTenantInfo(); tenant != nil {
			// Read both names under one lock. Besides avoiding two lock
			// acquisitions on every statement, this keeps the account/role pair
			// from being sampled across a concurrent role transition.
			tenant.mu.Lock()
			account, role := tenant.getTenantUnsafe(), tenant.getDefaultRoleUnsafe()
			mode := uint32(1)
			if tenant.useAllSecondaryRole {
				mode = 2
			}
			proc.Base.SessionInfo.CurrentRoleContext = process.CurrentRoleContext{Mode: mode, AccountID: tenant.TenantID, UserID: tenant.UserID, PrimaryRoleID: tenant.DefaultRoleID, AccountName: tenant.Tenant, UserName: tenant.User}
			tenant.mu.Unlock()
			if client, ok := ses.(*Session); ok {
				if a := client.executionAccount.Load(); a != nil {
					account = a.name
				}
			}
			proc.Base.SessionInfo.Account = account
			proc.Base.SessionInfo.Role = role
		}
	}
}

func refreshStatementScopedSessionInfoWithSQLMode(sqlMode string, proc *process.Process) {
	refreshStatementScopedSessionInfoWithNativeMode(mysql.HasMatrixOneNativeSQLMode(sqlMode), proc)
}

func refreshStatementScopedSessionInfoWithNativeMode(nativeMode bool, proc *process.Process) {
	if proc == nil || proc.Base == nil {
		return
	}
	proc.Base.SessionInfo.MatrixOneNativeMode = nativeMode
}

func parserLowerCaseTableNames(ses FeSession) int64 {
	v, err := ses.GetSessionSysVar("lower_case_table_names")
	if err != nil {
		return 1
	}
	lctn, ok := v.(int64)
	if !ok {
		return 1
	}
	return lctn
}

func isSessionSQLModeSet(stmt tree.Statement) bool {
	setVar, ok := stmt.(*tree.SetVar)
	if !ok {
		return false
	}
	for _, assignment := range setVar.Assignments {
		if assignment != nil && assignment.System && !assignment.Global && strings.EqualFold(assignment.Name, "sql_mode") {
			return true
		}
	}
	return false
}

func hasStatement(fragment string, parserSQLMode string) bool {
	scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, fragment, mysql.ParseSQLModeFlags(parserSQLMode))
	defer mysql.PutScanner(scanner)
	for {
		token, _ := scanner.Scan()
		switch token {
		case 0, mysql.EofChar():
			return false
		case int(';'):
			continue
		default:
			return true
		}
	}
}

func mayNeedSQLModeStaging(sql string) bool {
	if !strings.Contains(sql, ";") {
		return false
	}
	lower := strings.ToLower(sql)
	return strings.Contains(lower, "sql_mode") || strings.Contains(lower, "role") ||
		strings.Contains(lower, "grant") || strings.Contains(lower, "revoke") || strings.Contains(lower, "drop")
}

func changesStatementPolicy(stmt tree.Statement) bool {
	return changesRoleRuleCatalog(stmt) || isSessionSQLModeSet(stmt)
}

func changesRoleRuleCatalog(stmt tree.Statement) bool {
	switch s := stmt.(type) {
	case *tree.SetRole, *tree.AlterRoleAddRule, *tree.AlterRoleDropRule, *tree.DropRole, *tree.DropUser:
		return true
	case *tree.Grant:
		return s.Typ == tree.GrantTypeRole
	case *tree.Revoke:
		return s.Typ == tree.RevokeTypeRole
	}
	return false
}

func prepareSQLModeStagedExecution(
	ctx context.Context,
	ses FeSession,
	p *mysql.MySQLParser,
	sql string,
	snapshotEachStatement bool,
) (first string, remaining string, staged bool, err error) {
	lctn := parserLowerCaseTableNames(ses)
	parserSQLMode := sessionSQLModeForParser(ses)
	stmts, parseErr := p.ParseWithSQLMode(ctx, sql, lctn, parserSQLMode)
	if parseErr == nil {
		stageAt := -1
		for i, stmt := range stmts {
			if changesStatementPolicy(stmt) {
				stageAt = i
				break
			}
		}
		shouldStage := len(stmts) > 1 && (snapshotEachStatement || stageAt >= 0 && stageAt < len(stmts)-1)
		freeStatements(stmts)
		if !shouldStage {
			return "", "", false, nil
		}
	} else {
		probe := sql
		foundSQLModeSet := false
		for hasStatement(probe, parserSQLMode) {
			stmt, end, firstErr := p.ParseFirstWithSQLMode(ctx, probe, lctn, parserSQLMode)
			if firstErr != nil {
				return "", "", false, parseErr
			}
			foundSQLModeSet = isSessionSQLModeSet(stmt)
			stmt.Free()
			probe = probe[end:]
			if foundSQLModeSet {
				break
			}
		}
		if !foundSQLModeSet || !hasStatement(probe, parserSQLMode) {
			return "", "", false, parseErr
		}
	}

	stmt, end, err := p.ParseFirstWithSQLMode(ctx, sql, lctn, parserSQLMode)
	if err != nil {
		return "", "", false, err
	}
	stmt.Free()
	return sql[:end], sql[end:], true, nil
}

func nextSQLModeStatementInput(
	ctx context.Context,
	ses FeSession,
	p *mysql.MySQLParser,
	input *UserInput,
	sql string,
) (*UserInput, string, error) {
	stmt, end, err := p.ParseFirstWithSQLMode(
		ctx,
		sql,
		parserLowerCaseTableNames(ses),
		sessionSQLModeForParser(ses),
	)
	if err != nil {
		return nil, sql, err
	}
	stmt.Free()
	return newSQLStatementInput(input, sql[:end]), sql[end:], nil
}

func newSQLStatementInput(input *UserInput, sql string) *UserInput {
	statementInput := *input
	statementInput.sql = sql
	statementInput.hashedSql = ""
	statementInput.sqlSourceType = nil
	statementInput.genHash()
	return &statementInput
}

func rewriteSQLStatementInput(ctx context.Context, ses *Session, input *UserInput) (*UserInput, error) {
	if input.rewritePolicy == nil || input.rewritePolicyMaterialized {
		return input, nil
	}
	rewritten, err := input.rewritePolicy.rewrite(ctx, input.getSql(), sessionSQLModeForParser(ses))
	if err != nil {
		return input, err
	}
	if rewritten == input.getSql() {
		return input, nil
	}
	// Policy materialization changes execution text, not statement provenance.
	// Source entries are read-only; reclassification replaces the entire slice.
	rewrittenInput := *input
	rewrittenInput.sql = rewritten
	rewrittenInput.genHash()
	return &rewrittenInput, nil
}

func sqlForRecord(sql string) string {
	parts := parsers.HandleSqlForRecord(sql)
	if len(parts) == 0 {
		return strings.TrimSpace(sql)
	}
	return strings.Join(parts, "; ")
}

func freeStatements(stmts []tree.Statement) {
	for _, stmt := range stmts {
		if stmt != nil {
			stmt.Free()
		}
	}
}

func installStatementRemap(execCtx *ExecCtx, cw ComputationWrapper) {
	execCtx.remapDb = nil
	if carrier, ok := cw.(interface{ GetRemapDb() map[string]string }); ok {
		execCtx.remapDb = carrier.GetRemapDb()
	}
}

func incTransactionCounter(tenant string, tenantId uint32) {
	metric.TransactionCounter(tenant, tenantId).Inc()
}

func incTransactionErrorsCounter(tenant string, tenantId uint32, t metric.SQLType) {
	if t == metric.SQLTypeRollback {
		return
	}
	metric.TransactionErrorsCounter(tenant, tenantId, t).Inc()
}

func incStatementErrorsCounter(tenant string, tenantId uint32, stmt tree.Statement) {
	metric.StatementErrorsCounter(tenant, tenantId, getStatementType(stmt).GetQueryType()).Inc()
}

// authenticateUserCanExecuteStatement checks the user can execute the statement
func authenticateUserCanExecuteStatement(reqCtx context.Context, ses *Session, stmt tree.Statement) (statistic.StatsArray, error) {
	stmt = authorizationStatement(stmt)
	if ctx := ses.GetTxnCompileCtx(); ctx != nil {
		bindShowMetadataDatabase(stmt, ctx.DefaultDatabase)
	}
	return authenticateStatementRequirement(reqCtx, ses, stmt, nil)
}

func authenticateStatementRequirement(reqCtx context.Context, ses *Session, stmt tree.Statement, priv *privilege) (statistic.StatsArray, error) {
	reqCtx = ses.authorizationContext(reqCtx)
	var stats statistic.StatsArray
	stats.Reset()

	reqCtx, span := trace.Debug(reqCtx, "authenticateUserCanExecuteStatement")
	defer span.End()
	if getPu(ses.GetService()).SV.SkipCheckPrivilege {
		return stats, nil
	}

	if ses.skipAuthForSpecialUser() {
		return stats, nil
	}
	if ses.GetTenantInfo() != nil {
		if priv == nil {
			priv = determinePrivilegeSetOfStatement(stmt)
		}
		if ses.GetFromRealUser() && !canWriteProtectedDatabase(ses) &&
			(len(priv.writeDatabaseTargets) != 0 || priv.writeDatabaseAndTableDirectly || stmt.GetQueryType() == tree.QueryTypeDML) {
			if _, err := protectedPolicyValueForStatement(reqCtx, ses); err != nil {
				return stats, err
			}
		}
		if !canCreateMongoDBTableMapping(stmt, ses.GetTenantInfo()) {
			// The privilege model has no external-connection USAGE object yet.
			// Fail closed instead of letting any ordinary CREATE TABLE holder use
			// an administrator's connection against an arbitrary collection.
			return stats, moerr.NewInternalError(reqCtx, "MongoDB external table creation requires account admin until connection USAGE privileges are available")
		}

		// can or not execute in retricted status
		if ses.getRoutine() != nil && ses.getRoutine().isRestricted() && !priv.canExecInRestricted {
			return stats, moerr.NewInternalError(reqCtx, "do not have enough storage to execute the statement")
		}

		// can or not execute in password expired status
		if ses.getRoutine() != nil && ses.getRoutine().isExpired() && !priv.canExecInPasswordExpired {
			return stats, moerr.NewInternalError(reqCtx, "password has expired, please change the password")
		}

		havePrivilege, delta, err := authenticateUserCanExecuteStatementWithObjectTypeAccountAndDatabase(reqCtx, ses, stmt, priv)
		if err != nil {
			return stats, err
		}
		stats.Add(&delta)

		if !havePrivilege {
			err = moerr.NewInternalError(reqCtx, "do not have privilege to execute the statement")
			return stats, err
		}

		havePrivilege, delta, err = authenticateUserCanExecuteStatementWithObjectTypeNone(reqCtx, ses, stmt, priv)
		if err != nil {
			return stats, err
		}
		stats.Add(&delta)

		if !havePrivilege {
			err = moerr.NewInternalError(reqCtx, "do not have privilege to execute the statement")
			return stats, err
		}

		//!!!note: clone table executed in the frontend.
		//handle privilege check here for it
		if priv.objectType() == objectTypeTable {
			allowed, err := checkProtectedDatabaseWriteByPrivilege(reqCtx, ses, priv)
			if err != nil {
				return stats, err
			}
			if !allowed {
				return stats, moerr.NewInternalError(reqCtx, "do not have privilege to execute the statement")
			}
		}
	}
	return stats, nil
}

func canCreateMongoDBTableMapping(stmt tree.Statement, tenant *TenantInfo) bool {
	create, ok := stmt.(*tree.CreateTable)
	if !ok || create.MongoDBParam == nil {
		return true
	}
	return tenant != nil && tenant.IsAdminRole()
}

// authenticateCanExecuteStatementAndPlan checks the user can execute the statement and its plan
func authenticateCanExecuteStatementAndPlan(reqCtx context.Context, ses *Session, stmt tree.Statement, p *plan.Plan) (statistic.StatsArray, error) {
	return authenticateStatementAndPlan(reqCtx, ses, stmt, p, nil)
}

func authenticateStatementAndPlan(reqCtx context.Context, ses *Session, stmt tree.Statement, p *plan.Plan, requirement *privilege) (statistic.StatsArray, error) {
	reqCtx = ses.authorizationContext(reqCtx)
	var stats statistic.StatsArray
	stats.Reset()

	region := gotrace.StartRegion(reqCtx, "frontend.authenticateCanExecuteStatementAndPlan")
	defer region.End()
	if getPu(ses.GetService()).SV.SkipCheckPrivilege {
		return stats, nil
	}

	if ses.skipAuthForSpecialUser() {
		return stats, nil
	}
	if requirement == nil {
		requirement = determinePrivilegeSetOfStatement(stmt)
	}
	yes, delta, err := authenticateStatementPlanPrivilege(reqCtx, ses, stmt, p, requirement)
	if err != nil {
		return stats, err
	}
	stats.Add(&delta)

	if !yes {
		return stats, moerr.NewInternalError(reqCtx, "do not have privilege to execute the statement")
	}
	return stats, nil
}

// authenticatePrivilegeOfPrepareAndExecute checks the user can execute the Prepare or Execute statement
func authenticateUserCanExecutePrepareOrExecute(reqCtx context.Context, ses *Session, stmt tree.Statement, p *plan.Plan) (statistic.StatsArray, error) {
	return authenticatePreparedStatement(reqCtx, ses, stmt, p, nil)
}

func authenticatePreparedStatement(reqCtx context.Context, ses *Session, stmt tree.Statement, p *plan.Plan, prepared *PrepareStmt) (statistic.StatsArray, error) {
	reqCtx = ses.authorizationContext(reqCtx)
	var stats statistic.StatsArray
	stats.Reset()

	region := gotrace.StartRegion(reqCtx, "frontend.authenticateUserCanExecutePrepareOrExecute")
	defer region.End()
	if getPu(ses.GetService()).SV.SkipCheckPrivilege {
		return stats, nil
	}
	if ses.skipAuthForSpecialUser() {
		return stats, nil
	}
	saved := prepared.authorizationRequirements(ses, stmt, p)
	stmt = authorizationStatement(stmt)
	if prepared != nil {
		bindShowMetadataDatabase(stmt, func() string { return prepared.defaultDatabase })
	}
	var admission *privilege
	if saved != nil {
		admission = saved.admission
	} else {
		admission = determinePrivilegeSetOfStatement(stmt)
	}
	if prepared != nil {
		admission = bindPreparedWriteAuthorization(admission, p, prepared.defaultDatabase)
	}
	delta, err := authenticateStatementRequirement(reqCtx, ses, stmt, admission)
	if err != nil {
		return stats, err
	}
	stats.Add(&delta)
	if saved != nil {
		var yes bool
		yes, delta, err = evaluatePlanAuthorization(reqCtx, ses, &saved.plan)
		if err == nil && !yes {
			err = moerr.NewInternalError(reqCtx, "do not have privilege to execute the statement")
		}
	} else {
		delta, err = authenticateStatementAndPlan(reqCtx, ses, stmt, p, admission)
	}
	if err != nil {
		return stats, err
	}
	stats.Add(&delta)
	return stats, err
}

// canExecuteStatementInUncommittedTxn checks the user can execute the statement in an uncommitted transaction
func canExecuteStatementInUncommittedTransaction(
	reqCtx context.Context,
	ses FeSession,
	stmt tree.Statement,
) error {

	if err := guardReadOnlyCommand(reqCtx, ses, stmt); err != nil {
		return err
	}

	can, err := statementCanBeExecutedInUncommittedTransaction(reqCtx, ses, stmt)
	if err != nil {
		return err
	}
	if !can {
		if readOnlyTxn(ses) && (stmt.GetQueryType() == tree.QueryTypeDDL ||
			stmt.GetQueryType() == tree.QueryTypeDCL || changesSessionCatalog(stmt, nil)) {
			return moerr.NewCantExecuteInReadOnlyTransaction(reqCtx)
		}
		switch stmt.(type) {
		case *tree.DataBranchMerge, *tree.DataBranchPick:
			return moerr.NewInternalError(reqCtx, dataBranchMergePickTxnErrorInfo())
		}
		//is ddl statement
		if IsCreateDropDatabase(stmt) {
			return moerr.NewInternalError(reqCtx, createDropDatabaseErrorInfo())
		} else if IsDDL(stmt) {
			return moerr.NewInternalError(reqCtx, onlyCreateStatementErrorInfo())
		} else if IsAdministrativeStatement(stmt) {
			return moerr.NewInternalError(reqCtx, administrativeCommandIsUnsupportedInTxnErrorInfo())
		} else {
			return moerr.NewInternalError(reqCtx, unclassifiedStatementInUncommittedTxnErrorInfo())
		}
	}
	return nil
}

func removePrepareStmtForReplacement(ses *Session, stmt tree.Statement) {
	switch st := stmt.(type) {
	case *tree.PrepareStmt:
		ses.RemovePrepareStmt(string(st.Name))
	case *tree.PrepareString:
		ses.RemovePrepareStmt(string(st.Name))
	case *tree.PrepareVar:
		ses.RemovePrepareStmt(string(st.Name))
	}
}

func readThenWrite(ses FeSession, execCtx *ExecCtx, param *tree.ExternParam, writer *io.PipeWriter, mysqlRrWr MysqlRrWr, skipWrite bool, epoch uint64) (_ bool, _ time.Duration, _ time.Duration, err error) {
	var readTime, writeTime time.Duration
	var payload []byte
	start := time.Now()
	defer func() {
		if err != nil {
			mysqlRrWr.FreeLoadLocal()
		}
	}()
	payload, err = mysqlRrWr.ReadLoadLocalPacket()
	if err != nil {
		if errors.Is(err, errorInvalidLength0) {
			return skipWrite, readTime, writeTime, err
		}
		if moerr.IsMoErrCode(err, moerr.ErrInvalidInput) {
			err = moerr.NewInvalidInputf(execCtx.reqCtx, "cannot read '%s' from client,please check the file path, user privilege and if client start with --local-infile", param.Filepath)
		}
		return skipWrite, readTime, writeTime, err
	}
	readTime = time.Since(start)

	//empty packet means the file is over.
	size := len(payload)
	if size == 0 {
		return skipWrite, readTime, writeTime, errorInvalidLength0
	}
	ses.CountPayload(size)

	// If inner error occurs(unexpected or expected(ctrl-c)), proc.Base.LoadLocalReader will be closed.
	// Then write will return error, but we need to read the rest of the data and not write it to pipe.
	// So we need a flag[skipWrite] to tell us whether we need to write the data to pipe.
	// https://github.com/matrixorigin/matrixone/issues/6665#issuecomment-1422236478

	start = time.Now()
	if !skipWrite {
		_, err = writer.Write(payload)
		if err != nil {
			ses.Errorf(execCtx.reqCtx, "Failed to load local file: epoch=%d, error=%v", epoch, err)
			skipWrite = true
		}
		writeTime = time.Since(start)

	}
	return skipWrite, readTime, writeTime, err
}

// processLoadLocal executes the load data local.
// load data local interaction: https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_query_response_local_infile_request.html
func processLoadLocal(ses FeSession, execCtx *ExecCtx, param *tree.ExternParam, writer *io.PipeWriter, reader *io.PipeReader) (err error) {
	//pipewriter may stick when there is no reader reading on the pipereader.
	//so we need to make sure the pipewriter.write returns.
	//issue3976
	quitC := make(chan int)
	go func(ctx context.Context, reader *io.PipeReader) {
		select {
		case <-ctx.Done():
			//close reader
			_ = reader.Close()
		case <-quitC:
		}
	}(execCtx.reqCtx, reader)
	defer func() {
		close(quitC)
	}()
	mysqlRwer := ses.GetResponser().MysqlRrWr()
	defer func() {
		err2 := writer.Close()
		if err == nil {
			err = err2
		}
		//free load local buffer anyway
		mysqlRwer.FreeLoadLocal()
	}()
	err = plan2.InitInfileParam(param)
	if err != nil {
		return
	}
	err = mysqlRwer.WriteLocalInfileRequest(param.Filepath)
	if err != nil {
		return
	}

	// handleNetworkTimeout checks if the error is a network timeout and disconnects the client
	handleNetworkTimeout := func(err error) error {
		if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
			ses.Errorf(execCtx.reqCtx, "load local file failed: network read timeout: %v, disconnecting client", err)
			if disconnectErr := mysqlRwer.Disconnect(); disconnectErr != nil {
				ses.Errorf(execCtx.reqCtx, "failed to disconnect client: %v", disconnectErr)
			}
			return moerr.NewInternalErrorf(execCtx.reqCtx,
				"load local file failed: network read timeout, client connection closed")
		}
		return nil
	}

	var skipWrite bool
	skipWrite = false
	var readTime, writeTime time.Duration
	var retError error
	start := time.Now()
	epoch, printTime := uint64(0), uint64(1024*60)
	minReadTime, maxReadTime, minWriteTime, maxWriteTime := 24*time.Hour, time.Nanosecond, 24*time.Hour, time.Nanosecond

	// updateTimeStats updates min/max time statistics
	updateTimeStats := func(readTime, writeTime time.Duration) {
		if readTime > maxReadTime {
			maxReadTime = readTime
		}
		if readTime < minReadTime {
			minReadTime = readTime
		}
		if writeTime > maxWriteTime {
			maxWriteTime = writeTime
		}
		if writeTime < minWriteTime {
			minWriteTime = writeTime
		}
	}

	checkLockTableBinds := func() error {
		if execCtx == nil || execCtx.proc == nil || execCtx.proc.GetTxnOperator() == nil {
			return nil
		}
		ctx := execCtx.reqCtx
		if ctx == nil && execCtx.proc.Ctx != nil {
			ctx = execCtx.proc.Ctx
		}
		if ctx == nil {
			ctx = context.Background()
		}
		return execCtx.proc.GetTxnOperator().CheckLockTableBinds(ctx)
	}

	if err = checkLockTableBinds(); err != nil {
		return
	}
	skipWrite, readTime, writeTime, err = readThenWrite(ses, execCtx, param, writer, mysqlRwer, skipWrite, epoch)
	if err != nil {
		if errors.Is(err, errorInvalidLength0) {
			return nil
		}
		if timeoutErr := handleNetworkTimeout(err); timeoutErr != nil {
			return timeoutErr
		}
		retError = err
	}
	updateTimeStats(readTime, writeTime)

	const maxRetries = 100               // Maximum number of consecutive errors
	const maxTotalTime = 3 * time.Minute // Maximum total consecutive processing time
	var consecutiveErrors int
	consecutiveLoopStartTime := time.Now()

	for {
		if err = checkLockTableBinds(); err != nil {
			return
		}
		skipWrite, readTime, writeTime, err = readThenWrite(ses, execCtx, param, writer, mysqlRwer, skipWrite, epoch)
		if err != nil {
			if errors.Is(err, errorInvalidLength0) {
				if retError != nil {
					err = retError
					break
				}
				err = nil
				break
			}

			if timeoutErr := handleNetworkTimeout(err); timeoutErr != nil {
				return timeoutErr
			}

			retError = err
			consecutiveErrors++
			ses.Errorf(execCtx.reqCtx, "readThenWrite error (attempt %d): %v", consecutiveErrors, err)
			time.Sleep(10 * time.Millisecond)

			if consecutiveErrors >= maxRetries || time.Since(consecutiveLoopStartTime) > maxTotalTime {
				return moerr.NewInternalErrorf(execCtx.reqCtx,
					"load local file failed: consecutive errors (%d), timeout after %v", maxRetries, maxTotalTime)
			}
		} else {
			consecutiveErrors = 0
			consecutiveLoopStartTime = time.Now()
		}

		updateTimeStats(readTime, writeTime)

		if epoch%printTime == 0 {
			if execCtx.isIssue3482 {
				ses.Infof(execCtx.reqCtx, "load local '%s', epoch: %d, skipWrite: %v, minReadTime: %s, maxReadTime: %s, minWriteTime: %s, maxWriteTime: %s,\n", param.Filepath, epoch, skipWrite, minReadTime.String(), maxReadTime.String(), minWriteTime.String(), maxWriteTime.String())
			}
			minReadTime, maxReadTime, minWriteTime, maxWriteTime = 24*time.Hour, time.Nanosecond, 24*time.Hour, time.Nanosecond
		}
		epoch += 1
	}

	if execCtx.isIssue3482 {
		ses.Infof(execCtx.reqCtx, "load local '%s', read&write all data from client cost: %s\n", param.Filepath, time.Since(start))
	}
	return
}

func makeCompactTxnInfo(op TxnOperator) string {
	txn := op.Txn()
	var buf [128]byte
	b := buf[:0]
	b = append(b, hex.EncodeToString(txn.ID)...)
	b = append(b, ':')
	b = append(b, txn.SnapshotTS.DebugString()...)
	return string(b)
}

func executeStmtWithResponse(ses *Session,
	execCtx *ExecCtx,
) (err error) {
	ses.EnterFPrint(FPStmtWithResponse)
	defer ses.ExitFPrint(FPStmtWithResponse)
	var span trace.Span
	execCtx.reqCtx, span = trace.Start(execCtx.reqCtx, "executeStmtWithResponse",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End(trace.WithStatementExtra(ses.GetTxnId(), ses.GetStmtId(), ses.GetSqlOfStmt()))
	defer func() {
		if execCtx.returning != nil {
			if closeErr := execCtx.returning.Close(execCtx); closeErr != nil {
				if err != nil {
					err = errors.Join(err, closeErr)
				} else {
					ses.Warn(execCtx.reqCtx, "failed to close committed DML RETURNING spool", zap.Error(closeErr))
				}
			}
			execCtx.returning = nil
		}
	}()

	if isStandaloneSleep(execCtx.stmt) {
		if rt := ses.getRoutine(); rt != nil {
			defer rt.armSleep(execCtx.proc.GetSessionInfo())()
		}
	}
	ses.SetQueryInProgress(true)
	ses.SetQueryStart(time.Now())
	ses.SetQueryInExecute(true)
	defer ses.SetQueryEnd(time.Now())
	defer ses.SetQueryInProgress(false)

	err = executeStmtWithTxn(ses, nil, execCtx)
	if _, ok := execCtx.stmt.(*tree.Select); ok && err == nil && execCtx.proc != nil && execCtx.proc.HasExplicitInsertID() {
		ses.SetLastInsertID(execCtx.proc.GetLastInsertID())
	}
	// Deferred Kafka scan progress is OWNED BY THE TRANSACTION terminal
	// (TxnHandler.Commit/Rollback): a successful statement inside BEGIN /
	// autocommit=0 must not publish until the enclosing transaction commits,
	// or BEGIN; INSERT..SELECT FROM kafka_t; ROLLBACK would advance the
	// exactly-once chain past rows that were rolled back. A FAILED statement
	// discards here as a belt (its rollback path also discards).
	if err != nil {
		ses.FinalizeKafkaProgress(false)
	}
	if err != nil {
		return abortStagedReturning(execCtx, err)
	}

	// Record the rows affected by this statement so the ROW_COUNT() builtin in a
	// following statement (same proc for multi-statement COM_QUERY, or the next
	// COM_QUERY via the session) reads the correct value.
	recordLastAffectedRows(ses, execCtx)

	return respClientWhenSuccess(ses, execCtx)
}

func abortStagedReturning(execCtx *ExecCtx, cause error) error {
	if cause == nil || execCtx == nil || execCtx.returning == nil || execCtx.returning.stagedSaver == nil {
		return cause
	}
	return errors.Join(cause, execCtx.returning.stagedSaver.Abort(execCtx))
}

func executeStmtWithTxn(ses FeSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
) (err error) {
	ses.EnterFPrint(FPExecStmtWithTxn)
	defer ses.ExitFPrint(FPExecStmtWithTxn)
	if !ses.IsDerivedStmt() {
		err = executeStmtWithWorkspace(ses, statsArr, execCtx)
	} else {

		txnOp := ses.GetTxnHandler().GetTxn()
		//refresh proc txnOp
		execCtx.proc.Base.TxnOperator = txnOp

		err = dispatchStmt(ses, statsArr, execCtx)
		recordSessionDDL(ses, execCtx, err)
	}
	return
}

func executeStmtWithWorkspace(ses FeSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
) (err error) {
	ses.EnterFPrint(FPExecStmtWithWorkspace)
	defer ses.ExitFPrint(FPExecStmtWithWorkspace)
	if ses.IsDerivedStmt() {
		return
	}
	if client, ok := ses.(*Session); ok && client.accountRollbackPending.Load() {
		client.accountRollbackPending.Store(false)
		if _, rollingBack := execCtx.stmt.(*tree.RollbackTransaction); !rollingBack {
			return executionAccountRollback(execCtx.reqCtx)
		}
	}
	execCtx.txnOpt.Close()
	th := ses.GetTxnHandler()
	txnStmt := execCtx.stmt
	if client, ok := ses.(*Session); ok {
		txnStmt, err = transactionStatement(client, execCtx)
		if err != nil {
			return err
		}
		if setsNextTransactionCharacteristics(txnStmt) && th.InActiveTxn() {
			return moerr.NewCantChangeTxCharacteristics(execCtx.reqCtx)
		}
	}
	var autocommit bool
	var finishMaxExecutionTimer func(error) error
	finishTxn := true
	//derived stmt shares the same txn with ancestor.
	//it only executes select statements.

	//7. pass or commit or rollback txn
	// defer transaction state management.
	defer func() {
		if e := recover(); e != nil {
			moe, ok := e.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(execCtx.reqCtx, e))
			} else {
				err = errors.Join(err, moe)
			}

			ses.Error(execCtx.reqCtx, "recover from panic before finishTxnFunc", zap.Error(err))
		}
		if finishMaxExecutionTimer != nil {
			err = finishMaxExecutionTimer(err)
		}
		if finishTxn {
			err = finishTxnFunc(ses, err, execCtx)
			if held := execCtx.txnOpt.pendingLocks; held != nil {
				execCtx.txnOpt.pendingLocks = nil
				if err != nil {
					err = errors.Join(err, held.release(execCtx.reqCtx, timestamp.Timestamp{}))
				} else {
					ses.(*Session).tableLocks.Store(held)
				}
			}
			if _, unlock := execCtx.stmt.(*tree.UnLockTableStmt); unlock && err == nil && execCtx.txnOpt.byCommit {
				err = ses.(*Session).releaseTableLocks(execCtx.reqCtx)
			}
			if err == nil {
				th.publishNextCharacteristics(execCtx.txnOpt.nextAccessMode, execCtx.txnOpt.nextTxnIsolation)
			}
		}
	}()

	if session, ok := ses.(*Session); ok {
		finishMaxExecutionTimer, err = startMaxExecutionTimer(session, execCtx)
		if err != nil {
			return err
		}
	}

	_, _, _ = fault.TriggerFault("executeStmtWithWorkspace_panic")

	//1. start txn
	//special BEGIN,COMMIT,ROLLBACK
	beginStmt := false
	switch execCtx.stmt.(type) {
	case *tree.SetConnectionID, *tree.SetTransaction:
		// This session control statement has no workspace to start or finish.
		// doComQuery has already enforced the active-transaction policy.
		finishTxn = false
		return dispatchStmt(ses, statsArr, execCtx)
	case *tree.BeginTransaction:
		execCtx.txnOpt.byBegin = true
		beginStmt = true
	case *tree.CommitTransaction:
		execCtx.txnOpt.byCommit = true
		return nil
	case *tree.RollbackTransaction:
		execCtx.txnOpt.byRollback = true
		return nil
	case *tree.SavePoint, *tree.ReleaseSavePoint, *tree.RollbackToSavePoint:
		// Control statements have no new workspace entry to finish or undo.
		finishTxn = false
		return th.handleSavepoint(execCtx)
	}

	//in session migration, the txn forced to be autocommit.
	//then the txn can be committed.
	if execCtx.inMigration {
		autocommit = true
	} else {
		autocommit, err = autocommitValue(ses)
		if err != nil {
			return err
		}
	}

	execCtx.txnOpt.autoCommit = autocommit
	err = th.create(execCtx, txnStmt, nil)
	if err != nil {
		return err
	}

	if client, ok := ses.(*Session); ok {
		if u, switching := execCtx.stmt.(*tree.Use); !switching || u.Account == "" {
			if err = client.enterExecutionAccount(execCtx, client.executionAccount.Load(), false); err != nil {
				return err
			}
		}
	}
	//skip BEGIN stmt
	if beginStmt {
		return err
	}

	if ses.GetTxnHandler() == nil {
		panic("need txn handler")
	}

	txnOp := ses.GetTxnHandler().GetTxn()

	//refresh txn id
	ses.SetTxnId(txnOp.Txn().ID)
	ses.SetStaticTxnInfo(makeCompactTxnInfo(txnOp))

	//refresh proc txnOp
	execCtx.proc.Base.TxnOperator = txnOp

	err = disttae.CheckTxnIsValid(txnOp)
	if err != nil {
		return err
	}
	if backSes, ok := ses.(*backSession); ok {
		if hook := backSes.processHook; hook != nil {
			if err = hook(execCtx.reqCtx, execCtx.proc); err != nil {
				return err
			}
		}
	}

	ses.EnterFPrint(FPExecStmtWithWorkspaceBeforeStart)
	defer ses.ExitFPrint(FPExecStmtWithWorkspaceBeforeStart)
	//!!!NOTE!!!: statement management
	//2. start statement on workspace
	txnOp.GetWorkspace().StartStatement()
	//3. end statement on workspace
	// defer Start/End Statement management, called after finishTxnFunc()
	defer func() {
		if ses.GetTxnHandler() == nil {
			panic("need txn handler 2")
		}

		txnOp = ses.GetTxnHandler().GetTxn()
		if txnOp != nil {
			ses.EnterFPrint(FPExecStmtWithWorkspaceBeforeEnd)
			defer ses.ExitFPrint(FPExecStmtWithWorkspaceBeforeEnd)
			//most of the cases, txnOp will not nil except that "set autocommit = 1"
			//commit the txn immediately then the txnOp is nil.
			txnOp.GetWorkspace().EndStatement()
		}
	}()

	err = executeStmtWithIncrStmt(ses, statsArr, execCtx, txnOp)
	recordSessionDDL(ses, execCtx, err)

	return
}

func recordSessionDDL(ses FeSession, execCtx *ExecCtx, err error) {
	if err != nil || execCtx == nil {
		return
	}
	var queryPlan *plan.Plan
	if cw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
		queryPlan = cw.Plan()
	}
	if !changesSessionCatalog(execCtx.stmt, queryPlan) {
		return
	}
	if session := upstreamUserSession(ses); session != nil {
		session.advanceDDLVersion()
	}
}

func upstreamUserSession(ses FeSession) *Session {
	for ses != nil {
		if session, ok := ses.(*Session); ok {
			return session
		}
		next := ses.GetUpstream()
		if next == ses {
			return nil
		}
		ses = next
	}
	return nil
}

func executeStmtWithIncrStmt(ses FeSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx,
	txnOp TxnOperator,
) (err error) {
	var hasRecovered bool
	ses.EnterFPrint(FPExecStmtWithIncrStmt)
	defer ses.ExitFPrint(FPExecStmtWithIncrStmt)

	err = disttae.CheckTxnIsValid(txnOp)
	if err != nil {
		return err
	}

	if ses.IsDerivedStmt() {
		return
	}
	ses.EnterFPrint(FPExecStmtWithIncrStmtBeforeIncr)
	defer ses.ExitFPrint(FPExecStmtWithIncrStmtBeforeIncr)
	//3. increase statement id

	crs := new(perfcounter.CounterSet)
	newCtx := perfcounter.AttachS3RequestKey(execCtx.reqCtx, crs)
	err, hasRecovered = ExecuteFuncWithRecover(func() error {
		return txnOp.GetWorkspace().IncrStatementID(newCtx, false)
	})
	if err != nil || hasRecovered {
		return err
	}
	execCtx.txnOpt.statementRollbackReady = true
	if _, userSession := ses.(*Session); userSession && txnOp.Txn().Isolation == pbtxn.TxnIsolation_RC {
		execCtx.authorizationMu.Lock()
		// IncrStatementID has established this execution's RC visibility. An
		// earlier protected native check may already own its independent view.
		if execCtx.authorizationSnapshot.IsEmpty() {
			execCtx.authorizationSnapshot = txnOp.SnapshotTS()
		}
		execCtx.authorizationMu.Unlock()
	}
	stats := statistic.StatsInfoFromContext(newCtx)
	stats.AddTxnIncrStatementS3Request(statistic.S3Request{
		List:      crs.FileService.S3.List.Load(),
		Head:      crs.FileService.S3.Head.Load(),
		Put:       crs.FileService.S3.Put.Load(),
		Get:       crs.FileService.S3.Get.Load(),
		Delete:    crs.FileService.S3.Delete.Load(),
		DeleteMul: crs.FileService.S3.DeleteMulti.Load(),
	})

	defer func() {
		if ses.GetTxnHandler() == nil {
			panic("need txn handler 3")
		}

		//!!!NOTE!!!: it does not work
		//_, txnOp = ses.GetTxnHandler().GetTxn()
		//if txnOp != nil {
		//	err = rollbackLastStmt(execCtx, txnOp, err)
		//}
	}()

	err = dispatchStmt(ses, statsArr, execCtx)
	return
}

func dispatchStmt(ses FeSession,
	statsArr *statistic.StatsArray,
	execCtx *ExecCtx) (err error) {
	ses.EnterFPrint(FPDispatchStmt)
	defer ses.ExitFPrint(FPDispatchStmt)
	if !execCtx.inMigration {
		if err := guardReadOnlyCommand(execCtx.reqCtx, ses, execCtx.stmt); err != nil {
			return err
		}
	}
	//5. check plan within txn
	if !execCtx.input.isBinaryProtExecute && execCtx.cw.Plan() != nil {
		flag, err := withMaxExecutionBinding(execCtx, func() (bool, error) {
			return checkModify(execCtx.cw.Plan(), ses.GetTxnCompileCtx().Resolve)
		})
		if err != nil {
			return err
		}
		if flag {
			if s, ok := ses.(*Session); ok {
				s.invalidateCachedPlan(execCtx.input.getHash())
			}
			var stmts []tree.Statement
			stmts, err = parseSql(execCtx, ses.GetMySQLParser())
			if err != nil {
				return err
			}
			if len(stmts) != len(execCtx.cws) {
				return moerr.NewInternalError(execCtx.reqCtx, "the count of stmts parsed from cached sql is not equal to cws length")
			}
			if execCtx.rewriteEnabled {
				if err = addStatementRewriteHints(execCtx.reqCtx, stmts, execCtx.input.getSql(), sessionSQLModeForParser(ses), execCtx.input); err != nil {
					return err
				}
				remaps := make([]map[string]string, len(execCtx.cws))
				for i, cw := range execCtx.cws {
					if carrier, ok := cw.(interface{ GetRemapDb() map[string]string }); ok {
						remaps[i] = carrier.GetRemapDb()
					}
				}
				if err = applyRemapDbByStatement(execCtx.reqCtx, stmts, remaps); err != nil {
					return err
				}
			}
			for i, cw := range execCtx.cws {
				cw.ResetPlanAndStmt(stmts[i])
			}
		}
	}

	//6. execute stmt within txn
	switch sesImpl := ses.(type) {
	case *Session:
		return executeStmt(sesImpl, execCtx)
	case *backSession:
		return executeStmtInBack(sesImpl, statsArr, execCtx)
	default:
		return moerr.NewInternalError(execCtx.reqCtx, "no such session implementation")
	}
}

// Binary FLOAT/DOUBLE and PDO text parameters share the string vector.
// Only direct VALUES assignments to float columns reject these spellings.
func validateNonFiniteBinaryValuesParams(ctx context.Context, stmt tree.Statement, query *plan.Query, params *vector.Vector) error {
	if params == nil {
		return nil
	}
	var rows *tree.Select
	switch stmt := stmt.(type) {
	case *tree.Insert:
		rows = stmt.Rows
	case *tree.Replace:
		rows = stmt.Rows
	}
	if rows == nil {
		return nil
	}
	values, ok := rows.Select.(*tree.ValuesClause)
	if !ok {
		return nil
	}
	floatParam := binaryValuesFloatParams(query, params.Length())
	if floatParam == nil {
		return nil
	}
	for _, row := range values.Rows {
		for _, value := range row {
			for {
				paren, ok := value.(*tree.ParenExpr)
				if !ok {
					break
				}
				value = paren.Expr
			}
			param, ok := value.(*tree.ParamExpr)
			if !ok {
				continue
			}
			pos := param.Offset - 1
			if pos < 0 || pos >= len(floatParam) || !floatParam[pos] || params.IsNull(uint64(pos)) {
				continue
			}
			text := params.GetBytesAt(pos)
			if bytes.EqualFold(text, []byte("INF")) || bytes.EqualFold(text, []byte("+INF")) ||
				bytes.EqualFold(text, []byte("-INF")) || bytes.EqualFold(text, []byte("NAN")) {
				return moerr.NewAssignmentValueTruncated(ctx, "non-finite floating-point prepared parameter")
			}
		}
	}
	return nil
}

// Allocate only when a direct float assignment needs validation.
func binaryValuesFloatParams(query *plan.Query, count int) []bool {
	var positions []bool
	for _, node := range query.GetNodes() {
		cols := node.GetTableDef().GetCols()
		for i, col := range node.GetRowsetData().GetCols() {
			if i < len(cols) && !types.T(cols[i].GetTyp().Id).IsFloat() {
				continue
			}
			for _, row := range col.GetData() {
				expr := row.GetExpr()
				if !types.T(expr.GetTyp().Id).IsFloat() {
					continue
				}
				for fn := expr.GetF(); fn != nil; fn = expr.GetF() {
					if fn.GetFunc().GetObjName() != "cast" || len(fn.GetArgs()) != 2 ||
						!types.T(expr.GetTyp().Id).IsFloat() {
						break
					}
					expr = fn.GetArgs()[0]
				}
				if param := expr.GetP(); param != nil && param.Pos >= 0 && int(param.Pos) < count {
					if positions == nil {
						positions = make([]bool, count)
					}
					positions[param.Pos] = true
				}
			}
		}
	}
	return positions
}

func executeStmt(ses *Session,
	execCtx *ExecCtx,
) (err error) {
	ses.EnterFPrint(FPExecStmt)
	defer ses.ExitFPrint(FPExecStmt)
	defer execCtx.closeShowMetadataAuthorizationView(ses)
	ses.GetTxnCompileCtx().tcw = execCtx.cw
	if _, textExecute := execCtx.stmt.(*tree.Execute); textExecute || execCtx.input.isBinaryProtExecute {
		defer execCtx.proc.SetPrepareParams(nil)
	}

	var cmpBegin time.Time
	var ret interface{}

	getExecLocation := func() tree.ExecLocation {
		// because when isBinaryProtExecute is true, execCtx.stmt is preparestmt, actually it's execute
		if execCtx.input.isBinaryProtExecute {
			return tree.EXEC_IN_ENGINE
		}
		return execCtx.stmt.StmtKind().ExecLocation()
	}
	switch getExecLocation() {
	case tree.EXEC_IN_FRONTEND:
		stats, err := execInFrontend(ses, execCtx)
		defer execCtx.cw.RecordCompoundStmt(execCtx.reqCtx, stats)
		return err
	case tree.EXEC_IN_ENGINE:
		//in the computation engine
	}

	switch st := execCtx.stmt.(type) {
	case *tree.Select:
		if st.Ep != nil {
			if getPu(ses.GetService()).SV.DisableSelectInto {
				err = moerr.NewSyntaxError(execCtx.reqCtx, "Unsupport select statement")
				return
			}
			ses.InitExportConfig(st.Ep)
			defer func() {
				ses.ClearExportParam()
			}()
			err = doCheckFilePath(execCtx.reqCtx, ses, st.Ep)
			if err != nil {
				return
			}
		}
	case *tree.CreateDatabase:
		err = inputNameIsInvalid(execCtx.reqCtx, string(st.Name))
		if err != nil {
			return
		}
		if st.SubscriptionOption != nil && ses.GetTenantInfo() != nil && !ses.GetTenantInfo().IsAdminRole() {
			err = moerr.NewInternalError(execCtx.reqCtx, "only admin can create subscription")
			return
		}
		st.Sql = execCtx.sqlOfStmt
	case *tree.DropDatabase:
		err = inputNameIsInvalid(execCtx.reqCtx, string(st.Name))
		if err != nil {
			return
		}
	case *tree.ExplainAnalyze:
		ses.SetData(nil)
	case *tree.ExplainPhyPlan:
		ses.SetData(nil)
	case *tree.ShowTableStatus:
		ses.SetShowStmtType(ShowTableStatus)
		ses.SetData(nil)
	case *tree.ShowGrants:
		if len(st.Username) == 0 {
			st.Username = execCtx.userName
		}
		if len(st.Hostname) == 0 || st.Hostname == "%" {
			st.Hostname = rootHost
		}
	}

	cmpBegin = time.Now()

	ses.EnterFPrint(FPExecStmtBeforeCompile)
	defer ses.ExitFPrint(FPExecStmtBeforeCompile)
	if ret, err = execCtx.cw.Compile(execCtx, ses.GetOutputCallback(execCtx)); err != nil {
		return
	}

	if st, ok := execCtx.cw.GetAst().(*tree.DropDatabase); ok {
		ses.InvalidatePrivilegeCache()
		if string(st.Name) == ses.GetDatabaseName() {
			ses.SetDatabaseName("")
		}
	}
	defer func() {
		if c, ok := ret.(*compile.Compile); ok {
			var phyPlan *models.PhyPlan
			analyzeModule := c.GetAnalyzeModule()
			if analyzeModule != nil {
				phyPlan = analyzeModule.GetPhyPlan()
				execCtx.cw.SetExplainBuffer(analyzeModule.GetExplainPhyBuffer())
			}

			// Sync the latest plan after Run (it may have changed due to retry)
			if txnCw, ok := execCtx.cw.(*TxnComputationWrapper); ok {
				txnCw.plan = c.GetPlan()
			}

			// Serialize the execution plan as json
			_ = execCtx.cw.RecordExecPlan(execCtx.reqCtx, phyPlan)
			c.Release()
		}
	}()

	// cw.Compile may rewrite the stmt in the EXECUTE statement, we fetch the latest version
	//need to check again.
	execCtx.stmt = execCtx.cw.GetAst()
	if sc, ok := execCtx.stmt.(*tree.ShowCollation); ok && ret != nil {
		execCtx.stmt = &preparedShowCollation{sc}
	}
	if execCtx.input.isBinaryProtExecute {
		if err = validateNonFiniteBinaryValuesParams(execCtx.reqCtx, execCtx.stmt, execCtx.cw.Plan().GetQuery(), execCtx.proc.GetPrepareParams()); err != nil {
			return err
		}
	}
	switch execCtx.stmt.StmtKind().ExecLocation() {
	case tree.EXEC_IN_FRONTEND:
		_, err = execInFrontend(ses, execCtx)
		return err
	case tree.EXEC_IN_ENGINE:

	}

	if execCtx.stmt.StmtKind().RespType() == tree.RESP_DEFERRED_RESULT_ROW {
		if ses.GetIsInternal() || ses.IsBackgroundSession() {
			return moerr.NewNotSupported(execCtx.reqCtx, "DML RETURNING does not support internal executor")
		}
		compiled, ok := ret.(*compile.Compile)
		if !ok {
			return moerr.NewInternalError(execCtx.reqCtx, "DML RETURNING requires engine compile")
		}
		execCtx.returning = &returningState{spool: &returningSpool{}}
		compiled.SetResultSink(execCtx.returning.spool)
	}

	execCtx.runner = ret.(ComputationRunner)

	// only log if build time is longer than 1s
	if time.Since(cmpBegin) > time.Second {
		ses.Infof(execCtx.reqCtx, "time of Exec.Build : %s", time.Since(cmpBegin).String())
	}

	//output result & status
	StmtKind := execCtx.stmt.StmtKind().OutputType()
	switch StmtKind {
	case tree.OUTPUT_RESULT_ROW:
		err = executeResultRowStmt(ses, execCtx)
		if err != nil {
			return err
		}
	case tree.OUTPUT_STATUS:
		err = executeStatusStmt(ses, execCtx)
		if err != nil {
			return err
		}
	case tree.OUTPUT_UNDEFINED:
		if _, ok := execCtx.stmt.(*tree.Execute); !ok {
			return moerr.NewInternalErrorf(execCtx.reqCtx, "need set result type for %s", execCtx.sqlOfStmt)
		}
	}

	return
}

// execute query
// rollbackWholeTxnOnPreExecutionError applies mo_rollback_txn_on_error to a
// failure that never reached the executor.
//
// A parse error or a privilege rejection returns from doComQuery long before
// finishTxnFunc, which is where the setting is otherwise honoured. Without this
// the setting would quietly mean "any error the executor produced", exempting
// the ones that never got that far: with it on,
// `BEGIN; INSERT ...; selec 1; COMMIT;` would still COMMIT the row.
//
// It is called from the defer every COM_QUERY error path converges on. A
// statement that already rolled back has left no active transaction, so the
// guard below makes this a no-op for the errors finishTxnFunc handled, rather
// than rolling back twice.
func rollbackWholeTxnOnPreExecutionError(ses FeSession, execCtx *ExecCtx, retErr error) {
	if !sessionRollsBackTxnOnError(ses, retErr) {
		return
	}
	txnHandler := ses.GetTxnHandler()
	if txnHandler == nil || !txnHandler.InMultiStmtTransactionMode() || !txnHandler.InActiveTxn() {
		return
	}
	execCtx.txnOpt.byRollback = true
	if rbErr := txnHandler.Rollback(execCtx); rbErr != nil {
		// The statement's own error is what the client asked about; a failure
		// to roll back is logged, not substituted for it.
		ses.Error(execCtx.reqCtx, "rollback whole txn on error failed",
			zap.Error(rbErr), zap.Error(retErr))
	}
}

func beginStatementAuthorization(ses *Session, execCtx *ExecCtx) {
	execCtx.ses = ses
	execCtx.resetAuthorization()
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
}

// Apply the negotiated option to top-level text commands before running the
// first statement. Procedure bodies and internal SQL have their own scope.
func checkMultiStatementQuery(ses *Session, execCtx *ExecCtx, input *UserInput) error {
	if !isTopLevelClientStatement(ses, execCtx, input) || ses.GetIsInternal() ||
		ses.GetResponser().GetU32(CAPABILITY)&CLIENT_MULTI_STATEMENTS != 0 {
		return nil
	}
	resetDiagnosticsForStatement(ses, execCtx, input, nil)
	ses.sentRows.Store(0)
	return moerr.NewParseError(execCtx.reqCtx, "multiple statements are disabled for this connection")
}

func doComQuery(ses *Session, execCtx *ExecCtx, input *UserInput) (retErr error) {
	ses.EnterFPrint(FPDoComQuery)
	defer ses.ExitFPrint(FPDoComQuery)
	defer ses.ClearDDLOwnerRoleID()
	if input.rewritePolicy == nil && !input.isSetExpression {
		execCtx.resetAuthorization()
	}
	execCtx.ses = ses
	ses.GetTxnCompileCtx().SetExecCtx(execCtx)
	beginInstant := time.Now()
	execCtx.reqCtx = appendStatementAt(execCtx.reqCtx, beginInstant)
	execCtx.reqCtx = defines.AttachDDLOwnerRoleIDProvider(execCtx.reqCtx, ses)
	ses.SetShowStmtType(NotShowStatement)
	resper := ses.GetResponser()
	ses.SetSql(input.getSql())
	input.genHash()
	version := ses.GetCreateVersion()
	if len(version) == 0 {
		version = serverVersion.Load().(string)
	}

	sqlLen := len(input.getSql())
	if sqlLen != 0 {
		v2.TotalSQLLengthHistogram.Observe(float64(sqlLen))
		if strings.HasPrefix(input.sql, "LOAD DATA INLINE") {
			v2.LoadDataInlineSQLLengthHistogram.Observe(float64(sqlLen))
		} else {
			v2.OtherSQLLengthHistogram.Observe(float64(sqlLen))
		}
	}

	//the ses.GetUserName returns the user_name with the account_name.
	//here,we only need the user_name.
	userNameOnly := rootName

	// case: exec `set @ t= 2;` will trigger an internal query, like: `select 1 from dual`, in the same session.
	defer func(stmt *motrace.StatementInfo) {
		if stmt != nil {
			ses.tStmt = stmt
		}
	}(ses.tStmt)
	ses.tStmt = nil

	proc := ses.proc
	proc.ReplaceTopCtx(execCtx.reqCtx)
	// Frontend expressions also use Ctx, without building a new pipeline.
	// Do not let a completed request's cancellation survive session reuse.
	proc.ResetQueryContext()

	pu := getPu(ses.GetService())
	proc.Base.Id = ses.getNextProcessId()
	proc.Base.Lim.Size = pu.SV.ProcessLimitationSize
	proc.Base.Lim.SpillSize = pu.SV.ProcessLimitationSpillSize
	proc.Base.Lim.BatchRows = pu.SV.ProcessLimitationBatchRows
	proc.Base.Lim.MaxMsgSize = pu.SV.MaxMessageSize
	proc.Base.Lim.PartitionRows = pu.SV.ProcessLimitationPartitionRows
	proc.Base.SessionInfo = process.SessionInfo{
		User:          ses.GetUserName(),
		Host:          pu.SV.Host,
		ConnectionID:  uint64(resper.GetU32(CONNID)),
		Database:      ses.GetDatabaseName(),
		Version:       makeServerVersion(pu, version),
		TimeZone:      ses.GetTimeZone(),
		StorageEngine: pu.StorageEngine,
		LastInsertID:  ses.GetLastInsertID(),
		FoundRows:     ses.GetLastFoundRows(),
		SqlHelper:     ses.GetSqlHelper(),
		Buf:           ses.GetBuffer(),
		LogLevel:      zapcore.InfoLevel, //TODO: need set by session level config
		SessionId:     ses.GetSessId(),
	}
	// Establish the current statement's baseline routing snapshot before any
	// frontend helper can create a background executor. createCompile replaces
	// the policy with the statement's effective SET_VAR result later; this
	// baseline preserves session-level query_pool settings for early internal
	// SQL and for statements that do not compile (for example SET itself).
	proc.Base.SessionInfo.CNLabels = maps.Clone(ses.getCNLabels())
	proc.Base.SessionInfo.QuerySchedulingIntent = querySchedulingIntent(ses)
	proc.SetLastInsertID(ses.GetLastInsertID())
	// Carry the previous statement's affected rows into this proc so the
	// ROW_COUNT() builtin can read it.
	proc.SetAffectedRows(ses.GetLastAffectedRows())
	proc.SetResolveVariableFunc(ses.txnCompileCtx.ResolveVariable)
	proc.SetResolveVariableIsBinFunc(ses.txnCompileCtx.ResolveVariableIsBin)
	proc.SetResolveVariablePrepareParamKindFunc(ses.txnCompileCtx.ResolveVariablePrepareParamKind)
	refreshSessionInfo := func() {
		refreshStatementScopedSessionInfo(ses, proc)
		if staged := execCtx.setVariables; staged != nil {
			if staged.timeZone != nil {
				proc.Base.SessionInfo.TimeZone = staged.timeZone
			}
			if mode, ok := staged.session["sql_mode"].(string); ok {
				refreshStatementScopedSessionInfoWithSQLMode(mode, proc)
			}
		}
	}
	refreshSessionInfo()
	// Frontend client SQL — session-bound resolver. Procs constructed
	// via pkg/sql/compile/sql_executor.go's NewTopProcess inherit
	// IsFrontend from opts.IsFrontend() (default false → background);
	// this proc is built inline here so we set the flag explicitly,
	// paired with the resolver bind above as the "I have a session"
	// signal.
	proc.Base.IsFrontend = true
	// Copy curvalues stored in session to this proc.
	// Initialize the statement state with an independent copy.
	ses.initSequence(proc)

	// MySQL semantics: when a statement fails (parse / compile / execution error),
	// ROW_COUNT() for the following statement must return -1. recordLastAffectedRows
	// only runs after a statement succeeds, so cover every error path of the main
	// COM_QUERY / COM_STMT_EXECUTE flow here. proc is the session's reused proc and
	// is reseeded from the session on the next query, so the session value drives
	// the next statement; the proc is updated too for completeness.
	defer func() {
		if retErr == nil {
			return
		}
		markRowCountFailed(ses, proc)

		rollbackWholeTxnOnPreExecutionError(ses, execCtx, retErr)
	}()

	if ses.GetTenantInfo() != nil {
		if len(ses.GetTenantInfo().GetVersion()) != 0 {
			proc.Base.SessionInfo.Version = ses.GetTenantInfo().GetVersion()
		}
		userNameOnly = ses.GetTenantInfo().GetUser()
	}
	var span trace.Span
	execCtx.reqCtx, span = trace.Start(execCtx.reqCtx, "doComQuery",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End()

	proc.Base.SessionInfo.User = userNameOnly
	proc.Base.SessionInfo.QueryId = ses.getQueryId(input.isInternal())

	statsInfo := statistic.NewStatsInfo()
	statsInfo.ParseStage.ParseStartTime = beginInstant

	execCtx.reqCtx = statistic.ContextWithStatsInfo(execCtx.reqCtx, statsInfo)
	execCtx.isIssue3482 = input.isIssue3482Sql()

	executionInput := input
	stagedSQLMode := false
	stagedRemaining := ""
	var err error
	if ses.GetCmd() == COM_QUERY && input.getStmt() == nil && !input.isInternal() &&
		(input.rewritePolicy != nil && strings.Contains(input.getSql(), ";") || mayNeedSQLModeStaging(input.getSql())) {
		first, remaining, staged, stageErr := prepareSQLModeStagedExecution(
			execCtx.reqCtx,
			ses,
			ses.GetMySQLParser(),
			input.getSql(),
			input.rewritePolicy != nil,
		)
		if stageErr != nil {
			err = stageErr
		} else if staged {
			if err := checkMultiStatementQuery(ses, execCtx, input); err != nil {
				return err
			}
			stagedSQLMode = true
			stagedRemaining = remaining
			executionInput = newSQLStatementInput(input, first)
		}
	}
	if err == nil {
		executionInput, err = rewriteSQLStatementInput(execCtx.reqCtx, ses, executionInput)
		if !stagedSQLMode {
			input = executionInput
		}
	}

	var cws []ComputationWrapper
	if err == nil {
		execCtx.input = executionInput
		cws, err = GetComputationWrapper(execCtx, ses.GetDatabaseName(),
			ses.GetUserName(),
			pu.StorageEngine,
			proc, ses)
	}

	ParseDuration := time.Since(beginInstant)
	recordParseError := func(errorInput *UserInput, parseErr error) error {
		if isTopLevelClientStatement(ses, execCtx, errorInput) {
			ses.resetDiagnostics()
		}
		statsInfo.ParseStage.ParseDuration = time.Since(beginInstant)
		records, sources := errorInput.parseErrorRecords(ses)
		var recordErr error
		execCtx.reqCtx, recordErr = RecordParseErrorStatement(
			execCtx.reqCtx,
			ses,
			proc,
			beginInstant,
			records,
			sources,
			parseErr,
		)
		if recordErr != nil {
			return recordErr
		}
		if _, ok := parseErr.(*moerr.Error); !ok {
			parseErr = moerr.NewParseError(execCtx.reqCtx, parseErr.Error())
		}
		logStatementStringStatus(execCtx.reqCtx, ses, errorInput.getSql(), fail, parseErr)
		return parseErr
	}

	if err != nil {
		return recordParseError(input, err)
	}

	defer func() {
		execCtx.stmt = nil
		execCtx.cw = nil
		execCtx.cws = nil
		execCtx.runner = nil
		for _, cw := range cws {
			cw.Free()
		}
	}()
	if len(cws) > 1 && ses.GetCmd() == COM_QUERY {
		if err := checkMultiStatementQuery(ses, execCtx, input); err != nil {
			return err
		}
	}
	singleStatement := len(cws) == 1 && !stagedSQLMode
	if ses.GetCmd() == COM_STMT_PREPARE && !singleStatement {
		if len(cws) > 0 {
			resetDiagnosticsForStatement(ses, execCtx, input, cws[0].GetAst())
		}
		return moerr.NewParseError(execCtx.reqCtx, "prepare multi statements")
	}

	defer func() {
		ses.SetMysqlResultSet(nil)
		ses.rs = nil
		ses.p = nil
	}()

	canCache := !stagedSQLMode && input.canUsePlanCache() &&
		!containsJSONMergeCallWithSQLMode(input.getSql(), sqlModeForJSONMergeScan(ses, input))
	var sqlRecord []string
	if !stagedSQLMode && !input.isBinaryProtExecute {
		sqlRecord, err = sqlForRecordByStatementWithSQLMode(execCtx.reqCtx, input.getSql(), sessionSQLModeForParser(ses))
		if err != nil {
			return err
		}
	}
	stagedInputs := make([]*UserInput, 0, 1)
	stagedSQLRecords := make([]string, 0, 1)
	if stagedSQLMode {
		stagedInputs = append(stagedInputs, executionInput)
		stagedSQLRecords = append(stagedSQLRecords, sqlForRecord(executionInput.getSql()))
	}

	for i := 0; i < len(cws); i++ {
		cw := cws[i]
		stmt := cw.GetAst()
		currentInput := input
		currentSQLRecord := ""
		sqlType := input.getSqlSourceType(i)
		hasMoreStatements := i < len(cws)-1
		if stagedSQLMode {
			currentInput = stagedInputs[i]
			currentSQLRecord = stagedSQLRecords[i]
			sqlType = currentInput.getSqlSourceType(0)
			hasMoreStatements = hasStatement(stagedRemaining, sessionSQLModeForParser(ses))
		} else if input.isBinaryProtExecute {
			// parseStmtExecute generates only EXECUTE plus the numeric statement
			// name. Its envelope contains neither client SQL nor parameter bytes.
			currentSQLRecord = strings.TrimPrefix(input.getSql(), "/* cloud_nonuser */")
		} else {
			currentSQLRecord = sqlRecord[i]
		}
		// Install the policy that belongs to this wrapper before authorization and
		// planning. In particular, DefaultDatabase uses it for unqualified names.
		installStatementRemap(execCtx, cw)
		if stmt.GetQueryType() == tree.QueryTypeDDL || stmt.GetQueryType() == tree.QueryTypeDCL ||
			stmt.GetQueryType() == tree.QueryTypeOth ||
			stmt.GetQueryType() == tree.QueryTypeTCL {
			if _, ok := stmt.(*tree.SetVar); !ok {
				ses.cleanCache()
			}
			canCache = false
		}

		ses.SetMysqlResultSet(&MysqlResultSet{})
		ses.sentRows.Store(int64(0))
		resper.ResetStatistics() // move from getDataFromPipeline, for record column fields' data
		// ExecCtx is reused across statements in a multi-statement COM_QUERY;
		// clear the previous statement's run result so a statement that does not
		// set it (e.g. a status statement) does not inherit a stale AffectRows.
		execCtx.runResult = nil
		// Frontend-only statements and prepared SHOW bypass Compile.
		proc.BeginFoundRowsStatement(false)
		// The process is reused for every statement in a multi-statement
		// COM_QUERY. Clear the generated IDs for this statement. Keep the
		// session's LAST_INSERT_ID until another statement generates a value.
		proc.ResetStatementInsertIDs()
		if i > 0 && !stagedSQLMode {
			beginStatementAuthorization(ses, execCtx)
		}
		execCtx.prepareStmt = nil
		resetDiagnosticsForStatement(ses, execCtx, currentInput, stmt)
		if tcw, ok := cw.(*TxnComputationWrapper); ok && tcw.jsonTablePolicyWarnings != 0 {
			// A client retry must get the warning from a fresh parse.
			canCache = false
			if isTopLevelClientStatement(ses, execCtx, currentInput) {
				appendJSONTablePolicyWarnings(ses, tcw.jsonTablePolicyWarnings)
			}
		}
		removePrepareStmtForReplacement(ses, stmt)
		var err2 error
		execCtx.reqCtx, err2 = RecordStatement(execCtx.reqCtx, ses, proc, cw, beginInstant, currentSQLRecord, sqlType, singleStatement)
		if err2 != nil {
			return err2
		}

		statsInfo.Reset()
		//average parse duration
		statsInfo.ParseStage.ParseStartTime = beginInstant
		statsInfo.ParseStage.ParseDuration = time.Duration(ParseDuration.Nanoseconds() / int64(len(cws)))

		// Implicit-commit DDL commits prior work even if planning later fails. PREPARE
		// itself must leave the transaction alone.
		effective := stmt
		if execute, ok := stmt.(*tree.Execute); ok {
			if prepared, e := ses.GetPrepareStmt(execCtx.reqCtx, string(execute.Name)); e == nil && prepared != nil {
				effective = prepared.PrepareStmt
			}
		}
		// Leave missing prepared names to the normal unknown-handler error.
		if _, unresolved := effective.(*tree.Execute); !unresolved && isTopLevelClientStatement(ses, execCtx, currentInput) {
			if err = ses.checkExecutionAccountStatement(execCtx.reqCtx, effective); err != nil {
				logStatementStatus(execCtx.reqCtx, ses, stmt, fail, err)
				return err
			}
		}
		if held := ses.tableLocks.Load(); held != nil {
			if err = held.checkDDL(ses, effective); err != nil {
				return err
			}
		}
		execCtx.implicitCommit = requiresClientDDLCommit(ses, effective) && isTopLevelClientStatement(ses, execCtx, currentInput) && !ses.GetIsInternal()
		th := ses.GetTxnHandler()
		explicit := execCtx.implicitCommit && th != nil && th.InMultiStmtTransactionMode()
		// A multi-statement request reuses the process and context.
		if previous, _ := execCtx.reqCtx.Value(defines.ImplicitCommitFromExplicitTxn{}).(bool); previous != explicit {
			execCtx.reqCtx = context.WithValue(execCtx.reqCtx, defines.ImplicitCommitFromExplicitTxn{}, explicit)
			proc.ReplaceTopCtx(execCtx.reqCtx)
		}
		if execCtx.implicitCommit && th != nil && th.InActiveTxn() {
			execCtx.ses, execCtx.stmt, execCtx.proc, execCtx.resper = ses, stmt, proc, resper
			if err = th.Commit(execCtx); err != nil {
				logStatementStatus(execCtx.reqCtx, ses, stmt, fail, err)
				return err
			}
		}

		// Authorization can run background SQL before executeStmtWithResponse.
		// Refresh here for every statement, including multi-statement requests.
		refreshSessionInfo()
		tenant := ses.GetTenantNameWithStmt(stmt)
		//skip PREPARE statement here
		if ses.GetTenantInfo() != nil && !IsPrepareStatement(stmt) {
			ses.ClearDDLOwnerRoleID()
			authStats, err := authenticateUserCanExecuteStatement(execCtx.reqCtx, ses, stmt)
			if err != nil {
				logStatementStatus(execCtx.reqCtx, ses, stmt, fail, err)
				return err
			}
			statsInfo.PermissionAuth.Add(&authStats)
		}

		/*
				if it is in an active or multi-statement transaction, we check the type of the statement.
				Then we decide that if we can execute the statement.

			If we check the active transaction, it will generate the case below.
			case:
			set autocommit = 0;  <- no active transaction
			                     <- no active transaction
			drop table test1;    <- no active transaction, no error
			                     <- has active transaction
			drop table test1;    <- has active transaction, error
			                     <- has active transaction
		*/
		if ses.GetTxnHandler().InActiveTxn() {
			err = canExecuteStatementInUncommittedTransaction(execCtx.reqCtx, ses, stmt)
			if err != nil {
				logStatementStatus(execCtx.reqCtx, ses, stmt, fail, err)
				return err
			}
		}

		// Update UnixTime for the new query, which is used for NOW() /
		// CURRENT_TIMESTAMP. MySQL's session timestamp override freezes these
		// expressions for deterministic replay; zero restores the wall clock.
		proc.Base.UnixTime = statementUnixTimeNano(ses, execCtx)
		if ses.proc != nil {
			ses.proc.Base.UnixTime = proc.Base.UnixTime
		}
		execCtx.txnOpt.Close()
		execCtx.stmt = stmt
		execCtx.isLastStmt = !hasMoreStatements
		execCtx.tenant = tenant
		execCtx.userName = userNameOnly
		execCtx.sqlOfStmt = currentSQLRecord
		execCtx.cw = cw
		execCtx.proc = proc
		execCtx.resper = resper
		execCtx.ses = ses
		if stagedSQLMode {
			execCtx.cws = []ComputationWrapper{cw}
		} else {
			execCtx.cws = cws
		}
		execCtx.input = currentInput
		// A COM_QUERY may contain a SET followed by another statement. Refresh
		// the statement-owned snapshot after each preceding statement so a back
		// session created during planning sees both session settings and the
		// current statement's SET_VAR policy. sqlOfStmt is sanitized for logging;
		// use the wrapper's raw scheduling fragment when it is available.
		schedulingSQL := currentSQLRecord
		if tcw, ok := cw.(*TxnComputationWrapper); ok {
			schedulingSQL = tcw.schedulingSQLOr(schedulingSQL)
		}
		proc.Base.SessionInfo.CNLabels = maps.Clone(ses.getCNLabels())
		proc.Base.SessionInfo.QuerySchedulingIntent = querySchedulingIntentForStatement(ses, schedulingSQL)

		refreshSessionInfo()
		_, createView := stmt.(*tree.CreateView)
		_, alterView := stmt.(*tree.AlterView)
		if !singleStatement && (createView || alterView) {
			// View definitions are parsed again on read. Persist the raw
			// statement fragment, without preceding or following statements.
			err = execCtx.withRootSQL(schedulingSQL, sessionSQLModeForParser(ses), func() error {
				return executeStmtWithResponse(ses, execCtx)
			})
		} else {
			err = executeStmtWithResponse(ses, execCtx)
		}
		ses.ClearDDLOwnerRoleID()
		if err != nil {
			return err
		}

		if stagedSQLMode && hasMoreStatements {
			beginStatementAuthorization(ses, execCtx)
			if input.rewritePolicy != nil {
				policy, policyErr := input.rewritePolicy.withCurrentRoleRules(execCtx.reqCtx, ses)
				if policyErr != nil {
					return policyErr
				}
				refreshedInput := *input
				refreshedInput.rewritePolicy = policy
				input = &refreshedInput
			}
			nextInput, remaining, nextErr := nextSQLModeStatementInput(
				execCtx.reqCtx,
				ses,
				ses.GetMySQLParser(),
				input,
				stagedRemaining,
			)
			if nextErr != nil {
				return recordParseError(newSQLStatementInput(input, stagedRemaining), nextErr)
			}
			nextInput, nextErr = rewriteSQLStatementInput(execCtx.reqCtx, ses, nextInput)
			if nextErr != nil {
				return recordParseError(nextInput, nextErr)
			}
			execCtx.input = nextInput
			refreshSessionInfo()
			nextCWs, nextErr := GetComputationWrapper(execCtx, ses.GetDatabaseName(),
				ses.GetUserName(),
				pu.StorageEngine,
				proc, ses)
			if nextErr != nil {
				return recordParseError(nextInput, nextErr)
			}
			if len(nextCWs) != 1 {
				for _, nextCW := range nextCWs {
					nextCW.Free()
				}
				return moerr.NewInternalError(execCtx.reqCtx, "staged sql_mode execution parsed an unexpected statement count")
			}
			cws = append(cws, nextCWs[0])
			stagedInputs = append(stagedInputs, nextInput)
			stagedSQLRecords = append(stagedSQLRecords, sqlForRecord(nextInput.getSql()))
			stagedRemaining = remaining
		}

	} // end of for

	if canCache {
		ses.cacheExecutedPlans(input.getHash(), cws, currentProtocolVersion(proc))
	}

	return nil
}

func sessionTimestampOverrideValue(raw interface{}) (float64, bool) {
	var seconds float64
	switch value := raw.(type) {
	case float64:
		seconds = value
	case float32:
		seconds = float64(value)
	case int64:
		seconds = float64(value)
	case uint64:
		seconds = float64(value)
	default:
		return 0, false
	}
	if seconds > 0 {
		return seconds, true
	}
	return 0, false
}

func unixNanoToTimestampSysVar(unixNano int64) float64 {
	return float64(unixNano/int64(time.Microsecond)) / 1e6
}

// sessionTimestampToUnixNano converts a validated timestamp system variable.
// Round only the fractional seconds: multiplying the full epoch by 1e9 can
// round just below a microsecond boundary before temporal functions truncate it.
func sessionTimestampToUnixNano(seconds float64) int64 {
	whole, fraction := math.Modf(seconds)
	fractionMicros := min(int64(math.RoundToEven(fraction*1e6)), 999999)
	// Like MySQL, cap the rounded fraction rather than carrying into a new second.
	unixMicros := int64(whole)*1e6 + fractionMicros
	// The accepted DOUBLE upper endpoint can round above MaxInt64 nanoseconds.
	// Keep the last complete microsecond representable by the statement clock.
	unixMicros = min(unixMicros, math.MaxInt64/int64(time.Microsecond))
	return unixMicros * int64(time.Microsecond)
}

func rawSessionTimestampOverride(ses FeSession) (float64, bool) {
	switch s := ses.(type) {
	case *Session:
		return s.rawSessionTimestampOverride()
	case *backSession:
		for cur := s; cur != nil; cur = cur.parentBackSession {
			if cur.upstream != nil {
				return cur.upstream.rawSessionTimestampOverride()
			}
		}
	}
	return 0, false
}

func currentStatementTimestampSysVar(execCtx *ExecCtx, ses FeSession) float64 {
	if execCtx != nil && execCtx.proc != nil && execCtx.proc.Base != nil && execCtx.proc.Base.UnixTime > 0 {
		return unixNanoToTimestampSysVar(execCtx.proc.Base.UnixTime)
	}
	if s, ok := ses.(*Session); ok {
		return s.currentTimestampSysVar()
	}
	return unixNanoToTimestampSysVar(time.Now().UnixNano())
}

func latchUnoverriddenStatementUnixTime(ses FeSession, execCtx *ExecCtx) (int64, func()) {
	if execCtx == nil {
		return 0, func() {}
	}
	if _, overridden := rawSessionTimestampOverride(ses); overridden {
		return 0, func() {}
	}
	if execCtx.statementUnixTime > 0 {
		return execCtx.statementUnixTime, func() {}
	}
	prev := execCtx.statementUnixTime
	var unixTime int64
	if execCtx.proc != nil && execCtx.proc.Base != nil && execCtx.proc.Base.UnixTime > 0 {
		unixTime = execCtx.proc.Base.UnixTime
	} else {
		unixTime = time.Now().UnixNano()
	}
	execCtx.statementUnixTime = unixTime
	return unixTime, func() {
		execCtx.statementUnixTime = prev
	}
}

func statementUnixTimeNano(ses FeSession, execCtx *ExecCtx) int64 {
	if execCtx != nil && execCtx.setVariables != nil {
		if staged, ok := execCtx.setVariables.session["timestamp"]; ok {
			if seconds, overridden := sessionTimestampOverrideValue(staged); overridden {
				return sessionTimestampToUnixNano(seconds)
			}
			if execCtx.setVariables.unoverriddenUnixTime > 0 {
				return execCtx.setVariables.unoverriddenUnixTime
			}
			return time.Now().UnixNano()
		}
	}
	if seconds, overridden := rawSessionTimestampOverride(ses); overridden {
		return sessionTimestampToUnixNano(seconds)
	}
	if execCtx != nil && execCtx.statementUnixTime > 0 {
		return execCtx.statementUnixTime
	}
	return time.Now().UnixNano()
}

// sqlForRecordByStatement keeps the sanitized per-statement text aligned with
// the parser's AST list. HandleSqlForRecord intentionally preserves blank and
// comment-only semicolon fragments for its existing callers; execution skips
// those fragments, so filter them here before indexing by computation wrapper.
func sqlForRecordByStatement(ctx context.Context, sql string) ([]string, error) {
	return sqlForRecordByStatementWithSQLMode(ctx, sql, "")
}

func sqlForRecordByStatementWithSQLMode(ctx context.Context, sql string, sqlMode string) ([]string, error) {
	if isCmdFieldListSql(sql) || isCmdGetSnapshotTsSql(sql) ||
		isCmdGetDatabasesSql(sql) || isCmdGetMoIndexesSql(sql) ||
		isCmdGetDdlSql(sql) || isCmdGetObjectSql(sql) ||
		isCmdObjectListSql(sql) || isCmdCheckSnapshotFlushedSql(sql) {
		return parsers.HandleSqlForRecord(sql), nil
	}
	records, err := parsers.HandleSqlForRecordByStatementWithSQLMode(ctx, sql, sqlMode)
	if err != nil {
		return nil, err
	}
	// The record helper preserves one result per raw statement fragment.
	if len(records) == 1 {
		return records, nil
	}
	fragments, err := parsers.SplitSqlByStatementWithSQLMode(ctx, sql, sqlMode)
	if err != nil {
		return nil, err
	}
	byStatement := make([]string, 0, len(records))
	for i, fragment := range fragments {
		if parsers.FragmentHasStatement(fragment) {
			byStatement = append(byStatement, records[i])
		}
	}
	if len(byStatement) == 0 {
		return []string{""}, nil
	}
	return byStatement, nil
}

// schedulingSQLByStatementWithSQLMode keeps raw statement text (including
// optimizer comments) aligned with the parser's AST list. Unlike sqlForRecord,
// this text is control-plane input and must never be sanitized first.
func schedulingSQLByStatementWithSQLMode(ctx context.Context, sql string, sqlMode string, internalSource bool) ([]string, []string, error) {
	if isCmdFieldListSql(sql) || isCmdGetSnapshotTsSql(sql) ||
		isCmdGetDatabasesSql(sql) || isCmdGetMoIndexesSql(sql) ||
		isCmdGetDdlSql(sql) || isCmdGetObjectSql(sql) ||
		isCmdObjectListSql(sql) || isCmdCheckSnapshotFlushedSql(sql) {
		source := constant.InternalSql
		if !internalSource {
			source = statementSQLSource(sql, sqlMode)
		}
		return []string{sql}, []string{source}, nil
	}
	fragments, err := parsers.SplitSqlByStatementWithSQLMode(ctx, sql, sqlMode)
	if err != nil {
		return nil, nil, err
	}
	// Rewriting only prepends optimizer hints and retains original SQL. Ordinary
	// source markers therefore have identical meaning before and after rewrite.
	sources, err := sqlSourcesByFragment(ctx, sql, sqlMode, fragments, internalSource)
	if err != nil {
		return nil, nil, err
	}
	byStatement := make([]string, 0, len(fragments))
	bySource := sources[:0]
	for i, fragment := range fragments {
		if parsers.FragmentHasStatement(fragment) {
			byStatement = append(byStatement, fragment)
			bySource = append(bySource, sources[i])
		}
	}
	if len(byStatement) == 0 {
		source := constant.ExternSql
		if internalSource {
			source = constant.InternalSql
		}
		return []string{sql}, []string{source}, nil
	}
	return byStatement, bySource, nil
}

func checkNodeCanCache(p *plan2.Plan) bool {
	if queryPublicationPlanIsDynamic(p) {
		return false
	}
	if p == nil {
		return false
	}
	if q, ok := p.Plan.(*plan2.Plan_Query); ok {
		if q.Query.GetHasForeignKeyAction() {
			return false
		}
		for _, dep := range q.Query.GetCatalogDependencies() {
			// Publication mappings and named snapshots can change independently
			// of the table version captured when the name was bound.
			if dep.GetSubscriptionName() != "" || dep.GetSnapshot().GetExtraInfo().GetName() != "" {
				return false
			}
		}
		for _, node := range q.Query.Nodes {
			if node.NotCacheable || node.GetExtraOptions() == plan2.PublishedViewStreamOption {
				return false
			}
			if node.ObjRef != nil && len(node.ObjRef.SubscriptionName) > 0 {
				return false
			}
		}
	}
	return true
}

// ExecRequest the server execute the commands from the client following the mysql's routine
func ExecRequest(ses *Session, execCtx *ExecCtx, req *Request) (resp *Response, err error) {
	defer func() {
		if e := recover(); e != nil {
			markRowCountFailed(ses, ses.GetProc())
			moe, ok := e.(*moerr.Error)
			if !ok {
				err = errors.Join(err, moerr.ConvertPanicError(execCtx.reqCtx, e))
				resp = NewGeneralErrorResponse(COM_QUERY, ses.txnHandler.GetServerStatus(), err)
			} else {
				err = errors.Join(err, moe)
				resp = NewGeneralErrorResponse(COM_QUERY, ses.txnHandler.GetServerStatus(), moe)
			}
			// log the query's statement and error info.
			logStatementStatus(execCtx.reqCtx, ses, execCtx.stmt, fail, err)
		}
	}()
	_, _, _ = fault.TriggerFaultInDomain(fault.DomainFrontend, "exec_request_panic")

	ses.EnterFPrint(FPExecRequest)
	defer ses.ExitFPrint(FPExecRequest)

	var span trace.Span
	execCtx.reqCtx, span = trace.Start(execCtx.reqCtx, "ExecRequest",
		trace.WithKind(trace.SpanKindStatement))
	defer span.End()

	var sql string
	ses.Debugf(execCtx.reqCtx, "cmd %v", req.GetCmd())
	ses.beginProcessListCommand(req.GetCmd())
	defer ses.finishProcessListCommand()
	switch req.GetCmd() {
	case COM_QUIT:
		return resp, moerr.GetMysqlClientQuit()
	case COM_QUERY:
		var query = commonutil.UnsafeBytesToString(req.GetData().([]byte))
		// Capture policy before choosing a query execution path. Privilege
		// checks in doComQuery use this same statement authorization view.
		beginStatementAuthorization(ses, execCtx)
		rewritePolicy, rewriteErr := captureRewritePolicy(execCtx.reqCtx, ses)
		if rewriteErr != nil {
			if !isStandaloneRoleRuleControl(execCtx.reqCtx, query, sessionSQLModeForParser(ses)) {
				ses.resetDiagnostics()
				markRowCountFailed(ses, ses.GetProc())
				rollbackWholeTxnOnPreExecutionError(ses, execCtx, rewriteErr)
				return NewGeneralErrorResponse(COM_QUERY, ses.GetTxnHandler().GetServerStatus(), rewriteErr), nil
			}
			rewritePolicy = &rewritePolicySnapshot{}
		}
		// Sidecar offload: intercept /*+ SIDECAR */ or /*+ SIDECAR GPU */ hint
		// before normal processing. If sidecar is not configured, silently
		// fall through to normal MO execution.
		if isSidecar, useGPU := isSidecarQuery(query); isSidecar {
			ses.addSqlCount(1)
			if rewriteErr != nil || rewritePolicy.hasRoleRules() || sidecarQueryMustRunLocally(execCtx.reqCtx, ses, query) {
				query = stripSidecarHint(query)
			} else {
				err = handleSidecarOffload(ses, execCtx, query, useGPU)
				if err == nil {
					ses.resetDiagnostics()
					setRowCount(ses, ses.GetProc(), -1)
					mer := NewMysqlExecutionResult(0, 0, 0, 0, ses.GetMysqlResultSet())
					resp = ses.SetNewResponse(ResultResponse, 0, int(COM_QUERY), mer, true)
					return resp, nil
				}
				if err != errSidecarNotConfigured {
					ses.resetDiagnostics()
					markRowCountFailed(ses, ses.GetProc())
					resp = NewGeneralErrorResponse(COM_QUERY, ses.GetTxnHandler().GetServerStatus(), err)
					return resp, nil
				}
				// errSidecarNotConfigured: strip hint and fall through to normal execution
				query = stripSidecarHint(query)
			}
		} else {
			ses.addSqlCount(1)
		}
		ses.Debug(execCtx.reqCtx, "query trace", logutil.QueryField(commonutil.Abbreviate(query, int(getPu(ses.GetService()).SV.LengthOfQueryPrinted))))
		input := &UserInput{sql: query, rewritePolicy: rewritePolicy}
		err = doComQuery(ses, execCtx, input)
		if err != nil {
			markRowCountFailed(ses, ses.GetProc())
			resp = NewGeneralErrorResponse(COM_QUERY, ses.GetTxnHandler().GetServerStatus(), err)
			resp.isIssue3482 = input.isIssue3482Sql()
			if resp.isIssue3482 {
				resp.loadLocalFile = query
			}
		}
		return resp, nil
	case COM_INIT_DB:
		var dbname = commonutil.UnsafeBytesToString(req.GetData().([]byte))
		ses.addSqlCount(1)
		query := "use " + quoteIdentifierForSQL(dbname)
		err = doComQuery(ses, execCtx, &UserInput{sql: query})
		if err != nil {
			resp = NewGeneralErrorResponse(COM_INIT_DB, ses.GetTxnHandler().GetServerStatus(), err)
		}

		return resp, nil
	case COM_FIELD_LIST:
		var payload = commonutil.UnsafeBytesToString(req.GetData().([]byte))
		ses.addSqlCount(1)
		query := makeCmdFieldListSql(payload)
		err = doComQuery(ses, execCtx, &UserInput{sql: query})
		if err != nil {
			resp = NewGeneralErrorResponse(COM_FIELD_LIST, ses.GetTxnHandler().GetServerStatus(), err)
		}

		return resp, nil
	case COM_STATISTICS:
		stats := ses.getRoutineManager().statisticsText(time.Now())
		return NewResponse(StatisticsResponse, 0, 0, 0, 0, int(COM_STATISTICS), stats), nil

	case COM_PING:
		setRowCount(ses, ses.GetProc(), 0)
		resp = NewGeneralOkResponse(COM_PING, ses.GetTxnHandler().GetServerStatus())

		return resp, nil

	case COM_STMT_PREPARE:
		ses.SetCmd(COM_STMT_PREPARE)
		sql = commonutil.UnsafeBytesToString(req.GetData().([]byte))
		beginStatementAuthorization(ses, execCtx)
		policy, rewriteErr := captureRewritePolicy(execCtx.reqCtx, ses)
		if rewriteErr == nil {
			sql, rewriteErr = policy.rewrite(execCtx.reqCtx, sql, sessionSQLModeForParser(ses))
		}
		if rewriteErr != nil {
			ses.resetDiagnostics()
			markRowCountFailed(ses, ses.GetProc())
			rollbackWholeTxnOnPreExecutionError(ses, execCtx, rewriteErr)
			return NewGeneralErrorResponse(COM_STMT_PREPARE, ses.GetTxnHandler().GetServerStatus(), rewriteErr), nil
		}

		var preparedRemapDb map[string]string
		if policy.sessionEnabled {
			preparedRemapDb = extractInlineRemapDb(sql)
		}
		ses.addSqlCount(1)

		newLastStmtID := ses.GenNewStmtId()
		newStmtName := getPrepareStmtName(newLastStmtID)
		mode := mysql.ParseSQLModeFlags(sessionSQLModeForParser(ses))
		scanner := mysql.NewScannerWithSQLMode(dialect.MYSQL, sql, mode)
		token, _ := scanner.Scan()
		mysql.PutScanner(scanner)
		if token == mysql.SET || token == mysql.CHECK || token == mysql.OPTIMIZE || token == mysql.REPAIR || token == mysql.CHECKSUM {
			// SET and table-maintenance statements already route through SQL PREPARE
			// from a string so COM_STMT_PREPARE preserves syntax validation and PS errors.
			sql = sqlquote.StringWithMode(sql, mode.Has(mysql.SQLModeNoBackslashEscapes))
		}
		sql = fmt.Sprintf("prepare %s from %s", newStmtName, sql)
		ses.Debug(execCtx.reqCtx, "query trace", logutil.QueryField(sql))

		savedRowCount := ses.GetLastAffectedRows()
		err = doComQuery(ses, execCtx, &UserInput{
			sql:                       sql,
			remapDb:                   preparedRemapDb,
			rewritePolicy:             policy,
			rewritePolicyMaterialized: true,
		})
		if err != nil {
			resp = NewGeneralErrorResponse(COM_STMT_PREPARE, ses.GetTxnHandler().GetServerStatus(), err)
		} else {
			restoreRowCount(ses, ses.GetProc(), savedRowCount)
		}
		return resp, nil

	case COM_STMT_FETCH:
		ses.SetCmd(COM_STMT_FETCH)
		if err := fetchPreparedRows(ses, execCtx, req.GetData().([]byte)); err != nil {
			return NewGeneralErrorResponse(COM_STMT_FETCH, ses.GetTxnHandler().GetServerStatus(), err), nil
		}
		return nil, nil
	case COM_STMT_EXECUTE:
		ses.SetCmd(COM_STMT_EXECUTE)
		var prepareStmt *PrepareStmt
		sql, prepareStmt, err = parseStmtExecute(execCtx.reqCtx, ses, req.GetData().([]byte))
		if err != nil {
			ses.resetDiagnostics()
			if prepareStmt != nil {
				prepareStmt.clearBinaryParamState(ses.GetProc())
			}
			// MySQL semantics: a failed statement makes the next ROW_COUNT() return -1.
			// This parse failure never reaches doComQuery, so the error defer there
			// does not run; set the state explicitly here.
			markRowCountFailed(ses, ses.GetProc())
			return NewGeneralErrorResponse(COM_STMT_EXECUTE, ses.GetTxnHandler().GetServerStatus(), err), nil
		}
		execCtx.prepareColDef = prepareStmt.ColDefData
		execute := func() error {
			return doComQuery(ses, execCtx, &UserInput{sql: sql, stmtName: prepareStmt.Name, stmt: prepareStmt.PrepareStmt, preparePlan: prepareStmt.PreparePlan, isBinaryProtExecute: true, remapDb: prepareStmt.remapDb})
		}
		if query, ok := prepareStmt.PrepareStmt.(*tree.Select); ok && req.GetData().([]byte)[4] == 1 && query.Ep == nil && !query.IsPerform && len(query.IntoVariables()) == 0 {
			err = prepareStmt.executeWithCursor(ses, execCtx, execute)
		} else {
			err = execute()
		}
		if err != nil {
			markRowCountFailed(ses, ses.GetProc())
			resp = NewGeneralErrorResponse(COM_STMT_EXECUTE, ses.GetTxnHandler().GetServerStatus(), err)
		}
		prepareStmt.clearBinaryParamState(ses.GetProc())
		return resp, nil

	case COM_STMT_SEND_LONG_DATA:
		ses.SetCmd(COM_STMT_SEND_LONG_DATA)
		err = parseStmtSendLongData(execCtx.reqCtx, ses, req.GetData().([]byte))
		if err != nil {
			markRowCountFailed(ses, ses.GetProc())
			resp = NewGeneralErrorResponse(COM_STMT_SEND_LONG_DATA, ses.GetTxnHandler().GetServerStatus(), err)
			return resp, nil
		}
		return nil, nil

	case COM_STMT_CLOSE:
		// rewrite to "deallocate Prepare stmt_name"
		savedRowCount := ses.GetLastAffectedRows()
		data := req.GetData().([]byte)
		if len(data) < 4 {
			restoreRowCount(ses, ses.GetProc(), savedRowCount)
			return NewGeneralErrorResponse(COM_STMT_CLOSE, ses.GetTxnHandler().GetServerStatus(),
				moerr.NewInternalError(execCtx.reqCtx, "invalid COM_STMT_CLOSE packet")), nil
		}
		stmtID := binary.LittleEndian.Uint32(data[0:4])
		var preStmt *PrepareStmt
		stmtName := getPrepareStmtName(stmtID)
		preStmt, err = ses.GetPrepareStmt(execCtx.reqCtx, stmtName)
		if err != nil {
			restoreRowCount(ses, ses.GetProc(), savedRowCount)
			return NewGeneralErrorResponse(COM_STMT_CLOSE, ses.GetTxnHandler().GetServerStatus(), err), nil
		}
		prefix := ""
		if preStmt.IsCloudNonuser {
			prefix = "/* cloud_nonuser */"
		}
		sql = fmt.Sprintf("%sdeallocate prepare %s", prefix, stmtName)
		ses.Debug(execCtx.reqCtx, "query trace", logutil.QueryField(sql))

		// COM_STMT_CLOSE never changes ROW_COUNT(), including deallocation errors.
		err = doComQuery(ses, execCtx, &UserInput{sql: sql})
		if err != nil {
			resp = NewGeneralErrorResponse(COM_STMT_CLOSE, ses.GetTxnHandler().GetServerStatus(), err)
		}
		restoreRowCount(ses, ses.GetProc(), savedRowCount)
		return resp, nil

	case COM_STMT_RESET:
		//Payload of COM_STMT_RESET
		data := req.GetData().([]byte)
		if len(data) < 4 {
			// A malformed (too short) packet is a failed statement: reset
			// ROW_COUNT() to -1 and return an error instead of panicking on the slice.
			markRowCountFailed(ses, ses.GetProc())
			return NewGeneralErrorResponse(COM_STMT_RESET, ses.GetTxnHandler().GetServerStatus(),
				moerr.NewInternalError(execCtx.reqCtx, "invalid COM_STMT_RESET packet")), nil
		}
		stmtID := binary.LittleEndian.Uint32(data[0:4])
		stmtName := getPrepareStmtName(stmtID)
		var preStmt *PrepareStmt
		preStmt, err = ses.GetPrepareStmt(execCtx.reqCtx, stmtName)
		if err != nil {
			// MySQL semantics: a failed statement makes the next ROW_COUNT() return -1.
			// This early return never reaches doComQuery, so set the state here.
			markRowCountFailed(ses, ses.GetProc())
			return NewGeneralErrorResponse(COM_STMT_RESET, ses.GetTxnHandler().GetServerStatus(), err), nil
		}
		preStmt.closeCursor()
		prefix := ""
		if preStmt.IsCloudNonuser {
			prefix = "/* cloud_nonuser */"
		}
		sql = fmt.Sprintf("%sreset prepare %s", prefix, stmtName)
		ses.Debug(execCtx.reqCtx, "query trace", logutil.QueryField(sql))
		err = doComQuery(ses, execCtx, &UserInput{sql: sql})
		if err != nil {
			resp = NewGeneralErrorResponse(COM_STMT_RESET, ses.GetTxnHandler().GetServerStatus(), err)
		} else {
			setRowCount(ses, ses.GetProc(), 0)
		}
		return resp, nil

	case COM_SET_OPTION:
		err = handleSetOption(ses, execCtx, req.GetData().([]byte))
		setRowCount(ses, ses.GetProc(), -1)
		if err != nil {
			return NewGeneralErrorResponse(COM_SET_OPTION, ses.GetTxnHandler().GetServerStatus(), err), nil
		}
		return NewResponse(EoFResponse, 0, 0, 0, ses.GetTxnHandler().GetServerStatus(), int(COM_SET_OPTION), nil), nil

	default:
		markRowCountFailed(ses, ses.GetProc())
		resp = NewGeneralErrorResponse(req.GetCmd(), ses.GetTxnHandler().GetServerStatus(), moerr.NewInternalErrorf(execCtx.reqCtx, "unsupported command. 0x%x", int64(req.GetCmd())))
	}
	return resp, nil
}

func parseStmtExecute(reqCtx context.Context, ses *Session, data []byte) (string, *PrepareStmt, error) {
	// see https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_execute.html
	pos := 0
	if len(data) < 4 {
		return "", nil, moerr.NewInvalidInput(reqCtx, "sql command contains malformed packet")
	}
	stmtID := binary.LittleEndian.Uint32(data[0:4])
	pos += 4

	stmtName := getPrepareStmtName(stmtID)
	preStmt, err := ses.GetPrepareStmt(reqCtx, stmtName)
	if err != nil {
		return "", nil, err
	}

	preStmt.closeCursor()
	var sql string
	if preStmt.IsCloudNonuser {
		var buf [128]byte
		b := append(buf[:0], "/* cloud_nonuser */execute "...)
		b = append(b, stmtName...)
		sql = string(b)
	} else {
		var buf [64]byte
		b := append(buf[:0], "execute "...)
		b = append(b, stmtName...)
		sql = string(b)
	}

	ses.Debug(reqCtx, "query trace", logutil.QueryField(sql))
	err = ses.GetResponser().MysqlRrWr().ParseExecuteData(reqCtx, ses.GetProc(), preStmt, data, pos)
	if err != nil {
		return "", preStmt, err
	}
	return sql, preStmt, nil
}

func parseStmtSendLongData(reqCtx context.Context, ses *Session, data []byte) error {
	// see https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_stmt_send_long_data.html
	pos := 0
	if len(data) < 4 {
		return moerr.NewInvalidInput(reqCtx, "sql command contains malformed packet")
	}
	stmtID := binary.LittleEndian.Uint32(data[0:4])
	pos += 4

	stmtName := getPrepareStmtName(stmtID)
	preStmt, err := ses.GetPrepareStmt(reqCtx, stmtName)
	if err != nil {
		return err
	}

	var sql string
	if preStmt.IsCloudNonuser {
		var buf [128]byte
		b := append(buf[:0], "/* cloud_nonuser */send long data for stmt "...)
		b = append(b, stmtName...)
		sql = string(b)
	} else {
		var buf [64]byte
		b := append(buf[:0], "send long data for stmt "...)
		b = append(b, stmtName...)
		sql = string(b)
	}

	ses.Debug(reqCtx, "query trace", logutil.QueryField(sql))

	err = ses.GetResponser().MysqlRrWr().ParseSendLongData(reqCtx, ses.GetProc(), preStmt, data, pos)
	if err != nil {
		return err
	}
	return nil
}

/*
convert the type in computation engine to the type in mysql.
*/
func convertEngineTypeToMysqlType(ctx context.Context, engineType types.T, col *MysqlColumn) error {
	switch engineType {
	case types.T_any:
		col.SetColumnType(defines.MYSQL_TYPE_NULL)
	case types.T_json:
		col.SetColumnType(defines.MYSQL_TYPE_JSON)
	case types.T_bool:
		col.SetColumnType(defines.MYSQL_TYPE_BOOL)
	case types.T_bit:
		col.SetColumnType(defines.MYSQL_TYPE_BIT)
		col.SetSigned(false)
	case types.T_int8:
		col.SetColumnType(defines.MYSQL_TYPE_TINY)
	case types.T_uint8:
		col.SetColumnType(defines.MYSQL_TYPE_TINY)
		col.SetSigned(false)
	case types.T_int16:
		col.SetColumnType(defines.MYSQL_TYPE_SHORT)
	case types.T_uint16:
		col.SetColumnType(defines.MYSQL_TYPE_SHORT)
		col.SetSigned(false)
	case types.T_int32:
		col.SetColumnType(defines.MYSQL_TYPE_LONG)
	case types.T_uint32:
		col.SetColumnType(defines.MYSQL_TYPE_LONG)
		col.SetSigned(false)
	case types.T_int64:
		col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	case types.T_uint64:
		col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
		col.SetSigned(false)
	case types.T_float32:
		col.SetColumnType(defines.MYSQL_TYPE_FLOAT)
	case types.T_float64:
		col.SetColumnType(defines.MYSQL_TYPE_DOUBLE)
	case types.T_char:
		col.SetColumnType(defines.MYSQL_TYPE_STRING)
	case types.T_varchar:
		col.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	case types.T_array_float32, types.T_array_float64,
		types.T_array_bf16, types.T_array_float16, types.T_array_int8, types.T_array_uint8:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_datalink:
		col.SetColumnType(defines.MYSQL_TYPE_TEXT)
	case types.T_binary:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_varbinary:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_date:
		col.SetColumnType(defines.MYSQL_TYPE_DATE)
	case types.T_datetime:
		col.SetColumnType(defines.MYSQL_TYPE_DATETIME)
	case types.T_time:
		col.SetColumnType(defines.MYSQL_TYPE_TIME)
	case types.T_timestamp:
		col.SetColumnType(defines.MYSQL_TYPE_TIMESTAMP)
	case types.T_year:
		col.SetColumnType(defines.MYSQL_TYPE_YEAR)
		col.SetFlag(col.Flag() | uint16(defines.UNSIGNED_FLAG|defines.ZEROFILL_FLAG))
	case types.T_decimal64:
		col.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	case types.T_decimal128:
		col.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	case types.T_decimal256:
		col.SetColumnType(defines.MYSQL_TYPE_DECIMAL)
	case types.T_blob:
		col.SetColumnType(defines.MYSQL_TYPE_BLOB)
	case types.T_text:
		col.SetColumnType(defines.MYSQL_TYPE_TEXT)
	case types.T_geometry, types.T_geometry32:
		col.SetColumnType(defines.MYSQL_TYPE_GEOMETRY)
	case types.T_uuid:
		// Downgrade to string for client compatibility (e.g. Go MySQL driver).
		col.SetColumnType(defines.MYSQL_TYPE_VAR_STRING)
	case types.T_TS:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_Blockid:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_enum:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	case types.T_Rowid:
		col.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	default:
		return moerr.NewInternalErrorf(ctx, "RunWhileSend : unsupported type %d", engineType)
	}
	return nil
}

func convertMysqlTextTypeToBlobType(col *MysqlColumn) {
	if col.ColumnType() == defines.MYSQL_TYPE_TEXT {
		col.SetColumnType(defines.MYSQL_TYPE_BLOB)
	}
}

// build plan json when marhal plan error
func buildErrorJsonPlan(buffer *bytes.Buffer, uuid uuid.UUID, errcode uint16, msg string) []byte {
	var bytes [36]byte
	commonutil.EncodeUUIDHex(bytes[:], uuid[:])
	explainData := models.ExplainData{
		Code:    errcode,
		Message: msg,
		Uuid:    commonutil.UnsafeBytesToString(bytes[:]),
	}
	encoder := json.NewEncoder(buffer)
	encoder.SetEscapeHTML(false)
	encoder.Encode(explainData)
	return buffer.Bytes()
}

type jsonPlanHandler struct {
	jsonBytes              []byte
	statsBytes             statistic.StatsArray
	stats                  motrace.Statistic
	buffer                 *bytes.Buffer
	persistSchedulingTrace bool
	marshalHandler         *marshalPlanHandler
}

func NewJsonPlanHandler(ctx context.Context, stmt *motrace.StatementInfo, ses FeSession, plan *plan2.Plan, phyPlan *models.PhyPlan, opts ...marshalPlanOptions) *jsonPlanHandler {
	h := NewMarshalPlanHandler(ctx, stmt, plan, phyPlan, opts...)
	statsBytes, stats := h.Stats(ctx, ses)
	var staticJSON []byte
	if h.marshalPlan == nil && (h.schedulingTrace == nil || !h.schedulingTrace.PersistStandalone()) {
		if h.query != nil {
			staticJSON = sqlQueryIgnoreExecPlan
		} else {
			staticJSON = sqlQueryNoRecordExecPlan
		}
	}
	// The terminal resource refresh only needs the materialized ExplainData.
	// Do not retain the statement or logical plan while the record waits for
	// asynchronous export.
	h.stmt = nil
	h.query = nil
	return &jsonPlanHandler{
		jsonBytes:              staticJSON,
		statsBytes:             statsBytes,
		stats:                  stats,
		persistSchedulingTrace: h.persistSchedulingTrace,
		marshalHandler:         h,
	}
}

func newSchedulingTracePlanHandler(ctx context.Context, trace schedule.Trace) *jsonPlanHandler {
	trace = trace.Clone()
	h := &marshalPlanHandler{
		marshalPlanConfig: marshalPlanConfig{
			schedulingTrace: &trace,
		},
	}
	return &jsonPlanHandler{
		statsBytes:     statistic.DefaultStatsArray,
		marshalHandler: h,
	}
}

// SetResourceSummary forwards the sealed summary into the retained marshal
// handler. Marshal remains lazy so the final explain payload is encoded once.
func (h *jsonPlanHandler) SetResourceSummary(summary resource.StatementResourceSummary) {
	if h == nil || h.marshalHandler == nil {
		return
	}
	h.marshalHandler.SetResourceSummary(summary)
	if summary.LockRead != nil && h.marshalHandler.marshalPlan != nil {
		if h.buffer != nil {
			releaseMarshalPlanBufferPool(h.buffer)
			h.buffer = nil
		}
		h.jsonBytes = nil
	}
}

func (h *jsonPlanHandler) Stats(ctx context.Context) (statistic.StatsArray, motrace.Statistic) {
	return h.statsBytes, h.stats
}

func (h *jsonPlanHandler) Marshal(ctx context.Context) []byte {
	if h.jsonBytes == nil && h.marshalHandler != nil {
		h.jsonBytes = h.marshalHandler.Marshal(ctx)
		h.buffer = h.marshalHandler.handoverBuffer()
	}
	return h.jsonBytes
}

func (h *jsonPlanHandler) Free() {
	if h.buffer != nil {
		releaseMarshalPlanBufferPool(h.buffer)
		h.buffer = nil
		h.jsonBytes = nil
	}
	h.marshalHandler = nil
}

type marshalPlanConfig struct {
	waitActiveCost          time.Duration
	schedulingTrace         *schedule.Trace
	schedulingTraceRecorder *schedule.TraceRecorder
}

type marshalPlanOptions func(*marshalPlanConfig)

func WithWaitActiveCost(cost time.Duration) marshalPlanOptions {
	return func(h *marshalPlanConfig) {
		h.waitActiveCost = cost
	}
}

func WithSchedulingTrace(trace schedule.Trace) marshalPlanOptions {
	return func(h *marshalPlanConfig) {
		if trace.Empty() {
			return
		}
		cloned := trace.Clone()
		h.schedulingTrace = &cloned
	}
}

func withSchedulingTraceRecorder(recorder *schedule.TraceRecorder) marshalPlanOptions {
	return func(h *marshalPlanConfig) {
		h.schedulingTraceRecorder = recorder
	}
}

type marshalPlanHandler struct {
	query       *plan.Query
	marshalPlan *models.ExplainData
	stmt        *motrace.StatementInfo
	uuid        uuid.UUID
	buffer      *bytes.Buffer
	// internal sub statements, such as sub statements of compound statements,
	// are not user SQL requests and should not emit top-level diagnostics.
	isInternalSubStmt bool

	persistSchedulingTrace bool

	marshalPlanConfig
}

// NewMarshalPlanHandlerCompositeSubStmt builds the legacy diagnostic handler
// used by BackgroundExec projections for child statements.  The handler only
// projects plan statistics; it never publishes them to the statement
// resource root.
func NewMarshalPlanHandlerCompositeSubStmt(ctx context.Context, p *plan.Plan, opts ...marshalPlanOptions) *marshalPlanHandler {
	h := &marshalPlanHandler{isInternalSubStmt: true}
	if p != nil {
		h.query = p.GetQuery()
	}
	for _, opt := range opts {
		opt(&h.marshalPlanConfig)
	}
	return h
}

// SetResourceSummary injects an already sealed summary into a materialized
// explain plan. It intentionally does not touch the live resource root.
func (h *marshalPlanHandler) SetResourceSummary(summary resource.StatementResourceSummary) {
	if h == nil || h.marshalPlan == nil {
		return
	}
	h.marshalPlan.PhyPlan.Resource = &summary
}

func NewMarshalPlanHandler(ctx context.Context, stmt *motrace.StatementInfo, plan *plan2.Plan, phyPlan *models.PhyPlan, opts ...marshalPlanOptions) *marshalPlanHandler {
	// TODO: need mem improvement
	uuid := uuid.UUID(stmt.StatementID)
	stmt.MarkResponseAt()
	h := &marshalPlanHandler{
		stmt: stmt,
		uuid: uuid,
	}
	for _, opt := range opts {
		opt(&h.marshalPlanConfig)
	}
	if plan != nil && plan.GetQuery() != nil {
		h.query = plan.GetQuery()
	}
	needFullPlan := h.query != nil && h.needMarshalPlan()
	h.resolveSchedulingTrace(needFullPlan)

	if needFullPlan {
		h.marshalPlan = explain.BuildJsonPlan(ctx, h.uuid, &explain.MarshalPlanOptions, h.query)
		h.marshalPlan.NewPlanStats.SetWaitActiveCost(h.waitActiveCost)
		if phyPlan != nil {
			h.marshalPlan.PhyPlan = *phyPlan.CloneForExport()
		}
		if h.schedulingTrace != nil {
			h.marshalPlan.Scheduling = h.schedulingTrace
		}
	}
	return h
}

func (h *marshalPlanHandler) resolveSchedulingTrace(includeNormalLocal bool) {
	if h.schedulingTrace == nil && h.schedulingTraceRecorder != nil {
		trace := h.schedulingTraceRecorder.SnapshotForExport(includeNormalLocal)
		if !trace.Empty() {
			h.schedulingTrace = &trace
		}
	}
	if h.schedulingTrace != nil {
		h.persistSchedulingTrace = h.schedulingTrace.PersistStandalone()
	}
	// The recorder is only needed while constructing the synchronous handler.
	h.schedulingTraceRecorder = nil
}

// needMarshalPlan return true if statement.duration - waitActive > longQueryTime && NOT mo_logger query
// check longQueryTime, need after StatementInfo.MarkResponseAt
// MoLogger NOT record ExecPlan
func (h *marshalPlanHandler) needMarshalPlan() bool {
	return (h.stmt.Duration-h.waitActiveCost) > motrace.GetLongQueryTime() &&
		!h.stmt.IsMoLogger()
}

func (h *marshalPlanHandler) Free() {
	h.stmt = nil
	if h.buffer != nil {
		releaseMarshalPlanBufferPool(h.buffer)
		h.buffer = nil
	}
}

func (h *marshalPlanHandler) handoverBuffer() *bytes.Buffer {
	b := h.buffer
	h.buffer = nil
	return b
}

var marshalPlanBufferPool = sync.Pool{New: func() any {
	return bytes.NewBuffer(make([]byte, 0, 8192))
}}

// get buffer from marshalPlanBufferPool
func getMarshalPlanBufferPool() *bytes.Buffer {
	return marshalPlanBufferPool.Get().(*bytes.Buffer)
}

func releaseMarshalPlanBufferPool(b *bytes.Buffer) {
	marshalPlanBufferPool.Put(b)
}

// allocBufferIfNeeded should call just right before needed.
// It will reuse buffer from pool if possible.
func (h *marshalPlanHandler) allocBufferIfNeeded() {
	if h.buffer == nil {
		h.buffer = getMarshalPlanBufferPool()
	}
}

func (h *marshalPlanHandler) Marshal(ctx context.Context) (jsonBytes []byte) {
	var err error
	if h.marshalPlan != nil {
		sanitizeNonFiniteFloatValues(h.marshalPlan)
		h.allocBufferIfNeeded()
		h.buffer.Reset()
		var jsonBytesLen = 0
		// XXX, `buffer` can be used repeatedly as a global variable in the future
		// Provide a relatively balanced initial capacity [8192] for byte slice to prevent multiple memory requests
		encoder := json.NewEncoder(h.buffer)
		encoder.SetEscapeHTML(false)
		err = encoder.Encode(h.marshalPlan)
		if err != nil {
			moError := moerr.NewInternalErrorf(ctx, "serialize plan to json error: %s", err.Error())
			h.buffer.Reset()
			jsonBytes = buildErrorJsonPlan(h.buffer, h.uuid, moError.ErrorCode(), moError.Error())
		} else {
			jsonBytesLen = h.buffer.Len()
		}
		// BG: bytes.Buffer maintain buf []byte.
		// if buf[off:] not enough but len(buf) is enough place, then it will reset off = 0.
		// So, in here, we need call Next(...) after all data has been written
		if jsonBytesLen > 0 {
			jsonBytes = h.buffer.Next(jsonBytesLen)
		}
	} else if h.schedulingTrace != nil && h.schedulingTrace.PersistStandalone() {
		h.allocBufferIfNeeded()
		h.buffer.Reset()
		encoder := json.NewEncoder(h.buffer)
		encoder.SetEscapeHTML(false)
		if err = encoder.Encode(struct {
			Scheduling *schedule.Trace `json:"scheduling"`
		}{Scheduling: h.schedulingTrace}); err != nil {
			h.buffer.Reset()
			return sqlQueryIgnoreExecPlan
		}
		return h.buffer.Next(h.buffer.Len())
	} else if h.query != nil {
		// DO NOT use h.buffer
		return sqlQueryIgnoreExecPlan
	} else {
		// DO NOT use h.buffer
		return sqlQueryNoRecordExecPlan
	}
	return
}

func sanitizeNonFiniteFloatValues(v any) {
	sanitizeNonFiniteFloatValue(reflect.ValueOf(v), make(map[uintptr]struct{}))
}

func sanitizeNonFiniteFloatValue(v reflect.Value, seen map[uintptr]struct{}) {
	if !v.IsValid() {
		return
	}
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			sanitizeNonFiniteFloatValue(v.Elem(), seen)
		}
	case reflect.Ptr:
		if v.IsNil() {
			return
		}
		ptr := v.Pointer()
		if _, ok := seen[ptr]; ok {
			return
		}
		seen[ptr] = struct{}{}
		sanitizeNonFiniteFloatValue(v.Elem(), seen)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			sanitizeNonFiniteFloatValue(v.Field(i), seen)
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			sanitizeNonFiniteFloatValue(v.Index(i), seen)
		}
	case reflect.Map:
		if v.IsNil() {
			return
		}
		for _, key := range v.MapKeys() {
			value := v.MapIndex(key)
			if !value.IsValid() {
				continue
			}
			copied := reflect.New(value.Type()).Elem()
			copied.Set(value)
			sanitizeNonFiniteFloatValue(copied, seen)
			v.SetMapIndex(key, copied)
		}
	case reflect.Float32, reflect.Float64:
		if !v.CanSet() {
			return
		}
		f := v.Float()
		if math.IsNaN(f) || math.IsInf(f, 0) {
			v.SetFloat(0)
		}
	}
}

var sqlQueryIgnoreExecPlan = []byte(`{}`)
var sqlQueryNoRecordExecPlan = []byte(`{"code":200,"message":"sql query no record execution plan"}`)

func (h *marshalPlanHandler) Stats(ctx context.Context, ses FeSession) (statsByte statistic.StatsArray, stats motrace.Statistic) {
	statsByte.Reset()
	if h.query != nil {
		options := &explain.MarshalPlanOptions
		for _, node := range h.query.Nodes {
			if plan2.IsZeroScalarPrivilegeCarrier(node) {
				continue
			}
			if h.isInternalSubStmt {
				s := explain.GetStatistic4Trace(ctx, node, options)
				statsByte.Add(&s)
			}
			if node.NodeType == plan.Node_TABLE_SCAN || node.NodeType == plan.Node_EXTERNAL_SCAN {
				rows, bytes := explain.GetInputRowsAndInputSize(ctx, node, options)
				stats.RowsRead += rows
				stats.BytesScan += bytes
			}
		}
	} else if h.isInternalSubStmt {
		statsByte = statistic.DefaultStatsArray
	}
	// Top-level statements use the sealed ResourceRoot. Only rows/bytes are
	// projected from the plan; computing the legacy resource formula here would
	// be a shadow accounting path whose result is discarded by ExecPlan2Stats.
	if !h.isInternalSubStmt {
		return
	}
	statsInfo := statistic.StatsInfoFromContext(ctx)
	if statsInfo == nil {
		return
	}
	operatorTimeConsumed := int64(statsByte.GetTimeConsumed())
	totalTime := operatorTimeConsumed +
		int64(statsInfo.ParseStage.ParseDuration) +
		int64(statsInfo.PlanStage.PlanDuration) +
		int64(statsInfo.CompileStage.CompileDuration) +
		statsInfo.PrepareRunStage.ScopePrepareDuration +
		statsInfo.PrepareRunStage.CompilePreRunOnceDuration -
		statsInfo.PrepareRunStage.CompilePreRunOnceWaitLock -
		statsInfo.PlanStage.BuildPlanStatsIOConsumption -
		(statsInfo.IOAccessTimeConsumption + statsInfo.S3FSPrefetchFileIOMergerTimeConsumption)
	if totalTime < 0 {
		if !h.isInternalSubStmt && ses != nil && h.stmt != nil {
			ses.Infof(ctx, "negative cpu statement_id:%s, statement_type:%s", uuid.UUID(h.stmt.StatementID).String(), h.stmt.StatementType)
		}
		v2.GetTraceNegativeCUCounter("cpu").Inc()
	} else {
		statsByte.WithTimeConsumed(float64(totalTime))
	}

	planS3Input := statsInfo.PlanStage.BuildPlanS3Request.CountPUT()
	planS3Output := statsInfo.PlanStage.BuildPlanS3Request.CountGET()
	planS3List := statsInfo.PlanStage.BuildPlanS3Request.CountLIST()
	planS3Delete := statsInfo.PlanStage.BuildPlanS3Request.CountDELETE()
	compileS3Input := statsInfo.CompileStage.CompileS3Request.CountPUT()
	compileS3Output := statsInfo.CompileStage.CompileS3Request.CountGET()
	compileS3List := statsInfo.CompileStage.CompileS3Request.CountLIST()
	compileS3Delete := statsInfo.CompileStage.CompileS3Request.CountDELETE()
	preRunS3Input := statsInfo.PrepareRunStage.ScopePrepareS3Request.CountPUT()
	preRunS3Output := statsInfo.PrepareRunStage.ScopePrepareS3Request.CountGET()
	preRunS3List := statsInfo.PrepareRunStage.ScopePrepareS3Request.CountLIST()
	preRunS3Delete := statsInfo.PrepareRunStage.ScopePrepareS3Request.CountDELETE()
	statsByte.WithS3IOInputCount(statsByte.GetS3IOInputCount() + float64(planS3Input+compileS3Input+preRunS3Input))
	statsByte.WithS3IOOutputCount(statsByte.GetS3IOOutputCount() + float64(planS3Output+compileS3Output+preRunS3Output))
	statsByte.WithS3IOListCount(statsByte.GetS3IOListCount() + float64(planS3List+compileS3List+preRunS3List))
	statsByte.WithS3IODeleteCount(statsByte.GetS3IODeleteCount() + float64(planS3Delete+compileS3Delete+preRunS3Delete))
	statsByte.Add(&statsInfo.PermissionAuth)
	return
}

func handleSetOption(ses *Session, execCtx *ExecCtx, data []byte) (err error) {
	if len(data) < 2 {
		return moerr.NewInternalError(execCtx.reqCtx, "invalid cmd_set_option data length")
	}
	protocol := ses.GetResponser().MysqlRrWr()
	capability := protocol.GetU32(CAPABILITY)
	switch binary.LittleEndian.Uint16(data[:2]) {
	case 0:
		capability |= CLIENT_MULTI_STATEMENTS
	case 1:
		capability &^= CLIENT_MULTI_STATEMENTS
	default:
		return moerr.NewInternalError(execCtx.reqCtx, "invalid cmd_set_option data")
	}
	protocol.SetU32(CAPABILITY, capability)
	return nil
}

func handleExecUpgrade(ses *Session, execCtx *ExecCtx, st *tree.UpgradeStatement) error {
	retryCount := st.Retry
	if st.Retry <= 0 {
		retryCount = 1
	}
	err := ses.UpgradeTenant(execCtx.reqCtx, st.Target.AccountName, uint32(retryCount), st.Target.IsALLAccount)
	if err != nil {
		return err
	}

	return nil
}
