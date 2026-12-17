// Copyright 2022 Matrix Origin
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

package motrace

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"

	"github.com/matrixorigin/matrixone/pkg/util/export/table"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
)

const (
	SystemDBConst = "system"
	StatsDatabase = SystemDBConst
)
const (
	// statementInfoTbl is an EXTERNAL table
	statementInfoTbl = "statement_info"
	RawLogTbl        = "rawlog"

	// spanInfoTbl is a view
	spanInfoTbl  = "span_info"
	logInfoTbl   = "log_info"
	errorInfoTbl = "error_info"

	SqlStatementHotspotTbl = "sql_statement_hotspot"
)

var (
	stmtIDCol    = table.UuidStringColumn("statement_id", "statement uniq id")
	txnIDCol     = table.UuidStringColumn("transaction_id", "txn uniq id")
	sesIDCol     = table.UuidStringColumn("session_id", "session uniq id")
	accountCol   = table.StringColumn("account", "account name")
	accountIdCol = table.UInt32Column("account_id", "account id")
	roleIdCol    = table.Int64Column("role_id", "role id")
	userCol      = table.StringColumn("user", "user name")
	hostCol      = table.StringColumn("host", "user client ip")
	dbCol        = table.StringColumn("database", "what database current session stay in.")
	stmtCol      = table.TextColumn("statement", "sql statement")
	stmtTagCol   = table.TextColumn("statement_tag", "note tag in statement(Reserved)")
	stmtFgCol    = table.TextColumn("statement_fingerprint", "note tag in statement(Reserved)")
	nodeUUIDCol  = table.UuidStringColumn("node_uuid", "node uuid, which node gen this data.")
	nodeTypeCol  = table.StringColumn("node_type", "node type in MO, val in [DN, CN, LOG]")
	reqAtCol     = table.DatetimeColumn("request_at", "request accept datetime")
	respAtCol    = table.DatetimeColumn("response_at", "response send datetime")
	durationCol  = table.UInt64Column("duration", "exec time, unit: ns")
	statusCol    = table.StringColumn("status", "sql statement running status, enum: Running, Success, Failed")
	errorCol     = table.TextColumn("error", "error message")
	execPlanCol  = table.TextDefaultColumn("exec_plan", `{}`, "statement execution plan")
	rowsReadCol  = table.Int64Column("rows_read", "rows read total")
	bytesScanCol = table.Int64Column("bytes_scan", "bytes scan total")
	statsCol     = table.TextDefaultColumn("stats", `[]`, "global stats info in exec_plan")
	stmtTypeCol  = table.StringColumn("statement_type", "statement type, val in [Insert, Delete, Update, Drop Table, Drop User, ...]")
	queryTypeCol = table.StringColumn("query_type", "query type, val in [DQL, DDL, DML, DCL, TCL]")
	sqlTypeCol   = table.TextColumn("sql_source_type", "sql statement source type")
	aggrCntCol   = table.Int64Column("aggr_count", "the number of statements aggregated")
	resultCntCol = table.Int64Column("result_count", "the number of rows of sql execution results")
	connIdCol    = table.Int64Column("connection_id", "connection id")
	cuCol        = table.ValueColumnWithPrec("cu", "cu cost", 4)

	SingleStatementTable = &table.Table{
		Account:  table.AccountSys,
		Database: StatsDatabase,
		Table:    statementInfoTbl,
		Columns: []table.Column{
			stmtIDCol,
			txnIDCol,
			sesIDCol,
			accountCol,
			accountIdCol,
			userCol,
			hostCol,
			dbCol,
			stmtCol,
			stmtTagCol,
			stmtFgCol,
			nodeUUIDCol,
			nodeTypeCol,
			reqAtCol,
			respAtCol,
			durationCol,
			statusCol,
			errCodeCol,
			errorCol,
			execPlanCol,
			rowsReadCol,
			bytesScanCol,
			statsCol,
			stmtTypeCol,
			queryTypeCol,
			roleIdCol,
			sqlTypeCol,
			aggrCntCol,
			resultCntCol,
			// mo 2.0
			connIdCol,
			cuCol,
		},
		PrimaryKeyColumn: nil,
		ClusterBy:        []table.Column{reqAtCol, accountIdCol},
		// Engine
		Engine:        table.NormalTableEngine,
		Comment:       "record each statement and stats info" + catalog.MO_COMMENT_NO_DEL_HINT,
		PathBuilder:   table.NewAccountDatePathBuilder(),
		AccountColumn: &accountCol,
		// TimestampColumn
		TimestampColumn: &respAtCol,
		// SupportUserAccess
		SupportUserAccess: true,
		// SupportConstAccess
		SupportConstAccess: true,
	}

	rawItemCol      = table.StringColumn("raw_item", "raw log item")
	timestampCol    = table.DatetimeColumn("timestamp", "timestamp of action")
	loggerNameCol   = table.StringColumn("logger_name", "logger name")
	levelCol        = table.StringColumn("level", "log level, enum: debug, info, warn, error, panic, fatal")
	callerCol       = table.StringColumn("caller", "where it log, like: package/file.go:123")
	messageCol      = table.TextColumn("message", "log message")
	extraCol        = table.TextDefaultColumn("extra", `{}`, "log dynamic fields")
	errCodeCol      = table.StringDefaultColumn("err_code", `0`, "error code info")
	stackCol        = table.StringWithScale("stack", 2048, "stack info")
	traceIDCol      = table.UuidStringColumn("trace_id", "trace uniq id")
	spanIDCol       = table.SpanIDStringColumn("span_id", "span uniq id")
	sessionIDCol    = table.UuidStringColumn("session_id", "session id")
	statementIDCol  = table.UuidStringColumn("statement_id", "statement id")
	spanKindCol     = table.StringColumn("span_kind", "span kind, enum: internal, statement, remote")
	parentSpanIDCol = table.SpanIDStringColumn("parent_span_id", "parent span uniq id")
	spanNameCol     = table.StringColumn("span_name", "span name, for example: step name of execution plan, function name in code, ...")
	startTimeCol    = table.DatetimeColumn("start_time", "start time")
	endTimeCol      = table.DatetimeColumn("end_time", "end time")
	resourceCol     = table.TextDefaultColumn("resource", `{}`, "static resource information")

	UpgradeColumns = map[string]map[string][]table.Column{
		"1.0": {
			"ADD": {
				statementIDCol,
				sessionIDCol,
			},
		},
	}

	SingleRowLogTable = &table.Table{
		Account:  table.AccountSys,
		Database: StatsDatabase,
		Table:    RawLogTbl,
		Columns: []table.Column{
			rawItemCol,
			nodeUUIDCol,
			nodeTypeCol,
			spanIDCol,
			traceIDCol,
			loggerNameCol,
			timestampCol,
			levelCol,
			callerCol,
			messageCol,
			extraCol,
			errCodeCol,
			errorCol,
			stackCol,
			spanNameCol,
			parentSpanIDCol,
			startTimeCol,
			endTimeCol,
			durationCol,
			resourceCol,
			spanKindCol,
			statementIDCol,
			sessionIDCol,
		},
		PrimaryKeyColumn: nil,
		ClusterBy:        []table.Column{timestampCol},
		Engine:           table.NormalTableEngine,
		Comment:          "read merge data from log, error, span" + catalog.MO_COMMENT_NO_DEL_HINT,
		PathBuilder:      table.NewAccountDatePathBuilder(),
		AccountColumn:    nil,
		// TimestampColumn
		TimestampColumn: &timestampCol,
		// SupportUserAccess
		SupportUserAccess: false,
		// SupportConstAccess
		SupportConstAccess: true,
	}

	logView = &table.View{
		Database:    StatsDatabase,
		Table:       logInfoTbl,
		OriginTable: SingleRowLogTable,
		Columns: []table.Column{
			traceIDCol,
			spanIDCol,
			spanKindCol,
			nodeUUIDCol,
			nodeTypeCol,
			timestampCol,
			loggerNameCol,
			levelCol,
			callerCol,
			messageCol,
			extraCol,
			stackCol,
			sessionIDCol,
			statementIDCol,
		},
		Condition: &table.ViewSingleCondition{Column: rawItemCol, Table: logInfoTbl},
	}

	errorView = &table.View{
		Database:    StatsDatabase,
		Table:       errorInfoTbl,
		OriginTable: SingleRowLogTable,
		Columns: []table.Column{
			timestampCol,
			errCodeCol,
			errorCol,
			traceIDCol,
			spanIDCol,
			spanKindCol,
			nodeUUIDCol,
			nodeTypeCol,
			stackCol,
		},
		Condition: &table.ViewSingleCondition{Column: rawItemCol, Table: errorInfoTbl},
	}

	spanView = &table.View{
		Database:    StatsDatabase,
		Table:       spanInfoTbl,
		OriginTable: SingleRowLogTable,
		Columns: []table.Column{
			traceIDCol,
			spanIDCol,
			parentSpanIDCol,
			spanKindCol,
			nodeUUIDCol,
			nodeTypeCol,
			spanNameCol,
			startTimeCol,
			endTimeCol,
			durationCol,
			resourceCol,
			extraCol,
		},
		Condition: &table.ViewSingleCondition{Column: rawItemCol, Table: spanInfoTbl},
	}

	SqlStatementHotspotView = &table.View{
		Database:    StatsDatabase,
		Table:       SqlStatementHotspotTbl,
		OriginTable: SingleStatementTable,
		Columns: []table.Column{
			table.StringColumn("statement_id", "the statement's uuid"),
			table.StringColumn("statement", "query's statement"),
			table.ValueColumn("timeconsumed", "query's exec time (unit: ms)"),
			table.ValueColumn("memorysize", "query's consume mem size (unit: MiB)"),
			table.DatetimeColumn("collecttime", "collected time, same as query's response time"),
			table.StringColumn("node", "cn node uuid"),
			table.StringColumn("account", "account id "),
			table.StringColumn("user", "user name"),
			table.StringColumn("type", "statement type, like: [Insert, Delete, Update, Select, ...]"),
		},
		CreateSql: table.ViewCreateSqlString(fmt.Sprintf(`CREATE VIEW IF NOT EXISTS system.sql_statement_hotspot AS
select statement_id, statement, duration / 1e6 as timeconsumed,
cast(json_unquote(json_extract(stats, '$[%d]')) / 1048576.00 as decimal(38,3)) as memorysize,
response_at as collecttime,
node_uuid as node,
account,
user,
statement_type as type
 from system.statement_info
 where response_at > date_sub(now(), interval 10 minute) and response_at < now()
and aggr_count = 0 order by duration desc limit 10;`, statistic.StatsArrayIndexMemorySize)),
		SupportUserAccess: false,
	}
)

const (
	sqlCreateDBConst = `create database if not exists ` + StatsDatabase
)

var tables = []*table.Table{SingleStatementTable, SingleRowLogTable}
var views = []*table.View{logView, errorView, spanView, SqlStatementHotspotView}

// TrustedSystemViewDefinitions returns the canonical CREATE VIEW DDLs for
// built-in views in the `system` database, keyed by lowercased view name.
func TrustedSystemViewDefinitions(ctx context.Context) map[string]string {
	defs := make(map[string]string, len(views))
	for _, v := range views {
		defs[strings.ToLower(v.Table)] = v.ToCreateSql(ctx, true)
	}
	return defs
}

// InitSchemaByInnerExecutor init schema, which can access db by io.InternalExecutor on any Node.
func InitSchemaByInnerExecutor(ctx context.Context, ieFactory func() ie.InternalExecutor) error {
	exec := ieFactory()
	if exec == nil {
		return nil
	}
	exec.ApplySessionOverride(ie.NewOptsBuilder().Database(StatsDatabase).Internal(true).Finish())
	mustExec := func(sql string) error {
		if err := exec.Exec(ctx, sql, ie.NewOptsBuilder().Finish()); err != nil {
			return moerr.NewInternalErrorf(ctx, "[Trace] init table error: %v, sql: %s", err, sql)
		}
		return nil
	}

	if err := mustExec(sqlCreateDBConst); err != nil {
		return err
	}
	var createCost time.Duration
	defer func() {
		logutil.Debugf("[Trace] init tables: create cost %d ms",
			createCost.Milliseconds())
	}()
	instant := time.Now()

	for _, tbl := range tables {
		if err := mustExec(tbl.ToCreateSql(ctx, true)); err != nil {
			return err
		}
	}
	for _, v := range views {
		if err := mustExec(v.ToCreateSql(ctx, true)); err != nil {
			return err
		}
	}

	createCost = time.Since(instant)
	return nil
}

// GetAllTables
//
// Deprecated: use table.GetAllTables() instead.
func GetAllTables() []*table.Table {
	return tables
}

// GetSchemaForAccount return account's table, and view's schema
func GetSchemaForAccount(ctx context.Context, account string) []string {
	var sqls = make([]string, 0, 1)
	for _, tbl := range tables {
		if tbl.SupportUserAccess {
			t := tbl.Clone()
			t.Account = account
			sqls = append(sqls, t.ToCreateSql(ctx, true))
		}
	}
	for _, v := range views {
		if v.SupportUserAccess && v.OriginTable.SupportUserAccess {
			sqls = append(sqls, v.ToCreateSql(ctx, true))
		}

	}
	return sqls
}

func init() {
	for _, tbl := range tables {
		tbl.GetRow(context.Background()).Free()
		if old := table.RegisterTableDefine(tbl); old != nil {
			panic(moerr.NewInternalErrorf(context.Background(), "table already registered: %s", old.GetIdentify()))
		}
	}
}
