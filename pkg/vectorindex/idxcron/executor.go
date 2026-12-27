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

package idxcron

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	idxcronplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/idxcron"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

// findReindexAlgo locates the plugin whose SyncDescriptor.IdxcronAction
// matches the cron task's action string. Returns (plugin, true) on a
// hit; the caller reads IdxcronAlgoToken / IdxcronListsAware off
// plugin.Catalog().SyncDescriptor() and dispatches the per-algo
// rebuild gate via plugin.Idxcron().Updatable(). Replaces the
// hardcoded action switch — new algorithms participate in idxcron by
// setting their SyncDescriptor fields and providing an Idxcron hook,
// no edits needed here.
func findReindexAlgo(action string) (indexplugin.AlgoPlugin, bool) {
	for _, p := range indexplugin.All() {
		if p.Catalog().SyncDescriptor().IdxcronAction == action {
			return p, true
		}
	}
	return nil, false
}

/*
+----------------+---------------------+------+------+---------+-------+---------+
| Field          | Type                | Null | Key  | Default | Extra | Comment |
+----------------+---------------------+------+------+---------+-------+---------+
| account_id     | INT UNSIGNED(32)    | NO   | PRI  | NULL    |       |         |
| table_id       | BIGINT UNSIGNED(64) | NO   | PRI  | NULL    |       |         |
| db_name        | VARCHAR(65535)      | NO   | PRI  | NULL    |       |         |
| table_name     | VARCHAR(65535)      | NO   | PRI  | NULL    |       |         |
| index_name     | VARCHAR(65535)      | NO   | PRI  | NULL    |       |         |
| action         | VARCHAR(65535)      | NO   | PRI  | NULL    |       |         |
| metadata       | JSON(0)             | NO   |      | NULL    |       |         |
| status         | JSON(0)             | NO   |      | NULL    |       |         |
| create_at      | TIMESTAMP(0)        | NO   |      | NULL    |       |         |
| last_update_at | TIMESTAMP(0)        | YES  |      | NULL    |       |         |
+----------------+---------------------+------+------+---------+-------+---------+
*/
const (
	Action_Ivfflat_Reindex = "ivfflat_reindex"
	Action_Wildcard        = "*"

	Status_Error   = "error"
	Status_Ok      = "ok"
	Status_Skipped = "skipped"

	OneWeek = 24 * 7 * time.Hour

	Reason_Skipped = "skipped"
)

var (
	runSaveStatusSql     = sqlexec.RunSql
	runGetTasksSql       = sqlexec.RunSql
	runReindexSql        = sqlexec.RunSql
	runTxnWithSqlContext = sqlexec.RunTxnWithSqlContext
	runCmdSql            = sqlexec.RunSql

	getTableDef = getTableDefFunc
	getTasks    = getTasksFunc
)

var running atomic.Bool

type IndexUpdateTaskInfo struct {
	DbName       string
	TableName    string
	IndexName    string
	Action       string
	AccountId    uint32
	TableId      uint64
	Metadata     *sqlexec.Metadata
	Status       []byte
	CreatedAt    types.Timestamp
	LastUpdateAt *types.Timestamp
}

type IndexUpdateStatus struct {
	Status string    `json:"status"`
	Msg    string    `json:"msg,omitempty"`
	Time   time.Time `json:"time,omitempty"`
}

func (t *IndexUpdateTaskInfo) saveStatus(sqlproc *sqlexec.SqlProcess, updated bool, reason string, err error) error {

	statussqlfmt := "UPDATE mo_catalog.mo_index_update SET status = '%s' WHERE table_id = %d AND account_id = %d AND action = '%s' AND index_name = '%s'"
	updatesqlfmt := "UPDATE mo_catalog.mo_index_update SET last_update_at = now(), status = '%s' WHERE table_id = %d AND account_id = %d AND action = '%s' AND index_name = '%s'"

	// skip update status if index is NOT updated
	status := IndexUpdateStatus{Time: time.Now()}
	var sqlfmt string

	if err != nil {
		// save error status column to mo_index_update
		status.Status = Status_Error
		status.Msg = err.Error()
		sqlfmt = statussqlfmt
	} else if !updated {
		status.Status = Status_Skipped
		status.Msg = reason
		sqlfmt = statussqlfmt
	} else {
		status.Status = Status_Ok
		status.Msg = "reindex success"
		sqlfmt = updatesqlfmt
	}

	bytes, err := json.Marshal(&status)
	if err != nil {
		return err
	}

	// update status
	sql := fmt.Sprintf(sqlfmt,
		sqlquote.EscapeString(string(bytes)), t.TableId, t.AccountId, sqlquote.EscapeString(t.Action), sqlquote.EscapeString(t.IndexName))
	res, err2 := runSaveStatusSql(sqlproc, sql)
	if err2 != nil {
		return err2
	}
	res.Close()

	return nil
}

type IndexUpdateTaskExecutor struct {
	ctx         context.Context
	cancelFunc  context.CancelFunc
	cnUUID      string
	txnEngine   engine.Engine
	cnTxnClient client.TxnClient
	mp          *mpool.MPool
}

func IndexUpdateTaskExecutorFactory(
	cnUUID string,
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	mp *mpool.MPool,
) func(ctx context.Context, task task.Task) (err error) {
	return func(ctx context.Context, task task.Task) (err error) {

		if !running.CompareAndSwap(false, true) {
			return nil
		}

		defer func() {
			running.Store(false)
		}()

		ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
		exec, err := NewIndexUpdateTaskExecutor(
			ctx,
			cnUUID,
			txnEngine,
			cnTxnClient,
			mp,
		)
		if err != nil {
			return
		}

		err = exec.run(ctx)
		return
	}
}

func NewIndexUpdateTaskExecutor(
	ctx context.Context,
	cnUUID string,
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	mp *mpool.MPool) (*IndexUpdateTaskExecutor, error) {

	exec := &IndexUpdateTaskExecutor{
		cnUUID:      cnUUID,
		txnEngine:   txnEngine,
		cnTxnClient: cnTxnClient,
		mp:          mp,
	}
	exec.ctx, exec.cancelFunc = context.WithCancel(ctx)
	return exec, nil
}

func getTasksFunc(
	ctx context.Context,
	txnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	cnUUID string) ([]*IndexUpdateTaskInfo, error) {

	tasks := make([]*IndexUpdateTaskInfo, 0, 16)

	err := runTxnWithSqlContext(ctx, txnEngine, cnTxnClient, cnUUID,
		catalog.System_Account, 5*time.Minute, nil, nil,
		func(sqlproc *sqlexec.SqlProcess, data any) error {

			sql := "SELECT db_name, table_name, index_name, action, account_id, table_id, metadata, last_update_at, create_at from mo_catalog.mo_index_update"
			res, err := runGetTasksSql(sqlproc, sql)
			if err != nil {
				return err
			}
			defer res.Close()

			for _, bat := range res.Batches {
				dbvec := bat.Vecs[0]
				tblvec := bat.Vecs[1]
				idxvec := bat.Vecs[2]
				actionvec := bat.Vecs[3]
				accountvec := bat.Vecs[4]
				tblidvec := bat.Vecs[5]
				metavec := bat.Vecs[6]
				lastupdatevec := bat.Vecs[7]
				createdAtVec := bat.Vecs[8]

				for i := 0; i < bat.RowCount(); i++ {
					dbname := dbvec.GetStringAt(i)
					tblname := tblvec.GetStringAt(i)
					idxname := idxvec.GetStringAt(i)
					action := actionvec.GetStringAt(i)
					accountId := vector.GetFixedAtWithTypeCheck[uint32](accountvec, i)
					tableId := vector.GetFixedAtWithTypeCheck[uint64](tblidvec, i)
					createdAt := vector.GetFixedAtWithTypeCheck[types.Timestamp](createdAtVec, i)

					metadata := (*sqlexec.Metadata)(nil)
					lastupdate := (*types.Timestamp)(nil)

					if !metavec.IsNull(uint64(i)) {
						bytes := metavec.CloneBytesAt(i)
						metadata, err = sqlexec.NewMetadata(bytes)
						if err != nil {
							return err
						}
					}

					if !lastupdatevec.IsNull(uint64(i)) {
						ts := vector.GetFixedAtWithTypeCheck[types.Timestamp](lastupdatevec, i)
						lastupdate = &ts
					}

					tasks = append(tasks, &IndexUpdateTaskInfo{DbName: dbname,
						TableName:    tblname,
						IndexName:    idxname,
						Action:       action,
						AccountId:    accountId,
						TableId:      tableId,
						Metadata:     metadata,
						LastUpdateAt: lastupdate,
						CreatedAt:    createdAt})

				}
			}

			return nil
		})

	return tasks, err
}

func getTableDefFunc(sqlproc *sqlexec.SqlProcess, txnEngine engine.Engine, dbname string, tablename string) (tableDef *plan.TableDef, err error) {

	sqlCtx := sqlproc.SqlCtx
	txnOp := sqlCtx.Txn()

	// get indexdef
	db, err := txnEngine.Database(sqlproc.GetContext(), dbname, txnOp)
	if err != nil {
		return
	}

	rel, err := db.Relation(sqlproc.GetContext(), tablename, nil)
	if err != nil {
		return
	}

	tableDef = rel.CopyTableDef(sqlproc.GetContext())
	return
}

// runReindex is the shared per-task body the cron executor invokes for
// any algorithm whose SyncDescriptor declares an IdxcronAction. The
// descriptor's IdxcronAlgoToken decides which keyword the eventual
// ALTER REINDEX SQL uses, and IdxcronListsAware gates the IVF-FLAT
// nlist / training-sample heuristic.
//
// Lifted from the IVF-FLAT-specific runIvfflatReindex; the body is
// algorithm-agnostic apart from the listsAware branches.
func runReindex(ctx context.Context,
	txnEngine engine.Engine,
	txnClient client.TxnClient,
	cnUUID string,
	task *IndexUpdateTaskInfo,
	currentHour int,
	p indexplugin.AlgoPlugin) (updated bool, reason string, err error) {

	d := p.Catalog().SyncDescriptor()

	if len(task.IndexName) == 0 {
		err = moerr.NewInternalErrorNoCtx("table index name is empty string. skip reindex.")
		return
	}
	if d.IdxcronAlgoToken == "" {
		err = moerr.NewInternalErrorNoCtxf("idxcron: empty IdxcronAlgoToken for action %q", task.Action)
		return
	}

	resolveVariableFunc := (func(string, bool, bool) (any, error))(nil)
	if task.Metadata != nil {
		// Use the session-defaulting resolver: the reindex compile/exec resolves
		// session/system vars (e.g. sql_mode, wired into the write-policy check by
		// #25438) that the captured Metadata never holds. Without this, the rebuild
		// INSERT aborts every idxcron reindex with "key sql_mode not found". Algo
		// vars stay strict — an uncaptured one still errors. See metadata.go.
		resolveVariableFunc = task.Metadata.ResolveVariableWithSessionDefaults
	}

	err = runTxnWithSqlContext(ctx, txnEngine, txnClient, cnUUID,
		task.AccountId, 24*time.Hour, resolveVariableFunc, nil,
		func(sqlproc *sqlexec.SqlProcess, data any) (err2 error) {

			tableDef, err2 := getTableDef(sqlproc, txnEngine, task.DbName, task.TableName)
			if err2 != nil {
				return
			}

			if tableDef.TblId != task.TableId {
				return moerr.NewInternalErrorNoCtx("table id mimstach")
			}

			// Read cadence knobs from indexAlgoParams. Re-read every
			// tick so users can ALTER the index to change
			// auto_update/day/hour without re-registering the cron task.
			auto_update := false
			interval := OneWeek
			hour := int64(0)
			for _, idx := range tableDef.Indexes {
				if idx.IndexName != task.IndexName {
					continue
				}
				autoUpdateAst, err2 := json.Get([]byte(idx.IndexAlgoParams), catalog.AutoUpdate)
				if err2 == nil {
					auto_update_str, err2 := autoUpdateAst.StrictString()
					if err2 != nil {
						return err2
					}
					if auto_update_str == "true" {
						auto_update = true
					}
				}

				dayAst, err2 := json.Get([]byte(idx.IndexAlgoParams), catalog.Day)
				if err2 == nil {
					day, err2 := dayAst.Int64()
					if err2 != nil {
						return err2
					}
					if day > 0 {
						interval = time.Duration(day) * 24 * time.Hour
					}
				}

				hourAst, err2 := json.Get([]byte(idx.IndexAlgoParams), catalog.Hour)
				if err2 == nil {
					hour, err2 = hourAst.Int64()
					if err2 != nil {
						return err2
					}
				}

				// SECOND is a sub-day cadence override: when set (> 0), the interval
				// is that many seconds and the hour-of-day gate is bypassed (matched to
				// currentHour) since it is meaningless at second granularity. Lets an
				// index set a short interval in DDL (auto_update=true second=5) without
				// the MO_IDXCRON_INTERVAL_SEC env override.
				secondAst, err2 := json.Get([]byte(idx.IndexAlgoParams), catalog.Second)
				if err2 == nil {
					second, err2 := secondAst.Int64()
					if err2 != nil {
						return err2
					}
					if second > 0 {
						interval = time.Duration(second) * time.Second
						hour = int64(currentHour)
					}
				}

				// Prefer the index's persisted algo_params.session_vars over the
				// idxcron task's Capture blob (mo_index_update.metadata → task.Metadata,
				// wired as the resolver above). session_vars is the mechanism the rest of
				// the system (ISCP async build, clone, ALTER restore) already reads, and
				// idxcron is migrating to it. This is read here, inside getTableDef's
				// account context, so account scoping is correct (a global JOIN in the
				// task-listing query would miss non-system accounts). No per-algo switch:
				// any index that populates session_vars uses it; ivfflat (which does not)
				// transparently keeps its Capture-based resolver, preserving legacy behavior.
				if sv, sverr := catalog.IndexParamsSessionVars(idx.IndexAlgoParams); sverr == nil && len(sv) > 0 {
					if sessionMeta, merr := sqlexec.NewMetadataFromJson(string(sv)); merr == nil {
						sqlproc.SqlCtx.SetResolveVariableFunc(sessionMeta.ResolveVariableWithSessionDefaults)
					} else {
						logutil.Errorf("[idxcron] index=%s: algo_params.session_vars parse failed, falling back to Capture: %v", task.IndexName, merr)
					}
				}
				break
			}

			// dev/test fast mode: a short interval + bypass the hour-of-day gate so a
			// freshly-created index can be observed rebuilding within seconds.
			if idxcronFastIntervalSec > 0 {
				interval = time.Duration(idxcronFastIntervalSec) * time.Second
				hour = int64(currentHour)
			}

			logutil.Infof("[idxcron] eval action=%s db=%s table=%s index=%s: auto_update=%v interval=%v hour=%d currentHour=%d",
				task.Action, task.DbName, task.TableName, task.IndexName, auto_update, interval, hour, currentHour)

			if !auto_update || interval == 0 || currentHour != int(hour) {
				logutil.Infof("[idxcron] skip index=%s: gate (auto_update=%v interval=%v hour=%d vs currentHour=%d)",
					task.IndexName, auto_update, interval, hour, currentHour)
				reason = Reason_Skipped
				return
			}

			// Universal createdAt + interval gate. The per-algo hook
			// owns everything beyond (algorithm-specific cadence,
			// minimum-data checks, metadata mutation).
			now := time.Now()
			createdAt := time.Unix(task.CreatedAt.Unix(), 0)
			if createdAt.Add(interval).After(now) {
				reason = fmt.Sprintf("current time < interval after createdAt (%v < %v)",
					createdAt.Format("2006-01-02 15:04:05"),
					createdAt.Add(interval).Format("2006-01-02 15:04:05"))
				return
			}

			upIn := idxcronplugin.UpdatableInput{
				Sqlproc:      sqlproc,
				TableDef:     tableDef,
				IndexName:    task.IndexName,
				Metadata:     task.Metadata,
				CreatedAt:    task.CreatedAt,
				LastUpdateAt: task.LastUpdateAt,
				Interval:     interval,
			}
			ok, reason2, err2 := p.Idxcron().Updatable(upIn)
			if err2 != nil {
				return
			}
			reason = reason2
			if !ok {
				logutil.Infof("[idxcron] skip index=%s: Updatable=false reason=%q", task.IndexName, reason2)
				return
			}

			// The reindex option is the descriptor's fixed value unless the plugin implements
			// ReindexOptioner and picks one per fire (fulltext: MERGE vs REBUILD by dead fraction).
			reindexOption := d.IdxcronReindexOption
			if optioner, ok := p.Idxcron().(idxcronplugin.ReindexOptioner); ok {
				opt, oerr := optioner.ReindexOption(upIn)
				if oerr != nil {
					err2 = oerr // closure's named return — NOT the outer err (clobbered by runTxn)
					return
				}
				reindexOption = opt
			}

			// run alter table alter reindex in force synchronous mode to make sure to build index in single transaction.
			sql := buildReindexSql(task.DbName, task.TableName, task.IndexName, d.IdxcronAlgoToken, reindexOption)
			logutil.Infof("[idxcron] reindex FIRING index=%s: %s", task.IndexName, sql)
			res, err2 := runReindexSql(sqlproc, sql)
			if err2 != nil {
				logutil.Errorf("[idxcron] reindex FAILED index=%s: %v", task.IndexName, err2)
				return
			}
			res.Close()
			logutil.Infof("[idxcron] reindex DONE index=%s", task.IndexName)

			// mark reindex is performed
			updated = true
			return
		})

	return
}

func (e *IndexUpdateTaskExecutor) run(ctx context.Context) (err error) {

	currentHour := time.Now().Hour()
	// tick-level trace: one line per cron fire, echoing the schedule + fast-mode overrides
	// so a short-interval test deploy can confirm the executor is actually ticking (and how
	// often) before the per-index eval/skip/FIRING lines below.
	logutil.Infof("[idxcron] tick START currentHour=%d cronExpr=%q fastIntervalSec=%d",
		currentHour, IndexUpdateTaskCronExpr, idxcronFastIntervalSec)

	var fired, skipped int
	defer func() {
		logutil.Infof("[idxcron] tick END fired=%d skipped=%d err=%v", fired, skipped, err)
	}()

	tasks, err := getTasks(ctx, e.txnEngine, e.cnTxnClient, e.cnUUID)
	if err != nil {
		return err
	}
	logutil.Infof("[idxcron] tick: %d index-update task(s) to evaluate", len(tasks))

	var statusErrors []error
	// do the maintenance such as ivfflat re-index, fulltext batch_delete
	for _, t := range tasks {
		var (
			err2    error
			updated bool
			reason  string
		)

		select {
		case <-ctx.Done():
			return moerr.NewInternalError(ctx, "context cancelled")
		default:
		}

		p, ok := findReindexAlgo(t.Action)
		if !ok {
			err2 = moerr.NewInternalErrorNoCtxf("idxcron: no plugin registered for action %q (task=%v)", t.Action, t)
		} else {
			updated, reason, err2 = runReindex(ctx, e.txnEngine, e.cnTxnClient, e.cnUUID, t, currentHour, p)
		}

		if updated {
			fired++
		}
		if !updated && reason == Reason_Skipped {
			// skip save Status when update was skipped
			skipped++
			continue
		}

		saveErr := runTxnWithSqlContext(ctx, e.txnEngine, e.cnTxnClient, e.cnUUID,
			catalog.System_Account, 5*time.Minute, nil, nil,
			func(sqlproc *sqlexec.SqlProcess, data any) error {

				return t.saveStatus(sqlproc, updated, reason, err2)
			})
		if saveErr != nil {
			// A failed status write must not suppress independent sibling tasks.
			statusErrors = append(statusErrors, errors.Join(saveErr,
				moerr.NewInternalErrorf(ctx, "failed to save status for table %d index %q", t.TableId, t.IndexName)))
		}
	}

	return errors.Join(statusErrors...)
}

// IndexUpdateTaskCronExpr — how often the executor ticks. Default hourly; a dev/test
// deploy can lower it via env MO_IDXCRON_CRON (e.g. "*/20 * * * * *" every 20s) to
// observe scheduled rebuilds without waiting for the top of the hour. Read once at
// init; the cron task is registered from this value at bootstrap (predefine.go).
var IndexUpdateTaskCronExpr = func() string {
	// MO_IDXCRON_TICK_SEC is an ergonomic seconds-interval knob for the bootstrap
	// tick, translated to a cron descriptor (the parser enables cron.Descriptor).
	// e.g. MO_IDXCRON_TICK_SEC=10 -> "@every 10s". Takes precedence over
	// MO_IDXCRON_CRON so a deploy can change how often the executor checks index
	// tasks without hand-writing a cron expression. Like MO_IDXCRON_CRON it is read
	// once and baked into the cron task at first bootstrap (predefine.go), so it
	// only takes effect on a fresh cluster — an existing cluster keeps its
	// registered expr. The default stays conservative (hourly): every tick lists
	// the registered index tasks (a small SQL), so a very short interval adds
	// background load and should be an explicit opt-in.
	if v := os.Getenv("MO_IDXCRON_TICK_SEC"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return fmt.Sprintf("@every %ds", n)
		}
	}
	if v := os.Getenv("MO_IDXCRON_CRON"); v != "" {
		return v
	}
	return "0 0 * * * *" // run once an hour, beginning of hour
}()

// buildReindexSql assembles the cron-triggered reindex statement. algoToken is the
// per-plugin keyword (SyncDescriptor.IdxcronAlgoToken, e.g. "IVFFLAT"/"FULLTEXT");
// reindexOption is an optional extra keyword inserted before FORCE_SYNC
// (SyncDescriptor.IdxcronReindexOption, e.g. "MERGE" so fulltext retrieval runs
// incremental fold+tiered compaction), omitted when empty. FORCE_SYNC always runs the
// rebuild synchronously inside the txn.
func buildReindexSql(dbName, tableName, indexName, algoToken, reindexOption string) string {
	reindexOpt := ""
	if reindexOption != "" {
		reindexOpt = " " + reindexOption
	}
	// Identifiers go through sqlquote: a db/table/index name may legally contain a backtick,
	// and raw interpolation would emit SQL the cron can never execute (it retries the same
	// broken statement every cadence).
	return fmt.Sprintf("ALTER TABLE %s ALTER REINDEX %s %s%s FORCE_SYNC",
		sqlquote.QualifiedIdent(dbName, tableName), sqlquote.Ident(indexName),
		algoToken, reindexOpt)
}

// idxcronFastIntervalSec — dev/test override (env MO_IDXCRON_INTERVAL_SEC, in seconds).
// When > 0, runReindex uses it as the cadence interval AND bypasses the hour-of-day
// gate, so a freshly-created index can be observed rebuilding within seconds instead of
// waiting a day (the DAY param's minimum) at a specific HOUR. Unset (0) in production.
var idxcronFastIntervalSec = func() int64 {
	if v := os.Getenv("MO_IDXCRON_INTERVAL_SEC"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return 0
}()

const ParamSeparator = " "

func IndexUpdateTaskMetadata(id task.TaskCode, args ...string) task.TaskMetadata {
	return task.TaskMetadata{
		ID:       "IndexUpdateTask",
		Executor: id,
		Context:  []byte(strings.Join(args, ParamSeparator)),
		Options:  task.TaskOptions{Concurrency: 1},
	}
}
