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

package disttae

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/bytejson"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/predefine"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function/ctl"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	ie "github.com/matrixorigin/matrixone/pkg/util/internalExecutor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

// considerations:
// 1. task restart from very old lastUpdateTS causing huge number of subscribe/update stats.
//		a. getChangeTableList request carries a Limit parameter. this requires strongly the changed table list
//     		collecting according their ts.
// 2. get changed table list: [from, now], but the [from, truncate] deleted from memory.
// 		a. collect from checkpoints
// 3. user can stop this task or force update some tables' stats.
//

// session variable: (only valid with a session)
//    // force update from last updated time
// 1. set mo_table_stats.force_update = yes
// 2. set mo_table_stats.use_old_impl = yes
//    // force update as a new table
// 3. set mo_table_stats.reset_update_time = yes
//
//
// mo ctl
// 	mo_ctl("cn", "MoTableStats", "use_old_impl:false|true");
//	mo_ctl("cn", "MoTableStats", "force_update:false|true");
//	mo_ctl("cn", "MoTableStats", "move_on:false|true");
//	mo_ctl("cn", "MoTableStats", "restore_default_setting:true|false");
//  mo_ctl("cn", "MoTableStats", "echo_current_setting:true|false");
//	mo_ctl("cn", "MoTableStats", "recomputing:account_id, account_id...")
//
// bootstrap config

type MoTableStatsConfig struct {
	UpdateDuration     time.Duration `toml:"update-duration"`
	ForceUpdate        bool          `toml:"force-update"`
	GetTableListLimit  int           `toml:"get-table-list-limit"`
	StatsUsingOldImpl  bool          `toml:"stats-using-old-impl"`
	DisableStatsTask   bool          `toml:"disable-stats-task"`
	CorrectionDuration time.Duration `toml:"correction-duration"`
}

const (
	bulkInsertOrUpdateStatsListSQL = `
				insert into
				    %s.%s (account_id, database_id, table_id, database_name, table_name, table_stats, update_time, takes)
					values %s
				on duplicate key update
					table_stats = values(table_stats), update_time = values(update_time), takes = values(takes);`

	bulkInsertOrUpdateOnlyTSSQL = `
				insert into
				    %s.%s (account_id, database_id, table_id, database_name, table_name, table_stats, update_time, takes)
					values %s
				on duplicate key update
					update_time = values(update_time);`

	getTableStatsSQL = `
				select
    				table_id, update_time, COALESCE(table_stats, CAST('{}' AS JSON)) from  %s.%s
              	where
                	account_id in (%v) and
                	database_id in (%v) and
                  	table_id in (%v)
			  	order by table_id asc;`

	// Keep the live catalog as the driving relation: statistics for dropped
	// tables are removed asynchronously. Truncate each table's size before
	// summing, as SHOW ACCOUNTS did in Go. Integer SUM is exact; the modulo
	// preserves uint64 addition even when an account's total overflows.
	getAccountTableSizesSQL = `
				select
					m.account_id,
					cast(sum(cast(floor(coalesce(json_extract_float64(s.table_stats, '$.table_size'), 0))
						as unsigned)) %% 18446744073709551616 as unsigned),
					count(*)
				from %s.%s as m
				left join %s.%s as s
					on m.account_id = s.account_id
					and m.reldatabase_id = s.database_id
					and m.rel_id = s.table_id
				where m.account_id in (%s) and m.relkind <> 'temporary_table'
				group by m.account_id;`

	getDeleteFromStatsSQL = `
				delete from
				    %s.%s
				where
					%s;`

	getUpdateTSSQL = `
				select
					table_id, update_time
				from
					%s.%s
				where
					account_id in (%v) and
				    database_id in (%v) and
				    table_id in (%v)
				group by
				    account_id, database_id, table_id, update_time;`

	findNewTableSQL = `
				select
					A.account_id, A.reldatabase, A.reldatabase_id, A.relname, A.rel_id, A.relkind
				from
				    %s.%s as A
				left join
					%s.%s as B
				on
					A.account_id = B.account_id and A.reldatabase_id = B.database_id and A.rel_id = B.table_id
				where
				    B.table_id is NULL and A.rel_id > %d
				order by
				    A.rel_id
				limit
				    %d;`

	findDeletedAccountSQL = `
				select
					distinct(A.account_id)
				from
				    %s.%s as A
				left join
					%s.%s as B
				on
					A.account_id = B.account_id
				where
				    B.account_id is NULL;`

	findDeletedDatabaseSQL = `
				select
					A.account_id, A.database_id
				from
				    %s.%s as A
				left join
					%s.%s as B
				on
					A.account_id = B.account_id and A.database_name = B.datname and A.database_id = B.dat_id
				where
				    B.datname is NULL and A.database_id not in (%v)
				group by
					A.account_id, A.database_id;
				`

	findDeletedTableSQL = `
				select
					A.account_id, A.database_id, A.table_id
				from
				    %s.%s as A
				left join
					%s.%s as B
				on
					A.account_id = B.account_id and
				    A.database_name = B.reldatabase and
				    A.table_name = B.relname and
				    A.database_id = B.reldatabase_id and
				    A.table_id = B.rel_id
				where
				    B.relname is NULL and A.database_id != %d
				group by
					A.account_id, A.database_id, A.table_id;
				`

	getNullStatsSQL = `
				select
					account_id, database_id, table_id
				from
				    %s.%s
				where
				    table_stats = "{}"
				limit
					%d;`

	getNextCheckBatchSQL = `
				select
					account_id, database_id, table_id
				from
				    %s.%s
				where
				    table_id > %d and database_id != %d
				group by
				    account_id, database_id, table_id
				order by
				    table_id asc
				limit
					%d;`

	accumulateIdsByAccSQL = `
 				select
					account_id, reldatabase_id, rel_id
				from
				    %s.%s
				where
				    account_id in (%s);`

	accumulateIdsByDatabaseSQL = `
				select
					account_id, reldatabase_id, rel_id
				from
					%s.%s
				where
				    reldatabase_id in (%v)
				group by
				    account_id, reldatabase_id, rel_id;`

	accumulateIdsByTableSQL = `
				select
					account_id, reldatabase_id, rel_id
				from
					%s.%s
				where
				    rel_id in (%v)
				group by
				    account_id, reldatabase_id, rel_id;`

	getSingleTableStatsForUpdateSQL = `
				select
					table_stats
				from
					%s.%s
				where
				    account_id = %d and database_id = %d and table_id = %d
				for update;`

	findAccountByTable = `
				select
					account_id, rel_id
				from
				    %s.%s
				where
				    rel_id in (%v);`
)

const (
	defaultAlphaCycleDur     = time.Minute
	defaultGamaCycleDur      = time.Minute
	defaultGetTableListLimit = options.DefaultBlockMaxRows

	logHeader = "mo.table.stats.task"
)

const (
	TableStatsTableSize = iota
	TableStatsTableRows

	TableStatsTObjectCnt
	TableStatsDObjectCnt

	TableStatsTBlockCnt
	TableStatsDBlockCnt

	TableStatsCnt
)

const (
	betaTaskName = "beta"
	gamaTaskName = "gama"

	specialStart          = "start"
	specialMinimalChecked = "minimal checked"

	specialAccountId  = 0
	specialDatabaseId = 0
	specialTableId    = 1
)

func asDisttaeEngine(eng engine.Engine) (*Engine, bool) {
	if e, ok := eng.(*Engine); ok && e != nil {
		return e, true
	}
	if wrapped, ok := eng.(*engine.EntireEngine); ok && wrapped != nil {
		e, ok := wrapped.Engine.(*Engine)
		return e, ok && e != nil
	}
	return nil, false
}

func moTableSizeFunc() *function.GetMoTableSizeRowsFuncType {
	fn := function.GetMoTableSizeRowsFuncType(func(
		ctx context.Context,
		eng engine.Engine,
		resolve function.MoTableStatsResolver,
		forceUpdate bool,
		resetUpdateTime bool,
	) ([]uint64, error, bool) {
		e, ok := asDisttaeEngine(eng)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("MoTableSizeRows: engine is not a disttae engine"), false
		}
		if e.dynamicCtx.closed.Load() {
			return nil, moerr.NewInvalidStateNoCtx("MoTableSizeRows: engine is closed"), false
		}
		return e.dynamicCtx.MTSTableSize(
			ctx, resolve, forceUpdate, resetUpdateTime)
	})
	return &fn
}

func moTableRowsFunc() *function.GetMoTableSizeRowsFuncType {
	fn := function.GetMoTableSizeRowsFuncType(func(
		ctx context.Context,
		eng engine.Engine,
		resolve function.MoTableStatsResolver,
		forceUpdate bool,
		resetUpdateTime bool,
	) ([]uint64, error, bool) {
		e, ok := asDisttaeEngine(eng)
		if !ok {
			return nil, moerr.NewInternalErrorNoCtx("MoTableSizeRows: engine is not a disttae engine"), false
		}
		if e.dynamicCtx.closed.Load() {
			return nil, moerr.NewInvalidStateNoCtx("MoTableSizeRows: engine is closed"), false
		}
		return e.dynamicCtx.MTSTableRows(
			ctx, resolve, forceUpdate, resetUpdateTime)
	})
	return &fn
}

var TableStatsName = [TableStatsCnt]string{
	"table_size",
	"table_rows",
	"tobject_cnt",
	"dobject_cnt",
	"tblock_cnt",
	"dblock_cnt",
}

var defaultStatsVals = []any{
	// table size
	float64(0),
	// table rows
	float64(0),
	// tombstone object cnt
	int(0),
	// data object cnt
	int(0),
	// tombstone blk cnt
	int(0),
	// data blk cnt
	int(0),
}

func initMoTableStatsConfig(
	ctx context.Context,
	eng *Engine,
) (err error) {

	eng.dynamicCtx.once.Do(func() {

		defer func() {
			eng.dynamicCtx.defaultConf = eng.dynamicCtx.conf
			if err != nil {
				logutil.Error(
					logHeader,
					zap.String("action", "init.config"),
					zap.Error(err))
			}
		}()

		eng.dynamicCtx.de = eng
		if ctx == nil {
			ctx = context.Background()
		}
		eng.dynamicCtx.ctx, eng.dynamicCtx.cancel = context.WithCancel(ctx)
		ownerCtx := eng.dynamicCtx.ctx

		if eng.dynamicCtx.alphaTaskPool, err = ants.NewPool(
			runtime.NumCPU(),
			ants.WithNonblocking(false)); err != nil {
			return
		}

		eng.dynamicCtx.conf = eng.config.statsConf

		eng.dynamicCtx.conf.StatsUsingOldImpl = eng.dynamicCtx.conf.StatsUsingOldImpl || eng.dynamicCtx.conf.DisableStatsTask

		eng.dynamicCtx.executorPool = sync.Pool{
			New: func() interface{} {
				// only test will into this logic
				if eng.config.ieFactory == nil {
					return nil
				}
				return eng.config.ieFactory()
			},
		}

		eng.dynamicCtx.sqlOpts = ie.NewOptsBuilder().Database(catalog.MO_CATALOG).Internal(true).
			MaxDop(ie.BackgroundMaxDop).Finish()

		if eng.dynamicCtx.conf.GetTableListLimit <= 0 {
			eng.dynamicCtx.conf.GetTableListLimit = defaultGetTableListLimit
		}

		if eng.dynamicCtx.conf.UpdateDuration <= 0 {
			eng.dynamicCtx.conf.UpdateDuration = defaultAlphaCycleDur
		}

		if eng.dynamicCtx.conf.CorrectionDuration <= 0 {
			eng.dynamicCtx.conf.CorrectionDuration = defaultGamaCycleDur
		}

		eng.dynamicCtx.tblQueue = make(chan tablePair, options.DefaultBlockMaxRows*2)

		eng.dynamicCtx.cleanDeletesQueue = make(chan struct{})
		eng.dynamicCtx.updateForgottenQueue = make(chan struct{})
		eng.dynamicCtx.insertNewTableQueue = make(chan struct{})

		// The callbacks are process-global, but the engine is supplied by each
		// caller. Keep them stateless so constructing another CN does not
		// redirect existing callers to the most recently constructed engine.
		function.GetMoTableSizeFunc.Store(moTableSizeFunc())
		function.GetMoTableRowsFunc.Store(moTableRowsFunc())

		eng.dynamicCtx.tableStock.tbls = make([]changedTable, 0, 1)

		{
			eng.dynamicCtx.beta.executor = eng.dynamicCtx.betaTask
			eng.dynamicCtx.gama.executor = eng.dynamicCtx.gamaTask

			if eng.dynamicCtx.beta.taskPool, err = ants.NewPool(
				runtime.NumCPU(),
				ants.WithNonblocking(false),
				ants.WithPanicHandler(func(e interface{}) {
					logutil.Error(
						logHeader,
						zap.String("action", "beta.panic.handler"),
						zap.Any("error", e))
				})); err != nil {
				return
			}

			if eng.dynamicCtx.gama.taskPool, err = ants.NewPool(
				runtime.NumCPU(),
				ants.WithNonblocking(false),
				ants.WithPanicHandler(func(e interface{}) {
					logutil.Error(
						logHeader,
						zap.String("action", "gama.panic.handler"),
						zap.Any("error", e))
				})); err != nil {
				return
			}
		}

		launch := func(hint string, task *taskState) {
			if task.running {
				return
			}

			task.launchTimes++
			task.running = true

			logutil.Info(
				logHeader,
				zap.String("action", fmt.Sprintf("launch.%s", hint)),
				zap.Int("times", task.launchTimes),
			)

			eng.dynamicCtx.roots.Add(1)
			go func() {
				defer eng.dynamicCtx.roots.Done()
				defer func() {
					eng.dynamicCtx.Lock()
					task.running = false
					eng.dynamicCtx.Unlock()
				}()

				// there should not have a deadline
				taskCtx := turn2SysCtx(ownerCtx)
				task.executor(taskCtx, eng.service, eng)
			}()
		}

		// beta task expect to be running on every cn.
		// gama task expect to be running only on one cn.
		eng.dynamicCtx.launchTask = func(name string) {
			eng.dynamicCtx.Lock()
			defer eng.dynamicCtx.Unlock()
			if eng.dynamicCtx.closed.Load() {
				return
			}

			switch name {
			case gamaTaskName:
				eng.dynamicCtx.isMainRunner = true
				launch("gama task", &eng.dynamicCtx.gama)
			case betaTaskName:
				launch("beta task", &eng.dynamicCtx.beta)
			}
		}

		eng.dynamicCtx.roots.Add(1)
		go func() {
			defer eng.dynamicCtx.roots.Done()
			var (
				start           = time.Now()
				moServerStarted time.Time
			)

			defer func() {
				logutil.Info(
					logHeader,
					zap.String("action", "wait.mo.service.started"),
					zap.Duration("takes", moServerStarted.Sub(start)),
				)
			}()

			newCtx := turn2SysCtx(ownerCtx)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()

			for {
				select {
				case <-newCtx.Done():
					return
				case <-ticker.C:
					if eng.config.moServerStateChecker == nil || !eng.config.moServerStateChecker() {
						continue
					}

					if moServerStarted.IsZero() {
						moServerStarted = time.Now()
					}

					if eng.dynamicCtx.initCronTask(newCtx) {
						eng.dynamicCtx.moStatsCronTaskInit.Store(true)
						return
					}

					ticker.Reset(time.Second)
				}
			}
		}()
	})

	return err
}

func (d *dynamicCtx) isBetaRun() bool {
	d.Lock()
	defer d.Unlock()

	return d.beta.running
}

func (d *dynamicCtx) initCronTask(
	ctx context.Context,
) bool {
	// insert mo table stats task meta into sys_cron_task table.
	var (
		err error
		val any
		sql string
	)

	insertTask := func() {
		sql, err = predefine.GenInitCronTaskSQL(int32(task.TaskCode_MOTableStats))
		if err != nil {
			logutil.Error(
				logHeader,
				zap.String("action", "init.cron.task"),
				zap.Error(err),
			)
		}

		d.executeSQL(ctx, sql, "init cron task")
	}

	checkTask := func() bool {
		sqlRet := d.executeSQL(ctx,
			fmt.Sprintf(`select count(*) from %s.%s where task_metadata_id = '%s';`,
				catalog.MOTaskDB, "sys_cron_task", "mo_table_stats"), "check cron task")

		if sqlRet.Error() != nil || sqlRet.RowCount() != 1 {
			return false
		}

		val, err = sqlRet.Value(ctx, 0, 0)
		if err != nil {
			return false
		}

		return val.(int64) == 1
	}

	if checkTask() {
		logutil.Info(
			logHeader,
			zap.String("action", "init.cron.task.succeed"),
		)
		return true
	}

	insertTask()

	return false
}

type taskState struct {
	taskPool    *ants.Pool
	running     bool
	executor    func(context.Context, string, engine.Engine)
	launchTimes int

	// for test
	forbidden bool
}

func (ts taskState) String() string {
	return fmt.Sprintf("running(%v)-launchTimes(%v)-forbidden(%v)",
		ts.running,
		ts.launchTimes,
		ts.forbidden)
}

type dynamicCtx struct {
	sync.RWMutex

	once      sync.Once
	closeOnce sync.Once
	closeErr  error
	closed    atomic.Bool
	ctx       context.Context
	cancel    context.CancelFunc
	roots     sync.WaitGroup

	defaultConf MoTableStatsConfig
	conf        MoTableStatsConfig

	tblQueue chan tablePair

	cleanDeletesQueue    chan struct{}
	updateForgottenQueue chan struct{}
	insertNewTableQueue  chan struct{}

	de *Engine

	tableStock struct {
		// Only the IDs: after a large load these are millions of tables.
		// runStatsCollectionRound reads the definitions of a part at a time.
		tbls []changedTable

		specialFrom types.TS
		specialTo   types.TS
	}

	isMainRunner bool

	beta, gama taskState
	launchTask func(name string)

	alphaTaskPool *ants.Pool

	executorPool sync.Pool

	sqlOpts ie.SessionOverrideOptions

	moStatsCronTaskInit atomic.Bool
}

func (d *dynamicCtx) LogDynamicCtx() string {
	d.Lock()
	defer d.Unlock()

	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("cur-conf:[alpha-dur: %v; gama-dur: %v; limit: %v; force-update: %v; use-old-impl: %v; disable-task: %v]\n",
		d.conf.UpdateDuration,
		d.conf.CorrectionDuration,
		d.conf.GetTableListLimit,
		d.conf.ForceUpdate,
		d.conf.StatsUsingOldImpl,
		d.conf.DisableStatsTask))

	buf.WriteString(fmt.Sprintf("default-conf:[alpha-dur: %v; gama-dur: %v; limit: %v; force-update: %v; use-old-impl: %v; disable-task: %v]\n",
		d.defaultConf.UpdateDuration,
		d.defaultConf.CorrectionDuration,
		d.defaultConf.GetTableListLimit,
		d.defaultConf.ForceUpdate,
		d.defaultConf.StatsUsingOldImpl,
		d.defaultConf.DisableStatsTask))

	buf.WriteString(fmt.Sprintf("beta: [running: %v; launched-time: %v]\n",
		d.beta.running,
		d.beta.launchTimes))

	buf.WriteString(fmt.Sprintf("gama: [running: %v; launched-time: %v]\n",
		d.gama.running,
		d.gama.launchTimes))

	return buf.String()
}

func (d *dynamicCtx) Close() error {
	d.closeOnce.Do(func() {
		d.Lock()
		d.closed.Store(true)
		cancel := d.cancel
		d.Unlock()
		if cancel != nil {
			cancel()
		}
		d.roots.Wait()
		// The roots no longer submit, but accepted jobs can still own internal
		// SQL/logtail resources. A timed-out pool release is not a drain. Leave
		// the outer CN close deadline to report a blocked owner; do not revoke
		// its dependencies or silently ignore a failed pool join.
		for _, pool := range []*ants.Pool{d.alphaTaskPool, d.beta.taskPool, d.gama.taskPool} {
			if pool != nil {
				d.closeErr = errors.Join(d.closeErr, pool.ReleaseContext(context.Background()))
			}
		}
	})
	return d.closeErr
}

////////////////// MoTableStats Interface //////////////////

func (d *dynamicCtx) HandleMoTableStatsCtl(cmd string) string {
	cmds := strings.Split(cmd, ":")

	if len(cmds) != 2 {
		return "invalid command"
	}

	typ, val := cmds[0], cmds[1]

	typ = strings.TrimSpace(typ)
	val = strings.TrimSpace(val)

	if typ != "recomputing" {
		if val != "false" && val != "true" {
			return "failed, cmd invalid"
		}
	}

	switch typ {
	case "use_old_impl":
		return d.setUseOldImpl(val == "true")

	case "force_update":
		return d.setForceUpdate(val == "true")

	case "move_on":
		return d.setMoveOnTask(val == "true")

	case "restore_default_setting":
		return d.restoreDefaultSetting(val == "true")

	case "echo_current_setting":
		return d.echoCurrentSetting(val == "true")

	case "recomputing":
		return d.recomputing(val)

	default:
		return "failed, cmd invalid"
	}
}

// acc.x,y,z
// db.a,b,c
// tbl.r,s,t
// gama.forgotten|clean|new
func (d *dynamicCtx) recomputing(para string) string {
	{
		d.Lock()
		if !d.isMainRunner {
			d.Unlock()
			return "not main runner"
		}
		d.Unlock()
	}

	var (
		err error
		ok  bool
		id  uint64
	)

	idsByCmd := func(str string) []uint64 {
		idStrs := strings.Split(str, ",")

		ids := make([]uint64, 0, len(idStrs))

		for i := range idStrs {
			id, err = strconv.ParseUint(idStrs[i], 10, 64)
			if err == nil {
				ids = append(ids, id)
			}
		}

		return ids
	}

	recomputingAccount := func(str string) string {
		ids := idsByCmd(str)
		_, _, ok, err = d.QueryTableStatsByAccounts(
			context.Background(), nil, ids, false, true)

		if ok {
			return "success"
		} else {
			return fmt.Sprintf("failed, err: %v", err)
		}
	}

	recomputingDatabase := func(str string) string {
		ids := idsByCmd(str)
		_, _, ok, err = d.QueryTableStatsByDatabase(
			context.Background(), nil, ids, false, true)
		if ok {
			return "success"
		} else {
			return fmt.Sprintf("failed, err: %v", err)
		}
	}

	recomputingTable := func(str string) string {
		ids := idsByCmd(str)
		_, _, ok, err = d.QueryTableStatsByTable(
			context.Background(), nil, ids, false, true)
		if ok {
			return "success"
		} else {
			return fmt.Sprintf("failed, err: %v", err)
		}
	}

	strs := strings.Split(para, ".")
	if len(strs) != 2 {
		return "invalid command"
	}

	switch strs[0] {
	case "acc":
		return recomputingAccount(strs[1])
	case "db":
		return recomputingDatabase(strs[1])
	case "tbl":
		return recomputingTable(strs[1])
	case "gama":
		switch strs[1] {
		case "forgotten":
			d.NotifyUpdateForgotten()
		case "clean":
			d.NotifyCleanDeletes()
		case "new":
			d.NotifyInsertNewTable()
		default:
			return "invalid command"
		}
		return "success"
	default:
		return "invalid command"
	}
}

func (d *dynamicCtx) checkMoveOnTask() bool {
	d.Lock()
	defer d.Unlock()

	disable := d.conf.DisableStatsTask

	logutil.Info(
		logHeader,
		zap.String("action", "check.move.on"),
		zap.Bool("state", disable),
	)

	return disable
}

func (d *dynamicCtx) echoCurrentSetting(ok bool) string {
	if !ok {
		return "noop"
	}

	d.Lock()
	defer d.Unlock()

	return fmt.Sprintf("move_on(%v), use_old_impl(%v), force_update(%v)",
		!d.conf.DisableStatsTask,
		d.conf.StatsUsingOldImpl,
		d.conf.ForceUpdate)
}

func (d *dynamicCtx) restoreDefaultSetting(ok bool) string {
	if !ok {
		return "noop"
	}

	d.Lock()
	defer d.Unlock()

	d.conf = d.defaultConf

	return fmt.Sprintf("move_on(%v), use_old_impl(%v), force_update(%v)",
		!d.conf.DisableStatsTask,
		d.conf.StatsUsingOldImpl,
		d.conf.ForceUpdate)
}

func (d *dynamicCtx) setMoveOnTask(newVal bool) string {
	d.Lock()
	defer d.Unlock()

	oldState := !d.conf.DisableStatsTask
	d.conf.DisableStatsTask = !newVal

	ret := fmt.Sprintf("move on: %v to %v", oldState, newVal)
	logutil.Info(
		logHeader,
		zap.String("action", "set.move.on"),
		zap.String("state", ret),
	)

	return ret
}

func (d *dynamicCtx) setUseOldImpl(newVal bool) string {
	d.Lock()
	defer d.Unlock()

	oldState := d.conf.StatsUsingOldImpl
	d.conf.StatsUsingOldImpl = newVal

	ret := fmt.Sprintf("use old impl: %v to %v", oldState, newVal)
	logutil.Info(
		logHeader,
		zap.String("action", "set.use.old.impl"),
		zap.String("state", ret),
	)

	return ret
}

func (d *dynamicCtx) setForceUpdate(newVal bool) string {
	d.Lock()
	defer d.Unlock()

	oldState := d.conf.ForceUpdate
	d.conf.ForceUpdate = newVal

	ret := fmt.Sprintf("force update: %v to %v", oldState, newVal)
	logutil.Info(
		logHeader,
		zap.String("action", "set.force.update"),
		zap.String("state", ret),
	)

	return ret
}

type builder struct {
	buf []byte
}

func (b *builder) writeString(s string) {
	b.buf = append(b.buf, s...)
}

func (b *builder) string() string {
	return unsafe.String(unsafe.SliceData(b.buf), len(b.buf))
}

func (b *builder) reset() {
	b.buf = b.buf[:0]
}

var builderPool = sync.Pool{
	New: func() any {
		return &builder{
			buf: make([]byte, 0, 8192),
		}
	},
}

func intsJoin(items []uint64, delimiter string) (string, func()) {
	bb := builderPool.Get().(*builder)
	for i, item := range items {
		bb.writeString(strconv.FormatUint(item, 10))
		if i < len(items)-1 {
			bb.writeString(delimiter)
		}
	}

	return bb.string(), func() {
		bb.reset()
		builderPool.Put(bb)
	}
}

func constructInStmt(
	tblIds []uint64,
	by string,
) (string, func()) {

	bb := builderPool.Get().(*builder)
	bb.writeString(fmt.Sprintf("%s in (", by))
	for i, id := range tblIds {
		bb.writeString(strconv.FormatUint(id, 10))
		if i < len(tblIds)-1 {
			bb.writeString(",")
		}
	}

	bb.writeString(")")

	return bb.string(), func() {
		bb.reset()
		builderPool.Put(bb)
	}
}

func (d *dynamicCtx) executeSQL(ctx context.Context, sql string, hint string) ie.InternalExecResult {
	exec := d.executorPool.Get()
	if exec == nil {
		return nil
	}

	defer d.executorPool.Put(exec)

	ctx = turn2SysCtx(ctx)

	var (
		newCtx = ctx
		cancel context.CancelFunc
	)

	if _, exist := ctx.Deadline(); !exist {
		newCtx, cancel = context.WithTimeout(ctx, time.Minute*2)
		defer cancel()
	}

	ret := exec.(ie.InternalExecutor).Query(newCtx, sql, d.sqlOpts)
	if ret.Error() != nil {
		logutil.Info(logHeader,
			zap.String("action", hint),
			zap.Error(ret.Error()),
			zap.String("sql", sql))
	}

	return ret
}

func (d *dynamicCtx) forceUpdateQuery(
	ctx context.Context,
	wantedStatsIdxes []int,
	accs, dbs, tbls []uint64,
	resetUpdateTime bool,
	caller string,
) (statsVals [][]any, err error) {

	if len(tbls) == 0 {
		return
	}

	var (
		to      types.TS
		val     any
		stdTime time.Time
		pairs   = make([]tablePair, 0, len(tbls))
		oldTS   = make([]timestamp.Timestamp, len(tbls))
	)

	if !resetUpdateTime {

		accStr, release1 := intsJoin(accs, ",")
		dbStr, release2 := intsJoin(dbs, ",")
		tblStr, release3 := intsJoin(tbls, ",")

		defer func() {
			release1()
			release2()
			release3()
		}()

		sql := fmt.Sprintf(getUpdateTSSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, accStr, dbStr, tblStr)

		sqlRet := d.executeSQL(ctx, sql, "force update query")
		if sqlRet.Error() != nil {
			return nil, sqlRet.Error()
		}

		index := make(map[uint64]int, len(tbls))
		for i, id := range tbls {
			index[id] = i
		}
		for i := range sqlRet.RowCount() {
			if val, err = sqlRet.Value(ctx, i, 0); err != nil {
				return
			}

			tblId := val.(int64)

			if val, err = sqlRet.Value(ctx, i, 1); err != nil {
				return nil, err
			}

			if stdTime, err = time.Parse("2006-01-02 15:04:05.000000", val.(string)); err != nil {
				return
			}

			oldTS[index[uint64(tblId)]] = timestamp.Timestamp{PhysicalTime: stdTime.UnixNano()}
		}

		minTS := types.TS{}
		if err = getChangedTableList(
			ctx, d.de.service, d.de,
			accs, dbs, tbls,
			oldTS, &pairs, &to, &minTS, cmd_util.CheckChanged, nil); err != nil {
			return
		}

	} else {
		to = types.TimestampToTS(d.de.LatestLogtailAppliedTime())

		if pairs, err = buildTablePairs(ctx, d.de, accs, dbs, tbls, to, false); err != nil {
			return nil, err
		}
	}

	if err = d.callAlphaWithRetry(
		ctx, d.de.service, pairs, caller, 1); err != nil {
		return nil, err
	}

	if statsVals, err = d.normalQuery(
		ctx, wantedStatsIdxes,
		accs, dbs, tbls); err != nil {
		return nil, err
	}

	return
}

func (d *dynamicCtx) normalQuery(
	ctx context.Context,
	wantedStatsIdxes []int,
	accs, dbs, tbls []uint64,
) (statsVals [][]any, err error) {

	if len(tbls) == 0 {
		return
	}

	accStr, release1 := intsJoin(accs, ",")
	dbStr, release2 := intsJoin(dbs, ",")
	tblStr, release3 := intsJoin(tbls, ",")

	defer func() {
		release1()
		release2()
		release3()
	}()

	sql := fmt.Sprintf(getTableStatsSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, accStr, dbStr, tblStr)

	sqlRet := d.executeSQL(ctx, sql, "normal query")
	if sqlRet.Error() != nil {
		return nil, sqlRet.Error()
	}

	var (
		val any

		idxes   = make([]int, 0, sqlRet.RowCount())
		gotTIds = make([]int64, 0, sqlRet.RowCount())

		tblIdColIdx = uint64(0)
		statsColIdx = uint64(2)
	)

	statsVals = make([][]any, len(wantedStatsIdxes))

	for i := range sqlRet.RowCount() {
		idxes = append(idxes, int(i))

		if val, err = sqlRet.Value(ctx, i, tblIdColIdx); err != nil {
			return nil, err
		}

		gotTIds = append(gotTIds, val.(int64))
	}

	// scan update time and stats val
	for i := range tbls {
		idx, found := sort.Find(len(gotTIds), func(j int) int { return int(tbls[i]) - int(gotTIds[j]) })

		if !found {
			for k := range wantedStatsIdxes {
				statsVals[k] = append(statsVals[k], defaultStatsVals[wantedStatsIdxes[k]])
			}
			continue
		}

		if val, err = sqlRet.Value(ctx, uint64(idxes[idx]), statsColIdx); err != nil {
			return nil, err
		}

		var stats map[string]any
		if err = json.Unmarshal([]byte(val.(bytejson.ByteJson).String()), &stats); err != nil {
			return
		}

		for k := range wantedStatsIdxes {
			ss := stats[TableStatsName[wantedStatsIdxes[k]]]
			if ss == nil {
				ss = defaultStatsVals[wantedStatsIdxes[k]]
			}
			statsVals[k] = append(statsVals[k], ss)
		}
	}

	return statsVals, nil
}

func (d *dynamicCtx) queryTableStatsByXXX(
	ctx context.Context,
	sql string,
	hint string,
	wantedStatsIdxes []int,
	forceUpdate bool,
	resetUpdateTime bool,
) (statsVals [][]any, accs, dbs, tbls []uint64, ok bool, err error) {

	sqlRet := d.executeSQL(ctx, sql, hint)
	if err = sqlRet.Error(); err != nil {
		return
	}

	if accs, dbs, tbls, err = decodeIdsFromMOTablesSqlRet(ctx, sqlRet); err != nil {
		return
	}

	statsVals, err, ok = d.QueryTableStats(
		ctx, wantedStatsIdxes, accs, dbs, tbls, forceUpdate, resetUpdateTime)

	return
}

func (d *dynamicCtx) QueryTableStatsByAccounts(
	ctx context.Context,
	wantedStatsIdxes []int,
	accs []uint64,
	forceUpdate bool,
	resetUpdateTime bool,
) (statsVals [][]any, retAcc []uint64, ok bool, err error) {

	if len(accs) == 0 {
		return
	}

	now := time.Now()

	accStr, release := intsJoin(accs, ",")
	sql := fmt.Sprintf(accumulateIdsByAccSQL, catalog.MO_CATALOG, catalog.MO_TABLES, accStr)
	release()

	var (
		tbls []uint64
	)

	statsVals, retAcc, _, tbls, ok, err = d.queryTableStatsByXXX(
		ctx, sql, "query table stats by account",
		wantedStatsIdxes, forceUpdate, resetUpdateTime)

	logutil.Info(
		logHeader,
		zap.String("action", "query.table.stats.by.accounts"),
		zap.Int("account-count", len(accs)),
		zap.Int("table-count", len(tbls)),
		zap.Bool("force-update", forceUpdate),
		zap.Bool("reset-update-time", resetUpdateTime),
		zap.Duration("takes", time.Since(now)),
		zap.Bool("ok", ok),
		zap.Error(err))

	return statsVals, retAcc, ok, err
}

// accountsWithoutTemporaryFilter is the number of accounts from which it is worth to
// find out if a query needs the filter for temporary tables.
const accountsWithoutTemporaryFilter = 100

// QueryAccountTableSizes returns one size per account with live catalog tables.
// Accounts without tables are absent, so callers can retain their TN fallback.
// The normal path never materializes table IDs or per-table statistics in Go.
func (d *dynamicCtx) QueryAccountTableSizes(
	ctx context.Context, accs []uint64, forceUpdate bool,
) (sizes map[uint64]uint64, ok bool, err error) {
	if err = ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(accs) == 0 {
		return nil, false, nil
	}
	d.RLock()
	useOld := d.conf.StatsUsingOldImpl
	forceUpdate = forceUpdate || d.conf.ForceUpdate
	d.RUnlock()
	if useOld {
		return nil, false, nil
	}

	now := time.Now()
	var tableCount int
	defer func() {
		logutil.Info(logHeader,
			zap.String("action", "query.account.table.sizes"),
			zap.Int("account-count", len(accs)),
			zap.Int("table-count", tableCount),
			zap.Bool("force-update", forceUpdate),
			zap.Duration("takes", time.Since(now)),
			zap.Bool("ok", ok),
			zap.Error(err))
	}()

	accStr, release := intsJoin(accs, ",")
	defer release()
	if forceUpdate {
		var tableAccounts []uint64
		resolve := func() ([]uint64, []uint64, []uint64, error) {
			sql := fmt.Sprintf(accumulateIdsByAccSQL, catalog.MO_CATALOG, catalog.MO_TABLES, accStr)
			ret := d.executeSQL(ctx, sql, "query table sizes by account")
			if err := ret.Error(); err != nil {
				return nil, nil, nil, err
			}
			accounts, databases, tables, err := decodeIdsFromMOTablesSqlRet(ctx, ret)
			tableAccounts = accounts
			return accounts, databases, tables, err
		}
		var vals [][]any
		// Reuse the admitted policy, including when configuration changes
		// while the catalog query is executing.
		vals, ok, tableCount, err = d.queryTableStatsWithPolicy(
			ctx, []int{TableStatsTableSize}, resolve, true, false)
		if err != nil || !ok {
			return nil, ok, err
		}
		sizes = make(map[uint64]uint64)
		for i, account := range tableAccounts {
			sizes[account] += uint64(vals[0][i].(float64))
		}
		return sizes, true, nil
	}

	defer func() {
		v2.MoTableSizeRowsNormalDurationHistogram.Observe(time.Since(now).Seconds())
		v2.MoTableSizeRowsNormalCountingHistogram.Observe(float64(tableCount))
	}()
	sql := fmt.Sprintf(getAccountTableSizesSQL,
		catalog.MO_CATALOG, catalog.MO_TABLES, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, accStr)
	queryCtx := ctx
	if len(accs) >= accountsWithoutTemporaryFilter {
		allTables := defines.AttachTemporaryTableAccess(ctx)
		ret := d.executeSQL(allTables, catalog.OldTemporaryNameCountSQL, "count old temporary names")
		if err = ret.Error(); err != nil {
			return nil, false, err
		}
		var old uint64
		if old, err = ret.GetUint64(ctx, 0, 0); err != nil {
			return nil, false, err
		}
		if old == 0 {
			queryCtx = allTables
		}
	}
	ret := d.executeSQL(queryCtx, sql, "query account table sizes")
	if err = ret.Error(); err != nil {
		return nil, false, err
	}
	if err = ctx.Err(); err != nil {
		return nil, false, err
	}
	sizes = make(map[uint64]uint64, ret.RowCount())
	for i := range ret.RowCount() {
		if err = ctx.Err(); err != nil {
			return nil, false, err
		}
		var account, size, count uint64
		if account, err = ret.GetUint64(ctx, i, 0); err != nil {
			return nil, false, err
		}
		if size, err = ret.GetUint64(ctx, i, 1); err != nil {
			return nil, false, err
		}
		if count, err = ret.GetUint64(ctx, i, 2); err != nil {
			return nil, false, err
		}
		sizes[account] = size
		tableCount += int(count)
	}
	return sizes, true, nil
}

func (d *dynamicCtx) QueryTableStatsByDatabase(
	ctx context.Context,
	wantedStatsIdxes []int,
	dbIds []uint64,
	forceUpdate bool,
	resetUpdateTime bool,
) (statsVals [][]any, retDb []uint64, ok bool, err error) {

	if len(dbIds) == 0 {
		return
	}

	now := time.Now()

	dbIdStr, release := intsJoin(dbIds, ",")
	sql := fmt.Sprintf(accumulateIdsByDatabaseSQL, catalog.MO_CATALOG, catalog.MO_TABLES, dbIdStr)
	release()

	var tbls []uint64

	statsVals, _, retDb, tbls, ok, err = d.queryTableStatsByXXX(
		ctx, sql, "query table stats by database", wantedStatsIdxes, forceUpdate, resetUpdateTime)

	logutil.Info(
		logHeader,
		zap.String("action", "query.table.stats.by.database"),
		zap.Int("database-count", len(dbIds)),
		zap.Int("table-count", len(tbls)),
		zap.Bool("force-update", forceUpdate),
		zap.Bool("reset-update-time", resetUpdateTime),
		zap.Duration("takes", time.Since(now)),
		zap.Bool("ok", ok),
		zap.Error(err),
	)

	return statsVals, retDb, ok, err
}

func (d *dynamicCtx) QueryTableStatsByTable(
	ctx context.Context,
	wantedStatsIdxes []int,
	tblIds []uint64,
	forceUpdate bool,
	resetUpdateTime bool,
) (statsVals [][]any, retTbls []uint64, ok bool, err error) {

	if len(tblIds) == 0 {
		return
	}

	now := time.Now()

	tblStr, release := intsJoin(tblIds, ",")
	sql := fmt.Sprintf(accumulateIdsByTableSQL, catalog.MO_CATALOG, catalog.MO_TABLES, tblStr)
	release()

	statsVals, _, _, retTbls, ok, err = d.queryTableStatsByXXX(
		ctx, sql, "query table stats by table", wantedStatsIdxes, forceUpdate, resetUpdateTime)

	logutil.Info(
		logHeader,
		zap.String("action", "query.table.stats.by.table"),
		zap.Int("table-count", len(tblIds)),
		zap.Bool("force-update", forceUpdate),
		zap.Bool("reset-update-time", resetUpdateTime),
		zap.Duration("takes", time.Since(now)),
		zap.Bool("ok", ok),
		zap.Error(err),
	)

	return statsVals, retTbls, ok, err
}

func (d *dynamicCtx) QueryTableStats(
	ctx context.Context,
	wantedStatsIdxes []int,
	accs, dbs, tbls []uint64,
	forceUpdate bool,
	resetUpdateTime bool,
) (statsVals [][]any, err error, ok bool) {

	statsVals, ok, _, err = d.queryTableStats(ctx, wantedStatsIdxes,
		func() ([]uint64, []uint64, []uint64, error) { return accs, dbs, tbls, nil },
		forceUpdate, resetUpdateTime)
	return
}

func (d *dynamicCtx) queryTableStats(
	ctx context.Context, wantedStatsIdxes []int,
	resolve function.MoTableStatsResolver, forceUpdate, resetUpdateTime bool,
) (statsVals [][]any, ok bool, tableCount int, err error) {

	if err := ctx.Err(); err != nil {
		return nil, false, 0, err
	}
	d.Lock()
	useOld := d.conf.StatsUsingOldImpl
	forceUpdate = forceUpdate || d.conf.ForceUpdate
	d.Unlock()
	if useOld {
		return
	}
	return d.queryTableStatsWithPolicy(ctx, wantedStatsIdxes, resolve, forceUpdate, resetUpdateTime)
}

// queryTableStatsWithPolicy executes a query whose owner policy was already
// captured at admission. In particular, metadata resolution must not cause a
// second policy read to reinterpret in-flight work.
func (d *dynamicCtx) queryTableStatsWithPolicy(
	ctx context.Context, wantedStatsIdxes []int,
	resolve function.MoTableStatsResolver, forceUpdate, resetUpdateTime bool,
) (statsVals [][]any, ok bool, tableCount int, err error) {
	accs, dbs, tbls, err := resolve()
	if err != nil {
		return nil, true, 0, err
	}
	tableCount = len(tbls)
	if err := ctx.Err(); err != nil {
		return nil, true, tableCount, err
	}

	var now = time.Now()
	defer func() {
		if resetUpdateTime {
			v2.MoTableSizeRowsResetUpdateTimeCountingHistogram.Observe(float64(len(tbls)))
			v2.MoTableSizeRowsResetUpdateTimeDurationHistogram.Observe(time.Since(now).Seconds())
		} else if forceUpdate {
			v2.MoTableSizeRowsForceUpdateCountingHistogram.Observe(float64(len(tbls)))
			v2.MoTableSizeRowsForceUpdateDurationHistogram.Observe(time.Since(now).Seconds())
		} else {
			v2.MoTableSizeRowsNormalDurationHistogram.Observe(time.Since(now).Seconds())
			v2.MoTableSizeRowsNormalCountingHistogram.Observe(float64(len(tbls)))
		}
	}()

	newCtx := turn2SysCtx(ctx)

	if forceUpdate || resetUpdateTime {
		statsVals, err = d.forceUpdateQuery(
			newCtx, wantedStatsIdxes,
			accs, dbs, tbls,
			resetUpdateTime,
			queryStatsCaller)
		return statsVals, true, tableCount, err
	}

	statsVals, err = d.normalQuery(newCtx, wantedStatsIdxes, accs, dbs, tbls)

	return statsVals, true, tableCount, err
}

func (d *dynamicCtx) MTSTableSize(ctx context.Context, resolve function.MoTableStatsResolver,
	forceUpdate, resetUpdateTime bool) ([]uint64, error, bool) {
	return d.queryTableStat(ctx, TableStatsTableSize, resolve, forceUpdate, resetUpdateTime)
}

func (d *dynamicCtx) MTSTableRows(ctx context.Context, resolve function.MoTableStatsResolver,
	forceUpdate, resetUpdateTime bool) ([]uint64, error, bool) {
	return d.queryTableStat(ctx, TableStatsTableRows, resolve, forceUpdate, resetUpdateTime)
}

func (d *dynamicCtx) queryTableStat(ctx context.Context, stat int, resolve function.MoTableStatsResolver,
	forceUpdate, resetUpdateTime bool) ([]uint64, error, bool) {
	statsVals, handled, count, err := d.queryTableStats(ctx, []int{stat}, resolve, forceUpdate, resetUpdateTime)
	if err != nil || !handled {
		return nil, err, handled
	}
	if count == 0 {
		return nil, nil, true
	}
	if len(statsVals) != 1 || len(statsVals[0]) != count {
		return nil, moerr.NewInternalErrorNoCtx("MoTableSizeRows: invalid statistics cardinality"), true
	}
	values := make([]uint64, count)
	for i, value := range statsVals[0] {
		values[i] = uint64(value.(float64))
	}
	return values, nil, true
}

/////////////// MoTableStats Implementation ///////////////

type tablePair struct {
	valid bool

	errChan chan alphaError

	relKind    string
	pkSequence int

	acc, db, tbl    int64
	dbName, tblName string

	onlyUpdateTS bool

	snapshot types.TS
	pState   *logtailreplay.PartitionState

	alphaOrder int
}

const (
	// queryStatsCaller is the caller of alphaTask for a query that waits.
	queryStatsCaller = "query table stats"

	alphaTablesPerTask   = 20000
	alphaBackgroundBatch = 200
	// The pause after a batch, as a multiple of the time that the batch took.
	alphaBackgroundIdle = 4
)

type alphaError struct {
	order int
	err   error
}

// findStatsTable returns the version of a table in an acquired account that the
// statistics of a snapshot describe, or nil.
func findStatsTable(cc *cache.CatalogCache, pin cache.AccountPin, accId, dbId, tblId uint64, snapshot types.TS) *cache.TableItem {
	item := cc.GetTableByIdAndTime(uint32(accId), dbId, tblId, snapshot.ToTimestamp())
	if item == nil && !cc.CanServeAccount(pin, snapshot) {
		// The account was loaded with a later version of the table. It serves as
		// well: only the names, the kind and the key position are used.
		item = cc.GetTableById(uint32(accId), dbId, tblId)
	}
	return item
}

func buildTablePairFromItem(
	item *cache.TableItem,
	accId, dbId, tblId uint64,
	snapshot types.TS,
	onlyUpdateTS bool,
) (tbl tablePair, ok bool) {
	if item == nil || item.IsDeleted() {
		// account, db, tbl may delete already
		// the `update_time` not change anymore
		return
	}

	if catalog.IsCatalogOnlyRelation(item.Kind) {
		return
	}

	tbl.valid = true
	tbl.acc = int64(accId)
	tbl.db = int64(dbId)
	tbl.tbl = int64(tblId)
	tbl.tblName = item.Name
	tbl.dbName = item.DatabaseName
	tbl.relKind = item.Kind
	tbl.pkSequence = item.PrimarySeqnum
	tbl.snapshot = snapshot
	tbl.onlyUpdateTS = onlyUpdateTS

	return tbl, true
}

// buildTablePairs leaves out the tables that do not exist or have no statistics.
// The tables may belong to accounts that nobody uses. Those accounts are not
// loaded into the catalog cache for this. Their tables are read together.
func buildTablePairs(
	ctx context.Context,
	eng engine.Engine,
	accs, dbs, tbls []uint64,
	snapshot types.TS,
	onlyUpdateTS bool,
) (pairs []tablePair, err error) {
	de := eng.(*Engine)
	cc := de.GetLatestCatalogCache()
	found := make([]tablePair, len(tbls)) // in the order of tbls
	resolve := func(i int, item *cache.TableItem) {
		found[i], _ = buildTablePairFromItem(item, accs[i], dbs[i], tbls[i], snapshot, onlyUpdateTS)
	}
	var missing []int
	for i := range tbls {
		pin, ok := cc.TryAcquireAccount(uint32(accs[i]))
		if !ok && uint32(accs[i]) == catalog.System_Account {
			// In use all the time, and it has built-in tables.
			if cc, pin, err = de.acquireCatalog(ctx, catalog.System_Account); err != nil {
				return nil, err
			}
			ok = true
		}
		if !ok {
			missing = append(missing, i)
			continue
		}
		item := findStatsTable(cc, pin, accs[i], dbs[i], tbls[i], snapshot)
		if item == nil && pin.Partial() {
			missing = append(missing, i)
		} else {
			resolve(i, item)
		}
		pin.Release()
	}
	if len(missing) > 0 {
		id := func(i int) statsTableID { return statsTableID{accs[i], tbls[i]} }
		if err = de.readStatsTables(ctx, missing, id, func(i int, item *cache.TableItem) {
			if item != nil && (dbs[i] == 0 || item.DatabaseId == dbs[i]) {
				resolve(i, item)
			}
		}); err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(found, func(tbl tablePair) bool { return !tbl.valid }), nil
}

type statsTableID struct{ account, table uint64 }

type changedTable struct{ acc, db, tbl uint64 }

const (
	statsTablesPerRead = 1024

	readStatsTablesSQL = "select account_id, rel_id, reldatabase_id, reldatabase, relname, relkind" +
		" from `mo_catalog`.`mo_tables` where account_id in (%s) and rel_id in (%s)"
	readStatsKeysSQL = "select account_id, att_relname_id, attr_seqnum" +
		" from `mo_catalog`.`mo_columns` where account_id in (%s) and att_relname_id in (%s) and att_constraint_type = 'p'"
)

// readStatsTables reads from the catalog tables what buildTablePairFromItem
// needs, and passes it to resolve for each index, or nil if the table does not
// exist. All tables are read at one snapshot, but only the metadata of one
// chunk is in memory.
func (e *Engine) readStatsTables(ctx context.Context, indexes []int, id func(int) statsTableID, resolve func(int, *cache.TableItem)) (err error) {
	ctx = defines.AttachAccountId(ctx, catalog.System_Account)
	op, err := e.newCatalogReadTxn(ctx, e.LatestLogtailAppliedTime())
	if err != nil {
		return err
	}
	defer func() { finishReplayTransaction(ctx, e.Hints().CommitOrRollbackTimeout, op, err) }()
	return resolveStatsTables(indexes, id, func(accounts, tables []uint64) (map[statsTableID]*cache.TableItem, error) {
		return readStatsTableChunk(ctx, op, accounts, tables)
	}, resolve)
}

func resolveStatsTables(
	indexes []int,
	id func(int) statsTableID,
	read func(accounts, tables []uint64) (map[statsTableID]*cache.TableItem, error),
	resolve func(int, *cache.TableItem),
) error {
	for chunk := range slices.Chunk(indexes, statsTablesPerRead) {
		accounts, tables := make([]uint64, len(chunk)), make([]uint64, len(chunk))
		for n, i := range chunk {
			accounts[n], tables[n] = id(i).account, id(i).table
		}
		slices.Sort(accounts)
		found, err := read(slices.Compact(accounts), tables)
		if err != nil {
			return err
		}
		for _, i := range chunk {
			resolve(i, found[id(i)])
		}
	}
	return nil
}

func readStatsTableChunk(ctx context.Context, op client.TxnOperator, accounts, tables []uint64) (map[statsTableID]*cache.TableItem, error) {
	accountList, releaseAccounts := intsJoin(accounts, ",")
	defer releaseAccounts()
	tableList, releaseTables := intsJoin(tables, ",")
	defer releaseTables()
	read := func(format string, add func(id statsTableID, bat *batch.Batch, row int)) error {
		result, err := execReadSql(ctx, op, fmt.Sprintf(format, accountList, tableList), true)
		if err != nil {
			return err
		}
		defer result.Close()
		for _, bat := range result.Batches {
			accounts := vector.MustFixedColWithTypeCheck[uint32](bat.Vecs[0])
			tables := vector.MustFixedColWithTypeCheck[uint64](bat.Vecs[1])
			for row := range bat.RowCount() {
				add(statsTableID{uint64(accounts[row]), tables[row]}, bat, row)
			}
		}
		return nil
	}
	found := make(map[statsTableID]*cache.TableItem, len(tables))
	if err := read(readStatsTablesSQL, func(id statsTableID, bat *batch.Batch, row int) {
		found[id] = &cache.TableItem{
			AccountId: uint32(id.account), Id: id.table, PrimarySeqnum: -1,
			DatabaseId:   vector.GetFixedAtNoTypeCheck[uint64](bat.Vecs[2], row),
			DatabaseName: bat.Vecs[3].GetStringAt(row),
			Name:         bat.Vecs[4].GetStringAt(row),
			Kind:         bat.Vecs[5].GetStringAt(row),
		}
	}); err != nil {
		return nil, err
	}
	return found, read(readStatsKeysSQL, func(id statsTableID, bat *batch.Batch, row int) {
		if item := found[id]; item != nil {
			item.PrimarySeqnum = int(vector.GetFixedAtNoTypeCheck[uint16](bat.Vecs[2], row))
		}
	})
}

func (tp *tablePair) String() string {
	return fmt.Sprintf(
		"%d-%s(%d)-%s(%d)-valid(%v)-kind(%v)-alphaOrder(%d)-onlyTS(%v)",
		tp.acc, tp.dbName, tp.db,
		tp.tblName, tp.tbl,
		tp.valid,
		tp.relKind,
		tp.alphaOrder,
		tp.onlyUpdateTS)
}

func (tp *tablePair) Done(err error) {
	if tp.errChan != nil {
		tp.errChan <- alphaError{
			err:   err,
			order: tp.alphaOrder,
		}
		tp.errChan = nil
	}

	tp.pState = nil
}

type statsList struct {
	took  time.Duration
	stats map[string]any
}

func GetMOTableStatsExecutor(
	service string,
	eng engine.Engine,
	sqlExecutor func() ie.InternalExecutor,
) func(ctx context.Context, task task.Task) error {
	return func(ctx context.Context, task task.Task) error {
		return eng.(*Engine).dynamicCtx.tableStatsExecutor(ctx, service, eng)
	}
}

func turn2SysCtx(ctx context.Context) context.Context {
	newCtx := ctx
	if val := ctx.Value(defines.TenantIDKey{}); val == nil || val.(uint32) != catalog.System_Account {
		newCtx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	}

	return newCtx
}

func (d *dynamicCtx) LaunchMTSTasksForUT() {
	d.launchTask(gamaTaskName)
	d.launchTask(betaTaskName)
}

func (d *dynamicCtx) sendTablePair(ctx context.Context, tbl tablePair) bool {
	select {
	case d.tblQueue <- tbl:
		return true
	case <-ctx.Done():
		if tbl.errChan != nil {
			tbl.Done(ctx.Err())
		}
		return false
	}
}

func (d *dynamicCtx) cleanTableStock() {
	d.Lock()
	defer d.Unlock()

	d.tableStock.tbls = nil
}

// takeTableStock moves the pending tables out of d.tableStock, which a second
// tableStatsExecutor can already use.
func (d *dynamicCtx) takeTableStock() []changedTable {
	d.Lock()
	defer d.Unlock()

	tbls := d.tableStock.tbls
	d.tableStock.tbls = nil
	return tbls
}

func (d *dynamicCtx) tableStatsExecutor(
	ctx context.Context,
	service string,
	eng engine.Engine,
) (err error) {

	defer func() {
		d.cleanTableStock()
		logutil.Info(logHeader,
			zap.String("source", "table stats top executor"),
			zap.String("exit by", fmt.Sprintf("%v", err)))
	}()

	var (
		timeout bool
		newCtx  = turn2SysCtx(ctx)

		tickerDur     = time.Second
		executeTicker = time.NewTicker(tickerDur)
	)
	defer executeTicker.Stop()

	for {
		select {
		case <-newCtx.Done():
			err = newCtx.Err()
			return

		case <-executeTicker.C:

			if !d.moStatsCronTaskInit.Load() {
				logutil.Info(logHeader,
					zap.String("action", "table.stats.executor"),
					zap.String("state", "waiting mo stats cron task init"))
				continue
			}

			if d.checkMoveOnTask() {
				continue
			}

			if err = d.prepare(newCtx, service, eng); err != nil {
				return err
			}

			d.Lock()
			changed := len(d.tableStock.tbls) > 0
			from, to := d.tableStock.specialFrom, d.tableStock.specialTo
			d.Unlock()

			if timeout, err = d.runStatsCollectionRound(
				newCtx, service, func(part []changedTable) ([]tablePair, error) {
					return buildChangedTablePairs(newCtx, eng, part, to)
				},
			); err != nil {
				logutil.Info(logHeader,
					zap.String("source", "table stats top executor"),
					zap.String("exit by alpha err", err.Error()))
				return err
			}

			d.Lock()
			executeTicker.Reset(d.conf.UpdateDuration)
			d.Unlock()

			if changed && !timeout && err == nil {
				// if alpha timeout, this round should mark as failed,
				// skip the update of the special stats start.
				if _, err = d.updateSpecialStatsStart(
					ctx, service, eng, to, from); err != nil {
					return err
				}
			}

			d.cleanTableStock()
		}
	}
}

// runStatsCollectionRound updates the statistics of the tables that prepare
// collected. After a restart or a large load these can be millions, so it builds
// the pairs of one part at a time, which also bounds the queue of alphaTask.
func (d *dynamicCtx) runStatsCollectionRound(
	ctx context.Context,
	service string,
	build func([]changedTable) ([]tablePair, error),
) (timeout bool, err error) {
	tbls := d.takeTableStock()
	// Parts in this order read each block of the catalog tables once.
	slices.SortFunc(tbls, func(a, b changedTable) int {
		return cmp.Or(cmp.Compare(a.acc, b.acc), cmp.Compare(a.db, b.db), cmp.Compare(a.tbl, b.tbl))
	})
	for part := range slices.Chunk(tbls, alphaTablesPerTask) {
		var pairs []tablePair
		if pairs, err = build(part); err != nil {
			return
		}
		if len(pairs) == 0 { // all dropped
			continue
		}
		if timeout, err = d.alphaTask(ctx, service, pairs, "main routine"); err != nil || timeout {
			return
		}
	}
	return
}

func buildChangedTablePairs(ctx context.Context, eng engine.Engine, tables []changedTable, snapshot types.TS) ([]tablePair, error) {
	accs, dbs, tbls := make([]uint64, len(tables)), make([]uint64, len(tables)), make([]uint64, len(tables))
	for i, t := range tables {
		accs[i], dbs[i], tbls[i] = t.acc, t.db, t.tbl
	}
	return buildTablePairs(ctx, eng, accs, dbs, tbls, snapshot, false)
}

// The TN opens these tables. Their catalog rows are sorted by account and
// database, so in this order it reads each catalog block once.
func sortTablePairs(tbls []tablePair) {
	slices.SortFunc(tbls, func(a, b tablePair) int {
		return cmp.Or(cmp.Compare(a.acc, b.acc), cmp.Compare(a.db, b.db), cmp.Compare(a.tbl, b.tbl))
	})
}

func (d *dynamicCtx) prepare(
	ctx context.Context,
	service string,
	eng engine.Engine,
) (err error) {

	// gama task running only on a specified cn
	d.launchTask(gamaTaskName)

	// This can take long, and queries of the statistics need d.Lock.
	from, to, err := d.getBetweenForChangedList(ctx, service, eng)
	if err != nil {
		return
	}

	minTS := types.TS{}
	resp, _, err := requestChangedTables(
		ctx, eng, nil, nil, nil,
		[]timestamp.Timestamp{from.ToTimestamp(), to.ToTimestamp()},
		&to, &minTS, cmd_util.CollectChanged, nil)
	if err != nil {
		return
	}
	changed := make([]changedTable, len(resp.TableIds))
	for i := range changed {
		changed[i] = changedTable{resp.AccIds[i], resp.DatabaseIds[i], resp.TableIds[i]}
	}

	d.Lock()
	defer d.Unlock()
	d.tableStock.tbls = changed
	d.tableStock.specialTo = to
	d.tableStock.specialFrom = from
	return nil
}

func (d *dynamicCtx) callAlphaWithRetry(
	ctx context.Context,
	service string,
	tbls []tablePair,
	caller string,
	retryTimes int,
) (err error) {

	var (
		round   int
		timeout bool
	)

	defer func() {
		if round > 1 || round >= retryTimes || timeout {
			logutil.Warn(logHeader,
				zap.String("source", caller),
				zap.Int("alpha tried", round),
				zap.Int("specified retry times", retryTimes),
				zap.Bool("final round timeout", timeout))
		}
	}()

	for {
		if timeout, err = d.alphaTask(
			ctx, d.de.service, tbls,
			caller); err != nil {
			return err
		}

		round++
		if !timeout || round >= retryTimes {
			break
		}

		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return ctx.Err()
		case <-timer.C:
		}
	}

	return nil
}

// alphaTask collects the statistics of the given pairs through pool workers.
// tbls must be exclusive to this invocation: the submitted workers write the
// tablePair elements they own (pState, errChan) without d.Lock, and this call
// itself rewrites and reslices tbls as batches advance, so no other goroutine
// may read or write the referenced memory while alphaTask runs.
func (d *dynamicCtx) alphaTask(
	ctx context.Context,
	service string,
	tbls []tablePair,
	caller string,
) (timeout bool, err error) {

	// maybe the task exited, need to launch a new one
	d.launchTask(betaTaskName)

	var (
		requestCnt       = len(tbls)
		errWaitToReceive = len(tbls)
		ticker           *time.Ticker
		processed        int

		enterWait  bool
		waitErrDur time.Duration

		tblBackup    = tbls[:]
		orderCounter int

		timeoutBuf = bytes.Buffer{}
	)

	// A user waits for the statistics of a query. All other work leaves most of
	// the time to the queries, because each table is opened on the TN.
	batCnt, idle, maxPause := alphaBackgroundBatch, time.Duration(alphaBackgroundIdle), 5*time.Second
	if caller == queryStatsCaller {
		batCnt, idle, maxPause = min(max(500, len(tbls)/5), 1000), 1, time.Second
	}

	now := time.Now()
	defer func() {
		dur := time.Since(now)

		logutil.Info(logHeader,
			zap.String("source", "alpha task"),
			zap.Int("processed", processed),
			zap.Int("requested", requestCnt),
			zap.Int("batch count", batCnt),
			zap.Duration("takes", dur),
			zap.Duration("wait err", waitErrDur),
			zap.String("caller", caller),
			zap.Bool("isBetaRunning", d.isBetaRun()),
			zap.String("timeout tbl", timeoutBuf.String()))

		v2.AlphaTaskDurationHistogram.Observe(dur.Seconds())
		v2.AlphaTaskCountingHistogram.Observe(float64(processed))
	}()

	if len(tbls) == 0 {
		return
	}

	sortTablePairs(tbls)

	for i := range tbls {
		tbls[i].alphaOrder = orderCounter
		orderCounter++
	}

	wg := sync.WaitGroup{}

	errQueue := make(chan alphaError, len(tbls)*2)
	ticker = time.NewTicker(time.Millisecond * 10)
	defer ticker.Stop()

	var lastError error

	for {
		select {
		case <-ctx.Done():
			err = ctx.Err()
			return

		case ae := <-errQueue:
			if ae.err != nil && !moerr.IsSameMoErr(ae.err, lastError) {
				logutil.Error(logHeader,
					zap.String("source", "alpha task received err"),
					zap.Error(ae.err))
			}

			lastError = ae.err

			tblBackup[ae.order].valid = false

			errWaitToReceive--
			if errWaitToReceive <= 0 {
				// all processed
				close(errQueue)
				return
			}

		case <-ticker.C:
			if len(tbls) == 0 {
				// all submitted
				if !d.sendTablePair(ctx, tablePair{}) {
					return false, ctx.Err()
				}
				ticker.Reset(time.Second)

				if enterWait {
					waitErrDur += time.Second
				} else {
					enterWait = true
				}

				betaRunning := d.isBetaRun()

				if !betaRunning || waitErrDur >= time.Minute*5 {
					timeoutCnt := 0
					// waiting reached the limit
					for i := range tblBackup {
						if !tblBackup[i].valid {
							continue
						}

						timeoutCnt++
						timeoutBuf.WriteString(fmt.Sprintf("%d-%d(%v)-%d(%v); ",
							tblBackup[i].acc, tblBackup[i].db, tblBackup[i].dbName,
							tblBackup[i].tbl, tblBackup[i].tblName))
					}

					if timeoutCnt > 20 {
						timeoutBuf.Reset()
						timeoutBuf.WriteString(fmt.Sprintf("timeout count: %d", timeoutCnt))
					}

					return true, nil
				}

				if d.beta.forbidden || (waitErrDur > 0 && waitErrDur%(time.Second*30) == 0) {

					logutil.Warn(logHeader,
						zap.String("source", "alpha task"),
						zap.String("event", "waited err another 30s"),
						zap.String("caller", caller),
						zap.Int("total", processed),
						zap.Int("left", errWaitToReceive),
						zap.Bool("is beta running", betaRunning))
				}

				continue
			}

			start := time.Now()
			submitted := 0
			for i := 0; i < batCnt && i < len(tbls); i++ {
				submitted++
				wg.Add(1)

				// Only this copy has the queue and the state, so the list of all tables
				// does not keep them. It has the queue from the start: this task waits
				// for a result of each table, also of one that cannot be subscribed.
				tbl := tbls[i]
				tbl.errChan = errQueue

				err = d.alphaTaskPool.Submit(func() {
					defer wg.Done()

					if !tbl.onlyUpdateTS {
						pState, err2 := subscribeTable(ctx, service, d.de, tbl)
						if err2 != nil {
							if ctx.Err() == nil {
								logutil.Info(logHeader,
									zap.String("source", "alpha task"),
									zap.String("subscribe failed", err2.Error()),
									zap.String("tbl", tbl.String()))
							}

							tbl.Done(err2)
							return
						}
						tbl.pState = pState
					}

					d.sendTablePair(ctx, tbl)
				})

				if err != nil {
					wg.Done()
					tbl.Done(err)
				}
			}

			if submitted == 0 {
				continue
			}

			wg.Wait()

			// let beta know that a batch done
			if !d.sendTablePair(ctx, tablePair{}) {
				return false, ctx.Err()
			}

			dur := time.Since(start)
			// the longer the update takes, the longer we would pause,
			// but at least 50ms.
			ticker.Reset(max(min(idle*dur, maxPause), time.Millisecond*50))

			processed += submitted
			tbls = tbls[submitted:]
		}
	}
}

func (d *dynamicCtx) betaTask(
	ctx context.Context,
	service string,
	eng engine.Engine,
) {
	var err error
	defer func() {
		logutil.Info(logHeader,
			zap.String("source", "beta task exit"),
			zap.Error(err))
	}()

	if d.beta.forbidden {
		err = moerr.NewInternalErrorNoCtx("forbidden")
		return
	}

	var (
		de        = eng.(*Engine)
		slBat     sync.Map
		onlyTSBat []tablePair

		bulkWait sync.WaitGroup
	)
	defer bulkWait.Wait()

	for {
		select {
		case <-ctx.Done():
			err = ctx.Err()
			return

		case tbl := <-d.tblQueue:

			if !tbl.valid {
				// an alpha batch transmit done
				d.bulkUpdateTableOnlyTS(ctx, service, onlyTSBat)

				bulkWait.Wait()
				_ = d.bulkUpdateTableStatsList(ctx, service, &slBat)

				slBat.Clear()
				onlyTSBat = onlyTSBat[:0]

				continue
			}

			// 1. view
			// 2. no update
			// 3. deleted table
			if tbl.pState == nil {
				if tbl.onlyUpdateTS {
					onlyTSBat = append(onlyTSBat, tbl)
				}

				tbl.Done(nil)
				continue
			}

			bulkWait.Add(1)
			if err = d.beta.taskPool.Submit(func() {
				defer bulkWait.Done()

				sl, err2 := d.statsCalculateOp(ctx, service, de.fs, tbl.snapshot, tbl.pState)
				if err2 != nil {
					tbl.Done(err2)
				} else {
					slBat.Store(tbl, sl)
				}
			}); err != nil {
				bulkWait.Done()
				tbl.Done(err)
				return
			}
		}
	}
}

func (d *dynamicCtx) NotifyCleanDeletes() {
	d.notify(d.cleanDeletesQueue)
}

func (d *dynamicCtx) NotifyUpdateForgotten() {
	d.notify(d.updateForgottenQueue)
}

func (d *dynamicCtx) NotifyInsertNewTable() {
	d.notify(d.insertNewTableQueue)
}

func (d *dynamicCtx) notify(ch chan struct{}) {
	if d.closed.Load() {
		return
	}
	if d.ctx == nil {
		ch <- struct{}{}
		return
	}
	select {
	case ch <- struct{}{}:
	case <-d.ctx.Done():
	}
}

// newTablesBatch is the number of new tables that are listed at once.
const newTablesBatch = 100_000

func (d *dynamicCtx) gamaInsertNewTables(
	ctx context.Context,
	service string,
	eng engine.Engine,
) {
	var count int
	var err error
	defer func() {
		logNewTableStats(logutil.GetGlobalLogger(), count, err)
	}()

	for last, more := uint64(0), true; more && err == nil; {
		var pairs []tablePair
		if pairs, last, more, err = d.nextNewTables(ctx, eng, last, newTablesBatch); err != nil {
			return
		}
		count += len(pairs)
		if len(pairs) > 0 {
			err = d.callAlphaWithRetry(ctx, service, pairs, "gama insert new tables", 2)
		}
	}
}

// nextNewTables returns tables without statistics, in the order of their IDs
// and after the ID last. It also returns the last ID it read, and if there may
// be more tables.
func (d *dynamicCtx) nextNewTables(
	ctx context.Context,
	eng engine.Engine,
	last uint64,
	limit int,
) (pairs []tablePair, newLast uint64, more bool, err error) {
	sql := fmt.Sprintf(findNewTableSQL,
		catalog.MO_CATALOG, catalog.MO_TABLES,
		catalog.MO_CATALOG, catalog.MO_TABLE_STATS,
		last, limit,
	)
	sqlRet := d.executeSQL(ctx, sql, "insert new table-0: get new tables")
	if err = sqlRet.Error(); err != nil {
		return
	}

	newLast = last
	more = sqlRet.RowCount() == uint64(limit)
	var val any
	var accIds, dbIds, tblIds []uint64
	for i := range sqlRet.RowCount() {
		if val, err = sqlRet.Value(ctx, i, 4); err != nil {
			return
		}
		newLast = val.(uint64)

		if val, err = sqlRet.Value(ctx, i, 5); err != nil {
			return
		}
		if catalog.IsCatalogOnlyRelation(string(val.([]byte))) {
			continue
		}

		if val, err = sqlRet.Value(ctx, i, 0); err != nil {
			return
		}
		accId := uint64(val.(uint32))

		if val, err = sqlRet.Value(ctx, i, 2); err != nil {
			return
		}
		accIds, dbIds, tblIds = append(accIds, accId), append(dbIds, val.(uint64)), append(tblIds, newLast)
	}
	pairs, err = buildTablePairs(ctx, eng, accIds, dbIds, tblIds,
		types.TimestampToTS(eng.LatestLogtailAppliedTime()), false)
	return
}

// Count selected tables, not successful inserts: a batch can fail partway through.
func logNewTableStats(logger *zap.Logger, count int, err error) {
	if err != nil {
		logger.Error(logHeader, zap.String("source", "gama insert new table"),
			zap.Int("cnt", count), zap.Error(err))
	} else if count > 0 {
		logger.Debug(logHeader, zap.String("source", "gama insert new table"),
			zap.Int("cnt", count))
	}
}

func decodeIdsFromMOTablesSqlRet(
	ctx context.Context,
	sqlRet ie.InternalExecResult,
) (ids1, ids2, ids3 []uint64, err error) {

	var val any

	for i := range sqlRet.RowCount() {
		if val, err = sqlRet.Value(ctx, i, 0); err != nil {
			return
		}
		ids1 = append(ids1, uint64(val.(uint32)))

		if sqlRet.ColumnCount() == 1 {
			continue
		}

		if val, err = sqlRet.Value(ctx, i, 1); err != nil {
			return
		}
		ids2 = append(ids2, val.(uint64))

		if sqlRet.ColumnCount() == 2 {
			continue
		}

		if val, err = sqlRet.Value(ctx, i, 2); err != nil {
			return
		}
		ids3 = append(ids3, val.(uint64))
	}

	return ids1, ids2, ids3, nil
}

func decodeIdsFromMoTableStatsSqlRet(
	ctx context.Context,
	sqlRet ie.InternalExecResult,
) (ids1, ids2, ids3 []uint64, err error) {

	var val any

	for i := range sqlRet.RowCount() {
		if val, err = sqlRet.Value(ctx, i, 0); err != nil {
			continue
		}
		ids1 = append(ids1, uint64(val.(int64)))

		if sqlRet.ColumnCount() == 1 {
			continue
		}

		if val, err = sqlRet.Value(ctx, i, 1); err != nil {
			continue
		}
		ids2 = append(ids2, uint64(val.(int64)))

		if sqlRet.ColumnCount() == 2 {
			continue
		}

		if val, err = sqlRet.Value(ctx, i, 2); err != nil {
			continue
		}

		ids3 = append(ids3, uint64(val.(int64)))
	}

	return
}

func (d *dynamicCtx) gamaUpdateForgotten(
	ctx context.Context,
	service string,
	de *Engine,
	limit int,
) {
	// case 1:
	// 		incremental update tables with heartbeat update_time
	// 		may leave some tables never been updated.
	// 		this opA does such correction.
	//

	var (
		err error
		now = time.Now()

		nullStatsCnt       int
		missUpdateCheckCnt int
	)

	defer func() {
		logutil.Info(logHeader,
			zap.String("source", "gama task"),
			zap.Int("null stats cnt", nullStatsCnt),
			zap.Int("miss update check cnt", missUpdateCheckCnt),
			zap.Duration("takes", time.Since(now)),
			zap.Error(err))
	}()

	retrieveIds := func(sql string) ([]uint64, []uint64, []uint64, error) {
		var (
			accIds []uint64
			dbIds  []uint64
			tblIds []uint64
		)

		sqlRet := d.executeSQL(ctx, sql, "gama task: get null stats list")
		if err = sqlRet.Error(); err != nil {
			return accIds, dbIds, tblIds, err
		}

		accIds, dbIds, tblIds, err = decodeIdsFromMoTableStatsSqlRet(ctx, sqlRet)
		if err != nil {
			return accIds, dbIds, tblIds, err
		}

		return accIds, dbIds, tblIds, nil
	}

	updateNullStats := func() error {
		var (
			tbls []tablePair
			sql  string

			accIds []uint64
			dbIds  []uint64
			tblIds []uint64
		)

		snapshot := de.LatestLogtailAppliedTime()

		sql = fmt.Sprintf(getNullStatsSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, limit)

		if accIds, dbIds, tblIds, err = retrieveIds(sql); err != nil {
			return err
		}

		if tbls, err = buildTablePairs(ctx, de, accIds, dbIds, tblIds, types.TimestampToTS(snapshot), false); err != nil {
			return err
		}

		nullStatsCnt = len(tbls)

		err = d.callAlphaWithRetry(ctx, service, tbls, "gama update null stats", 2)

		v2.GamaTaskCountingHistogram.Observe(float64(nullStatsCnt))
		v2.GamaTaskDurationHistogram.Observe(time.Since(now).Seconds())

		return nil
	}

	checkForgotten := func() error {
		var (
			sql string

			accIds []uint64
			dbIds  []uint64
			tblIds []uint64

			minimalChecked uint64
			stats          map[string]any
		)

		if stats, err = d.getSpecialStats(ctx, service, d.de); err != nil {
			return err
		}

		if stats != nil && stats[specialMinimalChecked] != nil {
			minimalChecked = uint64(stats[specialMinimalChecked].(float64))
		}

		sql = fmt.Sprintf(getNextCheckBatchSQL,
			catalog.MO_CATALOG, catalog.MO_TABLE_STATS, minimalChecked, specialDatabaseId, limit*2)

		if accIds, dbIds, tblIds, err = retrieveIds(sql); err != nil {
			return err
		}

		missUpdateCheckCnt = len(tblIds)
		if len(tblIds) > 0 {
			if _, err = d.forceUpdateQuery(
				ctx, nil, accIds, dbIds, tblIds, false,
				"gama update forgotten"); err != nil {
				return err
			}

			minimalChecked = slices.Max(tblIds)
		} else {
			// if there has no table > minimal checked table id, means that
			// all tables have checked in this round.
			logutil.Info(logHeader,
				zap.String("source", "reset minimal checked table id"),
				zap.Uint64("last checked table id", minimalChecked))

			minimalChecked = 0
		}

		if _, err = d.updateSpecialStatsMinimalChecked(
			ctx, service, d.de, types.BuildTS(time.Now().UnixNano(), 0), minimalChecked); err != nil {
			return err
		}

		return nil
	}

	if err = updateNullStats(); err != nil {
		return
	}

	if err = checkForgotten(); err != nil {
		return
	}

}

func (d *dynamicCtx) gamaCleanDeletes(
	ctx context.Context,
	de *Engine,
) {

	var (
		sql    string
		sqlRet ie.InternalExecResult

		accIds, dbIds, tblIds []uint64
	)

	cleanAccounts := func() (deleted []uint64, err error) {
		sql = fmt.Sprintf(findDeletedAccountSQL,
			catalog.MO_CATALOG, catalog.MO_TABLE_STATS, catalog.MO_CATALOG, catalog.MOAccountTable)

		sqlRet = d.executeSQL(ctx, sql, "clean accounts: find deleted account")
		if err = sqlRet.Error(); err != nil {
			return
		}

		if accIds, _, _, err = decodeIdsFromMoTableStatsSqlRet(ctx, sqlRet); err != nil {
			return
		}

		if len(accIds) == 0 {
			return
		}

		accStr, release := intsJoin(accIds, ",")
		defer func() {
			release()
		}()

		where := fmt.Sprintf("account_id in (%v)", accStr)

		sql = fmt.Sprintf(getDeleteFromStatsSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, where)
		sqlRet = d.executeSQL(ctx, sql, "clean accounts: clean deleted account")
		return accIds, sqlRet.Error()
	}

	cleanDatabase := func() (deleted []uint64, err error) {
		tmpStr, release := intsJoin([]uint64{specialDatabaseId, catalog.MO_CATALOG_ID}, ",")

		sql = fmt.Sprintf(findDeletedDatabaseSQL, catalog.MO_CATALOG,
			catalog.MO_TABLE_STATS, catalog.MO_CATALOG, catalog.MO_DATABASE, tmpStr)
		release()

		sqlRet = d.executeSQL(ctx, sql, "clean database: find deleted database")
		if err = sqlRet.Error(); err != nil {
			return
		}

		if _, dbIds, _, err = decodeIdsFromMoTableStatsSqlRet(ctx, sqlRet); err != nil {
			return
		}

		if len(dbIds) == 0 {
			return
		}

		where, release := constructInStmt(dbIds, "database_id")
		sql = fmt.Sprintf(getDeleteFromStatsSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, where)
		release()

		sqlRet = d.executeSQL(ctx, sql, "clean database: clean deleted database")
		return dbIds, sqlRet.Error()
	}

	cleanTable := func() (deleted []uint64, err error) {
		sql = fmt.Sprintf(findDeletedTableSQL,
			catalog.MO_CATALOG, catalog.MO_TABLE_STATS, catalog.MO_CATALOG, catalog.MO_TABLES, specialDatabaseId)

		sqlRet = d.executeSQL(ctx, sql, "clean table: find deleted table")
		if err = sqlRet.Error(); err != nil {
			return
		}

		if _, _, tblIds, err = decodeIdsFromMoTableStatsSqlRet(ctx, sqlRet); err != nil {
			return
		}

		if len(tblIds) == 0 {
			return
		}

		where, release := constructInStmt(tblIds, "table_id")
		sql = fmt.Sprintf(getDeleteFromStatsSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, where)
		release()

		sqlRet = d.executeSQL(ctx, sql, "clean table: clean deleted table")
		return tblIds, sqlRet.Error()
	}

	var (
		err1 error
		err2 error
		err3 error

		now = time.Now()

		delAcc   []uint64
		delDB    []uint64
		delTable []uint64
	)

	defer func() {
		logutil.Info(logHeader,
			zap.String("source", "gama clean deletes"),
			zap.Duration("takes", time.Since(now)),
			zap.Any("clean account err", err1),
			zap.Any("clean database err", err2),
			zap.Any("clean table err", err3),
			zap.Any("clean accounts cnt", len(delAcc)),
			zap.Any("clean database cnt", len(delDB)),
			zap.Any("clean table cnt", len(delTable)))
	}()

	delAcc, err1 = cleanAccounts()
	delDB, err2 = cleanDatabase()
	delTable, err3 = cleanTable()
}

func (d *dynamicCtx) gamaTask(
	ctx context.Context,
	service string,
	eng engine.Engine,
) {

	de := eng.(*Engine)
	var jobs sync.WaitGroup
	defer jobs.Wait()
	submit := func(fn func()) {
		jobs.Add(1)
		if err := d.gama.taskPool.Submit(func() {
			defer jobs.Done()
			fn()
		}); err != nil {
			jobs.Done()
		}
	}

	d.Lock()
	gamaDur := d.conf.CorrectionDuration
	gamaLimit := max(d.conf.GetTableListLimit/10, 8192)
	d.Unlock()

	randDuration := func(n int) time.Duration {
		rnd := rand.New(rand.NewSource(time.Now().UnixNano()))
		return gamaDur + time.Duration(rnd.Intn(1*n))*time.Minute
	}

	const baseFactory = 60
	tickerA := time.NewTicker(randDuration(baseFactory))
	tickerB := time.NewTicker(randDuration(baseFactory))
	tickerC := time.NewTicker(randDuration(baseFactory))
	defer tickerA.Stop()
	defer tickerB.Stop()
	defer tickerC.Stop()

	for {
		select {
		case <-ctx.Done():
			logutil.Info(logHeader,
				zap.String("source", "gama task exit"),
				zap.Error(ctx.Err()))
			return

		case <-tickerA.C:
			submit(func() {
				d.gamaUpdateForgotten(ctx, service, de, gamaLimit)
			})
			tickerA.Reset(randDuration(baseFactory))

		case <-d.updateForgottenQueue:
			submit(func() {
				d.gamaUpdateForgotten(ctx, service, de, gamaLimit)
			})
			tickerA.Reset(randDuration(baseFactory))

		case <-tickerB.C:
			submit(func() {
				d.gamaCleanDeletes(ctx, de)
			})
			tickerB.Reset(randDuration(baseFactory))

		case <-d.cleanDeletesQueue:
			// emergence, do clean now
			submit(func() {
				d.gamaCleanDeletes(ctx, de)
			})
			tickerB.Reset(randDuration(baseFactory))

		case <-tickerC.C:
			submit(func() {
				d.gamaInsertNewTables(ctx, service, de)
			})
			tickerC.Reset(randDuration(baseFactory))

		case <-d.insertNewTableQueue:
			submit(func() {
				d.gamaInsertNewTables(ctx, service, de)
			})
			tickerC.Reset(randDuration(baseFactory))
		}
	}
}

func (d *dynamicCtx) statsCalculateOp(
	ctx context.Context,
	service string,
	fs fileservice.FileService,
	snapshot types.TS,
	pState *logtailreplay.PartitionState,
) (sl statsList, err error) {

	if pState == nil {
		return
	}

	born := time.Now()

	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	// Use the new CalculateTableStats function in partition state
	stats, err := pState.CalculateTableStats(ctx, snapshot, fs, mp)
	if err != nil {
		return sl, err
	}

	// Convert to statsList format
	sl.stats = make(map[string]any)

	// table rows and size (already calculated in CalculateTableStats)
	sl.stats[TableStatsName[TableStatsTableRows]] = stats.TotalRows
	sl.stats[TableStatsName[TableStatsTableSize]] = math.Round(stats.TotalSize*1000) / 1000

	// object and block counts
	sl.stats[TableStatsName[TableStatsTObjectCnt]] = stats.TombstoneObjectCnt
	sl.stats[TableStatsName[TableStatsTBlockCnt]] = stats.TombstoneBlockCnt
	sl.stats[TableStatsName[TableStatsDObjectCnt]] = stats.DataObjectCnt
	sl.stats[TableStatsName[TableStatsDBlockCnt]] = stats.DataBlockCnt

	sl.took = time.Since(born)

	v2.CalculateStatsDurationHistogram.Observe(time.Since(born).Seconds())

	return sl, nil
}

func (d *dynamicCtx) getSpecialStats(
	ctx context.Context,
	service string,
	eng engine.Engine,
) (map[string]any, error) {

	var (
		err    error
		val    any
		sql    string
		stats  map[string]any
		sqlRet ie.InternalExecResult
	)

	sql = fmt.Sprintf(getSingleTableStatsForUpdateSQL,
		catalog.MO_CATALOG, catalog.MO_TABLE_STATS, specialAccountId, specialDatabaseId, specialTableId)

	sqlRet = d.executeSQL(ctx, sql, "get special stats")
	if err = sqlRet.Error(); err != nil {
		return nil, err
	}

	if sqlRet.RowCount() == 0 {
		return nil, nil
	}

	if val, err = sqlRet.Value(ctx, 0, 0); err != nil {
		return nil, err
	}

	if err = json.Unmarshal([]byte(val.(bytejson.ByteJson).String()), &stats); err != nil {
		return nil, err
	}

	return stats, nil
}

func (d *dynamicCtx) updateSpecialStatsMinimalChecked(
	ctx context.Context,
	service string,
	eng engine.Engine,
	snapshot types.TS,
	minimalChecked uint64,
) (bool, error) {

	var (
		err    error
		val    []byte
		stats  map[string]any
		sql    string
		sqlRet ie.InternalExecResult
	)

	if stats, err = d.getSpecialStats(ctx, service, eng); err != nil {
		return false, err
	}

	if stats == nil {
		stats = make(map[string]any)
	}

	stats[specialMinimalChecked] = minimalChecked
	if val, err = json.Marshal(stats); err != nil {
		return false, err
	}

	record := fmt.Sprintf("(%d,%d,%d,'%s','%s','%s','%s',%d)",
		specialAccountId, specialDatabaseId, specialTableId, "", "", string(val),
		snapshot.ToTimestamp().ToStdTime().Format("2006-01-02 15:04:05.000000"), 0)

	sql = fmt.Sprintf(bulkInsertOrUpdateStatsListSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, record)

	sqlRet = d.executeSQL(ctx, sql, "updateSpecialStatsMinimalChecked")

	return true, sqlRet.Error()
}

func (d *dynamicCtx) updateSpecialStatsStart(
	ctx context.Context,
	service string,
	eng engine.Engine,
	newStart types.TS,
	oldStart types.TS,
) (bool, error) {

	var (
		err    error
		val    []byte
		stats  map[string]any
		sql    string
		sqlRet ie.InternalExecResult
	)

	if stats, err = d.getSpecialStats(ctx, service, eng); err != nil {
		return false, err
	}

	if stats != nil && stats[specialStart] != nil {
		start := stats[specialStart].(string)
		old := oldStart.ToTimestamp().ToStdTime().Format("2006-01-02 15:04:05.000000")
		if old != start {
			logutil.Info(
				logHeader,
				zap.String("action", "update.special.stats.start"),
				zap.String("start", start),
				zap.String("last", old),
			)

			return false, nil
		}
	}

	if stats == nil {
		stats = make(map[string]any)
	}

	ns := newStart.ToTimestamp().ToStdTime().Format("2006-01-02 15:04:05.000000")
	stats[specialStart] = ns
	if val, err = json.Marshal(stats); err != nil {
		return false, err
	}

	record := fmt.Sprintf("(%d,%d,%d,'%s','%s','%s','%s',%d)",
		specialAccountId, specialDatabaseId, specialTableId, "", "", string(val), ns, 0)

	sql = fmt.Sprintf(bulkInsertOrUpdateStatsListSQL, catalog.MO_CATALOG, catalog.MO_TABLE_STATS, record)

	sqlRet = d.executeSQL(ctx, sql, "updateSpecialStatsStart")

	return true, sqlRet.Error()
}

func (d *dynamicCtx) getBetweenForChangedList(
	ctx context.Context,
	service string,
	eng engine.Engine,
) (from, to types.TS, err error) {

	defaultBetween := func() {
		from = types.TS{}
		to = types.BuildTS(time.Now().UnixNano(), 0)
	}

	var (
		stats map[string]any
	)

	stats, err = d.getSpecialStats(ctx, service, eng)

	if stats == nil || stats[specialStart] == nil {
		defaultBetween()
		return
	}

	start := stats[specialStart].(string)
	if len(start) == 0 {
		defaultBetween()
	}

	tt, err := time.Parse("2006-01-02 15:04:05.000000", start)
	if err != nil {
		return
	}

	from = types.BuildTS(tt.UnixNano(), 0)
	to = types.BuildTS(time.Now().UnixNano(), 0)

	return
}

func correctAccountForCatalogTables(
	ctx context.Context,
	eng *Engine,
	resp *cmd_util.GetChangedTableListResp,
) (err error) {

	// the TN cannot distinguish the account id if
	// a table belongs to the mo_catalog. here, correct the account id miss-matched.
	var mm []uint64
	for i := range resp.TableIds {
		if resp.DatabaseIds[i] == catalog.MO_CATALOG_ID {
			mm = append(mm, resp.TableIds[i])
		}
	}

	if len(mm) > 0 {
		tmpStr, release := intsJoin(mm, ",")
		sql := fmt.Sprintf(findAccountByTable, catalog.MO_CATALOG, catalog.MO_TABLES, tmpStr)
		release()

		sqlRet := eng.executeSQL(ctx, sql, "correct account for catalog tables")
		if err = sqlRet.Error(); err != nil {
			return
		}

		var (
			val any
		)

		for i := range sqlRet.RowCount() {
			if val, err = sqlRet.Value(ctx, i, 1); err != nil {
				return
			}

			tid := val.(uint64)
			idx := slices.Index(resp.TableIds, tid)

			if val, err = sqlRet.Value(ctx, i, 0); err != nil {
				return
			}

			aid := uint64(val.(uint32))

			resp.AccIds[idx] = aid
		}
	}

	return nil
}

func GetChangedTableList(
	ctx context.Context,
	service string,
	eng engine.Engine,
	accs []uint64,
	dbs []uint64,
	tbls []uint64,
	ts []timestamp.Timestamp,
	to *types.TS,
	minTS *types.TS,
	typ cmd_util.ChangedListType,
	forEachTable func(
		accountID int64,
		databaseID int64,
		tableID int64,
		tableName string,
		dbName string,
		relKind string,
		pkSequence int,
		snapshot types.TS,
	),
	handleFn func(
		ctx context.Context,
		meta txn.TxnMeta,
		req *cmd_util.GetChangedTableListReq,
		resp *cmd_util.GetChangedTableListResp,
	) (func(), error),
) (err error) {
	pairs := make([]tablePair, 0, len(accs))
	err = getChangedTableList(ctx, service, eng, accs, dbs, tbls, ts, &pairs, to, minTS, typ, handleFn)
	if err != nil {
		return
	}
	for _, tbl := range pairs {
		forEachTable(tbl.acc, tbl.db, tbl.tbl, tbl.tblName, tbl.dbName, tbl.relKind, tbl.pkSequence, tbl.snapshot)
	}
	return
}

func getChangedTableList(
	ctx context.Context,
	service string,
	eng engine.Engine,
	accs []uint64,
	dbs []uint64,
	tbls []uint64,
	ts []timestamp.Timestamp,
	pairs *[]tablePair,
	to *types.TS,
	minTS *types.TS,
	typ cmd_util.ChangedListType,
	handleFn func(
		ctx context.Context,
		meta txn.TxnMeta,
		req *cmd_util.GetChangedTableListReq,
		resp *cmd_util.GetChangedTableListResp,
	) (func(), error),
) (err error) {
	resp, nullTS, err := requestChangedTables(ctx, eng, accs, dbs, tbls, ts, to, minTS, typ, handleFn)
	if err != nil {
		return
	}

	found, err := buildChangedTablePairs(ctx, eng, nullTS, *to)
	if err != nil {
		return err
	}
	*pairs = append(*pairs, found...)

	// a table in the response means there exists updates,
	// need calculate the size/rows...
	if found, err = buildTablePairs(ctx, eng, resp.AccIds, resp.DatabaseIds, resp.TableIds, *to, false); err != nil {
		return err
	}
	*pairs = append(*pairs, found...)
	return
}

// requestChangedTables asks the TN which tables changed. nullTS are the tables of
// the request without a timestamp, which it does not send to the TN.
func requestChangedTables(
	ctx context.Context,
	eng engine.Engine,
	accs []uint64,
	dbs []uint64,
	tbls []uint64,
	ts []timestamp.Timestamp,
	to *types.TS,
	minTS *types.TS,
	typ cmd_util.ChangedListType,
	handleFn func(
		ctx context.Context,
		meta txn.TxnMeta,
		req *cmd_util.GetChangedTableListReq,
		resp *cmd_util.GetChangedTableListResp,
	) (func(), error),
) (resp *cmd_util.GetChangedTableListResp, nullTS []changedTable, err error) {

	req := &cmd_util.GetChangedTableListReq{
		Type: typ,
	}

	whichTN := func(string) ([]uint64, error) { return nil, nil }
	payload := func(tnShardID uint64, parameter string, proc *process.Process) ([]byte, error) {
		if typ == cmd_util.CollectChanged {
			req.TS = append(req.TS, &ts[0])
			req.TS = append(req.TS, &ts[1])
		} else {
			for i := range tbls {
				if ts[i].IsEmpty() {
					// no need to query tn
					nullTS = append(nullTS, changedTable{accs[i], dbs[i], tbls[i]})
				} else {
					req.AccIds = append(req.AccIds, accs[i])
					req.DatabaseIds = append(req.DatabaseIds, dbs[i])
					req.TableIds = append(req.TableIds, tbls[i])
					req.TS = append(req.TS, &ts[i])
				}
			}
		}

		return req.Marshal()
	}

	responseUnmarshaler := func(payload []byte) (any, error) {
		list := &cmd_util.GetChangedTableListResp{}
		if err = list.Unmarshal(payload); err != nil {
			return nil, err
		}
		return list, nil
	}

	var (
		newCtx = ctx
		cancel context.CancelFunc
	)

	if _, ok := ctx.Deadline(); !ok {
		newCtx, cancel = context.WithTimeout(ctx, time.Minute*2)
		defer cancel()
	}

	de := eng.(*Engine)
	txnOperator, err := de.cli.New(newCtx, timestamp.Timestamp{})
	if err != nil {
		return
	}

	defer func() {
		if err != nil {
			txnOperator.Rollback(newCtx)
		} else {
			err = txnOperator.Commit(newCtx)
		}
	}()

	proc := process.NewTopProcess(
		newCtx,
		de.mp, de.cli, txnOperator,
		de.fs, de.ls,
		de.qc, de.hakeeper,
		de.us, nil, nil,
	)

	if handleFn != nil {
		resp = &cmd_util.GetChangedTableListResp{}
		payload(0, "", proc)
		handleFn(ctx, txn.TxnMeta{}, req, resp)
	} else {

		handler := ctl.GetTNHandlerFunc(api.OpCode_OpGetChangedTableList, whichTN, payload, responseUnmarshaler)
		ret, err := handler(proc, "DN", "", ctl.MoCtlTNCmdSender)
		if err != nil {
			return nil, nil, err
		}
		response, err := ctl.GetFirstTNResponse(ctx, ret)
		if err != nil {
			return nil, nil, err
		}
		resp = response.(*cmd_util.GetChangedTableListResp)
	}

	//if resp.Newest == nil {
	//	*to = types.BuildTS(time.Now().UnixNano(), 0)
	//} else {
	//	*to = types.TimestampToTS(*resp.Newest)
	//}
	*to = types.TimestampToTS(txnOperator.SnapshotTS())
	if resp.Oldest != nil {
		*minTS = types.TimestampToTS(*resp.Oldest)
	}

	if err = correctAccountForCatalogTables(ctx, eng.(*Engine), resp); err != nil {
		return
	}

	return
}

func subscribeTable(
	ctx context.Context,
	service string,
	eng engine.Engine,
	tbl tablePair,
) (pState *logtailreplay.PartitionState, err error) {

	txnTbl := txnTable{}
	txnTbl.tableId = uint64(tbl.tbl)
	txnTbl.tableName = tbl.tblName
	txnTbl.accountId = uint32(tbl.acc)
	txnTbl.db = &txnDatabase{
		databaseId:   uint64(tbl.db),
		databaseName: tbl.dbName,
	}

	txnTbl.fake = true
	txnTbl.eng = eng
	txnTbl.relKind = tbl.relKind
	txnTbl.primarySeqnum = tbl.pkSequence

	e := eng.(*Engine)

	if pState, err = e.PushClient().subscribeForJob(
		ctx,
		uint64(txnTbl.accountId),
		txnTbl.tableId,
		txnTbl.tableName,
		txnTbl.db.databaseId,
		txnTbl.db.databaseName); err != nil {
		return nil, err
	}

	return pState, nil
}

func (d *dynamicCtx) bulkUpdateTableStatsList(
	ctx context.Context,
	service string,
	bat *sync.Map,
) (err error) {
	var (
		val  []byte
		vals []string
		tbls []tablePair

		now = time.Now()
	)

	defer func() {
		for i := range tbls {
			tbls[i].Done(err)
		}

		if len(tbls) > 0 {
			v2.BulkUpdateStatsCountingHistogram.Observe(float64(len(tbls)))
			v2.BulkUpdateStatsDurationHistogram.Observe(time.Since(now).Seconds())
		}
	}()

	bat.Range(func(key, value any) bool {
		tbl := key.(tablePair)
		sl := value.(statsList)

		if sl.stats == nil {
			return true
		}

		tbls = append(tbls, tbl)

		if val, err = json.Marshal(sl.stats); err != nil {
			return false
		}

		vals = append(vals, fmt.Sprintf("(%d,%d,%d,'%s','%s','%s','%s',%d)",
			tbl.acc, tbl.db, tbl.tbl,
			tbl.dbName, tbl.tblName,
			string(val),
			tbl.snapshot.ToTimestamp().
				ToStdTime().
				Format("2006-01-02 15:04:05.000000"),
			sl.took.Microseconds()))

		return true
	})

	if len(vals) == 0 {
		return
	}

	sql := fmt.Sprintf(bulkInsertOrUpdateStatsListSQL,
		catalog.MO_CATALOG, catalog.MO_TABLE_STATS,
		strings.Join(vals, ","))

	ret := d.executeSQL(ctx, sql, "bulk update table stats")
	return ret.Error()
}

func (d *dynamicCtx) bulkUpdateTableOnlyTS(
	ctx context.Context,
	service string,
	tbls []tablePair,
) {

	if len(tbls) == 0 {
		return
	}

	var (
		vals = make([]string, 0, len(tbls))
		now  = time.Now()
	)

	defer func() {
		v2.BulkUpdateOnlyTSCountingHistogram.Observe(float64(len(tbls)))
		v2.BulkUpdateOnlyTSDurationHistogram.Observe(time.Since(now).Seconds())
	}()

	for i := range tbls {
		vals = append(vals, fmt.Sprintf("(%d,%d,%d,'%s','%s','{}','%s',0)",
			tbls[i].acc, tbls[i].db, tbls[i].tbl,
			tbls[i].dbName, tbls[i].tblName,
			tbls[i].snapshot.ToTimestamp().
				ToStdTime().
				Format("2006-01-02 15:04:05.000000")))
	}

	sql := fmt.Sprintf(bulkInsertOrUpdateOnlyTSSQL,
		catalog.MO_CATALOG, catalog.MO_TABLE_STATS,
		strings.Join(vals, ","))

	ret := d.executeSQL(ctx, sql, "bulk update only ts")

	var err error
	if ret != nil {
		err = ret.Error()
	}

	for i := range tbls {
		tbls[i].Done(err)
	}
}
