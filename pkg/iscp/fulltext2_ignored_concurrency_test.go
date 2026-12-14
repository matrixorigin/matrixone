// Copyright 2026 Matrix Origin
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

package iscp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// The harness simulates writes in the coordinator, so no transaction RPC should run.
type raceTxnSender struct{}

func (raceTxnSender) Send(context.Context, []txn.TxnRequest) (*rpc.SendResult, error) {
	return nil, errors.New("unexpected transaction RPC in FULLTEXT2 concurrency harness")
}

func (raceTxnSender) Close() error { return nil }

type raceResource int

const (
	resStore raceResource = iota + 1
	resIgnored
	resMoIndexes
)

type raceLockMode int

const (
	raceLockShared raceLockMode = iota + 1
	raceLockExclusive
)

type mvccIgnoredRow struct {
	pk       string
	code     int32
	reason   string
	commitTS uint64
}

type mvccLimitVersion struct {
	limit    int64
	commitTS uint64
}

type lockTableState struct {
	holders         map[uint64]raceLockMode
	committedAt     uint64
	tableDefChanged uint64
}

type raceTxn struct {
	id               uint64
	name             string
	snapshotTS       uint64
	planSnapshotTS   uint64
	lockOrder        []raceResource
	held             map[raceResource]raceLockMode
	defChangedOn     map[raceResource]bool
	pendingIgnored   []mvccIgnoredRow
	pendingLimit     *int64
	pendingWatermark bool
	closed           bool
}

// ignoredMergeCoord is a deterministic MVCC + pessimistic-RC lock coordinator
// modeling the exact interaction between ALTER REINDEX MERGE and RunFulltext2's
// flush transaction on (storeDef, ignoredDef, mo_catalog.mo_indexes).
type ignoredMergeCoord struct {
	mu               sync.Mutex
	cond             *sync.Cond
	nextTxnID        uint64
	clock            uint64
	locks            map[raceResource]*lockTableState
	ignoredHistory   []mvccIgnoredRow
	limitHistory     []mvccLimitVersion
	watermarkCommits int

	onBlocked func(txnName string, res raceResource)
}

func newIgnoredMergeCoord(initialLimit int64) *ignoredMergeCoord {
	c := &ignoredMergeCoord{
		clock: 1,
		locks: map[raceResource]*lockTableState{
			resStore:     {holders: make(map[uint64]raceLockMode)},
			resIgnored:   {holders: make(map[uint64]raceLockMode)},
			resMoIndexes: {holders: make(map[uint64]raceLockMode)},
		},
		limitHistory: []mvccLimitVersion{{limit: initialLimit, commitTS: 1}},
	}
	c.cond = sync.NewCond(&c.mu)
	return c
}

func (c *ignoredMergeCoord) begin(name string) *raceTxn {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextTxnID++
	return &raceTxn{
		id:             c.nextTxnID,
		name:           name,
		snapshotTS:     c.clock,
		planSnapshotTS: c.clock,
		held:           make(map[raceResource]raceLockMode),
		defChangedOn:   make(map[raceResource]bool),
	}
}

func (c *ignoredMergeCoord) acquireLock(ctx context.Context, tx *raceTxn, res raceResource, mode raceLockMode, defChanged bool) (bool, uint64, uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if prev, ok := tx.held[res]; ok && (prev == raceLockExclusive || prev == mode) {
		if defChanged {
			tx.defChangedOn[res] = true
		}
		st := c.locks[res]
		return false, st.committedAt, st.tableDefChanged, nil
	}

	// Enforce strict lock-order invariant: both DDL and ISCP must lock ignoredDef
	// before mo_indexes so they can never deadlock.
	if res == resMoIndexes {
		if _, hasIgnored := tx.held[resIgnored]; !hasIgnored {
			return false, 0, 0, moerr.NewInternalErrorNoCtxf("lock order violation in %s: acquired mo_indexes before ignored table", tx.name)
		}
	}

	st := c.locks[res]
	stopWake := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.cond.Broadcast()
		c.mu.Unlock()
	})
	defer stopWake()

	conflict := false
	notified := false
	for !c.compatibleLocked(st, tx.id, mode) {
		if ctx.Err() != nil {
			return false, 0, 0, ctx.Err()
		}
		conflict = true
		if !notified && c.onBlocked != nil {
			notified = true
			cb := c.onBlocked
			c.mu.Unlock()
			cb(tx.name, res)
			c.mu.Lock()
			continue
		}
		c.cond.Wait()
	}
	st.holders[tx.id] = mode
	tx.held[res] = mode
	tx.lockOrder = append(tx.lockOrder, res)
	if defChanged {
		tx.defChangedOn[res] = true
	}
	return conflict, st.committedAt, st.tableDefChanged, nil
}

func (c *ignoredMergeCoord) compatibleLocked(st *lockTableState, txnID uint64, want raceLockMode) bool {
	for holder, mode := range st.holders {
		if holder == txnID {
			continue
		}
		if want == raceLockExclusive || mode == raceLockExclusive {
			return false
		}
	}
	return true
}

// lockTableForSnapshotRefresh models lockop.LockTableForSnapshotRefreshWithContext
// in pessimistic RC mode: acquires an exclusive table lock and advances the txn's
// RC snapshot past any commit on that table (even when no conflict occurred).
func (c *ignoredMergeCoord) lockTableForSnapshotRefresh(ctx context.Context, tx *raceTxn, res raceResource, defChanged bool) error {
	_, committedAt, tableDefChanged, err := c.acquireLock(ctx, tx, res, raceLockExclusive, defChanged)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if tableDefChanged > tx.planSnapshotTS {
		tx.snapshotTS = max(tx.snapshotTS, tableDefChanged)
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	if tx.snapshotTS < committedAt {
		tx.snapshotTS = committedAt
	}
	return nil
}

// writeIgnoredRow models REPLACE INTO ignoredDef in an ISCP flush transaction.
func (c *ignoredMergeCoord) writeIgnoredRow(ctx context.Context, tx *raceTxn, pk string, code int32, reason string) error {
	_, _, tableDefChanged, err := c.acquireLock(ctx, tx, resIgnored, raceLockExclusive, false)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if tableDefChanged > tx.planSnapshotTS {
		return moerr.NewTxnNeedRetryWithDefChanged(ctx)
	}
	tx.pendingIgnored = append(tx.pendingIgnored, mvccIgnoredRow{pk: pk, code: code, reason: reason})
	return nil
}

// updateMoIndexesLimit models DDL's UPDATE mo_catalog.mo_indexes SET algo_params = ...
func (c *ignoredMergeCoord) updateMoIndexesLimit(ctx context.Context, tx *raceTxn, limit int64) error {
	_, _, _, err := c.acquireLock(ctx, tx, resMoIndexes, raceLockExclusive, false)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v := limit
	tx.pendingLimit = &v
	return nil
}

// readMoIndexesLimitForShare models ISCP's SELECT algo_params FROM mo_catalog.mo_indexes ... LOCK IN SHARE MODE.
func (c *ignoredMergeCoord) readMoIndexesLimitForShare(ctx context.Context, tx *raceTxn) (int64, error) {
	_, committedAt, _, err := c.acquireLock(ctx, tx, resMoIndexes, raceLockShared, false)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// Mirror lockop's RC row-lock check: if the row changed after this txn's
	// snapshot, signal ErrTxnNeedRetry so the multi-statement flush rolls back
	// and replays cleanly instead of deciding against a stale snapshot.
	if committedAt > tx.snapshotTS {
		return 0, moerr.NewTxnNeedRetry(ctx)
	}
	var limit int64
	for _, ver := range c.limitHistory {
		if ver.commitTS <= tx.snapshotTS {
			limit = ver.limit
		}
	}
	if tx.pendingLimit != nil {
		limit = *tx.pendingLimit
	}
	return limit, nil
}

func (c *ignoredMergeCoord) visibleIgnoredRows(tx *raceTxn) []mvccIgnoredRow {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]mvccIgnoredRow, 0, len(c.ignoredHistory)+len(tx.pendingIgnored))
	for _, r := range c.ignoredHistory {
		if r.commitTS <= tx.snapshotTS {
			out = append(out, r)
		}
	}
	out = append(out, tx.pendingIgnored...)
	return out
}

func (c *ignoredMergeCoord) commit(tx *raceTxn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx.closed {
		return
	}
	tx.closed = true
	c.clock++
	ts := c.clock
	if len(tx.pendingIgnored) > 0 {
		for _, r := range tx.pendingIgnored {
			r.commitTS = ts
			c.ignoredHistory = append(c.ignoredHistory, r)
		}
		c.locks[resIgnored].committedAt = ts
	}
	if tx.pendingLimit != nil {
		c.limitHistory = append(c.limitHistory, mvccLimitVersion{limit: *tx.pendingLimit, commitTS: ts})
		c.locks[resMoIndexes].committedAt = ts
	}
	if tx.pendingWatermark {
		c.watermarkCommits++
	}
	for res := range tx.held {
		st := c.locks[res]
		if tx.defChangedOn[res] {
			st.tableDefChanged = ts
		}
		delete(st.holders, tx.id)
	}
	c.cond.Broadcast()
}

func (c *ignoredMergeCoord) rollback(tx *raceTxn) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if tx.closed {
		return
	}
	tx.closed = true
	tx.pendingIgnored = nil
	tx.pendingLimit = nil
	tx.pendingWatermark = false
	for res := range tx.held {
		delete(c.locks[res].holders, tx.id)
	}
	c.cond.Broadcast()
}

func (c *ignoredMergeCoord) committedState() (ignoredCount int, maxBadRecords int64, watermarks int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.ignoredHistory), c.limitHistory[len(c.limitHistory)-1].limit, c.watermarkCommits
}

type raceCoordSQLExecutor struct {
	mp *mpool.MPool
}

func (e *raceCoordSQLExecutor) Exec(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
	if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sql)), "SELECT GREATEST") {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), e.mp)
		if err := vector.AppendFixed[int64](bat.Vecs[0], int64(1), false, e.mp); err != nil {
			return executor.Result{}, err
		}
		bat.SetRowCount(1)
		return executor.Result{Mp: e.mp, Batches: []*batch.Batch{bat}}, nil
	}
	return executor.Result{}, nil
}

func (e *raceCoordSQLExecutor) ExecTxn(_ context.Context, _ func(executor.TxnExecutor) error, _ executor.Options) error {
	return nil
}

type raceDataRetriever struct {
	mu    sync.Mutex
	coord *ignoredMergeCoord
	txnOf func(client.TxnOperator) *raceTxn
	toTS  types.TS
	err   error
}

func (r *raceDataRetriever) Next() *ISCPData      { return nil }
func (r *raceDataRetriever) Close()               {}
func (r *raceDataRetriever) GetAccountID() uint32 { return 0 }
func (r *raceDataRetriever) GetTableID() uint64   { return 1003 }
func (r *raceDataRetriever) GetDataType() int8    { return ISCPDataType_Tail }
func (r *raceDataRetriever) GetToTS() types.TS    { return r.toTS }
func (r *raceDataRetriever) SetError(err error)   { r.mu.Lock(); r.err = err; r.mu.Unlock() }
func (r *raceDataRetriever) UpdateWatermark(_ context.Context, _ string, txnOp client.TxnOperator) error {
	tx := r.txnOf(txnOp)
	tx.pendingWatermark = true
	return nil
}

type raceDDLCompileCtx struct {
	compileplugin.CompileContext
	t       *testing.T
	mp      *mpool.MPool
	coord   *ignoredMergeCoord
	tx      *raceTxn
	origTbl *plan.TableDef
}

func (c *raceDDLCompileCtx) OriginalTableDef() *plan.TableDef { return c.origTbl }

func (c *raceDDLCompileCtx) RunSqlWithResult(sql string) (executor.Result, error) {
	rows := c.coord.visibleIgnoredRows(c.tx)
	if strings.HasPrefix(sql, "SELECT COUNT(*)") {
		bat := batch.NewWithSize(1)
		bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), c.mp)
		require.NoError(c.t, vector.AppendFixed(bat.Vecs[0], int64(len(rows)), false, c.mp))
		bat.SetRowCount(1)
		return executor.Result{Mp: c.mp, Batches: []*batch.Batch{bat}}, nil
	}
	require.NotEmpty(c.t, rows, "sample query must only run when ignored rows exist")
	sample := rows[0]
	bat := batch.NewWithSize(3)
	bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), c.mp)
	bat.Vecs[1] = vector.NewVec(types.T_int32.ToType(), c.mp)
	bat.Vecs[2] = vector.NewVec(types.T_varchar.ToType(), c.mp)
	require.NoError(c.t, vector.AppendBytes(bat.Vecs[0], []byte(sample.pk), false, c.mp))
	require.NoError(c.t, vector.AppendFixed(bat.Vecs[1], sample.code, false, c.mp))
	require.NoError(c.t, vector.AppendBytes(bat.Vecs[2], []byte(sample.reason), sample.reason == "", c.mp))
	bat.SetRowCount(1)
	return executor.Result{Mp: c.mp, Batches: []*batch.Batch{bat}}, nil
}

// TestFulltext2MergeAndISCPConcurrency deterministically verifies the transactional
// serialization and re-read protocol between ALTER REINDEX MERGE (lowering
// max_bad_records) and an in-flight RunFulltext2 ISCP consumer across all three
// outcomes: ISCP commits first, MERGE commits first, and DDL rolls back.
func TestFulltext2MergeAndISCPConcurrency(t *testing.T) {
	const phaseWait = 5 * time.Second

	defaultRuntime := moruntime.ServiceRuntime("")
	t.Cleanup(func() {
		require.Same(t, defaultRuntime, moruntime.ServiceRuntime(""), "default runtime was replaced")
	})

	waitSignal := func(t *testing.T, ctx context.Context, ch <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("context ended waiting for %s: %v", label, ctx.Err())
		case <-time.After(phaseWait):
			t.Fatalf("timed out waiting for %s", label)
		}
	}

	newHarness := func(t *testing.T, initialLimit int64) (
		*ignoredMergeCoord,
		*plan.TableDef,
		func(ctx context.Context, preBegin, afterWriteIgnored, beforeCommit func()) (*IndexConsumer, <-chan error),
		func(ctx context.Context, newLimit int64, afterBegin, afterLockIgnored, afterUpdateMoIndexes func() error) error,
		*sync.WaitGroup,
	) {
		coord := newIgnoredMergeCoord(initialLimit)
		mp := mpool.MustNewZero()
		serviceID := fmt.Sprintf("ft2-merge-race-%d", time.Now().UnixNano())
		rt := moruntime.NewRuntime(metadata.ServiceType_CN, serviceID, zap.NewNop(),
			moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, 0)))
		exec := &raceCoordSQLExecutor{mp: mp}
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
		moruntime.SetupServiceBasedRuntime(serviceID, rt)
		t.Cleanup(func() {
			rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
			require.True(t, moruntime.CompareAndDeleteServiceBasedRuntime(serviceID, rt))
		})
		tc := client.NewTxnClient(serviceID, raceTxnSender{})
		t.Cleanup(func() { require.NoError(t, tc.Close()) })
		tc.Resume()

		var txnMu sync.Mutex
		txnMap := make(map[client.TxnOperator]*raceTxn)
		registerTxn := func(op client.TxnOperator, tx *raceTxn) {
			txnMu.Lock()
			txnMap[op] = tx
			txnMu.Unlock()
		}
		lookupTxn := func(op client.TxnOperator) *raceTxn {
			txnMu.Lock()
			defer txnMu.Unlock()
			return txnMap[op]
		}

		var hookMu sync.Mutex
		var onAfterWriteIgnored func()

		oldExec := ExecWithResult
		ExecWithResult = func(ctx context.Context, sql string, _ string, txnOp client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
			tx := lookupTxn(txnOp)
			require.NotNil(t, tx, "unexpected SQL without registered raceTxn: %s", sql)
			switch {
			case strings.HasPrefix(sql, "REPLACE INTO `db`.`__mo_ign`"):
				if err := coord.writeIgnoredRow(ctx, tx, "2", int32(moerr.ErrIndexInvalidJSON), "invalid JSON"); err != nil {
					return executor.Result{}, err
				}
				hookMu.Lock()
				cb := onAfterWriteIgnored
				hookMu.Unlock()
				if cb != nil {
					cb()
				}
				return executor.Result{}, nil
			case strings.HasPrefix(sql, "SELECT COUNT(*) FROM `db`.`__mo_ign`"):
				rows := coord.visibleIgnoredRows(tx)
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), mp)
				require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(len(rows)), false, mp))
				bat.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
			case strings.HasPrefix(sql, "SELECT `algo_params` FROM `mo_catalog`.`mo_indexes`"):
				require.Contains(t, sql, "LOCK IN SHARE MODE")
				require.Contains(t, sql, "`table_id` = 1003")
				require.Contains(t, sql, "`name` = 'ix'")
				require.Contains(t, sql, "`algo_table_type` = 'ignored'")
				limit, err := coord.readMoIndexesLimitForShare(ctx, tx)
				if err != nil {
					return executor.Result{}, err
				}
				bat := batch.NewWithSize(1)
				bat.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), mp)
				params := fmt.Sprintf(`{"parser":"json_value","max_bad_records":"%d"}`, limit)
				require.NoError(t, vector.AppendBytes(bat.Vecs[0], []byte(params), false, mp))
				bat.SetRowCount(1)
				return executor.Result{Mp: mp, Batches: []*batch.Batch{bat}}, nil
			default:
				return executor.Result{}, fmt.Errorf("unexpected SQL in race harness: %s", sql)
			}
		}
		t.Cleanup(func() { ExecWithResult = oldExec })

		var runMu sync.Mutex
		var onPreBegin, onBeforeCommit func()
		oldRunTxn := runTxnWithSqlContext
		ctrl := gomock.NewController(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().LatestLogtailAppliedTime().Return(timestamp.Timestamp{}).AnyTimes()
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		runTxnWithSqlContext = func(
			ctx context.Context,
			_ engine.Engine,
			_ client.TxnClient,
			cnUUID string,
			accountID uint32,
			duration time.Duration,
			resolveVars func(string, bool, bool) (any, error),
			cbdata any,
			f func(*sqlexec.SqlProcess, any) error,
			opts ...client.TxnOption,
		) error {
			runMu.Lock()
			pre, preCommit := onPreBegin, onBeforeCommit
			runMu.Unlock()
			if pre != nil {
				pre()
			}
			tx := coord.begin("iscp")
			// Seed the defaults of an optimistic SI CN. The consumer must
			// override them before the transaction sees any writes.
			defaults := make([]client.TxnOption, 0, 2+len(opts))
			defaults = append(defaults,
				client.WithTxnMode(txn.TxnMode_Optimistic),
				client.WithTxnIsolation(txn.TxnIsolation_SI),
			)
			options := append(defaults, opts...)
			err := sqlexec.RunTxnWithSqlContext(ctx, eng, tc, cnUUID, accountID, duration, resolveVars, cbdata,
				func(sqlproc *sqlexec.SqlProcess, data any) error {
					txnOp := sqlproc.SqlCtx.Txn()
					meta := txnOp.Txn()
					if !meta.IsPessimistic() || meta.Isolation != txn.TxnIsolation_RC {
						return fmt.Errorf("ignored-row flush requires pessimistic RC, got %s/%s", meta.Mode, meta.Isolation)
					}
					registerTxn(txnOp, tx)
					if err := f(sqlproc, data); err != nil {
						return err
					}
					if preCommit != nil {
						preCommit()
					}
					return nil
				}, options...)
			if err != nil {
				coord.rollback(tx)
				return err
			}
			coord.commit(tx)
			return nil
		}
		t.Cleanup(func() { runTxnWithSqlContext = oldRunTxn })

		params := fmt.Sprintf(`{"parser":"json_value","max_bad_records":"%d"}`, initialLimit)
		tableDef := &plan.TableDef{
			TblId:         1003,
			Name:          "t",
			Name2ColIndex: map[string]int32{"id": 0, "v": 1},
			Cols: []*plan.ColDef{
				{Name: "id", Typ: plan.Type{Id: int32(types.T_int64)}},
				{Name: "v", Typ: plan.Type{Id: int32(types.T_text)}},
			},
			Pkey: &plan.PrimaryKeyDef{PkeyColName: "id", Names: []string{"id"}},
			Indexes: []*plan.IndexDef{
				{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.FullText2Index_TblType_Storage, IndexTableName: "__mo_store", Parts: []string{"v"}, IndexAlgoParams: params},
				{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.FullText2Index_TblType_Metadata, IndexTableName: "__mo_meta", Parts: []string{"v"}, IndexAlgoParams: params},
				{IndexName: "ix", TableExist: true, IndexAlgo: catalog.MoIndexFullText2Algo.ToString(), IndexAlgoTableType: catalog.IndexIgnored_TblType, IndexTableName: "__mo_ign", Parts: []string{"v"}, IndexAlgoParams: params},
			},
		}

		var wg sync.WaitGroup
		startISCP := func(ctx context.Context, preBegin, afterWriteIgnored, beforeCommit func()) (*IndexConsumer, <-chan error) {
			runMu.Lock()
			onPreBegin = preBegin
			onBeforeCommit = beforeCommit
			runMu.Unlock()
			hookMu.Lock()
			onAfterWriteIgnored = afterWriteIgnored
			hookMu.Unlock()

			// Capture the index's current committed limit into the iteration's
			// ignoredRows tracker, just as iteration.go does at iteration start.
			_, curLimit, _ := coord.committedState()
			curParams := fmt.Sprintf(`{"parser":"json_value","max_bad_records":"%d"}`, curLimit)
			iterDefs := make([]*plan.IndexDef, len(tableDef.Indexes))
			for i, d := range tableDef.Indexes {
				cp := *d
				cp.IndexAlgoParams = curParams
				iterDefs[i] = &cp
			}
			wr, err := NewFulltext2SqlWriter(catalog.MoIndexFullText2Algo.ToString(), JobID{}, &ConsumerInfo{DBName: "db", IndexName: "ix"}, tableDef, iterDefs)
			require.NoError(t, err)
			g, err := newIgnoredRows("db", tableDef, iterDefs)
			require.NoError(t, err)
			wr.(ignoredRowWriter).setIgnored(g)
			g.setTs(types.BuildTS(10, 0))

			// Buffer one invalid JSON row under the iteration's captured limit.
			require.NoError(t, wr.Insert(ctx, []any{int64(2), []byte("{bad")}))
			require.Equal(t, int64(1), g.count)

			c := &IndexConsumer{
				cnUUID:       serviceID,
				info:         &ConsumerInfo{DBName: "db", IndexName: "ix"},
				sqlWriter:    wr,
				sqlBufSendCh: make(chan []byte),
				algo:         catalog.MoIndexFullText2Algo.ToString(),
				ignored:      g,
			}
			close(c.sqlBufSendCh)

			ret := &raceDataRetriever{coord: coord, txnOf: lookupTxn, toTS: types.BuildTS(10, 0)}
			errch := make(chan error, 2)
			done := make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				RunFulltext2(c, ctx, errch, ret)
				select {
				case e := <-errch:
					done <- e
				default:
					done <- nil
				}
			}()
			return c, done
		}

		runDDLMerge := func(ctx context.Context, newLimit int64, afterBegin, afterLockIgnored, afterUpdateMoIndexes func() error) error {
			tx := coord.begin("ddl-merge")
			committed := false
			defer func() {
				if !committed {
					coord.rollback(tx)
				}
			}()
			if afterBegin != nil {
				if err := afterBegin(); err != nil {
					return err
				}
			}
			if _, _, _, err := coord.acquireLock(ctx, tx, resStore, raceLockExclusive, true); err != nil {
				return err
			}
			if err := coord.lockTableForSnapshotRefresh(ctx, tx, resIgnored, true); err != nil {
				return err
			}
			if afterLockIgnored != nil {
				if err := afterLockIgnored(); err != nil {
					return err
				}
			}
			if err := coord.updateMoIndexesLimit(ctx, tx, newLimit); err != nil {
				return err
			}
			if afterUpdateMoIndexes != nil {
				if err := afterUpdateMoIndexes(); err != nil {
					return err
				}
			}
			ddlIgnoredDef := &plan.IndexDef{
				IndexName:          "ix",
				IndexTableName:     "__mo_ign",
				IndexAlgoTableType: catalog.IndexIgnored_TblType,
				IndexAlgoParams:    fmt.Sprintf(`{"parser":"json_value","max_bad_records":"%d"}`, newLimit),
			}
			cctx := &raceDDLCompileCtx{t: t, mp: mp, coord: coord, tx: tx, origTbl: tableDef}
			if err := compileplugin.CheckIgnoredRowLimit(cctx, ddlIgnoredDef, "db"); err != nil {
				return err
			}
			coord.commit(tx)
			committed = true
			return nil
		}

		t.Cleanup(func() { wg.Wait() })
		return coord, tableDef, startISCP, runDDLMerge, &wg
	}

	t.Run("ISCP commits first while MERGE waits on ignored table", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		coord, _, startISCP, runDDLMerge, wg := newHarness(t, 2)
		iscpLockedIgnored := make(chan struct{})
		releaseISCP := make(chan struct{})
		var releaseOnce sync.Once
		doReleaseISCP := func() { releaseOnce.Do(func() { close(releaseISCP) }) }
		ddlBlockedOnIgnored := make(chan struct{})
		var blockedOnce sync.Once
		coord.onBlocked = func(txnName string, res raceResource) {
			if txnName == "ddl-merge" && res == resIgnored {
				blockedOnce.Do(func() { close(ddlBlockedOnIgnored) })
			}
		}

		t.Cleanup(func() {
			doReleaseISCP()
			cancel()
			wg.Wait()
		})

		_, iscpDone := startISCP(ctx, nil, func() {
			close(iscpLockedIgnored)
			waitSignal(t, ctx, releaseISCP, "release ISCP")
		}, nil)

		waitSignal(t, ctx, iscpLockedIgnored, "ISCP writes and locks ignored table")

		ddlDone := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ddlDone <- runDDLMerge(ctx, 0, nil, nil, nil)
		}()

		waitSignal(t, ctx, ddlBlockedOnIgnored, "DDL blocks on ignored table lock")
		doReleaseISCP()

		require.NoError(t, <-iscpDone)
		ddlErr := <-ddlDone
		require.True(t, moerr.IsMoErrCode(ddlErr, moerr.ErrIndexTooManyBadRecords), "%v", ddlErr)
		require.ErrorContains(t, ddlErr, "max_bad_records = 0 rows; row 2: invalid JSON")

		ignCount, maxBad, watermarks := coord.committedState()
		require.Equal(t, 1, ignCount)
		require.Equal(t, int64(2), maxBad, "DDL rolled back its mo_indexes change")
		require.Equal(t, 1, watermarks)
	})

	t.Run("ISCP commits first after MERGE began but before MERGE locks ignored table", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		coord, _, startISCP, runDDLMerge, wg := newHarness(t, 2)
		ddlBegan := make(chan struct{})
		iscpCommitted := make(chan struct{})
		var releaseOnce sync.Once
		doReleaseDDL := func() { releaseOnce.Do(func() { close(iscpCommitted) }) }

		t.Cleanup(func() {
			doReleaseDDL()
			cancel()
			wg.Wait()
		})

		ddlDone := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ddlDone <- runDDLMerge(ctx, 0, func() error {
				close(ddlBegan)
				waitSignal(t, ctx, iscpCommitted, "ISCP commit before DDL locks ignored table")
				return nil
			}, nil, nil)
		}()

		waitSignal(t, ctx, ddlBegan, "DDL began with older RC snapshot")
		_, iscpDone := startISCP(ctx, nil, nil, nil)
		require.NoError(t, <-iscpDone)
		doReleaseDDL()

		// No lock conflict occurred on ignoredDef, yet LockTableForSnapshotRefresh
		// must advance DDL's RC snapshot past ISCP's commit so CheckIgnoredRowLimit
		// sees the newly committed bad row and rolls back with 20349.
		ddlErr := <-ddlDone
		require.True(t, moerr.IsMoErrCode(ddlErr, moerr.ErrIndexTooManyBadRecords), "%v", ddlErr)
		ignCount, maxBad, watermarks := coord.committedState()
		require.Equal(t, 1, ignCount)
		require.Equal(t, int64(2), maxBad)
		require.Equal(t, 1, watermarks)
	})

	t.Run("MERGE commits first before ISCP starts flush transaction", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		coord, _, startISCP, runDDLMerge, wg := newHarness(t, 2)
		iscpReadyToFlush := make(chan struct{})
		mergeCommitted := make(chan struct{})
		var releaseOnce sync.Once
		doReleaseISCP := func() { releaseOnce.Do(func() { close(mergeCommitted) }) }

		t.Cleanup(func() {
			doReleaseISCP()
			cancel()
			wg.Wait()
		})

		// ISCP already buffered 1 bad row under cached g.limit = 2, then pauses
		// before opening its flush txn — the exact review-comment interleaving.
		_, iscpDone := startISCP(ctx, func() {
			close(iscpReadyToFlush)
			waitSignal(t, ctx, mergeCommitted, "MERGE commit before ISCP flush txn")
		}, nil, nil)

		waitSignal(t, ctx, iscpReadyToFlush, "ISCP buffered bad row under old limit=2")
		require.NoError(t, runDDLMerge(ctx, 0, nil, nil, nil))
		doReleaseISCP()

		iscpErr := <-iscpDone
		require.True(t, isPermanentError(iscpErr), "%v", iscpErr)
		var me *moerr.Error
		require.True(t, errors.As(iscpErr, &me))
		require.Equal(t, moerr.ErrIndexTooManyBadRecords, me.ErrorCode())
		require.ErrorContains(t, iscpErr, "max_bad_records = 0 rows; row 2: ")

		ignCount, maxBad, watermarks := coord.committedState()
		require.Equal(t, 0, ignCount, "ISCP rolled back the buffered bad row")
		require.Equal(t, int64(0), maxBad)
		require.Equal(t, 0, watermarks, "watermark must not advance on permanent failure")
	})

	t.Run("MERGE commits first while ISCP flush txn is already open with stale snapshot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		coord, _, startISCP, runDDLMerge, wg := newHarness(t, 2)
		ddlLocked := make(chan struct{})
		iscpBlockedOnIgnored := make(chan struct{})
		releaseDDL := make(chan struct{})
		var releaseOnce sync.Once
		doReleaseDDL := func() { releaseOnce.Do(func() { close(releaseDDL) }) }
		var blockedOnce sync.Once
		coord.onBlocked = func(txnName string, res raceResource) {
			if txnName == "iscp" && res == resIgnored {
				blockedOnce.Do(func() { close(iscpBlockedOnIgnored) })
			}
		}

		t.Cleanup(func() {
			doReleaseDDL()
			cancel()
			wg.Wait()
		})

		ddlDone := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ddlDone <- runDDLMerge(ctx, 0, nil, func() error {
				close(ddlLocked)
				waitSignal(t, ctx, releaseDDL, "release DDL to commit")
				return nil
			}, nil)
		}()

		waitSignal(t, ctx, ddlLocked, "DDL holds ignored table lock")
		_, iscpDone := startISCP(ctx, nil, nil, nil)
		waitSignal(t, ctx, iscpBlockedOnIgnored, "in-flight ISCP flush txn blocks on ignored table")
		doReleaseDDL()

		require.NoError(t, <-ddlDone)
		iscpErr := <-iscpDone
		require.False(t, isPermanentError(iscpErr), "stale flush txn rolls back with retryable conflict: %v", iscpErr)
		var retryErr *moerr.Error
		require.ErrorAs(t, iscpErr, &retryErr)
		require.Contains(t, []uint16{moerr.ErrTxnNeedRetryWithDefChanged, moerr.ErrTxnNeedRetry}, retryErr.ErrorCode())

		ignCount, maxBad, watermarks := coord.committedState()
		require.Equal(t, 0, ignCount, "stale ISCP txn must not commit ignored row past new cap")
		require.Equal(t, int64(0), maxBad)
		require.Equal(t, 0, watermarks)

		// The replayed iteration observes max_bad_records = 0 and stops permanently.
		_, replayDone := startISCP(ctx, nil, nil, nil)
		replayErr := <-replayDone
		require.True(t, isPermanentError(replayErr), "%v", replayErr)
		require.ErrorContains(t, replayErr, "max_bad_records = 0 rows; row 2: ")
		ignCount, maxBad, watermarks = coord.committedState()
		require.Equal(t, 0, ignCount)
		require.Equal(t, int64(0), maxBad)
		require.Equal(t, 0, watermarks)
	})

	t.Run("DDL rolls back after locking ignored table and mo_indexes", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		coord, _, startISCP, runDDLMerge, wg := newHarness(t, 2)
		ddlUpdatedMoIndexes := make(chan struct{})
		iscpBlockedOnIgnored := make(chan struct{})
		releaseDDLRollback := make(chan struct{})
		var releaseOnce sync.Once
		doReleaseRollback := func() { releaseOnce.Do(func() { close(releaseDDLRollback) }) }
		var blockedOnce sync.Once
		coord.onBlocked = func(txnName string, res raceResource) {
			if txnName == "iscp" && res == resIgnored {
				blockedOnce.Do(func() { close(iscpBlockedOnIgnored) })
			}
		}

		t.Cleanup(func() {
			doReleaseRollback()
			cancel()
			wg.Wait()
		})

		compactErr := errors.New("simulated fulltext2_compact failure")
		ddlDone := make(chan error, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			ddlDone <- runDDLMerge(ctx, 0, nil, nil, func() error {
				close(ddlUpdatedMoIndexes)
				waitSignal(t, ctx, releaseDDLRollback, "release DDL to roll back")
				return compactErr
			})
		}()

		waitSignal(t, ctx, ddlUpdatedMoIndexes, "DDL updated mo_indexes in uncommitted workspace")
		_, iscpDone := startISCP(ctx, nil, nil, nil)
		waitSignal(t, ctx, iscpBlockedOnIgnored, "ISCP blocks on DDL's ignored table lock")
		doReleaseRollback()

		require.ErrorIs(t, <-ddlDone, compactErr)
		require.NoError(t, <-iscpDone)

		ignCount, maxBad, watermarks := coord.committedState()
		require.Equal(t, 1, ignCount, "ISCP commits after DDL rollback under still-committed limit 2")
		require.Equal(t, int64(2), maxBad, "rolled-back DDL must not alter committed max_bad_records")
		require.Equal(t, 1, watermarks)
	})
}
