// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package cdc

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc/retry"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/taskservice"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

// controlledLease lets tests deterministically drive lease validity,
// revocation, and transient verification failures without sleeps.
type controlledLease struct {
	mu  sync.Mutex
	err error
}

func (l *controlledLease) setErr(err error) {
	l.mu.Lock()
	l.err = err
	l.mu.Unlock()
}

func (l *controlledLease) EnsureValid(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	err := l.err
	l.mu.Unlock()
	return err
}

// leaseTargetStore models a keyed destination table shared by an old owner
// connection and a successor connection, recording every SQL statement sent by
// each owner with optional barrier hooks to hold a reply in flight.
type leaseTargetStore struct {
	mu        sync.Mutex
	committed map[int]bool
	stmtsByID map[string][]string
	commitsBy map[string]int
	rollbacks map[string]int
	hooks     map[string]func(sqlText string, seq int) error
}

func newLeaseTargetStore() *leaseTargetStore {
	return &leaseTargetStore{
		committed: make(map[int]bool),
		stmtsByID: make(map[string][]string),
		commitsBy: make(map[string]int),
		rollbacks: make(map[string]int),
		hooks:     make(map[string]func(string, int) error),
	}
}

func (s *leaseTargetStore) rows() map[int]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.committed)
}

func (s *leaseTargetStore) stmtCount(owner string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stmtsByID[owner])
}

func (s *leaseTargetStore) commitCount(owner string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commitsBy[owner]
}

func (s *leaseTargetStore) rollbackCount(owner string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rollbacks[owner]
}

func (s *leaseTargetStore) openDB(owner string) *sql.DB {
	return sql.OpenDB(leaseTargetConnector{store: s, owner: owner})
}

type leaseTargetConnector struct {
	store *leaseTargetStore
	owner string
}

func (c leaseTargetConnector) Connect(context.Context) (driver.Conn, error) {
	return &leaseTargetConn{store: c.store, owner: c.owner}, nil
}

func (c leaseTargetConnector) Driver() driver.Driver { return leaseTargetDriver{} }

type leaseTargetDriver struct{}

func (leaseTargetDriver) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type leaseTargetConn struct {
	store   *leaseTargetStore
	owner   string
	active  bool
	pending map[int]bool
}

func (*leaseTargetConn) Prepare(string) (driver.Stmt, error)      { return nil, driver.ErrSkip }
func (*leaseTargetConn) Close() error                             { return nil }
func (*leaseTargetConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *leaseTargetConn) Begin() (driver.Tx, error) {
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.active = true
	c.pending = maps.Clone(c.store.committed)
	return &leaseTargetTx{conn: c}, nil
}

var leaseKeyTupleRe = regexp.MustCompile(`\((\d+)\)`)

func applyLeaseTargetSQL(rows map[int]bool, q string) {
	upper := strings.ToUpper(q)
	matches := leaseKeyTupleRe.FindAllStringSubmatch(q, -1)
	if strings.Contains(upper, "DELETE FROM") {
		for _, m := range matches {
			k, err := strconv.Atoi(m[1])
			if err == nil {
				delete(rows, k)
			}
		}
		return
	}
	if strings.Contains(upper, "REPLACE INTO") || strings.Contains(upper, "INSERT INTO") {
		for _, m := range matches {
			k, err := strconv.Atoi(m[1])
			if err == nil {
				rows[k] = true
			}
		}
	}
}

func (c *leaseTargetConn) ExecContext(_ context.Context, _ string, args []driver.NamedValue) (driver.Result, error) {
	q := string(args[0].Value.([]byte))
	c.store.mu.Lock()
	c.store.stmtsByID[c.owner] = append(c.store.stmtsByID[c.owner], q)
	seq := len(c.store.stmtsByID[c.owner])
	target := c.store.committed
	if c.active {
		target = c.pending
	}
	applyLeaseTargetSQL(target, q)
	hook := c.store.hooks[c.owner]
	c.store.mu.Unlock()

	if hook != nil {
		if err := hook(q, seq); err != nil {
			return nil, err
		}
	}
	return driver.RowsAffected(1), nil
}

type leaseTargetTx struct {
	conn *leaseTargetConn
}

func (t *leaseTargetTx) Commit() error {
	c := t.conn
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.committed = maps.Clone(c.pending)
	c.store.commitsBy[c.owner]++
	c.active = false
	c.pending = nil
	return nil
}

func (t *leaseTargetTx) Rollback() error {
	c := t.conn
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.rollbacks[c.owner]++
	c.active = false
	c.pending = nil
	return nil
}

func newSinglePKTableDef() *plan.TableDef {
	return &plan.TableDef{
		Name:   "t",
		DbName: "db",
		Cols: []*plan.ColDef{
			{
				Name: "id",
				Typ:  plan.Type{Id: int32(types.T_int32)},
			},
		},
		Pkey: &plan.PrimaryKeyDef{
			Names: []string{"id"},
		},
	}
}

func buildInt32Batch(t *testing.T, mp *mpool.MPool, keys []int32) *batch.Batch {
	t.Helper()
	bat := batch.NewWithSize(1)
	ok := false
	defer func() {
		if !ok {
			bat.Clean(mp)
		}
	}()
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	for _, k := range keys {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], k, false, mp))
	}
	bat.SetRowCount(len(keys))
	ok = true
	return bat
}

func buildAtomicDeleteBatch(t *testing.T, mp *mpool.MPool, ts types.TS, keys []int32) *AtomicBatch {
	t.Helper()
	bat := batch.NewWithSize(2)
	ok := false
	defer func() {
		if !ok {
			bat.Clean(mp)
		}
	}()
	bat.Vecs[0] = vector.NewVec(types.T_int32.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	for _, k := range keys {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], k, false, mp))
		require.NoError(t, vector.AppendFixed(bat.Vecs[1], ts, false, mp))
	}
	bat.SetRowCount(len(keys))
	packer := types.NewPacker()
	defer packer.Close()
	ab := NewAtomicBatch(mp)
	ab.Append(packer, bat, 1, 0)
	ok = true
	return ab
}

func buildAtomicInsertBatch(t *testing.T, mp *mpool.MPool, ts types.TS, keys []int32) *AtomicBatch {
	t.Helper()
	return buildAtomicDeleteBatch(t, mp, ts, keys)
}

func newLeaseTestExecutor(t *testing.T, db *sql.DB, retryTimes int) *Executor {
	t.Helper()
	exec := &Executor{
		conn:          db,
		retryTimes:    retryTimes,
		retryDuration: 5 * time.Second,
	}
	exec.initRetryPolicy()
	exec.retryPolicy.Backoff = retry.ExponentialBackoff{
		Base:   time.Millisecond,
		Factor: 1,
		Max:    time.Millisecond,
	}
	return exec
}

// TestSinker2StaleOwnerBlockedAfterTakeover deterministically reproduces the
// takeover race where a former owner wakes up with a held reply from batch 1
// after its successor has already replicated deletes and advanced the
// watermark. Both reply-before-cancel and cancel-before-reply orderings must
// emit zero new SQL from the former owner and preserve exact row equality.
func TestSinker2StaleOwnerBlockedAfterTakeover(t *testing.T) {
	for _, ordering := range []struct {
		name              string
		cancelBeforeReply bool
	}{
		{name: "reply_before_local_cancel", cancelBeforeReply: false},
		{name: "local_cancel_before_reply", cancelBeforeReply: true},
	} {
		t.Run(ordering.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)

			target := newLeaseTargetStore()
			firstBatchCommitted := make(chan struct{})
			releaseHeldReply := make(chan struct{})
			var releaseOnce sync.Once
			releaseReply := func() { releaseOnce.Do(func() { close(releaseHeldReply) }) }
			target.hooks["old"] = func(_ string, seq int) error {
				if seq == 1 {
					close(firstBatchCommitted)
					<-releaseHeldReply
				}
				return nil
			}

			oldDB := target.openDB("old")
			defer func() { require.NoError(t, oldDB.Close()) }()
			newDB := target.openDB("new")
			defer func() { require.NoError(t, newDB.Close()) }()

			tableDef := newSinglePKTableDef()
			// Small MaxSqlLength forces one 20-row snapshot batch into multiple
			// REPLACE statements so batch 1 commits while batches 2..N wait.
			builder, err := NewCDCStatementBuilder("sinkdb", "t", tableDef, 140, true)
			require.NoError(t, err)

			oldLease := &controlledLease{}
			oldCtx, oldCancel := context.WithCancel(taskservice.WithTaskLease(t.Context(), oldLease))
			defer oldCancel()
			oldAR := NewCdcActiveRoutine()
			oldSinker := NewMysqlSinker2(
				newLeaseTestExecutor(t, oldDB, 2),
				0, "task-1",
				&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
				nil, builder, oldAR,
			)
			oldDone := make(chan struct{})
			go func() {
				defer close(oldDone)
				oldSinker.Run(oldCtx, oldAR)
			}()
			defer func() {
				oldSinker.Close()
				<-oldDone
			}()
			defer releaseReply()

			// Old owner starts a multi-statement split snapshot of keys 1..20.
			sourceKeys := make([]int32, 20)
			for i := range sourceKeys {
				sourceKeys[i] = int32(i + 1)
			}
			snapBat := buildInt32Batch(t, mp, sourceKeys)
			oldSinker.sendCommand(NewInsertBatchCommand(snapBat, mp, types.TS{}, types.BuildTS(10, 0)))

			// Wait until old owner's first REPLACE has executed on target and
			// its reply is held at the proxy barrier.
			select {
			case <-firstBatchCommitted:
			case <-time.After(5 * time.Second):
				t.Fatal("first snapshot statement did not reach target")
			}
			require.Equal(t, 1, target.stmtCount("old"))
			require.NotEmpty(t, target.rows(), "first split-snapshot statement should be visible on target")

			// Source deletes all keys 1..10 and inserts 5000.
			// Successor takes over with a valid lease, replays the pinned
			// snapshot (1..10), applies the deletes + 5000, and commits.
			newLease := &controlledLease{}
			newCtx := taskservice.WithTaskLease(t.Context(), newLease)
			newAR := NewCdcActiveRoutine()
			newSinker := NewMysqlSinker2(
				newLeaseTestExecutor(t, newDB, 2),
				0, "task-1",
				&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
				nil, builder, newAR,
			)
			newDone := make(chan struct{})
			go func() {
				defer close(newDone)
				newSinker.Run(newCtx, newAR)
			}()
			defer func() {
				newSinker.Close()
				<-newDone
			}()

			// Successor replays pinned snapshot + intervening deletes + 5000.
			newSnap := buildInt32Batch(t, mp, sourceKeys)
			newSinker.sendCommand(NewInsertBatchCommand(newSnap, mp, types.TS{}, types.BuildTS(10, 0)))
			newSinker.SendDummy()
			require.NoError(t, newSinker.Error())

			newSinker.SendBegin()
			newSinker.sendCommand(NewInsertDeleteBatchCommand(
				buildAtomicInsertBatch(t, mp, types.BuildTS(20, 0), []int32{5000}),
				buildAtomicDeleteBatch(t, mp, types.BuildTS(20, 0), sourceKeys),
				types.BuildTS(10, 0), types.BuildTS(20, 0),
			))
			res := newSinker.commitAndWait(newCtx)
			require.NoError(t, res.err)
			require.Equal(t, map[int]bool{5000: true}, target.rows(), "successor must converge destination to {5000}")

			// Old owner's lease authority is now lost (superseded by successor).
			oldLease.setErr(taskservice.ErrTaskLeaseLost)
			if ordering.cancelBeforeReply {
				oldCancel()
			}
			// Release the held reply to wake the old owner's sink loop.
			releaseReply()

			// Wait for the old sinker to surface the authority failure and stop
			// processing further statements.
			require.Eventually(t, func() bool {
				return oldSinker.Error() != nil
			}, 5*time.Second, time.Millisecond)
			if ordering.cancelBeforeReply {
				require.True(t, errors.Is(oldSinker.Error(), context.Canceled) || errors.Is(oldSinker.Error(), taskservice.ErrTaskLeaseLost),
					"unexpected old owner error: %v", oldSinker.Error())
			} else {
				require.ErrorIs(t, oldSinker.Error(), taskservice.ErrTaskLeaseLost)
			}
			oldCancel()
			oldSinker.Close()
			<-oldDone

			// Former owner must have issued ZERO new SQL statements after batch 1.
			require.Equal(t, 1, target.stmtCount("old"), "former owner must not issue any new SQL after takeover")
			require.Equal(t, map[int]bool{5000: true}, target.rows(), "destination must contain no resurrected deleted keys")

			// Verify ongoing replication of a subsequent commit (5001) on successor.
			newSinker.SendBegin()
			newSinker.sendCommand(NewInsertDeleteBatchCommand(
				buildAtomicInsertBatch(t, mp, types.BuildTS(30, 0), []int32{5001}),
				nil,
				types.BuildTS(20, 0), types.BuildTS(30, 0),
			))
			res = newSinker.commitAndWait(newCtx)
			require.NoError(t, res.err)
			require.Equal(t, map[int]bool{5000: true, 5001: true}, target.rows(), "exact row equality after subsequent commit")
		})
	}
}

func TestSinker2StaleOwnerBlockedBeforeSingleTxnCommit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)

	target := newLeaseTargetStore()
	oldDB := target.openDB("old")
	defer func() { require.NoError(t, oldDB.Close()) }()
	newDB := target.openDB("new")
	defer func() { require.NoError(t, newDB.Close()) }()

	tableDef := newSinglePKTableDef()
	builder, err := NewCDCStatementBuilder("sinkdb", "t", tableDef, 4096, true)
	require.NoError(t, err)

	oldLease := &controlledLease{}
	oldCtx := taskservice.WithTaskLease(t.Context(), oldLease)
	oldAR := NewCdcActiveRoutine()
	oldSinker := NewMysqlSinker2(
		newLeaseTestExecutor(t, oldDB, 0),
		0, "task-single-txn",
		&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
		nil, builder, oldAR,
	)
	oldDone := make(chan struct{})
	go func() {
		defer close(oldDone)
		oldSinker.Run(oldCtx, oldAR)
	}()
	defer func() {
		oldSinker.Close()
		<-oldDone
	}()

	// Old owner executes BEGIN + REPLACE inside a transaction while lease is valid.
	oldSinker.SendBegin()
	oldSinker.sendCommand(NewInsertBatchCommand(buildInt32Batch(t, mp, []int32{1, 2, 3}), mp, types.TS{}, types.BuildTS(10, 0)))
	oldSinker.SendDummy()
	require.NoError(t, oldSinker.Error())
	require.Empty(t, target.rows(), "uncommitted transaction must not be visible yet")

	// Successor takes over and converges target to {5000}.
	newLease := &controlledLease{}
	newCtx := taskservice.WithTaskLease(t.Context(), newLease)
	newAR := NewCdcActiveRoutine()
	newSinker := NewMysqlSinker2(
		newLeaseTestExecutor(t, newDB, 0),
		0, "task-single-txn",
		&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
		nil, builder, newAR,
	)
	newDone := make(chan struct{})
	go func() {
		defer close(newDone)
		newSinker.Run(newCtx, newAR)
	}()
	defer func() {
		newSinker.Close()
		<-newDone
	}()
	newSinker.SendBegin()
	newSinker.sendCommand(NewInsertDeleteBatchCommand(
		buildAtomicInsertBatch(t, mp, types.BuildTS(20, 0), []int32{5000}),
		nil, types.BuildTS(10, 0), types.BuildTS(20, 0),
	))
	require.NoError(t, newSinker.commitAndWait(newCtx).err)
	require.Equal(t, map[int]bool{5000: true}, target.rows())

	// Lease expires before old owner sends COMMIT: CommitTx must roll back
	// instead of committing stale rows.
	oldLease.setErr(taskservice.ErrTaskLeaseLost)
	res := oldSinker.commitAndWait(oldCtx)
	require.ErrorIs(t, res.err, taskservice.ErrTaskLeaseLost)
	require.Equal(t, 0, target.commitCount("old"), "former owner must not send COMMIT after lease loss")
	require.Equal(t, 1, target.rollbackCount("old"), "former owner must roll back uncommitted tx")
	require.Equal(t, map[int]bool{5000: true}, target.rows())
}

func TestExecutorChecksLeaseAfterReconnect(t *testing.T) {
	lease := &controlledLease{}
	ctx := taskservice.WithTaskLease(t.Context(), lease)
	db := newLeaseTargetStore().openDB("old")
	defer db.Close()
	stub := gostub.Stub(&OpenDbConn, func(context.Context, string, string, string, int, string) (*sql.DB, error) {
		lease.setErr(taskservice.ErrTaskLeaseLost)
		return db, nil
	})
	defer stub.Reset()

	exec := &Executor{}
	defer exec.RollbackTx(ctx)
	require.ErrorIs(t, exec.BeginTx(ctx), taskservice.ErrTaskLeaseLost)
	require.Nil(t, exec.tx)
}

// The first idle connection fails validation. database/sql opens its
// replacement inside the same ExecContext or BeginTx call.
type reconnectTarget struct {
	leaseTargetConnector
	onReplace     func()
	opens, closes int
}

func (c *reconnectTarget) Connect(context.Context) (driver.Conn, error) {
	c.opens++
	if c.opens == 2 {
		c.onReplace()
	}
	return &reconnectConn{&leaseTargetConn{store: c.store, owner: c.owner}, c}, nil
}

type reconnectConn struct {
	*leaseTargetConn
	target *reconnectTarget
}

func (c *reconnectConn) ResetSession(context.Context) error {
	if c.target.opens == 1 {
		return driver.ErrBadConn
	}
	return nil
}

func (c *reconnectConn) Close() error {
	c.target.closes++
	return nil
}

func TestExecutorLeaseDuringPoolReconnect(t *testing.T) {
	for _, tc := range []struct {
		name  string
		begin bool
		err   error
	}{
		{"valid", false, nil},
		{"lost_before_write", false, taskservice.ErrTaskLeaseLost},
		{"lost_before_begin", true, taskservice.ErrTaskLeaseLost},
		{"unverified", false, taskservice.ErrTaskLeaseUnverified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lease := &controlledLease{}
			ctx := taskservice.WithTaskLease(t.Context(), lease)
			target := &reconnectTarget{
				leaseTargetConnector: leaseTargetConnector{store: newLeaseTargetStore(), owner: "old"},
				onReplace:            func() { lease.setErr(tc.err) },
			}
			db := newSinkDB(ctx, target)
			defer db.Close()
			require.NoError(t, db.PingContext(ctx))
			exec := newLeaseTestExecutor(t, db, 3)
			defer exec.RollbackTx(ctx)
			var err error
			if tc.begin {
				err = exec.BeginTx(ctx)
			} else {
				err = exec.ExecSQL(ctx, nil, []byte("     REPLACE INTO t VALUES (1)"), true)
			}
			require.Equal(t, 2, target.opens)
			require.Zero(t, exec.circuitBreaker.failureCount)
			if tc.err == nil {
				require.NoError(t, err)
				require.Equal(t, map[int]bool{1: true}, target.store.rows())
				require.Equal(t, 1, target.closes)
				return
			}
			require.ErrorIs(t, err, tc.err)
			require.False(t, exec.HasActiveTx())
			require.Zero(t, target.store.stmtCount("old"))
			require.Equal(t, 2, target.closes, "the rejected connection must be closed")
		})
	}
}

func TestExecutorRetryBlockedOnExpiredLease(t *testing.T) {
	target := newLeaseTargetStore()
	lease := &controlledLease{}
	var attempt atomic.Int32
	target.hooks["old"] = func(_ string, _ int) error {
		if attempt.Add(1) == 1 {
			// Lease becomes invalid before the retry attempt starts.
			lease.setErr(taskservice.ErrTaskLeaseLost)
			return context.DeadlineExceeded
		}
		return nil
	}

	db := target.openDB("old")
	defer func() { require.NoError(t, db.Close()) }()
	exec := newLeaseTestExecutor(t, db, 5)

	ctx := taskservice.WithTaskLease(t.Context(), lease)
	sqlBuf := []byte("     REPLACE INTO `sinkdb`.`t` VALUES (1)")
	err := exec.ExecSQL(ctx, NewCdcActiveRoutine(), sqlBuf, true)
	require.ErrorIs(t, err, taskservice.ErrTaskLeaseLost, "lease loss must not be swallowed by attempt-1 transient error")
	require.Equal(t, 1, target.stmtCount("old"), "no retry SQL may be sent after lease loss")
	require.False(t, exec.circuitBreaker.IsOpen())
}

func TestExecutorFailsClosedOnUnverifiedLeaseAndRecovers(t *testing.T) {
	target := newLeaseTargetStore()
	db := target.openDB("owner")
	defer func() { require.NoError(t, db.Close()) }()
	exec := newLeaseTestExecutor(t, db, 3)

	lease := &controlledLease{}
	lease.setErr(fmt.Errorf("%w: metadata timeout", taskservice.ErrTaskLeaseUnverified))
	ctx := taskservice.WithTaskLease(t.Context(), lease)
	sqlBuf := []byte("     REPLACE INTO `sinkdb`.`t` VALUES (7)")

	err := exec.ExecSQL(ctx, NewCdcActiveRoutine(), sqlBuf, true)
	require.ErrorIs(t, err, taskservice.ErrTaskLeaseUnverified)
	require.Equal(t, 0, target.stmtCount("owner"), "must not send SQL while lease is unverified")
	require.Equal(t, 0, exec.circuitBreaker.failureCount, "lease check must not pollute target circuit breaker")

	// Once metadata store recovers and lease confirms validity, writes proceed.
	lease.setErr(nil)
	require.NoError(t, exec.ExecSQL(ctx, NewCdcActiveRoutine(), sqlBuf, true))
	require.Equal(t, 1, target.stmtCount("owner"))
	require.Equal(t, map[int]bool{7: true}, target.rows())
}

func TestLeaseErrorClassification(t *testing.T) {
	retryable, classified := ClassifyRetryableError(taskservice.ErrTaskLeaseLost)
	require.True(t, classified)
	require.False(t, retryable)
	require.True(t, isStreamControlError(taskservice.ErrTaskLeaseLost))

	unverified := fmt.Errorf("%w: %s", taskservice.ErrTaskLeaseUnverified, context.Canceled)
	retryable, classified = ClassifyRetryableError(unverified)
	require.True(t, classified)
	require.True(t, retryable)
	require.False(t, isStreamControlError(unverified))
}

func TestEnsureAesKeyConcurrentColdStart(t *testing.T) {
	prev := GetAesKey()
	SetAesKey("")
	defer SetAesKey(prev)

	const testKey = "test-aes-key-not-use-it-in-cloud"
	var loads atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := EnsureAesKey(func() (string, error) {
				loads.Add(1)
				return testKey, nil
			}); err != nil {
				errs <- err
				return
			}
			encoded, err := AesCFBEncode([]byte("secret"))
			if err != nil {
				errs <- err
				return
			}
			decoded, err := AesCFBDecode(t.Context(), encoded)
			if err != nil {
				errs <- err
				return
			}
			if decoded != "secret" {
				errs <- fmt.Errorf("unexpected decoded value %q", decoded)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), loads.Load())
}

type gatedHeartbeatStorage struct {
	taskservice.TaskStorage
	gateRunner string
	blocked    atomic.Bool
	unblocked  chan struct{}
}

func (s *gatedHeartbeatStorage) HeartbeatDaemonTask(ctx context.Context, tasks []task.DaemonTask) (int, error) {
	if s.blocked.Load() && len(tasks) > 0 && tasks[0].TaskRunner == s.gateRunner {
		select {
		case <-s.unblocked:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	return s.TaskStorage.HeartbeatDaemonTask(ctx, tasks)
}

// TestSinker2RealTaskRunnerLeaseTakeoverOrderings wires real taskservice
// TaskRunners and their production daemonTaskLease into mysqlSinker2 to prove
// both reply-before-heartbeat and heartbeat-before-reply takeover orderings end
// to end without mocking the lease implementation.
func TestSinker2RealTaskRunnerLeaseTakeoverOrderings(t *testing.T) {
	for _, tc := range []struct {
		name           string
		heartbeatFirst bool
	}{
		{name: "reply_before_heartbeat", heartbeatFirst: false},
		{name: "heartbeat_before_reply", heartbeatFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mp := mpool.MustNewZero()
			defer mpool.DeleteMPool(mp)

			baseStore := taskservice.NewMemTaskStorage()
			gatedStore := &gatedHeartbeatStorage{
				TaskStorage: baseStore,
				gateRunner:  "cn-old",
				unblocked:   make(chan struct{}),
			}
			var unblockOnce sync.Once
			unblockHeartbeat := func() {
				gatedStore.blocked.Store(false)
				unblockOnce.Do(func() { close(gatedStore.unblocked) })
			}
			defer unblockHeartbeat()
			svc := taskservice.NewTaskService(runtime.DefaultRuntime(), gatedStore)
			t.Cleanup(func() { _ = svc.Close() })

			const (
				heartbeatTimeout = 120 * time.Millisecond
				fetchInterval    = 20 * time.Millisecond
			)
			oldHeartbeatInterval := time.Hour // prevent background heartbeat in reply-first ordering
			if tc.heartbeatFirst {
				oldHeartbeatInterval = 20 * time.Millisecond
			}

			oldRunner := taskservice.NewTaskRunner(
				"cn-old",
				svc,
				func(string) bool { return true },
				taskservice.WithRunnerFetchInterval(fetchInterval),
				taskservice.WithRunnerHeartbeatInterval(oldHeartbeatInterval),
				taskservice.WithRunnerHeartbeatTimeout(heartbeatTimeout),
			)
			newRunner := taskservice.NewTaskRunner(
				"cn-new",
				svc,
				func(string) bool { return true },
				taskservice.WithRunnerFetchInterval(fetchInterval),
				taskservice.WithRunnerHeartbeatInterval(20*time.Millisecond),
				taskservice.WithRunnerHeartbeatTimeout(heartbeatTimeout),
			)

			target := newLeaseTargetStore()
			firstBatchCommitted := make(chan struct{})
			releaseHeldReply := make(chan struct{})
			var releaseOnce sync.Once
			releaseReply := func() { releaseOnce.Do(func() { close(releaseHeldReply) }) }
			target.hooks["old"] = func(_ string, seq int) error {
				if seq == 1 {
					close(firstBatchCommitted)
					<-releaseHeldReply
				}
				return nil
			}

			oldDB := target.openDB("old")
			defer func() { require.NoError(t, oldDB.Close()) }()
			newDB := target.openDB("new")
			defer func() { require.NoError(t, newDB.Close()) }()

			tableDef := newSinglePKTableDef()
			builder, err := NewCDCStatementBuilder("sinkdb", "t", tableDef, 140, true)
			require.NoError(t, err)

			sourceKeys := make([]int32, 20)
			for i := range sourceKeys {
				sourceKeys[i] = int32(i + 1)
			}

			oldStarted := make(chan context.Context, 1)
			oldSinkerCh := make(chan *mysqlSinker2, 1)
			oldRunner.RegisterExecutor(task.TaskCode_InitCdc, func(ctx context.Context, _ task.Task) error {
				ar := NewCdcActiveRoutine()
				sinker := NewMysqlSinker2(
					newLeaseTestExecutor(t, oldDB, 2),
					0, "task-real-runner",
					&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
					nil, builder, ar,
				)
				done := make(chan struct{})
				go func() {
					defer close(done)
					sinker.Run(ctx, ar)
				}()
				oldStarted <- ctx
				oldSinkerCh <- sinker
				sinker.sendCommand(NewInsertBatchCommand(buildInt32Batch(t, mp, sourceKeys), mp, types.TS{}, types.BuildTS(10, 0)))
				<-ctx.Done()
				sinker.Close()
				<-done
				return nil
			})

			newStarted := make(chan context.Context, 1)
			newSinkerCh := make(chan *mysqlSinker2, 1)
			newRunner.RegisterExecutor(task.TaskCode_InitCdc, func(ctx context.Context, _ task.Task) error {
				ar := NewCdcActiveRoutine()
				sinker := NewMysqlSinker2(
					newLeaseTestExecutor(t, newDB, 2),
					0, "task-real-runner",
					&DbTableInfo{SourceDbName: "srcdb", SourceTblName: "t", SinkDbName: "sinkdb", SinkTblName: "t"},
					nil, builder, ar,
				)
				done := make(chan struct{})
				go func() {
					defer close(done)
					sinker.Run(ctx, ar)
				}()
				newStarted <- ctx
				newSinkerCh <- sinker
				<-ctx.Done()
				sinker.Close()
				<-done
				return nil
			})

			require.NoError(t, svc.CreateDaemonTask(
				t.Context(),
				task.TaskMetadata{ID: "real-lease-" + tc.name, Executor: task.TaskCode_InitCdc},
				&task.Details{
					AccountID: 0,
					Account:   "sys",
					Username:  "dump",
					Details: &task.Details_CreateCdc{
						CreateCdc: &task.CreateCdcDetails{
							TaskId:   "task-real-runner",
							TaskName: "real-lease-" + tc.name,
						},
					},
				},
			))
			require.NoError(t, oldRunner.Start())
			defer func() { _ = oldRunner.Stop() }()
			// Unblock any held proxy reply before oldRunner.Stop joins the executor.
			defer releaseReply()

			var oldCtx context.Context
			var oldSinker *mysqlSinker2
			select {
			case oldCtx = <-oldStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("old runner did not claim task")
			}
			oldSinker = <-oldSinkerCh

			// Wait until old owner's batch 1 commits on target and reply is held.
			select {
			case <-firstBatchCommitted:
			case <-time.After(5 * time.Second):
				t.Fatal("old owner first batch did not reach target")
			}
			require.Equal(t, 1, target.stmtCount("old"))

			// Suspend cn-old's heartbeat (modeling SIGSTOP > lease timeout) so
			// cn-new naturally claims the expired lease.
			if tc.heartbeatFirst {
				gatedStore.blocked.Store(true)
			}

			require.NoError(t, newRunner.Start())
			defer func() { _ = newRunner.Stop() }()

			var newCtx context.Context
			var newSinker *mysqlSinker2
			select {
			case newCtx = <-newStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("successor runner did not take over task")
			}
			newSinker = <-newSinkerCh

			// Successor replays pinned snapshot + deletes + 5000.
			newSinker.sendCommand(NewInsertBatchCommand(buildInt32Batch(t, mp, sourceKeys), mp, types.TS{}, types.BuildTS(10, 0)))
			newSinker.SendDummy()
			require.NoError(t, newSinker.Error())
			newSinker.SendBegin()
			newSinker.sendCommand(NewInsertDeleteBatchCommand(
				buildAtomicInsertBatch(t, mp, types.BuildTS(20, 0), []int32{5000}),
				buildAtomicDeleteBatch(t, mp, types.BuildTS(20, 0), sourceKeys),
				types.BuildTS(10, 0), types.BuildTS(20, 0),
			))
			require.NoError(t, newSinker.commitAndWait(newCtx).err)
			require.Equal(t, map[int]bool{5000: true}, target.rows())

			if tc.heartbeatFirst {
				// Resume cn-old's background heartbeat BEFORE releasing the held
				// reply, and wait until it observes takeover and cancels oldCtx.
				unblockHeartbeat()
				select {
				case <-oldCtx.Done():
				case <-time.After(5 * time.Second):
					t.Fatal("old runner heartbeat did not observe takeover")
				}
			}

			// Release the held reply to wake the former owner.
			releaseReply()

			// Former owner must observe lease loss (synchronously via EnsureValid
			// in reply-first ordering, or via cancellation in heartbeat-first).
			select {
			case <-oldCtx.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("former owner was not canceled after lease loss")
			}
			require.NoError(t, oldRunner.Stop())
			require.NotNil(t, oldSinker.Error())

			// Zero new SQL statements from former owner; exact row equality.
			require.Equal(t, 1, target.stmtCount("old"), "former owner must emit zero new SQL after takeover")
			require.Equal(t, map[int]bool{5000: true}, target.rows())

			// Subsequent commit (5001) replicates cleanly on successor.
			newSinker.SendBegin()
			newSinker.sendCommand(NewInsertDeleteBatchCommand(
				buildAtomicInsertBatch(t, mp, types.BuildTS(30, 0), []int32{5001}),
				nil,
				types.BuildTS(20, 0), types.BuildTS(30, 0),
			))
			require.NoError(t, newSinker.commitAndWait(newCtx).err)
			require.Equal(t, map[int]bool{5000: true, 5001: true}, target.rows())
		})
	}
}
