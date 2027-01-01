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

package bootstrap

import (
	"context"
	"fmt"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/bootstrap/versions"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

const (
	onlineVersion   = "4.0.10"
	onlineOffset    = uint32(5)
	onlineUpgradeID = uint64(100)
	onlineAccounts  = 40 // account 0 is sys
	onlineBatch     = 8
)

// onlineCatalog keeps the upgrade tables in memory. SELECT ... FOR UPDATE locks a
// row until the end of its transaction, as in the server.
type onlineCatalog struct {
	t        *testing.T
	mu       sync.Mutex
	from     string // version before the upgrade
	step     int32
	state    int32
	ready    int32
	versions map[int32]string
	tasks    map[uint64]bool
	rows     map[string]chan struct{}
	crashed  map[string]bool // rows with a lock of a crashed CN
	upgraded map[int32]int   // calls of the handler
	handle   func(ctx context.Context, tenantID int32) error
	op       *mock_frontend.MockTxnOperator
	mp       *mpool.MPool // of all results
}

// The goroutines that use the catalog must end before the test does.
func newOnlineCatalog(t *testing.T, from string) *onlineCatalog {
	mp := mpool.MustNew(t.Name())
	t.Cleanup(func() {
		require.Zero(t, mp.CurrNB(), "a result is not closed")
		mpool.DeleteMPool(mp)
	})
	c := &onlineCatalog{
		t: t, from: from, step: versions.StateUpgradingTenant, state: versions.StateCreated,
		versions: map[int32]string{}, tasks: map[uint64]bool{}, rows: map[string]chan struct{}{}, upgraded: map[int32]int{},
		op: mock_frontend.NewMockTxnOperator(gomock.NewController(t)), mp: mp,
	}
	c.op.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
	for i := range int32(onlineAccounts) {
		c.versions[i] = from
		c.tasks[uint64(i/onlineBatch)] = false
	}
	return c
}

func (c *onlineCatalog) service() *service {
	s := newServiceForTest("", &memLocker{}, clock.NewHLCClock(func() int64 { return 0 }, 0), nil, c,
		func(s *service) { s.handles = append(s.handles, &onlineHandler{c}) })
	return s
}

func (c *onlineCatalog) Exec(context.Context, string, executor.Options) (executor.Result, error) {
	panic("not used")
}

func (c *onlineCatalog) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, _ executor.Options) error {
	if _, ok := ctx.Deadline(); !ok {
		return moerr.NewInvalidInputNoCtx("txn operation context deadline not set") // as the server
	}
	tx := &onlineTxn{c: c, ctx: ctx, held: map[string]bool{}}
	err := fn(tx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		for _, write := range tx.writes {
			write()
		}
	}
	for row := range tx.held {
		<-c.rows[row]
	}
	return err
}

type onlineTxn struct {
	executor.TxnExecutor
	c      *onlineCatalog
	ctx    context.Context
	held   map[string]bool
	writes []func()
}

func (tx *onlineTxn) Use(string)              {}
func (tx *onlineTxn) Txn() client.TxnOperator { return tx.c.op }

func (tx *onlineTxn) lock(row string, wait bool) error {
	tx.c.mu.Lock()
	ch := tx.c.rows[row]
	if ch == nil {
		ch = make(chan struct{}, 1)
		tx.c.rows[row] = ch
	}
	tx.c.mu.Unlock()
	if tx.held[row] {
		return nil
	}
	if !wait {
		select {
		case ch <- struct{}{}:
		default:
			return moerr.NewLockConflictNoCtx()
		}
	} else {
		// The lock service checks for a crashed holder when a transaction waits.
		tx.c.mu.Lock()
		if tx.c.crashed[row] {
			delete(tx.c.crashed, row)
			<-ch
		}
		tx.c.mu.Unlock()
		select {
		case ch <- struct{}{}:
		case <-tx.ctx.Done():
			return tx.ctx.Err()
		}
	}
	tx.held[row] = true
	return nil
}

func (tx *onlineTxn) Exec(sql string, options executor.StatementOption) (executor.Result, error) {
	c := tx.c
	sql = strings.Join(strings.Fields(sql), " ")
	var id, from, to int
	scan := func(format string, args ...any) bool {
		n, _ := fmt.Sscanf(sql, format, args...)
		return n == len(args)
	}
	forUpdate := strings.HasSuffix(sql, "for update")
	if scan("select create_version from mo_account where account_id = %d", &id) && forUpdate {
		if err := tx.lock(fmt.Sprint("account", id), true); err != nil {
			return executor.Result{}, err
		}
	}
	if scan("select from_account_id, to_account_id, ready from mo_upgrade_tenant where id = %d", &id) {
		if err := tx.lock(fmt.Sprint("task", id), options.WaitPolicy() != lock.WaitPolicy_FastFail); err != nil {
			return executor.Result{}, err
		}
	}
	if strings.Contains(sql, "from mo_upgrade ") && forUpdate {
		if err := tx.lock("upgrade", true); err != nil {
			return executor.Result{}, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	// A transaction sees its own completion of a task.
	taskReady := func(i uint64) bool { return c.tasks[i] || tx.held[fmt.Sprint("done", i)] }
	var ids []uint64
	switch {
	case strings.Contains(sql, "from mo_version"):
		res := executor.NewMemResult([]types.Type{types.New(types.T_varchar, 50, 0), types.T_uint32.ToType(), types.T_int32.ToType()}, c.mp)
		res.NewBatchWithRowCount(1)
		executor.AppendStringRows(res, 0, []string{onlineVersion})
		executor.AppendFixedRows(res, 1, []uint32{onlineOffset})
		executor.AppendFixedRows(res, 2, []int32{c.state})
		return res.GetResult(), nil
	case strings.Contains(sql, "from mo_upgrade "):
		return buildUpgradeVersionResultIn(c.mp, onlineUpgradeID, c.step, c.from, onlineVersion, onlineOffset, 0,
			versions.No, versions.Yes, onlineAccounts, c.ready), nil
	case scan("select create_version from mo_account where account_id = %d", &id):
		version, ok := c.versions[int32(id)]
		if !ok {
			return executor.Result{}, nil
		}
		res := executor.NewMemResult([]types.Type{types.New(types.T_varchar, 50, 0)}, c.mp)
		res.NewBatchWithRowCount(1)
		executor.AppendStringRows(res, 0, []string{version})
		return res.GetResult(), nil
	case scan("select account_id from mo_account where account_id >= %d and account_id <= %d", &from, &to):
		var accounts []int32
		for i := int32(from); i <= int32(to); i++ {
			if _, ok := c.versions[i]; ok {
				accounts = append(accounts, i)
			}
		}
		return onlineRows(c.mp, accounts), nil
	case scan("select from_account_id, to_account_id, ready from mo_upgrade_tenant where id = %d", &id):
		ready := versions.No
		if taskReady(uint64(id)) {
			ready = versions.Yes
		}
		first := int32(id * onlineBatch)
		return onlineRows(c.mp, []int32{first}, []int32{first + onlineBatch - 1}, []int32{ready}), nil
	case scan("select id from mo_upgrade_tenant where upgrade_id = 100 and ready = 0 and from_account_id <= %d", &id):
		if i := uint64(id / onlineBatch); id < onlineAccounts && !taskReady(i) {
			ids = append(ids, i)
		}
		return onlineRows(c.mp, ids), nil
	case strings.HasPrefix(sql, "select id from mo_upgrade_tenant"), strings.HasPrefix(sql, "select 1 from mo_upgrade_tenant"):
		for i := range c.tasks {
			if !taskReady(i) {
				ids = append(ids, i)
			}
		}
		return onlineRows(c.mp, ids), nil
	case scan("update mo_upgrade_tenant set ready = 1, update_at = current_timestamp() where id = %d", &id):
		done := fmt.Sprint("done", id)
		tx.held[done] = true
		c.rows[done] = make(chan struct{}, 1)
		c.rows[done] <- struct{}{}
		tx.writes = append(tx.writes, func() { c.tasks[uint64(id)] = true })
		return executor.Result{AffectedRows: 1}, nil
	case scan("update mo_upgrade set total_tenant = 40, ready_tenant = %d", &id):
		tx.writes = append(tx.writes, func() { c.ready = int32(id) })
		return executor.Result{AffectedRows: 1}, nil
	case scan("update mo_account set create_version = '4.0.10' where account_id = %d", &id):
		tx.writes = append(tx.writes, func() { c.versions[int32(id)] = onlineVersion })
		return executor.Result{AffectedRows: 1}, nil
	}
	c.t.Errorf("unexpected SQL %s", sql)
	return executor.Result{}, moerr.NewInternalErrorNoCtx("unexpected SQL")
}

type onlineHandler struct{ c *onlineCatalog }

func (h *onlineHandler) Metadata() versions.Version {
	return versions.Version{Version: onlineVersion, MinUpgradeVersion: "4.0.9", VersionOffset: onlineOffset,
		UpgradeTenant: versions.Yes, TenantUpgradeOnline: true}
}
func (h *onlineHandler) Prepare(context.Context, executor.TxnExecutor, bool) error        { return nil }
func (h *onlineHandler) HandleClusterUpgrade(context.Context, executor.TxnExecutor) error { return nil }
func (h *onlineHandler) HandleCreateFrameworkDeps(executor.TxnExecutor) error             { return nil }
func (h *onlineHandler) HandleTenantUpgrade(ctx context.Context, id int32, _ executor.TxnExecutor) error {
	h.c.mu.Lock()
	h.c.upgraded[id]++
	h.c.mu.Unlock()
	if h.c.handle != nil {
		return h.c.handle(ctx, id)
	}
	return nil
}

func onlineLogin(ctx context.Context, s *service, id int32) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.MaybeUpgradeTenant(ctx, func() (int32, string, error) { return id, "", nil }, nil)
}

func forOnlineSources(t *testing.T, fn func(t *testing.T, c *onlineCatalog)) {
	for name, from := range map[string]string{"new version": "4.0.9", "new offset": onlineVersion} {
		t.Run(name, func(t *testing.T) {
			runtime.RunTest("", func(runtime.Runtime) { fn(t, newOnlineCatalog(t, from)) })
		})
	}
}

// Workers of two CNs and logins run together. Every account is upgraded, and the
// upgrade completes with the correct count.
func TestOnlineUpgradeWithWorkersAndLogins(t *testing.T) {
	forOnlineSources(t, func(t *testing.T, c *onlineCatalog) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for range 2 {
			s := c.service()
			for range 4 {
				wg.Go(func() {
					pass := s.newTenantUpgradePass(ctx)
					for {
						if _, err := pass(); err != nil {
							t.Error(err)
							return
						}
						c.mu.Lock()
						done := c.ready == onlineAccounts
						c.mu.Unlock()
						if done {
							return
						}
						time.Sleep(time.Millisecond)
					}
				})
			}
			for id := range int32(onlineAccounts) {
				wg.Go(func() {
					if _, err := onlineLogin(ctx, s, id); err != nil {
						t.Error(err)
					}
				})
			}
		}
		wg.Wait()
		for id := range int32(onlineAccounts) {
			require.Equal(t, onlineVersion, c.versions[id])
			require.NotZero(t, c.upgraded[id], "account %d", id)
		}
		require.Equal(t, int32(onlineAccounts), c.ready)
	})
}

// SQL opens when only accounts remain, after the upgrade of sys and of no other
// account. The first login upgrades its account, the second one does nothing.
func TestOnlineUpgradeOpensSQL(t *testing.T) {
	forOnlineSources(t, func(t *testing.T, c *onlineCatalog) {
		ctx := t.Context()
		s := c.service()
		open := func() bool {
			ready, err := s.UpgradeStatus()
			require.NoError(t, err)
			return ready
		}
		c.step = versions.StateCreated
		require.NoError(t, s.openOnlineUpgrade(ctx))
		require.False(t, open(), "the cluster part is not complete")

		c.step = versions.StateUpgradingTenant
		require.NoError(t, s.openOnlineUpgrade(ctx))
		require.True(t, open())
		require.Equal(t, map[int32]int{0: 1}, c.upgraded)

		for _, want := range []bool{true, false} {
			upgraded, err := onlineLogin(ctx, s, 9)
			require.NoError(t, err)
			require.Equal(t, want, upgraded)
		}
		require.Equal(t, map[int32]int{0: 1, 9: 1}, c.upgraded)

		// An account that was created after the upgrade began needs nothing.
		c.versions[onlineAccounts+1] = onlineVersion
		upgraded, err := onlineLogin(ctx, s, onlineAccounts+1)
		require.NoError(t, err)
		require.False(t, upgraded)
	})
}

// A login must not wait for the other accounts of a worker's range.
func TestLoginDoesNotWaitForRange(t *testing.T) {
	forOnlineSources(t, func(t *testing.T, c *onlineCatalog) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		entered, release := make(chan struct{}), make(chan struct{})
		releaseWorker := sync.OnceFunc(func() { close(release) })
		c.handle = func(ctx context.Context, id int32) error {
			if id != 0 {
				return nil
			}
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		done := make(chan error, 1)
		go func() {
			defer close(done)
			_, _, err := c.service().upgradeTaskOnline(ctx, onlineStep(c), 0, false)
			done <- err
		}()
		defer func() {
			releaseWorker()
			for range done {
			}
		}()
		select {
		case <-entered: // the worker has the range 0 to 7
		case err := <-done:
			require.FailNow(t, "the worker ended early", "%v", err)
		case <-ctx.Done():
			require.FailNow(t, "the worker did not start")
		}
		upgraded, err := onlineLogin(ctx, c.service(), 5)
		releaseWorker()
		require.NoError(t, <-done)
		require.NoError(t, err)
		require.True(t, upgraded)
	})
}

// An account that fails keeps its task open and stops no other account.
func TestOnlineUpgradeFailureOfOneAccount(t *testing.T) {
	forOnlineSources(t, func(t *testing.T, c *onlineCatalog) {
		delete(c.versions, 20) // dropped
		fail := true
		c.handle = func(_ context.Context, id int32) error {
			if fail && id == 10 {
				return moerr.NewInternalErrorNoCtx("broken account")
			}
			return nil
		}
		s := c.service()
		_, err := s.newTenantUpgradePass(t.Context())()
		require.ErrorContains(t, err, "broken account")
		require.Len(t, c.upgraded, onlineAccounts-1)
		require.Equal(t, int32(onlineAccounts-onlineBatch-1), c.ready, "without the open task and the dropped account")
		_, err = onlineLogin(t.Context(), s, 10)
		require.ErrorContains(t, err, "broken account")

		fail = false
		_, err = s.newTenantUpgradePass(t.Context())()
		require.NoError(t, err)
		require.Equal(t, int32(onlineAccounts), c.ready)
		require.Equal(t, 1, c.upgraded[11], "this CN knows that the account is upgraded")
	})
}

func onlineStep(c *onlineCatalog) versions.VersionUpgrade {
	return versions.VersionUpgrade{ID: onlineUpgradeID, FromVersion: c.from, ToVersion: onlineVersion,
		State: versions.StateUpgradingTenant, UpgradeTenant: versions.Yes}
}

func onlineRows[T int32 | uint64](mp *mpool.MPool, cols ...[]T) executor.Result {
	if len(cols[0]) == 0 {
		return executor.Result{}
	}
	typ := types.T_int32.ToType()
	if _, ok := any(cols[0]).([]uint64); ok {
		typ = types.T_uint64.ToType()
	}
	colTypes := make([]types.Type, len(cols))
	for i := range colTypes {
		colTypes[i] = typ
	}
	res := executor.NewMemResult(colTypes, mp)
	res.NewBatchWithRowCount(len(cols[0]))
	for i, col := range cols {
		executor.AppendFixedRows(res, i, col)
	}
	return res.GetResult()
}

// A CN crashes while it has tasks. The workers of another CN complete them.
func TestOnlineUpgradeAfterCrashOfCN(t *testing.T) {
	forOnlineSources(t, func(t *testing.T, c *onlineCatalog) {
		c.crashed = map[string]bool{"task1": true, "task3": true}
		for row := range c.crashed {
			c.rows[row] = make(chan struct{}, 1)
			c.rows[row] <- struct{}{}
		}
		pass := c.service().newTenantUpgradePass(t.Context())
		// The first pass does the free tasks, the next ones wait for the others.
		for range 3 {
			worked, err := pass()
			require.NoError(t, err)
			require.True(t, worked)
		}
		require.Empty(t, c.crashed)
		require.Equal(t, int32(onlineAccounts), c.ready)
		for id := range int32(onlineAccounts) {
			require.Equal(t, 1, c.upgraded[id], "account %d", id)
		}
	})
}

func TestDefaultUpgradeTenantTasks(t *testing.T) {
	defer goruntime.GOMAXPROCS(goruntime.GOMAXPROCS(0))
	for procs, want := range map[int]int{1: 4, 16: 4, 24: 6, 48: 12, 256: 16} {
		goruntime.GOMAXPROCS(procs)
		require.Equal(t, want, defaultUpgradeTenantTasks(), "%d cores", procs)
	}
}
