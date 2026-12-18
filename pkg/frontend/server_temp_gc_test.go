// Copyright 2025 Matrix Origin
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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/iscp"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
)

type fakeSession struct {
	id     string
	tenant string
}

func (s *fakeSession) GetUUIDString() string                       { return s.id }
func (s *fakeSession) GetTenantName() string                       { return s.tenant }
func (s *fakeSession) StatusSession() *status.Session              { return nil }
func (s *fakeSession) SetSessionRoutineStatus(status string) error { return nil }

// stubExecutor implements executor.SQLExecutor
type stubExecutor struct {
	query func() executor.Result
	drops []string
}

func (e *stubExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	if strings.HasPrefix(strings.ToLower(sql), "select") {
		return e.query(), nil
	}
	e.drops = append(e.drops, sql)
	return executor.Result{}, nil
}

func (e *stubExecutor) ExecTxn(ctx context.Context, execFunc func(txn executor.TxnExecutor) error, opts executor.Options) error {
	return execFunc(&stubTxnExec{exec: e})
}

type stubTxnExec struct{ exec *stubExecutor }

func (t *stubTxnExec) Use(db string)                {}
func (t *stubTxnExec) LockTable(table string) error { return nil }
func (t *stubTxnExec) Exec(sql string, option executor.StatementOption) (executor.Result, error) {
	return t.exec.Exec(context.Background(), sql, executor.Options{})
}
func (t *stubTxnExec) Txn() client.TxnOperator { return nil }

// buildResult constructs executor.Result with two varchar columns.
func buildResult(dbs, names []string) executor.Result {
	mp := mpool.MustNewZeroNoFixed()
	vecDB := vector.NewVec(types.T_varchar.ToType(), mp)
	vecName := vector.NewVec(types.T_varchar.ToType(), mp)
	for _, v := range dbs {
		_ = vector.AppendBytes(vecDB, []byte(v), false, mp)
	}
	for _, v := range names {
		_ = vector.AppendBytes(vecName, []byte(v), false, mp)
	}
	bat := batch.NewWithSize(2)
	bat.SetRowCount(len(dbs))
	bat.Vecs[0] = vecDB
	bat.Vecs[1] = vecName
	return executor.Result{
		Batches: []*batch.Batch{bat},
		Mp:      mp,
	}
}

type tempGCKeeper struct {
	logservice.CNHAKeeperClient
	state logpb.CheckerState
	err   error
}

func (k tempGCKeeper) GetClusterState(context.Context) (logpb.CheckerState, error) {
	return k.state, k.err
}

func newTempGCRoutineManager(t *testing.T, service string, exec executor.SQLExecutor) *RoutineManager {
	t.Helper()
	rt := moruntime.NewRuntime(metadata.ServiceType_CN, service, nil)
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
	moruntime.SetupServiceBasedRuntime(service, rt)
	t.Cleanup(func() { moruntime.CompareAndDeleteServiceBasedRuntime(service, rt) })
	ctrl := gomock.NewController(t)
	return &RoutineManager{
		ctx:            t.Context(),
		service:        service,
		sessionManager: queryservice.NewSessionManager(),
		pu: &config.ParameterUnit{
			StorageEngine: mock_frontend.NewMockEngine(ctrl),
			TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
		},
	}
}

func registeredTempGCNodes(ids ...string) tempGCKeeper {
	var k tempGCKeeper
	k.state.CNState.Stores = make(map[string]logpb.CNStoreInfo)
	for _, id := range ids {
		k.state.CNState.Stores[id] = logpb.CNStoreInfo{}
	}
	return k
}

func TestCleanOrphanTempTables(t *testing.T) {
	const local, peer = "cn-gc-local", "cn_gc_PEER"
	active, orphan := uuid.New(), uuid.New()
	plain := defines.GenTempTableNameForCN(local, orphan, "db", "plain")
	quoted := defines.GenTempTableNameForCN(local, orphan, "db`name", "quoted`name")
	departed := defines.GenTempTableNameForCN("retired", orphan, "db", "old")
	legacy := defines.GenTempTableName(orphan, "db", "legacy")
	exec := &stubExecutor{}
	rm := newTempGCRoutineManager(t, local, exec)
	keeper := registeredTempGCNodes(local, peer)
	// Even a draining peer without a query endpoint owns its tables.
	keeper.state.CNState.Stores[peer] = logpb.CNStoreInfo{WorkState: metadata.WorkState_Draining}
	rm.pu.HAKeeperClient = keeper
	exec.query = func() executor.Result {
		// A session published during candidate discovery must be observed.
		rm.sessionManager.AddSession(&fakeSession{id: active.String(), tenant: "sys"})
		return buildResult([]string{"db", "db", "db", "db`name", "db", "db", "db", "db"}, []string{
			defines.GenTempTableNameForCN(local, active, "db", "live"),
			defines.GenTempTableNameForCN(peer, uuid.New(), "db", "peer"),
			plain, quoted, departed, legacy, "permanent", defines.GenTempTableName(orphan, "db", "cn$bad_alias"),
		})
	}
	require.NoError(t, rm.cleanOrphanTempTables())
	require.Len(t, exec.drops, 4)
	for i, want := range [][2]string{{"db", plain}, {"db`name", quoted}, {"db", departed}, {"db", legacy}} {
		stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, exec.drops[i], 0)
		require.NoError(t, err, exec.drops[i])
		require.Len(t, stmts, 1)
		drop := stmts[0].(*tree.DropTable)
		defer drop.Free()
		require.True(t, drop.IfExists)
		require.Len(t, drop.Names, 1)
		require.Equal(t, want[0], string(drop.Names[0].SchemaName))
		require.Equal(t, want[1], string(drop.Names[0].ObjectName))
	}
}

func TestCleanOrphanTempTablesRequiresMembership(t *testing.T) {
	const local = "cn-gc-local"
	for _, tc := range []struct {
		name   string
		keeper logservice.CNHAKeeperClient
	}{
		{"unavailable", nil},
		{"failed", tempGCKeeper{err: context.DeadlineExceeded}},
		{"missing local", registeredTempGCNodes("peer")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := &stubExecutor{query: func() executor.Result {
				return buildResult([]string{"db"}, []string{defines.GenTempTableNameForCN("other", uuid.New(), "db", "live")})
			}}
			rm := newTempGCRoutineManager(t, local, exec)
			rm.pu.HAKeeperClient = tc.keeper
			require.Error(t, rm.cleanOrphanTempTables())
			require.Empty(t, exec.drops)
		})
	}
}

// TestStartTempTableGC_Lifecycle verifies the GC loop runs and can be stopped.
func TestStartTempTableGC_Lifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	rt := moruntime.NewRuntime(metadata.ServiceType_CN, "cn-ut-gc", nil, moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, time.Duration(0))))
	moruntime.SetupServiceBasedRuntime("cn-ut-gc", rt)

	// We only care that cleanOrphanTempTables is called.
	// We mock ExecWithResult to signal via a channel.
	called := make(chan struct{}, 1)
	origExecWithResult := iscp.ExecWithResult
	iscp.ExecWithResult = func(ctx context.Context, sql, cnUUID string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		select {
		case called <- struct{}{}:
		default:
		}
		// return empty result to avoid further processing/errors in cleanOrphanTempTables
		return buildResult(nil, nil), nil
	}
	defer func() { iscp.ExecWithResult = origExecWithResult }()

	// Setup minimal server
	ctx, cancel := context.WithCancel(context.Background())
	rm := &RoutineManager{
		ctx:            ctx,
		sessionManager: queryservice.NewSessionManager(),
	}
	// Inject a valid executor for the check inside cleanOrphanTempTables
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &stubExecutor{})

	rm.service = "cn-ut-gc"
	rm.pu = &config.ParameterUnit{
		StorageEngine: mock_frontend.NewMockEngine(ctrl),
		TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
	}
	mo := &MOServer{rm: rm}

	// Start GC with short interval
	mo.startTempTableGC(time.Millisecond * 10)
	defer func() {
		cancel()
		mo.wg.Wait()
	}()

	// valid it runs
	select {
	case <-called:
		// success
	case <-time.After(time.Second):
		t.Fatal("GC loop did not run within timeout")
	}

}

// TestStartTempTableGC_PanicRecovery verifies the GC loop recovers from panics.
func TestStartTempTableGC_PanicRecovery(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	rt := moruntime.NewRuntime(metadata.ServiceType_CN, "cn-ut-panic", nil, moruntime.WithClock(clock.NewHLCClock(func() int64 { return time.Now().UnixNano() }, time.Duration(0))))
	moruntime.SetupServiceBasedRuntime("cn-ut-panic", rt)

	var callCount atomic.Int32
	recovered := make(chan struct{}, 1)

	origExecWithResult := iscp.ExecWithResult
	iscp.ExecWithResult = func(ctx context.Context, sql, cnUUID string, txn client.TxnOperator, _ ...executor.StatementOption) (executor.Result, error) {
		n := callCount.Add(1)
		if n == 1 {
			panic("simulated panic in GC")
		}
		// Subsequent calls success
		select {
		case recovered <- struct{}{}:
		default:
		}
		return buildResult(nil, nil), nil
	}
	defer func() { iscp.ExecWithResult = origExecWithResult }()

	ctx, cancel := context.WithCancel(context.Background())
	rm := &RoutineManager{
		ctx:            ctx,
		sessionManager: queryservice.NewSessionManager(),
	}
	rt.SetGlobalVariables(moruntime.InternalSQLExecutor, &stubExecutor{})

	rm.service = "cn-ut-panic"
	rm.pu = &config.ParameterUnit{
		StorageEngine: mock_frontend.NewMockEngine(ctrl),
		TxnClient:     mock_frontend.NewMockTxnClient(ctrl),
	}
	mo := &MOServer{rm: rm}

	// Start GC
	mo.startTempTableGC(time.Millisecond * 10)
	defer func() {
		cancel()
		mo.wg.Wait()
	}()

	// Wait for recovery (second call)
	select {
	case <-recovered:
		// success
	case <-time.After(time.Second):
		t.Fatal("GC loop did not recover from panic within timeout")
	}

}
