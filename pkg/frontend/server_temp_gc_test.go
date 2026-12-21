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
	"testing/synctest"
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
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/status"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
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

type stubExecutor struct {
	executor.SQLExecutor
	query         func() executor.Result
	drops         []string
	dropCaseModes []int64
	drop          func(context.Context) error
}

func (e *stubExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	if strings.HasPrefix(strings.ToLower(sql), "select") {
		return e.query(), nil
	}
	e.drops = append(e.drops, sql)
	e.dropCaseModes = append(e.dropCaseModes, opts.LowerCaseTableNames())
	if e.drop != nil {
		return executor.Result{}, e.drop(ctx)
	}
	return executor.Result{}, nil
}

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
	accounts := vector.NewVec(types.T_uint32.ToType(), mp)
	_ = vector.AppendFixedList(accounts, make([]uint32, len(names)), nil, mp)
	bat := batch.NewWithSize(3)
	bat.SetRowCount(len(dbs))
	bat.Vecs[0] = vecDB
	bat.Vecs[1] = vecName
	bat.Vecs[2] = accounts
	return executor.Result{
		Batches: []*batch.Batch{bat},
		Mp:      mp,
	}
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

func TestCleanOrphanTempTables(t *testing.T) {
	const local, peer = "cn-gc-local", "cn_gc_PEER"
	active, orphan := uuid.New(), uuid.New()
	plain := defines.GenTempTableNameForCN(local, orphan, "db", "plain")
	quoted := defines.GenTempTableNameForCN(local, orphan, "Db`Name", "Quoted`Name")
	legacy := defines.GenTempTableName(orphan, "db", "legacy")
	exec := &stubExecutor{}
	rm := newTempGCRoutineManager(t, local, exec)
	exec.query = func() executor.Result {
		// A session published during candidate discovery must be observed.
		rm.sessionManager.AddSession(&fakeSession{id: active.String(), tenant: "sys"})
		return buildResult([]string{"db", "db", "db", "Db`Name", "db", "db", "db"}, []string{
			defines.GenTempTableNameForCN(local, active, "db", "live"),
			defines.GenTempTableNameForCN(peer, uuid.New(), "db", "peer"),
			plain, quoted, legacy, "permanent", defines.GenTempTableName(orphan, "db", "cn$bad_alias"),
		})
	}
	require.NoError(t, rm.cleanOrphanTempTables())
	require.Len(t, exec.drops, 3)
	for i, want := range [][2]string{{"db", plain}, {"Db`Name", quoted}, {"db", legacy}} {
		stmts, err := parsers.Parse(t.Context(), dialect.MYSQL, exec.drops[i], exec.dropCaseModes[i])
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

// Report only the collecting CN, as HAKeeper does after a peer's heartbeat
// expires. The peer still has a live SQL session.
type tempGCKeeper struct {
	logservice.CNHAKeeperClient
}

func (tempGCKeeper) GetClusterState(context.Context) (logpb.CheckerState, error) {
	var state logpb.CheckerState
	state.CNState.Stores = map[string]logpb.CNStoreInfo{"gc-survivor": {}}
	return state, nil
}

func TestCleanOrphanTempTablesMissingLivePeer(t *testing.T) {
	const local, peer = "gc-survivor", "gc-missing"
	live := uuid.New()
	exec := &stubExecutor{query: func() executor.Result {
		return buildResult([]string{"db"}, []string{defines.GenTempTableNameForCN(peer, live, "db", "live")})
	}}
	survivor := newTempGCRoutineManager(t, local, exec)
	owner := newTempGCRoutineManager(t, peer, exec)
	session := &fakeSession{id: live.String(), tenant: "sys"}
	owner.sessionManager.AddSession(session)
	survivor.pu.HAKeeperClient = tempGCKeeper{}
	require.NoError(t, survivor.cleanOrphanTempTables())
	require.NoError(t, owner.cleanOrphanTempTables())
	require.Empty(t, exec.drops)

	owner.sessionManager.RemoveSession(session)
	require.NoError(t, owner.cleanOrphanTempTables())
	require.Len(t, exec.drops, 1)
}

func TestStartTempTableGC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		exec := &stubExecutor{query: func() executor.Result {
			if calls.Add(1) == 1 {
				panic("startup scan failed")
			}
			return executor.Result{}
		}}
		rm := newTempGCRoutineManager(t, "gc-loop", exec)
		rm.ctx, rm.cancel = context.WithCancel(t.Context())
		mo := &MOServer{rm: rm}
		mo.startTempTableGC(24 * time.Hour)
		synctest.Wait()
		require.Equal(t, int32(1), calls.Load(), "startup sweep must not wait for the first tick")
		time.Sleep(24 * time.Hour)
		synctest.Wait()
		require.Equal(t, int32(2), calls.Load(), "a failed sweep must not stop periodic GC")
		require.NoError(t, mo.Stop())
	})
}

func TestStopDrainsTemporaryTableCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const service = "gc-drain"
		pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
		pu.SV.SetDefaultValues()
		InitServerLevelVars(service)
		setPu(service, pu)
		rm, err := NewRoutineManager(t.Context(), service)
		require.NoError(t, err)
		mo := &MOServer{rm: rm}
		var finished bool
		exec := &stubExecutor{drop: func(ctx context.Context) error {
			<-ctx.Done()
			finished = true
			return ctx.Err()
		}}
		rt := moruntime.DefaultRuntime()
		rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
		moruntime.SetupServiceBasedRuntime(service, rt)
		defer moruntime.CompareAndDeleteServiceBasedRuntime(service, rt)

		ses := NewSession(t.Context(), service, &testMysqlWriter{}, nil)
		ses.setRoutineManager(rm)
		ses.AddTempTable("db", "a", "physical_a")
		ses.AddTempTable("db", "b", "physical_b")
		ses.Close()
		synctest.Wait()
		require.Len(t, exec.drops, 1)
		require.False(t, finished, "ordinary disconnect must not wait on DROP")

		start := time.Now()
		require.NoError(t, mo.Stop())
		require.True(t, finished, "stop must join the cancelled DROP")
		require.Equal(t, tempTableCleanupGrace, time.Since(start))
		require.Len(t, exec.drops, 1, "do not start another DROP after cancellation")
	})
}
