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
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/golang/mock/gomock"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend/databranchutils"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

var _ client.Workspace = (*testWorkspace)(nil)

func TestStatementExportLoggerTxnModeOverride(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	client.RunTxnTests(func(realTxnClient client.TxnClient, _ rpc.TxnSender) {

		ses := newTestSession(t)
		defer ses.Close()
		pu := getPu("")
		previousClient := pu.TxnClient
		pu.TxnClient = realTxnClient
		defer func() { pu.TxnClient = previousClient }()

		moruntime.SetupServiceRuntimeTestingContext("")
		modeConfig := moruntime.MustGetTestingContext("")
		previousMode := modeConfig.SetTxnModeTestConfig(moruntime.TxnModeTestConfig{
			AccountID: sysAccountID, Mode: txn.TxnMode_Optimistic, Enabled: true,
		})
		defer modeConfig.SetTxnModeTestConfig(previousMode)

		create := func(user string, explicit, nextRC bool) txn.TxnMeta {
			t.Helper()
			ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: user})
			handler := ses.txnHandler
			if nextRC {
				require.NoError(t, handler.setNextTxnIsolation(ctx, txn.TxnIsolation_RC, false))
			}
			handler.mu.Lock()
			err := handler.createTxnOpUnsafe(&ExecCtx{
				reqCtx: ctx, ses: ses, stmt: &tree.BeginTransaction{},
				txnOpt: FeTxnOption{byBegin: explicit, autoCommit: true},
			})
			op := handler.txnOp
			handler.txnOp = nil
			handler.mu.Unlock()
			require.NoError(t, err)
			require.NotNil(t, op)
			meta := op.Txn()
			require.NoError(t, op.Rollback(ctx))
			return meta
		}

		logger := create("mo_logger", true, true)
		require.Equal(t, txn.TxnMode_Pessimistic, logger.Mode)
		require.Equal(t, txn.TxnIsolation_RC, logger.Isolation)
		require.Equal(t, txn.TxnMode_Optimistic, create("mo_logger", true, false).Mode)
		require.Equal(t, txn.TxnMode_Optimistic, create("root", true, true).Mode)
		require.Equal(t, txn.TxnMode_Optimistic, create("mo_logger", false, true).Mode)
	})
}

type testWorkspace struct {
	start               bool
	incr                bool
	mu                  sync.Mutex
	stack               []uint64
	stmtId              uint64
	reportErr1          bool
	haveDDL             bool
	readonly            bool
	protectedCloneFiles []string
	trackedLoadFiles    []string
}

func (txn *testWorkspace) ProtectCloneFiles(names ...string) {
	txn.protectedCloneFiles = append(txn.protectedCloneFiles, names...)
}

func (txn *testWorkspace) TrackLoadFiles(names ...string) {
	txn.trackedLoadFiles = append(txn.trackedLoadFiles, names...)
}

func (txn *testWorkspace) SetCloneTxn(snapshot int64) {}

func (txn *testWorkspace) SetCCPRTxn() {}

func (txn *testWorkspace) IsCCPRTxn() bool { return false }

func (txn *testWorkspace) SetCCPRTaskID(taskID string) {}

func (txn *testWorkspace) GetCCPRTaskID() string { return "" }

func (txn *testWorkspace) SetSyncProtectionJobID(jobID string) {}

func (txn *testWorkspace) GetSyncProtectionJobID() string { return "" }

func (txn *testWorkspace) Readonly() bool {
	return txn.readonly
}

func (txn *testWorkspace) PPString() string {
	//TODO implement me
	// panic("implement me")
	return ""
}

func (txn *testWorkspace) UpdateSnapshotWriteOffset() {
	//TODO implement me
	// panic("implement me")
}

func (txn *testWorkspace) GetSnapshotWriteOffset() int {
	//TODO implement me
	// panic("implement me")
	return 0
}

func newTestWorkspace() *testWorkspace {
	return &testWorkspace{readonly: true}
}

func (txn *testWorkspace) StartStatement() {
	if txn.start {
		panic("BUG: StartStatement called twice")
	}
	txn.start = true
	txn.incr = false
}

func (txn *testWorkspace) EndStatement() {
	if !txn.start {
		panic("BUG: StartStatement not called")
	}

	txn.start = false
	txn.incr = false
}

func (txn *testWorkspace) IncrStatementID(ctx context.Context, commit bool) error {
	if !commit {
		if !txn.start {
			panic("BUG: StartStatement not called")
		}
		if txn.incr {
			panic("BUG: IncrStatementID called twice")
		}
		txn.incr = true
	}
	txn.mu.Lock()
	defer txn.mu.Unlock()
	txn.stack = append(txn.stack, txn.stmtId)
	txn.stmtId++
	return nil
}

func (txn *testWorkspace) AdvanceSnapshot(context.Context, timestamp.Timestamp) error {
	return nil
}

func (txn *testWorkspace) RollbackLastStatement(ctx context.Context) error {
	txn.mu.Lock()
	defer txn.mu.Unlock()
	if txn.reportErr1 {
		return moerr.NewInternalError(ctx, "rollback statement failed.")
	}
	if len(txn.stack) == 0 {
		panic("BUG: unbalance happens")
	}
	txn.stmtId--
	lastStmtId := txn.stack[len(txn.stack)-1]
	if txn.stmtId != lastStmtId {
		panic("BUG: wrong stmt id")
	}
	txn.stack = txn.stack[:len(txn.stack)-1]
	txn.incr = false
	return nil
}

func (t *testWorkspace) WriteOffset() uint64 {
	// This fixture has no data writes; derived execution reads the empty workspace.
	return 0
}

func (t *testWorkspace) Adjust(writeOffset uint64) error {
	return nil
}

func (t *testWorkspace) Commit(ctx context.Context) ([]txn.TxnRequest, error) {
	//TODO implement me
	panic("implement me")
}

func (t *testWorkspace) FinalizeCommit(ctx context.Context) {
}

func (t *testWorkspace) FinalizeCommitWithUnknownResult(ctx context.Context) {
}

func (t *testWorkspace) Rollback(ctx context.Context) error {
	//TODO implement me
	panic("implement me")
}

func (t *testWorkspace) IncrSQLCount() {
}

func (t *testWorkspace) GetSQLCount() uint64 {
	//TODO implement me
	panic("implement me")
}

func (t *testWorkspace) CloneSnapshotWS() client.Workspace {
	//TODO implement me
	panic("implement me")
}

func (t *testWorkspace) BindTxnOp(op client.TxnOperator) {
	//TODO implement me
	panic("implement me")
}

func (t *testWorkspace) SetHaveDDL(flag bool) {
	t.haveDDL = flag
}

func (t *testWorkspace) GetHaveDDL() bool {
	return t.haveDDL
}

func TestWorkspace(t *testing.T) {
	convey.Convey("no panic", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.StartStatement()
				wsp.EndStatement()
			},
			convey.ShouldNotPanic,
		)
	})
	convey.Convey("end panic", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.EndStatement()
			},
			convey.ShouldPanic,
		)
	})
	convey.Convey("start panic 1", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.StartStatement()
				wsp.StartStatement()
			},
			convey.ShouldPanic,
		)
	})
	convey.Convey("incr panic 1", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				//no start
				err := wsp.IncrStatementID(context.TODO(), false)
				convey.So(err, convey.ShouldBeNil)
			},
			convey.ShouldPanic,
		)
	})
	convey.Convey("incr panic 2", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.StartStatement()
				err := wsp.IncrStatementID(context.TODO(), false)
				convey.So(err, convey.ShouldBeNil)
				//incr twice
				err = wsp.IncrStatementID(context.TODO(), false)
				convey.So(err, convey.ShouldBeNil)
			},
			convey.ShouldPanic,
		)
	})
	convey.Convey("rollback last statement panic 1", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.StartStatement()
				err := wsp.RollbackLastStatement(context.TODO())
				convey.So(err, convey.ShouldBeNil)
			},
			convey.ShouldPanic,
		)
	})
	convey.Convey("rollback last statement panic 2", t, func() {
		convey.So(
			func() {
				wsp := newTestWorkspace()
				wsp.StartStatement()
				err := wsp.IncrStatementID(context.TODO(), false)
				convey.So(err, convey.ShouldBeNil)
				err = wsp.RollbackLastStatement(context.TODO())
				convey.So(err, convey.ShouldBeNil)
				err = wsp.RollbackLastStatement(context.TODO())
				convey.So(err, convey.ShouldBeNil)
			},
			convey.ShouldPanic,
		)
	})
}

func newMockErrSession(t *testing.T, ctx context.Context, ctrl *gomock.Controller) *Session {
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOperator.EXPECT().Rollback(gomock.Any()).Return(moerr.NewInternalError(ctx, "throw error")).AnyTimes()
			txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
			wsp := newTestWorkspace()
			txnOperator.EXPECT().GetWorkspace().Return(wsp).AnyTimes()
			txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
			return txnOperator, nil
		}).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	ses := newTestSession(t)
	getPu("").TxnClient = txnClient
	getPu("").StorageEngine = eng
	ses.txnHandler.storage = eng

	return ses
}

func newMockErrSession2(t *testing.T, ctx context.Context, ctrl *gomock.Controller) *Session {
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
			wsp := newTestWorkspace()
			wsp.reportErr1 = true
			txnOperator.EXPECT().GetWorkspace().Return(wsp).AnyTimes()
			txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
			return txnOperator, nil
		}).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	ses := newTestSession(t)
	getPu("").TxnClient = txnClient
	getPu("").StorageEngine = eng
	ses.txnHandler.storage = eng

	return ses
}

func newMockErrSession3(t *testing.T, ctx context.Context, ctrl *gomock.Controller) *Session {
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
				ID: []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10},
			}).AnyTimes()
			txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Commit(gomock.Any()).Return(moerr.NewInternalError(ctx, "r-w conflicts")).AnyTimes()
			txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
			wsp := newTestWorkspace()
			wsp.reportErr1 = true
			txnOperator.EXPECT().GetWorkspace().Return(wsp).AnyTimes()
			txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
			return txnOperator, nil
		}).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	ses := newTestSession(t)
	getPu("").TxnClient = txnClient
	getPu("").StorageEngine = eng
	ses.txnHandler.storage = eng

	return ses
}

func newMockErrSession4(t *testing.T, ctx context.Context, ctrl *gomock.Controller,
	newFunc func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error),
) *Session {
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(newFunc).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()

	ses := newTestSession(t)
	getPu("").TxnClient = txnClient
	getPu("").StorageEngine = eng
	ses.txnHandler.storage = eng

	return ses
}

func executeTxnControl(t *testing.T, ctx context.Context, ses *Session, sql string) error {
	t.Helper()
	stmt, err := mysql.ParseOne(ctx, sql, 1)
	require.NoError(t, err)
	defer stmt.Free()
	return executeStmtWithWorkspace(ses, nil, &ExecCtx{
		reqCtx: ctx, ses: ses, stmt: stmt, proc: ses.GetProc(), input: &UserInput{sql: sql},
	})
}

func newTxnChainSession(t *testing.T, ctx context.Context, tc client.TxnClient) *Session {
	t.Helper()
	return newMockErrSession4(t, ctx, gomock.NewController(t),
		func(ctx context.Context, ts timestamp.Timestamp, opts ...TxnOption) (client.TxnOperator, error) {
			op, err := tc.New(ctx, ts, opts...)
			if err == nil {
				op.AddWorkspace(newBoundedUnlockTestWorkspace())
			}
			return op, err
		})
}

func TestTransactionCompletionDefaults(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	for _, tc := range []struct {
		mode, sql      string
		chain, release bool
	}{
		{"CHAIN", "commit", true, false},
		{"CHAIN", "rollback work no release", true, false},
		{"CHAIN", "commit and no chain", false, false},
		{"CHAIN", "rollback release", true, true},
		{"RELEASE", "rollback work", false, true},
		{"RELEASE", "commit and no chain", false, true},
		{"RELEASE", "rollback and chain no release", true, false},
		{"RELEASE", "commit and chain", true, true},
		{"RELEASE", "commit no release", false, false},
	} {
		t.Run(tc.mode+"/"+tc.sql, func(t *testing.T) {
			ses := newMockErrSession4(t, ctx, gomock.NewController(t),
				func(context.Context, timestamp.Timestamp, ...TxnOption) (client.TxnOperator, error) {
					return newTestTxnOp(), nil
				})
			defer ses.Close()
			require.NoError(t, ses.SetSessionSysVar(ctx, "completion_type", tc.mode))
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ec := &ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt, input: &UserInput{sql: tc.sql}, clientSQLRequest: true}
			defer ec.Close()
			h := ses.GetTxnHandler()
			old := newTestTxnOp()
			h.txnOp = old
			require.NoError(t, executeStmtWithWorkspace(ses, nil, ec))
			require.Equal(t, 1, old.commitCalls+old.rollbackCalls)
			require.Equal(t, tc.chain, h.InActiveTxn())
			require.Equal(t, tc.release, ec.releaseConnection)
			if tc.chain {
				require.NoError(t, executeTxnControl(t, ctx, ses, "rollback"))
				require.False(t, h.InActiveTxn(), "internal rollback must not chain")
			}
		})
	}
}

func TestTransactionReleaseFailure(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), sysAccountID)
	for _, sql := range []string{"commit release", "rollback release"} {
		t.Run(sql, func(t *testing.T) {
			ses := newMockErrSession3(t, ctx, gomock.NewController(t))
			defer ses.Close()
			old := newTestTxnOp()
			old.commitErr = moerr.NewInternalErrorNoCtx("commit failed")
			old.mod = modRollbackError
			ses.GetTxnHandler().txnOp = old
			stmt, err := mysql.ParseOne(ctx, sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ec := &ExecCtx{reqCtx: ctx, ses: ses, stmt: stmt, input: &UserInput{sql: sql}, clientSQLRequest: true}
			defer ec.Close()
			err = executeStmtWithWorkspace(ses, nil, ec)
			if sql == "commit release" {
				require.ErrorIs(t, err, old.commitErr)
				require.Equal(t, 1, old.commitCalls)
			} else {
				require.ErrorContains(t, err, "throw error")
				require.Equal(t, 1, old.rollbackCalls)
			}
			require.Equal(t, 1, old.commitCalls+old.rollbackCalls)
			require.False(t, ec.releaseConnection)
		})
	}
}

func TestTransactionReleaseResponse(t *testing.T) {
	ses, wire := newScalarSQLTestSession(t, 37119)
	ses.SetTenantInfo(GetBackgroundTenant())
	ses.setRoutineManager(&RoutineManager{})
	proto := ses.GetResponser().MysqlRrWr()
	proto.SetU32(CAPABILITY, CLIENT_PROTOCOL_41|CLIENT_MULTI_STATEMENTS)
	rt := NewRoutine(t.Context(), proto, getPu("").SV)
	defer rt.releaseRoutineCtx()
	rt.setSession(ses)
	rt.increaseCount(nil)
	// Read both requests at once. Neither the sibling statement nor the
	// read-ahead PING may appear in the terminal RELEASE response.
	wire.mod = testConnModReadBuffer
	wire.rbuf = makePacket(append([]byte{byte(COM_QUERY)}, "commit work release; select 1"...), 0)
	wire.rbuf = append(wire.rbuf, makePacket([]byte{byte(COM_PING)}, 0)...)
	msg, err := proto.Read()
	require.NoError(t, err)
	err = rt.handleRequest(ToRequest(msg))
	require.ErrorIs(t, err, moerr.GetMysqlClientQuit())
	packets := splitProtocolPackets(t, wire.data)
	require.Len(t, packets, 1)
	require.Equal(t, byte(1), wire.data[3])
	require.Zero(t, wireOKPacketStatus(t, packets[0])&SERVER_MORE_RESULTS_EXISTS)
}

func TestTransactionChainRestoredIdleAutocommit(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	for _, sql := range []string{"commit and chain", "rollback and chain"} {
		t.Run(sql, func(t *testing.T) {
			client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
				ses := newTxnChainSession(t, ctx, tc)
				defer ses.Close()
				h := ses.GetTxnHandler()
				// Migration restores the idle session before any client transaction
				// has installed its own autocommit option bits.
				require.NoError(t, ses.SetSessionSysVar(ctx, "autocommit", int64(0)))
				h.restoreIdleAutocommit(false)
				require.False(t, h.OptionBitsIsSet(OPTION_BEGIN|OPTION_AUTOCOMMIT|OPTION_NOT_AUTOCOMMIT))
				require.False(t, h.InActiveTxn())

				require.NoError(t, executeTxnControl(t, ctx, ses, sql))
				require.True(t, h.InActiveTxn())
				require.True(t, h.OptionBitsIsSet(OPTION_BEGIN))
				options := h.GetTxn().TxnOptions()
				require.True(t, options.ByBegin)
				require.False(t, options.Autocommit)
				require.True(t, h.OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT))
				require.False(t, h.OptionBitsIsSet(OPTION_AUTOCOMMIT))
				value, err := ses.GetSessionSysVar("autocommit")
				require.NoError(t, err)
				require.Equal(t, int8(0), value)
				resp := ses.SetNewResponse(OkResponse, 0, int(COM_QUERY), "", true)
				require.NotZero(t, resp.GetStatus()&SERVER_STATUS_IN_TRANS)
				require.Zero(t, resp.GetStatus()&SERVER_STATUS_AUTOCOMMIT)
				require.NoError(t, executeTxnControl(t, ctx, ses, "rollback"))
			})
		})
	}
}

func TestTransactionChainInheritsCharacteristics(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	client.RunTxnTests(func(tc client.TxnClient, _ rpc.TxnSender) {
		ses := newTxnChainSession(t, ctx, tc)
		defer ses.Close()
		h := ses.GetTxnHandler()
		h.setSessionTxnIsolation(txn.TxnIsolation_SI)
		require.NoError(t, h.setNextTxnIsolation(ctx, txn.TxnIsolation_RC, false))
		var previous []byte
		for _, sql := range []string{"start transaction read only", "commit and chain", "rollback and chain no release"} {
			require.NoError(t, executeTxnControl(t, ctx, ses, sql))
			require.True(t, h.InActiveTxn(), sql)
			meta := h.GetTxn().Txn()
			require.NotEmpty(t, meta.ID)
			require.NotEqual(t, previous, meta.ID)
			previous = append([]byte(nil), meta.ID...)
			require.Equal(t, txn.TxnIsolation_RC, meta.Isolation)
			require.True(t, h.TxnReadOnly())
			require.True(t, h.OptionBitsIsSet(OPTION_BEGIN))
			require.NotZero(t, h.GetServerStatus()&SERVER_STATUS_IN_TRANS)
			require.NotZero(t, h.GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
		}
		require.NoError(t, executeTxnControl(t, ctx, ses, "rollback and no chain"))
		require.False(t, h.InActiveTxn())
		require.Zero(t, h.GetServerStatus()&SERVER_STATUS_IN_TRANS)
		require.NoError(t, executeTxnControl(t, ctx, ses, "begin"))
		require.False(t, h.TxnReadOnly())
		require.Equal(t, txn.TxnIsolation_SI, h.GetTxn().Txn().Isolation)
		require.NoError(t, executeTxnControl(t, ctx, ses, "rollback"))
	})
}

func TestTransactionChainFailure(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	for _, sql := range []string{"commit and chain", "rollback and chain"} {
		t.Run(sql, func(t *testing.T) {
			var created int
			ses := newMockErrSession4(t, ctx, gomock.NewController(t),
				func(context.Context, timestamp.Timestamp, ...TxnOption) (client.TxnOperator, error) {
					created++
					return nil, moerr.NewInternalErrorNoCtx("successor failed")
				})
			defer ses.Close()
			h := ses.GetTxnHandler()
			old := newTestTxnOp()
			old.commitErr = moerr.NewInternalErrorNoCtx("commit failed")
			old.mod = modRollbackError
			h.txnOp = old
			require.Error(t, executeTxnControl(t, ctx, ses, sql))
			require.Zero(t, created)
			require.False(t, h.InActiveTxn())

			old = newTestTxnOp()
			h.txnOp = old
			require.ErrorContains(t, executeTxnControl(t, ctx, ses, sql), "successor failed")
			require.Equal(t, 1, created)
			require.Equal(t, 1, old.commitCalls+old.rollbackCalls)
			require.False(t, h.InActiveTxn())
			require.False(t, h.OptionBitsIsSet(OPTION_BEGIN))
			require.Zero(t, h.GetServerStatus()&SERVER_STATUS_IN_TRANS)

			ses.sesSysVars.Set("autocommit", "invalid")
			require.ErrorIs(t, executeTxnControl(t, ctx, ses, sql), errorConvertToBoolFailed)
			require.Equal(t, 1, created)
			require.False(t, h.InActiveTxn())
		})
	}
}

func TestTransactionChainCancelledDuringAdmission(t *testing.T) {
	ctx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), sysAccountID))
	defer cancel()
	old, next := newTestTxnOp(), newTestTxnOp()
	old.commitTS = timestamp.Timestamp{PhysicalTime: 100}
	var creationCtx context.Context
	var minimum timestamp.Timestamp
	var interrupted error
	ses := newMockErrSession4(t, ctx, gomock.NewController(t),
		func(ctx context.Context, ts timestamp.Timestamp, _ ...TxnOption) (client.TxnOperator, error) {
			creationCtx, minimum = ctx, ts
			cancel()
			interrupted = ctx.Err()
			return next, nil // A new operator became available concurrently with cancellation.
		})
	defer ses.Close()
	h := ses.GetTxnHandler()
	h.txnOp = old
	req, epoch := beginAuthorizationEpoch(ctx, ses, nil)
	defer epoch.end()
	require.ErrorIs(t, executeTxnControl(t, req, ses, "commit and chain"), context.Canceled)
	require.Equal(t, old.commitTS, minimum)
	require.ErrorIs(t, interrupted, context.Canceled)
	child := authorizationEpochFor(creationCtx, ses)
	require.NotNil(t, child)
	require.NotSame(t, epoch, child)
	require.True(t, child.ended)
	require.False(t, epoch.ended)
	require.Equal(t, 1, old.commitCalls)
	require.Zero(t, old.rollbackCalls)
	require.Equal(t, 1, next.rollbackCalls)
	require.False(t, h.InActiveTxn())
	require.Zero(t, h.GetServerStatus()&SERVER_STATUS_IN_TRANS)
}

func TestTransactionChainLeavesBorrowedTxnAlone(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	h := ses.GetTxnHandler()
	owner := newTestTxnOp()
	h.SetShareTxn(owner)
	defer h.SetShareTxn(nil)
	for _, sql := range []string{"commit and chain", "rollback and chain"} {
		require.NoError(t, executeTxnControl(t, ctx, ses, sql))
		require.Same(t, owner, h.GetTxn())
	}
	require.Zero(t, owner.commitCalls+owner.rollbackCalls)
}

func TestSessionReadOnlyProbeTransaction(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newMockErrSession4(t, ctx, gomock.NewController(t),
		func(context.Context, timestamp.Timestamp, ...TxnOption) (client.TxnOperator, error) {
			return newTestTxnOp(), nil
		})
	defer ses.Close()
	handler := ses.GetTxnHandler()
	for _, tc := range []struct {
		sql   string
		probe bool
	}{
		{"SELECT @@session.transaction_read_only", true},
		{"select @@tx_read_only", true},
		{"select @@global.transaction_read_only", false},
		{"select @transaction_read_only", false},
		{"select @@session.transaction_read_only from t", false},
		{"select @@session.transaction_read_only where exists (select 1 from t)", false},
		{"select @@session.transaction_read_only, nextval('s')", false},
		{"select @@session.transaction_read_only into @v", false},
		{"select @@session.transaction_read_only for update", false},
		{"select 1", false},
	} {
		t.Run(tc.sql, func(t *testing.T) {
			stmt, err := mysql.ParseOne(ctx, tc.sql, 1)
			require.NoError(t, err)
			defer stmt.Free()
			ec := &ExecCtx{
				reqCtx: ctx, ses: ses, stmt: stmt, effectiveTxnStatement: stmt,
				txnOpt: FeTxnOption{activeTxnAtStartKnown: true},
			}
			require.NoError(t, handler.setNextTxnIsolation(ctx, txn.TxnIsolation_SI, false))
			require.NoError(t, handler.Create(ec))
			require.NoError(t, handler.Commit(ec))
			active := handler.InActiveTxn()
			_, pending := handler.nextTxnIsolationSnapshot()
			ec.txnOpt.byRollback = true
			require.NoError(t, handler.Rollback(ec))
			require.Equal(t, !tc.probe, active)
			require.Equal(t, tc.probe, pending)
		})
	}
}

func Test_rollbackStatement(t *testing.T) {
	convey.Convey("normal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ioses := mock_frontend.NewMockIOSession(ctrl)
		ioses.EXPECT().OutBuf().Return(buf.NewByteBuf(1024)).AnyTimes()
		ioses.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ioses.EXPECT().RemoteAddress().Return("").AnyTimes()
		ioses.EXPECT().Ref().AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		//case1. autocommit && not_begin. Insert Stmt (need not to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
		}

		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeTrue)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)

		//case2.1 autocommit && begin && CreateSequence (need to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
			byBegin:    true,
		}
		err = ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeFalse)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.CreateSequence{}), convey.ShouldBeTrue)
		ec.stmt = &tree.CreateSequence{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		t2 = ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)

		//case2.2 not_autocommit && not_begin && CreateSequence (need to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: false,
		}
		err = ses.txnHandler.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		_ = ses.txnHandler.GetTxn()
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.CreateSequence{}), convey.ShouldBeTrue)
		ec.stmt = &tree.CreateSequence{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		t2 = ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)

		//case3.1 not_autocommit && not_begin && Insert Stmt (need not to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: false,
		}
		err = ses.txnHandler.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		var txnOp TxnOperator
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.txnHandler.GetTxn()
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		//called incrStatement
		txnOp.GetWorkspace().StartStatement()
		err = txnOp.GetWorkspace().IncrStatementID(ctx, false)
		convey.So(err, convey.ShouldBeNil)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		t2 = ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldNotBeNil)
		txnOp.GetWorkspace().EndStatement()

		//case3.2 not_autocommit && begin && Insert Stmt (need not to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: false,
			byBegin:    true,
		}
		err = ses.txnHandler.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.GetTxnHandler().GetTxn()
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		//called incrStatement
		txnOp.GetWorkspace().StartStatement()
		err = txnOp.GetWorkspace().IncrStatementID(ctx, false)
		convey.So(err, convey.ShouldBeNil)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		t2 = ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldNotBeNil)
		txnOp.GetWorkspace().EndStatement()

	})

	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		newFunc := func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
			txnOp := newTestTxnOp()
			txnOp.mod = modRollbackError
			return txnOp, nil
		}
		ses := newMockErrSession4(t, ctx, ctrl, newFunc)
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		//case1. autocommit && not_begin. Insert Stmt (need not to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
		}
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeTrue)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
	})
}

func Test_rollbackStatement2(t *testing.T) {
	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession(t, ctx, ctrl)
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		//case1. autocommit && not_begin. Insert Stmt (need not to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
		}
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeTrue)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
	})
}

func Test_rollbackStatement3(t *testing.T) {
	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession(t, ctx, ctrl)
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		//case2.1 autocommit && begin && CreateSequence (need to be committed in the active txn)
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
			byBegin:    true,
		}
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeFalse)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.CreateSequence{}), convey.ShouldBeTrue)
		ec.stmt = &tree.CreateSequence{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
	})
}

func Test_rollbackStatement4(t *testing.T) {
	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession(t, ctx, ctrl)
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		//case2.2 not_autocommit && not_begin && CreateSequence (need to be committed in the active txn)
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		_ = ses.txnHandler.GetTxn()
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.CreateSequence{}), convey.ShouldBeTrue)
		ec.stmt = &tree.CreateSequence{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
	})
}

func Test_rollbackStatement5(t *testing.T) {
	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession2(t, ctx, ctrl)
		var txnOp TxnOperator
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		//case3.1 not_autocommit && not_begin && Insert Stmt (need not to be committed in the active txn)
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.txnHandler.GetTxn()
		convey.So(err, convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		//called incrStatement
		txnOp.GetWorkspace().StartStatement()
		err = txnOp.GetWorkspace().IncrStatementID(ctx, false)
		convey.So(err, convey.ShouldBeNil)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
		txnOp.GetWorkspace().EndStatement()
	})
}

func Test_rollbackStatement6(t *testing.T) {
	convey.Convey("abnormal rollback", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession2(t, ctx, ctrl)
		var txnOp TxnOperator
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		//case3.2 not_autocommit && begin && Insert Stmt (need not to be committed in the active txn)
		err := ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		ec.txnOpt = FeTxnOption{
			byBegin: true,
		}
		err = ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.GetTxnHandler().GetTxn()
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		//called incrStatement
		txnOp.GetWorkspace().StartStatement()
		err = txnOp.GetWorkspace().IncrStatementID(ctx, false)
		convey.So(err, convey.ShouldBeNil)
		ec.stmt = &tree.Insert{}
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
		txnOp.GetWorkspace().EndStatement()
	})
	convey.Convey("abnormal rollback -- rollback whole txn", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession(t, ctx, ctrl)
		var txnOp TxnOperator
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		//case3.2 not_autocommit && begin && Insert Stmt (need not to be committed in the active txn)
		err := ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		ec.txnOpt = FeTxnOption{
			byBegin: true,
		}
		err = ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.GetTxnHandler().GetTxn()
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		//called incrStatement
		txnOp.GetWorkspace().StartStatement()
		err = txnOp.GetWorkspace().IncrStatementID(ctx, false)
		convey.So(err, convey.ShouldBeNil)
		ec.stmt = &tree.Insert{}
		ec.txnOpt.byRollback = isErrorRollbackWholeTxn(getRandomErrorRollbackWholeTxn())
		err = ses.GetTxnHandler().Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
		t2 := ses.txnHandler.GetTxn()
		convey.So(t2, convey.ShouldBeNil)
		txnOp.GetWorkspace().EndStatement()
	})
}

func Test_commit(t *testing.T) {
	convey.Convey("commit txn", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newMockErrSession3(t, ctx, ctrl)
		var txnOp TxnOperator
		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		ec.txnOpt = FeTxnOption{
			autoCommit: true,
		}
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txnOp = ses.GetTxnHandler().GetTxn()
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeFalse)
		convey.So(!ses.GetTxnHandler().InMultiStmtTransactionMode(), convey.ShouldBeTrue)
		convey.So(ses.GetTxnHandler().InActiveTxn() &&
			NeedToBeCommittedInActiveTransaction(&tree.Insert{}), convey.ShouldBeFalse)
		convey.So(txnOp != nil && !ses.IsDerivedStmt(), convey.ShouldBeTrue)
		err = ses.GetTxnHandler().Commit(ec)
		fmt.Println(err)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestCommitUsesFinalCommitTSForNextTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	commitTS := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 1}
	committedOp := newTestTxnOp()
	committedOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	committedOp.commitTS = commitTS
	ses.txnHandler.txnOp = committedOp
	ses.txnHandler.txnCtx = ctx

	execCtx := &ExecCtx{reqCtx: ctx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Select{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}
	if err := ses.GetTxnHandler().Commit(execCtx); err != nil {
		t.Fatalf("commit failed: %v", err)
	}
	if got := ses.getLastCommitTS(); !got.Equal(commitTS) {
		t.Fatalf("unexpected session commit timestamp: got %s, want %s", got.DebugString(), commitTS.DebugString())
	}

	originalTxnClient := getPu("").TxnClient
	t.Cleanup(func() { getPu("").TxnClient = originalTxnClient })
	nextOp := newTestTxnOp()
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), commitTS, gomock.Any()).Return(nextOp, nil)
	getPu("").TxnClient = txnClient

	handler := ses.GetTxnHandler()
	handler.mu.Lock()
	err := handler.createTxnOpUnsafe(&ExecCtx{reqCtx: ctx, ses: ses})
	handler.txnOp = nil
	handler.mu.Unlock()
	if err != nil {
		t.Fatalf("create next transaction failed: %v", err)
	}
}

func TestCreateUnsafeRollsBackPublishedGenerationOnPanic(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()

	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte("panic-generation"), Status: txn.TxnStatus_Active}
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil)
	pu := getPu("")
	previousTxnClient := pu.TxnClient
	pu.TxnClient = txnClient
	t.Cleanup(func() { pu.TxnClient = previousTxnClient })

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), op).DoAndReturn(func(context.Context, client.TxnOperator) error {
		panic("storage new panic")
	})
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second})
	ses.txnHandler.storage = eng
	execCtx := &ExecCtx{reqCtx: ctx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Select{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}

	handler := ses.GetTxnHandler()
	func() {
		handler.mu.Lock()
		defer handler.mu.Unlock()
		require.PanicsWithValue(t, "storage new panic", func() {
			_ = handler.createUnsafe(execCtx)
		})
	}()

	require.Equal(t, 1, op.rollbackCalls)
	require.Equal(t, txn.TxnStatus_Aborted, op.meta.Status)
	require.Nil(t, handler.GetTxn())
}

func TestCancellableBackgroundTxnCreationUsesRequestContext(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t)
	defer ses.Close()

	pu := getPu("")
	previousTxnClient := pu.TxnClient
	previousCreateTxnOpTimeout := pu.SV.CreateTxnOpTimeout.Duration
	t.Cleanup(func() {
		pu.TxnClient = previousTxnClient
		pu.SV.CreateTxnOpTimeout.Duration = previousCreateTxnOpTimeout
	})
	pu.SV.CreateTxnOpTimeout.Duration = time.Nanosecond

	entered := make(chan struct{})
	deadlineC := make(chan time.Time, 1)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ timestamp.Timestamp, _ ...client.TxnOption) (client.TxnOperator, error) {
			deadline, _ := ctx.Deadline()
			deadlineC <- deadline
			close(entered)
			<-ctx.Done()
			return nil, context.Cause(ctx)
		},
	)
	pu.TxnClient = txnClient

	bh := ses.InitBackExec(nil, "", fakeDataSetFetcher2, &BackgroundExecOption{
		cancelTxnCreateWithRequest: true,
	}).(*backExec)
	defer bh.Close()
	require.ErrorContains(t,
		bh.backSes.GetTxnHandler().createTxnOpUnsafe(&ExecCtx{ses: bh.backSes}),
		"request context is required for cancellable transaction creation",
	)

	reqDeadline := time.Now().Add(time.Hour)
	reqCtx, cancel := context.WithDeadline(
		defines.AttachAccountId(context.Background(), sysAccountID),
		reqDeadline,
	)
	defer cancel()
	errC := make(chan error, 1)
	go func() {
		errC <- bh.backSes.GetTxnHandler().createTxnOpUnsafe(&ExecCtx{
			reqCtx: reqCtx,
			ses:    bh.backSes,
		})
	}()

	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("transaction creation did not enter txn client")
	}
	gotDeadline := <-deadlineC
	require.False(t, gotDeadline.IsZero())
	require.WithinDuration(t, reqDeadline, gotDeadline, time.Millisecond,
		"the request deadline, not CreateTxnOpTimeout, must own authentication transaction creation")
	cancel()

	select {
	case err := <-errC:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("transaction creation did not stop after request cancellation")
	}
}

func TestBoundedUnlockBackgroundTxnCreation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		createTimeout time.Duration
		cancelRequest bool
		wantErr       error
	}{
		{"request cancellation", 5 * time.Second, true, context.Canceled},
		{"creation timeout", 100 * time.Millisecond, false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t)
			defer ses.Close()

			pu := getPu(ses.GetService())
			previousClient, previousTimeout := pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration
			t.Cleanup(func() {
				pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration = previousClient, previousTimeout
			})
			pu.SV.CreateTxnOpTimeout.Duration = tc.createTimeout

			reqCtx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), sysAccountID))
			defer cancel()
			entered := make(chan time.Time, 1)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ timestamp.Timestamp, _ ...client.TxnOption) (client.TxnOperator, error) {
					deadline, _ := ctx.Deadline()
					entered <- deadline
					<-ctx.Done()
					return nil, ctx.Err()
				},
			)
			pu.TxnClient = txnClient

			bh := ses.InitBackExec(nil, "", fakeDataSetFetcher2, &BackgroundExecOption{
				forcePessimisticRC: true,
				internalExecution:  true,
				txnUnlockWait:      publicationTxnUnlockWait,
			}).(*backExec)
			defer bh.Close()
			handler := bh.backSes.GetTxnHandler()
			started := time.Now()
			errC := make(chan error, 1)
			go func() {
				errC <- handler.createTxnOpUnsafe(&ExecCtx{reqCtx: reqCtx, ses: bh.backSes})
			}()

			select {
			case deadline := <-entered:
				require.False(t, deadline.Before(started.Add(tc.createTimeout)))
				require.False(t, deadline.After(time.Now().Add(tc.createTimeout)))
			case <-time.After(2 * time.Second):
				t.Fatal("transaction creation did not enter txn client")
			}
			if tc.cancelRequest {
				cancel()
			}

			select {
			case err := <-errC:
				require.ErrorIs(t, err, tc.wantErr)
				if !tc.cancelRequest {
					require.ErrorIs(t, err, moerr.CauseCreateTxnOpUnsafe)
					require.NoError(t, reqCtx.Err())
				}
			case <-time.After(2 * time.Second):
				t.Fatal("transaction creation did not stop")
			}
			require.NoError(t, handler.GetTxnCtx().Err())
			require.Nil(t, handler.GetTxn())
		})
	}
}

func TestPrincipalNamespaceDDLBoundsTxnCreation(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		rollbackOnBeginError bool
		run                  func(context.Context, *Session) error
	}{
		{"create user", true, func(ctx context.Context, ses *Session) error {
			return InitUser(ctx, ses, ses.GetTenantInfo(), &createUser{Users: []*user{{Username: "new_user"}}})
		}},
		{"create role", true, func(ctx context.Context, ses *Session) error {
			return InitRole(ctx, ses, ses.GetTenantInfo(), &tree.CreateRole{Roles: []*tree.Role{{UserName: "new_role"}}})
		}},
		{"alter role", true, func(ctx context.Context, ses *Session) error {
			return doAlterRole(ctx, ses, &tree.AlterRole{OldName: "old_role", NewName: "new_role"})
		}},
		{"rename user", false, func(ctx context.Context, ses *Session) error {
			return doRenameUser(ctx, ses, renameStatement("old_user", "new_user"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t)
			defer ses.Close()

			const creationTimeout = time.Minute
			configuredTimeout := &getPu(ses.GetService()).SV.CreateTxnOpTimeout.Duration
			previousTimeout := *configuredTimeout
			*configuredTimeout = creationTimeout
			t.Cleanup(func() { *configuredTimeout = previousTimeout })
			reqCtx, cancel := context.WithTimeout(
				defines.AttachAccountId(context.Background(), sysAccountID), time.Hour)
			defer cancel()

			wantErr := errors.New("injected transaction creation failure")
			var beginCtx context.Context
			bh := mock_frontend.NewMockBackgroundExec(ctrl)
			var opts *BackgroundExecOption
			stubSetDefaultRoleBackgroundExec(t, bh, &opts)
			started := time.Now()
			lastCall := bh.EXPECT().Exec(gomock.Any(), "begin;").DoAndReturn(func(ctx context.Context, _ string) error {
				beginCtx = ctx
				return wantErr
			})
			// RENAME USER only installs its rollback after BEGIN succeeds.
			if tc.rollbackOnBeginError {
				lastCall = bh.EXPECT().Exec(reqCtx, "rollback;").Return(nil).After(lastCall)
			}
			bh.EXPECT().Close().After(lastCall)

			require.ErrorIs(t, tc.run(reqCtx, ses), wantErr)
			require.True(t, opts.cancelTxnCreateWithRequest)
			deadline, ok := beginCtx.Deadline()
			require.True(t, ok)
			require.False(t, deadline.Before(started.Add(creationTimeout)))
			require.False(t, deadline.After(time.Now().Add(creationTimeout)))
			require.ErrorIs(t, beginCtx.Err(), context.Canceled)
			require.NoError(t, reqCtx.Err())
		})
	}
}

func TestOrdinaryBackgroundTxnCreationKeepsCreateTxnTimeout(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newTestSession(t)
	defer ses.Close()

	pu := getPu("")
	previousTxnClient := pu.TxnClient
	previousCreateTxnOpTimeout := pu.SV.CreateTxnOpTimeout.Duration
	t.Cleanup(func() {
		pu.TxnClient = previousTxnClient
		pu.SV.CreateTxnOpTimeout.Duration = previousCreateTxnOpTimeout
	})
	const createTimeout = time.Hour
	pu.SV.CreateTxnOpTimeout.Duration = createTimeout

	deadlineC := make(chan time.Time, 1)
	wantErr := moerr.NewInternalErrorNoCtx("stop after context capture")
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ timestamp.Timestamp, _ ...client.TxnOption) (client.TxnOperator, error) {
			deadline, _ := ctx.Deadline()
			deadlineC <- deadline
			return nil, wantErr
		},
	)
	pu.TxnClient = txnClient

	bh := ses.InitBackExec(nil, "", fakeDataSetFetcher2).(*backExec)
	defer bh.Close()
	requestCtx, cancelRequest := context.WithTimeout(
		defines.AttachAccountId(context.Background(), sysAccountID),
		time.Second,
	)
	defer cancelRequest()
	started := time.Now()
	err := bh.backSes.GetTxnHandler().createTxnOpUnsafe(&ExecCtx{
		reqCtx: requestCtx,
		ses:    bh.backSes,
	})
	require.ErrorIs(t, err, wantErr)
	gotDeadline := <-deadlineC
	require.False(t, gotDeadline.IsZero())
	require.WithinDuration(t, started.Add(createTimeout), gotDeadline, time.Second,
		"ordinary transaction creation must retain CreateTxnOpTimeout ownership")
}

func TestTxnHandlerDoesNotOwnKafkaProgress(t *testing.T) {
	newState := func(t *testing.T) (*Session, *ExecCtx, *testTxnOp) {
		t.Helper()
		ctrl := gomock.NewController(t)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		ses := newTestSession(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		ses.txnHandler.storage = eng

		op := newTestTxnOp()
		op.meta = txn.TxnMeta{ID: []byte{1}, Status: txn.TxnStatus_Active}
		ses.txnHandler.txnOp = op
		ses.txnHandler.txnCtx = ctx

		execCtx := &ExecCtx{reqCtx: ctx}
		execCtx.ses = ses
		return ses, execCtx, op
	}

	t.Run("commit leaves publication to statement terminal", func(t *testing.T) {
		ses, execCtx, op := newState(t)
		defer ses.Close()
		defer execCtx.Close()

		var calls []bool
		ses.EnqueueKafkaProgress(func(publish bool) { calls = append(calls, publish) })
		execCtx.stmt = &tree.CommitTransaction{}
		execCtx.txnOpt = FeTxnOption{byCommit: true, autoCommit: false}

		require.NoError(t, ses.GetTxnHandler().Commit(execCtx))
		require.Equal(t, 1, op.commitCalls)
		require.Empty(t, calls)
		require.Len(t, ses.kafkaProgressQueue, 1)

		// executeStmtWithResponse owns this terminal action.
		ses.FinalizeKafkaProgress(true)
		require.Equal(t, []bool{true}, calls)
		require.Empty(t, ses.kafkaProgressQueue)
	})

	t.Run("rollback leaves discard to statement terminal", func(t *testing.T) {
		ses, execCtx, op := newState(t)
		defer ses.Close()
		defer execCtx.Close()

		var calls []bool
		ses.EnqueueKafkaProgress(func(publish bool) { calls = append(calls, publish) })
		execCtx.stmt = &tree.RollbackTransaction{}
		execCtx.txnOpt = FeTxnOption{byRollback: true, autoCommit: false}

		require.NoError(t, ses.GetTxnHandler().Rollback(execCtx))
		require.Equal(t, 1, op.rollbackCalls)
		require.Empty(t, calls)
		require.Len(t, ses.kafkaProgressQueue, 1)

		// executeStmtWithResponse owns this terminal action.
		ses.FinalizeKafkaProgress(false)
		require.Equal(t, []bool{false}, calls)
		require.Empty(t, ses.kafkaProgressQueue)
	})
}

func TestFinishTxnRollsBackWhenRequestIsCancelled(t *testing.T) {
	for _, tc := range []struct {
		name string
		stmt tree.Statement
	}{
		{name: "insert", stmt: &tree.Insert{}},
		// LOAD DATA executes its fanout scopes before the frontend owns the
		// statement terminal action.  A canceled request must therefore take
		// the same no-commit/rollback path after those scopes have returned.
		{name: "load data", stmt: &tree.Load{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountID)
			ses := newTestSession(t)
			defer ses.Close()
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Hints().Return(engine.Hints{
				CommitOrRollbackTimeout: time.Second,
			}).AnyTimes()
			ses.txnHandler.storage = eng

			txnOp := newTestTxnOp()
			txnOp.meta = txn.TxnMeta{
				ID:     []byte{1, 2, 3, 4},
				Status: txn.TxnStatus_Active,
			}
			txnOp.wp.readonly = false
			ses.txnHandler.txnOp = txnOp
			ses.txnHandler.txnCtx = ctx
			ses.txnHandler.shareTxn = false

			reqCtx, cancel := context.WithCancel(ctx)
			cancel()
			execCtx := &ExecCtx{reqCtx: reqCtx}
			execCtx.ses = ses
			execCtx.stmt = tc.stmt
			execCtx.txnOpt = FeTxnOption{autoCommit: true}

			err := finishTxnFunc(ses, nil, execCtx)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 0, txnOp.commitCalls)
			require.Equal(t, 1, txnOp.rollbackCalls)
		})
	}
}

func TestLineageOwnerLifecycleValidationCoversEveryTerminalCommitPath(t *testing.T) {
	type terminalCommitPath struct {
		name string
		run  func(*TxnHandler, *ExecCtx) error
	}
	paths := []terminalCommitPath{
		{
			name: "implicit commit before rename",
			run: func(th *TxnHandler, execCtx *ExecCtx) error {
				execCtx.stmt = &tree.RenameTable{}
				return th.commitBeforeStatement(execCtx)
			},
		},
		{
			name: "explicit commit",
			run: func(th *TxnHandler, execCtx *ExecCtx) error {
				execCtx.txnOpt.byCommit = true
				return th.Commit(execCtx)
			},
		},
		{
			name: "replacement begin",
			run: func(th *TxnHandler, execCtx *ExecCtx) error {
				execCtx.txnOpt.byBegin = true
				execCtx.txnOpt.autoCommit = true
				return th.Create(execCtx)
			},
		},
		{
			name: "enable autocommit",
			run: func(th *TxnHandler, execCtx *ExecCtx) error {
				return th.SetAutocommit(execCtx, false, true)
			},
		},
	}

	for _, path := range paths {
		t.Run(path.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountID)
			ses := newTestSession(t)
			t.Cleanup(ses.Close)
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Hints().Return(engine.Hints{
				CommitOrRollbackTimeout: time.Second,
			}).AnyTimes()
			ses.txnHandler.storage = eng

			op := newTestTxnOp()
			op.meta = txn.TxnMeta{ID: []byte{1}, Status: txn.TxnStatus_Active}
			ses.txnHandler.txnOp = op
			ses.txnHandler.txnCtx = ctx
			ses.txnHandler.optionBits = OPTION_BEGIN | OPTION_NOT_AUTOCOMMIT
			ses.txnHandler.lineageOwnerLifecycleValidation = true

			wantErr := errors.New("lifecycle validation failed")
			sqlExecutor := &lineageLifecycleCommitSQLExecutor{
				err: wantErr,
				beforeExec: func() {
					require.Zero(t, op.commitCalls,
						"lifecycle validation must precede physical commit")
				},
			}
			rt := moruntime.ServiceRuntime(ses.GetService())
			oldExecutor, hadOldExecutor := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			if hadOldExecutor {
				require.True(t, rt.CompareAndDeleteGlobalVariables(
					moruntime.InternalSQLExecutor, oldExecutor))
			}
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, sqlExecutor)
			t.Cleanup(func() {
				require.True(t, rt.CompareAndDeleteGlobalVariables(
					moruntime.InternalSQLExecutor, sqlExecutor))
				if hadOldExecutor {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, oldExecutor)
				}
			})

			execCtx := &ExecCtx{reqCtx: ctx}
			execCtx.ses = ses
			t.Cleanup(execCtx.Close)
			err := path.run(ses.GetTxnHandler(), execCtx)

			require.ErrorIs(t, err, wantErr)
			require.Equal(t, []string{
				databranchutils.LineageOwnerLifecycleLockSQL(),
			}, sqlExecutor.sqls)
			require.Len(t, sqlExecutor.opts, 1)
			require.Same(t, op, sqlExecutor.opts[0].Txn())
			require.Zero(t, op.commitCalls)
			require.Equal(t, 1, op.rollbackCalls)
			require.False(t, ses.GetTxnHandler().InActiveTxn())
		})
	}
}

func TestCommitUsesRequestContext(t *testing.T) {
	type requestContextKey struct{}

	ctrl := gomock.NewController(t)
	txnCtx := defines.AttachAccountId(context.Background(), sysAccountID)
	marker := "request-context"
	reqCtx := context.WithValue(txnCtx, requestContextKey{}, marker)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	txnOp.wp.readonly = false
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = txnCtx
	ses.txnHandler.shareTxn = false

	execCtx := &ExecCtx{reqCtx: reqCtx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Insert{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}

	require.NoError(t, finishTxnFunc(ses, nil, execCtx))
	require.Equal(t, 1, txnOp.commitCalls)
	require.Equal(t, marker, txnOp.commitCtx.Value(requestContextKey{}))
}

func TestReadOnlyCommitIgnoresKillDuringCommit(t *testing.T) {
	type requestContextKey struct{}

	ctrl := gomock.NewController(t)
	txnCtx := defines.AttachAccountId(context.Background(), sysAccountID)
	marker := "request-context"
	reqCtx, cancel := context.WithCancel(context.WithValue(txnCtx, requestContextKey{}, marker))
	ses := newTestSession(t)
	defer ses.Close()
	ses.setRoutine(&Routine{})
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	txnOp.commitCheckContext = true
	txnOp.commitHook = cancel
	txnOp.wp.readonly = true
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = txnCtx
	ses.txnHandler.shareTxn = false

	execCtx := &ExecCtx{reqCtx: reqCtx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Select{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}

	require.NoError(t, finishTxnFunc(ses, nil, execCtx))
	require.ErrorIs(t, reqCtx.Err(), context.Canceled)
	require.NotNil(t, txnOp.commitCtx)
	require.Nil(t, txnOp.commitCtx.Value(requestContextKey{}))
	require.Equal(t, 1, txnOp.commitCalls)
	require.Equal(t, 0, txnOp.rollbackCalls)
}

func TestWritableDQLCommitPropagatesKillDuringCommit(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnCtx := defines.AttachAccountId(context.Background(), sysAccountID)
	reqCtx, cancel := context.WithCancel(txnCtx)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	txnOp.commitCheckContext = true
	txnOp.commitHook = cancel
	txnOp.wp.readonly = false
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = txnCtx
	ses.txnHandler.shareTxn = false

	execCtx := &ExecCtx{reqCtx: reqCtx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Select{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}

	err := finishTxnFunc(ses, nil, execCtx)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, reqCtx.Err(), context.Canceled)
	require.Equal(t, 1, txnOp.commitCalls)
	require.Equal(t, 0, txnOp.rollbackCalls)
	require.Equal(t, txn.TxnStatus_Active, txnOp.meta.Status)
}

func TestCommitTxnUnknownInvalidatesTxnOperator(t *testing.T) {
	convey.Convey("commit ErrTxnUnknown invalidates the frontend txn operator", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		ses := newTestSession(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		ses.txnHandler.storage = eng

		txnOp := newTestTxnOp()
		txnOp.meta = txn.TxnMeta{
			ID:     []byte{1, 2, 3, 4},
			Status: txn.TxnStatus_Active,
		}
		txnOp.commitErr = moerr.NewTxnUnknown(ctx, "test")
		txnOp.wp.SetHaveDDL(true)
		ses.txnHandler.txnOp = txnOp
		ses.txnHandler.txnCtx = ctx
		ses.txnHandler.shareTxn = false

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses
		ec.stmt = &tree.Insert{}
		ec.txnOpt = FeTxnOption{autoCommit: true}

		err := finishTxnFunc(ses, nil, ec)
		convey.So(moerr.IsMoErrCode(err, moerr.ErrTxnUnknown), convey.ShouldBeTrue)
		convey.So(txnOp.commitCalls, convey.ShouldEqual, 1)
		convey.So(txnOp.rollbackCalls, convey.ShouldEqual, 0)
		convey.So(ses.getDDLVersion(), convey.ShouldEqual, uint64(1))
		convey.So(ses.GetTxnHandler().GetTxn(), convey.ShouldBeNil)
		convey.So(ses.GetTxnHandler().InActiveTxn(), convey.ShouldBeFalse)
	})
}

func TestCommitJoinedTxnUnknownDoesNotRollback(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	ses.txnHandler.storage = eng
	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	unknown := moerr.NewTxnUnknown(ctx, "test")
	txnOp.commitErr = errors.Join(moerr.NewInternalErrorNoCtx("cleanup"), unknown)
	ses.txnHandler.txnOp, ses.txnHandler.txnCtx = txnOp, ctx
	ec := &ExecCtx{reqCtx: ctx}
	ec.ses, ec.stmt, ec.txnOpt = ses, &tree.Insert{}, FeTxnOption{autoCommit: true}
	err := finishTxnFunc(ses, nil, ec)
	require.Same(t, unknown, moerr.FindTxnUnknown(err))
	require.Equal(t, 1, txnOp.commitCalls)
	require.Zero(t, txnOp.rollbackCalls)
	require.Nil(t, ses.GetTxnHandler().GetTxn())
}

// The unknown commit can be of an inner transaction, such as the one of DROP
// SNAPSHOT. The session must not keep its own one: the next statement would be in it.
func TestInnerTxnUnknownRollsBackTxnOfSession(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	ses.txnHandler.storage = eng
	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	ses.txnHandler.txnOp, ses.txnHandler.txnCtx = txnOp, ctx
	ec := &ExecCtx{reqCtx: ctx}
	ec.ses, ec.stmt, ec.txnOpt = ses, &tree.DropSnapShot{}, FeTxnOption{autoCommit: true}
	unknown := moerr.NewTxnUnknown(ctx, "inner")
	err := finishTxnFunc(ses, unknown, ec)
	require.Same(t, unknown, moerr.FindTxnUnknown(err))
	require.Zero(t, txnOp.commitCalls)
	require.Equal(t, 1, txnOp.rollbackCalls)
	require.Nil(t, ses.GetTxnHandler().GetTxn())
}

func TestFinishTxnPreservesEOFOnRollback(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = ctx
	ses.txnHandler.shareTxn = false

	execCtx := &ExecCtx{reqCtx: ctx}
	execCtx.ses = ses
	execCtx.stmt = &tree.Select{}
	execCtx.txnOpt = FeTxnOption{autoCommit: true}

	var err error
	require.NotPanics(t, func() {
		err = finishTxnFunc(ses, io.EOF, execCtx)
	})
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 1, txnOp.rollbackCalls)
	require.Nil(t, ses.GetTxnHandler().GetTxn())
}

func TestCommitFailureAdvancesSessionGeneration(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	txnOp.wp.SetHaveDDL(true)
	txnOp.commitErr = moerr.NewInternalError(ctx, "commit failed")
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = ctx
	ses.txnHandler.shareTxn = false

	ec := &ExecCtx{reqCtx: ctx}
	ec.ses = ses
	ec.stmt = &tree.Select{}
	ec.txnOpt = FeTxnOption{autoCommit: true}

	err := finishTxnFunc(ses, nil, ec)
	if err == nil {
		t.Fatal("expected commit failure")
	}
	if txnOp.commitCalls != 1 {
		t.Fatalf("expected one commit call, got %d", txnOp.commitCalls)
	}
	if got := ses.getDDLVersion(); got != 1 {
		t.Fatalf("unexpected DDL generation: got %d, want 1", got)
	}
}

func TestFinishTxnReconnectErrorRollsBackExplicitTxn(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	require.NoError(t, ses.SetSessionSysVar(ctx, "mo_rollback_txn_on_error", int64(0)))
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()
	ses.txnHandler.storage = eng
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1, 2, 3, 4}, Status: txn.TxnStatus_Active}
	op.wp.SetHaveDDL(true)
	op.wp.stack = []uint64{0}
	op.wp.stmtId = 1
	ses.txnHandler.txnOp = op
	ses.txnHandler.txnCtx = ctx
	ses.txnHandler.optionBits |= OPTION_BEGIN
	ec := &ExecCtx{reqCtx: ctx}
	ec.ses = ses
	ec.stmt = &tree.Delete{}
	ec.txnOpt = FeTxnOption{autoCommit: true}

	reconnectErr := moerr.NewRetryForCNRollingRestart()
	require.Same(t, reconnectErr, finishTxnFunc(ses, reconnectErr, ec))
	require.Equal(t, 1, op.rollbackCalls)
	require.Nil(t, ses.txnHandler.txnOp)
	require.Equal(t, []uint64{0}, op.wp.stack, "whole-txn failure must not select statement-only rollback")
	require.Equal(t, uint64(1), ses.getDDLVersion())
}

func TestRollbackDDLAdvancesSessionGeneration(t *testing.T) {
	tests := []struct {
		name            string
		haveDDL         bool
		rollbackError   bool
		statementError  bool
		expectedVersion uint64
	}{
		{
			name:            "explicit rollback with DDL",
			haveDDL:         true,
			expectedVersion: 1,
		},
		{
			name:            "error rollback with DDL",
			haveDDL:         true,
			statementError:  true,
			expectedVersion: 1,
		},
		{
			name:            "rollback without DDL",
			expectedVersion: 0,
		},
		{
			name:            "failed rollback with DDL",
			haveDDL:         true,
			rollbackError:   true,
			expectedVersion: 1,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ctx := defines.AttachAccountId(context.Background(), sysAccountID)
			ses := newTestSession(t)
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Hints().Return(engine.Hints{
				CommitOrRollbackTimeout: time.Second,
			}).AnyTimes()
			ses.txnHandler.storage = eng

			txnOp := newTestTxnOp()
			txnOp.meta = txn.TxnMeta{
				ID:     []byte{1, 2, 3, 4},
				Status: txn.TxnStatus_Active,
			}
			txnOp.wp.SetHaveDDL(test.haveDDL)
			if test.rollbackError {
				txnOp.mod = modRollbackError
			}
			ses.txnHandler.txnOp = txnOp
			ses.txnHandler.txnCtx = ctx
			ses.txnHandler.shareTxn = false

			ec := &ExecCtx{reqCtx: ctx}
			ec.ses = ses
			ec.stmt = &tree.RollbackTransaction{}
			ec.txnOpt = FeTxnOption{autoCommit: true}

			var err error
			if test.statementError {
				ec.stmt = &tree.Select{}
				err = finishTxnFunc(
					ses,
					moerr.NewInternalError(ctx, "statement failed"),
					ec,
				)
			} else {
				ec.txnOpt.byRollback = true
				err = ses.GetTxnHandler().Rollback(ec)
			}
			if test.rollbackError && err == nil {
				t.Fatal("expected rollback failure")
			}
			if !test.rollbackError && test.statementError && err == nil {
				t.Fatal("expected the original statement failure")
			}
			if !test.rollbackError && !test.statementError && err != nil {
				t.Fatalf("rollback failed: %v", err)
			}
			if txnOp.rollbackCalls != 1 {
				t.Fatalf("expected one rollback call, got %d", txnOp.rollbackCalls)
			}
			if got := ses.getDDLVersion(); got != test.expectedVersion {
				t.Fatalf(
					"unexpected DDL generation: got %d, want %d",
					got,
					test.expectedVersion,
				)
			}
		})
	}
}

func TestCommitPanicRollbackAdvancesSessionGeneration(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Hints().Return(engine.Hints{
		CommitOrRollbackTimeout: time.Second,
	}).AnyTimes()
	ses.txnHandler.storage = eng

	txnOp := newTestTxnOp()
	txnOp.meta = txn.TxnMeta{
		ID:     []byte{1, 2, 3, 4},
		Status: txn.TxnStatus_Active,
	}
	txnOp.wp.SetHaveDDL(true)
	txnOp.commitPanic = true
	ses.txnHandler.txnOp = txnOp
	ses.txnHandler.txnCtx = ctx
	ses.txnHandler.shareTxn = false

	ec := &ExecCtx{reqCtx: ctx}
	ec.ses = ses
	ec.stmt = &tree.Select{}
	ec.txnOpt = FeTxnOption{autoCommit: true}

	err := finishTxnFunc(ses, nil, ec)
	if err == nil {
		t.Fatal("expected commit panic error")
	}
	if txnOp.commitCalls != 1 {
		t.Fatalf("expected one commit call, got %d", txnOp.commitCalls)
	}
	if txnOp.rollbackCalls != 1 {
		t.Fatalf("expected one rollback call, got %d", txnOp.rollbackCalls)
	}
	if got := ses.getDDLVersion(); got != 1 {
		t.Fatalf("unexpected DDL generation: got %d, want 1", got)
	}
}

func TestTempTableAliasesFollowTransactionLifecycle(t *testing.T) {
	type testState struct {
		ses   *Session
		op    *testTxnOp
		exec  *ExecCtx
		close func()
	}
	newState := func(t *testing.T, txnID byte) testState {
		ctrl := gomock.NewController(t)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		ses := newTestSession(t)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()
		ses.txnHandler.storage = eng

		op := newTestTxnOp()
		op.meta = txn.TxnMeta{
			ID:     []byte{txnID},
			Status: txn.TxnStatus_Active,
		}
		ses.txnHandler.txnOp = op
		ses.txnHandler.txnCtx = ctx
		ses.txnHandler.shareTxn = false
		ses.txnHandler.optionBits = OPTION_BEGIN | OPTION_AUTOCOMMIT

		execCtx := &ExecCtx{reqCtx: ctx}
		execCtx.ses = ses
		execCtx.stmt = &tree.Select{}
		execCtx.txnOpt = FeTxnOption{autoCommit: true}
		return testState{
			ses:  ses,
			op:   op,
			exec: execCtx,
			close: func() {
				execCtx.Close()
				ctrl.Finish()
			},
		}
	}

	t.Run("commit preserves aliases", func(t *testing.T) {
		state := newState(t, 1)
		defer state.close()
		state.ses.AddTempTable("db", "created", "real-created")
		state.exec.txnOpt.byCommit = true

		require.NoError(t, state.ses.GetTxnHandler().Commit(state.exec))

		realName, ok := state.ses.GetTempTable("db", "created")
		require.True(t, ok)
		require.Equal(t, "real-created", realName)
		require.Empty(t, state.ses.tempTableTxnJournals)
	})

	t.Run("rollback restores aliases", func(t *testing.T) {
		state := newState(t, 2)
		defer state.close()
		state.ses.AddTempTable("db", "created", "real-created")
		state.exec.txnOpt.byRollback = true

		require.NoError(t, state.ses.GetTxnHandler().Rollback(state.exec))

		_, ok := state.ses.GetTempTable("db", "created")
		require.False(t, ok)
		require.Empty(t, state.ses.tempTableTxnJournals)
	})

	t.Run("statement rollback preserves prior transaction changes", func(t *testing.T) {
		state := newState(t, 3)
		defer state.close()
		state.ses.AddTempTable("db", "committed-statement", "real-committed")
		state.ses.commitTempTableStatement(
			tempTableTxnKey(state.op),
			tempTableStatementKey(state.ses, false),
		)
		state.op.wp.StartStatement()
		require.NoError(t, state.op.wp.IncrStatementID(context.Background(), false))
		state.ses.AddTempTable("db", "failed-statement", "real-failed")

		require.NoError(t, state.ses.GetTxnHandler().Rollback(state.exec))

		_, ok := state.ses.GetTempTable("db", "failed-statement")
		require.False(t, ok)
		realName, ok := state.ses.GetTempTable("db", "committed-statement")
		require.True(t, ok)
		require.Equal(t, "real-committed", realName)
		require.True(t, state.ses.GetTxnHandler().InActiveTxn())
		state.op.wp.EndStatement()
	})

	t.Run("known commit failure restores aliases", func(t *testing.T) {
		state := newState(t, 4)
		defer state.close()
		state.ses.addTempTable("db", "existing", "real-existing", "", "")
		state.ses.RemoveTempTable("db", "existing")
		state.ses.AddTempTable("db", "created", "real-created")
		state.op.commitErr = moerr.NewInternalErrorNoCtx("commit failed")
		state.exec.txnOpt.byCommit = true

		require.ErrorContains(t, state.ses.GetTxnHandler().Commit(state.exec), "commit failed")

		realName, ok := state.ses.GetTempTable("db", "existing")
		require.True(t, ok)
		require.Equal(t, "real-existing", realName)
		_, ok = state.ses.GetTempTable("db", "created")
		require.False(t, ok)
		require.Empty(t, state.ses.tempTableTxnJournals)
	})

	t.Run("unknown commit result preserves aliases for cleanup", func(t *testing.T) {
		state := newState(t, 5)
		defer state.close()
		state.ses.AddTempTable("db", "created", "real-created")
		state.op.commitErr = moerr.NewTxnUnknown(state.exec.reqCtx, "test")
		state.exec.txnOpt.byCommit = true

		err := state.ses.GetTxnHandler().Commit(state.exec)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnUnknown))

		realName, ok := state.ses.GetTempTable("db", "created")
		require.True(t, ok)
		require.Equal(t, "real-created", realName)
		require.Empty(t, state.ses.tempTableTxnJournals)
	})
}

var _ TxnOperator = new(testTxnOp)

const (
	modRollbackError = 1
)

type testTxnOp struct {
	meta                 txn.TxnMeta
	wp                   *testWorkspace
	mod                  int
	commitTS             timestamp.Timestamp
	commitErr            error
	commitPanic          bool
	commitCalls          int
	commitCtx            context.Context
	commitHook           func()
	commitCheckContext   bool
	rollbackCalls        int
	checkLockTableBinds  func(context.Context) error
	checkLockTableChecks int
}

func newTestTxnOp() *testTxnOp {
	return &testTxnOp{
		wp: newTestWorkspace(),
	}
}

func (txnop *testTxnOp) GetOverview() client.TxnOverview {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) CloneSnapshotOp(snapshot timestamp.Timestamp) client.TxnOperator {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) IsSnapOp() bool {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Txn() txn.TxnMeta {
	return txnop.meta
}

func (txnop *testTxnOp) TxnOptions() txn.TxnOptions {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) TxnRef() *txn.TxnMeta {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Snapshot() (txn.CNTxnSnapshot, error) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) UpdateSnapshot(ctx context.Context, ts timestamp.Timestamp) error {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) SnapshotTS() timestamp.Timestamp {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) SetSnapshotTS(ts timestamp.Timestamp) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) CreateTS() timestamp.Timestamp {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Status() txn.TxnStatus {
	return txnop.meta.Status
}

func (txnop *testTxnOp) ApplySnapshot(data []byte) error {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Read(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Write(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) WriteAndCommit(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Commit(ctx context.Context) error {
	txnop.commitCalls++
	txnop.commitCtx = ctx
	if txnop.commitHook != nil {
		txnop.commitHook()
	}
	if txnop.commitCheckContext {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if txnop.commitPanic {
		panic("commit panic")
	}
	if txnop.commitErr != nil {
		return txnop.commitErr
	}
	txnop.meta.CommitTS = txnop.commitTS
	txnop.meta.Status = txn.TxnStatus_Committed
	return nil
}

func (txnop *testTxnOp) Rollback(ctx context.Context) error {
	txnop.rollbackCalls++
	if txnop.mod == modRollbackError {
		return moerr.NewInternalErrorNoCtx("throw error")
	}
	txnop.meta.Status = txn.TxnStatus_Aborted
	return nil
}

func (txnop *testTxnOp) AddLockTable(locktable lock.LockTable) error {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) HasLockTable(table uint64) bool {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) CheckLockTableBinds(ctx context.Context) error {
	txnop.checkLockTableChecks++
	if txnop.checkLockTableBinds != nil {
		return txnop.checkLockTableBinds(ctx)
	}
	return nil
}

func (txnop *testTxnOp) AddWaitLock(tableID uint64, rows [][]byte, opt lock.LockOptions) uint64 {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) RemoveWaitLock(key uint64) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) LockSkipped(tableID uint64, mode lock.LockMode) bool {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) GetWaitActiveCost() time.Duration {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) AddWorkspace(workspace client.Workspace) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) GetWorkspace() client.Workspace {
	return txnop.wp
}

func (txnop *testTxnOp) AppendEventCallback(event client.EventType, callbacks ...client.TxnEventCallback) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Debug(ctx context.Context, ops []txn.TxnRequest) (*rpc.SendResult, error) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) EnterRunSqlWithTokenAndSQL(_ context.CancelFunc, _ string) uint64 {
	return 1
}

func (txnop *testTxnOp) ExitRunSqlWithToken(_ uint64) {
}

func (txnop *testTxnOp) EnterIncrStmt() {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) ExitIncrStmt() {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) EnterRollbackStmt() {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) ExitRollbackStmt() {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) SetFootPrints(id int, enter bool) {

}

func (txnop *testTxnOp) Set(string, any) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Get(string) (any, bool) {
	//TODO implement me
	panic("implement me")
}

func (txnop *testTxnOp) Delete(string) {
	//TODO implement me
	panic("implement me")
}

// TestAutocommitStatusSync tests that autocommit status is correctly preserved
// after transaction commit/rollback. This is the fix for the issue where
// SET autocommit=0 changes were being overwritten by invalidateTxnUnsafe.
func TestAutocommitStatusSync(t *testing.T) {
	convey.Convey("autocommit status sync after SET autocommit=0", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		// Case 1: SET autocommit=0 should preserve status after commit
		// This is the main bug case - autocommit status was being reset to ON
		convey.Convey("SET autocommit=0 preserves status after commit", func() {
			// Start with autocommit=true (default)
			ec.txnOpt = FeTxnOption{autoCommit: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify initial state: autocommit is ON
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)

			// Execute SET autocommit=0 (on -> off)
			err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
			convey.So(err, convey.ShouldBeNil)

			// Verify: autocommit should be OFF in serverStatus
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT), convey.ShouldBeFalse)

			// The fix ensures that after SetAutocommit commits the txn,
			// invalidateTxnUnsafe preserves the autocommit=OFF status
			// Before the fix: serverStatus would be reset to 0x0002 (AUTOCOMMIT=ON)
			// After the fix: serverStatus should remain 0x0000 (AUTOCOMMIT=OFF)
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))
		})
	})

	convey.Convey("autocommit status sync after SET autocommit=1", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		// Case 2: SET autocommit=1 (off -> on) should work correctly
		convey.Convey("SET autocommit=1 from OFF state", func() {
			// Start with autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: autocommit is OFF
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Execute SET autocommit=1 (off -> on)
			err = ses.GetTxnHandler().SetAutocommit(ec, false, true)
			convey.So(err, convey.ShouldBeNil)

			// Verify: autocommit should be ON
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeFalse)
		})
	})

	convey.Convey("autocommit status multiple transitions", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		// Case 3: Multiple transitions ON -> OFF -> ON
		convey.Convey("ON -> OFF -> ON transitions", func() {
			// Start with autocommit=true
			ec.txnOpt = FeTxnOption{autoCommit: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify initial: autocommit ON
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)

			// Transition 1: ON -> OFF
			err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
			convey.So(err, convey.ShouldBeNil)
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Create a new transaction with autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false}
			err = ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: still OFF after new txn creation
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Transition 2: OFF -> ON
			err = ses.GetTxnHandler().SetAutocommit(ec, false, true)
			convey.So(err, convey.ShouldBeNil)
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)
		})
	})
}

// TestInvalidateTxnUnsafePreservesAutocommit tests that invalidateTxnUnsafe
// correctly preserves autocommit-related flags while clearing transaction flags.
func TestInvalidateTxnUnsafePreservesAutocommit(t *testing.T) {
	convey.Convey("invalidateTxnUnsafe preserves autocommit flags", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		// Test case: After commit, SERVER_STATUS_IN_TRANS should be cleared
		// but SERVER_STATUS_AUTOCOMMIT should be preserved based on session setting
		convey.Convey("commit clears IN_TRANS but preserves AUTOCOMMIT=OFF", func() {
			// Create txn with autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: IN_TRANS is set, AUTOCOMMIT is not set
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, SERVER_STATUS_IN_TRANS)
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Commit the transaction using byCommit flag (simulates COMMIT statement)
			ec.txnOpt.byCommit = true
			err = ses.GetTxnHandler().Commit(ec)
			convey.So(err, convey.ShouldBeNil)

			// After commit: IN_TRANS should be cleared, AUTOCOMMIT should still be OFF
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, uint16(0))
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))
		})

		convey.Convey("commit clears IN_TRANS but preserves AUTOCOMMIT=ON", func() {
			// Create txn with autocommit=true (single-statement mode)
			ec.txnOpt = FeTxnOption{autoCommit: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: IN_TRANS is set, AUTOCOMMIT is set
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, SERVER_STATUS_IN_TRANS)
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)

			// Commit the transaction (in single-statement mode, any statement commits)
			ec.stmt = &tree.Select{}
			err = ses.GetTxnHandler().Commit(ec)
			convey.So(err, convey.ShouldBeNil)

			// After commit: IN_TRANS should be cleared, AUTOCOMMIT should still be ON
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, uint16(0))
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)
		})

		convey.Convey("rollback clears IN_TRANS but preserves AUTOCOMMIT=OFF", func() {
			// Create txn with autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: IN_TRANS is set, AUTOCOMMIT is not set
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, SERVER_STATUS_IN_TRANS)
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Rollback the transaction using byRollback flag (simulates ROLLBACK statement)
			ec.txnOpt.byRollback = true
			err = ses.GetTxnHandler().Rollback(ec)
			convey.So(err, convey.ShouldBeNil)

			// After rollback: IN_TRANS should be cleared, AUTOCOMMIT should still be OFF
			serverStatus = ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_IN_TRANS, convey.ShouldEqual, uint16(0))
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))
		})
	})
}

// TestOptionBitsPreservedAfterInvalidate tests that OPTION_AUTOCOMMIT and
// OPTION_NOT_AUTOCOMMIT are preserved after transaction invalidation,
// while OPTION_BEGIN is correctly cleared.
func TestOptionBitsPreservedAfterInvalidate(t *testing.T) {
	convey.Convey("option bits preserved after invalidate", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		convey.Convey("OPTION_BEGIN is cleared but OPTION_NOT_AUTOCOMMIT preserved after commit", func() {
			// Create txn with BEGIN and autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false, byBegin: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: OPTION_BEGIN and OPTION_NOT_AUTOCOMMIT are set
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)

			// Commit by COMMIT statement
			ec.txnOpt.byCommit = true
			err = ses.GetTxnHandler().Commit(ec)
			convey.So(err, convey.ShouldBeNil)

			// After commit: OPTION_BEGIN should be cleared, OPTION_NOT_AUTOCOMMIT should be preserved
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_NOT_AUTOCOMMIT), convey.ShouldBeTrue)
		})

		convey.Convey("OPTION_AUTOCOMMIT preserved after commit with autocommit=true", func() {
			// Create txn with BEGIN and autocommit=true
			ec.txnOpt = FeTxnOption{autoCommit: true, byBegin: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify: OPTION_BEGIN is set, OPTION_AUTOCOMMIT should be default
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeTrue)

			// Commit by COMMIT statement
			ec.txnOpt.byCommit = true
			err = ses.GetTxnHandler().Commit(ec)
			convey.So(err, convey.ShouldBeNil)

			// After commit: OPTION_BEGIN should be cleared
			convey.So(ses.GetTxnHandler().OptionBitsIsSet(OPTION_BEGIN), convey.ShouldBeFalse)
		})
	})
}

// TestSetAutocommitStatusInResponse verifies that the server status returned
// to the client correctly reflects the autocommit state after SET autocommit.
// This tests the end-to-end scenario described in the bug report.
func TestSetAutocommitStatusInResponse(t *testing.T) {
	convey.Convey("server status in response reflects autocommit state", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitTS timestamp.Timestamp, options ...TxnOption) (client.TxnOperator, error) {
				return newTestTxnOp(), nil
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ses := newTestSession(t)
		getPu("").TxnClient = txnClient
		ses.txnHandler.storage = eng

		ec := &ExecCtx{reqCtx: ctx}
		ec.ses = ses

		// Simulate the bug scenario:
		// 1. Connection starts with autocommit=true
		// 2. Execute SET autocommit=0
		// 3. The server status returned should have AUTOCOMMIT=false
		convey.Convey("SET autocommit=0 returns correct server status", func() {
			// Start with autocommit=true
			ec.txnOpt = FeTxnOption{autoCommit: true}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Execute SET autocommit=0
			err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
			convey.So(err, convey.ShouldBeNil)

			// Get the server status (this is what would be sent to the client)
			serverStatus := ses.GetTxnHandler().GetServerStatus()

			// Bug scenario: Before fix, serverStatus would have AUTOCOMMIT bit set (0x0002)
			// After fix, serverStatus should NOT have AUTOCOMMIT bit set
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Note: We don't check IN_TRANS here because after SetAutocommit commits the
			// current transaction, a new one may be started depending on the session state
		})

		convey.Convey("SET autocommit=1 returns correct server status", func() {
			// Start with autocommit=false
			ec.txnOpt = FeTxnOption{autoCommit: false}
			err := ses.GetTxnHandler().Create(ec)
			convey.So(err, convey.ShouldBeNil)

			// Verify autocommit is OFF
			serverStatus := ses.GetTxnHandler().GetServerStatus()
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, uint16(0))

			// Execute SET autocommit=1
			err = ses.GetTxnHandler().SetAutocommit(ec, false, true)
			convey.So(err, convey.ShouldBeNil)

			// Get the server status
			serverStatus = ses.GetTxnHandler().GetServerStatus()

			// serverStatus should have AUTOCOMMIT bit set
			convey.So(serverStatus&SERVER_STATUS_AUTOCOMMIT, convey.ShouldEqual, SERVER_STATUS_AUTOCOMMIT)
		})
	})
}

func TestSequenceDefaultRequiresPessimisticMode(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want bool
	}{
		{"create table t(a int default 1)", false},
		{"create table t(a varchar(50) default 'nextval(''s'')')", false},
		{"create table t(a bigint default nextval('s'))", true},
		{"create table t(a bigint default coalesce(currval('s'), 0))", true},
		{"create table t like src", true},
		{"create table t as select * from src", true},
		{"create temporary table t(a bigint default nextval('s'))", false},
	} {
		stmt := parseSingleStatement(t, tc.sql)
		require.Equal(t, tc.want, requiresPessimisticLifecycleModeTxn(nil, stmt, ""), tc.sql)
		require.False(t, requiresPessimisticObjectLifecycleTxn(nil, stmt, ""), tc.sql)
		stmt.Free()
	}
}

func TestRequiresPessimisticObjectLifecycleTxn(t *testing.T) {
	persistent := tree.NewTableName(tree.Identifier("persistent"), tree.ObjectNamePrefix{
		SchemaName: tree.Identifier("db"), ExplicitSchema: true,
	}, nil)
	for _, stmt := range []tree.Statement{
		&tree.TruncateTable{},
		&tree.CreatePitr{},
		&tree.DropPitr{},
		&tree.AlterPitr{},
		&tree.DropDatabase{},
		&tree.DropTable{Names: tree.TableNames{persistent}},
		&tree.DropView{},
		&tree.DropSequence{},
		&tree.AlterView{},
		&tree.AlterSequence{},
		&tree.CreateView{Replace: true},
		&tree.DataBranchDeleteTable{},
		&tree.DataBranchDeleteDatabase{},
		&tree.DataBranchDiff{},
		&tree.DataBranchMerge{},
		&tree.DataBranchPick{},
	} {
		require.True(t, requiresPessimisticObjectLifecycleTxn(nil, stmt, ""))
	}
	require.False(t, requiresPessimisticObjectLifecycleTxn(nil, &tree.CreateTable{}, ""))
	require.False(t, requiresPessimisticObjectLifecycleTxn(nil, &tree.CreateTable{Temporary: true}, ""))
	require.True(t, requiresPessimisticObjectLifecycleTxn(nil, &tree.CreateView{}, ""))
	require.False(t, requiresPessimisticObjectLifecycleTxn(nil, &tree.DropTable{Temporary: true}, ""))
	require.False(t, requiresPessimisticObjectLifecycleTxn(nil, &tree.Select{}, ""))

	ses := &Session{tempTables: make(map[string]string), tempTablesRev: make(map[string]string)}
	ses.AddTempTable("db", "alias", "__mo_temp_alias")
	alias := tree.NewTableName(tree.Identifier("alias"), tree.ObjectNamePrefix{
		SchemaName: tree.Identifier("db"), ExplicitSchema: true,
	}, nil)
	require.False(t, requiresPessimisticObjectLifecycleTxn(ses, &tree.DropTable{
		Names: tree.TableNames{alias},
	}, ""))
	require.True(t, requiresPessimisticObjectLifecycleTxn(ses, &tree.DropTable{
		Names: tree.TableNames{alias, persistent},
	}, ""))

	for _, stmt := range []tree.Statement{
		&tree.AlterTable{},
		&tree.RenameTable{},
		&tree.CloneTable{},
		&tree.CloneDatabase{},
		&tree.DataBranchCreateTable{},
		&tree.DataBranchCreateDatabase{},
	} {
		require.True(t, requiresPessimisticLifecycleModeTxn(nil, stmt, ""))
		require.False(t, requiresPessimisticObjectLifecycleTxn(nil, stmt, ""))
	}
	require.False(t, requiresPessimisticLifecycleModeTxn(nil, &tree.TruncateTable{}, ""))
	require.False(t, requiresPessimisticLifecycleModeTxn(nil, &tree.Select{}, ""))

	// The session alias wins over a persistent table of the same name, while
	// qualified names and prepared-statement default databases remain scoped.
	temp := tree.NewTableName(tree.Identifier("alias"), tree.ObjectNamePrefix{}, nil)
	qualifiedTemp := tree.NewTableName(tree.Identifier("alias"), tree.ObjectNamePrefix{
		SchemaName: tree.Identifier("db"), ExplicitSchema: true,
	}, nil)
	qualifiedOther := tree.NewTableName(tree.Identifier("alias"), tree.ObjectNamePrefix{
		SchemaName: tree.Identifier("other"), ExplicitSchema: true,
	}, nil)
	require.False(t, requiresPessimisticLifecycleModeTxn(ses, &tree.AlterTable{Table: temp}, "db"))
	require.False(t, requiresPessimisticLifecycleModeTxn(ses, &tree.AlterTable{Table: qualifiedTemp}, "other"))
	require.True(t, requiresPessimisticLifecycleModeTxn(ses, &tree.AlterTable{Table: temp}, "other"))
	require.True(t, requiresPessimisticLifecycleModeTxn(ses, &tree.AlterTable{Table: qualifiedOther}, "db"))
	require.True(t, requiresPessimisticLifecycleModeTxn(nil, &tree.AlterTable{Table: qualifiedTemp}, "db"))
}

func TestCreateRollsBackPublishedGenerationOnStorageInitFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()

	storageErr := moerr.NewInternalErrorNoCtx("storage initialization failed")
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(storageErr)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second})
	ses.GetTxnHandler().storage = eng

	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{1}, Status: txn.TxnStatus_Active}
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil)
	originalTxnClient := getPu("").TxnClient
	defer func() { getPu("").TxnClient = originalTxnClient }()
	getPu("").TxnClient = txnClient

	err := ses.GetTxnHandler().Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		stmt:   &tree.Select{},
		txnOpt: FeTxnOption{autoCommit: true},
	})
	require.ErrorIs(t, err, storageErr)
	require.Nil(t, ses.GetTxnHandler().GetTxn())
	require.Equal(t, 1, op.rollbackCalls)
}

func TestCreateRollsBackPublishedGenerationOnValidityFailure(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()

	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil)
	eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second})
	ses.GetTxnHandler().storage = eng

	op := newTestTxnOp()
	op.meta = txn.TxnMeta{ID: []byte{2}, Status: txn.TxnStatus_Aborted}
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(op, nil)
	originalTxnClient := getPu("").TxnClient
	defer func() { getPu("").TxnClient = originalTxnClient }()
	getPu("").TxnClient = txnClient

	err := ses.GetTxnHandler().Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		stmt:   &tree.Select{},
		txnOpt: FeTxnOption{autoCommit: true},
	})
	require.Error(t, err)
	require.Nil(t, ses.GetTxnHandler().GetTxn())
	require.Equal(t, 1, op.rollbackCalls)
}

func TestObjectLifecycleRejectsExistingUnsafeTxn(t *testing.T) {

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	handler := ses.GetTxnHandler()
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{
		ID: []byte{1}, Status: txn.TxnStatus_Active,
		Mode: txn.TxnMode_Optimistic, Isolation: txn.TxnIsolation_SI,
	}
	handler.txnOp = op
	handler.txnCtx = ctx

	err := handler.Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		txnOpt: FeTxnOption{forcePessimisticObjectLifecycle: true},
	})
	require.ErrorContains(t, err, "require an existing pessimistic RC transaction")
	require.Same(t, op, handler.GetTxn())
	require.Zero(t, op.rollbackCalls)

	op.meta.Mode = txn.TxnMode_Pessimistic
	err = handler.Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		txnOpt: FeTxnOption{forcePessimisticObjectLifecycle: true},
	})
	require.ErrorContains(t, err, "require an existing pessimistic RC transaction")
	require.Same(t, op, handler.GetTxn())
	require.Zero(t, op.rollbackCalls)

	op.meta.Isolation = txn.TxnIsolation_RC
	require.NoError(t, handler.Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		txnOpt: FeTxnOption{forcePessimisticObjectLifecycle: true},
	}))
	require.Same(t, op, handler.GetTxn())
}

func TestFixedSnapshotLifecycleRequiresPessimisticModeAndPreservesSI(t *testing.T) {

	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	ses := newTestSession(t)
	defer ses.Close()
	handler := ses.GetTxnHandler()
	op := newTestTxnOp()
	op.meta = txn.TxnMeta{
		ID: []byte{1}, Status: txn.TxnStatus_Active,
		Mode: txn.TxnMode_Optimistic, Isolation: txn.TxnIsolation_SI,
	}
	handler.txnOp = op
	handler.txnCtx = ctx

	err := handler.Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		txnOpt: FeTxnOption{forcePessimisticLifecycleMode: true},
	})
	require.ErrorContains(t, err, "require an existing pessimistic transaction")
	require.Same(t, op, handler.GetTxn())
	require.Zero(t, op.rollbackCalls)

	op.meta.Mode = txn.TxnMode_Pessimistic
	require.NoError(t, handler.Create(&ExecCtx{
		reqCtx: ctx,
		ses:    ses,
		txnOpt: FeTxnOption{forcePessimisticLifecycleMode: true},
	}))
	require.Same(t, op, handler.GetTxn())
	require.Equal(t, txn.TxnIsolation_SI, op.Txn().Isolation)
}

type boundedUnlockNoopSender struct{}

func (boundedUnlockNoopSender) Send(context.Context, []txn.TxnRequest) (*rpc.SendResult, error) {
	return &rpc.SendResult{}, nil
}

func (boundedUnlockNoopSender) Close() error { return nil }

type boundedUnlockImmediateWaiter struct{}

func (boundedUnlockImmediateWaiter) GetTimestamp(_ context.Context, ts timestamp.Timestamp) (timestamp.Timestamp, error) {
	return ts, nil
}
func (boundedUnlockImmediateWaiter) NotifyLatestCommitTS(timestamp.Timestamp) {}
func (boundedUnlockImmediateWaiter) Close()                                   {}
func (boundedUnlockImmediateWaiter) LatestTS() timestamp.Timestamp            { return timestamp.Timestamp{} }

type boundedUnlockTestWorkspace struct {
	*testWorkspace
}

func newBoundedUnlockTestWorkspace() *boundedUnlockTestWorkspace {
	return &boundedUnlockTestWorkspace{testWorkspace: newTestWorkspace()}
}

func (w *boundedUnlockTestWorkspace) Commit(context.Context) ([]txn.TxnRequest, error) {
	return nil, nil
}

func (w *boundedUnlockTestWorkspace) Rollback(context.Context) error {
	return nil
}

func TestBoundedUnlockUserSessionTxnCreation(t *testing.T) {
	t.Run("missing reqCtx fails closed", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		defer ses.Close()

		pu := getPu(ses.GetService())
		previousClient := pu.TxnClient
		t.Cleanup(func() { pu.TxnClient = previousClient })
		pu.TxnClient = mock_frontend.NewMockTxnClient(ctrl)

		var opt FeTxnOption
		opt.withTxnUnlockWait(time.Second)
		err := ses.GetTxnHandler().createTxnOpUnsafe(&ExecCtx{
			ses:    ses,
			txnOpt: opt,
		})
		require.ErrorContains(t, err, "request context is required for cancellable transaction creation")
		require.Nil(t, ses.GetTxnHandler().GetTxn())
		require.Equal(t, lockservice.BoundedUnlockNone, ses.GetTxnHandler().LastBoundedUnlockStatus())
	})

	for _, tc := range []struct {
		name          string
		createTimeout time.Duration
		cancelRequest bool
		wantErr       error
	}{
		{"request cancellation", 5 * time.Second, true, context.Canceled},
		{"creation timeout", 100 * time.Millisecond, false, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			ses := newTestSession(t)
			defer ses.Close()

			pu := getPu(ses.GetService())
			previousClient, previousTimeout := pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration
			t.Cleanup(func() {
				pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration = previousClient, previousTimeout
			})
			pu.SV.CreateTxnOpTimeout.Duration = tc.createTimeout

			reqCtx, cancel := context.WithCancel(defines.AttachAccountId(context.Background(), sysAccountID))
			defer cancel()
			entered := make(chan time.Time, 1)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
				func(ctx context.Context, _ timestamp.Timestamp, _ ...client.TxnOption) (client.TxnOperator, error) {
					deadline, _ := ctx.Deadline()
					entered <- deadline
					<-ctx.Done()
					return nil, ctx.Err()
				},
			)
			pu.TxnClient = txnClient

			handler := ses.GetTxnHandler()
			var opt FeTxnOption
			opt.withTxnUnlockWait(time.Second)
			started := time.Now()
			errC := make(chan error, 1)
			go func() {
				errC <- handler.createTxnOpUnsafe(&ExecCtx{
					reqCtx: reqCtx,
					ses:    ses,
					txnOpt: opt,
				})
			}()

			select {
			case deadline := <-entered:
				require.False(t, deadline.Before(started.Add(tc.createTimeout)))
				require.False(t, deadline.After(time.Now().Add(tc.createTimeout)))
			case <-time.After(2 * time.Second):
				t.Fatal("transaction creation did not enter txn client")
			}
			if tc.cancelRequest {
				cancel()
			}

			select {
			case err := <-errC:
				require.ErrorIs(t, err, tc.wantErr)
				if !tc.cancelRequest {
					require.ErrorIs(t, err, moerr.CauseCreateTxnOpUnsafe)
					require.NoError(t, reqCtx.Err())
				}
			case <-time.After(2 * time.Second):
				t.Fatal("transaction creation did not stop")
			}
			require.NoError(t, handler.GetTxnCtx().Err())
			require.Nil(t, handler.GetTxn())
		})
	}

	t.Run("ordinary user session stays unaffected by request cancel", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		defer ses.Close()

		pu := getPu(ses.GetService())
		previousClient, previousTimeout := pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration
		t.Cleanup(func() {
			pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration = previousClient, previousTimeout
		})
		pu.SV.CreateTxnOpTimeout.Duration = 5 * time.Second

		reqCtx, cancelReq := context.WithCancel(defines.AttachAccountId(context.Background(), sysAccountID))
		cancelReq()
		op := newTestTxnOp()
		var gotCtxErr error
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, _ timestamp.Timestamp, _ ...client.TxnOption) (client.TxnOperator, error) {
				gotCtxErr = ctx.Err()
				return op, nil
			},
		)
		pu.TxnClient = txnClient

		handler := ses.GetTxnHandler()
		require.NoError(t, handler.createTxnOpUnsafe(&ExecCtx{
			reqCtx: reqCtx,
			ses:    ses,
			txnOpt: FeTxnOption{autoCommit: true},
		}))
		require.NoError(t, gotCtxErr, "ordinary user session creation must continue using txnCtx, not reqCtx")
		require.Same(t, op, handler.GetTxn())
	})

	t.Run("executeStmtWithWorkspace preserves ExecCtx.txnUnlockWait across txnOpt.Close", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		ses := newTestSession(t)
		defer ses.Close()

		pu := getPu(ses.GetService())
		previousClient := pu.TxnClient
		t.Cleanup(func() { pu.TxnClient = previousClient })
		pu.TxnClient = mock_frontend.NewMockTxnClient(ctrl)

		execCtx := &ExecCtx{
			ses:           ses,
			stmt:          &tree.BeginTransaction{},
			txnUnlockWait: time.Second,
		}
		err := executeStmtWithWorkspace(ses, nil, execCtx)
		require.ErrorContains(t, err, "request context is required for cancellable transaction creation")
		require.Equal(t, time.Second, execCtx.txnOpt.txnUnlockWait)
	})
}

func TestBoundedUnlockUserSessionEndToEndAndHandlerStatus(t *testing.T) {
	var blocked atomic.Bool
	lockservice.RunLockServicesForTest(
		zap.ErrorLevel,
		[]string{"fe-bounded-origin", "fe-bounded-owner"},
		time.Hour,
		func(allocator lockservice.LockTableAllocator, services []lockservice.LockService) {
			origin, owner := services[0], services[1]
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()

			const tableID = uint64(2510901)
			bind := allocator.Get(owner.GetServiceID(), 0, tableID, tableID, lock.Sharding_None)
			require.True(t, bind.Valid)

			ctrl := gomock.NewController(t)
			ses := newTestSession(t)
			defer ses.Close()

			pu := getPu(ses.GetService())
			previousClient, previousTimeout := pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration
			t.Cleanup(func() {
				pu.TxnClient, pu.SV.CreateTxnOpTimeout.Duration = previousClient, previousTimeout
			})
			pu.SV.CreateTxnOpTimeout.Duration = 5 * time.Second

			realTxnClient := client.NewTxnClient(
				ses.GetService(),
				boundedUnlockNoopSender{},
				client.WithTimestampWaiter(boundedUnlockImmediateWaiter{}),
				client.WithLockService(origin),
				client.WithMaxActiveTxn(256),
			)
			realTxnClient.Resume()
			defer func() { require.NoError(t, realTxnClient.Close()) }()
			pu.TxnClient = realTxnClient

			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().New(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, op client.TxnOperator) error {
					op.AddWorkspace(newBoundedUnlockTestWorkspace())
					return nil
				},
			).AnyTimes()
			eng.EXPECT().Hints().Return(engine.Hints{
				CommitOrRollbackTimeout: 5 * time.Second,
			}).AnyTimes()
			ses.txnHandler.storage = eng

			reqCtx := defines.AttachAccountId(ctx, sysAccountID)
			handler := ses.GetTxnHandler()
			lockRemote := func(op TxnOperator) {
				res, err := origin.Lock(ctx, tableID, [][]byte{{1}}, op.Txn().ID, lock.LockOptions{
					Granularity: lock.Granularity_Row,
					Mode:        lock.LockMode_Shared,
					Policy:      lock.WaitPolicy_Wait,
				})
				require.NoError(t, err)
				require.NoError(t, op.AddLockTable(res.LockedOn))
			}

			// 1. Ordinary user session does not use bounded unlock.
			plainExec := &ExecCtx{reqCtx: reqCtx}
			plainExec.ses = ses
			plainExec.stmt = &tree.Insert{}
			plainExec.txnOpt = FeTxnOption{
				autoCommit:                    true,
				forcePessimisticLifecycleMode: true,
			}
			require.NoError(t, handler.Create(plainExec))
			lockRemote(handler.GetTxn())
			require.NoError(t, handler.Rollback(plainExec))
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockNone, handler.LastBoundedUnlockStatus())

			// 2. Bounded-unlock user session Rollback records InlineReleased, and
			// the next Create resets LastBoundedUnlockStatus back to None.
			boundedExec := &ExecCtx{reqCtx: reqCtx}
			boundedExec.ses = ses
			boundedExec.stmt = &tree.AlterTable{}
			boundedExec.txnOpt = FeTxnOption{
				autoCommit:                    true,
				forcePessimisticLifecycleMode: true,
				implicitCommitBefore:          true,
			}
			boundedExec.txnOpt.withTxnUnlockWait(time.Second)
			require.NoError(t, handler.Create(boundedExec))
			require.Equal(t, lockservice.BoundedUnlockNone, handler.LastBoundedUnlockStatus())
			lockRemote(handler.GetTxn())
			require.NoError(t, handler.Rollback(boundedExec))
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockInlineReleased, handler.LastBoundedUnlockStatus())

			// Next Create resets the status before the new txn finishes; Commit records InlineReleased.
			require.NoError(t, handler.Create(boundedExec))
			require.Equal(t, lockservice.BoundedUnlockNone, handler.LastBoundedUnlockStatus())
			lockRemote(handler.GetTxn())
			require.NoError(t, handler.Commit(boundedExec))
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockInlineReleased, handler.LastBoundedUnlockStatus())

			// 3. Blocked remote unlock records DeferredQueued across both Rollback and Commit.
			blocked.Store(true)
			defer blocked.Store(false)

			degradedExec := &ExecCtx{reqCtx: reqCtx}
			degradedExec.ses = ses
			degradedExec.stmt = &tree.AlterTable{}
			degradedExec.txnOpt = FeTxnOption{
				autoCommit:                    true,
				forcePessimisticLifecycleMode: true,
				implicitCommitBefore:          true,
			}
			degradedExec.txnOpt.withTxnUnlockWait(40 * time.Millisecond)

			require.NoError(t, handler.Create(degradedExec))
			lockRemote(handler.GetTxn())
			require.NoError(t, handler.Rollback(degradedExec))
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockDeferredQueued, handler.LastBoundedUnlockStatus())

			require.NoError(t, handler.Create(degradedExec))
			lockRemote(handler.GetTxn())
			require.NoError(t, handler.Commit(degradedExec))
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockDeferredQueued, handler.LastBoundedUnlockStatus())

			// 4. Fill deferred backlog (64 entries) and verify KILL QUERY (reqCtx cancel)
			// aborts user session Create while waiting for AcquireBoundedUnlock capacity,
			// whereas an ordinary user session (txnUnlockWait == 0) is NOT blocked.
			const backlogTarget = 64
			for range backlogTarget - 2 {
				op, err := realTxnClient.New(
					ctx,
					timestamp.Timestamp{},
					client.WithTxnMode(txn.TxnMode_Pessimistic),
					client.WithTxnIsolation(txn.TxnIsolation_RC),
					client.WithBoundedTxnUnlock(20*time.Millisecond),
				)
				require.NoError(t, err)
				op.AddWorkspace(newBoundedUnlockTestWorkspace())
				lockRemote(op)
				require.NoError(t, op.Rollback(ctx))
				require.Equal(t, lockservice.BoundedUnlockDeferredQueued, client.LastBoundedUnlockStatus(op))
			}

			// Ordinary user session still creates without blocking on deferred backlog.
			require.NoError(t, handler.Create(plainExec))
			require.Equal(t, lockservice.BoundedUnlockNone, handler.LastBoundedUnlockStatus())
			require.NoError(t, handler.Rollback(plainExec))

			// Bounded user session blocks in AcquireBoundedUnlock until reqCtx is canceled.
			killCtx, killQuery := context.WithCancel(reqCtx)
			defer killQuery()
			killExec := &ExecCtx{reqCtx: killCtx}
			killExec.ses = ses
			killExec.stmt = &tree.AlterTable{}
			killExec.txnOpt = FeTxnOption{
				autoCommit:                    true,
				forcePessimisticLifecycleMode: true,
				implicitCommitBefore:          true,
			}
			killExec.txnOpt.withTxnUnlockWait(time.Second)

			createErrC := make(chan error, 1)
			go func() {
				createErrC <- handler.Create(killExec)
			}()
			select {
			case err := <-createErrC:
				t.Fatalf("bounded user session Create should block while deferred backlog is full, got: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			killQuery()
			select {
			case err := <-createErrC:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(3 * time.Second):
				t.Fatal("KILL QUERY did not abort user session bounded-unlock admission wait")
			}
			require.Nil(t, handler.GetTxn())
			require.Equal(t, lockservice.BoundedUnlockNone, handler.LastBoundedUnlockStatus())

			// 5. Verify FeTxnOption.Close and ExecCtx lifecycle resets do not leak txnUnlockWait.
			var opt FeTxnOption
			opt.withTxnUnlockWait(500 * time.Millisecond)
			require.Equal(t, 500*time.Millisecond, opt.txnUnlockWait)
			opt.Close()
			require.Zero(t, opt.txnUnlockWait)

			genExec := &ExecCtx{txnUnlockWait: 500 * time.Millisecond}
			genExec.beginStatementGeneration(nil)
			require.Zero(t, genExec.txnUnlockWait)
			genExec.txnUnlockWait = 500 * time.Millisecond
			genExec.Close()
			require.Zero(t, genExec.txnUnlockWait)

			// Unblock remote unlock and let deferred entries drain cleanly before teardown.
			blocked.Store(false)
			require.Eventually(t, func() bool {
				probeCtx, probeStop := context.WithTimeout(ctx, 100*time.Millisecond)
				defer probeStop()
				tok, err := lockservice.AcquireBoundedUnlock(probeCtx, origin)
				if err != nil {
					return false
				}
				tok.Release()
				return true
			}, 10*time.Second, 50*time.Millisecond)
		},
		func(cfg *lockservice.Config) {
			if cfg.ServiceID == "fe-bounded-owner" {
				cfg.ServerOptions = append(cfg.ServerOptions, lockservice.WithServerMessageFilter(func(req *lock.Request) bool {
					if blocked.Load() && (req.Method == lock.Method_Unlock || req.Method == lock.Method_BatchUnlock) {
						return false
					}
					return true
				}))
			}
		},
	)
}
