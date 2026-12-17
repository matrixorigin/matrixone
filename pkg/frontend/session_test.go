// Copyright 2022 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/golang/mock/gomock"
	"github.com/google/uuid"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type legacyZeroRunSQLTxnOperator struct {
	client.TxnOperator
	exited chan uint64
}

type preparedCursorResultStager struct {
	nonNilBatches int
	nilBatches    int
	published     int
	aborted       int
}

func (s *preparedCursorResultStager) Stage(_ *ExecCtx, _ *perfcounter.CounterSet, _ *batch.Batch) error {
	s.nonNilBatches++
	return nil
}

func (s *preparedCursorResultStager) FinishStage(_ *ExecCtx) error {
	s.nilBatches++
	return nil
}

func (s *preparedCursorResultStager) Publish(_ *ExecCtx) error {
	s.published++
	return nil
}

func (s *preparedCursorResultStager) Abort(_ *ExecCtx) error {
	s.aborted++
	return nil
}

func TestPreparedCursorOutputCallbackPreservesResultSaver(t *testing.T) {
	saver := &preparedCursorResultStager{}
	ses := &Session{}
	stmt := &PrepareStmt{cursor: &preparedStmtCursor{result: &MysqlResultSet{}}}
	execCtx := &ExecCtx{
		reqCtx:            context.Background(),
		ses:               ses,
		stmt:              &tree.Select{},
		prepareStmt:       stmt,
		input:             &UserInput{isCursorExecute: true},
		cursorResultSaver: saver,
	}
	callback := ses.GetOutputCallback(execCtx)
	empty := batch.NewWithSize(0)
	empty.SetRowCount(0)
	require.NoError(t, callback(empty, nil))
	require.NoError(t, callback(nil, nil))
	require.Equal(t, 1, saver.nonNilBatches)
	require.Equal(t, 1, saver.nilBatches)

	require.NoError(t, publishPreparedCursorQueryResult(execCtx))
	require.Equal(t, 1, saver.published)
	require.Nil(t, execCtx.cursorResultSaver)

	// A second execution can stage a new result and must release it when the
	// statement fails before the transaction is finalized.
	execCtx.cursorResultSaver = saver
	require.Error(t, abortPreparedCursorQueryResult(execCtx, context.Canceled))
	require.Equal(t, 1, saver.aborted)
	require.Nil(t, execCtx.cursorResultSaver)
}

func (op *legacyZeroRunSQLTxnOperator) EnterRunSqlWithTokenAndSQL(context.CancelFunc, string) uint64 {
	return 0
}

func (op *legacyZeroRunSQLTxnOperator) ExitRunSqlWithToken(token uint64) {
	op.exited <- token
}

func TestEnterFrontendRunSQLRejectsSealedTransaction(t *testing.T) {
	ctrl := gomock.NewController(t)
	ctx := context.Background()
	expectedErr := moerr.NewTxnClosedNoCtx([]byte("sealed"))
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), "select 1").
		Return(uint64(0), expectedErr)

	ses := &Session{}
	ses.txnHandler = InitTxnHandler("", nil, ctx, txnOperator)
	defer ses.txnHandler.txnCtxCancel()
	finish, err := enterFrontendRunSQL(ses, &ExecCtx{
		reqCtx:    ctx,
		sqlOfStmt: "select 1",
	})

	assert.ErrorIs(t, err, expectedErr)
	assert.NotNil(t, finish)
	assert.Empty(t, ses.runSQLTokens)
}

func TestEnterFrontendRunSQLPreservesLegacyZeroToken(t *testing.T) {
	ctx := context.Background()
	op := &legacyZeroRunSQLTxnOperator{exited: make(chan uint64, 1)}
	ses := &Session{}
	ses.txnHandler = InitTxnHandler("", nil, ctx, op)
	defer ses.txnHandler.txnCtxCancel()

	finish, err := enterFrontendRunSQL(ses, &ExecCtx{
		reqCtx:    ctx,
		sqlOfStmt: "select 1",
	})
	require.NoError(t, err)
	require.Empty(t, ses.runSQLTokens)
	finish()
	select {
	case token := <-op.exited:
		require.Zero(t, token)
	case <-time.After(time.Second):
		t.Fatal("legacy zero token was not returned to ExitRunSqlWithToken")
	}
	require.Empty(t, ses.runSQLTokens)
}

func TestTxnHandler_NewTxn(t *testing.T) {
	convey.Convey("new txn", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(&testWorkspace{}).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		cnt := 0
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ timestamp.Timestamp, ootions ...client.TxnOption) (client.TxnOperator, error) {
				cnt++
				if cnt%2 != 0 {
					return txnOperator, nil
				} else {
					return nil, moerr.NewInternalError(ctx, "startTxn failed")
				}
			}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		ioses := mock_frontend.NewMockIOSession(ctrl)
		ioses.EXPECT().OutBuf().Return(buf.NewByteBuf(1024)).AnyTimes()
		ioses.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ioses.EXPECT().RemoteAddress().Return("").AnyTimes()
		ioses.EXPECT().Ref().AnyTimes()

		pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		convey.So(err, convey.ShouldBeNil)
		setPu("", pu)
		catalog2.SetupDefines("")
		ec := newTestExecCtx(ctx, ctrl)
		ec.reqCtx = ctx
		ec.ses = &Session{}
		txn := InitTxnHandler("", eng, ctx, nil)

		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txn1 := txn.GetTxn()
		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		txn2 := txn.GetTxn()
		convey.So(txn1, convey.ShouldEqual, txn2)
		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestTxnHandler_CommitTxn(t *testing.T) {
	convey.Convey("commit txn", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		idx := int64(1)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{
			CommitTS: timestamp.Timestamp{PhysicalTime: idx},
		}).AnyTimes()
		cnt := 0
		txnOperator.EXPECT().Commit(gomock.Any()).DoAndReturn(
			func(ctx context.Context) error {
				cnt++
				if cnt%2 != 0 {
					return nil
				} else {
					return moerr.NewInternalError(ctx, "commit failed")
				}
			}).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(&testWorkspace{}).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		ioses := mock_frontend.NewMockIOSession(ctrl)
		ioses.EXPECT().OutBuf().Return(buf.NewByteBuf(1024)).AnyTimes()
		ioses.EXPECT().Write(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		ioses.EXPECT().RemoteAddress().Return("").AnyTimes()
		ioses.EXPECT().Ref().AnyTimes()
		_, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		if err != nil {
			t.Error(err)
		}

		pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		convey.So(err, convey.ShouldBeNil)
		setPu("", pu)
		ec := newTestExecCtx(ctx, ctrl)
		ec.reqCtx = ctx
		ec.ses = &Session{}
		catalog2.SetupDefines("")
		txn := InitTxnHandler("", eng, ctx, nil)
		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = txn.Commit(ec)
		convey.So(err, convey.ShouldBeNil)

		convey.ShouldEqual(timestamp.Timestamp{PhysicalTime: idx}, ec.ses.getLastCommitTS())

		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)

		idx++
		err = txn.Commit(ec)
		convey.So(err, convey.ShouldBeNil)
		convey.ShouldEqual(timestamp.Timestamp{PhysicalTime: idx}, ec.ses.getLastCommitTS())
	})
}

func TestTxnHandler_RollbackTxn(t *testing.T) {
	convey.Convey("rollback txn", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := defines.AttachAccountId(context.TODO(), sysAccountID)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		cnt := 0
		txnOperator.EXPECT().Rollback(gomock.Any()).DoAndReturn(
			func(ctc context.Context) error {
				cnt++
				if cnt%2 != 0 {
					return nil
				} else {
					return moerr.NewInternalError(ctx, "rollback failed")
				}
			}).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		wp := mock_frontend.NewMockWorkspace(ctrl)
		wp.EXPECT().RollbackLastStatement(gomock.Any()).Return(moerr.NewInternalError(ctx, "rollback last stmt")).AnyTimes()
		wp.EXPECT().GetHaveDDL().Return(false).AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(wp).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		pu, err := getParameterUnit("test/system_vars_config.toml", eng, txnClient)
		convey.So(err, convey.ShouldBeNil)

		txn := InitTxnHandler("", eng, ctx, nil)
		setPu("", pu)
		ec := newTestExecCtx(ctx, ctrl)
		ec.reqCtx = ctx
		ec.ses = &Session{}
		catalog2.SetupDefines("")
		ec.txnOpt = FeTxnOption{autoCommit: true}
		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = txn.Rollback(ec)
		convey.So(err, convey.ShouldBeNil)
		ec.txnOpt = FeTxnOption{autoCommit: false}
		err = txn.Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = txn.Rollback(ec)
		convey.So(err, convey.ShouldNotBeNil)
	})
}

func TestSession_TxnBegin(t *testing.T) {
	ctx := defines.AttachAccountId(context.Background(), sysAccountID)
	genSession := func(ctrl *gomock.Controller) *Session {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}
		pu := config.NewParameterUnit(sv, nil, nil, nil)
		pu.SV.SkipCheckUser = true
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		catalog2.SetupDefines("")
		ioSes, err := NewIOSession(&testConn{}, pu, "")
		if err != nil {
			panic(err)
		}
		proto := NewMysqlClientProtocol("", 0, ioSes, 1024, sv)
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().GetWorkspace().Return(&testWorkspace{}).AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		hints := engine.Hints{CommitOrRollbackTimeout: time.Second * 10}
		eng.EXPECT().Hints().Return(hints).AnyTimes()
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		getPu("").TxnClient = txnClient
		getPu("").StorageEngine = eng
		session := NewSession(ctx, "", proto, nil)

		return session
	}
	convey.Convey("new session", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ses := genSession(ctrl)
		ec := newTestExecCtx(ctx, ctrl)
		ec.ses = ses
		err := ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().Commit(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().Create(ec)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().SetAutocommit(ec, true, false)
		convey.So(err, convey.ShouldBeNil)
		err = ses.GetTxnHandler().Commit(ec)
		convey.So(err, convey.ShouldBeNil)
		_ = ses.GetTxnHandler().GetTxn()
		convey.So(err, convey.ShouldBeNil)

		err = ses.GetTxnHandler().Commit(ec)
		convey.So(err, convey.ShouldBeNil)

		err = ses.GetTxnHandler().SetAutocommit(ec, false, true)
		convey.So(err, convey.ShouldBeNil)

		err = ses.GetTxnHandler().SetAutocommit(ec, false, false)
		convey.So(err, convey.ShouldBeNil)
	})
}

func TestSession_TxnCompilerContext(t *testing.T) {
	genSession := func(ctrl *gomock.Controller, pu *config.ParameterUnit) *Session {
		sv, err := getSystemVariables("test/system_vars_config.toml")
		if err != nil {
			t.Error(err)
		}

		ioses, err := NewIOSession(&testConn{}, pu, "")
		if err != nil {
			t.Error(err)
		}
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		session := NewSession(ctx, "", proto, nil)
		return session
	}

	convey.Convey("test", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()
		testutil.SetupAutoIncrService("")
		ctx := context.TODO()
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().Commit(ctx).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(ctx).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Hints().Return(engine.Hints{
			CommitOrRollbackTimeout: time.Second,
		}).AnyTimes()

		db := mock_frontend.NewMockDatabase(ctrl)
		db.EXPECT().Relations(gomock.Any()).Return(nil, nil).AnyTimes()

		table := mock_frontend.NewMockRelation(ctrl)
		table.EXPECT().Ranges(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
		table.EXPECT().TableDefs(gomock.Any()).Return(nil, nil).AnyTimes()
		table.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{}).AnyTimes()
		table.EXPECT().CopyTableDef(gomock.Any()).Return(&plan.TableDef{}).AnyTimes()
		var observedStats *pbstats.StatsInfo
		statsCalls := 0
		table.EXPECT().Stats(gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, bool) (*pbstats.StatsInfo, error) {
				statsCalls++
				return observedStats, nil
			}).AnyTimes()
		table.EXPECT().TableColumns(gomock.Any()).Return(nil, nil).AnyTimes()
		table.EXPECT().GetTableID(gomock.Any()).Return(uint64(10)).AnyTimes()
		table.EXPECT().GetEngineType().Return(engine.Disttae).AnyTimes()
		table.EXPECT().ApproxObjectsNum(gomock.Any()).Return(0).AnyTimes()
		db.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(table, nil).AnyTimes()
		db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(db, nil).AnyTimes()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, eng, txnClient, nil)
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())
		ses := genSession(ctrl, pu)
		ses.GetTxnHandler().txnOp = txnOperator

		var ts *timestamp.Timestamp
		tcc := ses.GetTxnCompileCtx()
		tcc.execCtx = &ExecCtx{reqCtx: ctx, ses: ses}
		defDBName := tcc.DefaultDatabase()
		convey.So(defDBName, convey.ShouldEqual, "")
		convey.So(tcc.DatabaseExists("abc", &plan2.Snapshot{TS: ts}), convey.ShouldBeTrue)

		_, _, err := tcc.getRelation("abc", "t1", nil, &plan2.Snapshot{TS: ts}, nil)
		convey.So(err, convey.ShouldBeNil)

		object, tableRef, _ := tcc.Resolve("abc", "t1", &plan2.Snapshot{TS: ts}, nil)
		convey.So(object, convey.ShouldNotBeNil)
		convey.So(tableRef, convey.ShouldNotBeNil)

		ref := &plan.ObjectRef{
			SchemaName: "schema",
			PubInfo: &plan.PubInfo{
				TenantId: 0,
			},
		}
		object, tableRef, _ = tcc.ResolveIndexTableByRef(ref, "indexTable", &plan2.Snapshot{TS: ts}, nil)
		convey.So(object, convey.ShouldNotBeNil)
		convey.So(tableRef, convey.ShouldNotBeNil)

		stats, err := tcc.Stats(&plan2.ObjectRef{SchemaName: "abc", ObjName: "t1"}, &plan2.Snapshot{TS: ts})
		convey.So(err, convey.ShouldBeNil)
		convey.So(stats, convey.ShouldBeNil)

		workspace := newTestWorkspace()
		txnOperator.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
		ses.proc.Base.TxnOperator = txnOperator
		tcc.execCtx.proc = ses.proc
		obj := &plan.ObjectRef{Obj: 10, SchemaName: "abc", ObjName: "t1"}
		tableDef := &plan.TableDef{Version: 7}
		current := &pbstats.StatsInfo{TableName: "t1", TableCnt: 5,
			NdvMap: map[string]float64{"v": 5}, NullCntMap: map[string]uint64{"v": 1}}
		observedStats = current
		got, err := tcc.StatsWithTableDef(obj, tableDef, nil)
		require.NoError(t, err)
		require.Same(t, current, got)
		before := statsCalls
		got, err = tcc.StatsWithTableDef(obj, tableDef, nil)
		require.NoError(t, err)
		require.Same(t, current, got)
		require.Equal(t, before, statsCalls, "completed readonly stats retain the 3s fast path")
		snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
		for _, count := range []float64{2, 0} {
			historical := &pbstats.StatsInfo{TableName: "t1", TableCnt: count,
				NdvMap: map[string]float64{"v": count}, NullCntMap: map[string]uint64{"v": 0}}
			observedStats = historical
			got, err = tcc.StatsWithTableDef(obj, tableDef, snapshot)
			require.NoError(t, err)
			require.Same(t, historical, got, "snapshot named empty keeps its completed marker")
			wrapper := ses.GetStatsCache().Get(10)
			require.Equal(t, historical.NdvMap, wrapper.GetStats().NdvMap, "NDV consumers use this planning pass's snapshot maps")
			require.Empty(t, wrapper.GetStats().TableName)
			require.Equal(t, "t1", historical.TableName, "published input is immutable")
			observedStats = current
			before = statsCalls
			got, err = tcc.StatsWithTableDef(obj, tableDef, nil)
			require.NoError(t, err)
			require.Same(t, current, got)
			require.Equal(t, before+1, statsCalls, "snapshot wrapper cannot serve the current 3s fast hit")
		}
		workspace.readonly = false
		observedStats = &pbstats.StatsInfo{TableCnt: 10, AccurateObjectNumber: 1}
		got, err = tcc.StatsWithTableDef(obj, tableDef, nil)
		require.NoError(t, err)
		require.Same(t, observedStats, got, "own writes bypass old completed stats")
		workspace.readonly = true
		before = statsCalls
		_, err = tcc.StatsWithTableDef(obj, tableDef, nil)
		require.NoError(t, err)
		require.Equal(t, before+1, statsCalls, "anonymous overlay is not cache-complete even with accurate objects")
	})
}

func TestSession_ResolveTempIndexTable(t *testing.T) {
	convey.Convey("test resolve temp index table", t, func() {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		ctx := context.TODO()
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()

		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOperator, nil).AnyTimes()

		eng := mock_frontend.NewMockEngine(ctrl)
		eng.EXPECT().Hints().Return(engine.Hints{CommitOrRollbackTimeout: time.Second}).AnyTimes()

		db := mock_frontend.NewMockDatabase(ctrl)
		db.EXPECT().Relations(gomock.Any()).Return(nil, nil).AnyTimes()
		db.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, moerr.NewNoSuchTable(ctx, "db1", "index_table")).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Return(db, nil).AnyTimes()

		pu := config.NewParameterUnit(&config.FrontendParameters{}, eng, txnClient, nil)
		setPu("", pu)
		setSessionAlloc("", NewLeakCheckAllocator())

		// Setup session
		sv, _ := getSystemVariables("test/system_vars_config.toml")
		ioses, _ := NewIOSession(&testConn{}, pu, "")
		proto := NewMysqlClientProtocol("", 0, ioses, 1024, sv)
		ses := NewSession(ctx, "", proto, nil)
		ses.txnCompileCtx.execCtx = &ExecCtx{reqCtx: ctx, ses: ses}

		// Mock scenario:
		// 1. "temp_t1" is a temp table, registered in session
		ses.AddTempTable("db1", "temp_t1", "mo_temp_t1_real")

		// 2. We try to resolve an index table "index_table" for "temp_t1"
		// The issue is that the index table is NOT registered in session, so ResolveIndexTableByRef will fail to find it as a temp table
		// and try to look it up as a regular table (which fails in this mock because we didn't mock the regular table lookup to succeed for it)

		tcc := ses.GetTxnCompileCtx()
		ref := &plan.ObjectRef{SchemaName: "db1"}

		// Expectation: This should fail or panic if not handled because GetTempTable returns false
		// and getRelation returns (nil, nil, nil) or error for non-existent regular table.

		// In the current bug state, the code in ResolveIndexTableByRef (after my previous fix) handles nil table but throws NoSuchTable.
		// To reproduce the original panic (if we reverted) or the "no such table" error:

		_, _, err := tcc.ResolveIndexTableByRef(ref, "index_table", &plan2.Snapshot{}, nil)

		// If the index was correctly registered, we would mock it:
		// ses.AddTempTable("db1", "index_table", "mo_index_table_real")

		// Assert that it fails with NoSuchTable because it's not in temp tables
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), convey.ShouldBeTrue)
	})
}

func TestSession_updateTimeZone(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newSes(nil, ctrl)
	ctx := context.Background()

	// Test offset timezones
	t.Run("offset timezones", func(t *testing.T) {
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "+00:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val := ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "+00:00", val)

		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "+08:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "+08:00", val)

		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "-08:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "-08:00", val)
	})

	// Test UTC special handling (case-insensitive, no timezone database dependency)
	t.Run("UTC special handling", func(t *testing.T) {
		// Test "UTC" (uppercase)
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "UTC")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val := ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)

		// Test "utc" (lowercase) - should also work and use time.UTC directly
		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "utc")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)

		// Test "Utc" (mixed case)
		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "Utc")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)
	})

	// Test IANA timezone names (case-sensitive)
	t.Run("IANA timezone names case-sensitive", func(t *testing.T) {
		// Test correct case: "Asia/Shanghai"
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "Asia/Shanghai")
		if err == nil {
			// Only test if timezone database is available
			assert.NotNil(t, ses.GetTimeZone())
			val := ses.GetSessionSysVars().Get("time_zone")
			// Should preserve original case
			assert.Equal(t, "Asia/Shanghai", val)
		}

		// Test correct case: "America/New_York"
		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "America/New_York")
		if err == nil {
			assert.NotNil(t, ses.GetTimeZone())
			val := ses.GetSessionSysVars().Get("time_zone")
			// Should preserve original case
			assert.Equal(t, "America/New_York", val)
		}
	})

	// Test empty string handling
	t.Run("empty string handling", func(t *testing.T) {
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "")
		// Empty string gets converted to lowercase, then tries to load as location
		// This may fail if timezone database is not available, which is expected
		if err == nil {
			assert.NotNil(t, ses.GetTimeZone())
		}
	})

	// Test invalid timezone
	t.Run("invalid timezone", func(t *testing.T) {
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "Invalid/Timezone")
		assert.Error(t, err)
	})

	// Test invalid offset format
	t.Run("invalid offset format", func(t *testing.T) {
		err := updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "+25:00")
		assert.Error(t, err)

		err = updateTimeZone(ctx, ses, ses.GetSessionSysVars(), "time_zone", "+08:60")
		assert.Error(t, err)
	})
}

func TestSession_Migrate(t *testing.T) {
	sid := "ms1"
	principal := &query.MigrateSessionPrincipal{PrimaryRoleName: moAdminRoleName}

	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		t.Error(err)
	}
	genSession := func(ctrl *gomock.Controller, dbname string, e error) *Session {
		sv.SkipCheckPrivilege = true
		sv.SessionTimeout = toml.Duration{Duration: 10 * time.Second}
		txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
		txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
		txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
		txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
		txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
		txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
		txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
		txnClient := mock_frontend.NewMockTxnClient(ctrl)
		txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(func(any, any, ...any) (TxnOperator, error) {
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			txnOperator.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
			txnOperator.EXPECT().SnapshotTS().Return(timestamp.Timestamp{}).AnyTimes()
			txnOperator.EXPECT().Commit(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil).AnyTimes()
			txnOperator.EXPECT().GetWorkspace().Return(newTestWorkspace()).AnyTimes()

			txnOperator.EXPECT().SetFootPrints(gomock.Any(), gomock.Any()).Return().AnyTimes()
			txnOperator.EXPECT().Status().Return(txn.TxnStatus_Active).AnyTimes()
			txnOperator.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOperator.EXPECT().ExitRunSqlWithToken(gomock.Any()).Return().AnyTimes()
			return txnOperator, nil
		}).AnyTimes()
		eng := mock_frontend.NewMockEngine(ctrl)
		hints := engine.Hints{CommitOrRollbackTimeout: time.Second * 10}
		db := mock_frontend.NewMockDatabase(ctrl)
		eng.EXPECT().Hints().Return(hints).AnyTimes()
		eng.EXPECT().New(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		eng.EXPECT().Database(gomock.Any(), dbname, gomock.Any()).Return(db, e).AnyTimes()
		rel := mock_frontend.NewMockRelation(ctrl)
		rel.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{}).AnyTimes()
		rel.EXPECT().TableDefs(gomock.Any()).Return(nil, nil).AnyTimes()
		var tid uint64
		rel.EXPECT().GetTableID(gomock.Any()).Return(tid).AnyTimes()
		db.EXPECT().IsSubscription(gomock.Any()).Return(false).AnyTimes()
		db.EXPECT().Relation(gomock.Any(), gomock.Any(), gomock.Any()).Return(rel, nil).AnyTimes()
		setPu(sid, &config.ParameterUnit{
			SV:            sv,
			TxnClient:     txnClient,
			StorageEngine: eng,
		})

		mockBS := MockBaseService{}
		rm, _ := NewRoutineManager(context.Background(), sid)
		rm.baseService = &mockBS
		setRtMgr(sid, rm)
		ctx := defines.AttachAccountId(context.Background(), sysAccountID)
		ioses, err := NewIOSession(&testConn{}, getPu(sid), sid)
		if err != nil {
			panic(err)
		}
		proto := NewMysqlClientProtocol(sid, 0, ioses, 1024, sv)
		session := NewSession(ctx, sid, proto, nil)
		session.tenant = &TenantInfo{
			Tenant: GetDefaultTenant(), TenantID: GetSysTenantId(), DefaultRole: moAdminRoleName,
		}
		session.ruleCache = map[string]string{}
		seedRewriteRuleCacheProofForTest(session)
		session.txnCompileCtx.execCtx = &ExecCtx{reqCtx: ctx, proc: testutil.NewProc(t), ses: session}
		proto.ses = session
		session.setRoutineManager(rm)
		return session
	}

	t.Run("ok", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{Principal: principal,
			DB:                      "d1",
			LastAffectedRows:        7,
			LastInsertID:            13,
			LastInsertIDExported:    true,
			FoundRows:               11,
			UserDefinedVarsExported: true,
			UserDefinedVars: []*query.MigrateUserDefinedVar{
				{
					Name:             "ts0",
					Value:            plan2.MakePlan2StringConstExprWithType("2026-08-07 04:20:01.123456"),
					Sql:              "set @ts0 = (select updated_at from src limit 1)",
					PrepareParamKind: uint32(types.StringConversionString),
				},
				{
					Name:  "mode",
					Value: plan2.MakePlan2StringConstExprWithType("ONLY_FULL_GROUP_BY"),
				},
			},
			SetVarStmts: []string{
				"set sql_mode = 'ONLY_FULL_GROUP_BY'",
				"set time_zone = '+01:00'",
				`set optimizer_hints = 'a''b, ; "q"\\end'`,
			},
			PrepareStmts: []*query.PrepareStmt{
				{Name: "p1", SQL: `select ?`},
				{Name: "p2", SQL: `select ?`},
				{Name: "a-b", SQL: `select ?`},
				{Name: "select", SQL: `select ?`},
				{Name: "a`b", SQL: `select ?`},
				{Name: "from", SQL: `select ?`},
			},
		})
		assert.NoError(t, err)
		assert.Equal(t, "d1", s.GetDatabaseName())
		zone, err := s.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		require.Equal(t, "+01:00", zone)
		hints, err := s.GetSessionSysVar("optimizer_hints")
		require.NoError(t, err)
		require.Equal(t, `a'b, ; "q"\end`, hints)
		userVar, getErr := s.GetUserDefinedVar("ts0")
		require.NoError(t, getErr)
		require.Equal(t, "2026-08-07 04:20:01.123456", userVar.Value)
		require.Equal(t, "set @ts0 = (select updated_at from src limit 1)", userVar.Sql)
		assert.Len(t, s.prepareStmts, 6)
		for _, name := range []string{"a-b", "select", "a`b", "from"} {
			assert.Contains(t, s.prepareStmts, name)
		}
		for name, stmt := range s.prepareStmts {
			require.NotNil(t, stmt, name)
			require.True(t, stmt.rewritePolicyCaptured, name)
		}
		assert.Equal(t, int64(7), s.GetLastAffectedRows())
		assert.Equal(t, int64(7), s.GetProc().GetAffectedRows())
		assert.Equal(t, uint64(13), s.GetLastInsertID())
		assert.Equal(t, uint64(13), s.GetProc().GetLastInsertID())
		assert.Equal(t, uint64(11), s.GetLastFoundRows())
		assert.Equal(t, uint64(11), s.GetProc().GetFoundRows())

		execCtx := defines.AttachAccountId(context.Background(), sysAccountID)
		ec := &ExecCtx{reqCtx: execCtx, ses: s}
		resp, err := ExecRequest(s, ec, &Request{cmd: COM_STMT_PREPARE, data: []byte("select row_count()")})
		assert.NoError(t, err)
		assert.Nil(t, resp)
		assert.Equal(t, int64(7), s.GetLastAffectedRows())
		assert.Equal(t, int64(7), s.GetProc().GetAffectedRows())

		stmtID := s.GetLastStmtId()
		data := make([]byte, 4)
		binary.LittleEndian.PutUint32(data, stmtID)
		resp, err = ExecRequest(s, ec, &Request{cmd: COM_STMT_RESET, data: data})
		assert.NoError(t, err)
		assert.Nil(t, resp)
		assert.Equal(t, int64(0), s.GetLastAffectedRows())
		assert.Equal(t, int64(0), s.GetProc().GetAffectedRows())
	})

	t.Run("rejects missing LAST_INSERT_ID snapshot", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		s.SetLastInsertID(9)
		s.GetProc().SetLastInsertID(9)

		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{Principal: principal, DB: "d1"})
		require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
		require.Equal(t, uint64(9), s.GetLastInsertID())
		require.Equal(t, uint64(9), s.GetProc().GetLastInsertID())
	})

	t.Run("partial snapshot rejects dependent system assignment", func(t *testing.T) {
		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		target := genSession(gomock.NewController(t), "d1", nil)
		defer target.Close()
		before, err := target.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		// Source executed SET @z = '+01:00', SET time_zone = @z, then SET @z = '+02:00'.
		err = Migrate(t.Context(), target, &query.MigrateConnToRequest{
			Principal: principal, LastInsertIDExported: true, UserDefinedVarsExported: true,
			UserDefinedVars: []*query.MigrateUserDefinedVar{{Name: "z", Value: plan2.MakePlan2StringConstExprWithType("+02:00")}},
			SetVarStmts:     []string{"set time_zone = @z"},
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		after, err := target.GetSessionSysVar("time_zone")
		require.NoError(t, err)
		require.Equal(t, before, after)
	})

	t.Run("typed user variables", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(0)] = newMrsForInheritedRoleIdOfRoleId(nil)
		bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{0})] = newMrsForRewriteRules(nil)
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		source := genSession(ctrl, "d1", nil)
		source.SetDatabaseName("d1")
		source.SetLastAffectedRows(7)
		require.NoError(t, source.SetUserDefinedVar("ts0", "2026-08-07 04:20:01.123456", "set @ts0 = (select updated_at from src limit 1)"))
		// This models the source result of:
		// SET @mode = 'ANSI_QUOTES';
		// SET @@session.sql_mode = @mode, @mode = 'PIPES_AS_CONCAT';
		// The target must keep the evaluated sql_mode rather than replaying the
		// filtered system-variable statement against the final user-variable snapshot.
		require.NoError(t, source.SetUserDefinedVar("mode", "PIPES_AS_CONCAT", "set @mode = 'PIPES_AS_CONCAT'"))
		require.NoError(t, source.SetSessionSysVar(context.Background(), "sql_mode", "ANSI_QUOTES"))
		for _, name := range []string{
			"character_set_client", "character_set_connection", "character_set_results",
		} {
			require.Error(t, source.SetSessionSysVar(context.Background(), name, "latin1"))
			// Model a snapshot created before the new-request admission policy.
			require.NoError(t, source.restoreSessionSysVar(context.Background(), name, "latin1"))
		}
		require.NoError(t, source.GetTxnHandler().setNextTxnIsolation(
			context.Background(), txn.TxnIsolation_RC, false))
		source.markMigrationSystemVarReplayable(migrationNextTxnIsolationKey, false)
		routine := &Routine{mc: newMigrateController()}
		routine.setSession(source)
		exported := &query.MigrateConnFromResponse{}
		require.NoError(t, routine.migrateConnectionFrom(exported))
		require.True(t, exported.UserDefinedVarsExported)
		require.True(t, exported.SystemVariablesExported)
		require.False(t, exported.SystemVariablesReplayable)

		target := genSession(ctrl, "d1", nil)
		require.NoError(t, Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			ConnID:                  88,
			DB:                      exported.DB,
			LastInsertIDExported:    true,
			SetVarStmts:             []string{"set sql_mode = @mode"},
			PrepareStmts:            []*query.PrepareStmt{{Name: "pending_isolation_prepare", SQL: "select ?"}},
			LastAffectedRows:        exported.LastAffectedRows,
			UserDefinedVars:         exported.UserDefinedVars,
			UserDefinedVarsExported: exported.UserDefinedVarsExported,
			SystemVariables:         exported.SystemVariables,
			SystemVariablesExported: exported.SystemVariablesExported,
		}))
		restored, err := target.GetUserDefinedVar("ts0")
		require.NoError(t, err)
		require.Equal(t, "2026-08-07 04:20:01.123456", restored.Value)
		require.False(t, restored.Replayable)
		restoredMode, err := target.GetUserDefinedVar("mode")
		require.NoError(t, err)
		require.Equal(t, "PIPES_AS_CONCAT", restoredMode.Value)
		sqlMode, err := target.GetSessionSysVar("sql_mode")
		require.NoError(t, err)
		require.Equal(t, "ANSI_QUOTES", sqlMode)
		for _, name := range []string{
			"character_set_client", "character_set_connection", "character_set_results",
		} {
			charset, err := target.GetSessionSysVar(name)
			require.NoError(t, err)
			require.Equal(t, "latin1", charset)
		}
		nextIsolation, hasNextIsolation := target.GetTxnHandler().nextTxnIsolationSnapshot()
		require.True(t, hasNextIsolation)
		require.Equal(t, txn.TxnIsolation_RC, nextIsolation)
		prepared, err := target.GetPrepareStmt(context.Background(), "pending_isolation_prepare")
		require.NoError(t, err)
		require.Equal(t, "select ?", prepared.Sql)
		require.Equal(t, "d1", target.GetDatabaseName())
		require.Equal(t, int64(7), target.GetLastAffectedRows())

		invalidTarget := genSession(ctrl, "d1", nil)
		err = Migrate(context.Background(), invalidTarget, &query.MigrateConnToRequest{Principal: principal,
			DB:                      "d1",
			LastInsertIDExported:    true,
			UserDefinedVarsExported: true,
			UserDefinedVars:         []*query.MigrateUserDefinedVar{{Name: "mode", Value: plan2.MakePlan2StringConstExprWithType("PIPES_AS_CONCAT")}},
			SystemVariablesExported: true,
			SystemVariables:         []*query.MigrateSystemVariable{{Name: "sql_mode", Value: &plan.Expr{}}},
		})
		require.ErrorContains(t, err, "invalid user variable value")
		_, err = invalidTarget.GetUserDefinedVar("mode")
		require.ErrorContains(t, err, "does not exist")
	})

	t.Run("typed user variables require protocol v22", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		target := genSession(ctrl, "d1", nil)
		targetRuntime := runtime.ServiceRuntime(target.proc.GetService())
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion20)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()
		err := Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			DB:                      "d1",
			LastInsertIDExported:    true,
			UserDefinedVarsExported: true,
			UserDefinedVars: []*query.MigrateUserDefinedVar{{
				Name:  "ts0",
				Value: plan2.MakePlan2StringConstExprWithType("stable-value"),
			}},
		})
		require.ErrorContains(t, err, "requires protocol version 22")
		_, getErr := target.GetUserDefinedVar("ts0")
		require.ErrorContains(t, getErr, "does not exist")

		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion22)
		err = Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			DB:                      "d1",
			LastInsertIDExported:    true,
			UserDefinedVarsExported: true,
			UserDefinedVars: []*query.MigrateUserDefinedVar{{
				Name:  "ts0",
				Value: plan2.MakePlan2StringConstExprWithType("stable-value"),
			}},
		})
		require.NoError(t, err, "typed variable migration remains available at version 22")
		value, getErr := target.GetUserDefinedVar("ts0")
		require.NoError(t, getErr)
		require.Equal(t, "stable-value", value.Value)
	})

	t.Run("temporary tables require protocol v38", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		target := genSession(ctrl, "d1", nil)
		targetRuntime := runtime.ServiceRuntime(target.proc.GetService())
		oldVersion, hadVersion := targetRuntime.GetGlobalVariables(runtime.MOProtocolVersion)
		targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCVersion36)
		defer func() {
			if hadVersion {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, oldVersion)
			} else {
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
			}
		}()

		err := Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			DB:                   "d1",
			LastInsertIDExported: true,
			TempTables: []*query.MigrateTempTable{{
				Database: "d1", Alias: "tmp", PhysicalName: "__mo_tmp_source_d1_tmp",
			}},
		})
		require.ErrorContains(t, err, "temporary-table migration requires protocol version 38")
		_, ok := target.GetTempTable("d1", "tmp")
		require.False(t, ok)
	})

	t.Run("typed system variables preserve side effects", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		target := genSession(ctrl, "d1", nil)
		targetRuntime := runtime.ServiceRuntime(target.service)
		target.GetPrivilegeCache().add(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect)
		target.GetPrivilegeCache().add(objectTypeTable, privilegeLevelDatabaseStar, "d1", "", PrivilegeTypeSelect)
		require.True(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect))
		require.True(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelDatabaseStar, "d1", "", PrivilegeTypeSelect))
		oldRuntimeValues := make(map[string]interface{})
		oldRuntimePresent := make(map[string]bool)
		for _, name := range []string{
			"optimizer_hints", "runtime_filter_limit_in", "runtime_filter_limit_bloom_filter",
		} {
			oldRuntimeValues[name], oldRuntimePresent[name] = targetRuntime.GetGlobalVariables(name)
			targetRuntime.SetGlobalVariables(name, "migration-side-effect-sentinel")
		}
		defer func() {
			for name, value := range oldRuntimeValues {
				if oldRuntimePresent[name] {
					targetRuntime.SetGlobalVariables(name, value)
				} else {
					targetRuntime.CompareAndDeleteGlobalVariables(name, "migration-side-effect-sentinel")
				}
			}
		}()

		err := Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			DB:                        "d1",
			LastInsertIDExported:      true,
			SystemVariablesExported:   true,
			SystemVariablesReplayable: true,
			SystemVariables: []*query.MigrateSystemVariable{
				{Name: "optimizer_hints", Value: plan2.MakePlan2StringConstExprWithType("forceOneCN=1"), RuntimeValue: plan2.MakePlan2StringConstExprWithType("legacy-cn-hint")},
				{Name: "runtime_filter_limit_in", Value: plan2.MakePlan2Int64ConstExprWithType(77)},
				{Name: "runtime_filter_limit_bloom_filter", Value: plan2.MakePlan2Int64ConstExprWithType(88)},
				{Name: "disable_agg_statement", Value: plan2.MakePlan2BoolConstExprWithType(true)},
				{Name: "clear_privilege_cache", Value: plan2.MakePlan2BoolConstExprWithType(true)},
				{Name: "enable_privilege_cache", Value: plan2.MakePlan2BoolConstExprWithType(false)},
			},
		})
		require.NoError(t, err)
		require.False(t, target.hasUnreplayableMigrationSystemVars())

		for name, expected := range map[string]int64{
			"runtime_filter_limit_in":           77,
			"runtime_filter_limit_bloom_filter": 88,
		} {
			value, err := target.GetSessionSysVar(name)
			require.NoError(t, err)
			require.Equal(t, expected, value, name)
			shared, ok := targetRuntime.GetGlobalVariables(name)
			require.True(t, ok, name)
			require.Equal(t, "migration-side-effect-sentinel", shared, name)
		}
		optimizerHint, err := target.GetSessionSysVar("optimizer_hints")
		require.NoError(t, err)
		require.Equal(t, "forceOneCN=1", optimizerHint)
		sharedHint, ok := targetRuntime.GetGlobalVariables("optimizer_hints")
		require.True(t, ok)
		require.Equal(t, "migration-side-effect-sentinel", sharedHint)
		require.True(t, target.disableAgg)
		clearPrivilegeCache, err := target.GetSessionSysVar("clear_privilege_cache")
		require.NoError(t, err)
		require.Equal(t, int8(1), clearPrivilegeCache)
		enablePrivilegeCache, err := target.GetSessionSysVar("enable_privilege_cache")
		require.NoError(t, err)
		require.Equal(t, int8(0), enablePrivilegeCache)
		require.False(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect))
		require.False(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelDatabaseStar, "d1", "", PrivilegeTypeSelect))
	})

	t.Run("runtime filter limits stay local to migration", func(t *testing.T) {
		for _, test := range []struct {
			name       string
			legacySET  bool
			badPrepare bool
		}{
			{name: "typed import"},
			{name: "typed import with failed PREPARE", badPrepare: true},
			{name: "legacy SET replay", legacySET: true},
		} {
			t.Run(test.name, func(t *testing.T) {
				bh := &backgroundExecTest{}
				bh.init()
				stub := gostub.StubFunc(&NewBackgroundExec, bh)
				t.Cleanup(stub.Reset)

				runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
				targetRuntime := runtime.ServiceRuntime(sid)
				targetRuntime.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
				InitServerLevelVars(sid)
				SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
				target := genSession(gomock.NewController(t), "d1", nil)
				t.Cleanup(target.Close)
				targetRuntime.SetGlobalVariables("runtime_filter_limit_in", int64(60))
				targetRuntime.SetGlobalVariables("runtime_filter_limit_bloom_filter", int64(6000))
				req := &query.MigrateConnToRequest{Principal: principal, DB: "d1", LastInsertIDExported: true}
				if test.legacySET {
					req.SetVarStmts = []string{"SET SESSION runtime_filter_limit_in=77, SESSION runtime_filter_limit_bloom_filter=88"}
				} else {
					req.SystemVariablesExported = true
					req.SystemVariables = []*query.MigrateSystemVariable{
						{Name: "runtime_filter_limit_in", Value: plan2.MakePlan2Int64ConstExprWithType(77), RuntimeValue: plan2.MakePlan2Int64ConstExprWithType(30)},
						{Name: "runtime_filter_limit_bloom_filter", Value: plan2.MakePlan2Int64ConstExprWithType(88), RuntimeValue: plan2.MakePlan2Int64ConstExprWithType(3000)},
					}
				}
				if test.badPrepare {
					req.PrepareStmts = []*query.PrepareStmt{{Name: "bad", SQL: "do ("}}
				}
				err := Migrate(t.Context(), target, req)
				if test.badPrepare {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				// Both values have been restored even when the subsequent PREPARE fails.
				in, err := target.GetSessionSysVar("runtime_filter_limit_in")
				require.NoError(t, err)
				require.Equal(t, int64(77), in)
				bloom, err := target.GetSessionSysVar("runtime_filter_limit_bloom_filter")
				require.NoError(t, err)
				require.Equal(t, int64(88), bloom)
				require.Equal(t, int32(60), plan2.GetInFilterCardLimit(sid))
				sharedBloom, ok := targetRuntime.GetGlobalVariables("runtime_filter_limit_bloom_filter")
				require.True(t, ok)
				require.Equal(t, int64(6000), sharedBloom)
			})
		}
	})

	t.Run("typed system variables invalidate privilege cache after toggle-back", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		target := genSession(ctrl, "d1", nil)
		target.GetPrivilegeCache().add(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect)
		require.True(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect))

		// The source can execute SET ...=0/1 (or 1/0), which invalidates its
		// cache on the edge and then leaves the final value at the safe side.
		// Typed migration carries only final values, so the target must
		// invalidate when restoring either cache-control variable.
		err := Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			DB:                        "d1",
			LastInsertIDExported:      true,
			SystemVariablesExported:   true,
			SystemVariablesReplayable: true,
			SystemVariables: []*query.MigrateSystemVariable{
				{Name: "clear_privilege_cache", Value: plan2.MakePlan2BoolConstExprWithType(false)},
				{Name: "enable_privilege_cache", Value: plan2.MakePlan2BoolConstExprWithType(true)},
			},
		})
		require.NoError(t, err)
		require.False(t, target.GetPrivilegeCache().has(objectTypeTable, privilegeLevelStar, "d1", "t1", PrivilegeTypeSelect))
	})

	t.Run("typed system variables preserve transaction flags and runtime scope", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()
		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		source := genSession(ctrl, "d1", nil)
		source.gSysVars = &SystemVariables{mp: map[string]interface{}{
			"optimizer_hints": "global-hint",
			"autocommit":      int64(1),
		}}
		source.sesSysVars = &SystemVariables{mp: map[string]interface{}{
			"optimizer_hints": "inherited-before-global-set",
			"autocommit":      int64(0),
		}}
		runtime.ServiceRuntime(sid).SetGlobalVariables("optimizer_hints", "global-hint")
		exported, err := source.snapshotSessionSystemVars(context.Background())
		require.NoError(t, err)
		var optimizerSnapshot *query.MigrateSystemVariable
		for _, variable := range exported {
			if variable.Name == "optimizer_hints" {
				optimizerSnapshot = variable
				break
			}
		}
		require.NotNil(t, optimizerSnapshot)
		require.Nil(t, optimizerSnapshot.RuntimeValue)

		runtime.ServiceRuntime(sid).SetGlobalVariables("optimizer_hints", "target-sentinel")
		target := genSession(ctrl, "d1", nil)
		target.gSysVars = &SystemVariables{mp: map[string]interface{}{
			"optimizer_hints": "target-global",
			"autocommit":      int64(1),
		}}
		target.sesSysVars = target.gSysVars.Clone()
		target.GetTxnHandler().setAutocommitOn()
		require.True(t, target.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT))

		require.NoError(t, Migrate(context.Background(), target, &query.MigrateConnToRequest{Principal: principal,
			LastInsertIDExported:    true,
			SystemVariablesExported: true,
			SystemVariables:         exported,
		}))
		value, err := target.GetSessionSysVar("optimizer_hints")
		require.NoError(t, err)
		require.Equal(t, "inherited-before-global-set", value)
		runtimeValue, ok := runtime.ServiceRuntime(sid).GetGlobalVariables("optimizer_hints")
		require.True(t, ok)
		require.Equal(t, "target-sentinel", runtimeValue)

		autocommit, err := target.GetSessionSysVar("autocommit")
		require.NoError(t, err)
		require.Equal(t, int8(0), autocommit)
		require.False(t, target.GetTxnHandler().OptionBitsIsSet(OPTION_AUTOCOMMIT))
		require.False(t, target.GetTxnHandler().InMultiStmtTransactionMode())
		require.Equal(t, uint16(0), target.GetTxnHandler().GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
	})

	t.Run("reject user-level locks", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{Principal: principal,
			ConnID:               88,
			DB:                   "d1",
			LastInsertIDExported: true,
			UserLevelLocks: []*query.UserLevelLock{
				{Name: "restored_lock", Count: 2},
			},
		})
		assert.ErrorContains(t, err, "cannot migrate connection while user-level locks are held")
		assert.Empty(t, function.UserLevelLocksForMigration(s.proc))
	})

	t.Run("restore database before prepare", func(t *testing.T) {
		bh := &backgroundExecTest{}
		bh.init()
		defer gostub.StubFunc(&NewBackgroundExec, bh).Reset()
		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))

		for _, db := range []string{"", "MYSQL"} {
			s := genSession(gomock.NewController(t), "mysql", nil)
			t.Cleanup(s.Close)
			s.SetDatabaseName("b")
			err := Migrate(t.Context(), s, &query.MigrateConnToRequest{
				Principal: principal, DB: db, LastInsertIDExported: true,
				UserDefinedVarsExported: true,
				UserDefinedVars: []*query.MigrateUserDefinedVar{{
					Name: "color", Value: plan2.MakePlan2StringConstExprWithType("snapshot"),
				}},
				SetVarStmts: []string{
					"SET sql_mode='NO_BACKSLASH_ESCAPES'", `SET optimizer_hints='a\qb'`,
					"SET sql_mode='NO_BACKSLASH_ESCAPES'", `SET @dir='C:\', sql_select_limit=7, @color='#fff'`,
				},
				PrepareStmts: []*query.PrepareStmt{{Name: "d", SQL: "do @x := database()"}},
			})
			if db != "" {
				// USE normalizes the system database to "mysql".
				require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
				require.Empty(t, s.prepareStmts)
				continue
			}
			require.NoError(t, err)
			require.Empty(t, s.GetDatabaseName())
			require.Empty(t, s.GetTxnCompileCtx().GetDatabase())
			require.Contains(t, s.prepareStmts, "d")
			require.Empty(t, s.prepareStmts["d"].defaultDatabase)
			hints, err := s.GetSessionSysVar("optimizer_hints")
			require.NoError(t, err)
			require.Equal(t, `a\qb`, hints)
			limit, err := s.GetSessionSysVar("sql_select_limit")
			require.NoError(t, err)
			require.Equal(t, uint64(7), limit)
			color, err := s.GetUserDefinedVar("color")
			require.NoError(t, err)
			require.Equal(t, "snapshot", color.Value)
			_, err = s.GetUserDefinedVar("dir")
			require.ErrorContains(t, err, "does not exist")
		}
	})

	t.Run("db dropped", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		bh := &backgroundExecTest{}
		bh.init()

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "a", moerr.NewBadDBNoCtx("a"))
		defer s.Close()
		s.SetDatabaseName("b")
		err := Migrate(t.Context(), s, &query.MigrateConnToRequest{Principal: principal,
			DB:                   "a",
			LastInsertIDExported: true,
		})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadDB), "USE returned %v", err)
		require.Equal(t, "b", s.GetDatabaseName())
	})

	t.Run("caller canceled", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d3", nil)
		s.SetLastAffectedRows(9)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := Migrate(ctx, s, &query.MigrateConnToRequest{Principal: principal,
			DB:                   "d3",
			LastAffectedRows:     3,
			LastInsertIDExported: true,
		})
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int64(9), s.GetLastAffectedRows())
	})
}

func Test_connectionid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	s := newSes(nil, ctrl)
	s.SetConnectionID(10)
	x := s.GetConnectionID()
	assert.Equal(t, uint32(10), x)
}

func TestCheckPasswordExpired(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, _ := NewRoutineManager(ctx, "")
	ses.rm = rm

	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)

	// password never expires
	expired, err := checkPasswordExpired(0, "2022-01-01 00:00:00")
	assert.NoError(t, err)
	assert.False(t, expired)

	// password not expires
	ses.gSysVars.Set(DefaultPasswordLifetime, int64(30))
	expired, err = checkPasswordExpired(30, time.Now().AddDate(0, 0, -10).Format("2006-01-02 15:04:05"))
	assert.NoError(t, err)
	assert.False(t, expired)

	// password not expires
	expired, err = checkPasswordExpired(30, time.Now().AddDate(0, 0, -31).Format("2006-01-02 15:04:05"))
	assert.NoError(t, err)
	assert.True(t, expired)

	// exexpir can not execute stmt
	ses.setRoutine(&Routine{})
	ses.getRoutine().setExpired(true)
	sql := "select 1"
	rp, err := mysql.Parse(ctx, sql, 1)
	defer rp[0].Free()
	assert.NoError(t, err)
	_, err = authenticateUserCanExecuteStatement(ctx, ses, rp[0])
	assert.Error(t, err)

	// exexpir can execute stmt
	sql = "alter user dump identified by '123456'"
	rp, err = mysql.Parse(ctx, sql, 1)
	defer rp[0].Free()
	assert.NoError(t, err)
	_, err = authenticateUserCanExecuteStatement(ctx, ses, rp[0])
	assert.Error(t, err)

	// getPasswordLifetime error
	ses.gSysVars.Set(DefaultPasswordLifetime, int64(-1))
	_, err = checkPasswordExpired(1, "1")
	assert.Error(t, err)
	assert.True(t, expired)
}

func Test_CheckLockTimeExpired(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, _ := NewRoutineManager(ctx, "")
	ses.rm = rm

	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)

	// lock time expires
	ses.gSysVars.Set(ConnectionControlMaxConnectionDelay, int64(30000000))
	_, err := checkLockTimeExpired(ctx, ses, time.Now().Add(time.Hour*-3).Format("2006-01-02 15:04:05"))
	assert.NoError(t, err)

	// lock time not expires
	_, err = checkLockTimeExpired(ctx, ses, time.Now().Add(time.Second*-20).Format("2006-01-02 15:04:05"))
	assert.NoError(t, err)

	// lock time parse error
	_, err = checkLockTimeExpired(ctx, ses, "1")
	assert.Error(t, err)
}

func Test_OperatorLock(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newTestSession(t, ctrl)
	defer ses.Close()

	bh := &backgroundExecTest{}
	bh.init()

	bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
	defer bhStub.Reset()

	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.KillRountinesInterval = 0
	setPu("", pu)
	ctx := context.WithValue(context.TODO(), config.ParameterUnitKey, pu)
	rm, _ := NewRoutineManager(ctx, "")
	ses.rm = rm

	tenant := &TenantInfo{
		Tenant:        sysAccountName,
		User:          rootName,
		DefaultRole:   moAdminRoleName,
		TenantID:      sysAccountID,
		UserID:        rootID,
		DefaultRoleID: moAdminRoleID,
	}
	ses.SetTenantInfo(tenant)

	// lock
	err := setUserUnlock(ctx, 8, bh)
	assert.NoError(t, err)

	// increaseLoginAttempts
	err = increaseLoginAttempts(ctx, 8, bh)
	assert.NoError(t, err)

	// updateLockTime
	err = updateLockTime(ctx, 8, bh)
	assert.NoError(t, err)

	// unlock
	err = setUserLock(ctx, 8, bh)
	assert.NoError(t, err)
}

func TestReserveConnAndClose(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	rm, _ := NewRoutineManager(context.Background(), "")
	ses.rm = rm
	rm = ses.getRoutineManager()
	rm.sessionManager.AddSession(ses)

	ses.ReserveConnAndClose()
	assert.Equal(t, 0, len(rm.sessionManager.GetAllSessions()))
}

func TestSessionTempTableMap(t *testing.T) {
	ses := &Session{
		tempTables:    make(map[string]string),
		tempTablesRev: make(map[string]string),
	}

	assert.Equal(t, uint64(0), ses.GetTempTableVersion())
	ses.AddTempTable("db1", "alias", "real")
	assert.Equal(t, uint64(1), ses.GetTempTableVersion())

	// Replacing a mapping changes name resolution and removes the stale reverse
	// mapping.
	ses.AddTempTable("db1", "alias", "real2")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())
	ses.RemoveTempTableByRealName("real")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())

	name, ok := ses.GetTempTable("db1", "alias")
	assert.True(t, ok)
	assert.Equal(t, "real2", name)

	// Re-registering the same mapping does not change name resolution.
	ses.AddTempTable("db1", "alias", "real2")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())

	ses.RemoveTempTableByRealName("real2")
	assert.Equal(t, uint64(3), ses.GetTempTableVersion())
	_, ok = ses.GetTempTable("db1", "alias")
	assert.False(t, ok)

	// Removing an absent mapping does not change name resolution.
	ses.RemoveTempTableByRealName("real2")
	ses.RemoveTempTable("db1", "alias")
	assert.Equal(t, uint64(3), ses.GetTempTableVersion())

	ses.AddTempTable("db1", "alias", "real3")
	assert.Equal(t, uint64(4), ses.GetTempTableVersion())
	ses.RemoveTempTable("db1", "alias")
	assert.Equal(t, uint64(5), ses.GetTempTableVersion())
}

func TestSessionTempTableMapKeepsDottedIdentitiesDistinct(t *testing.T) {
	ses := &Session{
		tempTables:    make(map[string]string),
		tempTablesRev: make(map[string]string),
	}

	ses.AddTempTable("x", "y.t", "physical-one")
	ses.AddTempTable("x.y", "t", "physical-two")

	name, ok := ses.GetTempTable("x", "y.t")
	require.True(t, ok)
	require.Equal(t, "physical-one", name)
	name, ok = ses.GetTempTable("x.y", "t")
	require.True(t, ok)
	require.Equal(t, "physical-two", name)

	ses.RemoveTempTableByRealName("physical-one")
	_, ok = ses.GetTempTable("x", "y.t")
	require.False(t, ok)
	name, ok = ses.GetTempTable("x.y", "t")
	require.True(t, ok)
	require.Equal(t, "physical-two", name)

	ses.RemoveTempTable("x.y", "t")
	_, ok = ses.GetTempTable("x.y", "t")
	require.False(t, ok)
	require.Empty(t, ses.tempTablesRev)

	// Publishing a committed schema must preserve the same dotted identities,
	// including hidden index ownership and retirement.
	ses.PublishTemporaryTable("x", "y.t", "root-one", map[string]string{"y.i": "index-one"})
	ses.PublishTemporaryTable("x.y", "t", "root-two", map[string]string{"i": "index-two"})
	for _, tc := range []struct{ db, alias, physical string }{
		{"x", "y.t", "root-one"}, {"x.y", "t", "root-two"},
		{"x", "y.i", "index-one"}, {"x.y", "i", "index-two"},
	} {
		name, ok := ses.GetTempTable(tc.db, tc.alias)
		require.True(t, ok)
		require.Equal(t, tc.physical, name)
		require.True(t, ses.OwnsTemporaryTable(tc.db, tc.physical))
	}
	require.False(t, ses.OwnsTemporaryTable("x.y", "index-one"))
	ses.RetireTemporaryTable("x", "y.t", "root-one", []string{"index-one"})
	require.False(t, ses.OwnsTemporaryTable("x", "index-one"))
	require.True(t, ses.OwnsTemporaryTable("x.y", "root-two"))
	require.True(t, ses.OwnsTemporaryTable("x.y", "index-two"))
}

func TestRetireTemporaryTableRemovesUnknownIndexAliases(t *testing.T) {
	for _, generated := range []bool{true, false} {
		t.Run(fmt.Sprint(generated), func(t *testing.T) {
			ses := &Session{}
			prefix := ""
			if generated {
				prefix = uuid.NewString() + "_"
			}
			root := defines.GenTempTableName(ses.GetSessId(), "db", prefix+"root")
			index := defines.GenTempTableName(ses.GetSessId(), "db", prefix+"index")
			siblingIndex := defines.GenTempTableName(ses.GetSessId(), "db", uuid.NewString()+"_other_index")
			ses.PublishTemporaryTable("db", "root", root, nil)
			ses.AddTempIndexTable("db", "index", index)
			ses.AddTempIndexTable("db", "other_index", siblingIndex)
			sibling := defines.GenTempTableName(ses.GetSessId(), "db", prefix+"sibling")
			ses.PublishTemporaryTable("db", "sibling", sibling, nil)
			ses.addTempIndexTable("other_db", "index", index+"_other", "txn", "stmt")
			ses.RetireTemporaryTable("db", "root", root, nil)
			_, ok := ses.GetTempTable("db", "root")
			require.False(t, ok)
			_, ok = ses.GetTempTable("db", "index")
			require.Equal(t, !generated, ok)
			name, ok := ses.GetTempTable("db", "sibling")
			require.True(t, ok)
			require.Equal(t, sibling, name)
			name, ok = ses.GetTempTable("db", "other_index")
			require.True(t, ok)
			require.Equal(t, siblingIndex, name)
			ses.rollbackTempTableTransaction("txn")
			_, ok = ses.GetTempTable("other_db", "index")
			require.False(t, ok, "unrelated child rollback history must survive")
		})
	}
}

func TestForgetMissingTemporaryTableCleansOwnedChildren(t *testing.T) {
	for _, generated := range []bool{true, false} {
		t.Run(fmt.Sprint(generated), func(t *testing.T) {
			ses := &Session{}
			prefix := ""
			if generated {
				prefix = uuid.NewString() + "_"
			}
			root := defines.GenTempTableName(ses.GetSessId(), "db", prefix+"root")
			child := defines.GenTempTableName(ses.GetSessId(), "db", prefix+"child")
			sibling := defines.GenTempTableName(ses.GetSessId(), "db", uuid.NewString()+"_sibling")
			ses.PublishTemporaryTable("db", "root", root, nil)
			ses.AddTempIndexTable("db", "child", child)
			// A journal containing a removal could otherwise resurrect the dead child.
			ses.removeTempTable("db", "child", "txn", "remove")
			ses.addTempIndexTable("db", "child", child, "txn", "create")
			ses.PublishTemporaryTable("db", "user", defines.GenTempTableName(ses.GetSessId(), "db", prefix+"user"), nil)
			ses.addTempIndexTable("db", "sibling", sibling, "txn", "other")
			ses.addTempIndexTable("other_db", "foreign", child+"_foreign", "txn", "other")
			ses.ForgetMissingTemporaryTable("db", "root", root)
			_, ok := ses.GetTempTable("db", "root")
			require.False(t, ok)
			_, ok = ses.GetTempTable("db", "child")
			require.Equal(t, !generated, ok)
			expected := 4
			if generated {
				expected--
			}
			require.Len(t, ses.tempTables, expected)
			require.Len(t, ses.tempTablesRev, len(ses.tempTables))
			require.Len(t, ses.tempTableIdentities, len(ses.tempTables))
			require.Empty(t, ses.retiredTempTables)
			ses.rollbackTempTableStatement("txn", "create")
			ses.rollbackTempTableStatement("txn", "remove")
			ses.rollbackTempTableTransaction("txn")
			_, ok = ses.GetTempTable("db", "child")
			require.Equal(t, !generated, ok, "rollback cannot resurrect confirmed-dead child")
			_, ok = ses.GetTempTable("db", "sibling")
			require.False(t, ok, "unrelated rollback history must remain intact")
			_, ok = ses.GetTempTable("other_db", "foreign")
			require.False(t, ok)
			_, ok = ses.GetTempTable("db", "user")
			require.True(t, ok, "prefix cannot authorize cleanup of a user table")
		})
	}
	// Admission counts root generations. Reclaim the missing root and its
	// hidden child while leaving every other admitted generation intact.
	ses := &Session{}
	generation := uuid.NewString() + "_"
	root := defines.GenTempTableName(ses.GetSessId(), "db", generation+"root")
	ses.PublishTemporaryTable("db", "root", root, nil)
	ses.AddTempIndexTable("db", "index", defines.GenTempTableName(ses.GetSessId(), "db", generation+"index"))
	for i := 0; i < maxSessionTemporaryTableGenerations-1; i++ {
		alias := fmt.Sprint("other", i)
		ses.PublishTemporaryTable("db", alias, defines.GenTempTableName(ses.GetSessId(), "db", generation+alias), nil)
	}
	require.Error(t, ses.CheckTemporaryTableCapacity(context.Background()))
	// Stale lookup of a different generation must leave the whole family alone.
	ses.ForgetMissingTemporaryTable("db", "root", root+"_old")
	require.Len(t, ses.tempTables, maxSessionTemporaryTableGenerations+1)
	ses.ForgetMissingTemporaryTable("db", "root", root)
	require.Len(t, ses.tempTables, maxSessionTemporaryTableGenerations-1)
	require.Len(t, ses.tempTablesRev, len(ses.tempTables))
	require.Len(t, ses.tempTableIdentities, len(ses.tempTables))
	require.Empty(t, ses.retiredTempTables)
	require.NoError(t, ses.CheckTemporaryTableCapacity(context.Background()))
}

func TestForgetMissingTemporaryTableDoesNotRetireReusedName(t *testing.T) {
	ses := &Session{tempTables: make(map[string]string), tempTablesRev: make(map[string]string)}
	physical := defines.GenTempTableName(ses.GetSessId(), "db", "t")
	ses.AddTempTable("db", "t", physical)
	ses.removeTempTable("db", "t", "txn", "remove")
	ses.addTempTable("db", "t", physical, "txn", "create")
	ses.ForgetMissingTemporaryTable("db", "t", physical)
	ses.rollbackTempTableTransaction("txn")
	_, ok := ses.GetTempTable("db", "t")
	require.False(t, ok, "rollback cannot restore confirmed dead ownership")
	ses.addTempTable("db", "t", physical, "newtxn", "recreate")
	ses.commitTempTableTransaction("newtxn")
	ses.cleanupRetiredTempTables(context.Background())
	name, ok := ses.GetTempTable("db", "t")
	require.True(t, ok)
	require.Equal(t, physical, name)
	require.Empty(t, ses.retiredTempTables, "commit must not DROP a reused physical identity")
	// A lookup of the previous generation cannot erase replacement or its undo.
	ses.addTempTable("db", "t", "replacement", "txn2", "replace")
	ses.ForgetMissingTemporaryTable("db", "t", physical)
	name, ok = ses.GetTempTable("db", "t")
	require.True(t, ok)
	require.Equal(t, "replacement", name)
	ses.rollbackTempTableTransaction("txn2")
	name, ok = ses.GetTempTable("db", "t")
	require.True(t, ok)
	require.Equal(t, physical, name)
}

func TestSessionTempTableMigrationSnapshot(t *testing.T) {
	ses := &Session{
		tempTables:          make(map[string]string),
		tempTablesRev:       make(map[string]string),
		tempTableIdentities: make(map[string]tempTableIdentity),
	}
	ses.AddTempTable(
		"db.with.dot", "alias.with.dot",
		"__mo_tmp_source_db_with_dot_alias_with_dot",
	)
	ses.AddTempIndexTable(
		"db.with.dot", "__mo_index_hidden",
		"__mo_tmp_source_db_with_dot___mo_index_hidden",
	)

	snapshot := ses.snapshotTempTables()
	require.Equal(t, []*query.MigrateTempTable{{
		Database:     "db.with.dot",
		Alias:        "alias.with.dot",
		PhysicalName: "__mo_tmp_source_db_with_dot_alias_with_dot",
	}}, snapshot)
}

func TestSessionDropDatabaseRemovesTempTableMappings(t *testing.T) {
	newSession := func() *Session {
		return &Session{
			tempTables:          make(map[string]string),
			tempTablesRev:       make(map[string]string),
			tempTableIdentities: make(map[string]tempTableIdentity),
		}
	}
	seed := func(ses *Session) {
		ses.addTempTable("d", "t", "__mo_tmp_d_t_before_drop", "", "")
		ses.addTempIndexTable("d", "__mo_index_t", "__mo_tmp_d_index_before_drop", "", "")
		ses.addTempTable("other", "kept", "__mo_tmp_other_kept", "", "")
	}
	get := func(t *testing.T, ses *Session, dbName, alias string) string {
		t.Helper()
		realName, ok := ses.GetTempTable(dbName, alias)
		require.True(t, ok)
		return realName
	}

	t.Run("dropped database is absent from migration snapshot", func(t *testing.T) {
		ses := newSession()
		seed(ses)

		ses.removeTempTablesByDatabase("d", "", "")

		require.Equal(t, []*query.MigrateTempTable{{
			Database: "other", Alias: "kept", PhysicalName: "__mo_tmp_other_kept",
		}}, ses.snapshotTempTables())
		_, ok := ses.GetTempTable("d", "t")
		require.False(t, ok)
	})

	t.Run("statement rollback restores dropped aliases", func(t *testing.T) {
		ses := newSession()
		seed(ses)

		ses.removeTempTablesByDatabase("d", "txn", "drop")
		ses.rollbackTempTableStatement("txn", "drop")

		require.Equal(t, "__mo_tmp_d_t_before_drop", get(t, ses, "d", "t"))
		require.Equal(t, "__mo_tmp_d_index_before_drop", get(t, ses, "d", "__mo_index_t"))
	})

	t.Run("recreate does not retain the dropped physical table", func(t *testing.T) {
		ses := newSession()
		seed(ses)

		ses.removeTempTablesByDatabase("d", "txn", "drop")
		ses.commitTempTableStatement("txn", "drop")
		ses.addTempTable("d", "t", "__mo_tmp_d_t_after_recreate", "txn", "create")
		ses.commitTempTableStatement("txn", "create")
		ses.commitTempTableTransaction("txn")

		require.Equal(t, []*query.MigrateTempTable{
			{Database: "d", Alias: "t", PhysicalName: "__mo_tmp_d_t_after_recreate"},
			{Database: "other", Alias: "kept", PhysicalName: "__mo_tmp_other_kept"},
		}, ses.snapshotTempTables())
	})

	t.Run("transaction rollback discards aliases recreated after drop", func(t *testing.T) {
		ses := newSession()
		seed(ses)

		ses.removeTempTablesByDatabase("d", "txn", "drop")
		ses.addTempTable("d", "t", "__mo_tmp_d_t_after_recreate", "txn", "create")
		ses.rollbackTempTableTransaction("txn")

		require.Equal(t, "__mo_tmp_d_t_before_drop", get(t, ses, "d", "t"))
		require.Equal(t, "__mo_tmp_d_index_before_drop", get(t, ses, "d", "__mo_index_t"))
	})
}

func TestMigrateTempTablesClonesIntoTargetOwnership(t *testing.T) {
	newSession := func() *Session {
		return &Session{
			tempTables:          make(map[string]string),
			tempTablesRev:       make(map[string]string),
			tempTableIdentities: make(map[string]tempTableIdentity),
		}
	}
	table := &query.MigrateTempTable{
		Database:     "db.with.dot",
		Alias:        "alias.with.dot",
		PhysicalName: "__mo_tmp_source_db_alias",
	}

	t.Run("success removes borrowed source and keeps cloned destination", func(t *testing.T) {
		ses := newSession()
		committed := false
		err := migrateTempTables(
			context.Background(), ses, []*query.MigrateTempTable{table},
			func(sql string) error {
				if sql == "COMMIT" {
					committed = true
					return nil
				}
				require.Equal(t,
					"CREATE TEMPORARY TABLE "+
						sqlquote.QualifiedIdent(table.Database, table.Alias)+" CLONE "+
						sqlquote.QualifiedIdent(table.Database, "__mo_migrate_source_0"),
					sql)
				source, ok := ses.GetTempTable(table.Database, "__mo_migrate_source_0")
				require.True(t, ok)
				require.Equal(t, table.PhysicalName, source)
				ses.AddTempTable(table.Database, table.Alias, "__mo_tmp_target_db_alias")
				return nil
			},
		)
		require.NoError(t, err)
		require.True(t, committed)
		_, ok := ses.GetTempTable(table.Database, "__mo_migrate_source_0")
		require.False(t, ok)
		target, ok := ses.GetTempTable(table.Database, table.Alias)
		require.True(t, ok)
		require.Equal(t, "__mo_tmp_target_db_alias", target)
	})

	t.Run("failure removes borrowed source without claiming it", func(t *testing.T) {
		ses := newSession()
		err := migrateTempTables(
			context.Background(), ses, []*query.MigrateTempTable{table},
			func(string) error { return moerr.NewInternalErrorNoCtx("clone failed") },
		)
		require.ErrorContains(t, err, "clone failed")
		require.Empty(t, ses.tempTables)
		require.Empty(t, ses.tempTablesRev)
		require.Empty(t, ses.tempTableIdentities)
	})

	t.Run("skips mappings made stale by another session dropping or recreating the database", func(t *testing.T) {
		ses := newSession()
		staleDroppedDB := &query.MigrateTempTable{
			Database: "dropped", Alias: "t", PhysicalName: "__mo_tmp_dropped_t",
		}
		staleRecreatedDB := &query.MigrateTempTable{
			Database: "recreated", Alias: "t", PhysicalName: "__mo_tmp_old_t",
		}
		live := &query.MigrateTempTable{
			Database: "live", Alias: "t", PhysicalName: "__mo_tmp_live_t",
		}
		calls := 0
		committed := false
		err := migrateTempTables(
			context.Background(), ses,
			[]*query.MigrateTempTable{staleDroppedDB, staleRecreatedDB, live},
			func(sql string) error {
				if sql == "COMMIT" {
					committed = true
					return nil
				}
				calls++
				switch calls {
				case 1:
					return moerr.NewBadDBNoCtx(staleDroppedDB.Database)
				case 2:
					return moerr.NewNoSuchTableNoCtx(staleRecreatedDB.Database, staleRecreatedDB.PhysicalName)
				case 3:
					ses.AddTempTable(live.Database, live.Alias, "__mo_tmp_target_live_t")
					return nil
				default:
					return moerr.NewInternalErrorNoCtx("unexpected clone")
				}
			},
		)
		require.NoError(t, err)
		require.Equal(t, 3, calls)
		require.True(t, committed)
		_, ok := ses.GetTempTable(staleDroppedDB.Database, staleDroppedDB.Alias)
		require.False(t, ok)
		_, ok = ses.GetTempTable(staleRecreatedDB.Database, staleRecreatedDB.Alias)
		require.False(t, ok)
		target, ok := ses.GetTempTable(live.Database, live.Alias)
		require.True(t, ok)
		require.Equal(t, "__mo_tmp_target_live_t", target)
	})

	t.Run("commit failure leaves only target-owned clone", func(t *testing.T) {
		ses := newSession()
		err := migrateTempTables(
			context.Background(), ses, []*query.MigrateTempTable{table},
			func(sql string) error {
				if sql == "COMMIT" {
					return moerr.NewInternalErrorNoCtx("commit failed")
				}
				ses.AddTempTable(table.Database, table.Alias, "__mo_tmp_target_db_alias")
				return nil
			},
		)
		require.ErrorContains(t, err, "commit failed")
		require.Len(t, ses.tempTables, 1)
		target, ok := ses.GetTempTable(table.Database, table.Alias)
		require.True(t, ok)
		require.Equal(t, "__mo_tmp_target_db_alias", target)
	})

	t.Run("invalid clone ownership cannot claim source physical table", func(t *testing.T) {
		ses := newSession()
		err := migrateTempTables(
			context.Background(), ses, []*query.MigrateTempTable{table},
			func(string) error {
				ses.AddTempTable(table.Database, table.Alias, table.PhysicalName)
				return nil
			},
		)
		require.ErrorContains(t, err, "was not cloned into the target session")
		require.Empty(t, ses.tempTables)
		require.Empty(t, ses.tempTablesRev)
		require.Empty(t, ses.tempTableIdentities)
	})

	t.Run("rejects malformed and duplicate snapshots before duplicate clone", func(t *testing.T) {
		ses := newSession()
		calls := 0
		err := migrateTempTables(
			context.Background(), ses,
			[]*query.MigrateTempTable{table, table},
			func(string) error {
				calls++
				ses.AddTempTable(table.Database, table.Alias, "__mo_tmp_target_db_alias")
				return nil
			},
		)
		require.ErrorContains(t, err, "duplicate temporary-table migration entry")
		require.Zero(t, calls)
	})
}

func TestSessionTempTableTransactionJournal(t *testing.T) {
	newSession := func() *Session {
		return &Session{
			tempTables:    make(map[string]string),
			tempTablesRev: make(map[string]string),
		}
	}

	t.Run("statement rollback restores migration identity", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "visible", "__mo_tmp_real_visible", "", "")
		ses.addTempIndexTable("db", "visible", "__mo_tmp_real_visible", "txn", "stmt")
		require.Empty(t, ses.snapshotTempTables())

		ses.rollbackTempTableStatement("txn", "stmt")

		require.Equal(t, []*query.MigrateTempTable{{
			Database: "db", Alias: "visible", PhysicalName: "__mo_tmp_real_visible",
		}}, ses.snapshotTempTables())
	})

	t.Run("statement rollback restores only that statement", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "existing", "real-existing", "", "")
		ses.addTempTable("db", "created", "real-created", "txn", "stmt-1")
		ses.commitTempTableStatement("txn", "stmt-1")
		ses.removeTempTable("db", "existing", "txn", "stmt-2")

		ses.rollbackTempTableStatement("txn", "stmt-2")

		realName, ok := ses.GetTempTable("db", "existing")
		require.True(t, ok)
		require.Equal(t, "real-existing", realName)
		realName, ok = ses.GetTempTable("db", "created")
		require.True(t, ok)
		require.Equal(t, "real-created", realName)
	})

	t.Run("transaction rollback restores its original aliases", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "existing", "real-existing", "", "")
		ses.addTempTable("db", "created", "real-created", "txn", "stmt-1")
		ses.commitTempTableStatement("txn", "stmt-1")
		ses.removeTempTableByRealName("real-existing", "txn", "stmt-2")
		ses.commitTempTableStatement("txn", "stmt-2")

		ses.rollbackTempTableTransaction("txn")

		realName, ok := ses.GetTempTable("db", "existing")
		require.True(t, ok)
		require.Equal(t, "real-existing", realName)
		_, ok = ses.GetTempTable("db", "created")
		require.False(t, ok)
		require.Empty(t, ses.tempTableTxnJournals)
	})

	t.Run("transaction commit preserves its aliases", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "created", "real-created", "txn", "stmt")
		ses.commitTempTableStatement("txn", "stmt")

		ses.commitTempTableTransaction("txn")

		realName, ok := ses.GetTempTable("db", "created")
		require.True(t, ok)
		require.Equal(t, "real-created", realName)
		require.Empty(t, ses.tempTableTxnJournals)
	})

	t.Run("transaction generations restore only aliases they own", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "first", "real-first", "txn-1", "stmt-1")
		ses.addTempTable("db", "second", "real-second", "txn-2", "stmt-2")
		ses.commitTempTableStatement("txn-2", "stmt-2")
		ses.commitTempTableTransaction("txn-2")

		ses.rollbackTempTableTransaction("txn-1")

		_, ok := ses.GetTempTable("db", "first")
		require.False(t, ok)
		realName, ok := ses.GetTempTable("db", "second")
		require.True(t, ok)
		require.Equal(t, "real-second", realName)
	})
}

type sessionCloseExecutor struct {
	sql  string
	opts executor.Options
	done chan struct{}
}

func (e *sessionCloseExecutor) Exec(
	ctx context.Context, sql string, opts executor.Options,
) (executor.Result, error) {
	e.sql, e.opts = sql, opts
	close(e.done)
	return executor.Result{}, nil
}

func (e *sessionCloseExecutor) ExecTxn(
	context.Context, func(executor.TxnExecutor) error, executor.Options,
) error {
	return nil
}

func TestSessionTemporaryDDLLifetime(t *testing.T) {
	newSession := func() *Session {
		return &Session{tempTables: make(map[string]string), tempTablesRev: make(map[string]string)}
	}
	t.Run("published schema survives unrelated transaction rollback", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "internal", "internal-physical", "txn", "stmt")
		ses.PublishTemporaryTable("db", "public", "public-generation", nil)
		ses.rollbackTempTableTransaction("txn")
		name, ok := ses.GetTempTable("db", "public")
		require.True(t, ok)
		require.Equal(t, "public-generation", name)
		require.True(t, ses.OwnsTemporaryTable("db", name))
		ses.PublishTemporaryTable("db", "generated", "public-generation_t", nil)
		require.True(t, ses.OwnsTemporaryTable("db", "public-generation"))
		require.False(t, ses.OwnsTemporaryTable("other-db", name))
		require.False(t, ses.OwnsTemporaryTable("db", "__mo_tmp_unowned"))
		_, ok = ses.GetTempTable("db", "internal")
		require.False(t, ok)
	})
	t.Run("exact index ownership survives root rename and rollback", func(t *testing.T) {
		ses := newSession()
		ses.PublishTemporaryTable("db", "t", "__mo_tmp_generation_t", map[string]string{"idx": "index-physical"})
		require.False(t, ses.OwnsTemporaryTable("db", "__mo_tmp"))
		require.False(t, ses.OwnsTemporaryTable("db", "__mo_tmp_generation"))
		ses.removeTempTable("db", "t", "txn", "stmt")
		ses.addTempTable("db", "renamed", "renamed-physical", "txn", "stmt")
		require.True(t, ses.OwnsTemporaryTable("db", "index-physical"))
		ses.rollbackTempTableTransaction("txn")
		require.True(t, ses.OwnsTemporaryTable("db", "__mo_tmp_generation_t"))
		require.True(t, ses.OwnsTemporaryTable("db", "index-physical"))
		require.Len(t, ses.snapshotTempTables(), 1, "hidden indexes must not become migration roots")
		ses.RetireTemporaryTable("db", "t", "__mo_tmp_generation_t", []string{"index-physical"})
		require.False(t, ses.OwnsTemporaryTable("db", "index-physical"))
	})

	t.Run("retirement cannot be undone or overwrite replacement", func(t *testing.T) {
		ses := newSession()
		ses.addTempTable("db", "t", "old", "", "")
		ses.removeTempTable("db", "t", "txn", "stmt")
		ses.addTempTable("db", "t", "intermediate", "txn", "stmt")
		ses.addTempIndexTable("db", "idx", "index-physical", "txn", "stmt")
		ses.RetireTemporaryTable("db", "t", "intermediate", []string{"index-physical"})
		require.False(t, ses.OwnsTemporaryTable("db", "intermediate"))
		ses.rollbackTempTableStatement("txn", "stmt")
		_, ok := ses.GetTempTable("db", "t")
		require.False(t, ok)
		ses.PublishTemporaryTable("db", "t", "new-generation", nil)
		ses.rollbackTempTableTransaction("txn")
		name, ok := ses.GetTempTable("db", "t")
		require.True(t, ok)
		require.Equal(t, "new-generation", name)
		snapshot := ses.snapshotTempTables()
		require.Len(t, snapshot, 1)
		require.Equal(t, "new-generation", snapshot[0].PhysicalName)
		tables, _ := ses.takeTempTables()
		require.Len(t, tables, 2)
		require.Empty(t, ses.retiredTempTables)
	})
	t.Run("retired generations consume admission capacity", func(t *testing.T) {
		ses := newSession()
		for i := 0; i < maxSessionTemporaryTableGenerations; i++ {
			name := fmt.Sprintf("generation-%d", i)
			require.NoError(t, ses.CheckTemporaryTableCapacity(context.Background()))
			ses.PublishTemporaryTable("db", "t", name, nil)
			ses.RetireTemporaryTable("db", "t", name, nil)
		}
		require.Error(t, ses.CheckTemporaryTableCapacity(context.Background()))
		require.Empty(t, ses.snapshotTempTables())
		tables, _ := ses.takeTempTables()
		require.Len(t, tables, maxSessionTemporaryTableGenerations)
		require.NoError(t, ses.CheckTemporaryTableCapacity(context.Background()))
	})
}

func TestSessionCloseDropsTemporaryTablesAsOwningTenant(t *testing.T) {
	const service = "session-close-temp-table"
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	InitServerLevelVars(service)
	setPu(service, config.NewParameterUnit(sv, nil, nil, nil))
	runtime.SetupServiceBasedRuntime(service, runtime.DefaultRuntime())
	exec := &sessionCloseExecutor{done: make(chan struct{})}
	runtime.ServiceRuntime(service).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	proto := &testMysqlWriter{}
	ses := NewSession(context.Background(), service, proto, nil)
	ses.SetTenantInfo(&TenantInfo{
		Tenant: "tenant", TenantID: 42,
		User: "admin", UserID: 7,
		DefaultRole: "accountadmin", DefaultRoleID: 9,
	})
	ses.AddTempTable("db`name", "alias", "physical`table")
	ses.Close()

	select {
	case <-exec.done:
	case <-time.After(10 * time.Second):
		t.Fatal("temporary table cleanup did not run")
	}
	require.Equal(t,
		"DROP TABLE IF EXISTS "+sqlquote.QualifiedIdent("db`name", "physical`table"),
		exec.sql,
	)
	require.Equal(t, uint32(42), exec.opts.AccountID())
	require.True(t, exec.opts.HasAccountID())
	statementOpts := exec.opts.StatementOption()
	require.True(t, statementOpts.HasAccountID())
	require.Equal(t, uint32(42), statementOpts.AccountID())
	require.Equal(t, uint32(7), statementOpts.UserID())
	require.Equal(t, uint32(9), statementOpts.RoleID())
}

type resetTempTableExecutor struct {
	sql      []string
	failures int
	failAt   int
}

func (e *resetTempTableExecutor) Exec(
	_ context.Context, sql string, _ executor.Options,
) (executor.Result, error) {
	e.sql = append(e.sql, sql)
	if e.failAt > 0 && len(e.sql) == e.failAt {
		return executor.Result{}, assert.AnError
	}
	if e.failures > 0 {
		e.failures--
		return executor.Result{}, assert.AnError
	}
	return executor.Result{}, nil
}

func (e *resetTempTableExecutor) ExecTxn(
	context.Context, func(executor.TxnExecutor) error, executor.Options,
) error {
	return nil
}

func TestSessionResetTempTablesIsSynchronousAndRetryable(t *testing.T) {
	const service = "session-reset-temp-table"
	sv := &config.FrontendParameters{}
	sv.SetDefaultValues()
	InitServerLevelVars(service)
	setPu(service, config.NewParameterUnit(sv, nil, nil, nil))
	runtime.SetupServiceBasedRuntime(service, runtime.DefaultRuntime())
	exec := &resetTempTableExecutor{failures: 1}
	runtime.ServiceRuntime(service).SetGlobalVariables(runtime.InternalSQLExecutor, exec)

	ses := NewSession(context.Background(), service, &testMysqlWriter{}, nil)
	ses.SetTenantInfo(&TenantInfo{Tenant: "tenant", TenantID: 42})
	ses.PublishTemporaryTable("db", "alias", "physical", map[string]string{"idx": "physical-index"})
	t.Cleanup(ses.Close)

	err := ses.resetTempTables(context.Background())
	require.ErrorIs(t, err, assert.AnError)
	realName, ok := ses.GetTempTable("db", "alias")
	require.True(t, ok, "failed cleanup must retain an owner for retry")
	require.Equal(t, "physical", realName)
	require.True(t, ses.OwnsTemporaryTable("db", "physical-index"))

	require.NoError(t, ses.resetTempTables(context.Background()))
	_, ok = ses.GetTempTable("db", "alias")
	require.False(t, ok)
	require.False(t, ses.OwnsTemporaryTable("db", "physical-index"))
	require.Equal(t, []string{
		"DROP TABLE IF EXISTS " + sqlquote.QualifiedIdent("db", "physical"),
		"DROP TABLE IF EXISTS " + sqlquote.QualifiedIdent("db", "physical"),
	}, exec.sql)
	// A failed reset preserves reclamation ownership, not logical visibility.
	exec.failures = 1
	ses.PublishTemporaryTable("db", "alias", "retired-generation", nil)
	ses.RetireTemporaryTable("db", "alias", "retired-generation", nil)
	require.ErrorIs(t, ses.resetTempTables(context.Background()), assert.AnError)
	_, ok = ses.GetTempTable("db", "alias")
	require.False(t, ok)
	require.Len(t, ses.retiredTempTables, 1)
	require.Empty(t, ses.snapshotTempTables())
	require.NoError(t, ses.resetTempTables(context.Background()))
	require.Empty(t, ses.retiredTempTables)

	// Idle cleanup keeps failed identities retryable and never removes a new
	// generation. A cancelled user request does not discard cleanup ownership.
	exec.failures = 1
	ses.RetireTemporaryTable("db", "alias", "retired-again", nil)
	ses.PublishTemporaryTable("db", "alias", "replacement", nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ses.cleanupRetiredTempTables(ctx)
	require.Len(t, ses.retiredTempTables, 1)
	ses.cleanupRetiredTempTables(ctx)
	require.Empty(t, ses.retiredTempTables)
	name, exists := ses.GetTempTable("db", "alias")
	require.True(t, exists)
	require.Equal(t, "replacement", name)
	require.NoError(t, ses.resetTempTables(context.Background()))
}

func TestRemoveAllPrepareStmts(t *testing.T) {
	ses := &Session{}
	ses.prepareStmts = map[string]*PrepareStmt{
		"s1": {Name: "s1"},
		"s2": {Name: "s2"},
		"s3": {Name: "s3"},
	}

	ses.RemoveAllPrepareStmts()
	assert.Equal(t, 0, len(ses.prepareStmts))
	assert.NotNil(t, ses.prepareStmts)

	// safe to call again on an already-empty session
	ses.RemoveAllPrepareStmts()
	assert.Equal(t, 0, len(ses.prepareStmts))
}

func TestInvalidatePrivilegeCacheInvalidatesRewritePreparedStatements(t *testing.T) {
	ctx := context.Background()
	oldStmt := &PrepareStmt{Name: "old"}
	ses := &Session{
		cache:        &privilegeCache{},
		prepareStmts: map[string]*PrepareStmt{"old": oldStmt},
	}
	ses.rewriteEnabled.Store(true)

	ses.InvalidatePrivilegeCache()

	_, err := ses.GetPrepareStmt(ctx, "old")
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
	require.Equal(t, moerr.ER_NEED_REPREPARE, err.(*moerr.Error).MySQLCode())
	// Explicit cleanup remains available for an invalidated handle.
	got, err := ses.getPrepareStmtAllowInvalidated(ctx, "old")
	require.NoError(t, err)
	require.Same(t, oldStmt, got)

	// A fresh PREPARE replaces the invalidated handle and is executable.
	newStmt := &PrepareStmt{Name: "old"}
	require.NoError(t, ses.SetPrepareStmt(ctx, "old", newStmt))
	got, err = ses.GetPrepareStmt(ctx, "old")
	require.NoError(t, err)
	require.Same(t, newStmt, got)
}

func TestInvalidatePrivilegeCacheInvalidatesMandatoryRoleRulePreparedStatements(t *testing.T) {
	stmt := &PrepareStmt{
		Name:                  "role_rule",
		rewritePolicyCaptured: true,
		rewritePolicyEnabled:  true,
	}
	ses := &Session{
		cache:        &privilegeCache{},
		ruleCache:    map[string]string{"db.t": "select * from db.t where tenant = 1"},
		prepareStmts: map[string]*PrepareStmt{"role_rule": stmt},
	}
	// Mandatory role rules remain active when the optional rewrite switch is
	// disabled.
	ses.rewriteEnabled.Store(false)

	ses.InvalidatePrivilegeCache()

	require.True(t, stmt.rewritePolicyInvalidated.Load())
}

func TestInvalidatePrivilegeCachePreservesPreparedStatementsWithoutRewrite(t *testing.T) {
	ctx := context.Background()
	stmt := &PrepareStmt{Name: "stmt"}
	ses := &Session{
		cache:        &privilegeCache{},
		prepareStmts: map[string]*PrepareStmt{"stmt": stmt},
	}

	ses.InvalidatePrivilegeCache()

	got, err := ses.GetPrepareStmt(ctx, "stmt")
	require.NoError(t, err)
	require.Same(t, stmt, got)
}

func TestSetPrepareStmtRejectsStaleRewritePolicyGeneration(t *testing.T) {
	ctx := context.Background()
	for _, testCase := range []struct {
		name            string
		capturedEnabled bool
		currentEnabled  bool
		currentRoleRule bool
		invalidated     bool
	}{
		{name: "enabled to enabled", capturedEnabled: true, currentEnabled: true, invalidated: true},
		{name: "enabled to disabled", capturedEnabled: true, currentEnabled: false, invalidated: true},
		{name: "disabled to enabled", capturedEnabled: false, currentEnabled: true, invalidated: true},
		{name: "disabled to disabled", capturedEnabled: false, currentEnabled: false},
		{name: "disabled to mandatory role rule", capturedEnabled: false, currentRoleRule: true, invalidated: true},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ses := &Session{
				cache:                   &privilegeCache{},
				ruleCache:               map[string]string{},
				prepareStmts:            make(map[string]*PrepareStmt),
				rewritePolicyGeneration: 1,
			}
			if testCase.currentRoleRule {
				ses.ruleCache["db.t"] = "select * from db.t where tenant = 1"
			}
			ses.rewriteEnabled.Store(testCase.currentEnabled)
			stale := &PrepareStmt{
				Name:                    "stale",
				rewritePolicyCaptured:   true,
				rewritePolicyEnabled:    testCase.capturedEnabled,
				rewritePolicyGeneration: 0,
			}
			require.NoError(t, ses.SetPrepareStmt(ctx, stale.Name, stale))
			require.Equal(t, testCase.invalidated, stale.rewritePolicyInvalidated.Load())
			got, err := ses.GetPrepareStmt(ctx, stale.Name)
			if testCase.invalidated {
				require.Error(t, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
				return
			}
			require.NoError(t, err)
			require.Same(t, stale, got)
		})
	}

	ses := &Session{
		cache:                   &privilegeCache{},
		prepareStmts:            make(map[string]*PrepareStmt),
		rewritePolicyGeneration: 1,
	}
	ses.rewriteEnabled.Store(true)
	fresh := &PrepareStmt{
		Name:                    "fresh",
		rewritePolicyCaptured:   true,
		rewritePolicyEnabled:    true,
		rewritePolicyGeneration: 1,
	}
	require.NoError(t, ses.SetPrepareStmt(ctx, fresh.Name, fresh))
	got, err := ses.GetPrepareStmt(ctx, fresh.Name)
	require.NoError(t, err)
	require.Same(t, fresh, got)
}

func TestPreparedStatementsValidateRefreshedRewritePolicy(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		enabled    bool
		refreshErr error
		generation uint64
		invalid    bool
	}{
		{name: "disabled to mandatory", enabled: true, generation: 1, invalid: true},
		{name: "disabled to disabled", generation: 1},
		{name: "failed load", refreshErr: assert.AnError, generation: 1, invalid: true},
		{name: "concurrent invalidation", generation: 0, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := &PrepareStmt{Name: "old", rewritePolicyCaptured: true}
			fresh := &PrepareStmt{Name: "fresh", rewritePolicyCaptured: true, rewritePolicyGeneration: 1}
			ses := &Session{
				cache:        &privilegeCache{},
				ruleCache:    map[string]string{},
				prepareStmts: map[string]*PrepareStmt{"old": old},
			}
			ses.InvalidatePrivilegeCache()
			require.False(t, old.rewritePolicyInvalidated.Load(), "disabled handle awaits the refreshed policy")
			// Model the cache reload after an error path such as failed SET ROLE.
			ses.ruleCache = map[string]string{}
			if tc.enabled {
				ses.ruleCache["db.t"] = "select * from db.t where tenant = 1"
				seedRewriteRuleCacheProofForTest(ses)
			}
			ses.prepareStmts["fresh"] = fresh
			ses.validatePreparedStatementsAfterRewritePolicyRefresh(
				&rewritePolicySnapshot{generation: tc.generation, enabled: tc.enabled}, tc.refreshErr)
			got, err := ses.GetPrepareStmt(ctx, "old")
			require.Same(t, old, got)
			if tc.invalid {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
			} else {
				require.NoError(t, err)
			}
			_, err = ses.GetPrepareStmt(ctx, "fresh")
			if tc.refreshErr != nil || tc.generation != 1 {
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
			} else {
				require.NoError(t, err, "refresh must preserve handles captured in the current generation")
			}
		})
	}
}

func TestGetPrepareStmtRejectsStaleGenerationWithCurrentMandatoryRules(t *testing.T) {
	stmt := &PrepareStmt{Name: "old", rewritePolicyCaptured: true}
	ses := &Session{
		ruleCache:               map[string]string{"db.t": "select * from db.t where tenant = 1"},
		rewritePolicyGeneration: 1,
		prepareStmts:            map[string]*PrepareStmt{"old": stmt},
	}
	got, err := ses.GetPrepareStmt(context.Background(), "old")
	require.Same(t, stmt, got)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNeedReprepare))
	got, err = ses.getPrepareStmtAllowInvalidated(context.Background(), "old")
	require.NoError(t, err, "explicit cleanup must remain available")
	require.Same(t, stmt, got)
}

func TestPrepareStmtNamesAreCaseInsensitive(t *testing.T) {
	ctx := context.Background()
	ses := &Session{prepareStmts: make(map[string]*PrepareStmt)}
	prepared := &PrepareStmt{ParamTypes: []byte{1}}

	require.NoError(t, ses.SetPrepareStmt(ctx, "MixedCase", prepared))
	require.Contains(t, ses.prepareStmts, "mixedcase")

	got, err := ses.GetPrepareStmt(ctx, "MIXEDCASE")
	require.NoError(t, err)
	require.Same(t, prepared, got)

	replacement := &PrepareStmt{ParamTypes: []byte{2}}
	require.NoError(t, ses.SetPrepareStmt(ctx, "mixedcase", replacement))
	require.Nil(t, prepared.ParamTypes)
	require.Len(t, ses.prepareStmts, 1)

	require.True(t, ses.RemovePrepareStmt("mIxEdCaSe"))
	require.Empty(t, ses.prepareStmts)
	require.Nil(t, replacement.ParamTypes)
}

func TestRemovePrepareStmt(t *testing.T) {
	ses := &Session{
		prepareStmts: map[string]*PrepareStmt{
			"s1": {Name: "s1"},
			"s2": {Name: "s2"},
		},
	}

	assert.True(t, ses.RemovePrepareStmt("s1"))
	assert.NotContains(t, ses.prepareStmts, "s1")
	assert.Contains(t, ses.prepareStmts, "s2")

	assert.False(t, ses.RemovePrepareStmt("s1"))
	assert.False(t, ses.RemovePrepareStmt("missing"))
	assert.Contains(t, ses.prepareStmts, "s2")
}

func TestSession_Cleanup(t *testing.T) {
	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	tz := time.Local
	ses := &Session{}
	ses.timeZone = tz
	ses.txnHandler = &TxnHandler{}

	// 1. Test getCleanupContext with nil txnCtx
	ctx := ses.getCleanupContext()
	assert.NotNil(t, ctx)
	assert.Equal(t, context.Background(), ctx)

	// 2. Test getCleanupContext with valid txnCtx
	ses.txnHandler.txnCtx = context.WithValue(context.Background(), "test", "value")
	ctx2 := ses.getCleanupContext()
	assert.Equal(t, ses.txnHandler.txnCtx, ctx2)

	// 3. Test the code path in reset (manual execution to ensure coverage)
	prev := &Session{}
	prev.txnHandler = &TxnHandler{}
	tempExecCtx := ExecCtx{
		reqCtx: prev.getCleanupContext(),
		ses:    prev,
		txnOpt: FeTxnOption{byRollback: true},
	}
	assert.NotNil(t, tempExecCtx.reqCtx)

	// 4. Test backSession getCleanupContext
	bses := &backSession{}
	bses.txnHandler = &TxnHandler{}
	ctx3 := bses.getCleanupContext()
	assert.NotNil(t, ctx3)

	// 5. Test Routine getCleanupContext
	rt := &Routine{}
	rt.ses = ses
	ctx4 := rt.getCleanupContext()
	assert.Equal(t, ses.txnHandler.txnCtx, ctx4)
}

func BenchmarkSessionOwnsTemporaryTableOrdinary(b *testing.B) {
	ses := &Session{}
	for i := 0; i < 1024; i++ {
		alias := fmt.Sprintf("t%d", i)
		ses.PublishTemporaryTable("db", alias, "__mo_tmp_00112233445566778899aabbccddeeff_db_"+alias, nil)
	}
	ordinary := strings.Repeat("ordinary", 8)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if ses.OwnsTemporaryTable("db", ordinary) {
			b.Fatal("ordinary table claimed as temporary")
		}
	}
}
