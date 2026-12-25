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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/smartystreets/goconvey/convey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	catalog2 "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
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
		table.EXPECT().Stats(gomock.Any(), gomock.Any()).Return(nil, nil).AnyTimes()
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

		_, _, err := tcc.getRelation("abc", "t1", nil, &plan2.Snapshot{TS: ts})
		convey.So(err, convey.ShouldBeNil)

		object, tableRef, _ := tcc.Resolve("abc", "t1", &plan2.Snapshot{TS: ts})
		convey.So(object, convey.ShouldNotBeNil)
		convey.So(tableRef, convey.ShouldNotBeNil)

		ref := &plan.ObjectRef{
			SchemaName: "schema",
			PubInfo: &plan.PubInfo{
				TenantId: 0,
			},
		}
		object, tableRef, _ = tcc.ResolveIndexTableByRef(ref, "indexTable", &plan2.Snapshot{TS: ts})
		convey.So(object, convey.ShouldNotBeNil)
		convey.So(tableRef, convey.ShouldNotBeNil)

		stats, err := tcc.Stats(&plan2.ObjectRef{SchemaName: "abc", ObjName: "t1"}, &plan2.Snapshot{TS: ts})
		convey.So(err, convey.ShouldBeNil)
		convey.So(stats, convey.ShouldBeNil)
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

		_, _, err := tcc.ResolveIndexTableByRef(ref, "index_table", &plan2.Snapshot{})

		// If the index was correctly registered, we would mock it:
		// ses.AddTempTable("db1", "index_table", "mo_index_table_real")

		// Assert that it fails with NoSuchTable because it's not in temp tables
		convey.So(err, convey.ShouldNotBeNil)
		convey.So(moerr.IsMoErrCode(err, moerr.ErrNoSuchTable), convey.ShouldBeTrue)
	})
}

func TestSessionSetTimeZone(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ses := newSes(ctrl)
	ctx := context.Background()

	// Test offset timezones
	t.Run("offset timezones", func(t *testing.T) {
		err := ses.SetSessionSysVar(ctx, "time_zone", "+00:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val := ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "+00:00", val)

		err = ses.SetSessionSysVar(ctx, "time_zone", "+08:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "+08:00", val)

		err = ses.SetSessionSysVar(ctx, "time_zone", "-08:00")
		assert.NoError(t, err)
		assert.Equal(t, ses.GetTimeZone().String(), "FixedZone")
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "-08:00", val)
	})

	// Test UTC special handling (case-insensitive, no timezone database dependency)
	t.Run("UTC special handling", func(t *testing.T) {
		// Test "UTC" (uppercase)
		err := ses.SetSessionSysVar(ctx, "time_zone", "UTC")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val := ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)

		// Test "utc" (lowercase) - should also work and use time.UTC directly
		err = ses.SetSessionSysVar(ctx, "time_zone", "utc")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)

		// Test "Utc" (mixed case)
		err = ses.SetSessionSysVar(ctx, "time_zone", "Utc")
		assert.NoError(t, err)
		assert.Equal(t, time.UTC, ses.GetTimeZone())
		val = ses.GetSessionSysVars().Get("time_zone")
		assert.Equal(t, "UTC", val)
	})

	// Test IANA timezone names (case-sensitive)
	t.Run("IANA timezone names case-sensitive", func(t *testing.T) {
		// Test correct case: "Asia/Shanghai"
		err := ses.SetSessionSysVar(ctx, "time_zone", "Asia/Shanghai")
		if err == nil {
			// Only test if timezone database is available
			assert.NotNil(t, ses.GetTimeZone())
			val := ses.GetSessionSysVars().Get("time_zone")
			// Should preserve original case
			assert.Equal(t, "Asia/Shanghai", val)
		}

		// Test correct case: "America/New_York"
		err = ses.SetSessionSysVar(ctx, "time_zone", "America/New_York")
		if err == nil {
			assert.NotNil(t, ses.GetTimeZone())
			val := ses.GetSessionSysVars().Get("time_zone")
			// Should preserve original case
			assert.Equal(t, "America/New_York", val)
		}
	})

	// Test empty string handling
	t.Run("empty string handling", func(t *testing.T) {
		err := ses.SetSessionSysVar(ctx, "time_zone", "")
		// Empty string gets converted to lowercase, then tries to load as location
		// This may fail if timezone database is not available, which is expected
		if err == nil {
			assert.NotNil(t, ses.GetTimeZone())
		}
	})

	// Test invalid timezone
	t.Run("invalid timezone", func(t *testing.T) {
		err := ses.SetSessionSysVar(ctx, "time_zone", "Invalid/Timezone")
		assert.Error(t, err)
	})

	// Test invalid offset format
	t.Run("invalid offset format", func(t *testing.T) {
		err := ses.SetSessionSysVar(ctx, "time_zone", "+25:00")
		assert.Error(t, err)

		err = ses.SetSessionSysVar(ctx, "time_zone", "+08:60")
		assert.Error(t, err)
	})
}

func TestSession_Migrate(t *testing.T) {
	sid := "ms1"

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
			txnOperator.EXPECT().NextSequence().Return(uint64(0)).AnyTimes()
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
			Tenant:   GetDefaultTenant(),
			TenantID: GetSysTenantId(),
		}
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
		bh.sql2result[getSqlForInheritedRoleIDsForRuleCache(0)] = newMrsForInheritedRoleIdOfRoleId(nil)
		bh.sql2result[getSqlForRoleRulesOfRoleIDs([]int64{0})] = newMrsForRewriteRules(nil)

		bhStub := gostub.StubFunc(&NewBackgroundExec, bh)
		defer bhStub.Reset()

		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{
			DB:               "d1",
			RoleState:        migrationRoleState(s),
			LastAffectedRows: 7,
		})
		assert.NoError(t, err)
		assert.Equal(t, "d1", s.GetDatabaseName())
		assert.Empty(t, s.prepareStmts)
		assert.Equal(t, int64(7), s.GetLastAffectedRows())
		assert.Equal(t, int64(7), s.GetProc().GetAffectedRows())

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

	t.Run("reject role mismatch without prepared statements", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		s.SetLastAffectedRows(9)
		s.GetTenantInfo().SetDefaultRole("renamed_role")
		role := migrationRoleState(s)
		sources := []*query.MigrateConnRoleState{nil}
		for _, change := range []func(*query.MigrateConnRoleState){
			func(state *query.MigrateConnRoleState) { state.AccountID++ },
			func(state *query.MigrateConnRoleState) { state.UserID++ },
			func(state *query.MigrateConnRoleState) { state.PrimaryRoleID++ },
			func(state *query.MigrateConnRoleState) { state.AllSecondaryRoles = !state.AllSecondaryRoles },
			func(state *query.MigrateConnRoleState) { state.PrimaryRoleName = "original_role" },
			func(state *query.MigrateConnRoleState) { state.PrimaryRoleName = "" },
			func(state *query.MigrateConnRoleState) {
				state.LowerCaseTableNames = (state.LowerCaseTableNames + 1) % 3
			},
			func(state *query.MigrateConnRoleState) { state.LowerCaseTableNames = 3 },
		} {
			source := *role
			change(&source)
			sources = append(sources, &source)
		}
		for _, source := range sources {
			err := Migrate(t.Context(), s, &query.MigrateConnToRequest{
				DB: "d1", LastAffectedRows: 7, RoleState: source,
			})
			expected := moerr.GetOkExpectedNotSafeToStartTransfer()
			if source != nil && source.AccountID == role.AccountID && source.UserID == role.UserID &&
				source.AllSecondaryRoles == role.AllSecondaryRoles && source.PrimaryRoleName != "" {
				switch {
				case source.LowerCaseTableNames == role.LowerCaseTableNames:
					expected = moerr.GetOkExpectedMigrationRoleChanged()
				case source.LowerCaseTableNames >= 0 && source.LowerCaseTableNames <= 2:
					expected = moerr.GetOkExpectedMigrationTableNameModeChanged()
				}
			}
			require.ErrorIs(t, err, expected)
			require.Empty(t, s.GetDatabaseName())
			require.Equal(t, int64(9), s.GetLastAffectedRows())
		}
	})

	t.Run("reject unverified prepared state", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		runtime.SetupServiceBasedRuntime(sid, runtime.DefaultRuntime())
		InitServerLevelVars(sid)
		SetSessionAlloc(sid, NewSessionAllocator(&config.ParameterUnit{SV: sv}))
		s := genSession(ctrl, "d1", nil)
		s.SetLastAffectedRows(9)
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{
			DB: "d1", LastAffectedRows: 7, RoleState: migrationRoleState(s),
			PrepareStmts: []*query.PrepareStmt{{Name: "p", SQL: "select 1"}},
		})
		require.ErrorIs(t, err, moerr.GetOkExpectedNotSafeToStartTransfer())
		require.Empty(t, s.prepareStmts)
		require.Equal(t, int64(9), s.GetLastAffectedRows())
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
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{
			ConnID:    88,
			DB:        "d1",
			RoleState: migrationRoleState(s),
			UserLevelLocks: []*query.UserLevelLock{
				{Name: "restored_lock", Count: 2},
			},
		})
		assert.ErrorContains(t, err, "cannot migrate connection while user-level locks are held")
		assert.Empty(t, function.UserLevelLocksForMigration(s.proc))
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
		s := genSession(ctrl, "d2", context.Canceled)
		err := Migrate(context.Background(), s, &query.MigrateConnToRequest{DB: "d2", RoleState: migrationRoleState(s)})
		assert.Equal(t, "", s.GetDatabaseName())
		assert.NoError(t, err)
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

		err := Migrate(ctx, s, &query.MigrateConnToRequest{DB: "d3", LastAffectedRows: 3})
		assert.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, int64(9), s.GetLastAffectedRows())
	})
}

func Test_connectionid(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	s := newSes(ctrl)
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
	err := setUserUnlock(ctx, "user1", bh)
	assert.NoError(t, err)

	// increaseLoginAttempts
	err = increaseLoginAttempts(ctx, "user1", bh)
	assert.NoError(t, err)

	// updateLockTime
	err = updateLockTime(ctx, "user1", bh)
	assert.NoError(t, err)

	// unlock
	err = setUserLock(ctx, "user1", bh)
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
		tempTables:    make(map[tempTableEntry]string),
		tempTablesRev: make(map[tempTableEntry]tempTableEntry),
	}

	assert.Equal(t, uint64(0), ses.GetTempTableVersion())
	ses.AddTempTable("db1", "alias", "real")
	assert.Equal(t, uint64(1), ses.GetTempTableVersion())

	// Replacing a mapping changes name resolution and removes the stale reverse
	// mapping.
	ses.AddTempTable("db1", "alias", "real2")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())
	ses.RemoveTempTableByRealName("db1", "real")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())

	name, ok := ses.GetTempTable("db1", "alias")
	assert.True(t, ok)
	assert.Equal(t, "real2", name)

	// Re-registering the same mapping does not change name resolution.
	ses.AddTempTable("db1", "alias", "real2")
	assert.Equal(t, uint64(2), ses.GetTempTableVersion())

	ses.RemoveTempTableByRealName("db1", "real2")
	assert.Equal(t, uint64(3), ses.GetTempTableVersion())
	_, ok = ses.GetTempTable("db1", "alias")
	assert.False(t, ok)

	// Removing an absent mapping does not change name resolution.
	ses.RemoveTempTableByRealName("db1", "real2")
	ses.RemoveTempTable("db1", "alias")
	assert.Equal(t, uint64(3), ses.GetTempTableVersion())

	ses.AddTempTable("db1", "alias", "real3")
	assert.Equal(t, uint64(4), ses.GetTempTableVersion())
	ses.RemoveTempTable("db1", "alias")
	assert.Equal(t, uint64(5), ses.GetTempTableVersion())
}

func TestSessionTempTableMapQualifiedRealName(t *testing.T) {
	ses := &Session{
		tempTables:    make(map[tempTableEntry]string),
		tempTablesRev: make(map[tempTableEntry]tempTableEntry),
	}
	name := defines.GenTempTableName(ses.uuid, "a_b", "c")
	require.Equal(t, name, defines.GenTempTableName(ses.uuid, "a", "b_c"))
	ses.AddTempTable("a_b", "c", name)
	ses.AddTempTable("a", "b_c", name)

	ses.RemoveTempTableByRealName("a_b", name)
	_, ok := ses.GetTempTable("a_b", "c")
	require.False(t, ok)
	got, ok := ses.GetTempTable("a", "b_c")
	require.True(t, ok)
	require.Equal(t, name, got)

	// Replacing or removing one mapping must retain the other's reverse key.
	ses.AddTempTable("a_b", "c", name)
	ses.AddTempTable("a_b", "c", "replacement")
	ses.RemoveTempTable("a_b", "c")
	ses.RemoveTempTableByRealName("a", name)
	_, ok = ses.GetTempTable("a", "b_c")
	require.False(t, ok)
	require.Equal(t, uint64(7), ses.GetTempTableVersion())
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

type tempTableSQLExecutor struct {
	executor.SQLExecutor
	exec func(context.Context, string, executor.Options) (executor.Result, error)
}

func (e *tempTableSQLExecutor) Exec(ctx context.Context, sql string, opts executor.Options) (executor.Result, error) {
	return e.exec(ctx, sql, opts)
}

func installTempTableSQLExecutor(t *testing.T, ses *Session, sqlExec *tempTableSQLExecutor) {
	t.Helper()
	rt := runtime.ServiceRuntime(ses.GetService())
	previous, exists := rt.GetGlobalVariables(runtime.InternalSQLExecutor)
	rt.SetGlobalVariables(runtime.InternalSQLExecutor, sqlExec)
	t.Cleanup(func() {
		if exists {
			rt.SetGlobalVariables(runtime.InternalSQLExecutor, previous)
		} else {
			rt.CompareAndDeleteGlobalVariables(runtime.InternalSQLExecutor, sqlExec)
		}
	})
}

func TestSessionCloseJoinsTempTableCleanup(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	ses.AddTempTable("db1", "temp1", "__mo_tmp_test_db1_temp1")
	ses.GetTxnHandler().txnCtxCancel()

	resultPool := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(resultPool) })
	resultBatch := batch.NewWithSize(1)
	resultBatch.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	t.Cleanup(func() { resultBatch.Clean(resultPool) })
	require.NoError(t, vector.AppendFixed(resultBatch.Vecs[0], int64(1), false, resultPool))
	require.Positive(t, resultPool.CurrNB()+resultPool.OnHeapCurrNB())

	type dropCall struct {
		ctx context.Context
		sql string
	}
	entered, release := make(chan dropCall, 1), make(chan struct{})
	installTempTableSQLExecutor(t, ses, &tempTableSQLExecutor{
		exec: func(ctx context.Context, sql string, _ executor.Options) (executor.Result, error) {
			entered <- dropCall{ctx: ctx, sql: sql}
			<-release
			return executor.Result{Mp: resultPool, Batches: []*batch.Batch{resultBatch}}, nil
		},
	})
	closed := make(chan struct{})
	go func() {
		ses.Close()
		close(closed)
	}()
	released := false
	defer func() {
		if !released {
			close(release)
		}
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Error("session did not finish closing")
		}
	}()

	select {
	case call := <-entered:
		require.Contains(t, call.sql, "__mo_tmp_test_db1_temp1")
		require.NoError(t, call.ctx.Err(), "final cleanup owns a fresh budget")
		deadline, ok := call.ctx.Deadline()
		require.True(t, ok)
		require.LessOrEqual(t, time.Until(deadline), time.Minute)
	case <-time.After(5 * time.Second):
		t.Fatal("temporary table cleanup did not start")
	}

	select {
	case <-closed:
		t.Fatal("Session.Close returned while temporary table cleanup was active")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	released = true
	select {
	case <-closed:
		require.Zero(t, resultPool.CurrNB()+resultPool.OnHeapCurrNB(), "cleanup must release the SQL result")
		require.Nil(t, ses.GetMemPool(), "session resources must be released after cleanup")
	case <-time.After(5 * time.Second):
		t.Fatal("session did not finish closing")
	}
}

func TestResetTempTableCleanupKeepsOldOwnerUntilSuccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cancel bool
	}{
		{name: "healthy"},
		{name: "caller cancellation", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			const db, alias, realName = "Case.Db", "Temp1", "__mo_tmp_test_Case.Db_Temp1"
			ses.AddTempTable(db, alias, realName)
			minCommit := timestamp.Timestamp{PhysicalTime: 42}
			ses.lastCommitTS = minCommit
			ses.rm = &RoutineManager{sessionManager: queryservice.NewSessionManager()}
			manager := ses.rm.sessionManager
			manager.AddSession(ses)

			protocol := ses.GetResponser().MysqlRrWr()
			protocol.SetStr(DBNAME, db)
			routine := NewRoutine(t.Context(), protocol, &config.FrontendParameters{})
			routine.setSession(ses)
			ses.rt = routine
			t.Cleanup(routine.cancelRoutineFunc)

			budget, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			ctx, cancel := context.WithCancelCause(budget)
			defer cancel(nil)
			cause := errors.New("reset canceled by its caller")
			deadline, _ := ctx.Deadline()
			calls := 0
			sqlExec := &tempTableSQLExecutor{
				exec: func(dropCtx context.Context, sql string, opts executor.Options) (executor.Result, error) {
					calls++
					require.Equal(t, "DROP TABLE IF EXISTS "+quoteIdentifierForSQL(db)+"."+quoteIdentifierForSQL(realName), sql)
					dropDeadline, ok := dropCtx.Deadline()
					require.True(t, ok)
					require.Equal(t, deadline, dropDeadline)
					require.Equal(t, minCommit, opts.MinCommittedTS())
					require.Equal(t, ses.GetTenantInfo().GetTenantID(), opts.AccountID())
					require.True(t, opts.HasAccountID())
					require.Zero(t, opts.LowerCaseTableNames())
					if tc.cancel && calls == 1 {
						cancel(cause)
						return executor.Result{}, dropCtx.Err()
					}
					return executor.Result{}, nil
				},
			}
			installTempTableSQLExecutor(t, ses, sqlExec)
			t.Cleanup(func() {
				current := routine.getSession()
				if current != nil && current.GetMemPool() != nil {
					sqlExec.exec = func(context.Context, string, executor.Options) (executor.Result, error) {
						return executor.Result{}, nil
					}
					current.ReserveConn()
					current.Close()
				}
			})

			err := routine.resetSessionWithContext(ctx, "", &query.ResetSessionResponse{})
			require.Equal(t, 1, calls)
			if tc.cancel {
				require.ErrorIs(t, err, cause)
				require.Same(t, ses, routine.getSession())
				require.Equal(t, db, protocol.GetStr(DBNAME))
				require.Equal(t, []queryservice.Session{ses}, manager.GetAllSessions())
				name, exists := ses.GetTempTable(db, alias)
				require.True(t, exists)
				require.Equal(t, realName, name)
				require.NotNil(t, ses.GetMemPool())

				err = routine.resetSessionWithContext(budget, "", &query.ResetSessionResponse{})
				require.Equal(t, 2, calls, "the retained owner must retry the drop")
			}
			require.NoError(t, err)
			current := routine.getSession()
			require.NotSame(t, ses, current)
			require.Equal(t, []queryservice.Session{current}, manager.GetAllSessions())
			_, exists := current.GetTempTable(db, alias)
			require.False(t, exists)
			require.Nil(t, ses.GetMemPool())
		})
	}
}

func TestResetTempTableCleanupCollidingNames(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reverse    bool
		failSecond bool
	}{
		{name: "partial failure", failSecond: true},
		{name: "partial failure reverse registration", reverse: true, failSecond: true},
		{name: "success"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			name := defines.GenTempTableName(ses.uuid, "a_b", "c")
			require.Equal(t, name, defines.GenTempTableName(ses.uuid, "a", "b_c"))
			addA := func() { ses.AddTempTable("a_b", "c", name) }
			addB := func() { ses.AddTempTable("a", "b_c", name) }
			if tc.reverse {
				addB()
				addA()
			} else {
				addA()
				addB()
			}
			ses.rm = &RoutineManager{sessionManager: queryservice.NewSessionManager()}
			ses.rm.sessionManager.AddSession(ses)
			protocol := ses.GetResponser().MysqlRrWr()
			protocol.SetStr(DBNAME, "a_b")
			routine := NewRoutine(t.Context(), protocol, &config.FrontendParameters{})
			routine.setSession(ses)
			ses.rt = routine
			t.Cleanup(routine.cancelRoutineFunc)

			dropA := "DROP TABLE IF EXISTS " + quoteIdentifierForSQL("a_b") + "." + quoteIdentifierForSQL(name)
			dropB := "DROP TABLE IF EXISTS " + quoteIdentifierForSQL("a") + "." + quoteIdentifierForSQL(name)
			failure := errors.New("injected drop failure")
			failB := tc.failSecond
			calls := make(map[string]int)
			sqlExec := &tempTableSQLExecutor{exec: func(_ context.Context, sql string, _ executor.Options) (executor.Result, error) {
				calls[sql]++
				if sql == dropB && failB {
					return executor.Result{}, failure
				}
				return executor.Result{}, nil
			}}
			installTempTableSQLExecutor(t, ses, sqlExec)
			t.Cleanup(func() {
				failB = false
				if current := routine.getSession(); current != nil && current.GetMemPool() != nil {
					current.ReserveConn()
					current.Close()
				}
			})

			err := routine.resetSessionWithContext(t.Context(), "", &query.ResetSessionResponse{})
			if tc.failSecond {
				require.ErrorIs(t, err, failure)
				require.Same(t, ses, routine.getSession())
				require.Equal(t, "a_b", protocol.GetStr(DBNAME))
				_, ok := ses.GetTempTable("a_b", "c")
				require.False(t, ok)
				got, ok := ses.GetTempTable("a", "b_c")
				require.True(t, ok)
				require.Equal(t, name, got)
				require.Equal(t, uint64(3), ses.GetTempTableVersion())
				failB = false
				err = routine.resetSessionWithContext(t.Context(), "", &query.ResetSessionResponse{})
			}
			require.NoError(t, err)
			require.NotSame(t, ses, routine.getSession())
			require.Equal(t, 1, calls[dropA])
			wantB := 1
			if tc.failSecond {
				wantB = 2
			}
			require.Equal(t, wantB, calls[dropB], "old session close must not repeat a successful drop")
			require.Len(t, calls, 2)
		})
	}
}

func TestTempTableCleanupPreservesReplacement(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	ses.AddTempTable("db", "alias", "original")
	sqlExec := &tempTableSQLExecutor{exec: func(context.Context, string, executor.Options) (executor.Result, error) {
		ses.AddTempTable("db", "alias", "replacement")
		return executor.Result{}, nil
	}}
	installTempTableSQLExecutor(t, ses, sqlExec)
	t.Cleanup(func() {
		sqlExec.exec = func(context.Context, string, executor.Options) (executor.Result, error) {
			return executor.Result{}, nil
		}
		ses.Close()
	})
	require.NoError(t, ses.dropTemporaryTables(t.Context()))
	got, ok := ses.GetTempTable("db", "alias")
	require.True(t, ok)
	require.Equal(t, "replacement", got)
	require.Equal(t, uint64(2), ses.GetTempTableVersion())
}

func TestSelectIntoCaptureAcrossBatches(t *testing.T) {
	ses := &Session{}
	exec := &ExecCtx{reqCtx: t.Context(), stmt: &tree.Select{Select: &tree.SelectClause{IntoVars: []*tree.VarExpr{{Name: "x"}}}}}
	capture := ses.GetOutputCallback(exec)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := batch.NewWithSize(1)
	defer b.Clean(mp)
	var err error
	b.Vecs[0], err = vector.NewConstFixed(types.T_int64.ToType(), int64(8), 1, mp)
	require.NoError(t, err)
	b.SetRowCount(1)
	require.NoError(t, capture(nil, nil))
	require.NoError(t, capture(b, nil))
	require.Equal(t, []any{int64(8)}, exec.intoResult.row)
	require.True(t, moerr.IsMoErrCode(capture(b, nil), moerr.ErrSelectIntoRows))
	next := ses.GetOutputCallback(exec)
	require.Nil(t, exec.intoResult.row)
	require.NoError(t, next(b, nil))
}

func TestSelectIntoCaptureRetainsExpressionTypes(t *testing.T) {
	ses := &Session{}
	exec := &ExecCtx{reqCtx: t.Context(), stmt: &tree.Select{Select: &tree.SelectClause{
		IntoVars: []*tree.VarExpr{{Name: "str"}, {Name: "dec"}},
	}}}
	capture := ses.GetOutputCallback(exec)
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	b := batch.NewWithSize(2)
	defer b.Clean(mp)
	textType := types.T_varchar.ToType()
	textType.Charset = types.CharsetBinary
	decType := types.New(types.T_decimal64, 8, 2)
	var err error
	b.Vecs[0], err = vector.NewConstBytes(textType, []byte("A"), 1, mp)
	require.NoError(t, err)
	b.Vecs[1], err = vector.NewConstFixed(decType, types.Decimal64(125), 1, mp)
	require.NoError(t, err)
	b.SetRowCount(1)
	require.NoError(t, capture(b, nil))
	require.Equal(t, []any{[]byte("A"), "1.25"}, exec.intoResult.row)
	require.Equal(t, textType, exec.intoResult.types[0])
	require.Equal(t, decType, exec.intoResult.types[1])
}

func TestTempTableRenameTransactions(t *testing.T) {
	for _, aborted := range []bool{false, true} {
		t.Run(fmt.Sprintf("aborted=%v", aborted), func(t *testing.T) {
			ctx := t.Context()
			ses := &Session{
				tempTables:    make(map[tempTableEntry]string),
				tempTablesRev: make(map[tempTableEntry]tempTableEntry),
			}
			op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			meta := txn.TxnMeta{ID: []byte("rename")}
			op.EXPECT().Txn().Return(meta).AnyTimes()
			var callback client.TxnEventCallback
			op.EXPECT().AppendEventCallback(client.ClosedEvent, gomock.Any()).DoAndReturn(
				func(_ client.EventType, cb client.TxnEventCallback) { callback = cb },
			).Times(1)

			ses.AddTempTable("db", "a", "physical_a")
			ses.AddTempTable("db", "occupied", "physical_occupied")
			require.True(t, moerr.IsMoErrCode(ses.RenameTempTable(ctx, op, "db", "missing", "b", "physical_b"), moerr.ErrNoSuchTable))
			require.True(t, moerr.IsMoErrCode(ses.RenameTempTable(ctx, op, "db", "a", "occupied", "physical_occupied"), moerr.ErrTableAlreadyExists))
			require.NoError(t, ses.RenameTempTable(ctx, op, "db", "a", "b", "physical_b"))
			back := &backSession{}
			back.upstream = ses
			require.NoError(t, back.RenameTempTable(ctx, op, "db", "b", "c", "physical_c"))
			require.Error(t, (*backSession)(nil).RenameTempTable(ctx, op, "db", "b", "c", "physical_c"))
			require.Equal(t, map[tempTableEntry]string{
				{db: "db", name: "c"}: "physical_c", {db: "db", name: "occupied"}: "physical_occupied",
			}, ses.tempTables)
			require.NotNil(t, callback.Func)
			if aborted {
				meta.Status = txn.TxnStatus_Aborted
			} else {
				meta.Status = txn.TxnStatus_Committed
			}
			require.NoError(t, callback.Func(ctx, op, client.TxnEvent{Txn: meta}, callback.Value))
			require.Empty(t, ses.tempTableRenames)
			finalAlias, finalPhysical := "c", "physical_c"
			if aborted {
				finalAlias, finalPhysical = "a", "physical_a"
			}
			require.Equal(t, map[tempTableEntry]string{
				{db: "db", name: finalAlias}: finalPhysical, {db: "db", name: "occupied"}: "physical_occupied",
			}, ses.tempTables)
			ses.RemoveTempTableByRealName("db", finalPhysical)
			require.Len(t, ses.tempTables, 1)
			require.Len(t, ses.tempTablesRev, 1)
		})
	}
}
