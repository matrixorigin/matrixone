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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
)

func TestExecCtxWithRootSQLRestoresScopedValues(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses, input: &UserInput{useParserSQLMode: true}}
	tcc := &TxnCompilerContext{execCtx: execCtx}
	wantErr := errors.New("stop")
	mode, explicit := tcc.GetRootSQLMode()
	require.True(t, explicit)
	require.Empty(t, mode)

	require.NoError(t, execCtx.withRootSQL("outer SQL", "ANSI_QUOTES", func() error {
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		mode, explicit = tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "ANSI_QUOTES", mode)
		require.ErrorIs(t, execCtx.withRootSQL("inner SQL", "", func() error {
			require.Equal(t, "inner SQL", tcc.GetRootSql())
			mode, explicit = tcc.GetRootSQLMode()
			require.True(t, explicit)
			require.Empty(t, mode)
			return wantErr
		}), wantErr)
		require.Equal(t, "outer SQL", tcc.GetRootSql())
		mode, explicit = tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "ANSI_QUOTES", mode)
		return nil
	}))
	require.Equal(t, "session SQL", tcc.GetRootSql())
	mode, explicit = tcc.GetRootSQLMode()
	require.True(t, explicit)
	require.Empty(t, mode)
}

func TestExecCtxWithRootSQLRestoresAfterPanic(t *testing.T) {
	ses := &Session{}
	ses.SetSql("session SQL")
	execCtx := &ExecCtx{ses: ses}
	tcc := &TxnCompilerContext{execCtx: execCtx}

	require.PanicsWithValue(t, "boom", func() {
		_ = execCtx.withRootSQL("prepared SQL", "ANSI_QUOTES", func() error {
			require.Equal(t, "prepared SQL", tcc.GetRootSql())
			panic("boom")
		})
	})
	require.Equal(t, "session SQL", tcc.GetRootSql())
}

func TestExecCtxCloseClearsRootSQLOverride(t *testing.T) {
	rootSQL := rootSQLSource{text: "prepared SQL", mode: "ANSI_QUOTES"}
	execCtx := &ExecCtx{rootSQLOverride: &rootSQL}
	execCtx.Close()
	require.Nil(t, execCtx.rootSQLOverride)
}

func TestPreparedPlanningContextRestoresCallerOnFailure(t *testing.T) {
	ses := &Session{}
	ses.SetSql("execute s")
	execCtx := &ExecCtx{ses: ses, input: &UserInput{useParserSQLMode: true, parserSQLMode: "caller mode"}}
	tcc := &TxnCompilerContext{execCtx: execCtx, dbName: "caller_db"}
	prepared := &PrepareStmt{Sql: "create view v as select 1", schedulingSQLMode: "", defaultDatabase: "prepare_db"}
	wantErr := context.Canceled
	checkPrepared := func() {
		require.Equal(t, prepared.Sql, tcc.GetRootSql())
		mode, explicit := tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Empty(t, mode)
		require.Equal(t, "prepare_db", tcc.GetDatabase())
	}
	checkCaller := func() {
		require.Equal(t, "execute s", tcc.GetRootSql())
		mode, explicit := tcc.GetRootSQLMode()
		require.True(t, explicit)
		require.Equal(t, "caller mode", mode)
		require.Equal(t, "caller_db", tcc.GetDatabase())
	}
	require.ErrorIs(t, withPreparedPlanningContext(execCtx, tcc, prepared, func() error {
		checkPrepared()
		return wantErr
	}), wantErr)
	checkCaller()
	require.PanicsWithValue(t, "boom", func() {
		_ = withPreparedPlanningContext(execCtx, tcc, prepared, func() error {
			checkPrepared()
			panic("boom")
		})
	})
	checkCaller()
}

func TestGetConfig(t *testing.T) {
	tcc := &TxnCompilerContext{
		execCtx: &ExecCtx{
			ses: &Session{},
		},
	}

	tests := []struct {
		varName   string
		dbName    string
		tblName   string
		expected  string
		expectErr bool
	}{
		{
			varName:   "unique_check_on_autoincr",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expected:  "None",
			expectErr: true,
		},
		{
			varName:  "unique_check_on_autoincr",
			dbName:   "mo_catalog",
			tblName:  "test_tbl",
			expected: "Check",
		},
		{
			varName:   "invalid_var",
			dbName:    "test_db",
			tblName:   "test_tbl",
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.varName, func(t *testing.T) {
			val, err := tcc.GetConfig(tt.varName, tt.dbName, tt.tblName)
			if tt.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, tt.expected, val)
			}
			require.True(t, len(tcc.GetAccountName()) > 0)
		})
	}
}

type showCreateDatabaseCtxKey struct{}

// showCreateDatabaseReqCtx matches the request context handed to storage by
// GetDatabaseCreateSql. It must descend from the request context (marker
// value) and carry defines.TenantIDKey{} == tenant iff hasTenant.
type showCreateDatabaseReqCtx struct {
	hasTenant bool
	tenant    uint32
}

func (m showCreateDatabaseReqCtx) Matches(x any) bool {
	ctx, ok := x.(context.Context)
	if !ok || ctx.Value(showCreateDatabaseCtxKey{}) != "req" {
		return false
	}
	v := ctx.Value(defines.TenantIDKey{})
	if !m.hasTenant {
		return v == nil
	}
	id, ok := v.(uint32)
	return ok && id == m.tenant
}

func (m showCreateDatabaseReqCtx) String() string {
	if !m.hasTenant {
		return "request context without defines.TenantIDKey"
	}
	return fmt.Sprintf("request context with defines.TenantIDKey == %d", m.tenant)
}

func newShowCreateDatabaseTxnCompilerContext(
	defaultDB string,
	txnOp TxnOperator,
	storage *mock_frontend.MockEngine,
) *TxnCompilerContext {
	ses := &Session{feSessionImpl: feSessionImpl{
		txnHandler: &TxnHandler{txnOp: txnOp, storage: storage},
	}}
	reqCtx := context.WithValue(context.Background(), showCreateDatabaseCtxKey{}, "req")
	return &TxnCompilerContext{
		dbName:  defaultDB,
		execCtx: &ExecCtx{reqCtx: reqCtx, ses: ses},
	}
}

func TestTxnCompilerContextGetDatabaseCreateSqlRequiresDatabase(t *testing.T) {
	ctrl := gomock.NewController(t)
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().Database(gomock.Any(), gomock.Any(), gomock.Any()).Times(0)
	tcc := newShowCreateDatabaseTxnCompilerContext("", mock_frontend.NewMockTxnOperator(ctrl), storage)

	got, err := tcc.GetDatabaseCreateSql("", nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB), "got %v", err)
	require.Empty(t, got)
}

func TestTxnCompilerContextGetDatabaseCreateSqlUsesCurrentTxn(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1` /*!40100 DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci */"
	for _, tc := range []struct {
		name      string
		dbName    string
		defaultDB string
		snapshot  *plan2.Snapshot
	}{
		{name: "explicit database", dbName: "db1", defaultDB: "other", snapshot: nil},
		{name: "empty name falls back to default database", dbName: "", defaultDB: "db1", snapshot: &plan2.Snapshot{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Times(0)
			database := mock_frontend.NewMockDatabase(ctrl)
			database.EXPECT().GetCreateSql(showCreateDatabaseReqCtx{}).Return(createSQL)
			storage := mock_frontend.NewMockEngine(ctrl)
			storage.EXPECT().Database(showCreateDatabaseReqCtx{}, "db1", txnOp).Return(database, nil)
			tcc := newShowCreateDatabaseTxnCompilerContext(tc.defaultDB, txnOp, storage)

			got, err := tcc.GetDatabaseCreateSql(tc.dbName, tc.snapshot)
			require.NoError(t, err)
			require.Equal(t, createSQL, got)
		})
	}
}

func TestTxnCompilerContextGetDatabaseCreateSqlSnapshotNotOlderThanTxnUsesCurrentTxn(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1`"
	ctrl := gomock.NewController(t)
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}})
	txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Times(0)
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().GetCreateSql(showCreateDatabaseReqCtx{}).Return(createSQL)
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().Database(showCreateDatabaseReqCtx{}, "db1", txnOp).Return(database, nil)
	tcc := newShowCreateDatabaseTxnCompilerContext("", txnOp, storage)

	ts := timestamp.Timestamp{PhysicalTime: 20}
	got, err := tcc.GetDatabaseCreateSql("db1", &plan2.Snapshot{
		TS:     &ts,
		Tenant: &plan2.SnapshotTenant{TenantName: "acc7", TenantID: 7},
	})
	require.NoError(t, err)
	require.Equal(t, createSQL, got)
}

func TestTxnCompilerContextGetDatabaseCreateSqlReadsHistoricalSnapshot(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */"
	for _, tc := range []struct {
		name   string
		tenant *plan2.SnapshotTenant
		ctx    showCreateDatabaseReqCtx
	}{
		{
			name:   "tenant snapshot routes ctx to tenant",
			tenant: &plan2.SnapshotTenant{TenantName: "acc7", TenantID: 7},
			ctx:    showCreateDatabaseReqCtx{hasTenant: true, tenant: 7},
		},
		{
			name: "snapshot without tenant keeps request ctx",
			ctx:  showCreateDatabaseReqCtx{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			snapshotTS := timestamp.Timestamp{PhysicalTime: 10}
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}})
			snapshotOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(snapshotTS).Return(snapshotOp)
			database := mock_frontend.NewMockDatabase(ctrl)
			database.EXPECT().GetCreateSql(tc.ctx).Return(createSQL)
			storage := mock_frontend.NewMockEngine(ctrl)
			storage.EXPECT().Database(tc.ctx, "db1", snapshotOp).Return(database, nil)
			tcc := newShowCreateDatabaseTxnCompilerContext("", txnOp, storage)

			got, err := tcc.GetDatabaseCreateSql("db1", &plan2.Snapshot{TS: &snapshotTS, Tenant: tc.tenant})
			require.NoError(t, err)
			require.Equal(t, createSQL, got)
		})
	}
}

func TestTxnCompilerContextGetDatabaseCreateSqlPropagatesStorageError(t *testing.T) {
	ctrl := gomock.NewController(t)
	dbErr := moerr.NewBadDBNoCtx("missing_db")
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	storage := mock_frontend.NewMockEngine(ctrl)
	storage.EXPECT().Database(showCreateDatabaseReqCtx{}, "missing_db", txnOp).Return(nil, dbErr)
	tcc := newShowCreateDatabaseTxnCompilerContext("", txnOp, storage)

	got, err := tcc.GetDatabaseCreateSql("missing_db", nil)
	require.ErrorIs(t, err, dbErr)
	require.Empty(t, got)
}
