// Copyright 2023 Matrix Origin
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

package compile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"

	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

func TestInternalCompilerResolvesProcessVariables(t *testing.T) {
	proc := testutil.NewProcess(t)
	wantErr := errors.New("variable unavailable")
	proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
		require.True(t, system && global)
		if name == "collation_server" {
			return "utf8mb4_general_ci", nil
		}
		return nil, wantErr
	})
	ctx := &compilerContext{proc: proc}
	value, err := ctx.ResolveVariable("collation_server", true, true)
	require.NoError(t, err)
	require.Equal(t, "utf8mb4_general_ci", value)
	_, err = ctx.ResolveVariable("unknown", true, true)
	require.ErrorIs(t, err, wantErr)
}

func TestInternalExecutorCommittedLogWaitHonorsCallerCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	commitTS := timestamp.Timestamp{PhysicalTime: 42}
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{CommitTS: commitTS})

	waitStarted := make(chan struct{})
	txnClient.EXPECT().SyncLatestCommitTS(gomock.Any(), commitTS).DoAndReturn(
		func(ctx context.Context, _ timestamp.Timestamp) error {
			close(waitStarted)
			<-ctx.Done()
			return ctx.Err()
		},
	)

	ctx, cancel := context.WithCancelCause(t.Context())
	t.Cleanup(func() { cancel(nil) })
	cause := errors.New("visibility request canceled")
	errC := make(chan error, 1)
	go func() {
		errC <- (&sqlExecutor{txnClient: txnClient}).maybeWaitCommittedLogApplied(
			ctx,
			executor.Options{}.
				SetupNewTxn(txnOperator).
				WithWaitCommittedLogApplied(),
		)
	}()

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("committed-log wait did not start")
	}
	cancel(cause)
	select {
	case err := <-errC:
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, cause)
		var visibilityErr *executor.CommitVisibilityError
		require.ErrorAs(t, err, &visibilityErr)
		require.Equal(t, commitTS, visibilityErr.CommitTS)
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not release committed-log wait")
	}
}

func TestInternalExecutorCommittedLogWaitContract(t *testing.T) {
	waitErr := errors.New("logtail wait failed")
	commitTS := timestamp.Timestamp{PhysicalTime: 42}

	for _, tc := range []struct {
		name      string
		wait      bool
		commitTS  timestamp.Timestamp
		wantErr   error
		wantCalls int
		external  bool
	}{
		{name: "disabled", commitTS: commitTS},
		{name: "caller-owned transaction", wait: true, commitTS: commitTS, external: true},
		{name: "empty commit timestamp", wait: true},
		{name: "success", wait: true, commitTS: commitTS, wantCalls: 1},
		{name: "wait error", wait: true, commitTS: commitTS, wantErr: waitErr, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			if tc.wait && !tc.external {
				txnOperator.EXPECT().Txn().Return(txn.TxnMeta{CommitTS: tc.commitTS})
			}
			if tc.wantCalls == 1 {
				txnClient.EXPECT().SyncLatestCommitTS(gomock.Any(), tc.commitTS).Return(tc.wantErr)
			}
			opts := executor.Options{}.SetupNewTxn(txnOperator)
			if tc.external {
				opts = executor.Options{}.WithTxn(txnOperator)
			}
			if tc.wait {
				opts = opts.WithWaitCommittedLogApplied()
			}

			err := (&sqlExecutor{txnClient: txnClient}).maybeWaitCommittedLogApplied(
				context.Background(), opts)
			require.ErrorIs(t, err, tc.wantErr)
		})
	}
}

func TestInternalExecutorSeparatesCommitAndVisibilityErrors(t *testing.T) {
	ts := timestamp.Timestamp{PhysicalTime: 42, LogicalTime: 6}
	commitErr := moerr.NewTxnUnknown(t.Context(), "test-txn")
	waitErr := errors.New("logtail observation failed")
	bodyErr := errors.New("statement failed")

	for _, tc := range []struct {
		name      string
		bodyErr   error
		commitErr error
	}{
		{name: "statement rolled back", bodyErr: bodyErr},
		{name: "commit outcome unknown", commitErr: commitErr},
		{name: "committed but visibility failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			engine := mock_frontend.NewMockEngine(ctrl)
			txnClient.EXPECT().New(gomock.Any(), timestamp.Timestamp{}, gomock.Any(), gomock.Any()).Return(txnOperator, nil)
			engine.EXPECT().New(gomock.Any(), txnOperator).Return(nil)
			if tc.bodyErr != nil {
				txnOperator.EXPECT().Txn().Return(txn.TxnMeta{})
				txnOperator.EXPECT().Rollback(gomock.Any()).Return(nil)
			} else {
				commit := txnOperator.EXPECT().Commit(gomock.Any()).Return(tc.commitErr)
				if tc.commitErr == nil {
					readCommit := txnOperator.EXPECT().Txn().After(commit).Return(txn.TxnMeta{CommitTS: ts, Status: txn.TxnStatus_Committed})
					txnClient.EXPECT().SyncLatestCommitTS(gomock.Any(), ts).After(readCommit).Return(waitErr)
				}
			}

			exec := &sqlExecutor{txnClient: txnClient, eng: engine}
			bodyCalls := 0
			err := exec.ExecTxn(t.Context(), func(executor.TxnExecutor) error {
				bodyCalls++
				return tc.bodyErr
			}, executor.Options{}.WithWaitCommittedLogApplied())
			require.Equal(t, 1, bodyCalls)

			var visibilityErr *executor.CommitVisibilityError
			switch {
			case tc.bodyErr != nil:
				require.ErrorIs(t, err, tc.bodyErr)
				require.False(t, errors.As(err, &visibilityErr))
			case tc.commitErr != nil:
				require.Same(t, tc.commitErr, err)
				require.False(t, errors.As(err, &visibilityErr))
			default:
				require.ErrorAs(t, err, &visibilityErr)
				require.Equal(t, ts, visibilityErr.CommitTS)
				require.ErrorIs(t, err, waitErr)
				require.ErrorContains(t, err, "already committed")
			}
		})
	}
}

func TestNewInternalStatementContextPreservesRootAndClaimsStatsOnce(t *testing.T) {
	root := resource.NewRoot(resource.ConnExternal)
	parentStats := statistic.NewStatsInfo()
	parent := resource.ContextWithRoot(
		statistic.ContextWithStatsInfo(context.Background(), parentStats),
		root)

	child := newInternalStatementContext(parent)
	childStats := statistic.StatsInfoFromContext(child)
	childAgain := newInternalStatementContext(parent)
	childAgainStats := statistic.StatsInfoFromContext(childAgain)

	require.Same(t, root, resource.RootFromContext(child))
	require.NotNil(t, childStats)
	require.NotSame(t, parentStats, childStats)
	require.NotSame(t, childStats, childAgainStats)

	for _, stats := range []*statistic.StatsInfo{parentStats, childStats, childAgainStats} {
		_, ok := stats.ClaimRootPhaseResource()
		require.True(t, ok)
		_, ok = stats.ClaimRootPhaseResource()
		require.False(t, ok)
	}
}

func Test_panic(t *testing.T) {
	r := func() {
		err := recover()
		require.Equal(t, "not supported in internal sql executor", err)
	}

	c := &compilerContext{}

	func() {
		defer r()
		_ = c.CheckSubscriptionValid("", "", "")
	}()

	func() {
		defer r()
		_, _ = c.IsPublishing("")
	}()

	func() {
		defer r()
		c.SetQueryingSubscription(nil)
	}()

	func() {
		defer r()
		_, _ = c.ResolveUdf("", nil)
	}()

	func() {
		defer r()
		_, _ = c.ResolveAccountIds(nil)
	}()

	func() {
		defer r()
		_, _, _ = c.GetQueryResultMeta("")
	}()
}

func TestCompilerContext_Database(t *testing.T) {
	ctrl := gomock.NewController(t)
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().GetDatabaseId(gomock.Any()).Return("1")
	engine := mock_frontend.NewMockEngine(ctrl)
	engine.EXPECT().Database(gomock.Any(), "", nil).Return(database, nil).Times(2)

	c := &compilerContext{
		proc:   testutil.NewProcessWithMPool(t, "", mpool.MustNewZero()),
		engine: engine,
	}

	exists := c.DatabaseExists("", &plan.Snapshot{})
	require.Equal(t, exists, true)

	_, err := c.GetDatabaseId("", &plan.Snapshot{})
	require.Nil(t, err)

	sql := c.GetRootSql()
	require.Equal(t, sql, "")
}

func TestCompilerContextBuildTableDefByMoColumns(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	tableDef := &plan.TableDef{
		Name: "src",
		Cols: []*plan.ColDef{
			{Name: "a"},
			{Name: "b"},
		},
	}
	relation := mock_frontend.NewMockRelation(ctrl)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(tableDef)
	relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42))
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().IsSubscription(gomock.Any()).Return(false)
	database.EXPECT().Relation(gomock.Any(), "src", nil).Return(relation, nil)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil)

	c := &compilerContext{
		defaultDB: "db",
		engine:    eng,
		proc:      proc,
	}
	actual, err := c.BuildTableDefByMoColumns("db", "src")
	require.NoError(t, err)
	require.Equal(t, tableDef.Cols, actual.Cols)
	require.NotSame(t, tableDef, actual)
}

// Issue #34559: the internal SQL executor resolves catalog definitions too, so
// it must repair persisted operator coercions before planning DML.
func TestInternalResolverNormalizesPersistedDecimalCoercions(t *testing.T) {
	data, err := os.ReadFile("../plan/testdata/legacy_decimal_catalog_bf93e48cd3.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	catalogDef := new(plan.TableDef)
	require.NoError(t, catalogDef.Unmarshal(fixtures["signed_compare"]))
	wire, err := catalogDef.Marshal()
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	relation := mock_frontend.NewMockRelation(ctrl)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef).Times(2)
	relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).Times(2)
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().IsSubscription(gomock.Any()).Return(false).Times(2)
	database.EXPECT().Relation(gomock.Any(), "legacy_cmp", nil).Return(relation, nil).Times(2)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil).Times(2)
	c := &compilerContext{defaultDB: "db", engine: eng, proc: proc}
	for range 2 {
		_, resolved, err := c.Resolve("db", "legacy_cmp", nil)
		require.NoError(t, err)
		require.NotSame(t, catalogDef.Checks[0], resolved.Checks[0])
		integer := resolved.Checks[0].Check.GetF().Args[0]
		require.Equal(t, int32(types.T_decimal128), integer.Typ.Id)
		require.GreaterOrEqual(t, integer.Typ.Width-integer.Typ.Scale, int32(19))
		require.Equal(t, int32(types.T_int64), integer.GetF().Args[0].Typ.Id)
	}
	after, err := catalogDef.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after)
}

func TestCompilerContextBuildTableDefByMoColumnsPropagatesRelationError(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	relationErr := moerr.NewInternalErrorNoCtx("relation failed")

	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().IsSubscription(gomock.Any()).Return(false)
	database.EXPECT().Relation(gomock.Any(), "src", nil).Return(nil, relationErr)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil)

	c := &compilerContext{
		defaultDB: "db",
		engine:    eng,
		proc:      proc,
	}
	actual, err := c.BuildTableDefByMoColumns("db", "src")
	require.Nil(t, actual)
	require.ErrorIs(t, err, relationErr)
}

func TestCompilerContextBuildTableDefByMoColumnsNoSuchTable(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())

	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().IsSubscription(gomock.Any()).Return(false)
	database.EXPECT().Relation(gomock.Any(), "src", nil).Return(nil, nil)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil)

	c := &compilerContext{
		defaultDB: "db",
		engine:    eng,
		proc:      proc,
	}
	actual, err := c.BuildTableDefByMoColumns("db", "src")
	require.Nil(t, actual)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoSuchTable))
}

func TestCompilerContextRejectsPhysicalSubscriptionAccess(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().IsSubscription(gomock.Any()).Return(true)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "sub", gomock.Any()).Return(database, nil)

	c := &compilerContext{
		defaultDB: "sub",
		engine:    eng,
		proc:      proc,
	}
	actual, err := c.BuildTableDefByMoColumns("sub", "src")
	require.Nil(t, actual)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported), "%v", err)
}

// showCreateDatabaseTenantCtx matches a context derived for a historical
// snapshot read: it must carry defines.TenantIDKey{} == tenant.
type showCreateDatabaseTenantCtx struct {
	tenant uint32
}

func (m showCreateDatabaseTenantCtx) Matches(x any) bool {
	ctx, ok := x.(context.Context)
	if !ok {
		return false
	}
	id, ok := ctx.Value(defines.TenantIDKey{}).(uint32)
	return ok && id == m.tenant
}

func (m showCreateDatabaseTenantCtx) String() string {
	return fmt.Sprintf("context with defines.TenantIDKey == %d", m.tenant)
}

// showCreateDatabaseSameCtx matches only the exact context instance (no
// derived context).
type showCreateDatabaseSameCtx struct{ ctx context.Context }

func (m showCreateDatabaseSameCtx) Matches(x any) bool {
	ctx, ok := x.(context.Context)
	return ok && ctx == m.ctx
}

func (m showCreateDatabaseSameCtx) String() string { return "the unchanged process top context" }

func newShowCreateDatabaseCompilerContext(
	t *testing.T,
	eng *mock_frontend.MockEngine,
	txnOp *mock_frontend.MockTxnOperator,
) *compilerContext {
	proc := testutil.NewProcessWithMPool(t, "", mpool.MustNewZero())
	proc.Base.TxnOperator = txnOp
	return &compilerContext{proc: proc, engine: eng}
}

func TestCompilerContextGetDatabaseCreateSqlUsesCurrentTxnWithoutSnapshot(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1` /*!40100 DEFAULT CHARACTER SET latin1 COLLATE latin1_swedish_ci */"
	for _, tc := range []struct {
		name     string
		snapshot *plan.Snapshot
	}{
		{name: "nil snapshot", snapshot: nil},
		{name: "snapshot without ts", snapshot: &plan.Snapshot{}},
		{name: "zero ts snapshot", snapshot: &plan.Snapshot{TS: &timestamp.Timestamp{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Times(0)
			database := mock_frontend.NewMockDatabase(ctrl)
			eng := mock_frontend.NewMockEngine(ctrl)
			c := newShowCreateDatabaseCompilerContext(t, eng, txnOp)
			topCtx := showCreateDatabaseSameCtx{ctx: c.GetContext()}
			database.EXPECT().GetCreateSql(topCtx).Return(createSQL)
			eng.EXPECT().Database(topCtx, "db1", txnOp).Return(database, nil)

			got, err := c.GetDatabaseCreateSql("db1", tc.snapshot)
			require.NoError(t, err)
			require.Equal(t, createSQL, got)
		})
	}
}

func TestCompilerContextGetDatabaseCreateSqlReadsHistoricalSnapshotAsTenant(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1` /*!40100 DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin */"
	ctrl := gomock.NewController(t)
	snapshotTS := timestamp.Timestamp{PhysicalTime: 10}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}})
	snapshotOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().CloneSnapshotOp(snapshotTS).Return(snapshotOp)
	tenantCtx := showCreateDatabaseTenantCtx{tenant: 7}
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().GetCreateSql(tenantCtx).Return(createSQL)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(tenantCtx, "db1", snapshotOp).Return(database, nil)

	c := newShowCreateDatabaseCompilerContext(t, eng, txnOp)
	got, err := c.GetDatabaseCreateSql("db1", &plan.Snapshot{
		TS:     &snapshotTS,
		Tenant: &plan.SnapshotTenant{TenantName: "acc7", TenantID: 7},
	})
	require.NoError(t, err)
	require.Equal(t, createSQL, got)
}

func TestCompilerContextGetDatabaseCreateSqlHistoricalSnapshotWithoutTenantKeepsCtx(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1`"
	ctrl := gomock.NewController(t)
	snapshotTS := timestamp.Timestamp{PhysicalTime: 10}
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}})
	snapshotOp := mock_frontend.NewMockTxnOperator(ctrl)
	txnOp.EXPECT().CloneSnapshotOp(snapshotTS).Return(snapshotOp)
	database := mock_frontend.NewMockDatabase(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	c := newShowCreateDatabaseCompilerContext(t, eng, txnOp)
	topCtx := showCreateDatabaseSameCtx{ctx: c.GetContext()}
	database.EXPECT().GetCreateSql(topCtx).Return(createSQL)
	eng.EXPECT().Database(topCtx, "db1", snapshotOp).Return(database, nil)

	got, err := c.GetDatabaseCreateSql("db1", &plan.Snapshot{TS: &snapshotTS})
	require.NoError(t, err)
	require.Equal(t, createSQL, got)
}

func TestCompilerContextGetDatabaseCreateSqlSnapshotNotOlderThanTxnUsesCurrentTxn(t *testing.T) {
	const createSQL = "CREATE DATABASE `db1`"
	for _, tc := range []struct {
		name       string
		snapshotTS timestamp.Timestamp
	}{
		{name: "equal to txn snapshot", snapshotTS: timestamp.Timestamp{PhysicalTime: 20}},
		{name: "newer than txn snapshot", snapshotTS: timestamp.Timestamp{PhysicalTime: 30}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{SnapshotTS: timestamp.Timestamp{PhysicalTime: 20}})
			txnOp.EXPECT().CloneSnapshotOp(gomock.Any()).Times(0)
			database := mock_frontend.NewMockDatabase(ctrl)
			eng := mock_frontend.NewMockEngine(ctrl)
			c := newShowCreateDatabaseCompilerContext(t, eng, txnOp)
			topCtx := showCreateDatabaseSameCtx{ctx: c.GetContext()}
			database.EXPECT().GetCreateSql(topCtx).Return(createSQL)
			eng.EXPECT().Database(topCtx, "db1", txnOp).Return(database, nil)

			ts := tc.snapshotTS
			got, err := c.GetDatabaseCreateSql("db1", &plan.Snapshot{
				TS:     &ts,
				Tenant: &plan.SnapshotTenant{TenantName: "acc7", TenantID: 7},
			})
			require.NoError(t, err)
			require.Equal(t, createSQL, got)
		})
	}
}

func TestCompilerContextGetDatabaseCreateSqlPropagatesDatabaseError(t *testing.T) {
	ctrl := gomock.NewController(t)
	dbErr := moerr.NewBadDBNoCtx("missing_db")
	txnOp := mock_frontend.NewMockTxnOperator(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "missing_db", txnOp).Return(nil, dbErr)

	c := newShowCreateDatabaseCompilerContext(t, eng, txnOp)
	got, err := c.GetDatabaseCreateSql("missing_db", nil)
	require.ErrorIs(t, err, dbErr)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrBadDB))
	require.Empty(t, got)
}

func TestInternalExecutorRollbackPreservesTypedError(t *testing.T) {
	for _, rollbackFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("rollbackFails=%t", rollbackFails), func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			op := mock_frontend.NewMockTxnOperator(ctrl)
			engine := mock_frontend.NewMockEngine(ctrl)
			txnClient.EXPECT().New(gomock.Any(), timestamp.Timestamp{}, gomock.Any(), gomock.Any()).Return(op, nil)
			engine.EXPECT().New(gomock.Any(), op).Return(nil)
			op.EXPECT().Txn().Return(txn.TxnMeta{})
			var rollbackErr error
			if rollbackFails {
				rollbackErr = errors.New("rollback failed")
			}
			op.EXPECT().Rollback(gomock.Any()).Return(rollbackErr)

			exec := &sqlExecutor{txnClient: txnClient, eng: engine}
			bodyErr := moerr.NewTxnNeedRetryWithDefChanged(t.Context())
			err := exec.ExecTxn(t.Context(), func(executor.TxnExecutor) error {
				return bodyErr
			}, executor.Options{})
			if rollbackFails {
				require.ErrorIs(t, err, rollbackErr)
				require.ErrorIs(t, err, bodyErr)
				require.False(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
			} else {
				require.Same(t, bodyErr, err)
				require.True(t, moerr.IsMoErrCode(err, moerr.ErrTxnNeedRetryWithDefChanged))
			}
		})
	}
}

func TestInternalStatementContextSuppressesInheritedJSONMergeWarning(t *testing.T) {
	parent := plan.WithJSONMergeWarningContext(
		context.Background(), nil, plan.JSONMergeWarningUser)
	internal := markInternalJSONMergeWarningContext(
		newInternalStatementContext(parent))

	origin, ok := plan.JSONMergeWarningOriginFromContext(internal)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)

	// Parent context must keep its user origin unchanged.
	parentOrigin, parentOK := plan.JSONMergeWarningOriginFromContext(parent)
	require.True(t, parentOK)
	require.Equal(t, plan.JSONMergeWarningUser, parentOrigin)
}
