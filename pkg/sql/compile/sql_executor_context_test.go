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
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	pbplan "github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbstats "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vm/process"

	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
)

func TestInternalExecutorCommittedLogWaitHonorsCallerCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	txnClient := mock_frontend.NewMockTxnClient(ctrl)
	txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
	commitTS := timestamp.Timestamp{PhysicalTime: 42}
	txnOperator.EXPECT().Txn().Return(txn.TxnMeta{CommitTS: commitTS})

	waitStarted := make(chan struct{})
	txnClient.EXPECT().WaitLogTailAppliedAt(gomock.Any(), commitTS).DoAndReturn(
		func(ctx context.Context, _ timestamp.Timestamp) (timestamp.Timestamp, error) {
			close(waitStarted)
			<-ctx.Done()
			return timestamp.Timestamp{}, ctx.Err()
		},
	)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	errC := make(chan error, 1)
	go func() {
		errC <- (&sqlExecutor{txnClient: txnClient}).maybeWaitCommittedLogApplied(
			ctx,
			executor.Options{}.
				WithTxn(txnOperator).
				WithWaitCommittedLogApplied(),
		)
	}()

	select {
	case <-waitStarted:
	case <-time.After(time.Second):
		t.Fatal("committed-log wait did not start")
	}
	cancel()
	select {
	case err := <-errC:
		require.ErrorIs(t, err, context.Canceled)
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
	}{
		{name: "disabled", commitTS: commitTS},
		{name: "empty commit timestamp", wait: true},
		{name: "success", wait: true, commitTS: commitTS, wantCalls: 1},
		{name: "wait error", wait: true, commitTS: commitTS, wantErr: waitErr, wantCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnOperator := mock_frontend.NewMockTxnOperator(ctrl)
			if tc.wait {
				txnOperator.EXPECT().Txn().Return(txn.TxnMeta{CommitTS: tc.commitTS})
			}
			if tc.wantCalls == 1 {
				txnClient.EXPECT().WaitLogTailAppliedAt(gomock.Any(), tc.commitTS).
					Return(timestamp.Timestamp{}, tc.wantErr)
			}
			opts := executor.Options{}.WithTxn(txnOperator)
			if tc.wait {
				opts = opts.WithWaitCommittedLogApplied()
			}

			err := (&sqlExecutor{txnClient: txnClient}).maybeWaitCommittedLogApplied(
				context.Background(), opts)
			require.ErrorIs(t, err, tc.wantErr)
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

func TestInternalStatementContextSuppressesInheritedJSONMergeWarning(t *testing.T) {
	parent := plan.WithJSONMergeWarningContext(
		context.Background(), nil, plan.JSONMergeWarningUser)
	internal := markInternalJSONMergeWarningContext(
		newInternalStatementContext(parent))

	origin, ok := plan.JSONMergeWarningOriginFromContext(internal)
	require.True(t, ok)
	require.Equal(t, plan.JSONMergeWarningInternalReprepare, origin)
}

func TestCompilerContextUnsupportedOperations(t *testing.T) {
	r := func() {
		err := recover()
		require.Equal(t, "not supported in internal sql executor", err)
	}

	c := &compilerContext{}

	meta, err := c.GetSubscriptionMeta("", nil)
	require.NoError(t, err)
	require.Nil(t, meta)
	require.Error(t, c.CheckSubscriptionValid("", "", ""))
	_, err = c.IsPublishing("")
	require.Error(t, err)
	c.SetQueryingSubscription(nil)

	func() {
		defer r()
		_, _ = c.ResolveUdf("", nil)
	}()

	func() {
		defer r()
		_, _ = c.ResolveAccountIds(nil)
	}()

	// GetQueryResultMeta is a delegated operation since CTAS-from-result_scan
	// support: without a delegate - including the nil-context case above - it
	// must return a clean typed internal error and no metadata, never panic.
	cols, path, qerr := c.GetQueryResultMeta("")
	require.Error(t, qerr)
	require.True(t, moerr.IsMoErrCode(qerr, moerr.ErrInternal),
		"want typed internal error, got %v", qerr)
	require.Nil(t, cols)
	require.Empty(t, path)
}

type recordingSessionCompilerContext struct {
	*plan.MockCompilerContext
	snapshot              *plan.Snapshot
	subscription          *plan.SubscriptionMeta
	queryingSubscription  *plan.SubscriptionMeta
	checkedSubscription   []string
	resolvedDatabase      string
	resolvedTable         string
	resolvedTableDef      *plan.TableDef
	resolvedIndexRef      *plan.ObjectRef
	resolvedIndexSnapshot *plan.Snapshot
	proc                  *process.Process
}

func (c *recordingSessionCompilerContext) GetProcess() *process.Process { return c.proc }

func (c *recordingSessionCompilerContext) ResolveSnapshotWithSnapshotName(name string) (*plan.Snapshot, error) {
	if name != "daily" {
		return nil, moerr.NewInternalErrorNoCtx("unexpected snapshot")
	}
	return c.snapshot, nil
}

func (c *recordingSessionCompilerContext) GetSubscriptionMeta(
	dbName string,
	snapshot *plan.Snapshot,
) (*plan.SubscriptionMeta, error) {
	if dbName != "sub" || snapshot != c.snapshot {
		return nil, moerr.NewInternalErrorNoCtx("unexpected subscription binding")
	}
	return c.subscription, nil
}

func (c *recordingSessionCompilerContext) CheckSubscriptionValid(subName, accountName, pubName string) error {
	c.checkedSubscription = []string{subName, accountName, pubName}
	return nil
}

func (c *recordingSessionCompilerContext) SetQueryingSubscription(meta *plan.SubscriptionMeta) {
	c.queryingSubscription = meta
}

func (c *recordingSessionCompilerContext) GetQueryingSubscription() *plan.SubscriptionMeta {
	return c.queryingSubscription
}

func (c *recordingSessionCompilerContext) Resolve(
	databaseName string,
	tableName string,
	_ *plan.Snapshot, borrowOutput *plan.TableResolution,
) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	c.resolvedDatabase = databaseName
	c.resolvedTable = tableName
	return &plan.ObjectRef{}, c.resolvedTableDef, nil
}

func (c *recordingSessionCompilerContext) ResolveIndexTableByRef(ref *plan.ObjectRef, tableName string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	c.resolvedIndexRef, c.resolvedIndexSnapshot = ref, snapshot
	c.resolvedTable = tableName
	return &plan.ObjectRef{NotLockMeta: ref.NotLockMeta}, c.resolvedTableDef, nil
}

func TestCompilerContextDelegatesSnapshotAndSubscriptionBinding(t *testing.T) {
	snapshot := &plan.Snapshot{}
	subscription := &plan.SubscriptionMeta{Name: "pub", SubName: "sub"}
	delegate := &recordingSessionCompilerContext{
		MockCompilerContext: plan.NewMockCompilerContext(false, nil),
		snapshot:            snapshot, subscription: subscription,
		resolvedTableDef: &plan.TableDef{Name: "physical_source"},
	}
	proc := testutil.NewProcess(t)
	c := &compilerContext{
		ctx:  attachInternalExecutorCompilerContext(context.Background(), delegate),
		proc: proc,
	}

	actualSnapshot, err := c.ResolveSnapshotWithSnapshotName("daily")
	require.NoError(t, err)
	require.Same(t, snapshot, actualSnapshot)
	actualSubscription, err := c.GetSubscriptionMeta("sub", snapshot)
	require.NoError(t, err)
	require.Same(t, subscription, actualSubscription)
	require.NoError(t, c.CheckSubscriptionValid("sub", "publisher", "pub"))
	require.Equal(t, []string{"sub", "publisher", "pub"}, delegate.checkedSubscription)
	c.SetQueryingSubscription(subscription)
	require.Same(t, subscription, c.GetQueryingSubscription())
	_, resolved, err := c.Resolve("subscription_db", "source", snapshot, nil)
	require.NoError(t, err)
	require.Same(t, delegate.resolvedTableDef, resolved)
	require.Equal(t, "subscription_db", delegate.resolvedDatabase)
	require.Equal(t, "source", delegate.resolvedTable)
	for _, skipMeta := range []bool{false, true} {
		baseRef := &plan.ObjectRef{SchemaName: "db", NotLockMeta: skipMeta}
		indexRef, _, err := c.ResolveIndexTableByRef(baseRef, "hidden_index", snapshot, nil)
		require.NoError(t, err)
		require.Equal(t, skipMeta, indexRef.NotLockMeta)
		require.Equal(t, "hidden_index", delegate.resolvedTable)
		require.Same(t, baseRef, delegate.resolvedIndexRef)
		require.Same(t, snapshot, delegate.resolvedIndexSnapshot)
	}
}

type isolatedViewTestDelegate struct {
	*recordingSessionCompilerContext
	child *recordingSessionCompilerContext
	err   error
}

func (d *isolatedViewTestDelegate) NewViewDescriptionCompilerContext(
	_ context.Context,
) (plan.CompilerContext, func(), error) {
	if d.err != nil {
		return nil, nil, d.err
	}
	return d.child, func() {}, nil
}

func TestInternalExecutorViewChildDoesNotMutateParent(t *testing.T) {
	proc := testutil.NewProcess(t)
	original := proc.GetTopContext()
	parentSubscription := &plan.SubscriptionMeta{Name: "parent"}
	delegate := &isolatedViewTestDelegate{
		recordingSessionCompilerContext: &recordingSessionCompilerContext{
			MockCompilerContext:  plan.NewMockCompilerContext(false, nil),
			queryingSubscription: parentSubscription,
		},
		child: &recordingSessionCompilerContext{MockCompilerContext: plan.NewMockCompilerContext(false, nil)},
	}
	parent := &compilerContext{proc: proc, ctx: attachInternalExecutorCompilerContext(original, delegate)}
	childContext := context.WithValue(original, struct{}{}, "child")
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(childContext)
	require.NoError(t, err)
	defer cleanup()
	child := binding.(*compilerContext)
	require.NotSame(t, proc, child.GetProcess())
	require.NotSame(t, proc.Base, child.GetProcess().Base)
	require.Same(t, child, child.GetProcess().GetSessionInfo().CompilerContext)
	child.SetContext(context.WithValue(child.GetContext(), struct{}{}, "nested"))
	childSubscription := &plan.SubscriptionMeta{Name: "publisher"}
	child.SetQueryingSubscription(childSubscription)
	require.Same(t, childSubscription, child.GetQueryingSubscription())
	require.Same(t, childSubscription, delegate.child.GetQueryingSubscription())
	require.Same(t, parentSubscription, delegate.GetQueryingSubscription())
	require.Same(t, original, proc.GetTopContext())
	require.Same(t, child.GetContext(), child.GetProcess().GetTopContext())
	child.SetQueryingSubscription(nil)
	require.Same(t, parentSubscription, delegate.GetQueryingSubscription())
}

func TestInternalExecutorViewChildUsesDelegateProcess(t *testing.T) {
	proc := testutil.NewProcess(t)
	original := proc.GetTopContext()
	separate := proc.NewViewBindingProcess(original)
	defer separate.Free()
	delegate := &isolatedViewTestDelegate{
		recordingSessionCompilerContext: &recordingSessionCompilerContext{MockCompilerContext: plan.NewMockCompilerContext(false, nil)},
		child: &recordingSessionCompilerContext{
			MockCompilerContext: plan.NewMockCompilerContext(false, nil), proc: separate,
		},
	}
	parent := &compilerContext{proc: proc, ctx: attachInternalExecutorCompilerContext(original, delegate)}
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(original)
	require.NoError(t, err)
	defer cleanup()
	child := binding.(*compilerContext)
	require.Same(t, separate, child.GetProcess())
	child.SetContext(context.WithValue(original, struct{}{}, "nested"))
	require.Same(t, original, proc.GetTopContext())
	require.Same(t, child.GetContext(), separate.GetTopContext())
}

func TestInternalExecutorViewChildPropagatesDelegateFailure(t *testing.T) {
	proc := testutil.NewProcess(t)
	original := proc.GetTopContext()
	delegate := &isolatedViewTestDelegate{
		recordingSessionCompilerContext: &recordingSessionCompilerContext{MockCompilerContext: plan.NewMockCompilerContext(false, nil)},
		err:                             errors.New("cannot create child"),
	}
	parent := &compilerContext{proc: proc, ctx: attachInternalExecutorCompilerContext(original, delegate)}
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(original)
	require.ErrorContains(t, err, "cannot create child")
	require.Nil(t, binding)
	require.Nil(t, cleanup)
	require.Same(t, original, proc.GetTopContext())
}

func TestInternalExecutorViewChildRejectsUnisolatedDelegate(t *testing.T) {
	proc := testutil.NewProcess(t)
	original := proc.GetTopContext()
	delegate := &recordingSessionCompilerContext{MockCompilerContext: plan.NewMockCompilerContext(false, nil)}
	parent := &compilerContext{proc: proc, ctx: attachInternalExecutorCompilerContext(original, delegate)}
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(original)
	require.ErrorContains(t, err, "cannot isolate view binding")
	require.Nil(t, binding)
	require.Nil(t, cleanup)
	require.Same(t, original, proc.GetTopContext())
}

func TestInternalExecutorViewChildWithoutDelegateIsIsolated(t *testing.T) {
	proc := testutil.NewProcess(t)
	original := proc.GetTopContext()
	parent := &compilerContext{proc: proc, ctx: original}
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(original)
	require.NoError(t, err)
	defer cleanup()
	child := binding.(*compilerContext)
	require.NotSame(t, proc.Base, child.GetProcess().Base)
	child.SetContext(context.WithValue(original, struct{}{}, "child"))
	child.SetQueryingSubscription(&plan.SubscriptionMeta{Name: "publisher"})
	require.Equal(t, "publisher", child.GetQueryingSubscription().Name)
	require.Same(t, child.GetContext(), child.GetProcess().GetTopContext())
	require.Same(t, child.GetContext(), child.GetProcess().Ctx)
	require.Same(t, original, proc.GetTopContext())
	require.Nil(t, parent.GetQueryingSubscription())
}

func TestInternalExecutorViewUdfCatalogBody(t *testing.T) {
	const (
		database = "app"
		name     = "f"
		body     = `select power($1,0.5) from "app"."source"`
		sqlMode  = "ANSI_QUOTES"
	)
	for _, tc := range []struct {
		name, language, storedBody, decodedBody string
		legacy, radix, exactJSONDec             bool
	}{
		{name: "marked SQL", language: "sql", storedBody: function.EncodeSQLUdfBody(body), decodedBody: body},
		{name: "radix + POW SQL", language: "sql", storedBody: function.EncodeSQLRadixBody(function.EncodeSQLUdfBody(body), true), decodedBody: body, radix: true},
		{name: "radix only SQL", language: "sql", storedBody: function.EncodeSQLRadixBody(body, true), decodedBody: body, legacy: true, radix: true},
		{name: "exact json decimal SQL", language: "sql", storedBody: function.EncodeSQLJSONDecimalBody(function.EncodeSQLRadixBody(function.EncodeSQLUdfBody(body), true), true), decodedBody: body, radix: true, exactJSONDec: true},
		{name: "unmarked SQL", language: "sql", storedBody: body, decodedBody: body, legacy: true},
		{
			name: "opaque Python", language: "python",
			storedBody:  `{"handler":"f","import":false,"body":"def f(x): return x"}`,
			decodedBody: `{"handler":"f","import":false,"body":"def f(x): return x"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := testutil.NewProcess(t)
			ctx := defines.AttachAccountId(proc.GetTopContext(), 0)
			proc.ReplaceTopCtx(ctx)
			proc.Ctx = ctx
			exec := executor.NewMemExecutor(func(query string) (executor.Result, error) {
				require.Contains(t, query, "from mo_catalog.mo_user_defined_function where name = 'f' and db = 'app'")
				result := executor.NewMemResult([]types.Type{
					types.T_json.ToType(), types.T_text.ToType(), types.T_varchar.ToType(),
					types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(),
					types.T_int32.ToType(),
				}, proc.Mp())
				result.NewBatchWithRowCount(1)
				require.NoError(t, executor.AppendFixedRows(result, 7, []int32{1}))
				args, err := types.ParseStringToByteJson(`[{"name":"x","type":"double"}]`)
				require.NoError(t, err)
				rawArgs, err := args.Marshal()
				require.NoError(t, err)
				require.NoError(t, executor.AppendBytesRows(result, 0, [][]byte{rawArgs}))
				for i, value := range []string{tc.storedBody, tc.language, "double", database, "2026-11-27 10:00:00", sqlMode} {
					require.NoError(t, executor.AppendStringRows(result, i+1, []string{value}))
				}
				return result.GetResult(), nil
			})
			rt := moruntime.ServiceRuntime(proc.GetService())
			previous, hadPrevious := rt.GetGlobalVariables(moruntime.InternalSQLExecutor)
			rt.SetGlobalVariables(moruntime.InternalSQLExecutor, exec)
			t.Cleanup(func() {
				if hadPrevious {
					rt.SetGlobalVariables(moruntime.InternalSQLExecutor, previous)
				} else {
					rt.CompareAndDeleteGlobalVariables(moruntime.InternalSQLExecutor, exec)
				}
			})

			compiler := &compilerContext{proc: proc, ctx: ctx, viewChild: true}
			udf, err := compiler.ResolveViewUdf(name, []*plan.Expr{{Typ: plan.Type{Id: int32(types.T_float64)}}}, database)
			require.NoError(t, err)
			require.Equal(t, tc.decodedBody, udf.Body)
			require.Equal(t, tc.legacy, udf.LegacyPower)
			require.Equal(t, tc.radix, udf.RadixMagnitude)
			require.Equal(t, tc.exactJSONDec, udf.ExactJSONDecimal)
			require.Equal(t, tc.language, udf.Language)
			require.NotNil(t, udf.SQLMode)
			require.Equal(t, sqlMode, *udf.SQLMode)
		})
	}
}

func TestInternalExecutorSubscriptionViewWithoutFrontendDelegate(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	relation := mock_frontend.NewMockRelation(ctrl)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(&plan.TableDef{Name: "v"})
	relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42))
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().Relation(gomock.Any(), "v", nil).Return(relation, nil)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().GetNameById(gomock.Any(), nil, uint64(42)).Return("db", "v", nil)
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(database, nil)

	parent := &compilerContext{proc: proc, engine: eng, ctx: proc.GetTopContext()}
	binding, cleanup, err := parent.NewViewDescriptionCompilerContext(proc.GetTopContext())
	require.NoError(t, err)
	defer cleanup()
	child := binding.(*compilerContext)
	child.SetContext(defines.AttachAccountId(child.GetContext(), 23))
	obj, def, err := child.ResolveSubscriptionTableById(42, &plan.SubscriptionMeta{AccountId: 23})
	require.NoError(t, err)
	require.Equal(t, "v", obj.ObjName)
	require.Equal(t, "v", def.Name)
	require.Nil(t, parent.GetQueryingSubscription())
}

func TestCompilerContext_Database(t *testing.T) {
	ctrl := gomock.NewController(t)
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().GetDatabaseId(gomock.Any()).Return("1")
	engine := mock_frontend.NewMockEngine(ctrl)
	engine.EXPECT().Database(gomock.Any(), "", nil).Return(database, nil).Times(2)

	c := &compilerContext{
		proc:   testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero()),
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
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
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

func TestInternalResolverNormalizesPersistedDecimalCoercions(t *testing.T) {
	data, err := os.ReadFile("../plan/testdata/legacy_decimal_catalog_63a964a82f.json")
	require.NoError(t, err)
	var fixtures map[string][]byte
	require.NoError(t, json.Unmarshal(data, &fixtures))
	catalogDef := new(plan.TableDef)
	require.NoError(t, catalogDef.Unmarshal(fixtures["signed_compare"]))
	wire, err := catalogDef.Marshal()
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	requestCtx := proc.GetTopContext()
	pipelineCtx, cancel := context.WithCancel(requestCtx)
	cancel()
	proc.Ctx = pipelineCtx
	relation := mock_frontend.NewMockRelation(ctrl)
	relation.EXPECT().GetTableDef(gomock.Any()).Return(catalogDef).Times(2)
	relation.EXPECT().GetTableID(gomock.Any()).Return(uint64(42)).Times(2)
	database := mock_frontend.NewMockDatabase(ctrl)
	database.EXPECT().Relation(gomock.Any(), "legacy_cmp", nil).Return(relation, nil).Times(2)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(database, nil).Times(2)
	c := &compilerContext{ctx: requestCtx, defaultDB: "db", engine: eng, proc: proc}
	for range 2 {
		_, resolved, err := c.Resolve("db", "legacy_cmp", nil, nil)
		require.NoError(t, err)
		require.NotSame(t, catalogDef.Checks[0], resolved.Checks[0])
		for _, arg := range resolved.Checks[0].Check.GetF().Args {
			require.Equal(t, int32(types.T_decimal128), arg.Typ.Id)
			require.Equal(t, int32(19), arg.Typ.Width)
		}
	}
	after, err := catalogDef.Marshal()
	require.NoError(t, err)
	require.Equal(t, wire, after)
}

func TestCompilerContextBuildTableDefByMoColumnsPropagatesRelationError(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	relationErr := moerr.NewInternalErrorNoCtx("relation failed")

	database := mock_frontend.NewMockDatabase(ctrl)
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
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())

	database := mock_frontend.NewMockDatabase(ctrl)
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

func TestCompilerContextResolveDatabaseErrors(t *testing.T) {
	for _, tc := range []struct {
		name        string
		databaseErr error
		wantMissing bool
	}{
		{
			name:        "ExpectedEOB is a missing database",
			databaseErr: moerr.GetOkExpectedEOB(),
			wantMissing: true,
		},
		{
			name:        "unexpected database error is preserved",
			databaseErr: moerr.NewInternalErrorNoCtx("database lookup failed"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			eng := mock_frontend.NewMockEngine(ctrl)
			eng.EXPECT().Database(gomock.Any(), "db", gomock.Any()).Return(nil, tc.databaseErr)

			c := &compilerContext{
				defaultDB: "db",
				engine:    eng,
				proc:      proc,
			}
			obj, tableDef, err := c.Resolve("db", "missing", nil, nil)
			if tc.wantMissing {
				require.NoError(t, err)
				require.Nil(t, obj)
				require.Nil(t, tableDef)
				return
			}
			require.ErrorIs(t, err, tc.databaseErr)
			require.Nil(t, obj)
			require.Nil(t, tableDef)
		})
	}
}

func TestInternalCompilerContextDropTableIfExistsExpectedEOBNoop(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "gone", gomock.Any()).
		Return(nil, moerr.GetOkExpectedEOB())
	c := &compilerContext{engine: eng, proc: proc}

	stmt, err := parsers.ParseOne(t.Context(), dialect.MYSQL,
		"drop table if exists gone.__mo_tmp_table", 1)
	require.NoError(t, err)
	defer stmt.Free()

	p, err := plan.BuildPlan(c, stmt, false, nil)
	require.NoError(t, err)
	drop := p.GetDdl().GetDropTable()
	require.Equal(t, "gone", drop.GetDatabase())
	require.Equal(t, "__mo_tmp_table", drop.GetTable())
	require.Nil(t, drop.GetTableDef())
}

// Internal SQL must inherit variables that shape the user's plan, whether it
// carries the frontend compiler context (CTAS) or its session resolver (ALTER).
func TestCompilerContextResolveVariableDelegatesToAttachedSession(t *testing.T) {
	type resolved struct {
		name               string
		isSystem, isGlobal bool
	}
	var seen []resolved
	delegate := plan.NewMockCompilerContext(false, nil)
	delegate.ResolveVariableFunc = func(name string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		seen = append(seen, resolved{name, isSystemVar, isGlobalVar})
		if name == "sql_mode" {
			return "ONLY_FULL_GROUP_BY,ENABLE_BOOL_SUMAVG", nil
		}
		return nil, moerr.NewInternalErrorNoCtx("unexpected variable")
	}
	delegate.ResolveVariableTypeFunc = func(name string, isSystemVar, isGlobalVar bool) (plan.Type, error) {
		seen = append(seen, resolved{name, isSystemVar, isGlobalVar})
		if name == "fraction" {
			return plan.Type{Id: int32(types.T_float64)}, nil
		}
		return plan.Type{}, moerr.NewInternalErrorNoCtx("unexpected variable type")
	}

	attached := &compilerContext{
		ctx:  attachInternalExecutorCompilerContext(context.Background(), delegate),
		proc: testutil.NewProcess(t),
	}
	value, err := attached.ResolveVariable("sql_mode", true, false)
	require.NoError(t, err)
	require.Equal(t, "ONLY_FULL_GROUP_BY,ENABLE_BOOL_SUMAVG", value)
	require.Equal(t, []resolved{{"sql_mode", true, false}}, seen)
	declared, err := attached.ResolveVariableType("fraction", false, false)
	require.NoError(t, err)
	require.Equal(t, int32(types.T_float64), declared.Id)
	require.Equal(t, []resolved{{"sql_mode", true, false}, {"fraction", false, false}}, seen)
	attached.proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		t.Fatal("frontend delegate should take precedence over process resolver")
		return nil, nil
	})

	// An error from the session must reach the caller rather than being
	// flattened into the nil default, which would silently compile the replay
	// under different rules than the statement the user ran.
	_, err = attached.ResolveVariable("other", true, false)
	require.Error(t, err)

	processOnly := &compilerContext{ctx: context.Background(), proc: testutil.NewProcess(t)}
	var processSeen []resolved
	processOnly.proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		processSeen = append(processSeen, resolved{name, system, global})
		if name == "div_precision_increment" {
			return int64(10), nil
		}
		return nil, moerr.NewInternalErrorNoCtx("resolver failed")
	})
	value, err = processOnly.ResolveVariable("div_precision_increment", true, false)
	require.NoError(t, err)
	require.Equal(t, int64(10), value)
	// Internal SQL callers can install a resolver for only a subset of
	// session variables. Unrelated planner lookups retain their nil default.
	value, err = processOnly.ResolveVariable("sql_mode", true, false)
	require.NoError(t, err)
	require.Nil(t, value)
	value, err = processOnly.ResolveVariable("other", false, true)
	require.NoError(t, err)
	require.Nil(t, value)
	require.Equal(t, []resolved{{"div_precision_increment", true, false}}, processSeen)

	// An actual error resolving the required precision setting must propagate.
	_, err = processOnly.ResolveVariable("div_precision_increment", false, true)
	require.NoError(t, err)
	processOnly.proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		return nil, moerr.NewInternalErrorNoCtx("precision resolver failed")
	})
	_, err = processOnly.ResolveVariable("div_precision_increment", true, false)
	require.ErrorContains(t, err, "precision resolver failed")

	detached := &compilerContext{ctx: context.Background(), proc: testutil.NewProcess(t)}
	value, err = detached.ResolveVariable("sql_mode", true, false)
	require.NoError(t, err)
	require.Nil(t, value)
	declared, err = detached.ResolveVariableType("fraction", false, false)
	require.NoError(t, err)
	require.Equal(t, plan.Type{}, declared)

	// A context attaching the same compilerContext must not recurse.
	selfAttached := &compilerContext{proc: testutil.NewProcess(t)}
	selfAttached.ctx = attachInternalExecutorCompilerContext(context.Background(), selfAttached)
	value, err = selfAttached.ResolveVariable("sql_mode", true, false)
	require.NoError(t, err)
	require.Nil(t, value)
	declared, err = selfAttached.ResolveVariableType("fraction", false, false)
	require.NoError(t, err)
	require.Equal(t, plan.Type{}, declared)
}

func TestCompilerContextDelegatesRegexpNullHistory(t *testing.T) {
	delegate := plan.NewMockCompilerContext(false, testutil.NewProcess(t))
	delegate.ResolveVariableRegexpStringResultFunc = func(name string) (bool, error) {
		if name == "history" {
			return true, nil
		}
		return false, moerr.NewInternalErrorNoCtx("history resolver failed")
	}
	attached := &compilerContext{ctx: attachInternalExecutorCompilerContext(context.Background(), delegate)}
	stringResult, err := attached.ResolveVariableRegexpStringResult("history")
	require.NoError(t, err)
	require.True(t, stringResult)
	_, err = attached.ResolveVariableRegexpStringResult("other")
	require.ErrorContains(t, err, "history resolver failed")
	detached := &compilerContext{ctx: context.Background()}
	stringResult, err = detached.ResolveVariableRegexpStringResult("history")
	require.NoError(t, err)
	require.False(t, stringResult)
	detached.ctx = attachInternalExecutorCompilerContext(context.Background(), detached)
	stringResult, err = detached.ResolveVariableRegexpStringResult("history")
	require.NoError(t, err)
	require.False(t, stringResult)
}

func TestInternalCompilerPlanConsumesScopedDOP(t *testing.T) {
	ctx := defines.AttachAccountId(t.Context(), 0)
	proc := testutil.NewProcess(t)
	compiler := &compilerContext{ctx: ctx, proc: proc}
	build := func(c plan.CompilerContext, sql string) *plan.Plan {
		stmt, err := parsers.ParseOne(ctx, dialect.MYSQL, sql, 1)
		require.NoError(t, err)
		defer stmt.Free()
		result, err := plan.BuildPlan(c, stmt, false, nil)
		require.NoError(t, err)
		return result
	}
	for _, tc := range []struct {
		value interface{}
		want  int64
	}{
		{int64(1), 1}, {int64(3), 3}, {int64(0), 0}, {int(1), 0}, {nil, 0},
	} {
		if tc.value == nil {
			proc.SetResolveVariableFunc(nil)
		} else {
			proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
				if system && !global && strings.EqualFold(name, "max_dop") {
					return tc.value, nil
				}
				return nil, nil
			})
		}
		require.Equal(t, tc.want, build(compiler, "select 1").GetQuery().MaxDop)
	}
	// Precision continues to shape real expression binding alongside DOP.
	var seen []string
	proc.SetResolveVariableFunc(func(name string, system, global bool) (interface{}, error) {
		seen = append(seen, name)
		if strings.EqualFold(name, "max_dop") {
			return int64(1), nil
		}
		if strings.EqualFold(name, "div_precision_increment") {
			return int64(10), nil
		}
		return nil, errors.New("unexpected variable")
	})
	query := build(compiler, "select cast(1.23 as decimal(10,2)) / cast(3.45 as decimal(10,2))").GetQuery()
	require.Equal(t, int64(1), query.MaxDop)
	require.Equal(t, int32(12), query.Nodes[query.Steps[0]].ProjectList[0].Typ.Scale)
	for _, name := range []string{"MAX_DOP", "DIV_PRECISION_INCREMENT"} {
		_, err := compiler.ResolveVariable(name, true, false)
		require.NoError(t, err)
	}
	seen = nil
	for _, tc := range []struct {
		name           string
		system, global bool
	}{
		{"max_dop", false, false}, {"max_dop", true, true},
		{"div_precision_increment", false, false}, {"div_precision_increment", true, true},
		{"sql_mode", true, false},
	} {
		v, err := compiler.ResolveVariable(tc.name, tc.system, tc.global)
		require.NoError(t, err)
		require.Nil(t, v)
	}
	require.Empty(t, seen)
	empty := &compilerContext{ctx: ctx}
	v, err := empty.ResolveVariable("max_dop", true, false)
	require.NoError(t, err)
	require.Nil(t, v)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) { return nil, errors.New("resolver failed") })
	_, err = compiler.ResolveVariable("max_dop", true, false)
	require.ErrorContains(t, err, "resolver failed")
	// An attached frontend delegate controls replay even when the process disagrees.
	delegate := plan.NewMockCompilerContext(false, nil)
	delegate.ResolveVariableFunc = func(name string, system, global bool) (interface{}, error) {
		if name == "max_dop" {
			return int64(2), nil
		}
		return nil, nil
	}
	compiler.ctx = attachInternalExecutorCompilerContext(ctx, delegate)
	proc.SetResolveVariableFunc(func(string, bool, bool) (interface{}, error) {
		t.Fatal("process resolver must not override frontend delegate")
		return nil, nil
	})
	require.Equal(t, int64(2), build(compiler, "select 1").GetQuery().MaxDop)
	delegate.ResolveVariableFunc = func(string, bool, bool) (interface{}, error) { return nil, nil }
	require.Equal(t, int64(0), build(compiler, "select 1").GetQuery().MaxDop)
	delegate.ResolveVariableFunc = func(string, bool, bool) (interface{}, error) { return nil, errors.New("delegate failed") }
	_, err = compiler.ResolveVariable("max_dop", true, false)
	require.ErrorContains(t, err, "delegate failed")
}

func TestInternalCompilerStatsCacheObservations(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	op := mock_frontend.NewMockTxnOperator(ctrl)
	proc.Base.TxnOperator = op
	readonly := true
	ws := mock_frontend.NewMockWorkspace(ctrl)
	ws.EXPECT().Readonly().DoAndReturn(func() bool { return readonly }).AnyTimes()
	op.EXPECT().GetWorkspace().Return(ws).AnyTimes()
	op.EXPECT().Txn().Return(txn.TxnMeta{}).AnyTimes()
	eng := mock_frontend.NewMockEngine(ctrl)
	db := mock_frontend.NewMockDatabase(ctrl)
	rel := mock_frontend.NewMockRelation(ctrl)
	eng.EXPECT().Database(gomock.Any(), "d", op).Return(db, nil).AnyTimes()
	db.EXPECT().Relation(gomock.Any(), "t", nil).Return(rel, nil).AnyTimes()
	current := &pbstats.StatsInfo{TableName: "t", TableCnt: 5, NdvMap: map[string]float64{"v": 5}}
	observed := current
	calls := 0
	rel.EXPECT().Stats(gomock.Any(), true).DoAndReturn(func(context.Context, bool) (*pbstats.StatsInfo, error) {
		calls++
		return observed, nil
	}).AnyTimes()
	ctx := &compilerContext{ctx: context.Background(), proc: proc, engine: eng, statsCache: plan.NewStatsCache()}
	obj := &plan.ObjectRef{Obj: 42, SchemaName: "d", ObjName: "t"}
	tableDef := &plan.TableDef{Version: 7}
	got, err := ctx.StatsWithTableDef(obj, tableDef, nil)
	require.NoError(t, err)
	require.Same(t, current, got)
	_, err = ctx.StatsWithTableDef(obj, tableDef, nil)
	require.NoError(t, err)
	require.Equal(t, 1, calls, "completed readonly observation is reused")
	snapshot := &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 1}}
	for _, count := range []float64{2, 0} {
		observed = &pbstats.StatsInfo{TableName: "t", TableCnt: count, NdvMap: map[string]float64{"v": count}}
		got, err = ctx.StatsWithTableDef(obj, tableDef, snapshot)
		require.NoError(t, err)
		require.Same(t, observed, got)
		wrapper := ctx.GetStatsCache().Get(42)
		require.Equal(t, observed.NdvMap, wrapper.GetStats().NdvMap)
		require.Empty(t, wrapper.GetStats().TableName)
		require.Equal(t, "t", observed.TableName)
		observed = current
		before := calls
		got, err = ctx.StatsWithTableDef(obj, tableDef, nil)
		require.NoError(t, err)
		require.Same(t, current, got)
		require.Equal(t, before+1, calls, "historical maps cannot serve the current fast cache")
	}
	readonly = false
	observed = &pbstats.StatsInfo{TableCnt: 10, AccurateObjectNumber: 1}
	got, err = ctx.StatsWithTableDef(obj, tableDef, nil)
	require.NoError(t, err)
	require.Same(t, observed, got)
	readonly = true
	before := calls
	_, err = ctx.StatsWithTableDef(obj, tableDef, nil)
	require.NoError(t, err)
	require.Equal(t, before+1, calls, "anonymous overlays cannot retain the 3s fast hit")
}

type failingStatementWorkspace struct {
	Ws
	err      error
	prepared int
}

func (w *failingStatementWorkspace) IncrStatementID(context.Context, bool) error {
	w.prepared++
	return w.err
}

type deferredRollbackTxn struct {
	client.TxnOperator
	sealed error
}

func (op *deferredRollbackTxn) RollbackAfterRunningSQL(err error) { op.sealed = err }

func (op *deferredRollbackTxn) TryEnterRunSqlWithTokenAndSQL(context.CancelFunc, string) (uint64, error) {
	if op.sealed != nil {
		return 0, moerr.NewTxnClosedNoCtx(nil)
	}
	return 1, nil
}
func (op *deferredRollbackTxn) ExitRunSqlWithToken(uint64) {}

type rejectedAdmissionTxn struct {
	deferredRollbackTxn
	rejection error
}

func (op *rejectedAdmissionTxn) TryEnterRunSqlWithTokenAndSQLCause(context.CancelCauseFunc, string) (uint64, error) {
	return 0, op.rejection
}

func (*rejectedAdmissionTxn) ExitRunSqlWithToken(uint64) {
	panic("rejected SQL has no token to release")
}

func TestBorrowedExecutorRollbackOnRejectedAdmission(t *testing.T) {
	for _, rejection := range []error{moerr.NewCannotCommitOnInvalidCNNoCtx(), moerr.NewTxnClosedNoCtx(nil)} {
		mock := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
		mock.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		owner := &rejectedAdmissionTxn{deferredRollbackTxn: deferredRollbackTxn{TxnOperator: mock}, rejection: rejection}
		exec := &txnExecutor{ctx: context.Background(), opts: executor.Options{}.WithTxn(owner).WithKeepTxnAlive()}
		_, err := exec.Exec("select 1", executor.StatementOption{})
		require.ErrorIs(t, err, rejection)
		if moerr.IsMoErrCode(rejection, moerr.ErrCannotCommitOnInvalidCN) {
			require.ErrorIs(t, owner.sealed, rejection)
		} else {
			require.NoError(t, owner.sealed)
		}
	}
}

func TestBorrowedExecutorSealsFatalErrorBeforeCallbackCanSuppressIt(t *testing.T) {
	for _, fatal := range []bool{false, true} {
		t.Run(map[bool]string{false: "statement error", true: "joined fatal error"}[fatal], func(t *testing.T) {
			ctrl := gomock.NewController(t)
			mock := mock_frontend.NewMockTxnOperator(ctrl)
			failure := error(moerr.NewInternalErrorNoCtx("statement failed"))
			if fatal {
				failure = errors.Join(failure, fmt.Errorf("lock owner: %w", moerr.NewLockConflictNoCtx()))
			}
			mock.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
			workspace := &failingStatementWorkspace{err: failure}
			mock.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
			owner := &deferredRollbackTxn{TxnOperator: mock}
			exec := &txnExecutor{ctx: context.Background(), opts: executor.Options{}.WithTxn(owner)}
			// Simulate a callback that catches Exec's error and returns success.
			callback := func() error {
				_, err := exec.Exec("select 1", executor.StatementOption{})
				require.ErrorIs(t, err, failure)
				if fatal {
					require.ErrorIs(t, owner.sealed, failure)
				} else {
					require.NoError(t, owner.sealed)
				}
				if fatal {
					_, nextErr := exec.Exec("select 2", executor.StatementOption{})
					require.True(t, moerr.IsMoErrCode(nextErr, moerr.ErrTxnClosed))
					require.Equal(t, 1, workspace.prepared, "sealed transaction cannot prepare another statement")
				}
				return nil
			}
			require.NoError(t, callback())
		})
	}
}

// Internal COPY INSERT compilation must use the session's FK-check mode,
// while absent resolvers keep the enabled default and resolution errors fail.
func TestInternalCompilerForeignKeyChecks(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	compiler := &compilerContext{ctx: context.Background(), proc: proc}
	for _, value := range []any{int64(0), int64(1), int8(0), int8(1), nil} {
		proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
			require.Equal(t, "foreign_key_checks", name)
			require.True(t, system)
			require.False(t, global)
			return value, nil
		})
		enabled, err := plan.IsForeignKeyChecksEnabled(compiler)
		require.NoError(t, err)
		require.Equal(t, value != int64(0) && value != int8(0), enabled)
	}
	proc.SetResolveVariableFunc(nil)
	enabled, err := plan.IsForeignKeyChecksEnabled(compiler)
	require.NoError(t, err)
	require.True(t, enabled)
	sentinel := errors.New("foreign key mode unavailable")
	proc.SetResolveVariableFunc(func(string, bool, bool) (any, error) { return nil, sentinel })
	_, err = plan.IsForeignKeyChecksEnabled(compiler)
	require.ErrorIs(t, err, sentinel)
	proc.ReplaceTopCtx(context.WithValue(proc.GetTopContext(), defines.IgnoreForeignKey{}, true))
	enabled, err = plan.IsForeignKeyChecksEnabled(compiler)
	require.NoError(t, err)
	require.False(t, enabled, "explicit internal ignore takes precedence over session resolver")
}

func TestInternalCompilerLoadPrimaryKeyPolicy(t *testing.T) {
	proc := testutil.NewProcess(t)
	defer proc.Free()
	compiler := &compilerContext{ctx: context.Background(), proc: proc}
	for _, value := range []any{nil, int8(0), int8(1)} {
		proc.SetResolveVariableFunc(func(name string, system, global bool) (any, error) {
			require.Equal(t, "mo_pk_check_by_cn", name)
			require.True(t, system)
			require.False(t, global)
			return value, nil
		})
		got, err := compiler.ResolveVariable("mo_pk_check_by_cn", true, false)
		require.NoError(t, err)
		require.Equal(t, value, got)
	}
}

type namespaceDelegate struct {
	*plan.MockCompilerContext
	t             *testing.T
	snapshot      *plan.Snapshot
	resolutionErr error
}

func (d *namespaceDelegate) Resolve(db, table string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	if defines.IsPersistentViewBinding(d.GetContext()) {
		require.Equal(d.t, "subscription_db", db)
		require.Equal(d.t, "source", table)
		require.Same(d.t, d.snapshot, snapshot)
		if d.resolutionErr != nil {
			return nil, nil, d.resolutionErr
		}
		return &plan.ObjectRef{Obj: 11}, &plan.TableDef{TblId: 11}, nil
	}
	return &plan.ObjectRef{Obj: 99}, &plan.TableDef{TblId: 99, IsTemporary: true}, nil
}

func (d *namespaceDelegate) ResolveWithoutTemporaryAlias(db, table string, snapshot *plan.Snapshot, borrowOutput *plan.TableResolution) (*plan.ObjectRef, *plan.TableDef, error) {
	borrowOutput.Reset()
	require.Equal(d.t, "subscription_db", db)
	require.Equal(d.t, "source", table)
	require.Same(d.t, d.snapshot, snapshot)
	id, err := d.GetAccountId()
	require.NoError(d.t, err)
	return &plan.ObjectRef{Obj: 11, PubInfo: &pbplan.PubInfo{TenantId: int32(id)}}, &plan.TableDef{TblId: 11}, nil
}

func (d *namespaceDelegate) ResolveTemporaryTable(db, table string, snapshot *plan.Snapshot) (*plan.ObjectRef, *plan.TableDef, error) {
	require.Equal(d.t, "subscription_db", db)
	require.Equal(d.t, "source", table)
	require.Same(d.t, d.snapshot, snapshot)
	return &plan.ObjectRef{Obj: 22}, &plan.TableDef{TblId: 22, IsTemporary: true}, nil
}

func TestCompilerContextDelegatesWithoutTemporaryAlias(t *testing.T) {
	proc := testutil.NewProcess(t)
	snapshot := &plan.Snapshot{Tenant: &pbplan.SnapshotTenant{TenantID: 23}}
	delegate := &namespaceDelegate{MockCompilerContext: plan.NewMockCompilerContext(false, proc), t: t, snapshot: snapshot}
	for _, viewChild := range []bool{false, true} {
		c := &compilerContext{proc: proc, ctx: attachInternalExecutorCompilerContext(proc.Ctx, delegate), viewChild: viewChild, viewDelegate: delegate}
		obj, def, err := c.ResolveWithoutTemporaryAlias("subscription_db", "source", snapshot, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(11), def.TblId)
		id, err := delegate.GetAccountId()
		require.NoError(t, err)
		require.Equal(t, int32(id), obj.PubInfo.TenantId)
		_, def, err = c.Resolve("subscription_db", "source", snapshot, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(99), def.TblId)
		obj, def, err = c.ResolveTemporaryTable("subscription_db", "source", snapshot)
		require.NoError(t, err)
		require.Equal(t, int64(22), obj.Obj)
		require.Equal(t, uint64(22), def.TblId)
	}
}

func TestCompilerContextPersistentViewDelegate(t *testing.T) {
	for _, viewChild := range []bool{false, true} {
		proc := testutil.NewProcess(t)
		snapshot := &plan.Snapshot{Tenant: &pbplan.SnapshotTenant{TenantID: 23}}
		delegate := &namespaceDelegate{MockCompilerContext: plan.NewMockCompilerContext(false, proc), t: t, snapshot: snapshot}
		original := context.WithValue(delegate.GetContext(), struct{}{}, "delegate")
		delegate.SetContext(original)
		binding := defines.WithPersistentViewBinding(attachInternalExecutorCompilerContext(proc.Ctx, delegate))
		c := &compilerContext{proc: proc, ctx: binding, viewChild: viewChild, viewDelegate: delegate}
		proc.ReplaceTopCtx(binding)
		for _, failure := range []error{nil, errors.New("catalog read failed")} {
			delegate.resolutionErr = failure
			_, def, err := c.Resolve("subscription_db", "source", snapshot, nil)
			if failure != nil {
				require.ErrorIs(t, err, failure)
			} else {
				require.NoError(t, err)
				require.Equal(t, uint64(11), def.TblId)
			}
			require.Same(t, original, delegate.GetContext(), "delegation must restore the caller on success and error")
		}
		_, def, err := delegate.Resolve("subscription_db", "source", snapshot, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(99), def.TblId)
	}
}

func TestCompilerContextResolveWithoutTemporaryAlias(t *testing.T) {
	ctrl := gomock.NewController(t)
	proc := testutil.NewProcess(t)
	owner := &sessionTemporaryDDLTestOwner{trackingTempTableSession: trackingTempTableSession{tables: make(map[string]string)}}
	owner.AddTempTable("db", "t", "physical")
	proc.Session = owner
	database := mock_frontend.NewMockDatabase(ctrl)
	eng := mock_frontend.NewMockEngine(ctrl)
	eng.EXPECT().Database(gomock.Any(), "db", nil).Return(database, nil).AnyTimes()
	for i, name := range []string{"t", "physical"} {
		def := &plan.TableDef{Name: name, TblId: uint64(i + 11), TableType: catalog.SystemOrdinaryRel}
		if name == "physical" {
			def.TableType = catalog.SystemTemporaryTable
		}
		relation := mock_frontend.NewMockRelation(ctrl)
		relation.EXPECT().GetTableDef(gomock.Any()).Return(def).AnyTimes()
		relation.EXPECT().GetTableID(gomock.Any()).Return(def.TblId).AnyTimes()
		database.EXPECT().Relation(gomock.Any(), name, nil).Return(relation, nil).AnyTimes()
	}
	c := &compilerContext{engine: eng, proc: proc, ctx: proc.Ctx}
	for _, skipAlias := range []bool{false, true, false} {
		resolve := c.Resolve
		if skipAlias {
			resolve = c.ResolveWithoutTemporaryAlias
		}
		obj, def, err := resolve("db", "t", nil, nil)
		require.NoError(t, err)
		require.Equal(t, !skipAlias, def.IsTemporary)
		require.Equal(t, !skipAlias, obj.NotLockMeta)
		if skipAlias {
			require.Equal(t, uint64(11), def.TblId)
		} else {
			require.Equal(t, uint64(12), def.TblId)
		}
	}
	original := c.GetContext()
	c.SetContext(defines.WithPersistentViewBinding(original))
	_, def, err := c.Resolve("db", "t", nil, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(11), def.TblId)
	c.SetContext(original)
	_, def, err = c.Resolve("db", "t", nil, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(12), def.TblId)
	obj, def, err := c.ResolveWithoutTemporaryAlias("db", "physical", nil, nil)
	require.NoError(t, err)
	require.True(t, def.IsTemporary)
	require.True(t, obj.NotLockMeta)
	_, _, err = (&recoveryCompilerContext{compilerContext: c}).ResolveWithoutTemporaryAlias("db", "t", nil, nil)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
}

type newTxnStubEngine struct {
	*stubEngine
}

func (e *newTxnStubEngine) New(context.Context, client.TxnOperator) error {
	return nil
}

func TestSqlExecutorExecClosesResultOnCommitFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		commitErr error
	}{
		{name: "commit fails", commitErr: moerr.NewCannotCommitOnInvalidCNNoCtx()},
		{name: "commit succeeds", commitErr: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			proc := testutil.NewProcess(t)
			defer proc.Free()
			mp, err := mpool.NewMPool("test-sql-executor-exec-close", 0, mpool.NoFixed)
			require.NoError(t, err)
			defer mpool.DeleteMPool(mp)

			txnClient := mock_frontend.NewMockTxnClient(ctrl)
			txnOp := mock_frontend.NewMockTxnOperator(ctrl)
			ws := &Ws{}
			txnClient.EXPECT().New(gomock.Any(), gomock.Any(), gomock.Any()).Return(txnOp, nil)
			txnOp.EXPECT().Txn().Return(txn.TxnMeta{
				Mode:      txn.TxnMode_Pessimistic,
				Isolation: txn.TxnIsolation_RC,
			}).AnyTimes()
			txnOp.EXPECT().TxnOptions().Return(txn.TxnOptions{}).AnyTimes()
			txnOp.EXPECT().GetWorkspace().Return(ws).AnyTimes()
			txnOp.EXPECT().TryEnterRunSqlWithTokenAndSQL(gomock.Any(), gomock.Any()).Return(uint64(1), nil).AnyTimes()
			txnOp.EXPECT().ExitRunSqlWithToken(gomock.Any()).AnyTimes()
			txnOp.EXPECT().Commit(gomock.Any()).Return(tc.commitErr)

			exec := &sqlExecutor{
				addr:      proc.GetService(),
				eng:       &newTxnStubEngine{stubEngine: newStubEngine()},
				mp:        mp,
				txnClient: txnClient,
			}
			ctx := defines.AttachAccountId(context.Background(), catalog.System_Account)
			res, err := exec.Exec(
				ctx,
				"select 'buffered-payload-for-commit-ownership-check'",
				executor.Options{}.WithStatementOption(executor.StatementOption{}.WithDisableLog()),
			)
			if tc.commitErr != nil {
				require.ErrorIs(t, err, tc.commitErr)
				require.Empty(t, res.Batches)
				require.Zero(t, mp.CurrNB(), "outer executor must close buffered batches when Commit fails")
			} else {
				require.NoError(t, err)
				require.Len(t, res.Batches, 1)
				require.Positive(t, mp.CurrNB(), "caller owns buffered batches when Commit succeeds")
				res.Close()
				require.Zero(t, mp.CurrNB())
			}
		})
	}
}

type hookedStatementWorkspace struct {
	Ws
	onIncr func(context.Context) error
}

func (w *hookedStatementWorkspace) IncrStatementID(ctx context.Context, _ bool) error {
	return w.onIncr(ctx)
}

type causeAwareDeferredRollbackTxn struct {
	deferredRollbackTxn
	cancelFn context.CancelCauseFunc
}

func (op *causeAwareDeferredRollbackTxn) TryEnterRunSqlWithTokenAndSQLCause(
	cancel context.CancelCauseFunc,
	_ string,
) (uint64, error) {
	if op.sealed != nil {
		return 0, moerr.NewTxnClosedNoCtx(nil)
	}
	op.cancelFn = cancel
	return 1, nil
}

func TestBorrowedExecutorPreservesFatalErrorAndDeadlineAcrossTimeoutCause(t *testing.T) {
	t.Run("deadlock preserved when parent WithTimeoutCause expires", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mock := mock_frontend.NewMockTxnOperator(ctrl)
		deadlockErr := moerr.NewDeadLockDetectedNoCtx()
		mock.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		workspace := &hookedStatementWorkspace{
			onIncr: func(ctx context.Context) error {
				<-ctx.Done()
				return deadlockErr
			},
		}
		mock.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
		owner := &causeAwareDeferredRollbackTxn{deferredRollbackTxn: deferredRollbackTxn{TxnOperator: mock}}
		ctx, cancel := context.WithTimeoutCause(context.Background(), 10*time.Millisecond, moerr.CauseHandleRequest)
		defer cancel()

		exec := &txnExecutor{ctx: ctx, opts: executor.Options{}.WithTxn(owner)}
		_, err := exec.Exec("select 1", executor.StatementOption{})
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrDeadLockDetected), "got %v", err)
		require.True(t, moerr.MustRollbackTxn(err))
		require.ErrorIs(t, owner.sealed, deadlockErr)
	})

	t.Run("ordinary deadline stays classifiable across WithTimeoutCause", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mock := mock_frontend.NewMockTxnOperator(ctrl)
		mock.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		workspace := &hookedStatementWorkspace{
			onIncr: func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			},
		}
		mock.EXPECT().GetWorkspace().Return(workspace).AnyTimes()
		owner := &causeAwareDeferredRollbackTxn{deferredRollbackTxn: deferredRollbackTxn{TxnOperator: mock}}
		ctx, cancel := context.WithTimeoutCause(context.Background(), 10*time.Millisecond, moerr.CauseHandleRequest)
		defer cancel()

		exec := &txnExecutor{ctx: ctx, opts: executor.Options{}.WithTxn(owner)}
		_, err := exec.Exec("select 1", executor.StatementOption{})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.NoError(t, owner.sealed)
	})

	t.Run("fencing abort cause replaces interrupted error and schedules rollback", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		mock := mock_frontend.NewMockTxnOperator(ctrl)
		fencingErr := moerr.NewCannotCommitOnInvalidCNNoCtx()
		mock.EXPECT().Txn().Return(txn.TxnMeta{Mode: txn.TxnMode_Pessimistic}).AnyTimes()
		owner := &causeAwareDeferredRollbackTxn{deferredRollbackTxn: deferredRollbackTxn{TxnOperator: mock}}
		workspace := &hookedStatementWorkspace{
			onIncr: func(ctx context.Context) error {
				owner.cancelFn(fencingErr)
				<-ctx.Done()
				return moerr.NewQueryInterrupted(ctx)
			},
		}
		mock.EXPECT().GetWorkspace().Return(workspace).AnyTimes()

		exec := &txnExecutor{ctx: context.Background(), opts: executor.Options{}.WithTxn(owner)}
		_, err := exec.Exec("select 1", executor.StatementOption{})
		require.ErrorIs(t, err, fencingErr)
		require.ErrorIs(t, owner.sealed, fencingErr)
	})
}
