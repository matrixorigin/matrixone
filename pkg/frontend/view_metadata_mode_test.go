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

package frontend

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	txnclient "github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
)

type viewModeExecWrapper struct {
	*backgroundExecTest
	onQuery func(sql string) (*MysqlResultSet, error)
}

func (w *viewModeExecWrapper) Exec(ctx context.Context, sql string) error {
	if w.onQuery != nil && sql != "begin;" && sql != "commit;" && sql != "rollback;" {
		mrs, err := w.onQuery(sql)
		if err != nil {
			return err
		}
		if mrs != nil {
			w.backgroundExecTest.sql2result[sql] = mrs
		}
	}
	return w.backgroundExecTest.Exec(ctx, sql)
}

func newViewModeResultSet(rows [][]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	colID := &MysqlColumn{}
	colID.SetName("account_id")
	colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	colName := &MysqlColumn{}
	colName.SetName("account_name")
	colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
	colVer := &MysqlColumn{}
	colVer.SetName("view_metadata_version")
	colVer.SetColumnType(defines.MYSQL_TYPE_SHORT)
	colVer.SetFlag(uint16(defines.UNSIGNED_FLAG))
	mrs.AddColumn(colID)
	mrs.AddColumn(colName)
	mrs.AddColumn(colVer)
	for _, row := range rows {
		if len(row) == 2 {
			mrs.AddRow([]interface{}{row[0], "acc", row[1]})
		} else {
			mrs.AddRow(row)
		}
	}
	return mrs
}

func setupViewModeEpochSession(t *testing.T, accountID uint32) (*Session, *disttae.Engine, func()) {
	t.Helper()
	ctrl := gomock.NewController(t)
	ses := newTestSession(t, ctrl)
	ses.SetAccountId(accountID)
	ses.SetTenantInfo(&TenantInfo{TenantID: accountID, UserID: 7, DefaultRoleID: 9})
	eng := &disttae.Engine{}
	sv, err := getSystemVariables("test/system_vars_config.toml")
	if err != nil {
		sv = &config.FrontendParameters{}
	}
	pu := &config.ParameterUnit{
		SV:            sv,
		StorageEngine: eng,
	}
	serviceName := t.Name()
	ses.service = serviceName
	InitServerLevelVars(serviceName)
	setPu(serviceName, pu)
	return ses, eng, func() {
		if vars := getServerLevelVars(serviceName); vars != nil {
			vars.Pu.Store((*config.ParameterUnit)(nil))
		}
		ses.Close()
		ctrl.Finish()
	}
}

func pinEpochSnapshot(e *authorizationEpoch, eng *disttae.Engine) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.started = true
	e.engine = eng
	e.admitted = &txnclient.SnapshotAdmission{}
}

func TestParseViewMetadataVersionAndString(t *testing.T) {
	m, err := ParseViewMetadataVersion(0)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeCompat, m)
	require.True(t, m.IsValid())
	require.Equal(t, "compat", m.String())

	m, err = ParseViewMetadataVersion(1)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, m)
	require.True(t, m.IsValid())
	require.Equal(t, "derived", m.String())

	require.False(t, ViewMetadataModeUnset.IsValid())
	require.Equal(t, "unset", ViewMetadataModeUnset.String())

	for _, bad := range []uint64{2, 3, 255} {
		m, err = ParseViewMetadataVersion(bad)
		require.Error(t, err)
		require.Equal(t, ViewMetadataModeUnset, m)
	}
}

func TestAuthorizationEpochViewMetadataModeFreezeAndErrors(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()

	var currentVersion uint64
	var queryCount atomic.Int64
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			queryCount.Add(1)
			require.Contains(t, sql, "select account_id, account_name, view_metadata_version from mo_catalog.mo_account where account_id = 42")
			return newViewModeResultSet([][]interface{}{{int64(42), currentVersion}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	// Statement 1 observes compat (0) and stays frozen even if underlying row flips to 1.
	ctx1, e1 := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	pinEpochSnapshot(e1, eng)
	m1, err := e1.ViewMetadataMode(ctx1)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeCompat, m1)
	require.Equal(t, int64(1), queryCount.Load())

	currentVersion = 1
	m1Again, err := e1.ViewMetadataMode(ctx1)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeCompat, m1Again)
	require.Equal(t, int64(1), queryCount.Load())
	require.Equal(t, ViewMetadataModeCompat, frozenViewMetadataMode(ctx1, ses))
	e1.end()

	// Statement 2 gets a fresh epoch and observes derived (1).
	ctx2, e2 := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	pinEpochSnapshot(e2, eng)
	m2, err := e2.ViewMetadataMode(ctx2)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, m2)
	require.Equal(t, int64(2), queryCount.Load())
	e2.end()

	// Error cases must never fall back to compat.
	errorCases := []struct {
		name string
		mrs  *MysqlResultSet
		qErr error
	}{
		{name: "missing row", mrs: newViewModeResultSet(nil)},
		{name: "multiple rows", mrs: newViewModeResultSet([][]interface{}{{int64(42), uint64(0)}, {int64(42), uint64(1)}})},
		{name: "null account_id", mrs: newViewModeResultSet([][]interface{}{{nil, uint64(0)}})},
		{name: "null version", mrs: newViewModeResultSet([][]interface{}{{int64(42), nil}})},
		{name: "account drift", mrs: newViewModeResultSet([][]interface{}{{int64(99), uint64(0)}})},
		{name: "unknown version 2", mrs: newViewModeResultSet([][]interface{}{{int64(42), uint64(2)}})},
		{name: "catalog error", qErr: moerr.NewInternalErrorNoCtx("rpc failure")},
	}
	for _, tc := range errorCases {
		t.Run(tc.name, func(t *testing.T) {
			wrapper.onQuery = func(string) (*MysqlResultSet, error) {
				return tc.mrs, tc.qErr
			}
			ctx, e := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
			pinEpochSnapshot(e, eng)
			m, err := e.ViewMetadataMode(ctx)
			require.Error(t, err)
			require.Equal(t, ViewMetadataModeUnset, m)
			require.Equal(t, ViewMetadataModeUnset, frozenViewMetadataMode(ctx, ses))
			e.end()
		})
	}
}

func TestAuthorizationEpochViewMetadataModeConcurrentWait(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()

	entered := make(chan struct{})
	release := make(chan struct{})
	var queries atomic.Int64
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			if queries.Add(1) == 1 {
				close(entered)
				<-release
			}
			return newViewModeResultSet([][]interface{}{{int64(42), uint64(1)}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, e := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	defer e.end()
	pinEpochSnapshot(e, eng)

	const workers = 6
	var wg sync.WaitGroup
	results := make([]ViewMetadataMode, workers)
	errs := make([]error, workers)

	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], errs[0] = e.ViewMetadataMode(ctx)
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("first reader did not enter")
	}

	for i := 1; i < workers; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[idx], errs[idx] = e.ViewMetadataMode(ctx)
		}()
	}
	close(release)
	wg.Wait()

	require.Equal(t, int64(1), queries.Load())
	for i := 0; i < workers; i++ {
		require.NoError(t, errs[i])
		require.Equal(t, ViewMetadataModeDerived, results[i])
	}
}

func TestIsViewMetadataFeatureFree(t *testing.T) {
	ordinaryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{
					{
						NodeType: plan.Node_TABLE_SCAN,
						ObjRef:   &plan.ObjectRef{SchemaName: "db1", ObjName: "t1"},
						TableDef: &plan.TableDef{Name: "t1", TableType: catalog.SystemOrdinaryRel},
					},
				},
			},
		},
	}
	require.True(t, isViewMetadataFeatureFree(&tree.Select{}, ordinaryPlan))

	viewRefPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				ViewReferences: []*plan.ViewReference{{}},
			},
		},
	}
	require.False(t, isViewMetadataFeatureFree(&tree.Select{}, viewRefPlan))

	viewDefPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{
					{
						TableDef: &plan.TableDef{Name: "v1", TableType: catalog.SystemViewRel},
					},
				},
			},
		},
	}
	require.False(t, isViewMetadataFeatureFree(&tree.Select{}, viewDefPlan))

	for _, fn := range []string{"mo_view_columns", "MO_SUBSCRIPTION_VIEW_COLUMNS", "mo_subscription_tables"} {
		fnPlan := &plan.Plan{
			Plan: &plan.Plan_Query{
				Query: &plan.Query{
					Nodes: []*plan.Node{
						{
							NodeType: plan.Node_FUNCTION_SCAN,
							TableDef: &plan.TableDef{
								TblFunc: &plan.TableFunction{Name: fn},
							},
						},
					},
				},
			},
		}
		require.False(t, isViewMetadataFeatureFree(&tree.Select{}, fnPlan), fn)
	}

	isColumnsPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{
					{
						ObjRef: &plan.ObjectRef{SchemaName: "INFORMATION_SCHEMA", ObjName: "COLUMNS"},
					},
				},
			},
		},
	}
	require.False(t, isViewMetadataFeatureFree(&tree.Select{}, isColumnsPlan))
	require.False(t, isViewMetadataFeatureFree(&tree.ShowColumns{}, ordinaryPlan))
	require.False(t, isViewMetadataFeatureFree(&tree.ShowCreateView{}, ordinaryPlan))
	require.False(t, isViewMetadataFeatureFree(&tree.ExplainStmt{Statement: &tree.ShowColumns{}}, ordinaryPlan))
}

func TestPlanCacheAndPrepareStmtViewMetadataModeIsolation(t *testing.T) {
	pc := newPlanCache(8)
	ordinaryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{
					{
						ObjRef:   &plan.ObjectRef{SchemaName: "db1", ObjName: "t1"},
						TableDef: &plan.TableDef{Name: "t1", TableType: catalog.SystemOrdinaryRel},
					},
				},
			},
		},
	}
	viewPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				ViewReferences: []*plan.ViewReference{{}},
			},
		},
	}
	pc.cacheWithPlanSnapshotsStatsVersionsAndViewMode(
		"plain", []tree.Statement{&tree.Select{}}, []*plan.Plan{ordinaryPlan},
		[]timestamp.Timestamp{{}}, []map[optimizerStatsTableKey]uint64{nil}, ViewMetadataModeUnset,
	)
	plainEntry := pc.get("plain")
	require.NotNil(t, plainEntry)
	require.True(t, plainEntry.viewMetadataFeatureFree)
	require.Equal(t, ViewMetadataModeUnset, plainEntry.viewMetadataMode)

	pc.cacheWithPlanSnapshotsStatsVersionsAndViewMode(
		"view", []tree.Statement{&tree.Select{}}, []*plan.Plan{viewPlan},
		[]timestamp.Timestamp{{}}, []map[optimizerStatsTableKey]uint64{nil}, ViewMetadataModeCompat,
	)
	viewEntry := pc.get("view")
	require.NotNil(t, viewEntry)
	require.False(t, viewEntry.viewMetadataFeatureFree)
	require.Equal(t, ViewMetadataModeCompat, viewEntry.viewMetadataMode)

	// Verify mode mismatch invalidation check in cachedPlanForInput / GetComputationWrapper style.
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	ses.planCache = pc
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			return newViewModeResultSet([][]interface{}{{int64(42), uint64(1)}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, e := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	defer e.end()
	pinEpochSnapshot(e, eng)
	mode, err := statementViewMetadataMode(ctx, ses)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, mode)
	require.NotEqual(t, viewEntry.viewMetadataMode, mode)
}

func TestStatementViewMetadataModeWithoutEpochAndNilGuards(t *testing.T) {
	require.True(t, ViewMetadataModeCompat.IsValid())
	require.True(t, ViewMetadataModeDerived.IsValid())
	require.False(t, ViewMetadataModeUnset.IsValid())
	require.Equal(t, "compat", ViewMetadataModeCompat.String())
	require.Equal(t, "derived", ViewMetadataModeDerived.String())
	require.Equal(t, "unset", ViewMetadataModeUnset.String())

	_, err := statementViewMetadataMode(t.Context(), nil)
	require.Error(t, err)
	require.Equal(t, ViewMetadataModeUnset, frozenViewMetadataMode(t.Context(), nil))

	ses, _, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	require.Equal(t, ViewMetadataModeUnset, frozenViewMetadataMode(t.Context(), ses))

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			return newViewModeResultSet([][]interface{}{{int64(42), uint64(0)}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	// Without an active authorizationEpoch on ctx, statementViewMetadataMode opens a scoped read-only epoch
	// and fails closed when no snapshot admission is available.
	mode, err := statementViewMetadataMode(t.Context(), ses)
	require.ErrorContains(t, err, "missing authorization snapshot")
	require.Equal(t, ViewMetadataModeUnset, mode)

	// Background/nil plan branches for feature-free check.
	require.False(t, isViewMetadataFeatureFree(&tree.Select{}, nil))
	require.False(t, isViewMetadataFeatureFree(&tree.PrepareStmt{}, nil))
	require.False(t, isViewMetadataFeatureFree(&tree.PrepareString{}, nil))
	require.False(t, isViewMetadataFeatureFree(&tree.ExplainPhyPlan{Statement: &tree.ShowColumns{}}, nil))
	require.False(t, isViewMetadataFeatureFree(&tree.ExplainAnalyze{Statement: &tree.ShowColumns{}}, nil))
	ordinarySelectPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{{
					ObjRef: &plan.ObjectRef{SchemaName: "mo_catalog", ObjName: "mo_columns"},
				}},
			},
		},
	}
	require.True(t, isViewMetadataFeatureFree(&tree.Select{}, ordinarySelectPlan))
	require.True(t, isViewMetadataFeatureFree(&tree.ExplainStmt{Statement: &tree.Select{}}, ordinarySelectPlan))
	require.True(t, isViewMetadataFeatureFree(&tree.ExplainAnalyze{Statement: &tree.Select{}}, ordinarySelectPlan))
	require.True(t, isViewMetadataFeatureFree(&tree.ExplainPhyPlan{Statement: &tree.Select{}}, ordinarySelectPlan))
}

func TestSingleCallerCancelDoesNotPoisonAuthorizationEpochAndNameDrift(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	ses.GetTenantInfo().Tenant = "acc_expected"

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			return newViewModeResultSet([][]interface{}{{int64(42), "acc_expected", uint64(1)}}), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	epochCtx, epoch := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	// Cancel a caller-only context before/during acquisition; epoch itself remains healthy.
	callerCtx, cancelCaller := context.WithCancel(epochCtx)
	cancelCaller()
	_, err := epoch.ViewMetadataMode(callerCtx)
	require.ErrorIs(t, err, context.Canceled)

	// A healthy sibling caller on the same epoch still succeeds and freezes Derived.
	mode, err := epoch.ViewMetadataMode(epochCtx)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, mode)

	// Missing storage engine fails closed (never falls back to Compat).
	sesNoEng, _, cleanupNoEng := setupViewModeEpochSession(t, 43)
	defer cleanupNoEng()
	getPu(sesNoEng.GetService()).StorageEngine = nil
	noEngCtx, noEngEpoch := beginAuthorizationEpoch(t.Context(), sesNoEng, &ExecCtx{})
	defer noEngEpoch.end()
	_, err = noEngEpoch.ViewMetadataMode(noEngCtx)
	require.ErrorContains(t, err, "missing view metadata authorization engine")

	// Account name drift fails closed.
	sesDrift, engDrift, cleanupDrift := setupViewModeEpochSession(t, 42)
	defer cleanupDrift()
	sesDrift.GetTenantInfo().Tenant = "acc_expected"
	wrapper.onQuery = func(string) (*MysqlResultSet, error) {
		return newViewModeResultSet([][]interface{}{{int64(42), "acc_other", uint64(1)}}), nil
	}
	driftCtx, driftEpoch := beginAuthorizationEpoch(t.Context(), sesDrift, &ExecCtx{})
	defer driftEpoch.end()
	pinEpochSnapshot(driftEpoch, engDrift)
	_, err = driftEpoch.ViewMetadataMode(driftCtx)
	require.ErrorContains(t, err, "mo_account name drifted")
}

func TestPlanCacheUpdateGenerationInvalidatesTableToViewReplacement(t *testing.T) {
	pc := newPlanCache(4)
	ordinaryPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				Nodes: []*plan.Node{{
					ObjRef:   &plan.ObjectRef{SchemaName: "db1", ObjName: "t1"},
					TableDef: &plan.TableDef{Name: "t1", TableType: catalog.SystemOrdinaryRel},
				}},
			},
		},
	}
	viewPlan := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{
				ViewReferences: []*plan.ViewReference{{}},
			},
		},
	}
	pc.cacheWithPlanSnapshotsStatsVersionsAndViewMode(
		"q1", []tree.Statement{&tree.Select{}}, []*plan.Plan{ordinaryPlan},
		[]timestamp.Timestamp{{}}, []map[optimizerStatsTableKey]uint64{nil}, ViewMetadataModeUnset,
	)
	entry := pc.get("q1")
	require.NotNil(t, entry)
	require.True(t, entry.viewMetadataFeatureFree)

	// Replacing a table with a same-named view transitions featureFree -> false without
	// a valid viewMetadataMode; updatePlanGeneration must invalidate the cache entry.
	ok := pc.updatePlanGeneration("q1", 0, ordinaryPlan, viewPlan, timestamp.Timestamp{}, nil)
	require.False(t, ok)
	require.True(t, entry.invalid)
}

func TestAuthorizationEpochViewMetadataModeBoundaryGuards(t *testing.T) {
	_, err := statementViewMetadataMode(context.Background(), nil)
	require.ErrorContains(t, err, "missing session")

	ses, eng, cleanup := setupViewModeEpochSession(t, 201)
	defer cleanup()

	reqCtx, epoch := beginAuthorizationEpoch(context.Background(), ses, nil)
	defer epoch.end()

	require.Equal(t, ViewMetadataModeUnset, frozenViewMetadataMode(reqCtx, ses))
	require.Equal(t, ViewMetadataModeUnset, frozenViewMetadataMode(context.Background(), ses))

	// TenantIDKey mismatch in ctx
	wrongTenantCtx := context.WithValue(reqCtx, defines.TenantIDKey{}, uint32(999))
	_, err = epoch.ViewMetadataMode(wrongTenantCtx)
	require.ErrorContains(t, err, "authorization context account changed")

	// Principal identity drift
	origRole := ses.GetTenantInfo().GetDefaultRoleID()
	ses.GetTenantInfo().SetDefaultRoleID(999)
	_, err = epoch.ViewMetadataMode(reqCtx)
	require.ErrorContains(t, err, "authorization principal changed")
	ses.GetTenantInfo().SetDefaultRoleID(origRole)

	// Ended epoch without context cancellation
	endedCtx, endedEpoch := beginAuthorizationEpoch(context.Background(), ses, nil)
	endedEpoch.mu.Lock()
	endedEpoch.ended = true
	endedEpoch.mu.Unlock()
	_, err = endedEpoch.ViewMetadataMode(endedCtx)
	require.ErrorContains(t, err, "authorization statement ended")
	endedEpoch.end()

	// Cancelled epoch ctx
	cancelParent, cancelFn := context.WithCancel(context.Background())
	cancelledCtx, cancelledEpoch := beginAuthorizationEpoch(cancelParent, ses, nil)
	cancelFn()
	_, err = cancelledEpoch.ViewMetadataMode(cancelledCtx)
	require.ErrorIs(t, err, context.Canceled)
	cancelledEpoch.end()

	// Concurrent waiter cancelled while leader is still acquiring
	entered := make(chan struct{})
	release := make(chan struct{})
	bhWait := &backgroundExecTest{}
	bhWait.init()
	wrapperWait := &viewModeExecWrapper{
		backgroundExecTest: bhWait,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			close(entered)
			<-release
			return newViewModeResultSet([][]interface{}{{int64(201), uint64(1)}}), nil
		},
	}
	stubWait := gostub.StubFunc(&NewBackgroundExec, wrapperWait)
	waitCtx, waitEpoch := beginAuthorizationEpoch(context.Background(), ses, nil)
	pinEpochSnapshot(waitEpoch, eng)
	leaderDone := make(chan error, 1)
	go func() {
		_, leaderErr := waitEpoch.ViewMetadataMode(waitCtx)
		leaderDone <- leaderErr
	}()
	<-entered
	waiterCtx, waiterCancel := context.WithCancel(waitCtx)
	waiterDone := make(chan error, 1)
	go func() {
		_, wErr := waitEpoch.ViewMetadataMode(waiterCtx)
		waiterDone <- wErr
	}()
	// Wait briefly for waiter to enter select on e.viewModePending
	time.Sleep(10 * time.Millisecond)
	waiterCancel()
	require.ErrorIs(t, <-waiterDone, context.Canceled)
	close(release)
	require.NoError(t, <-leaderDone)
	require.Equal(t, ViewMetadataModeDerived, frozenViewMetadataMode(waitCtx, ses))
	waitEpoch.end()
	stubWait.Reset()

	// Epoch ended while loadViewMetadataMode was in flight
	enteredEnd := make(chan struct{})
	releaseEnd := make(chan struct{})
	bhEnd := &backgroundExecTest{}
	bhEnd.init()
	wrapperEnd := &viewModeExecWrapper{
		backgroundExecTest: bhEnd,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			close(enteredEnd)
			<-releaseEnd
			return newViewModeResultSet([][]interface{}{{int64(201), uint64(0)}}), nil
		},
	}
	stubEnd := gostub.StubFunc(&NewBackgroundExec, wrapperEnd)
	defer stubEnd.Reset()
	flightCtx, flightEpoch := beginAuthorizationEpoch(context.Background(), ses, nil)
	pinEpochSnapshot(flightEpoch, eng)
	flightDone := make(chan error, 1)
	go func() {
		_, fErr := flightEpoch.ViewMetadataMode(flightCtx)
		flightDone <- fErr
	}()
	<-enteredEnd
	flightEpoch.end()
	close(releaseEnd)
	require.ErrorIs(t, <-flightDone, context.Canceled)

	// Caller-only cancellation during loadViewMetadataMode must wake pending waiters
	// without poisoning the epoch.
	enteredCaller := make(chan struct{})
	releaseCaller := make(chan struct{})
	var enteredCallerOnce sync.Once
	bhCaller := &backgroundExecTest{}
	bhCaller.init()
	wrapperCaller := &viewModeExecWrapper{
		backgroundExecTest: bhCaller,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			enteredCallerOnce.Do(func() {
				close(enteredCaller)
			})
			<-releaseCaller
			return newViewModeResultSet([][]interface{}{{int64(201), uint64(1)}}), nil
		},
	}
	stubCaller := gostub.StubFunc(&NewBackgroundExec, wrapperCaller)
	defer stubCaller.Reset()
	epochCtx, liveEpoch := beginAuthorizationEpoch(context.Background(), ses, nil)
	defer liveEpoch.end()
	pinEpochSnapshot(liveEpoch, eng)
	callerCtx, callerCancel := context.WithCancel(epochCtx)
	callerDone := make(chan error, 1)
	go func() {
		_, cErr := liveEpoch.ViewMetadataMode(callerCtx)
		callerDone <- cErr
	}()
	<-enteredCaller
	// Also park a waiter on e.viewModePending before cancelling leader's callerCtx.
	w2Done := make(chan error, 1)
	go func() {
		_, w2Err := liveEpoch.ViewMetadataMode(epochCtx)
		w2Done <- w2Err
	}()
	time.Sleep(10 * time.Millisecond)
	callerCancel()
	close(releaseCaller)
	require.ErrorIs(t, <-callerDone, context.Canceled)
	require.NoError(t, <-w2Done)
}
