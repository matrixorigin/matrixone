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
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect/mysql"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func newSingleInt64ResultSet(val int64, present bool) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	col := &MysqlColumn{}
	col.SetName("c")
	col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
	mrs.AddColumn(col)
	if present {
		mrs.AddRow([]interface{}{val})
	}
	return mrs
}

func TestAdmitViewSurfaceQueryShowAndInfoSchema(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})

	bh := &backgroundExecTest{}
	bh.init()
	var allowSelect atomic.Bool
	var allowShow atomic.Bool
	var injectErr atomic.Pointer[error]
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if p := injectErr.Load(); p != nil {
				return nil, *p
			}
			if strings.Contains(sql, "__mo_visible_tables") {
				mrs := &MysqlResultSet{}
				colID := &MysqlColumn{}
				colID.SetName("rel_id")
				colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				colLogicalID := &MysqlColumn{}
				colLogicalID.SetName("rel_logical_id")
				colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(colID)
				mrs.AddColumn(colLogicalID)
				if allowShow.Load() {
					mrs.AddRow([]any{uint64(101), uint64(1010)})
				}
				return mrs, nil
			}
			if strings.Contains(sql, "mo_catalog.mo_role_privs") || strings.Contains(sql, "mo_role_grant") {
				if allowSelect.Load() && strings.Contains(sql, "mo_role_privs") {
					return newSingleInt64ResultSet(1, true), nil
				}
				return newSingleInt64ResultSet(0, false), nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	// SHOW-only user: SHOW admitted, Query denied, I_S admitted.
	allowShow.Store(true)
	allowSelect.Store(false)

	outcome, err := AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceShow, "app", "v1", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, outcome)

	outcome, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, outcome)

	outcome, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceQuery, "app", "v1", nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, outcome)

	// Revoked visibility in a new statement epoch: SHOW denied, I_S returns Invisible (not error).
	allowShow.Store(false)
	ctxRevoked, epochRevoked := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epochRevoked.end()
	pinEpochSnapshot(epochRevoked, eng)
	outcome, err = AdmitViewSurface(ctxRevoked, ses, ViewAdmissionSurfaceShow, "app", "v1", nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, outcome)

	outcome, err = AdmitViewSurface(ctxRevoked, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionInvisible, outcome)

	// Catalog/RPC error during I_S admission must stay fatal, never Invisible.
	var catalogErr error = moerr.NewInternalErrorNoCtx("catalog timeout")
	injectErr.Store(&catalogErr)
	ctxErr, epochErr := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epochErr.end()
	pinEpochSnapshot(epochErr, eng)
	outcome, err = AdmitViewSurface(ctxErr, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", nil)
	require.ErrorContains(t, err, "catalog timeout")
	require.Equal(t, ViewAdmissionDenied, outcome)
	injectErr.Store(nil)

	// Forged cross-account snapshot must be rejected for non-sys tenant.
	forged := &plan.Snapshot{
		TS:        &timestamp.Timestamp{PhysicalTime: 100},
		Tenant:    &plan.SnapshotTenant{TenantID: 99},
		ExtraInfo: &plan.SnapshotExtraInfo{Level: tree.SNAPSHOTLEVELACCOUNT.String(), ObjId: 99},
	}
	outcome, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", forged)
	require.ErrorContains(t, err, "cross-account snapshot metadata")
	require.Equal(t, ViewAdmissionDenied, outcome)

	// Principal change inside epoch must fail.
	ses.GetTenantInfo().SetDefaultRoleID(999)
	outcome, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", nil)
	require.ErrorContains(t, err, "principal changed")
	require.Equal(t, ViewAdmissionDenied, outcome)
}

func TestAdmitViewSurfaceCrossAccountSysAllowed(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, sysAccountID)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        sysAccountName,
		TenantID:      sysAccountID,
		User:          rootName,
		UserID:        rootID,
		DefaultRole:   moAdminRoleName,
		DefaultRoleID: moAdminRoleID,
	})

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), sysAccountID, rootID, moAdminRoleID), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	validCross := &plan.Snapshot{
		TS:        &timestamp.Timestamp{PhysicalTime: 100},
		Tenant:    &plan.SnapshotTenant{TenantID: 15},
		ExtraInfo: &plan.SnapshotExtraInfo{Level: tree.SNAPSHOTLEVELACCOUNT.String(), ObjId: 15},
	}
	outcome, err := AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", validCross)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, outcome)
}

type stubInvisibleProvider struct {
	opens atomic.Int64
	gen   *process.ExecutionResourceGeneration
}

func (p *stubInvisibleProvider) OpenViewSchemaBinding(ctx context.Context) (*plan2.ViewSchemaBinding, error) {
	p.opens.Add(1)
	return &plan2.ViewSchemaBinding{
		Compiler:   &TxnCompilerContext{},
		Generation: p.gen,
		Check:      func() error { return nil },
		Authorize: func(context.Context, string, string, *plan2.Snapshot) error {
			return plan2.ErrViewSchemaInvisible
		},
		Close: func() {},
	}, nil
}

func TestDescribeViewMetadataCandidatePreservesInvisible(t *testing.T) {
	proc := testutil.NewProc(t)
	gen, err := proc.GetExecutionResourceBudget()
	require.NoError(t, err)
	provider := &stubInvisibleProvider{gen: gen}
	req := plan2.NewViewMetadataRequest(t.Context(), provider)
	defer req.Close()

	res, invalid, err := plan2.DescribeViewMetadataCandidate(req.Context(), "db1", "v1", nil)
	require.Nil(t, res)
	require.False(t, invalid)
	require.ErrorIs(t, err, plan2.ErrViewSchemaInvisible)
	require.Equal(t, int64(1), provider.opens.Load())
}

func TestTxnComputationWrapperViewMetadataRequestLifecycle(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	proc := testutil.NewProc(t)
	origCtx := defines.AttachAccount(t.Context(), 1, 2, 3)
	proc.Ctx = origCtx
	ses.txnCompileCtx = InitTxnCompilerContext("db1")
	ses.txnCompileCtx.SetExecCtx(&ExecCtx{reqCtx: origCtx, ses: ses, proc: proc})

	cw := InitTxnComputationWrapper(ses, &tree.ShowColumns{}, proc)
	metaCtx, err := cw.ensureViewMetadataRequest(origCtx, ViewAdmissionSurfaceShow)
	require.NoError(t, err)
	require.True(t, plan2.HasViewMetadataRequest(metaCtx))
	require.True(t, plan2.HasViewMetadataRequest(proc.Ctx))
	require.NotNil(t, cw.viewMetadataReq)

	// Clear must close the request and restore proc.Ctx.
	cw.Clear()
	require.Nil(t, cw.viewMetadataReq)
	require.False(t, plan2.HasViewMetadataRequest(proc.Ctx))
	require.Equal(t, origCtx, proc.Ctx)
	require.ErrorIs(t, context.Cause(metaCtx), plan2.ErrViewSchemaClosed)
	_ = types.T_int64
}

func TestViewMetadataStatementHelpersAndAuthorizerCoverage(t *testing.T) {
	require.True(t, isShowColumnsStatement(&tree.ShowColumns{}))
	require.True(t, isShowColumnsStatement(&tree.ExplainStmt{Statement: &tree.ShowColumns{}}))
	require.True(t, isShowColumnsStatement(&tree.ExplainAnalyze{Statement: &tree.ShowColumns{}}))
	require.False(t, isShowColumnsStatement(&tree.Select{}))
	require.False(t, isShowColumnsStatement(nil))

	require.Nil(t, viewSchemaModeProbeForSession(t.Context(), nil))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	_, err := buildDerivedViewSchemaPlan(t.Context(), nil, nil, &tree.Select{}, false, nil)
	require.Error(t, err)
	_, err = buildDerivedViewSchemaPlan(t.Context(), ses, nil, &tree.Select{}, false, nil)
	require.Error(t, err)
	_, err = buildDerivedViewSchemaPreparedPlan(t.Context(), nil, nil, &tree.Select{}, nil, nil)
	require.Error(t, err)
	_, err = buildDerivedViewSchemaPreparedPlan(t.Context(), ses, nil, &tree.Select{}, nil, nil)
	require.Error(t, err)

	sesMode, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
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

	probeCtx, epoch := beginAuthorizationEpoch(t.Context(), sesMode, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)
	probe := viewSchemaModeProbeForSession(probeCtx, sesMode)
	require.NotNil(t, probe)
	derived, err := probe(probeCtx)
	require.NoError(t, err)
	require.True(t, derived)

	// NewViewMetadataAuthorizer error & invisible/admitted outcomes.
	var nilTCC *TxnCompilerContext
	nilAuth := nilTCC.NewViewMetadataAuthorizer(ViewAdmissionSurfaceQuery)
	require.Error(t, nilAuth(t.Context(), "app", "v1", nil))

	emptyTCC := InitTxnCompilerContext("app")
	emptyTCC.SetExecCtx(&ExecCtx{})
	noSesAuth := emptyTCC.NewViewMetadataAuthorizer(ViewAdmissionSurfaceQuery)
	require.Error(t, noSesAuth(t.Context(), "app", "v1", nil))

	// Invisible view on InfoSchema surface maps to plan2.ErrViewSchemaInvisible.
	sesMode.txnCompileCtx = InitTxnCompilerContext("app")
	sesMode.txnCompileCtx.SetExecCtx(&ExecCtx{reqCtx: t.Context(), ses: sesMode})
	isAuth := sesMode.txnCompileCtx.NewViewMetadataAuthorizer(ViewAdmissionSurfaceInfoSchema)
	err = isAuth(t.Context(), "", "secret_v", nil)
	require.ErrorIs(t, err, plan2.ErrViewSchemaInvisible)

	// Sys tenant querying view is admitted.
	sysCtx := defines.AttachAccountId(t.Context(), sysAccountID)
	sesMode.GetTenantInfo().SetTenantID(sysAccountID)
	sesMode.GetTenantInfo().SetUser("dump")
	sesMode.GetTenantInfo().SetDefaultRole("moadmin")
	sesMode.GetTenantInfo().SetDefaultRoleID(moAdminRoleID)
	sysAuth := sesMode.txnCompileCtx.NewViewMetadataAuthorizer(ViewAdmissionSurfaceQuery)
	require.NoError(t, sysAuth(sysCtx, "app", "v1", nil))
}

func TestCrossAccountSnapshotAndSubscriptionAdmissionBoundaries(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	// Cross-account snapshot requires sysAccountID AND IsAdminRole().
	crossSnap := &plan2.Snapshot{
		Tenant:    &plan2.SnapshotTenant{TenantID: 10},
		ExtraInfo: &plan.SnapshotExtraInfo{Level: tree.SNAPSHOTLEVELACCOUNT.String(), ObjId: 10},
	}
	ses.SetAccountId(sysAccountID)
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: "normal_sys_user", DefaultRole: "public", DefaultRoleID: 99})
	for _, surface := range []ViewAdmissionSurface{ViewAdmissionSurfaceQuery, ViewAdmissionSurfaceShow, ViewAdmissionSurfaceInfoSchema} {
		outcome, err := AdmitViewSurface(t.Context(), ses, surface, "app", "v1", crossSnap)
		require.ErrorContains(t, err, "system admin account")
		require.Equal(t, ViewAdmissionDenied, outcome)
	}

	// Sys admin is admitted across all surfaces for matching cross-account snapshot.
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: rootName, DefaultRole: moAdminRoleName, DefaultRoleID: moAdminRoleID})
	for _, surface := range []ViewAdmissionSurface{ViewAdmissionSurfaceQuery, ViewAdmissionSurfaceShow, ViewAdmissionSurfaceInfoSchema} {
		outcome, err := AdmitViewSurface(t.Context(), ses, surface, "app", "v1", crossSnap)
		require.NoError(t, err)
		require.Equal(t, ViewAdmissionAdmitted, outcome)
	}

	// Regular tenant only gets unconditional admission for information_schema, never mysql/system/mo_catalog.
	ses.SetAccountId(10)
	ses.SetTenantInfo(&TenantInfo{Tenant: "t1", TenantID: 10, User: "u1", DefaultRole: "public", DefaultRoleID: 50})
	require.True(t, isSystemVisibleMetadataDatabase("information_schema", ses))
	require.False(t, isSystemVisibleMetadataDatabase("mysql", ses))
	require.False(t, isSystemVisibleMetadataDatabase("system", ses))
	require.False(t, isSystemVisibleMetadataDatabase("mo_catalog", ses))

	// Subscription table membership helpers.
	require.True(t, subscriptionCoversTable(&plan.SubscriptionMeta{Tables: "*"}, "v1"))
	require.True(t, subscriptionCoversTable(&plan.SubscriptionMeta{Tables: "t1, V1 ,t2"}, "v1"))
	require.False(t, subscriptionCoversTable(&plan.SubscriptionMeta{Tables: "t1,t2"}, "v1"))
	require.False(t, subscriptionCoversTable(nil, "v1"))
	require.False(t, isConfirmedSubscriptionAbsenceErr(moerr.NewNoDB(t.Context())))
	require.True(t, isConfirmedSubscriptionAbsenceErr(moerr.NewInternalErrorNoCtx("there is no publication pub1")))
	require.True(t, isConfirmedSubscriptionAbsenceErr(moerr.NewInternalErrorNoCtx("there is no subscription for database sub1")))
	require.False(t, isConfirmedSubscriptionAbsenceErr(moerr.NewInternalErrorNoCtx("publication catalog rpc timeout")))
	require.False(t, isConfirmedSubscriptionAbsenceErr(moerr.NewInternalErrorNoCtx("subscription metadata network timeout")))
}

func TestAdmitViewSurfaceReusesDatabaseWorkWithinEpoch(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})

	var dbQueries atomic.Int32
	var sawPointLookup atomic.Bool
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "__mo_visible_tables") {
				dbQueries.Add(1)
				if strings.Contains(sql, "AND relname = 'v1'") {
					sawPointLookup.Store(true)
					mrs := &MysqlResultSet{}
					col := &MysqlColumn{}
					col.SetName("rel_id")
					col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					mrs.AddColumn(col)
					mrs.AddRow([]any{uint64(101)})
					return mrs, nil
				}
				mrs := &MysqlResultSet{}
				colName := &MysqlColumn{}
				colName.SetName("relname")
				colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
				colID := &MysqlColumn{}
				colID.SetName("rel_id")
				colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(colName)
				mrs.AddColumn(colID)
				mrs.AddRow([]any{"v1", uint64(101)})
				mrs.AddRow([]any{"v3", uint64(103)})
				return mrs, nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	// 1st target uses a point lookup without enumerating the database.
	out, err := AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	require.True(t, sawPointLookup.Load())
	require.Equal(t, int32(1), dbQueries.Load())

	// 2nd distinct target triggers bounded batch load; 3rd reuses cached map.
	out, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v2", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionInvisible, out)
	require.Equal(t, int32(2), dbQueries.Load())

	out, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v3", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	require.Equal(t, int32(2), dbQueries.Load())
}

func TestIsSystemVisibleMetadataDatabase(t *testing.T) {
	require.True(t, isSystemVisibleMetadataDatabase("INFORMATION_SCHEMA", nil))
	require.False(t, isSystemVisibleMetadataDatabase("mo_catalog", nil))

	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	ses.SetAccountId(1)
	require.False(t, isSystemVisibleMetadataDatabase("mo_catalog", ses))

	ses.SetAccountId(sysAccountID)
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, DefaultRoleID: 2, DefaultRole: "public"})
	require.False(t, isSystemVisibleMetadataDatabase("mo_catalog", ses))

	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, DefaultRoleID: 0, DefaultRole: moAdminRoleName})
	require.True(t, isSystemVisibleMetadataDatabase("mo_catalog", ses))
	require.True(t, isSystemVisibleMetadataDatabase("system_metrics", ses))
	require.False(t, isSystemVisibleMetadataDatabase("custom_db", ses))
}

type stubSubscriptionEngine struct {
	engine.Engine
	dbFn func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error)
}

func (e *stubSubscriptionEngine) Database(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
	return e.dbFn(ctx, name, txn)
}

type stubNonSubDatabase struct {
	engine.Database
}

func (d *stubNonSubDatabase) IsSubscription(context.Context) bool {
	return false
}

type stubTableCreationWorkspace struct {
	client.Workspace
	created map[uint64]bool
}

func (w *stubTableCreationWorkspace) IsTableCreatedInTxn(tableID uint64) bool {
	return w != nil && w.created[tableID]
}
func (w *stubTableCreationWorkspace) CatalogVisibility() (uint64, bool) {
	return 1, true
}

type stubTxnOperator struct {
	client.TxnOperator
	ws client.Workspace
}

func (*stubTxnOperator) SetFootPrints(int, bool) {}
func (op *stubTxnOperator) CloneSnapshotOp(timestamp.Timestamp) client.TxnOperator {
	return op
}
func (op *stubTxnOperator) GetWorkspace() client.Workspace {
	return op.ws
}
func (op *stubTxnOperator) CatalogReadStamp() (client.CatalogReadStamp, error) {
	return client.CatalogReadStamp{
		Workspace: op.ws,
		Snapshot:  timestamp.Timestamp{PhysicalTime: 10},
	}, nil
}

type commitFailExecWrapper struct {
	*backgroundExecTest
	commitErr *atomic.Pointer[error]
}

func (w *commitFailExecWrapper) Exec(ctx context.Context, sql string) error {
	if strings.EqualFold(strings.TrimSpace(sql), "commit;") {
		if p := w.commitErr.Load(); p != nil {
			return *p
		}
	}
	return w.backgroundExecTest.Exec(ctx, sql)
}

func TestCheckSubscriptionShowCoverageRetainsOperationalAndFinishErrors(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.GetTxnHandler().txnOp = &stubTxnOperator{
		ws: &stubTableCreationWorkspace{created: map[uint64]bool{201: true}},
	}

	var dbFn func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error)
	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			return dbFn(ctx, name, txn)
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	bh := &backgroundExecTest{}
	bh.init()
	var commitErr atomic.Pointer[error]
	wrapper := &commitFailExecWrapper{
		backgroundExecTest: bh,
		commitErr:          &commitErr,
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	// Operational Database lookup failure (including ErrNoDB) must not be masked as absence.
	dbFn = func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
		return nil, moerr.NewNoDB(ctx)
	}
	covered, err := checkSubscriptionShowCoverage(t.Context(), ses, "sub_db", "v1")
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB))
	require.False(t, covered)

	// Confirmed absence (OkExpectedEOB / ErrBadDB) returns (false, nil).
	dbFn = func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
		return nil, moerr.NewBadDB(ctx, name)
	}
	covered, err = checkSubscriptionShowCoverage(t.Context(), ses, "sub_db", "v1")
	require.NoError(t, err)
	require.False(t, covered)

	// finishTxn error on commit must propagate rather than being silently dropped.
	dbFn = func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
		return &stubNonSubDatabase{}, nil
	}
	var ce error = moerr.NewInternalErrorNoCtx("commit rpc failure")
	commitErr.Store(&ce)
	covered, err = checkSubscriptionShowCoverage(t.Context(), ses, "app", "v1")
	require.ErrorContains(t, err, "commit rpc failure")
	require.False(t, covered)
}

type stubLocalViewDatabase struct {
	engine.Database
	isSub bool
	relFn func(ctx context.Context, name string, proc any) (engine.Relation, error)
}

func (d *stubLocalViewDatabase) GetDatabaseId(context.Context) string { return "100" }
func (d *stubLocalViewDatabase) IsSubscription(context.Context) bool  { return d.isSub }
func (d *stubLocalViewDatabase) Relation(ctx context.Context, name string, proc any) (engine.Relation, error) {
	return d.relFn(ctx, name, proc)
}

type stubLocalViewRelation struct {
	engine.Relation
	tableID   uint64
	logicalID uint64
	tableDef  *plan.TableDef
}

func (r *stubLocalViewRelation) GetTableID(context.Context) uint64 { return r.tableID }
func (r *stubLocalViewRelation) GetTableDef(context.Context) *plan.TableDef {
	if r.tableDef != nil {
		return r.tableDef
	}
	return &plan.TableDef{TblId: r.tableID, LogicalId: r.logicalID}
}

func TestAdmitViewSurfaceShowAllowsUncommittedViewInUserTxn(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})
	ses.GetTxnHandler().txnOp = &stubTxnOperator{
		ws: &stubTableCreationWorkspace{created: map[uint64]bool{201: true}},
	}

	var dbLookupErr atomic.Pointer[error]
	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			if errPtr := dbLookupErr.Load(); errPtr != nil && *errPtr != nil {
				return nil, *errPtr
			}
			if name == "app" {
				return &stubLocalViewDatabase{
					relFn: func(ctx context.Context, relName string, _ any) (engine.Relation, error) {
						if relName == "v_uncommitted" {
							return &stubLocalViewRelation{tableID: 201}, nil
						}
						if relName == "v_revoked" {
							return &stubLocalViewRelation{tableID: 202}, nil
						}
						if relName == "v_dropped_in_auth" {
							return &stubLocalViewRelation{tableID: 203}, nil
						}
						return nil, moerr.NewNoSuchTable(ctx, name, relName)
					},
				}, nil
			}
			return nil, moerr.NewBadDB(ctx, name)
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	var allowDBPriv atomic.Bool
	var sawPointRelFilter atomic.Bool
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "__mo_visible_tables") {
				if strings.Contains(sql, "relname =") {
					sawPointRelFilter.Store(true)
				}
				mrs := &MysqlResultSet{}
				col := &MysqlColumn{}
				col.SetName("1")
				col.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(col)
				// Neither v_uncommitted nor v_revoked is visible in __mo_visible_tables.
				return mrs, nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_tables") {
				if strings.Contains(sql, "rel_id = 202") {
					return newSingleInt64ResultSet(1, true), nil
				}
				return newSingleInt64ResultSet(1, false), nil
			}
			if strings.Contains(sql, "FROM mo_catalog.mo_role_privs p JOIN __mo_active_roles") {
				return newSingleInt64ResultSet(1, allowDBPriv.Load()), nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	// 1. Caller has DB-level grant in an empty schema (no sibling tables) -> uncommitted view is admitted,
	//    and point SHOW uses target-filtered visibility SQL rather than whole-schema enumeration.
	allowDBPriv.Store(true)
	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	out, err := AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceShow, "app", "v_uncommitted", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	require.True(t, sawPointRelFilter.Load())

	// 2. Committed view whose privilege was revoked (present in mo_tables, absent from __mo_visible_tables)
	//    is denied even when the caller holds DB-level grants.
	out, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceShow, "app", "v_revoked", nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, out)

	// 2b. Committed view visible in older data snapshot T but dropped in newer auth snapshot A
	//     lacks workspace creation evidence (IsTableCreatedInTxn == false) and is denied.
	out, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceShow, "app", "v_dropped_in_auth", nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, out)

	// 3. Caller lacks DB-level grant -> uncommitted view is denied.
	allowDBPriv.Store(false)
	ctxDenied, epochDenied := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epochDenied.end()
	out, err = AdmitViewSurface(ctxDenied, ses, ViewAdmissionSurfaceShow, "app", "v_uncommitted", nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, out)

	// 4. Operational storage error (including ErrNoDB) in local-relation fallback is propagated, not swallowed as invisible.
	allowDBPriv.Store(true)
	var boom error = moerr.NewNoDB(t.Context())
	dbLookupErr.Store(&boom)
	out, err = AdmitViewSurface(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v_uncommitted", nil)
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoDB))
	require.Equal(t, ViewAdmissionDenied, out)
}

func TestAdmitViewSurfaceCaseSensitiveAndCandidateMismatchAndLargeWindow(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})
	ses.gSysVars.Set("lower_case_table_names", int64(0))
	ses.sesSysVars.Set("lower_case_table_names", int64(0))

	var windowQueries atomic.Int32
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "__mo_visible_tables") {
				if strings.Contains(sql, "AND relname = 'V1'") || strings.Contains(sql, "AND relname = 'v_0000'") {
					mrs := &MysqlResultSet{}
					colID := &MysqlColumn{}
					colID.SetName("rel_id")
					colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					colLogicalID := &MysqlColumn{}
					colLogicalID.SetName("rel_logical_id")
					colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					mrs.AddColumn(colID)
					mrs.AddColumn(colLogicalID)
					if strings.Contains(sql, "AND relname = 'v_0000'") {
						mrs.AddRow([]any{uint64(6000), uint64(6000)})
					} else {
						mrs.AddRow([]any{uint64(101), uint64(1010)})
					}
					return mrs, nil
				}
				if strings.Contains(sql, "AND relname IN (") {
					windowQueries.Add(1)
					mrs := &MysqlResultSet{}
					colName := &MysqlColumn{}
					colName.SetName("relname")
					colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
					colID := &MysqlColumn{}
					colID.SetName("rel_id")
					colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					colLogicalID := &MysqlColumn{}
					colLogicalID.SetName("rel_logical_id")
					colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					mrs.AddColumn(colName)
					mrs.AddColumn(colID)
					mrs.AddColumn(colLogicalID)
					mrs.AddRow([]any{"w3", uint64(5003), uint64(5003)})
					mrs.AddRow([]any{"w1", uint64(5001), uint64(5001)})
					mrs.AddRow([]any{"w2", uint64(5002), uint64(5002)})
					return mrs, nil
				}
				if strings.Contains(sql, "reldatabase = 'bigdb'") {
					mrs := &MysqlResultSet{}
					colName := &MysqlColumn{}
					colName.SetName("relname")
					colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
					colID := &MysqlColumn{}
					colID.SetName("rel_id")
					colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					colLogicalID := &MysqlColumn{}
					colLogicalID.SetName("rel_logical_id")
					colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
					mrs.AddColumn(colName)
					mrs.AddColumn(colID)
					mrs.AddColumn(colLogicalID)
					for i := 0; i <= viewMetadataEpochAdmissionMaxTables; i++ {
						mrs.AddRow([]any{fmt.Sprintf("v_%04d", i), uint64(6000 + i), uint64(6000 + i)})
					}
					return mrs, nil
				}
				if strings.Contains(sql, "reldatabase = 'baddecode'") {
					mrs := &MysqlResultSet{}
					colID := &MysqlColumn{}
					colID.SetName("rel_id")
					colID.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
					mrs.AddColumn(colID)
					mrs.AddRow([]any{"not-a-uint64"})
					return mrs, nil
				}
				mrs := &MysqlResultSet{}
				colName := &MysqlColumn{}
				colName.SetName("relname")
				colName.SetColumnType(defines.MYSQL_TYPE_VARCHAR)
				colID := &MysqlColumn{}
				colID.SetName("rel_id")
				colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				colLogicalID := &MysqlColumn{}
				colLogicalID.SetName("rel_logical_id")
				colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(colName)
				mrs.AddColumn(colID)
				mrs.AddColumn(colLogicalID)
				mrs.AddRow([]any{"V1", uint64(101), uint64(1010)})
				mrs.AddRow([]any{"v1", uint64(102), uint64(1020)})
				return mrs, nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	// 1. lower_case_table_names=0 preserves distinct identities for V1 (101) and v1 (102).
	out, err := AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "V1", 101, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v1", 102, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	// 2. Historical/mismatched candidate ID (999 != 101) without matching logical_id or own-DDL creation evidence is invisible.
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "V1", 999, &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}})
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionInvisible, out)

	// 3. Large schema (>4096 views) prefetches unordered actual candidates via IN (...) batching.
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "bigdb", "v_0000", 6000, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	// Trigger batchTooLarge on 2nd distinct target.
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "bigdb", "w3", 5003, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	require.NoError(t, epoch.prefetchInfoSchemaCandidates(ctx, ses, []plan2.ViewMetadataCandidate{
		{Database: "bigdb", Name: "w2"},
		{Database: "bigdb", Name: "w1"},
		{Database: "bigdb", Name: "w_absent"},
	}, currentProtocolVersion(ses.GetProc())))
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "bigdb", "w2", 5002, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "bigdb", "w1", 5001, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "bigdb", "w_absent", 5099, nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionInvisible, out)
	require.Equal(t, int32(2), windowQueries.Load())

	// 4. Identity decoding errors propagate instead of falling back to unverified identity.
	out, err = AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "baddecode", "v_err", 0, nil)
	require.Error(t, err)
	require.Equal(t, ViewAdmissionDenied, out)
}

func TestBuildPlanWithViewMetadataSwitchInstallsShowRequestForPreparedShowColumns(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()
	ses.SetAccountId(12)
	ses.SetTenantInfo(&TenantInfo{Tenant: "t1", TenantID: 12})
	ctx := defines.AttachAccountId(t.Context(), 12)
	ctx, epoch := beginAuthorizationEpoch(ctx, ses, nil)
	defer epoch.end()
	epoch.mu.Lock()
	epoch.viewModeSet = true
	epoch.viewMode = ViewMetadataModeDerived
	epoch.mu.Unlock()
	ses.GetTxnCompileCtx().SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses})

	prepShow := &tree.PrepareStmt{
		Name: "p_desc",
		Stmt: &tree.ShowColumns{
			Table: &tree.UnresolvedObjectName{NumParts: 2, Parts: [3]string{"v1", "app", ""}},
		},
	}
	var sawRequest bool
	_, err := buildPlanWithViewMetadataSwitch(ctx, ses, ses.GetTxnCompileCtx(), prepShow,
		func(buildCtx context.Context, _ FeSession, buildCompiler plan2.CompilerContext, _ tree.Statement) (*plan2.Plan, error) {
			sawRequest = plan2.HasViewMetadataRequest(buildCtx) && plan2.HasViewMetadataRequest(buildCompiler.GetContext())
			return &plan2.Plan{}, nil
		})
	require.NoError(t, err)
	require.True(t, sawRequest)
}

func TestAdmitViewSurfaceAllowsLogicalIdentityAcrossAlterReplacement(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})

	ses.GetTxnHandler().txnOp = &stubTxnOperator{}

	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			return &stubLocalViewDatabase{
				relFn: func(_ context.Context, _ string, _ any) (engine.Relation, error) {
					return &stubLocalViewRelation{tableID: 101, logicalID: 7777}, nil
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "__mo_visible_tables") {
				mrs := &MysqlResultSet{}
				colID := &MysqlColumn{}
				colID.SetName("rel_id")
				colID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				colLogicalID := &MysqlColumn{}
				colLogicalID.SetName("rel_logical_id")
				colLogicalID.SetColumnType(defines.MYSQL_TYPE_LONGLONG)
				mrs.AddColumn(colID)
				mrs.AddColumn(colLogicalID)
				mrs.AddRow([]any{uint64(202), uint64(7777)})
				return mrs, nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	out, err := AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "app", "v_altered", 101, &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}})
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
}

func TestAdmitViewSurfaceRejectsHistoricalLocalViewAuthorizedByReplacementSubscription(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})
	ses.GetTxnHandler().txnOp = &stubTxnOperator{}

	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			return &stubLocalViewDatabase{
				relFn: func(_ context.Context, _ string, _ any) (engine.Relation, error) {
					return &stubLocalViewRelation{tableID: 301, logicalID: 3010}, nil
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "__mo_visible_tables") {
				return &MysqlResultSet{}, nil
			}
			if strings.Contains(sql, "mo_catalog.mo_database") {
				return newSingleInt64ResultSet(1, true), nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx, epoch := beginAuthorizationEpoch(defines.AttachAccount(t.Context(), 12, 7, 9), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	out, err := AdmitViewSurfaceWithCandidate(ctx, ses, ViewAdmissionSurfaceInfoSchema, "shared_name", "v_local", 301, &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}})
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionInvisible, out)
}

func TestCandidateMatchesSubscriptionNamespaceEdges(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "r1",
		DefaultRoleID: 9,
	})

	subMeta := &plan.SubscriptionMeta{
		AccountId: 23,
		DbName:    "pub_db",
		SubName:   "sub1",
		Tables:    "*",
	}

	// Nil/uninitialized txn returns true safely.
	ok, err := candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.NoError(t, err)
	require.True(t, ok)

	ses.GetTxnHandler().txnOp = &stubTxnOperator{}
	var dbErr error
	var pubDBErr error
	var relErr error
	var isSub bool
	var relID uint64
	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			if name == "pub_db" {
				if pubDBErr != nil {
					return nil, pubDBErr
				}
				accID, accErr := defines.GetAccountId(ctx)
				if accErr != nil || accID != 23 {
					return nil, moerr.NewBadDB(ctx, name)
				}
				return &stubLocalViewDatabase{
					relFn: func(relCtx context.Context, _ string, _ any) (engine.Relation, error) {
						accID, accErr := defines.GetAccountId(relCtx)
						if accErr != nil || accID != 23 {
							return nil, moerr.NewNoSuchTable(relCtx, name, "v1")
						}
						if relErr != nil {
							return nil, relErr
						}
						return &stubLocalViewRelation{tableID: relID, logicalID: relID}, nil
					},
				}, nil
			}
			if dbErr != nil {
				return nil, dbErr
			}
			return &stubLocalViewDatabase{
				isSub: isSub,
				relFn: func(relCtx context.Context, _ string, _ any) (engine.Relation, error) {
					return nil, moerr.NewNoSuchTable(relCtx, name, "v1")
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	// BadDB -> false, nil
	dbErr = moerr.NewBadDB(t.Context(), "sub_db")
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.NoError(t, err)
	require.False(t, ok)

	// Unexpected DB error -> propagated
	dbErr = moerr.NewInternalErrorNoCtx("rpc down")
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.ErrorContains(t, err, "rpc down")
	require.False(t, ok)
	dbErr = nil

	// Missing subMeta with non-zero candidateID -> fail closed
	isSub = true
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, nil)
	require.NoError(t, err)
	require.False(t, ok)

	// Publisher BadDB -> false, nil
	pubDBErr = moerr.NewBadDB(t.Context(), "pub_db")
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.NoError(t, err)
	require.False(t, ok)

	// Publisher unexpected DB error -> propagated
	pubDBErr = moerr.NewInternalErrorNoCtx("pub rpc down")
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.ErrorContains(t, err, "pub rpc down")
	require.False(t, ok)
	pubDBErr = nil

	// Publisher missing table -> false, nil
	relErr = moerr.NewNoSuchTable(t.Context(), "pub_db", "v1")
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.NoError(t, err)
	require.False(t, ok)

	// Publisher mismatched relID -> false, nil
	relErr = nil
	relID = 20
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, nil, subMeta)
	require.NoError(t, err)
	require.False(t, ok)

	// Publisher matching relID under publisher account -> true, nil (even though alias dbMeta.Relation would fail)
	relID = 10
	ok, err = candidateMatchesSubscriptionNamespace(t.Context(), ses, "sub_db", "v1", 10, &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}}, subMeta)
	require.NoError(t, err)
	require.True(t, ok)
	_ = eng
}

func TestViewAdmissionSurfaceForStatement(t *testing.T) {
	require.Equal(t, ViewAdmissionSurfaceShow, viewAdmissionSurfaceForStatement(&tree.ShowColumns{}))
	require.Equal(t, ViewAdmissionSurfaceShow, viewAdmissionSurfaceForStatement(&tree.PrepareStmt{Stmt: &tree.ShowColumns{}}))
	require.Equal(t, ViewAdmissionSurfaceShow, viewAdmissionSurfaceForStatement(&tree.ExplainStmt{Statement: &tree.ShowColumns{}}))
	require.Equal(t, ViewAdmissionSurfaceQuery, viewAdmissionSurfaceForStatement(&tree.Merge{}))
	require.Equal(t, ViewAdmissionSurfaceQuery, viewAdmissionSurfaceForStatement(&tree.Select{}))
}

func TestBuildPlanWithAuthorizationValuesInsertRoutesDerivedMode(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "root",
		UserID:        0,
		DefaultRole:   accountAdminRoleName,
		DefaultRoleID: accountAdminRoleID,
	})
	ses.SetDatabaseName("app")
	ses.GetTxnHandler().txnOp = &stubTxnOperator{ws: &stubTableCreationWorkspace{}}

	sinkDef := &plan.TableDef{
		Name:      "sink",
		DbName:    "app",
		TblId:     101,
		TableType: "r",
		Cols: []*plan.ColDef{
			{
				Name: "a",
				Typ:  plan.Type{Id: int32(types.T_int32), Width: 32},
			},
		},
		Name2ColIndex: map[string]int32{"a": 0},
	}
	legacyViewDef := &plan.TableDef{
		Name:      "v",
		DbName:    "app",
		TblId:     102,
		LogicalId: 102,
		TableType: "v",
		Cols: []*plan.ColDef{
			{
				Name: "a",
				Typ:  plan.Type{Id: int32(types.T_int32), Width: 32},
			},
		},
		Name2ColIndex: map[string]int32{"a": 0},
		ViewSql:       &plan.ViewDef{View: `{"Stmt":"create view v as select 1 as a"}`},
	}

	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			return &stubLocalViewDatabase{
				relFn: func(_ context.Context, tbl string, _ any) (engine.Relation, error) {
					switch tbl {
					case "sink":
						return &stubLocalViewRelation{tableID: 101, logicalID: 101, tableDef: sinkDef}, nil
					case "v":
						return &stubLocalViewRelation{tableID: 102, logicalID: 102, tableDef: legacyViewDef}, nil
					default:
						return nil, moerr.NewNoSuchTable(ctx, name, tbl)
					}
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})
	ses.GetTxnHandler().storage = stubEng

	ctx := defines.AttachAccountId(t.Context(), 12)
	ctx, epoch := beginAuthorizationEpoch(ctx, ses, nil)
	defer epoch.end()
	epoch.mu.Lock()
	epoch.viewModeSet = true
	epoch.viewMode = ViewMetadataModeDerived
	epoch.mu.Unlock()

	tcc := ses.GetTxnCompileCtx()
	proc := testutil.NewProcess(t)
	proc.Ctx = ctx
	tcc.SetExecCtx(&ExecCtx{reqCtx: ctx, ses: ses, proc: proc})
	tcc.SetContext(ctx)

	stmt, err := mysql.ParseOne(ctx, "insert into app.sink values ((select a from app.v))", 1)
	require.NoError(t, err)
	defer stmt.Free()

	_, err = buildPlanWithAuthorization(ctx, ses, tcc, stmt, nil, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "LEGACY_CONTEXT_UNAVAILABLE")
}

func TestAdmitQuerySurfacePreservesTableAndViewGrants(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "reader",
		DefaultRoleID: 9,
	})
	ses.GetTxnHandler().txnOp = &stubTxnOperator{ws: &stubTableCreationWorkspace{}}

	tableDef := &plan.TableDef{Name: "t", DbName: "app", TblId: 101, TableType: "r"}
	viewDef := &plan.TableDef{Name: "v", DbName: "app", TblId: 102, TableType: "v"}
	var relLookups int
	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			return &stubLocalViewDatabase{
				relFn: func(_ context.Context, tbl string, _ any) (engine.Relation, error) {
					relLookups++
					switch tbl {
					case "t":
						return &stubLocalViewRelation{tableID: 101, tableDef: tableDef}, nil
					case "v":
						return &stubLocalViewRelation{tableID: 102, tableDef: viewDef}, nil
					default:
						return nil, moerr.NewNoSuchTable(ctx, name, tbl)
					}
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	var grantCheck func(sql string) bool
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "mo_user_grant") {
				return newSingleInt64ResultSet(1, true), nil
			}
			if grantCheck != nil && strings.Contains(sql, "mo_role_privs") && grantCheck(sql) {
				return newSingleInt64ResultSet(1, true), nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	ctx := defines.AttachAccount(t.Context(), 12, 7, 9)

	// 1. No privileges -> denied without probing catalog.
	out, err := admitQuerySurface(ctx, ses, "app", "v", nil)
	require.Equal(t, ViewAdmissionDenied, out)
	require.ErrorContains(t, err, "do not have privilege")
	require.Zero(t, relLookups)

	// 2. Wildcard SELECT ON TABLE app.* -> allows ordinary table app.t, rejects view app.v.
	grantCheck = func(sql string) bool {
		return strings.Contains(sql, `rp.obj_type = "table"`) && strings.Contains(sql, `"d.*"`) && strings.Contains(sql, `d.datname = 'app'`)
	}
	out, err = admitQuerySurface(ctx, ses, "app", "t", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	out, err = admitQuerySurface(ctx, ses, "app", "v", nil)
	require.Equal(t, ViewAdmissionDenied, out)
	require.ErrorContains(t, err, "do not have privilege")

	// 3. Exact SELECT ON TABLE app.v -> allows view app.v.
	grantCheck = func(sql string) bool {
		return strings.Contains(sql, `rp.obj_type = "table"`) && strings.Contains(sql, `"d.t"`) && strings.Contains(sql, `d.datname = 'app'`) && strings.Contains(sql, `t.relname = 'v'`)
	}
	out, err = admitQuerySurface(ctx, ses, "app", "v", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	// 4. SELECT ON TABLE app.t + SELECT ON VIEW app.v -> both admitted.
	grantCheck = func(sql string) bool {
		return (strings.Contains(sql, `rp.obj_type = "table"`) && strings.Contains(sql, `"d.t"`) && strings.Contains(sql, `d.datname = 'app'`) && strings.Contains(sql, `t.relname = 't'`)) ||
			(strings.Contains(sql, `rp.obj_type = "view"`) && strings.Contains(sql, `"d.t"`) && strings.Contains(sql, `d.datname = 'app'`) && strings.Contains(sql, `t.relname = 'v'`))
	}
	out, err = admitQuerySurface(ctx, ses, "app", "t", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	out, err = admitQuerySurface(ctx, ses, "app", "v", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	// 5. ALL ON TABLE app.t -> admitted.
	grantCheck = func(sql string) bool {
		return strings.Contains(sql, `rp.obj_type = "table"`) &&
			strings.Contains(sql, `"d.t"`) &&
			strings.Contains(sql, fmt.Sprintf("rp.privilege_id = %d", PrivilegeTypeTableAll)) &&
			strings.Contains(sql, `d.datname = 'app'`) &&
			strings.Contains(sql, `t.relname = 't'`)
	}
	out, err = admitQuerySurface(ctx, ses, "app", "t", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	// 6. OWNERSHIP ON TABLE app.t -> admitted.
	grantCheck = func(sql string) bool {
		return strings.Contains(sql, `rp.obj_type = "table"`) &&
			strings.Contains(sql, `"d.t"`) &&
			strings.Contains(sql, fmt.Sprintf("rp.privilege_id = %d", PrivilegeTypeTableOwnership)) &&
			strings.Contains(sql, `d.datname = 'app'`) &&
			strings.Contains(sql, `t.relname = 't'`)
	}
	out, err = admitQuerySurface(ctx, ses, "app", "t", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
}

func TestIsCatalogViewRelationAndAdmitQuerySurfaceEdges(t *testing.T) {
	ses, _, cleanup := setupViewModeEpochSession(t, 12)
	defer cleanup()
	ses.SetTenantInfo(&TenantInfo{
		Tenant:        "t1",
		TenantID:      12,
		User:          "u1",
		UserID:        7,
		DefaultRole:   "reader",
		DefaultRoleID: 9,
	})

	// Admin and information_schema short-circuit.
	out, err := admitQuerySurface(t.Context(), ses, "information_schema", "tables", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)

	ses.SetTenantInfo(&TenantInfo{Tenant: "t1", TenantID: 12, DefaultRole: accountAdminRoleName, DefaultRoleID: accountAdminRoleID})
	out, err = admitQuerySurface(t.Context(), ses, "app", "v", nil)
	require.NoError(t, err)
	require.Equal(t, ViewAdmissionAdmitted, out)
	ses.SetTenantInfo(&TenantInfo{Tenant: "t1", TenantID: 12, User: "u1", UserID: 7, DefaultRole: "reader", DefaultRoleID: 9})

	// Cancelled context on isCatalogViewRelation.
	cancelCtx, cancel := context.WithCancel(t.Context())
	cancel()
	isView, err := isCatalogViewRelation(cancelCtx, ses, "app", "v", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, isView)

	// Nil/uninitialized txn returns false, nil.
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", nil)
	require.NoError(t, err)
	require.False(t, isView)

	ses.GetTxnHandler().txnOp = &stubTxnOperator{ws: &stubTableCreationWorkspace{}}
	var dbErr, pubDBErr, relErr error
	var isSub bool
	var relType string
	stubEng := &stubSubscriptionEngine{
		dbFn: func(ctx context.Context, name string, txn client.TxnOperator) (engine.Database, error) {
			if name == "pub_db" {
				if pubDBErr != nil {
					return nil, pubDBErr
				}
				return &stubLocalViewDatabase{
					relFn: func(_ context.Context, tbl string, _ any) (engine.Relation, error) {
						if relErr != nil {
							return nil, relErr
						}
						return &stubLocalViewRelation{tableID: 201, tableDef: &plan.TableDef{Name: tbl, TableType: relType}}, nil
					},
				}, nil
			}
			if dbErr != nil {
				return nil, dbErr
			}
			return &stubLocalViewDatabase{
				isSub: isSub,
				relFn: func(_ context.Context, tbl string, _ any) (engine.Relation, error) {
					if relErr != nil {
						return nil, relErr
					}
					return &stubLocalViewRelation{tableID: 101, tableDef: &plan.TableDef{Name: tbl, TableType: relType}}, nil
				},
			}, nil
		},
	}
	setPu(ses.GetService(), &config.ParameterUnit{StorageEngine: stubEng})

	// BadDB -> false, nil; unexpected DB error -> propagated.
	dbErr = moerr.NewBadDB(t.Context(), "app")
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", nil)
	require.NoError(t, err)
	require.False(t, isView)

	dbErr = moerr.NewInternalErrorNoCtx("db rpc err")
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", nil)
	require.ErrorContains(t, err, "db rpc err")
	require.False(t, isView)
	dbErr = nil

	// Missing relation -> false, nil; unexpected rel error -> propagated.
	relErr = moerr.NewNoSuchTable(t.Context(), "app", "v")
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", nil)
	require.NoError(t, err)
	require.False(t, isView)

	relErr = moerr.NewInternalErrorNoCtx("rel rpc err")
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", nil)
	require.ErrorContains(t, err, "rel rpc err")
	require.False(t, isView)
	relErr = nil

	// Local view vs ordinary table with snapshot.
	relType = "v"
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "v", &plan.Snapshot{TS: &timestamp.Timestamp{PhysicalTime: 50}})
	require.NoError(t, err)
	require.True(t, isView)

	relType = "r"
	isView, err = isCatalogViewRelation(t.Context(), ses, "app", "t", nil)
	require.NoError(t, err)
	require.False(t, isView)

	// Subscription DB: resolves publisher relation type.
	isSub = true
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			if strings.Contains(sql, "FROM mo_catalog.mo_subs") {
				mrs := &MysqlResultSet{}
				for _, colName := range []string{"sub_account_id", "sub_name", "sub_time", "update_time", "pub_account_id", "pub_account_name", "pub_name", "pub_database", "pub_tables", "pub_comment", "status"} {
					col := &MysqlColumn{}
					col.SetName(colName)
					mrs.AddColumn(col)
				}
				mrs.AddRow([]any{int32(12), "sub_db", "2026-01-01", "2026-01-01", int32(23), "pub_acc", "pub1", "pub_db", "*", "", int8(0)})
				return mrs, nil
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stub := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stub.Reset()

	subCtx := defines.AttachAccount(t.Context(), 12, 7, 9)
	relType = "v"
	isView, err = isCatalogViewRelation(subCtx, ses, "sub_db", "v", nil)
	require.NoError(t, err)
	require.False(t, isView)

	pubDBErr = moerr.NewBadDB(subCtx, "pub_db")
	isView, err = isCatalogViewRelation(subCtx, ses, "sub_db", "v", nil)
	require.NoError(t, err)
	require.False(t, isView)
	pubDBErr = nil
}
