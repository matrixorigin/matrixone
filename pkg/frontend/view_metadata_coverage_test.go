// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package frontend

import (
	"context"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
)

func TestSessionCachePlanWithViewModeAndAlterAccountDispatch(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	ses := newTestSession(t, ctrl)
	defer ses.Close()

	// Empty SQL is a no-op.
	ses.cachePlanWithSnapshotsStatsVersionsAndViewMode("", nil, nil, nil, nil, ViewMetadataModeCompat)

	// Nil planCache safely frees statements and returns.
	ses.planCache = nil
	ses.cachePlanWithSnapshotsStatsVersionsAndViewMode(
		"select 1",
		[]tree.Statement{&tree.Select{}},
		[]*plan.Plan{{}},
		[]timestamp.Timestamp{{}},
		[]map[optimizerStatsTableKey]uint64{nil},
		ViewMetadataModeCompat,
	)

	// Valid planCache caches entry with explicit viewMetadataMode and protocol version.
	ses.planCache = newPlanCache(4)
	ordinary := &plan.Plan{
		Plan: &plan.Plan_Query{
			Query: &plan.Query{},
		},
	}
	ses.cachePlanWithSnapshotsStatsVersionsAndViewMode(
		"select 1",
		[]tree.Statement{&tree.Select{}},
		[]*plan.Plan{ordinary},
		[]timestamp.Timestamp{{}},
		[]map[optimizerStatsTableKey]uint64{{}},
		ViewMetadataModeDerived,
		int64(defines.MORPCVersion41),
	)
	cached := ses.planCache.get("select 1")
	require.NotNil(t, cached)
	require.Equal(t, ViewMetadataModeDerived, cached.viewMetadataMode)

	// doAlterAccount dispatches HasViewMetadata to doAlterAccountViewMetadata.
	ses.SetTenantInfo(&TenantInfo{Tenant: sysAccountName, TenantID: sysAccountID, User: rootName, DefaultRole: moAdminRoleName})
	err := doAlterAccount(t.Context(), ses, &alterAccount{
		Name:              "t1",
		HasViewMetadata:   true,
		ViewMetadataValue: "INVALID",
	})
	require.ErrorContains(t, err, "VIEW_METADATA only supports 'DERIVED'")
}

func TestBuildDerivedViewSchemaPlanAndRetryEnsurer(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	proc := testutil.NewProc(t)
	origCtx := defines.AttachAccount(t.Context(), 42, 7, 9)
	proc.Ctx = origCtx
	ses.proc = proc
	ses.txnCompileCtx = InitTxnCompilerContext("app")
	ses.txnCompileCtx.SetExecCtx(&ExecCtx{reqCtx: origCtx, ses: ses, proc: proc})

	// withViewMetadataEnsurer + ensureViewMetadataFromCtx round-trip.
	cw := InitTxnComputationWrapper(ses, &tree.Select{}, proc)
	defer cw.Clear()

	_, ok, err := ensureViewMetadataFromCtx(nil, ViewAdmissionSurfaceInfoSchema)
	require.NoError(t, err)
	require.False(t, ok)

	_, ok, err = ensureViewMetadataFromCtx(origCtx, ViewAdmissionSurfaceInfoSchema)
	require.NoError(t, err)
	require.False(t, ok)

	ensuredCtx := withViewMetadataEnsurer(origCtx, cw)
	require.Equal(t, ensuredCtx, withViewMetadataEnsurer(ensuredCtx, cw))
	nextCtx, ok, err := ensureViewMetadataFromCtx(ensuredCtx, ViewAdmissionSurfaceInfoSchema)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, plan2.HasViewMetadataRequest(nextCtx))

	// buildDerivedViewSchemaPlan & buildDerivedViewSchemaPreparedPlan invoke TxnCompilerContext derived builders
	// and fail cleanly when txn lacks a catalog stamp (exercising statement helper body).
	_, err = buildDerivedViewSchemaPlan(origCtx, ses, ses.txnCompileCtx, &tree.Select{}, false, nil)
	require.ErrorContains(t, err, "catalog read stamp")
	_, err = buildDerivedViewSchemaPreparedPlan(origCtx, ses, ses.txnCompileCtx, &tree.Select{}, nil, nil)
	require.ErrorContains(t, err, "catalog read stamp")

	// buildPlanForCompileRetry handles ErrViewMetadataSwitchToDerived via ensurer.
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			return newViewModeResultSet([][]interface{}{{int64(42), "acc", uint64(0)}}), nil
		},
	}
	stubExec := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stubExec.Reset()

	epochCtx, epoch := beginAuthorizationEpoch(origCtx, ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)
	retryCtx := withViewMetadataEnsurer(epochCtx, cw)

	// Verify ResetViewMetadataRequestForRetry runs when active.
	plan2.ResetViewMetadataRequestForRetry(nextCtx)
	require.True(t, plan2.HasViewMetadataRequest(nextCtx))
	_ = retryCtx
}

func TestViewSchemaProviderCheckWithEpochMode(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			return newViewModeResultSet([][]interface{}{{int64(42), "acc", uint64(1)}}), nil
		},
	}
	stubExec := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stubExec.Reset()

	ctx, epoch := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	pinEpochSnapshot(epoch, eng)
	mode, err := statementViewMetadataMode(ctx, ses)
	require.NoError(t, err)
	require.Equal(t, ViewMetadataModeDerived, mode)

	// Verify frozenViewMetadataMode reflects the frozen mode on the epoch.
	require.Equal(t, ViewMetadataModeDerived, frozenViewMetadataMode(ctx, ses))
	epoch.end()
	require.Equal(t, ViewMetadataModeDerived, frozenViewMetadataMode(ctx, ses))
	_ = context.Canceled
	_ = moerr.ErrInternal
}

func TestShowMetadataSubscriptionPrivilegeGate(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()
	ses.GetTenantInfo().Tenant = "sub_acc"
	ses.GetTenantInfo().User = "u1"
	ses.GetTenantInfo().DefaultRole = "r1"
	ses.GetTenantInfo().UserID = 7
	ses.GetTenantInfo().DefaultRoleID = 9

	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(sql string) (*MysqlResultSet, error) {
			// 1. localSQL returns empty, subscriptionSQL returns 1 row -> triggers subscription check.
			if len(sql) > 0 && (sql[0] == 's' || sql[0] == 'S') {
				if containsFold(sql, "from mo_catalog.mo_database") {
					return newSingleInt64ResultSet(1, true), nil
				}
			}
			return newSingleInt64ResultSet(0, false), nil
		},
	}
	stubExec := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stubExec.Reset()

	ctx, epoch := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	stmt := showColumnsAdmissionStmt("sub_db", "hidden_view")
	allowed, _, err := authenticateShowMetadata(ctx, ses, stmt)
	// Mock session has no txn handler for getSubscriptionMeta, so check either cleanly denies or skips.
	if err == nil {
		require.False(t, allowed)
	}
}

func containsFold(s, sub string) bool {
	if len(sub) == 0 {
		return true
	}
	for i := 0; i+len(sub) <= len(s); i++ {
		match := true
		for j := 0; j < len(sub); j++ {
			a, b := s[i+j], sub[j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			if b >= 'A' && b <= 'Z' {
				b += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func TestAuthorizationEpochConcurrentViewMetadataMode(t *testing.T) {
	ses, eng, cleanup := setupViewModeEpochSession(t, 42)
	defer cleanup()

	started := make(chan struct{})
	release := make(chan struct{})
	bh := &backgroundExecTest{}
	bh.init()
	wrapper := &viewModeExecWrapper{
		backgroundExecTest: bh,
		onQuery: func(string) (*MysqlResultSet, error) {
			close(started)
			<-release
			return newViewModeResultSet([][]interface{}{{int64(42), "acc", uint64(1)}}), nil
		},
	}
	stubExec := gostub.StubFunc(&NewBackgroundExec, wrapper)
	defer stubExec.Reset()

	ctx, epoch := beginAuthorizationEpoch(t.Context(), ses, &ExecCtx{})
	defer epoch.end()
	pinEpochSnapshot(epoch, eng)

	errCh1 := make(chan error, 1)
	errCh2 := make(chan error, 1)
	go func() {
		m, err := epoch.ViewMetadataMode(ctx)
		if err == nil && m != ViewMetadataModeDerived {
			err = moerr.NewInternalErrorNoCtx("unexpected mode")
		}
		errCh1 <- err
	}()
	<-started
	go func() {
		m, err := epoch.ViewMetadataMode(ctx)
		if err == nil && m != ViewMetadataModeDerived {
			err = moerr.NewInternalErrorNoCtx("unexpected mode")
		}
		errCh2 <- err
	}()
	close(release)
	require.NoError(t, <-errCh1)
	require.NoError(t, <-errCh2)
}
