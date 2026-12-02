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
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/stretchr/testify/require"
)

func TestMigrationPrincipalGuard(t *testing.T) {
	role := &TenantInfo{TenantID: 7, UserID: 8, DefaultRoleID: 9, DefaultRole: "reader"}
	for _, tc := range []struct {
		name      string
		tenant    *TenantInfo
		principal *query.MigrateSessionPrincipal
		ok        bool
	}{
		{"same", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 8, PrimaryRoleID: 9, PrimaryRoleName: "reader"}, true},
		{"zero-ids", &TenantInfo{DefaultRole: moAdminRoleName}, &query.MigrateSessionPrincipal{PrimaryRoleName: moAdminRoleName}, true},
		{"account-user-only", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 8}, false},
		{"role-id", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 8, PrimaryRoleID: 10, PrimaryRoleName: "reader"}, false},
		{"role-name", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 8, PrimaryRoleID: 9, PrimaryRoleName: "other"}, false},
		{"secondary-roles", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 8, PrimaryRoleID: 9, PrimaryRoleName: "reader", AllSecondaryRoles: true}, false},
		{"missing-proof", &TenantInfo{}, nil, false},
		{"missing-auth", nil, &query.MigrateSessionPrincipal{PrimaryRoleName: "reader"}, false},
		{"account", role, &query.MigrateSessionPrincipal{AccountID: 10, UserID: 8, PrimaryRoleID: 9, PrimaryRoleName: "reader"}, false},
		{"reused-name", role, &query.MigrateSessionPrincipal{AccountID: 7, UserID: 10, PrimaryRoleID: 9, PrimaryRoleName: "reader"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ses := newTestSession(t, gomock.NewController(t))
			ses.SetTenantInfo(tc.tenant)
			req := &query.MigrateConnToRequest{Principal: tc.principal, VerifyPrincipalOnly: true, LastInsertIDExported: true, LastInsertID: 99, FoundRows: 99, DB: "must_not_import"}
			err := Migrate(context.Background(), ses, req)
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
			}
			if !tc.ok {
				req.VerifyPrincipalOnly = false
				err = Migrate(context.Background(), ses, req)
				require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
			}
			require.Empty(t, ses.GetDatabaseName())
			require.Zero(t, ses.GetLastInsertID())
			require.Zero(t, ses.GetLastFoundRows())
		})
	}
}

func TestMigrationPrincipalPreflightPreservesOnce(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)
	tenant := ses.GetTenantInfo()
	tenant.SetUseSecondaryRole(true)
	principal := &query.MigrateSessionPrincipal{
		AccountID: sysAccountID, UserID: rootID, PrimaryRoleID: moAdminRoleID,
		PrimaryRoleName: moAdminRoleName, AllSecondaryRoles: true,
	}
	req := &query.MigrateConnToRequest{Principal: principal, VerifyPrincipalOnly: true, LastInsertIDExported: true}
	for i := 0; i < 2; i++ {
		require.NoError(t, rt.migrateConnectionTo(context.Background(), req))
	}
	require.Nil(t, rt.mc.migrateErr)
	ran := false
	rt.mc.migrateOnce.Do(func() { ran = true })
	require.True(t, ran, "preflight cannot consume final import")
	bad := *principal
	bad.PrimaryRoleID++
	req.Principal = &bad
	req.VerifyPrincipalOnly = false
	require.Error(t, rt.migrateConnectionTo(context.Background(), req), "consumed once cannot bypass identity guard")
	req.Principal = principal
	req.VerifyPrincipalOnly = true
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, rt.migrateConnectionTo(ctx, req), context.Canceled)
	require.NoError(t, rt.migrateConnectionTo(context.Background(), req), "canceled preflight permits retry")
	exported := &query.MigrateConnFromResponse{}
	err := rt.migrateConnectionFromActionWithContext(t.Context(), query.MigrateConnFromAction_MigrateConnFromUnspecified, exported)
	require.True(t, moerr.IsMoErrCode(err, moerr.OkExpectedNotSafeToStartTransfer))
	require.Nil(t, exported.Principal)
	require.NoError(t, rt.migrateConnectionFrom(exported))
	require.Equal(t, principal, exported.Principal)
	exported.Principal.UserID++
	require.Equal(t, principal.UserID, ses.GetTenantInfo().GetUserID(), "response owns scalar copy")
	ses.SetTenantInfo(nil)
	require.Error(t, rt.migrateConnectionFrom(&query.MigrateConnFromResponse{}))
}

func TestMigrationPrincipalLeaseCancellation(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	rt := &Routine{mc: newMigrateController()}
	rt.setSession(ses)
	principal := ses.GetTenantInfo().migrationPrincipal()
	req := &query.MigrateConnToRequest{Principal: &principal, VerifyPrincipalOnly: true}
	waited := make(chan struct{})
	rt.mc.operationWaitHook = func() { close(waited) }
	require.True(t, rt.mc.beginOperation())
	released := false
	defer func() {
		if !released {
			rt.mc.endOperation()
		}
	}()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- rt.migrateConnectionTo(ctx, req) }()
	<-waited
	cancel()
	require.ErrorIs(t, <-result, context.Canceled)
	rt.mc.endOperation()
	released = true
	rt.mc.operationWaitHook = nil
	require.NoError(t, rt.migrateConnectionTo(t.Context(), req))
	ran := false
	rt.mc.migrateOnce.Do(func() { ran = true })
	require.True(t, ran)
}
