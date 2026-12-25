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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
)

func TestAuthenticationRequestRejectedClassification(t *testing.T) {
	require.True(t, isAuthenticationRequestRejected(moerr.NewBadDBNoCtx("missing")))
	require.True(t, isAuthenticationRequestRejected(
		fmt.Errorf("wrapped: %w", moerr.NewBadDBNoCtx("missing"))))
	require.True(t, isAuthenticationRequestRejected(markAuthenticationRequestRejected(
		moerr.NewInternalErrorNoCtx("the account is not allowed to subscribe the publication"))))
	require.False(t, isAuthenticationRequestRejected(moerr.NewInternalErrorNoCtx("storage failure")))
	require.False(t, isAuthenticationRequestRejected(context.DeadlineExceeded))
}

func newRefreshAuthTenantResult(rows ...[]interface{}) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, col := range []struct {
		name string
		typ  defines.MysqlType
	}{
		{"account_id", defines.MYSQL_TYPE_LONGLONG},
		{"account_name", defines.MYSQL_TYPE_VARCHAR},
		{"status", defines.MYSQL_TYPE_VARCHAR},
		{"version", defines.MYSQL_TYPE_LONGLONG},
		{"suspended_time", defines.MYSQL_TYPE_VARCHAR},
		{"create_version", defines.MYSQL_TYPE_VARCHAR},
	} {
		column := &MysqlColumn{}
		column.SetName(col.name)
		column.SetColumnType(col.typ)
		mrs.AddColumn(column)
	}
	for _, row := range rows {
		mrs.AddRow(row)
	}
	return mrs
}

func newRefreshAuthLockResult(status string, attempts uint64) *MysqlResultSet {
	mrs := &MysqlResultSet{}
	for _, col := range []struct {
		name string
		typ  defines.MysqlType
	}{
		{"status", defines.MYSQL_TYPE_VARCHAR},
		{"login_attempts", defines.MYSQL_TYPE_LONGLONG},
		{"lock_time", defines.MYSQL_TYPE_VARCHAR},
	} {
		column := &MysqlColumn{}
		column.SetName(col.name)
		column.SetColumnType(col.typ)
		mrs.AddColumn(column)
	}
	mrs.AddRow([]interface{}{status, attempts, ""})
	return mrs
}

func TestRoutineRefreshSessionAuthRevalidatesCurrentCatalog(t *testing.T) {
	ctrl := gomock.NewController(t)
	oldSession := newTestSession(t, ctrl)
	protocol, ok := oldSession.GetResponser().MysqlRrWr().(*MysqlProtocolImpl)
	require.True(t, ok)
	protocol.SV.SkipCheckUser = false
	protocol.SetU32(CONNID, 4321)

	const (
		tenantID     = int64(42)
		tenantName   = "refresh_acct"
		alice        = "alice"
		bob          = "bob"
		aliceID      = int64(7)
		bobID        = int64(8)
		analystRole  = int64(10)
		adminRole    = int64(11)
		oldPassword  = "old-secret"
		newPassword  = "new-secret"
		oldSaltValue = "01234567890123456789"
	)
	oldSession.SetTenantInfo(&TenantInfo{
		Tenant:        tenantName,
		User:          alice,
		DefaultRole:   "analyst",
		TenantID:      uint32(tenantID),
		UserID:        uint32(aliceID),
		DefaultRoleID: uint32(analystRole),
	})
	oldSession.SetAccountId(uint32(tenantID))
	oldSession.SetDatabaseName("old_db")
	protocol.SetSalt([]byte(oldSaltValue))
	protocol.SetUserName(tenantName + ":" + alice)

	rm, err := NewRoutineManager(context.Background(), "")
	require.NoError(t, err)
	t.Cleanup(rm.cancelCtx)
	rm.sessionManager = queryservice.NewSessionManager()
	parameters := &config.FrontendParameters{}
	parameters.SetDefaultValues()
	routine := NewRoutine(context.Background(), protocol, parameters)
	oldSession.setRoutineManager(rm)
	oldSession.setRoutine(routine)
	routine.setSession(oldSession)
	rm.sessionManager.AddSession(oldSession)
	connID := protocol.GetU32(CONNID)
	conn := &Conn{}
	require.NoError(t, rm.setRoutine(conn, connID, routine))
	rm.accountRoutine.recordRoutine(tenantID, routine, 1)
	t.Cleanup(func() {
		if current := routine.getSession(); current != nil {
			rm.sessionManager.RemoveSession(current)
			current.Close()
		}
		routine.cancelRoutineFunc()
		rm.accountRoutine.deleteRoutine(tenantID, routine)
	})

	GSysVarsMgr.Lock()
	previousGlobalVars, hadGlobalVars := GSysVarsMgr.accountsGlobalSysVarsMap[uint32(tenantID)]
	delete(GSysVarsMgr.accountsGlobalSysVarsMap, uint32(tenantID))
	GSysVarsMgr.Unlock()
	t.Cleanup(func() {
		GSysVarsMgr.Lock()
		defer GSysVarsMgr.Unlock()
		if hadGlobalVars {
			GSysVarsMgr.accountsGlobalSysVarsMap[uint32(tenantID)] = previousGlobalVars
		} else {
			delete(GSysVarsMgr.accountsGlobalSysVarsMap, uint32(tenantID))
		}
	})

	eng := &protectedPolicyTargetEngine{}
	eng.frontier.PhysicalTime = 120
	pu := getPu(oldSession.GetService())
	previousEngine := pu.StorageEngine
	pu.StorageEngine = eng
	t.Cleanup(func() { pu.StorageEngine = previousEngine })

	bh := &backgroundExecTest{}
	bh.init()
	bgStub := gostub.StubFunc(&NewBackgroundExec, bh)
	t.Cleanup(bgStub.Reset)
	variableReads := 0
	exeStub := gostub.Stub(&ExeSqlInBgSes, func(context.Context, BackgroundExec, string) ([]ExecResult, error) {
		// A second read would observe different committed defaults.
		variableReads++
		autocommit, zone := "0", "+08:00"
		if variableReads > 1 {
			autocommit, zone = "1", "+00:00"
		}
		return []ExecResult{newMrsForGlobalSystemVariables([][]interface{}{
			{ValidnodeChecking, "0"},
			{"autocommit", autocommit},
			{"time_zone", zone},
			{"max_allowed_packet", "8192"},
			{DefaultPasswordLifetime, "0"},
		})}, nil
	})
	t.Cleanup(exeStub.Reset)

	tenantSQL, err := getSqlForCheckTenant(context.Background(), tenantName)
	require.NoError(t, err)
	alicePasswordSQL, err := getSqlForPasswordOfUser(context.Background(), alice)
	require.NoError(t, err)
	bobPasswordSQL, err := getSqlForPasswordOfUser(context.Background(), bob)
	require.NoError(t, err)
	analystRoleSQL := getSqlForRoleNameOfRoleId(analystRole)
	adminRoleSQL := getSqlForRoleNameOfRoleId(adminRole)
	aliceLockSQL := getLockInfoOfUserSql(alice)
	bobLockSQL := getLockInfoOfUserSql(bob)

	setTenantStatus := func(status string) {
		bh.sql2result[tenantSQL] = newRefreshAuthTenantResult([]interface{}{
			tenantID, tenantName, status, uint64(3), "", "0.0.0",
		})
	}
	setPassword := func(sql string, userID, roleID int64, password string) {
		bh.sql2result[sql] = newMrsForPasswordOfUser([][]interface{}{
			{userID, HashPassWord(password), roleID},
		})
	}
	setTenantStatus("open")
	setPassword(alicePasswordSQL, aliceID, analystRole, oldPassword)
	setPassword(bobPasswordSQL, bobID, analystRole, oldPassword)
	bh.sql2result[analystRoleSQL] = newMrsForRoleName([][]interface{}{{"analyst"}})
	bh.sql2result[adminRoleSQL] = newMrsForRoleName([][]interface{}{{"admin_role"}})
	bh.sql2result[aliceLockSQL] = newRefreshAuthLockResult("unlock", 0)
	bh.sql2result[bobLockSQL] = newRefreshAuthLockResult("unlock", 0)

	// A new connection must order its first read just like a cached checkout.
	salt := []byte(oldSaltValue)
	_, err = oldSession.AuthenticateUser(t.Context(), tenantName+":"+alice, "",
		mysqlNativePasswordResponse([]byte(oldPassword), salt), salt, CheckPassword)
	require.NoError(t, err)
	require.Equal(t, eng.frontier, eng.waited, "fresh login must wait for committed defaults")
	require.Equal(t, 1, variableReads)
	require.Equal(t, int8(0), oldSession.GetSessionSysVars().Get("autocommit"))
	eng.frontier.PhysicalTime++
	variableReads = 0

	refresh := func(user, password string) (*query.RefreshSessionAuthResponse, error) {
		salt := []byte("abcdefghijabcdefghij")
		req := &query.RefreshSessionAuthRequest{
			ConnID:        connID,
			UserInput:     tenantName + ":" + user,
			AuthResponse:  mysqlNativePasswordResponse([]byte(password), salt),
			Salt:          append([]byte(nil), salt...),
			ClientAddress: "127.0.0.1:3306",
		}
		resp := &query.RefreshSessionAuthResponse{}
		return resp, rm.RefreshSessionAuthWithContext(context.Background(), req, resp)
	}
	assertSession := func(ses *Session, user, role string) {
		t.Helper()
		tenant := ses.GetTenantInfo()
		require.NotNil(t, tenant)
		require.Equal(t, tenantName, tenant.GetTenant())
		require.Equal(t, user, tenant.GetUser())
		require.Equal(t, role, tenant.GetDefaultRole())
		require.Equal(t, uint32(tenantID), ses.GetAccountId())
	}

	resp, err := refresh(alice, oldPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	require.Equal(t, eng.frontier, eng.waited, "cached login must wait for committed defaults")
	aliceSession := routine.getSession()
	require.NotSame(t, oldSession, aliceSession)
	assertSession(aliceSession, alice, "analyst")
	require.Equal(t, 1, variableReads)
	require.Equal(t, int64(8192), protocol.tcpConn.allowedPacketSize.Load())
	require.Equal(t, int8(0), aliceSession.GetSessionSysVars().Get("autocommit"))
	require.Equal(t, "+08:00", aliceSession.GetSessionSysVars().Get("time_zone"))
	require.True(t, aliceSession.GetTxnHandler().InMultiStmtTransactionMode())
	require.Zero(t, aliceSession.GetTxnHandler().GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
	_, offset := time.Unix(0, 0).In(aliceSession.GetTimeZone()).Zone()
	require.Equal(t, 8*60*60, offset)

	// Same password, different user: CN reauthentication resolves the new
	// principal from the catalog rather than trusting the old session.
	resp, err = refresh(bob, oldPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	bobSession := routine.getSession()
	require.NotSame(t, aliceSession, bobSession)
	assertSession(bobSession, bob, "analyst")

	// Password change invalidates the old credential and accepts the new one.
	setPassword(alicePasswordSQL, aliceID, analystRole, newPassword)
	resp, err = refresh(alice, oldPassword)
	require.ErrorContains(t, err, "check password failed")
	require.False(t, resp.Success)
	require.Same(t, bobSession, routine.getSession())
	resp, err = refresh(alice, newPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	aliceSession = routine.getSession()
	assertSession(aliceSession, alice, "analyst")

	// Default role changes are re-resolved on every refresh.
	setPassword(alicePasswordSQL, aliceID, adminRole, newPassword)
	resp, err = refresh(alice, newPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	bobSession = routine.getSession()
	require.NotSame(t, aliceSession, bobSession)
	assertSession(bobSession, alice, "admin_role")

	// A deleted/revoked role rejects the refresh and preserves the session.
	bh.sql2result[adminRoleSQL] = newMrsForRoleName(nil)
	resp, err = refresh(alice, newPassword)
	require.ErrorContains(t, err, "get the default role")
	require.False(t, resp.Success)
	require.Same(t, bobSession, routine.getSession())
	bh.sql2result[adminRoleSQL] = newMrsForRoleName([][]interface{}{{"admin_role"}})

	// Account status changes are observed: restricted is applied, suspended
	// rejects without replacing the live session, and open clears it.
	setTenantStatus("restricted")
	resp, err = refresh(alice, newPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	restrictedSession := routine.getSession()
	require.NotSame(t, bobSession, restrictedSession)
	require.True(t, routine.isRestricted())

	setTenantStatus("suspend")
	resp, err = refresh(alice, newPassword)
	require.ErrorContains(t, err, "suspended")
	require.False(t, resp.Success)
	require.Same(t, restrictedSession, routine.getSession())
	require.True(t, routine.isRestricted())

	setTenantStatus("open")
	resp, err = refresh(alice, newPassword)
	require.NoError(t, err)
	require.True(t, resp.Success)
	require.False(t, routine.isRestricted())
	assertSession(routine.getSession(), alice, "admin_role")
}
