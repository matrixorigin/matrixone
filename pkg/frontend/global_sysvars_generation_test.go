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
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/prashantv/gostub"
	"github.com/stretchr/testify/require"
)

func TestGlobalSysVarsRefreshDoesNotOverwriteConcurrentSet(t *testing.T) {
	ctrl := gomock.NewController(t)
	ses := newSes(ctrl)
	accountID := ses.GetTenantInfo().GetTenantID()

	globalVars := &SystemVariables{
		mp: map[string]interface{}{
			PasswordHistory: int64(5),
		},
	}
	ses.gSysVars = globalVars
	mgr := &GlobalSysVarsMgr{
		accountsGlobalSysVarsMap: map[uint32]*SystemVariables{
			accountID: globalVars,
		},
	}

	refreshCaptured := make(chan struct{})
	releaseRefresh := make(chan struct{})
	var releaseOnce sync.Once

	staleSnapshot := newMrsForGlobalSystemVariables([][]interface{}{
		{PasswordHistory, "5"},
	})
	execStub := gostub.Stub(&ExeSqlInBgSes, func(
		ctx context.Context,
		_ BackgroundExec,
		_ string,
	) ([]ExecResult, error) {
		close(refreshCaptured)
		select {
		case <-releaseRefresh:
			return []ExecResult{staleSnapshot}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	t.Cleanup(execStub.Reset)

	stubGlobalSysVarPersistence(t, sysVarSet{PasswordHistory, int64(0)})

	refreshResult := make(chan error, 1)
	refreshDone := make(chan struct{})
	t.Cleanup(func() {
		releaseOnce.Do(func() {
			close(releaseRefresh)
		})
		select {
		case <-refreshDone:
		case <-time.After(5 * time.Second):
			t.Error("refresh goroutine did not exit")
		}
	})
	go func() {
		defer close(refreshDone)
		_, err := mgr.Get(accountID, ses, context.Background(), nil)
		refreshResult <- err
	}()

	select {
	case <-refreshCaptured:
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not capture the stale snapshot")
	}

	require.NoError(t, ses.SetGlobalSysVar(context.Background(), PasswordHistory, int64(0)))
	releaseOnce.Do(func() {
		close(releaseRefresh)
	})

	select {
	case err := <-refreshResult:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("refresh did not complete")
	}

	value, err := ses.GetGlobalSysVar(PasswordHistory)
	require.NoError(t, err)
	require.Equal(t, int64(0), value)
}

func TestGlobalSysVarsRefreshDoesNotAdvanceMutationGeneration(t *testing.T) {
	globalVars := SystemVariables{
		mp: map[string]interface{}{
			PasswordHistory: int64(5),
		},
	}
	generation := globalVars.getMutationGeneration()

	globalVars.replaceIfMutationGeneration(generation, map[string]interface{}{
		PasswordHistory: int64(5),
	})
	require.Equal(t, generation, globalVars.getMutationGeneration())

	globalVars.replaceIfMutationGeneration(generation, map[string]interface{}{
		PasswordHistory: int64(0),
	})
	value := globalVars.Get(PasswordHistory)
	require.Equal(t, int64(0), value)
}

func TestLoginKeepsCatalogSnapshotWhenPublicationIsSkipped(t *testing.T) {
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	id := ses.GetTenantInfo().GetTenantID()
	account := &SystemVariables{mp: map[string]any{"autocommit": int8(0), "time_zone": "SYSTEM"}}
	mgr := &GlobalSysVarsMgr{accountsGlobalSysVarsMap: map[uint32]*SystemVariables{id: account}}
	stub := gostub.Stub(&ExeSqlInBgSes, func(context.Context, BackgroundExec, string) ([]ExecResult, error) {
		// A local SET races a refresh which already sees another CN's commit.
		account.Set("time_zone", "+03:00")
		return []ExecResult{newMrsForGlobalSystemVariables([][]interface{}{
			{"autocommit", "1"}, {"time_zone", "UTC"},
		})}, nil
	})
	t.Cleanup(stub.Reset)
	login := &SystemVariables{}
	shared, err := mgr.load(id, ses, t.Context(), nil, login)
	require.NoError(t, err)
	require.Same(t, account, shared)
	require.Equal(t, "+03:00", shared.Get("time_zone"))
	require.Equal(t, int8(0), shared.Get("autocommit"))
	require.Equal(t, "UTC", login.Get("time_zone"))
	require.Equal(t, int8(1), login.Get("autocommit"))
}

func TestLoginReadsCommittedAccountDefaults(t *testing.T) {
	stubs := gostub.Stub(&GSysVarsMgr, &GlobalSysVarsMgr{
		accountsGlobalSysVarsMap: make(map[uint32]*SystemVariables),
	})
	t.Cleanup(stubs.Reset)
	ses := newTestSession(t, gomock.NewController(t))
	defer ses.Close()
	eng := &protectedPolicyTargetEngine{}
	eng.frontier.PhysicalTime = 120
	pu := getPu(ses.GetService())
	previous := pu.StorageEngine
	pu.StorageEngine = eng
	defer func() { pu.StorageEngine = previous }()

	// CN A still has autocommit off after CN B committed the new settings.
	ses.gSysVars.Set("autocommit", int8(0))
	ses.gSysVars.Set("time_zone", "+00:00")
	stubs.Stub(&ExeSqlInBgSes, func(_ context.Context, bh BackgroundExec, _ string) ([]ExecResult, error) {
		reader := bh.(*backExec).backSes
		require.True(t, reader.forcePessimisticRC)
		require.Equal(t, eng.frontier.Next(), reader.readSnapshot)
		return []ExecResult{newMrsForGlobalSystemVariables([][]interface{}{
			{"autocommit", "1"}, {"time_zone", "+08:00"},
		})}, nil
	})
	require.NoError(t, ses.loadCommittedLoginDefaults(t.Context()))
	require.Equal(t, eng.frontier, eng.waited)
	require.Equal(t, int8(1), ses.GetSessionSysVars().Get("autocommit"))
	require.False(t, ses.GetTxnHandler().InMultiStmtTransactionMode())
	require.NotZero(t, ses.GetTxnHandler().GetServerStatus()&SERVER_STATUS_AUTOCOMMIT)
	_, offset := time.Unix(0, 0).In(ses.GetTimeZone()).Zone()
	require.Equal(t, 8*60*60, offset)

	// A failed refresh must fail checkout instead of using cached settings.
	eng.frontier.PhysicalTime = 0
	require.Error(t, ses.loadCommittedLoginDefaults(t.Context()))
}
