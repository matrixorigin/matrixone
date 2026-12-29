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

package colexec

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func TestServerIsIsolatedByCNService(t *testing.T) {
	const (
		cn0 = "colexec-isolation-cn0"
		cn1 = "colexec-isolation-cn1"
	)
	runtime.SetupServiceBasedRuntime(cn0, runtime.NewRuntime(metadata.ServiceType_CN, cn0, nil))
	runtime.SetupServiceBasedRuntime(cn1, runtime.NewRuntime(metadata.ServiceType_CN, cn1, nil))

	server0 := NewServer(cn0)
	server1 := NewServer(cn1)
	require.NotSame(t, server0, server1)
	require.Same(t, server0, GetServer(cn0))
	require.Same(t, server1, GetServer(cn1))

	uid := uuid.Must(uuid.NewV7())
	proc0 := &process.Process{}
	proc1 := &process.Process{}
	ch0 := make(process.RemotePipelineInformationChannel)
	ch1 := make(process.RemotePipelineInformationChannel)
	require.NoError(t, server0.PutProcIntoUuidMapWithTerminal(uid, proc0, ch0, NewRemoteReceiverTerminal(nil)))
	require.NoError(t, server1.PutProcIntoUuidMapWithTerminal(uid, proc1, ch1, NewRemoteReceiverTerminal(nil)))

	server1.RemoveUuidsOwned([]uuid.UUID{uid}, ch1)
	gotProc, gotCh, attachState, lookupWaiter, _ := server0.AttachProcByUuidOrWait(uid)
	lookupWaiter.Close()
	require.Equal(t, RemoteReceiverAttachedNow, attachState)
	require.Same(t, proc0, gotProc)
	require.Equal(t, ch0, gotCh)
}

func TestPutProcIntoUuidMapConflictIncludesUuidAndState(t *testing.T) {
	srv := NewServer("")

	t.Run("live", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerProc := &process.Process{}
		ownerCh := make(process.RemotePipelineInformationChannel)
		conflictingCh := make(process.RemotePipelineInformationChannel)
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, conflictingCh)
		})

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, ownerProc, ownerCh, NewRemoteReceiverTerminal(nil)))
		err := srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, conflictingCh, NewRemoteReceiverTerminal(nil))
		require.Error(t, err)
		require.Contains(t, err.Error(), uid.String())
		require.Contains(t, err.Error(), "state: ready")

		gotProc, gotCh, attachState, lookupWaiter, _ := srv.AttachProcByUuidOrWait(uid)
		lookupWaiter.Close()
		require.Equal(t, RemoteReceiverAttachedNow, attachState)
		require.Same(t, ownerProc, gotProc)
		require.Equal(t, ownerCh, gotCh)
	})

	t.Run("attached", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerProc := &process.Process{}
		ownerCh := make(process.RemotePipelineInformationChannel)
		conflictingCh := make(process.RemotePipelineInformationChannel)
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, conflictingCh)
		})

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, ownerProc, ownerCh, NewRemoteReceiverTerminal(nil)))
		gotProc, gotCh, attachState, lookupWaiter, _ := srv.AttachProcByUuidOrWait(uid)
		lookupWaiter.Close()
		require.Equal(t, RemoteReceiverAttachedNow, attachState)
		require.Same(t, ownerProc, gotProc)
		require.Equal(t, ownerCh, gotCh)

		err := srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, conflictingCh, NewRemoteReceiverTerminal(nil))
		require.Error(t, err)
		require.Contains(t, err.Error(), uid.String())
		require.Contains(t, err.Error(), "state: attached")

		// The conflicting owner must not be able to clean up the attached owner.
		srv.RemoveUuidsOwned([]uuid.UUID{uid}, conflictingCh)
		srv.uuidCsChanMap.Lock()
		item, exists := srv.uuidCsChanMap.mp[uid]
		srv.uuidCsChanMap.Unlock()
		require.True(t, exists)
		require.Nil(t, item.proc)
		require.Nil(t, item.ch)
		require.Equal(t, ownerCh, item.ownerCh)
	})

}

func TestPutProcIntoUuidMapRejectsIncompleteRegistration(t *testing.T) {
	srv := NewServer("")

	uid := uuid.Must(uuid.NewV7())
	err := srv.PutProcIntoUuidMapWithTerminal(
		uid,
		nil,
		make(process.RemotePipelineInformationChannel),
		NewRemoteReceiverTerminal(nil),
	)
	require.ErrorContains(t, err, "requires a non-nil process")

	err = srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, nil, NewRemoteReceiverTerminal(nil))
	require.ErrorContains(t, err, "requires a non-nil process")
	err = srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, make(process.RemotePipelineInformationChannel), nil)
	require.ErrorContains(t, err, "terminal")

	srv.uuidCsChanMap.Lock()
	_, exists := srv.uuidCsChanMap.mp[uid]
	srv.uuidCsChanMap.Unlock()
	require.False(t, exists)
}

func TestRemoteReceiverFinishedResultSurvivesCleanup(t *testing.T) {
	for _, failed := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed=%t", failed), func(t *testing.T) {
			srv := NewServer("")
			uid := uuid.MustParse("00000000-0000-0000-0000-000000028313")
			_, _, _, waiter, _ := srv.AttachProcByUuidOrWait(uid)
			t.Cleanup(waiter.Close)
			ch := make(process.RemotePipelineInformationChannel)
			terminal := NewRemoteReceiverTerminal(nil)
			require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ch, terminal))
			var cause error
			if failed {
				cause = moerr.NewInternalErrorNoCtx("source failed")
			}
			terminal.Finish(cause)
			terminal.Finish(nil) // repeated cleanup cannot erase the first outcome
			srv.CloseRemoteReceivers([]uuid.UUID{uid}, ch)
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ch)
			proc, notify, state, _, got := srv.AttachProcByUuidOrWait(uid)
			require.Equal(t, RemoteReceiverFinished, state)
			require.Nil(t, proc)
			require.Nil(t, notify)
			<-got.Done()
			require.Equal(t, cause, got.Err())
			_, _, duplicate, _, _ := srv.AttachProcByUuidOrWait(uid)
			require.Equal(t, RemoteReceiverAlreadyClosed, duplicate)
			waiter.Close()
			require.Empty(t, srv.uuidCsChanMap.mp)
			require.Empty(t, srv.uuidCsChanMap.waiters)
			// Delayed old-owner Reset and terminal completion cannot affect reuse.
			nextCh := make(process.RemotePipelineInformationChannel)
			next := NewRemoteReceiverTerminal(nil)
			require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, nextCh, next))
			srv.CloseRemoteReceivers([]uuid.UUID{uid}, ch)
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ch)
			_, _, state, _, got = srv.AttachProcByUuidOrWait(uid)
			require.Equal(t, RemoteReceiverAttachedNow, state)
			require.Same(t, next, got)
			select {
			case <-got.Done():
				t.Fatal("old generation terminated replacement")
			default:
			}
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, nextCh)
			require.Empty(t, srv.uuidCsChanMap.mp)
		})
	}
}

func TestAttachProcByUuidOrWaitPreservesTerminalOwner(t *testing.T) {
	srv := NewServer("")

	t.Run("ready to attached", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		startup := new(fileservice.ReadStartup)
		ownerProc := &process.Process{Ctx: fileservice.WithReadStartup(t.Context(), startup)}
		ownerCh := make(process.RemotePipelineInformationChannel)
		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, ownerProc, ownerCh, NewRemoteReceiverTerminal(nil)))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		})

		srv.CloseRemoteReceivers([]uuid.UUID{uid}, nil) // No owner cannot close this generation.
		srv.uuidCsChanMap.Lock()
		budget := srv.uuidCsChanMap.mp[uid].startup
		srv.uuidCsChanMap.Unlock()
		require.Same(t, startup, budget)

		gotProc, gotCh, state, waiter, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverAttachedNow, state)
		require.Same(t, ownerProc, gotProc)
		require.Equal(t, ownerCh, gotCh)
		require.Nil(t, waiter)

		gotProc, gotCh, state, waiter, _ = srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverAlreadyAttached, state)
		require.Nil(t, gotProc)
		require.Nil(t, gotCh)
		require.Nil(t, waiter)

		srv.uuidCsChanMap.Lock()
		item, exists := srv.uuidCsChanMap.mp[uid]
		srv.uuidCsChanMap.Unlock()
		require.True(t, exists)
		require.Equal(t, remoteReceiverAttached, item.state)
		require.Nil(t, item.startup, "attachment, not stream completion, retires the claim")
		require.Equal(t, ownerCh, item.ownerCh)
	})

	t.Run("finished before attach", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)
		terminal := NewRemoteReceiverTerminal(nil)
		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ownerCh, terminal))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		})
		terminal.Finish(nil)
		srv.CloseRemoteReceivers([]uuid.UUID{uid}, ownerCh)

		gotProc, gotCh, state, waiter, gotTerminal := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverFinished, state)
		require.Nil(t, gotProc)
		require.Nil(t, gotCh)
		require.Nil(t, waiter)
		require.Same(t, terminal, gotTerminal)
		require.NoError(t, gotTerminal.Err())
		srv.uuidCsChanMap.Lock()
		_, exists := srv.uuidCsChanMap.mp[uid]
		srv.uuidCsChanMap.Unlock()
		require.False(t, exists)
	})

	t.Run("missing wakes on publication", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)

		gotProc, gotCh, state, waiter, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverMissing, state)
		require.Nil(t, gotProc)
		require.Nil(t, gotCh)
		require.NotNil(t, waiter)

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ownerCh, NewRemoteReceiverTerminal(nil)))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		})
		select {
		case <-waiter.Done():
		default:
			t.Fatal("receiver publication did not wake the missing attach waiter")
		}
		waiter.Close()
		waiter.Close()
	})

	t.Run("publication wakes only matching uuid", func(t *testing.T) {
		uid1 := uuid.Must(uuid.NewV7())
		uid2 := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)

		_, _, state1, waiter1, _ := srv.AttachProcByUuidOrWait(uid1)
		_, _, state2, waiter2, _ := srv.AttachProcByUuidOrWait(uid2)
		require.Equal(t, RemoteReceiverMissing, state1)
		require.Equal(t, RemoteReceiverMissing, state2)
		require.NotNil(t, waiter1)
		require.NotNil(t, waiter2)
		t.Cleanup(waiter1.Close)
		t.Cleanup(waiter2.Close)

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid1, &process.Process{}, ownerCh, NewRemoteReceiverTerminal(nil)))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid1}, ownerCh)
		})
		select {
		case <-waiter1.Done():
		default:
			t.Fatal("matching receiver publication did not wake its waiter")
		}
		select {
		case <-waiter2.Done():
			t.Fatal("unrelated receiver publication woke the wrong waiter")
		default:
		}

		waiter2.Close()
		srv.uuidCsChanMap.Lock()
		_, leaked := srv.uuidCsChanMap.waiters[uid2]
		srv.uuidCsChanMap.Unlock()
		require.False(t, leaked)
	})

	t.Run("canceling one shared waiter preserves its peer", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)

		_, _, state1, waiter1, _ := srv.AttachProcByUuidOrWait(uid)
		_, _, state2, waiter2, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverMissing, state1)
		require.Equal(t, RemoteReceiverMissing, state2)
		require.Same(t, waiter1.state, waiter2.state)

		waiter1.Close()
		waiter1.Close()
		srv.uuidCsChanMap.Lock()
		count := srv.uuidCsChanMap.waiters[uid].refs
		srv.uuidCsChanMap.Unlock()
		require.Equal(t, refs.LockedCount(1), count)

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ownerCh, NewRemoteReceiverTerminal(nil)))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		})
		select {
		case <-waiter2.Done():
		default:
			t.Fatal("remaining shared waiter was stranded after its peer canceled")
		}
		waiter2.Close()
	})

	t.Run("canceled generation cannot delete a later generation", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)

		_, _, state1, waiter1, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverMissing, state1)
		oldDone := waiter1.Done()
		waiter1.Close()

		_, _, state2, waiter2, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverMissing, state2)
		require.NotEqual(t, oldDone, waiter2.Done())
		waiter1.Close()

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ownerCh, NewRemoteReceiverTerminal(nil)))
		t.Cleanup(func() {
			srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		})
		select {
		case <-waiter2.Done():
		default:
			t.Fatal("later receiver wait generation was not published")
		}
		select {
		case <-oldDone:
			t.Fatal("canceled receiver wait generation was spuriously published")
		default:
		}
		waiter2.Close()
	})

	t.Run("owner cleanup before attach publishes closed terminal state", func(t *testing.T) {
		uid := uuid.Must(uuid.NewV7())
		ownerCh := make(process.RemotePipelineInformationChannel)

		_, _, state, waiter, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverMissing, state)
		require.NotNil(t, waiter)

		require.NoError(t, srv.PutProcIntoUuidMapWithTerminal(uid, &process.Process{}, ownerCh, NewRemoteReceiverTerminal(nil)))
		srv.RemoveUuidsOwned([]uuid.UUID{uid}, ownerCh)
		select {
		case <-waiter.Done():
		default:
			t.Fatal("receiver publication did not wake before owner cleanup")
		}

		gotProc, gotCh, attachState, nextWaiter, _ := srv.AttachProcByUuidOrWait(uid)
		require.Equal(t, RemoteReceiverAlreadyClosed, attachState)
		require.Nil(t, gotProc)
		require.Nil(t, gotCh)
		require.Nil(t, nextWaiter)

		waiter.Close()
		srv.uuidCsChanMap.Lock()
		_, registryLeaked := srv.uuidCsChanMap.mp[uid]
		_, waiterLeaked := srv.uuidCsChanMap.waiters[uid]
		srv.uuidCsChanMap.Unlock()
		require.False(t, registryLeaked)
		require.False(t, waiterLeaked)
	})
}
