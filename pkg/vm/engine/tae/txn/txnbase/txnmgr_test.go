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

package txnbase

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logstore/wal"
	"github.com/stretchr/testify/require"
)

type oversizeWALTestStore struct {
	NoopTxnStore
	reject           bool
	rollbackErr      error
	preparedRollback bool
	appliedRollback  bool
}

func (s *oversizeWALTestStore) PrepareWAL() error {
	if s.reject {
		return wal.NewRecordTooLargeError(101, 100)
	}
	return nil
}

func (s *oversizeWALTestStore) PrepareRollback() error {
	s.preparedRollback = true
	return s.rollbackErr
}

func (s *oversizeWALTestStore) ApplyRollback() error {
	s.appliedRollback = true
	return nil
}

func TestOversizeWALRollsBackBeforeAppend(t *testing.T) {
	firstStore := &oversizeWALTestStore{reject: true}
	secondStore := &oversizeWALTestStore{}
	var started atomic.Int32
	mgr := NewTxnManager(func() txnif.TxnStore {
		if started.Add(1) == 1 {
			return firstStore
		}
		return secondStore
	}, nil, types.NewMockHLCClock(1), WithTxnSkipFlag(TxnFlag_Heartbeat))
	mgr.Start(context.Background())
	defer mgr.Stop()
	mgr.StopHeartbeat()

	first, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	err = first.Commit(context.Background())
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInternal), "%v", err)
	require.ErrorContains(t, err, "WAL record is too large")
	require.True(t, firstStore.preparedRollback)
	require.True(t, firstStore.appliedRollback)
	require.Equal(t, txnif.TxnStateRollbacked, first.GetTxnState(false))

	second, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	require.NoError(t, second.Commit(context.Background()))
	require.Equal(t, txnif.TxnStateCommitted, second.GetTxnState(false))
}

func TestExplicitRollbackReportsPrepareCleanupError(t *testing.T) {
	cleanupErr := errors.New("cleanup failed")
	store := &oversizeWALTestStore{rollbackErr: cleanupErr}
	mgr := NewTxnManager(func() txnif.TxnStore { return store }, nil,
		types.NewMockHLCClock(1), WithTxnSkipFlag(TxnFlag_Heartbeat))
	mgr.Start(context.Background())
	defer mgr.Stop()
	mgr.StopHeartbeat()

	txn, err := mgr.StartTxn(nil)
	require.NoError(t, err)
	require.ErrorIs(t, txn.Rollback(context.Background()), cleanupErr)
	require.True(t, store.preparedRollback)
	require.True(t, store.appliedRollback)
	require.Equal(t, txnif.TxnStateRollbacked, txn.GetTxnState(false))
}

func TestTxnWaiterCancelAndReuse(t *testing.T) {
	var waiter txnWaiter
	waiter.Add()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, waiter.Wait(ctx), context.Canceled)

	firstWait := make(chan error, 1)
	go func() {
		firstWait <- waiter.Wait(context.Background())
	}()
	waiter.Done()
	require.NoError(t, <-firstWait)

	// A canceled wait must not leave a sync.WaitGroup-style waiter that makes
	// the next transaction generation unsafe to start.
	waiter.Add()
	secondWait := make(chan error, 1)
	go func() {
		secondWait <- waiter.Wait(context.Background())
	}()
	select {
	case <-secondWait:
		t.Fatal("new transaction generation reported empty before completion")
	case <-time.After(20 * time.Millisecond):
	}
	waiter.Done()
	require.NoError(t, <-secondWait)
}

func TestLoadOrStoreTxnBalancesWaiterOnHit(t *testing.T) {
	mgr := &TxnManager{}
	mgr.txns.store = new(sync.Map)
	startTS := types.BuildTS(1, 0)
	id := []byte("same-txn")

	first := NewTxn(mgr, new(NoopTxnStore), id, startTS, types.TS{})
	stored, loaded, offline := mgr.loadOrStoreTxn(first, TxnFlag_Normal)
	require.False(t, loaded)
	require.False(t, offline)
	require.Same(t, first, stored)

	duplicate := NewTxn(mgr, new(NoopTxnStore), id, startTS, types.TS{})
	stored, loaded, offline = mgr.loadOrStoreTxn(duplicate, TxnFlag_Normal)
	require.True(t, loaded)
	require.False(t, offline)
	require.Same(t, first, stored)

	_, ok := mgr.loadAndDeleteTxn(first.GetID())
	require.True(t, ok)
	require.NoError(t, mgr.WaitEmpty(context.Background()))
}

func TestLoadOrStoreTxnRejectsNewTxnInReadonlyMode(t *testing.T) {
	newManager := func() *TxnManager {
		mgr := &TxnManager{}
		mgr.txns.store = new(sync.Map)
		return mgr
	}
	newTxn := func(mgr *TxnManager, id []byte) *Txn {
		return NewTxn(mgr, new(NoopTxnStore), id, types.BuildTS(1, 0), types.TS{})
	}

	t.Run("new ID is not managed", func(t *testing.T) {
		mgr := newManager()
		WithTxnSkipFlag(TxnFlag_Normal)(mgr)
		id := []byte("readonly-new-txn")

		txn, loaded, offline := mgr.loadOrStoreTxn(newTxn(mgr, id), TxnFlag_Normal)
		require.False(t, loaded)
		require.True(t, offline)
		require.Equal(t, id, []byte(txn.GetID()))
		_, ok := mgr.loadTxn(txn.GetID())
		require.False(t, ok)

		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		require.NoError(t, mgr.WaitEmpty(ctx))
	})

	t.Run("managed ID is reused", func(t *testing.T) {
		mgr := newManager()
		id := []byte("readonly-managed-txn")
		managed := newTxn(mgr, id)
		stored, loaded, offline := mgr.loadOrStoreTxn(managed, TxnFlag_Normal)
		require.False(t, loaded)
		require.False(t, offline)
		require.Same(t, managed, stored)

		WithTxnSkipFlag(TxnFlag_Normal)(mgr)
		stored, loaded, offline = mgr.loadOrStoreTxn(newTxn(mgr, id), TxnFlag_Normal)
		require.True(t, loaded)
		require.False(t, offline)
		require.Same(t, managed, stored)

		_, ok := mgr.loadAndDeleteTxn(managed.GetID())
		require.True(t, ok)
		require.NoError(t, mgr.WaitEmpty(context.Background()))
	})
}

func TestTryUpdateMaxCommittedTSNeverMovesBackward(t *testing.T) {
	mgr := &TxnManager{}
	mgr.initMaxCommittedTS()

	newer := types.BuildTS(2, 0)
	older := types.BuildTS(1, 0)
	mgr.TryUpdateMaxCommittedTS(newer)
	mgr.TryUpdateMaxCommittedTS(older)

	require.Equal(t, newer, *mgr.MaxCommittedTS.Load())
}

func TestCatalogReadTargetIsUnavailableUntilRecoveryFloorIsPublished(t *testing.T) {
	mgr := &TxnManager{}
	mgr.initMaxCommittedTS()
	commit := types.BuildTS(3, 0)
	mgr.TryUpdateMaxCommittedTS(commit)
	if _, ok := mgr.CatalogReadTarget(); ok {
		t.Fatal("catalog read target was available before recovery completed")
	}
	mgr.InitializeTableReadTargets()
	got, ok := mgr.CatalogReadTarget()
	require.True(t, ok)
	require.Equal(t, commit, got)

	mgr.updateCatalogReadTarget(types.BuildTS(2, 0))
	got, ok = mgr.CatalogReadTarget()
	require.True(t, ok)
	require.Equal(t, commit, got, "the target must never move backward")

	newer := types.BuildTS(4, 0)
	mgr.updateCatalogReadTarget(newer)
	got, ok = mgr.CatalogReadTarget()
	require.True(t, ok)
	require.Equal(t, newer, got)
}

func TestTryUpdateMaxCommittedTSConcurrent(t *testing.T) {
	mgr := &TxnManager{}
	mgr.initMaxCommittedTS()

	const updates = 100
	var wg sync.WaitGroup
	for i := 1; i <= updates; i++ {
		ts := types.BuildTS(int64(i), 0)
		wg.Add(1)
		go func() {
			defer wg.Done()
			mgr.TryUpdateMaxCommittedTS(ts)
		}()
	}
	wg.Wait()

	require.Equal(t, types.BuildTS(updates, 0), *mgr.MaxCommittedTS.Load())
}

func TestAllocateAndPublishCommitTSSerializesPublication(t *testing.T) {
	mgr := NewTxnManager(nil, nil, types.NewMockHLCClock(1))
	defer mgr.workers.Release()

	firstStarted := make(chan types.TS, 1)
	releaseFirst := make(chan struct{})
	firstDone := make(chan error, 1)
	go func() {
		_, err := mgr.AllocateAndPublishCommitTS(func(ts types.TS) error {
			firstStarted <- ts
			<-releaseFirst
			return nil
		})
		firstDone <- err
	}()

	firstTS := <-firstStarted
	require.True(t, mgr.MaxCommittedTS.Load().LT(&firstTS))

	secondStarted := make(chan types.TS, 1)
	secondDone := make(chan error, 1)
	go func() {
		_, err := mgr.AllocateAndPublishCommitTS(func(ts types.TS) error {
			secondStarted <- ts
			return nil
		})
		secondDone <- err
	}()

	select {
	case <-secondStarted:
		t.Fatal("later timestamp allocated before earlier state was published")
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseFirst)
	require.NoError(t, <-firstDone)
	secondTS := <-secondStarted
	require.True(t, secondTS.GT(&firstTS))
	require.NoError(t, <-secondDone)
	require.Equal(t, secondTS, *mgr.MaxCommittedTS.Load())
}

func TestAllocateAndPublishCommitTSErrorDoesNotPublish(t *testing.T) {
	mgr := NewTxnManager(nil, nil, types.NewMockHLCClock(1))
	defer mgr.workers.Release()

	publishErr := errors.New("publish failed")
	ts, err := mgr.AllocateAndPublishCommitTS(func(types.TS) error {
		return publishErr
	})
	require.ErrorIs(t, err, publishErr)
	require.True(t, mgr.MaxCommittedTS.Load().LT(&ts))
}

func newTxnManagerForLifecycleTest() *TxnManager {
	mgr := &TxnManager{}
	mgr.txns.store = new(sync.Map)
	return mgr
}

func newTxnForLifecycleTest(mgr *TxnManager, id string) *Txn {
	return NewTxn(mgr, &NoopTxnStore{}, []byte(id), types.TS{}, types.TS{})
}

func waitTxnManagerEmpty(t *testing.T, mgr *TxnManager) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, mgr.WaitEmpty(ctx))
}

func TestLoadOrStoreTxnBalancesLifecycleWaiterWhenLoaded(t *testing.T) {
	mgr := newTxnManagerForLifecycleTest()
	first, loaded, offline := mgr.loadOrStoreTxn(
		newTxnForLifecycleTest(mgr, "txn"), TxnFlag_Normal)
	require.False(t, loaded)
	require.False(t, offline)

	actual, loaded, offline := mgr.loadOrStoreTxn(
		newTxnForLifecycleTest(mgr, "txn"), TxnFlag_Normal)
	require.True(t, loaded)
	require.False(t, offline)
	require.Same(t, first, actual)

	require.NoError(t, mgr.DeleteTxn("txn"))
	waitTxnManagerEmpty(t, mgr)
}

func TestLoadOrStoreTxnSkipsTrackingInReadonlyMode(t *testing.T) {
	mgr := newTxnManagerForLifecycleTest()
	mgr.txns.skipFlags.Store(uint64(TxnFlag_Normal))
	txn := newTxnForLifecycleTest(mgr, "offline")

	actual, loaded, offline := mgr.loadOrStoreTxn(txn, TxnFlag_Normal)
	require.False(t, loaded)
	require.True(t, offline)
	require.Same(t, txn, actual)
	_, exists := mgr.txns.store.Load("offline")
	require.False(t, exists)
	waitTxnManagerEmpty(t, mgr)
}

func TestSingleTNCommitAndRollbackLifecycle(t *testing.T) {
	newManager := func(t *testing.T) *TxnManager {
		t.Helper()
		mgr := NewTxnManager(NoopStoreFactory, nil, types.NewMockHLCClock(1))
		mgr.Start(context.Background())
		t.Cleanup(mgr.Stop)
		return mgr
	}

	t.Run("commit", func(t *testing.T) {
		mgr := newManager(t)
		txn, err := mgr.StartTxn(nil)
		require.NoError(t, err)
		require.NoError(t, txn.Commit(context.Background()))
		require.Equal(t, txnif.TxnStateCommitted, txn.GetTxnState(false))
		waitTxnManagerEmpty(t, mgr)
	})

	t.Run("rollback", func(t *testing.T) {
		mgr := newManager(t)
		txn, err := mgr.StartTxn(nil)
		require.NoError(t, err)
		require.NoError(t, txn.Rollback(context.Background()))
		require.Equal(t, txnif.TxnStateRollbacked, txn.GetTxnState(false))
		waitTxnManagerEmpty(t, mgr)
	})
}

func TestCommitCallbackTracksSuccessUntilDelivery(t *testing.T) {
	mgr := NewTxnManager(NoopStoreFactory, nil, types.NewMockHLCClock(1))
	mgr.Start(context.Background())
	t.Cleanup(mgr.Stop)
	txn, err := mgr.StartTxn(nil)
	require.NoError(t, err)

	entered := make(chan struct{})
	release := make(chan struct{})
	committed := make(chan error, 1)
	go func() {
		committed <- txn.CommitWithCallback(context.Background(), func() {
			close(entered)
			<-release
		})
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("commit callback did not run")
	}
	require.Equal(t, txnif.TxnStateCommitted, txn.GetTxnState(false))
	require.NotNil(t, mgr.GetTxn(txn.GetID()))
	close(release)
	require.NoError(t, <-committed)
	waitTxnManagerEmpty(t, mgr)
}

func TestCommitCallbackSkippedOnFailedAttempt(t *testing.T) {
	for _, cause := range []error{
		moerr.NewInternalErrorNoCtx("freeze failed"),
		moerr.NewTAENeedRetryNoCtx(),
	} {
		t.Run(cause.Error(), func(t *testing.T) {
			mgr := NewTxnManager(NoopStoreFactory, nil, types.NewMockHLCClock(1))
			mgr.Start(context.Background())
			t.Cleanup(mgr.Stop)
			txn, err := mgr.StartTxn(nil)
			require.NoError(t, err)
			txn.SetFreezeFn(func(txnif.AsyncTxn) error { return cause })
			called := false
			require.Error(t, txn.CommitWithCallback(context.Background(), func() {
				called = true
			}))
			require.False(t, called)
			waitTxnManagerEmpty(t, mgr)
		})
	}
}

func TestSingleTNInvalidStateAndReplayRollback(t *testing.T) {
	ctx := NewEmptyTxnCtx()
	require.Error(t, ctx.ToCommittedLocked())

	replayTxn := NewPersistedTxn(
		newTxnManagerForLifecycleTest(),
		NewTxnCtx([]byte("replay"), types.TS{}, types.TS{}),
		&NoopTxnStore{},
		1,
		nil,
		nil,
		nil,
		nil,
	)
	require.Panics(t, func() {
		_ = replayTxn.rollback1PC(context.Background())
	})
}
