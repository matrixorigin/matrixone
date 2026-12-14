// Copyright 2024 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package disttae

import (
	"context"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/api"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
)

func TestLazyCatalogCNState_BasicStateTransitions(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()

	assert.False(t, s.isAccountReady(10))
	_, ok := s.getAccountReadyTS(10)
	assert.False(t, ok)

	seq, _ := s.beginCatchingUp(10, nil)
	assert.True(t, seq > 0)
	assert.False(t, s.isAccountReady(10))
	assert.True(t, s.hasCatchingUp())

	readyTS := timestamp.Timestamp{PhysicalTime: 100}
	s.setAccountReady(10, readyTS)

	assert.True(t, s.isAccountReady(10))
	assert.False(t, s.hasCatchingUp())

	gotTS, ok := s.getAccountReadyTS(10)
	assert.True(t, ok)
	assert.Equal(t, readyTS, gotTS)
}

func TestLazyCatalogActivationRejection(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	s.idle = newCatalogIdlePolicy("evict", time.Hour, nil)
	s.bindIdleCache(cache.NewCatalog())
	client := &PushClient{lazyCatalog: s}
	seq, response := s.beginCatchingUp(10, nil)
	rejected := &logtail.ActivateAccountForCatalogResponse{
		AccountId: 10, Seq: seq, Failure: &logtail.Status{Message: "pull failed"},
	}
	require.NoError(t, client.handleActivationResponse(t.Context(), nil, rejected, time.Now()))
	require.ErrorIs(t, activationPullError(<-response), errActivationPull)
	require.True(t, s.cleanupFailedActivation(10, seq))
	require.False(t, s.isAccountReady(10))
	require.Empty(t, s.snapshotWantedAccounts())

	intent := &catalogIdleIntent{subSeq: seq + 1}
	s.idle.intents[10] = intent
	changed := s.idle.changed
	require.NoError(t, client.handleActivationResponse(t.Context(), nil, rejected, time.Now()))
	require.Equal(t, seq+1, intent.subSeq, "a stale rejection must not affect a retry")
	rejected.Seq++
	require.NoError(t, client.handleActivationResponse(t.Context(), nil, rejected, time.Now()))
	require.Zero(t, intent.subSeq)
	require.ErrorIs(t, intent.subErr, errActivationPull)
	require.False(t, s.hasCatalogHistoryLocked(10))
	select {
	case <-changed:
	default:
		t.Fatal("idle recovery waiter not notified")
	}
}

func TestLazyCatalogIdleFilterCount(t *testing.T) {
	s := newLazyCatalogCNState()
	p := newCatalogIdlePolicy("evict", time.Hour, nil)
	s.idle = p
	s.bindIdleCache(cache.NewCatalog())
	p.start = time.Now().Add(-2 * time.Hour)
	ts := timestamp.Timestamp{PhysicalTime: 100}
	p.finishFrameLocked(ts)
	for _, id := range []uint32{7, 8} {
		s.setAccountReady(id, ts)
		p.usage[id].last.Store(1)
	}
	s.setAccountReady(11, ts.Next())
	p.usage[11].last.Store(1)
	s.scanIdleCatalog(t.Context())
	require.True(t, s.isAccountReady(11), "last complete catalog frame predates activation")
	require.EqualValues(t, 2, p.filteredAccounts.Load())
	s.setAccountReady(7, ts)
	require.EqualValues(t, 1, p.filteredAccounts.Load())
	entry := api.Entry{TableId: catalog.MO_TABLES_ID}
	catalog.SetLazyCatalogEntryAccountSummary(&entry, 8)
	handled, err := s.routeIdleEntry(p.cache, &entry)
	require.NoError(t, err)
	require.True(t, handled)
	s.setAccountReady(8, ts)
	require.Zero(t, p.filteredAccounts.Load())

	// A retry on the same stream is still one filtered account.
	s.mu.Lock()
	e := s.getOrCreateEntry(9)
	s.setStateLocked(e, accountResubscribing)
	s.setStateLocked(e, accountResubscribing)
	s.setStateLocked(e, accountEvicted)
	s.mu.Unlock()
	require.EqualValues(t, 1, p.filteredAccounts.Load())
	s.resetAllStates()
	require.Zero(t, p.filteredAccounts.Load())
}

func TestLazyCatalogCNState_CatchingUpCount(t *testing.T) {
	s := newLazyCatalogCNState()

	assert.False(t, s.hasCatchingUp())

	s.beginCatchingUp(1, nil)
	assert.True(t, s.hasCatchingUp())

	s.beginCatchingUp(2, nil)
	assert.True(t, s.hasCatchingUp())

	s.setAccountReady(1, timestamp.Timestamp{PhysicalTime: 100})
	assert.True(t, s.hasCatchingUp())

	s.setAccountReady(2, timestamp.Timestamp{PhysicalTime: 200})
	assert.False(t, s.hasCatchingUp())
}

func TestLazyCatalogHistorySharesStreamSubscription(t *testing.T) {
	const id uint32 = 42
	s := newLazyCatalogCNState()
	s.enable()
	s.idle = newCatalogIdlePolicy("evict", time.Hour, nil)
	s.bindIdleCache(cache.NewCatalog())
	c := &PushClient{lazyCatalog: s}
	flight, joined := s.joinColdActivation(id)
	require.NotNil(t, flight)
	require.False(t, joined)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := c.recoverIdleCatalog(ctx, t.Context(), nil, id, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, s.idle.intents)
	s.inflightActivations.Delete(id)

	// A live recovery lost its stream and is resubscribing. The history
	// reader needs the ACK, not the completion of live replay.
	r := &catalogIdleIntent{done: make(chan struct{}), subSeq: 7}
	s.idle.intents[id] = r
	s.setStateLocked(s.getOrCreateEntry(id), accountResubscribing)
	flight, _ = s.joinColdActivation(id)
	require.Nil(t, flight)
	require.False(t, s.hasCatalogHistoryLocked(id))
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.recoverIdleCatalog(ctx, t.Context(), nil, id, true)
		done <- err
	}()
	at := timestamp.Timestamp{PhysicalTime: 93}
	require.False(t, s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{AccountId: id, Seq: 6, TargetTs: &at}))
	require.True(t, s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{AccountId: id, Seq: 7, TargetTs: &at}))
	require.NoError(t, <-done)
	require.False(t, s.isAccountReady(id))
	require.Equal(t, at, s.accounts[id].readyTS)
	require.Empty(t, s.snapshotWantedAccounts())
	s.resetAllStates()
	require.False(t, s.hasCatalogHistoryLocked(id))
}

func TestLazyCatalogFailedActivationSubscriptionCut(t *testing.T) {
	const id uint32 = 10
	at := timestamp.Timestamp{PhysicalTime: 123}
	s := newLazyCatalogCNState()
	s.enable()
	s.idle = newCatalogIdlePolicy("evict", time.Hour, nil)
	s.bindIdleCache(cache.NewCatalog())
	ack := func(seq uint64) bool {
		return s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{AccountId: id, Seq: seq, TargetTs: &at})
	}

	old, _ := s.beginCatchingUp(id, nil)
	require.True(t, s.cleanupFailedActivation(id, old))
	require.False(t, s.hasCatalogHistoryLocked(id))
	require.False(t, s.needsIdleRecoveryLocked(id), "unconfirmed subscriptions retry cold")
	require.EqualValues(t, 1, s.idle.filteredAccounts.Load())
	require.False(t, ack(old))

	seq, _ := s.beginCatchingUp(id, nil)
	require.False(t, s.cleanupFailedActivation(id, old))
	require.True(t, ack(seq))
	// The ACK has been delivered but deliberately not received by the caller.
	require.True(t, s.cleanupFailedActivation(id, seq))
	require.True(t, s.hasCatalogHistoryLocked(id))
	require.True(t, s.needsIdleRecoveryLocked(id))
	require.Equal(t, at, s.accounts[id].readyTS)
	require.False(t, s.isAccountReady(id))
	require.Empty(t, s.snapshotWantedAccounts())
	require.EqualValues(t, 1, s.idle.filteredAccounts.Load())

	s.resetAllStates()
	newSeq, _ := s.beginCatchingUp(id, nil)
	require.False(t, ack(seq))
	require.False(t, s.cleanupFailedActivation(id, seq))
	require.Equal(t, newSeq, s.pendingSeq[id])
	require.True(t, s.accounts[id].readyTS.IsEmpty())
}

func TestLazyCatalogCNState_CleanupFailedActivation(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()

	seq, _ := s.beginCatchingUp(10, nil)
	assert.True(t, s.hasCatchingUp())
	assert.True(t, s.isAccountCatchingUp(10))

	ok := s.cleanupFailedActivation(10, seq)
	assert.True(t, ok)
	assert.False(t, s.hasCatchingUp())
	assert.False(t, s.isAccountReady(10))

	ok = s.cleanupFailedActivation(10, seq)
	assert.False(t, ok)
}

func TestLazyCatalogCNState_StaleSeqCleanup(t *testing.T) {
	s := newLazyCatalogCNState()

	seq1, _ := s.beginCatchingUp(10, nil)
	seq2, _ := s.beginCatchingUp(10, nil)
	assert.NotEqual(t, seq1, seq2)

	ok := s.cleanupFailedActivation(10, seq1)
	assert.False(t, ok)

	ok = s.cleanupFailedActivation(10, seq2)
	assert.True(t, ok)
}

func TestLazyCatalogCNState_DelayAccountCacheApply(t *testing.T) {
	s := newLazyCatalogCNState()

	called := false
	f := func() func() { return func() { called = true } }

	delayed := s.delayAccountCacheApply(10, 1, f)
	assert.False(t, delayed)

	seq, _ := s.beginCatchingUp(10, nil)

	delayed = s.delayAccountCacheApply(10, 1, f)
	assert.True(t, delayed)
	assert.False(t, called)

	fns, current := s.beginAccountReadyTransition(10, seq)
	require.True(t, current)
	for _, fn := range fns {
		fn()
	}
	require.True(t, s.finishAccountReady(10, seq, timestamp.Timestamp{PhysicalTime: 100}))
	assert.True(t, called)
}

func TestLazyCatalogCNState_ReadyTransitionDrainsAccountDCA(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	seq, _ := s.beginCatchingUp(10, nil)

	count := 0
	for i := 0; i < 5; i++ {
		s.delayAccountCacheApply(10, 1, func() func() { return func() { count++ } })
	}

	fns, current := s.beginAccountReadyTransition(10, seq)
	require.True(t, current)
	assert.False(t, s.delayAccountCacheApply(10, 1, func() func() { return func() { count = 999 } }))
	_, ok := s.getAccountReadyTS(10)
	assert.False(t, ok)
	for _, fn := range fns {
		fn()
	}
	require.True(t, s.finishAccountReady(10, seq, timestamp.Timestamp{PhysicalTime: 200}))
	assert.Equal(t, 5, count)

	readyTS, ok := s.getAccountReadyTS(10)
	assert.True(t, ok)
	assert.Equal(t, int64(200), readyTS.PhysicalTime)
}

func TestActivationQueueBudgetIsolatesAccounts(t *testing.T) {
	s := newLazyCatalogCNState()
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	seq, _ := s.beginCatchingUp(10, cancel)
	other, _ := s.beginCatchingUp(11, nil)
	owned := func() func() { return func() {} }
	require.True(t, s.delayAccountCacheApply(11, idleAttemptBytes, owned))
	require.True(t, s.delayAccountCacheApply(10, idleTotalBytes-idleAttemptBytes, owned))
	require.True(t, s.delayAccountCacheApply(10, 1, func() func() {
		t.Fatal("over-budget entry must not be copied")
		return nil
	}))
	require.ErrorIs(t, context.Cause(ctx), errActivationDCAFull)
	_, ok := s.beginAccountReadyTransition(10, seq)
	require.False(t, ok)
	require.True(t, s.cleanupFailedActivation(10, seq))
	list, ok := s.beginAccountReadyTransition(11, other)
	require.True(t, ok)
	require.Len(t, list, 1)
	require.True(t, s.finishAccountReady(11, other, timestamp.Timestamp{}))
	require.Zero(t, s.dcaBytes)
}

func TestLazyCatalogCNState_RejectsCompletionAfterReconnect(t *testing.T) {
	for _, phase := range []string{"before drain", "during drain"} {
		t.Run(phase, func(t *testing.T) {
			s := newLazyCatalogCNState()
			s.enable()
			seq, _ := s.beginCatchingUp(10, nil)
			if phase == "during drain" {
				_, current := s.beginAccountReadyTransition(10, seq)
				require.True(t, current)
			}
			s.resetAllStates()
			newSeq, _ := s.beginCatchingUp(10, nil)
			if phase == "before drain" {
				_, current := s.beginAccountReadyTransition(10, seq)
				require.False(t, current)
			}
			require.False(t, s.finishAccountReady(10, seq, timestamp.Timestamp{PhysicalTime: 100}))
			require.False(t, s.isAccountReady(10))
			require.True(t, s.hasCatchingUp())
			require.Equal(t, newSeq, s.pendingSeq[10])
			_, current := s.beginAccountReadyTransition(10, newSeq)
			require.True(t, current)
			require.True(t, s.finishAccountReady(10, newSeq, timestamp.Timestamp{PhysicalTime: 200}))
			require.False(t, s.hasCatchingUp())
		})
	}
}

func TestLazyCatalogCNState_WantedAccounts(t *testing.T) {
	s := newLazyCatalogCNState()

	s.setAccountReady(0, timestamp.Timestamp{PhysicalTime: 10})
	s.setAccountReady(5, timestamp.Timestamp{PhysicalTime: 20})
	s.setAccountReady(10, timestamp.Timestamp{PhysicalTime: 30})

	wanted := s.snapshotWantedAccounts()

	assert.Len(t, wanted, 3)
	wantedSet := make(map[uint32]struct{})
	for _, id := range wanted {
		wantedSet[id] = struct{}{}
	}
	assert.Contains(t, wantedSet, uint32(0))
	assert.Contains(t, wantedSet, uint32(5))
	assert.Contains(t, wantedSet, uint32(10))
}

func TestLazyCatalogCNState_ResetAllStates(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()

	s.beginCatchingUp(10, nil)
	s.setAccountReady(20, timestamp.Timestamp{PhysicalTime: 100})
	s.inflightActivations.Store(uint32(30), &inflightActivation{done: make(chan struct{})})

	s.resetAllStates()

	assert.False(t, s.isAccountReady(20))
	assert.False(t, s.hasCatchingUp())
	s.resetAllStates() // A failed reconnect must not forget previously ready accounts.

	wanted := s.snapshotWantedAccounts()
	wantedSet := make(map[uint32]struct{})
	for _, id := range wanted {
		wantedSet[id] = struct{}{}
	}
	assert.Contains(t, wantedSet, uint32(20))

	// inflightActivations is NOT cleared by resetAllStates to avoid a data
	// race with concurrent LoadOrStore. Old entries are cleaned by their
	// activation goroutines' defer blocks.
	_, ok := s.inflightActivations.Load(uint32(30))
	assert.True(t, ok)
}

func TestLazyCatalogCNState_ResetAllStatesNotifiesPendingResponses(t *testing.T) {
	s := newLazyCatalogCNState()
	_, ch := s.beginCatchingUp(10, nil)

	s.resetAllStates()

	resp := <-ch
	assert.Nil(t, resp)
}

func TestLazyCatalogCNState_BeginPublishesReconnectWaiter(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	seq, response := s.beginCatchingUp(10, nil)
	s.mu.RLock()
	registeredResponse, registered := s.pendingActivationResponses[activationResponseKey{accountID: 10, seq: seq}]
	s.mu.RUnlock()
	require.True(t, registered, "an activation sequence must never be visible without its reconnect waiter")
	require.Equal(t, response, registeredResponse)
	s.resetAllStates()

	select {
	case resp := <-response:
		require.Nil(t, resp, "reset must interrupt the attempt before its TN response arrives")
	default:
		t.Fatal("reconnect notification was lost")
	}
	require.False(t, s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{AccountId: 10, Seq: seq}))
}

func TestLazyCatalogCNState_PendingResponse(t *testing.T) {
	s := newLazyCatalogCNState()

	seq, ch := s.beginCatchingUp(10, nil)
	require.NotNil(t, ch)

	resp := &logtail.ActivateAccountForCatalogResponse{
		AccountId: 10,
		Seq:       seq,
	}
	ok := s.deliverActivationResponse(resp)
	assert.True(t, ok)

	received := <-ch
	assert.Equal(t, uint32(10), received.AccountId)
	assert.Equal(t, seq, received.Seq)

	ok = s.deliverActivationResponse(resp)
	assert.False(t, ok)
}

func TestLazyCatalogCNState_PendingResponseIgnoresStaleSeq(t *testing.T) {
	s := newLazyCatalogCNState()

	seq1, ch1 := s.beginCatchingUp(10, nil)
	require.NotNil(t, ch1)
	require.True(t, s.cleanupFailedActivation(10, seq1))

	seq2, ch2 := s.beginCatchingUp(10, nil)
	require.NotNil(t, ch2)

	ok := s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{
		AccountId: 10,
		Seq:       seq1,
	})
	assert.False(t, ok)

	select {
	case <-ch2:
		t.Fatal("stale response should not be delivered to new waiter")
	default:
	}

	ok = s.deliverActivationResponse(&logtail.ActivateAccountForCatalogResponse{
		AccountId: 10,
		Seq:       seq2,
	})
	require.True(t, ok)
	got := <-ch2
	require.Equal(t, seq2, got.Seq)
}

func TestCanServeAccount(t *testing.T) {
	c := &PushClient{}
	assert.True(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 100}))

	c.lazyCatalog = newLazyCatalogCNState()
	assert.True(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 100}))

	c.lazyCatalog.enable()
	assert.False(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 100}))

	c.lazyCatalog.setAccountReady(10, timestamp.Timestamp{PhysicalTime: 50})
	assert.True(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 50}))
	assert.True(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 100}))
	assert.False(t, c.CanServeAccount(10, timestamp.Timestamp{PhysicalTime: 30}))
}

func TestIsLazyCatalogTableID(t *testing.T) {
	require.True(t, catalog.IsLazyCatalogTableID(catalog.MO_DATABASE_ID))
	require.True(t, catalog.IsLazyCatalogTableID(catalog.MO_TABLES_ID))
	require.True(t, catalog.IsLazyCatalogTableID(catalog.MO_COLUMNS_ID))
	require.False(t, catalog.IsLazyCatalogTableID(catalog.MO_TABLES_LOGICAL_ID_INDEX_ID))
}

func TestReconnectInitialActiveAccounts(t *testing.T) {
	c := &PushClient{lazyCatalog: newLazyCatalogCNState()}
	c.lazyCatalog.setAccountReady(5, timestamp.Timestamp{PhysicalTime: 10})

	require.ElementsMatch(t, []uint32{0, 5}, c.initialCatalogAccounts())
	require.Nil(t, (&PushClient{}).initialCatalogAccounts())
}

func TestLazyCatalogCNStateShouldDelayCatalogCacheApplyEntryInsert(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	s.beginCatchingUp(10, nil)

	accountID, shouldDelay, err := s.shouldDelayCatalogCacheApplyEntry(mustCatalogColumnInsertEntry(t, []uint32{10, 10}))
	require.NoError(t, err)
	require.Equal(t, uint32(10), accountID)
	require.True(t, shouldDelay)

	accountID, shouldDelay, err = s.shouldDelayCatalogCacheApplyEntry(mustCatalogColumnInsertEntry(t, []uint32{20, 20}))
	require.NoError(t, err)
	require.Equal(t, uint32(20), accountID)
	require.False(t, shouldDelay)
}

func TestLazyCatalogCNStateShouldDelayCatalogCacheApplyEntryDelete(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	s.beginCatchingUp(10, nil)

	accountID, shouldDelay, err := s.shouldDelayCatalogCacheApplyEntry(mustCatalogTableDeleteEntry(t, []uint32{10, 10}))
	require.NoError(t, err)
	require.Equal(t, uint32(10), accountID)
	require.True(t, shouldDelay)

	accountID, shouldDelay, err = s.shouldDelayCatalogCacheApplyEntry(mustCatalogTableDeleteEntry(t, []uint32{20, 20}))
	require.NoError(t, err)
	require.Equal(t, uint32(20), accountID)
	require.False(t, shouldDelay)
}

func TestLazyCatalogCNStateShouldDelayCatalogCacheApplyEntryUsesSummary(t *testing.T) {
	s := newLazyCatalogCNState()
	s.enable()
	s.beginCatchingUp(10, nil)

	entry := api.Entry{
		EntryType:  api.Entry_Insert,
		TableId:    catalog.MO_COLUMNS_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
	}
	catalog.SetLazyCatalogEntryAccountSummary(&entry, 10)

	accountID, shouldDelay, err := s.shouldDelayCatalogCacheApplyEntry(entry)
	require.NoError(t, err)
	require.Equal(t, uint32(10), accountID)
	require.True(t, shouldDelay)
}

func mustCatalogColumnInsertEntry(t *testing.T, accountIDs []uint32) api.Entry {
	t.Helper()
	mp := mpool.MustNew("lazy-catalog-cn-columns")
	packer := types.NewPacker()
	defer packer.Close()
	typ := types.T_int64.ToType()
	typEncoded, err := types.Encode(&typ)
	require.NoError(t, err)

	cols := make([]catalog.Column, 0, len(accountIDs))
	for i, accountID := range accountIDs {
		cols = append(cols, catalog.Column{
			AccountId:    accountID,
			DatabaseId:   uint64(100 + i),
			DatabaseName: "db",
			TableId:      uint64(200 + i),
			TableName:    "tbl",
			Name:         string(rune('a' + i)),
			Num:          int32(i),
			Typ:          typEncoded,
			TypLen:       int32(len(typEncoded)),
		})
	}

	bat, err := catalog.GenCreateColumnTuples(cols, mp, packer)
	require.NoError(t, err)
	t.Cleanup(func() { bat.Clean(mp) })

	pbBat, err := batch.Encode(bat)
	require.NoError(t, err)
	return api.Entry{
		EntryType:  api.Entry_Insert,
		TableId:    catalog.MO_COLUMNS_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
		Attrs:      catalog.MoColumnsSchema,
		Bat:        pbBat,
	}
}

func mustCatalogTableDeleteEntry(t *testing.T, accountIDs []uint32) api.Entry {
	t.Helper()
	mp := mpool.MustNew("lazy-catalog-cn-delete")
	packer := types.NewPacker()
	defer packer.Close()

	var batAcc *batch.Batch
	for i, accountID := range accountIDs {
		bat, err := catalog.GenDropTableTuple(
			types.RandomRowid(),
			accountID,
			uint64(200+i),
			uint64(100+i),
			"tbl",
			"db",
			mp,
			packer,
		)
		require.NoError(t, err)
		if batAcc == nil {
			batAcc = bat
			continue
		}
		require.NoError(t, batAcc.UnionOne(bat, 0, mp))
		bat.Clean(mp)
	}
	t.Cleanup(func() { batAcc.Clean(mp) })

	pbBat, err := batch.Encode(batAcc)
	require.NoError(t, err)
	return api.Entry{
		EntryType:  api.Entry_Delete,
		TableId:    catalog.MO_TABLES_ID,
		DatabaseId: catalog.MO_CATALOG_ID,
		Attrs:      catalog.DropTableTupleAttrs,
		Bat:        pbBat,
	}
}
