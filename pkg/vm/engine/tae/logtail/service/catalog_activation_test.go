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

package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/logtail"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/require"
)

type failedStagingEncoder struct{}

func (failedStagingEncoder) EncodeTo([]byte) error { return errors.New("staging copy failed") }

func TestActivationCopyErrorDoesNotSkipLiveRows(t *testing.T) {
	s := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	transport := newCaptureSession()
	ss, err := s.getSession(mockMorpcStream(transport, 1, 1<<20))
	require.NoError(t, err)
	table := lazyCatalogTableIDs[2]
	require.NoError(t, ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{Table: &table, LazyCatalog: true, InitialActiveAccounts: []uint32{8}}))
	id := MarshalTableID(&table)
	_, gen := ss.RegisterWithGeneration(id, table)
	ok, err := ss.CompleteSubscription(t.Context(), id, gen, mockLogtail(table, timestamp.Timestamp{}), nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetSubscribeResponse())
	w := &activationWindow{buffer: &catalogDeltaBuffer{budget: &s.activationBudget}}
	s.activationWindows[ss] = activationWindows{7: w}
	a := api.Entry{EntryType: api.Entry_Insert, Bat: api.NewBorrowedEncodedBatch(failedStagingEncoder{}, 1)}
	b := mustCatalogColumnInsertEntry(t, []uint32{8})
	catalog.SetLazyCatalogEntryAccountSummary(&a, 7)
	catalog.SetLazyCatalogEntryAccountSummary(&b, 8)
	to := timestamp.Timestamp{PhysicalTime: 100}
	s.publishEvent(t.Context(), event{to: to, logtails: []logtail.TableLogtail{{Table: &table, Ts: &to, Commands: []api.Entry{a, b}}}})
	require.Nil(t, w.buffer)
	require.Zero(t, s.activationBudget.used.Load())
	s.sendReadBarrier(t.Context(), readBarrierEvent{session: ss, timestamp: to, timeout: time.Second, barrierID: 1})
	update := receiveCapturedLogtailResponse(t, transport).GetUpdateResponse()
	require.NotNil(t, update)
	require.Len(t, update.LogtailList, 1)
	require.Len(t, update.LogtailList[0].Commands, 1)
	require.Equal(t, []uint32{8}, mustAccountIDsFromEntry(t, update.LogtailList[0].Commands[0]))
	require.NotNil(t, receiveCapturedLogtailResponse(t, transport).GetReadBarrierResponse())

	// An unroutable live entry is different: even before the reaper runs,
	// the broken session cannot admit any more progress or a barrier ACK.
	b = mustCatalogColumnInsertEntry(t, []uint32{8})
	b.Attrs = nil
	to = to.Next()
	s.publishEvent(t.Context(), event{to: to, logtails: []logtail.TableLogtail{{Table: &table, Ts: &to, Commands: []api.Entry{b}}}})
	require.ErrorIs(t, ss.TrySendProgressResponse(t.Context(), to), context.Canceled)
	require.ErrorIs(t, ss.TrySendReadBarrierResponse(t.Context(), 2, to), context.Canceled)
}

func TestMixedCatalogStagingDoesNotPinLiveResponse(t *testing.T) {
	ids := make([]uint32, 1024)
	ids[len(ids)-1] = 8
	tail := logtail.TableLogtail{Table: &lazyCatalogTableIDs[2], Commands: []api.Entry{mustCatalogColumnInsertEntry(t, ids)}}
	mem := func() int64 {
		return lazyCatalogSubscribeFilterMP.CurrNB() + lazyCatalogSubscribeFilterMP.OnHeapCurrNB()
	}
	live := newLazyCatalogAllowedAccounts(8)
	base := mem()
	measure := func(windows activationWindows) int64 {
		t.Helper()
		out, _, cb, err := filterLazyCatalogPublishRowsInTail(tail, live, windows)
		require.NoError(t, err)
		require.Equal(t, []uint32{8}, mustAccountIDsFromEntry(t, out.Commands[0]))
		held := mem() - base
		closeCallbacks(cb)
		require.Equal(t, base, mem())
		return held
	}
	control := measure(nil)
	for _, limit := range []int64{1024, 64 << 20} {
		w := &activationWindow{buffer: &catalogDeltaBuffer{budget: &catalogBufferBudget{limit: limit}}}
		require.Equal(t, control, measure(activationWindows{0: w}))
		require.Equal(t, limit > 1024, w.buffer != nil)
		w.discard()
	}
}

func TestActivationBudgetAllowsOneEntryAcrossWatermark(t *testing.T) {
	b := &catalogBufferBudget{limit: 2048}
	a := &activationWindow{buffer: &catalogDeltaBuffer{budget: b}}
	other := &activationWindow{buffer: &catalogDeltaBuffer{budget: b}}
	require.True(t, a.reserve(api.Entry{}, 0))
	require.True(t, other.reserve(api.Entry{}, 0))
	require.GreaterOrEqual(t, b.used.Load(), b.limit)
	require.False(t, other.reserve(api.Entry{}, 0))
	require.Nil(t, other.buffer)
	require.Positive(t, b.used.Load(), "discarding one tenant must not release the other's bytes")
	a.discard()
	require.Zero(t, b.used.Load())
}

func TestActivationOverflowYieldsToWaitingTenant(t *testing.T) {
	ts := func(n int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: n} }
	type gap struct {
		from, to timestamp.Timestamp
		resume   chan struct{}
	}
	gaps := make(chan gap, 1)
	collected := make(chan struct{}, 3)
	lt := &controlledLogtailer{tableFn: func(ctx context.Context, table api.TableID, from, to timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
		if from.IsEmpty() {
			collected <- struct{}{}
		} else if table.TbId == lazyCatalogTableIDs[0].TbId {
			g := gap{from, to, make(chan struct{})}
			gaps <- g
			select {
			case <-g.resume:
			case <-ctx.Done():
				return logtail.TableLogtail{}, nil, ctx.Err()
			}
		}
		return logtail.TableLogtail{Table: &table, Ts: &to}, nil, nil
	}}
	s := newUnitLogtailServerWithStart(t, lt, false)
	s.activationTailChan = make(chan *catalogActivationHistory, 1)
	s.activationBudget.limit = 1
	s.cfg.ResponseSendTimeout = 10 * time.Second
	startUnitLogtailServer(t, s, lt)
	waitGap := func(from, to int64) chan struct{} {
		t.Helper()
		select {
		case g := <-gaps:
			require.Equal(t, ts(from).Next(), g.from)
			require.Equal(t, ts(to), g.to)
			return g.resume
		case <-time.After(5 * time.Second):
			t.Fatal("expected activation round did not start")
			return nil
		}
	}
	publish := func(n int64, tails ...logtail.TableLogtail) {
		t.Helper()
		done := make(chan struct{})
		require.NoError(t, lt.notify(ts(n-1), ts(n), func() { close(done) }, tails...))
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("normal sender stalled behind activation")
		}
	}
	makeHistory := func(ss *Session, id uint32) *catalogActivationHistory {
		t.Helper()
		require.True(t, ss.beginLazyCatalogActivation(id, 1))
		h := &catalogActivationHistory{activation: catalogActivation{session: ss, seq: 1, accountID: id, timeout: 10 * time.Second}}
		for i, table := range lazyCatalogTableIDs {
			h.tails[i] = mockLogtail(table, ts(0))
		}
		return h
	}
	s1, err := s.getSession(newCaptureStream(newCaptureSession()))
	require.NoError(t, err)
	transport := newCaptureSession()
	stream := mockMorpcStream(transport, 2, 1024)
	s2, err := s.getSession(stream)
	require.NoError(t, err)
	for _, ss := range []*Session{s1, s2} {
		require.NoError(t, ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{Table: &lazyCatalogTableIDs[0], LazyCatalog: true, InitialActiveAccounts: []uint32{0}}))
	}
	publish(1)
	s.activationTailChan <- makeHistory(s1, 1) // A occupies the only worker.
	a := waitGap(0, 1)
	s.activationTailChan <- makeHistory(s1, 2) // B occupies the only fresh slot.
	require.NoError(t, s.onActivateAccountForCatalog(t.Context(), stream, &logtail.ActivateAccountForCatalogRequest{AccountId: 3, Seq: 1}))
	for range lazyCatalogTableIDs {
		select {
		case <-collected:
		case <-time.After(5 * time.Second):
			t.Fatal("C did not finish the three history pulls")
		}
	}
	// Stage only A's row: neither healthy tenant needs to retry.
	entry := api.Entry{EntryType: api.Entry_Insert}
	catalog.SetLazyCatalogEntryAccountSummary(&entry, 1)
	overflow := logtail.TableLogtail{Table: &lazyCatalogTableIDs[0], Commands: []api.Entry{entry}}
	publish(2, overflow)
	close(a)
	b := waitGap(0, 2)
	require.Eventually(t, func() bool { return len(s.activationTailChan) == 1 }, 5*time.Second, time.Millisecond, "C must enter the fresh FIFO while B holds the worker")
	close(b)
	a = waitGap(1, 2) // A gets another turn even with C ready.
	publish(3, overflow)
	close(a)
	close(waitGap(1, 3)) // C progresses while A is still overflowing.
	for {
		resp := receiveCapturedLogtailResponse(t, transport)
		if ack := resp.GetActivateAccountForCatalogResponse(); ack != nil {
			require.EqualValues(t, 3, ack.AccountId)
			break
		}
		require.NotNil(t, resp.GetUpdateResponse())
	}
	require.NoError(t, s2.sessionCtx.Err())
	close(waitGap(2, 3)) // A is not abandoned.
}

func TestColdActivationsReserveOrdinaryPullCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ordinary := make(chan uint64, 2)
		lt := &controlledLogtailer{tableFn: func(ctx context.Context, table api.TableID, _, _ timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
			if !isLazyCatalogTableID(&table) {
				ordinary <- table.TbId
			}
			<-ctx.Done()
			return logtail.TableLogtail{}, nil, ctx.Err()
		}}
		s := newUnitLogtailServerWithPoolSize(t, lt, 3)
		startUnitLogtailServer(t, s, lt)
		stream := newCaptureStream(newCaptureSession())
		ss, err := s.getSession(stream)
		require.NoError(t, err)
		ss.lazyCatalog.configure([]uint32{0})
		for id := uint32(1); id <= 3; id++ {
			require.NoError(t, s.onActivateAccountForCatalog(t.Context(), stream, &logtail.ActivateAccountForCatalogRequest{AccountId: id, Seq: 1}))
		}
		synctest.Wait()
		require.Len(t, s.pullWorkerPool, 1, "excess cold activations must wait")

		for _, id := range []uint64{100, 101} {
			table := api.TableID{DbId: 10, TbId: id}
			require.NoError(t, s.onSubscription(t.Context(), stream, &logtail.SubscribeRequest{Table: &table}))
		}
		synctest.Wait()
		require.Len(t, ordinary, 2, "both ordinary pulls must start while catalog history is blocked")
		require.ElementsMatch(t, []uint64{100, 101}, []uint64{<-ordinary, <-ordinary})
	})
}

func TestCompletedActivationCanWaitPastPullTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
		s.activationTailChan = make(chan *catalogActivationHistory)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		ss := &Session{sessionCtx: ctx, cancelFunc: cancel}
		ss.lazyCatalog.configure([]uint32{0})
		require.True(t, ss.beginLazyCatalogActivation(1, 1))
		act := catalogActivation{session: ss, accountID: 1, seq: 1, timeout: time.Second}
		go s.pullActivationPhase1(t.Context(), act)
		synctest.Wait()
		time.Sleep(2 * act.timeout) // virtual time, with no queue slot
		synctest.Wait()
		require.NoError(t, ss.sessionCtx.Err())
		require.Empty(t, s.pullWorkerPool)
		h := <-s.activationTailChan
		require.Equal(t, act, h.activation)
		h.abort()
	})
}

func TestParkedActivationOwnsAtMostOnePrefixPerWorker(t *testing.T) {
	s := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	ss, err := s.getSession(newCaptureStream(newCaptureSession()))
	require.NoError(t, err)
	ss.lazyCatalog.configure([]uint32{0})
	windows := activationWindows{}
	s.activationWindows[ss] = windows
	var releases [2]int
	for i := range releases {
		id := uint32(i + 1)
		require.True(t, ss.beginLazyCatalogActivation(id, 1))
		w := &activationWindow{seq: 1}
		windows[id] = w
		h := &catalogActivationHistory{activation: catalogActivation{session: ss, accountID: id, seq: 1}}
		h.closeCBs[0] = func() { releases[i]++ }
		s.finishActivationRound(t.Context(), activationResult{window: w, history: h})
	}
	require.Equal(t, [2]int{0, 1}, releases, "only the first queued prefix fits")
	// A new generation takes over the first parked account before it runs.
	require.True(t, ss.beginLazyCatalogActivation(1, 2))
	newer := &catalogActivationHistory{activation: catalogActivation{session: ss, accountID: 1, seq: 2, timeout: time.Minute}}
	require.True(t, s.beginActivationRound(t.Context(), newer))
	s.finishActivationRound(t.Context(), *(<-s.event.C).activation)
	require.Equal(t, [2]int{1, 1}, releases)
	require.Equal(t, 1, s.activationRetries.Len())
	s.drainCatalogActivations()
	require.Empty(t, ss.lazyCatalog.activatingSeqByAccount)
	require.Equal(t, [2]int{1, 1}, releases)
}

func TestSupersededActivationReleasesStagedSuffix(t *testing.T) {
	s := newUnitLogtailServerWithStart(t, &controlledLogtailer{}, false)
	ss := newCatalogTestSession(t)
	ss.lazyCatalog.configure([]uint32{0})
	require.True(t, ss.beginLazyCatalogActivation(1, 1))
	h := &catalogActivationHistory{activation: catalogActivation{session: ss, accountID: 1, seq: 1, timeout: time.Second}}
	for i, tbl := range lazyCatalogTableIDs {
		h.tails[i] = mockLogtail(tbl, timestamp.Timestamp{})
	}
	releases := 0
	h.closeCBs[0] = func() { releases++ }
	require.True(t, s.beginActivationRound(t.Context(), h))
	w := s.activationWindows[ss][1]
	_, _, cb, err := filterLazyCatalogPublishRowsInTail(logtail.TableLogtail{Table: &lazyCatalogTableIDs[0], Commands: []api.Entry{{EntryType: api.Entry_DataObject}}}, nil, activationWindows{1: w})
	require.NoError(t, err)
	closeCallbacks(cb)
	require.Positive(t, s.activationBudget.used.Load())
	require.True(t, ss.beginLazyCatalogActivation(1, 2))
	s.finishActivationRound(t.Context(), *(<-s.event.C).activation)
	require.Equal(t, 1, releases)
	require.Zero(t, s.activationBudget.used.Load())
	require.Empty(t, s.activationWindows)
	require.True(t, ss.currentActivation(catalogActivation{accountID: 1, seq: 2}))
	require.False(t, ss.lazyCatalog.activeAccounts.contains(1))
}

func TestCheckpointActivationWaitsForDelayedFlush(t *testing.T) {
	before := timestamp.Timestamp{PhysicalTime: 10}
	cut, flush := before.Next(), before.Next().Next()
	entered, resume := make(chan struct{}), make(chan struct{})
	lt := &controlledLogtailer{
		tableFn: func(_ context.Context, tbl api.TableID, _, to timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
			return logtail.TableLogtail{Table: &tbl, Ts: &to, CkpLocation: "covering-checkpoint"}, nil, nil
		},
		barrierFn: func(ctx context.Context) (timestamp.Timestamp, error) {
			close(entered)
			select {
			case <-ctx.Done():
				return timestamp.Timestamp{}, ctx.Err()
			case <-resume:
				return flush, nil
			}
		},
	}
	s := newUnitLogtailServerWithStart(t, lt, false)
	s.waterline.Advance(cut)
	transport := newCaptureSession()
	ss, err := s.getSession(newCaptureStream(transport))
	require.NoError(t, err)
	ss.lazyCatalog.configure([]uint32{0})
	require.True(t, ss.beginLazyCatalogActivation(7, 1))
	h := &catalogActivationHistory{activation: catalogActivation{session: ss, accountID: 7, seq: 1, timeout: time.Second * 10}}
	for i, table := range lazyCatalogTableIDs {
		h.tails[i] = logtail.TableLogtail{Table: &table, Ts: &before, Commands: []api.Entry{{FileName: "covered-prefix"}}}
	}
	require.True(t, s.beginActivationRound(t.Context(), h))
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("checkpoint did not request a publication barrier")
	}
	require.Empty(t, s.event.C, "must not complete while the flush is withheld")
	require.NoError(t, s.NotifyLogtail(cut, flush, nil, logtail.TableLogtail{Table: &lazyCatalogTableIDs[2], Ts: &flush,
		Commands: []api.Entry{{EntryType: api.Entry_DataObject, FileName: "delayed-flush"}}}))
	close(resume)
	e := <-s.event.C
	require.Nil(t, e.activation)
	s.publishEvent(t.Context(), e)
	s.finishActivationRound(t.Context(), *(<-s.event.C).activation)
	ack := receiveCapturedLogtailResponse(t, transport).GetActivateAccountForCatalogResponse()
	require.NotNil(t, ack)
	require.Equal(t, flush, *ack.TargetTs)
	var names []string
	for _, tail := range ack.Tails {
		for _, e := range tail.Commands {
			names = append(names, e.FileName)
		}
	}
	require.Equal(t, []string{"delayed-flush"}, names)
}

func TestRepeatedOverflowsReleaseHistoryBeforeRefreshing(t *testing.T) {
	ss := newCatalogTestSession(t)
	ss.lazyCatalog.configure([]uint32{0})
	require.True(t, ss.beginLazyCatalogActivation(1, 1))
	h := &catalogActivationHistory{activation: catalogActivation{session: ss, accountID: 1, seq: 1, timeout: time.Second}, retries: maxActivationGapRounds - 1}
	closed := 0
	for i, table := range lazyCatalogTableIDs {
		h.tails[i] = mockLogtail(table, timestamp.Timestamp{PhysicalTime: 10})
		h.closeCBs[i] = func() { closed++ }
	}
	calls := 0
	s := newUnitLogtailServerWithStart(t, &controlledLogtailer{tableFn: func(_ context.Context, table api.TableID, from, to timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
		require.Equal(t, len(lazyCatalogTableIDs), closed)
		require.True(t, from.IsEmpty())
		calls++
		return mockLogtail(table, to), nil, nil
	}}, false)
	w := &activationWindow{seq: 1}
	s.activationWindows[ss] = activationWindows{1: w}
	s.finishActivationRound(t.Context(), activationResult{history: h, window: w})
	require.Equal(t, len(lazyCatalogTableIDs), closed, "discard the prefix before waiting in the retry queue")
	h = s.takeActivationRetry(w.queued)
	require.NoError(t, s.prepareActivation(t.Context(), h, timestamp.Timestamp{PhysicalTime: 99}))
	require.Equal(t, len(lazyCatalogTableIDs), calls)
	require.Zero(t, h.retries)
	h.closeAll()
	require.Equal(t, len(lazyCatalogTableIDs), closed)
}

func TestActivationGapDoesNotBlockPublisher(t *testing.T) {
	for _, overflows := range []int{0, 2} {
		t.Run(fmt.Sprintf("overflow_%d", overflows), func(t *testing.T) {
			type pull struct {
				from, to int64
				proceed  chan struct{}
			}
			entered := make(chan pull, 1)
			ts := func(n int64) timestamp.Timestamp { return timestamp.Timestamp{PhysicalTime: n} }
			table := lazyCatalogTableIDs[2]
			published := make(map[int64]api.Entry)
			for i := 0; i <= overflows; i++ {
				count := 1
				if i < overflows {
					count = 256 + i
				}
				ids := make([]uint32, count)
				for j := range ids {
					ids[j] = 1
				}
				e := mustCatalogColumnInsertEntry(t, ids)
				e.Bat = api.NewEncodedBatch(bytes.Clone(e.Bat.Bytes()))
				catalog.SetLazyCatalogEntryAccountSummary(&e, 1)
				published[int64(i+2)] = e
			}
			lt := &controlledLogtailer{tableFn: func(ctx context.Context, tbl api.TableID, from, to timestamp.Timestamp) (logtail.TableLogtail, func(), error) {
				tail := logtail.TableLogtail{Ts: &to, Table: &tbl}
				if tbl.TbId == table.TbId {
					if to.PhysicalTime > 0 && !from.Equal(ts(to.PhysicalTime-1).Next()) {
						return tail, nil, fmt.Errorf("nonexclusive gap start: %v -> %v", from, to)
					}
					p := pull{from.PhysicalTime, to.PhysicalTime, make(chan struct{})}
					select {
					case entered <- p:
					case <-ctx.Done():
						return tail, nil, ctx.Err()
					}
					select {
					case <-p.proceed:
					case <-ctx.Done():
						return tail, nil, ctx.Err()
					}
					tail.Commands = []api.Entry{{EntryType: api.Entry_DataObject, FileName: fmt.Sprint(to.PhysicalTime)}}
					if e, ok := published[to.PhysicalTime]; ok {
						tail.Commands = append(tail.Commands, e)
					}
				}
				return tail, nil, nil
			}}
			s := newUnitLogtailServerWithStart(t, lt, false)
			s.activationBudget.limit = 16 << 10
			startUnitLogtailServer(t, s, lt)
			live, other := newCaptureSession(), newCaptureSession()
			stream := mockMorpcStream(live, 1, 1<<20)
			otherStream := mockMorpcStream(other, 2, 1024)
			ss, err := s.getSession(stream)
			require.NoError(t, err)
			require.NoError(t, ss.configureLazyCatalogSubscription(&logtail.SubscribeRequest{Table: &table, LazyCatalog: true, InitialActiveAccounts: []uint32{2}}))
			id := MarshalTableID(&table)
			_, gen := ss.RegisterWithGeneration(id, table)
			ok, err := ss.CompleteSubscription(t.Context(), id, gen, mockLogtail(table, ts(0)), nil)
			require.NoError(t, err)
			require.True(t, ok)
			require.NotNil(t, receiveCapturedLogtailResponse(t, live).GetSubscribeResponse())
			barrier := func(n int64) {
				lt.mu.Lock()
				lt.now = ts(n)
				lt.mu.Unlock()
				require.NoError(t, s.onReadBarrier(t.Context(), otherStream, &logtail.ReadBarrierRequest{BarrierId: uint64(n)}))
				for {
					resp := receiveCapturedLogtailResponse(t, other)
					if b := resp.GetReadBarrierResponse(); b != nil {
						require.Equal(t, uint64(n), b.BarrierId)
						return
					}
					require.NotNil(t, resp.GetUpdateResponse())
				}
			}
			waitPull := func(from, to int64) chan struct{} {
				select {
				case p := <-entered:
					require.Equal(t, [2]int64{from, to}, [2]int64{p.from, p.to})
					return p.proceed
				case <-time.After(5 * time.Second):
					t.Fatal("worker did not reach expected pull")
					return nil
				}
			}
			row := func(account uint32, data []byte) api.Entry {
				e := api.Entry{EntryType: api.Entry_Insert, Bat: api.NewEncodedBatch(data)}
				catalog.SetLazyCatalogEntryAccountSummary(&e, account)
				return e
			}
			require.NoError(t, s.onActivateAccountForCatalog(t.Context(), stream, &logtail.ActivateAccountForCatalogRequest{AccountId: 1, Seq: 7}))
			phase1 := waitPull(0, 0)
			require.NoError(t, lt.notify(ts(0), ts(1), nil))
			barrier(1)
			close(phase1)
			var want []string
			want = append(want, "0")
			for i := 0; i <= overflows; i++ {
				cut := int64(i + 1)
				gate := waitPull(cut-1, cut)
				want = append(want, fmt.Sprint(cut))
				source := published[cut+1]
				source.Bat = api.NewEncodedBatch(bytes.Clone(source.Bat.Bytes()))
				to := ts(cut + 1)
				released := make(chan struct{})
				require.NoError(t, lt.notify(ts(cut), to, func() { close(released) }, logtail.TableLogtail{Table: &table, Ts: &to, Commands: []api.Entry{source, row(2, []byte{9})}}))
				for {
					update := receiveCapturedLogtailResponse(t, live).GetUpdateResponse()
					require.NotNil(t, update)
					if len(update.LogtailList) == 0 {
						continue
					}
					require.Len(t, update.LogtailList, 1)
					require.Len(t, update.LogtailList[0].Commands, 1)
					require.Equal(t, uint32(2), update.LogtailList[0].Commands[0].LazyCatalogAccountId)
					break
				}
				barrier(cut + 1)
				select {
				case <-released:
				case <-time.After(5 * time.Second):
					t.Fatal("original event pinned by activation")
				}
				source.Bat.Bytes()[0] ^= 0xff // the publisher may recycle its batch
				close(gate)
			}
			ack := receiveCapturedLogtailResponse(t, live).GetActivateAccountForCatalogResponse()
			require.NotNil(t, ack)
			require.Equal(t, ts(int64(overflows+2)), *ack.TargetTs)
			var names []string
			var rows [][]byte
			for _, tail := range ack.Tails {
				for _, e := range tail.Commands {
					if e.EntryType == api.Entry_DataObject {
						names = append(names, e.FileName)
					} else {
						rows = append(rows, e.Bat.Bytes())
					}
				}
			}
			require.Equal(t, want, names)
			require.Len(t, rows, len(published))
			for i, data := range rows {
				require.True(t, bytes.Equal(published[int64(i+2)].Bat.Bytes(), data), "missing or repeated catalog rows at cut %d", i+2)
			}
			require.Eventually(t, func() bool { return s.activationBudget.used.Load() == 0 }, time.Second, time.Millisecond)
			end := ack.TargetTs.Next()
			require.NoError(t, lt.notify(*ack.TargetTs, end, nil, logtail.TableLogtail{Table: &table, Ts: &end, Commands: []api.Entry{row(1, []byte{10})}}))
			update := receiveCapturedLogtailResponse(t, live).GetUpdateResponse()
			require.NotNil(t, update)
			require.Equal(t, uint32(1), update.LogtailList[0].Commands[0].LazyCatalogAccountId)
		})
	}
}
