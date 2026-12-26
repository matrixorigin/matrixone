// Copyright 2022 Matrix Origin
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

package message

import (
	"context"
	"os"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/stretchr/testify/require"
)

type testMessage struct {
	tag       int32
	destroyed *atomic.Int32
}

type accountedTestMessage struct {
	mp     *mpool.MPool
	buffer []byte
}

func (m *accountedTestMessage) Serialize() []byte { return nil }

func (m *accountedTestMessage) Deserialize([]byte) Message { return m }

func (m *accountedTestMessage) NeedBlock() bool { return true }

func (m *accountedTestMessage) GetMsgTag() int32 { return 1 }

func (m *accountedTestMessage) GetReceiverAddr() MessageAddress {
	return AddrBroadCastOnCurrentCN()
}

func (m *accountedTestMessage) DebugString() string { return "accounted test message" }

func (m *accountedTestMessage) Destroy() {
	if m.buffer != nil {
		m.mp.Free(m.buffer)
		m.buffer = nil
	}
}

func (m testMessage) Serialize() []byte {
	return nil
}

func (m testMessage) Deserialize([]byte) Message {
	return m
}

func (m testMessage) NeedBlock() bool {
	return true
}

func (m testMessage) GetMsgTag() int32 {
	return m.tag
}

func (m testMessage) GetReceiverAddr() MessageAddress {
	return AddrBroadCastOnCurrentCN()
}

func (m testMessage) DebugString() string {
	return "test message"
}

func (m testMessage) Destroy() {
	if m.destroyed != nil {
		m.destroyed.Add(1)
	}
}

func TestJoinMapMsgDestroyReleasesJoinMapMemory(t *testing.T) {
	m := mpool.MustNewZero()
	shm, err := hashmap.NewStrHashMap(false, m)
	require.NoError(t, err)

	jm := &JoinMap{
		valid: true,
		shm:   shm,
	}

	JoinMapMsg{Result: NewJoinMapResult(jm), Tag: 1}.Destroy()

	require.Nil(t, jm.shm)
	require.False(t, jm.valid)
	shm.Free()
}

func TestMessageBoardResetDestroysQueuedMessages(t *testing.T) {
	var destroyed atomic.Int32

	mb := NewMessageBoard()
	SendMessage(testMessage{tag: 1, destroyed: &destroyed}, mb)
	SendMessage(testMessage{tag: 2, destroyed: &destroyed}, mb)

	resetBoard := mb.Reset()

	require.Same(t, mb, resetBoard)
	require.Equal(t, int32(2), destroyed.Load())
	require.Empty(t, mb.messages)
	require.Empty(t, mb.waiters)
}

func TestMessageBoardCloseAndDrainRejectsLateMessages(t *testing.T) {
	var destroyed atomic.Int32
	mb := NewMessageBoard()
	SendMessage(testMessage{tag: 1, destroyed: &destroyed}, mb)

	receiver := NewMessageReceiver(
		[]int32{2},
		AddrBroadCastOnCurrentCN(),
		mb,
	)
	waiting := make(chan error, 1)
	go func() {
		_, _, err := receiver.ReceiveMessage(true, context.Background())
		waiting <- err
	}()

	require.True(t, mb.CloseAndDrain())
	require.False(t, mb.CloseAndDrain())
	require.ErrorContains(t, <-waiting, "message board is closed")
	require.Equal(t, int32(1), destroyed.Load())
	require.Empty(t, mb.messages)
	require.Empty(t, mb.waiters)

	SendMessage(testMessage{tag: 2, destroyed: &destroyed}, mb)
	require.Equal(t, int32(2), destroyed.Load())
	require.NotSame(t, mb, mb.Reset())
}

func TestMessageBoardCloseAndDrainRemovesMultiCNRegistration(t *testing.T) {
	center := &MessageCenter{
		StmtIDToBoard: make(map[uuid.UUID]*MessageBoard),
		RwMutex:       &sync.Mutex{},
	}
	stmtID := uuid.New()
	mb := NewMessageBoard().SetMultiCN(center, stmtID)
	require.Same(t, mb, center.StmtIDToBoard[stmtID])

	require.True(t, mb.CloseAndDrain())
	_, ok := center.StmtIDToBoard[stmtID]
	require.False(t, ok)
}

func TestMessageBoardCloseDefersQueuedOwnershipDrain(t *testing.T) {
	mb := NewMessageBoard()
	var destroyed atomic.Int32
	SendMessage(testMessage{tag: 1, destroyed: &destroyed}, mb)

	receiver := NewMessageReceiver(
		[]int32{2},
		AddrBroadCastOnCurrentCN(),
		mb,
	)
	waiting := make(chan error, 1)
	go func() {
		_, _, err := receiver.ReceiveMessage(true, context.Background())
		waiting <- err
	}()

	require.True(t, mb.Close())
	require.False(t, mb.Close())
	require.ErrorContains(t, <-waiting, "message board is closed")
	require.Zero(t, destroyed.Load())
	require.Len(t, mb.messages, 1)

	require.True(t, mb.CloseAndDrain())
	require.False(t, mb.CloseAndDrain())
	require.Equal(t, int32(1), destroyed.Load())
	require.Empty(t, mb.messages)
}

func TestClosedMessageBoardLatePayloadDrainsOriginalGeneration(t *testing.T) {
	registry, err := mpool.NewAllocationAccountRegistry(1, 1)
	require.NoError(t, err)
	account, err := registry.Open(1 << 20)
	require.NoError(t, err)
	mp := mpool.MustNewZero()
	buffer, err := mp.AllocAccounted(64, account, 1, 1)
	require.NoError(t, err)

	mb := NewMessageBoard()
	require.True(t, mb.CloseAndDrain())
	terminal, first, err := registry.CompleteTerminal(account)
	require.True(t, first)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvariant)
	require.Equal(t, uint64(cap(buffer)), terminal.Used)
	require.True(t, registry.AdmissionSuspended())

	// A producer that already owns a payload cannot republish it after the
	// attempt boundary. Destroy performs the physical Free against the account
	// captured by the allocation, even though that generation is now sealed.
	SendMessage(&accountedTestMessage{mp: mp, buffer: buffer}, mb)
	require.False(t, registry.AdmissionSuspended())
	_, ok := registry.Resolve(account.Handle())
	require.False(t, ok)
}

func TestMessageBoardFinalizerDestroysQueuedMessages(t *testing.T) {
	var destroyed atomic.Int32

	func() {
		center := &MessageCenter{
			StmtIDToBoard: make(map[uuid.UUID]*MessageBoard),
			RwMutex:       &sync.Mutex{},
		}
		mb := NewMessageBoard().SetMultiCN(center, uuid.New())
		SendMessage(testMessage{tag: 1, destroyed: &destroyed}, mb)

		newBoard := mb.Reset()
		require.NotSame(t, mb, newBoard)
		require.Empty(t, center.StmtIDToBoard)
	}()

	require.Eventually(t, func() bool {
		runtime.GC()
		debug.FreeOSMemory()
		return destroyed.Load() == 1
	}, 5*time.Second, 20*time.Millisecond)
}

func TestSpillFileRemovalAccounting(t *testing.T) {
	for _, tc := range []struct {
		err      error
		wantErr  error
		releases int
	}{
		{os.ErrPermission, os.ErrPermission, 0},
		{&os.PathError{Op: "remove", Path: "bucket", Err: os.ErrNotExist}, nil, 1},
		{nil, nil, 1},
	} {
		removes, releases := 0, 0
		file := NewReopenableSpillFile(nil, func() error {
			removes++
			return tc.err
		}, 1, 8, func() { releases++ })
		require.ErrorIs(t, file.Close(), tc.wantErr)
		require.Equal(t, tc.releases, releases)
		wantCalls := 1
		if tc.wantErr != nil {
			require.Equal(t, 2, removes)
			tc.err = nil
			wantCalls = 3
		}
		for range 2 {
			require.NoError(t, file.Close())
			require.Equal(t, wantCalls, removes)
			require.Equal(t, 1, releases)
		}
	}
}

func TestAccountedSpillFileOwnership(t *testing.T) {
	var releases atomic.Int32
	mp := mpool.MustNewZero()
	t.Cleanup(func() { mpool.DeleteMPool(mp) })
	newFile := func(t *testing.T) *SpillFile {
		fd, err := os.CreateTemp(t.TempDir(), "test_accounted_spill_*")
		require.NoError(t, err)
		defer fd.Close()
		_, err = fd.Write(make([]byte, 11))
		require.NoError(t, err)
		require.NoError(t, fd.Close())
		name := fd.Name()
		file := NewReopenableSpillFile(
			func(context.Context) (*os.File, error) { return os.Open(name) },
			func() error { return os.Remove(name) },
			7, 11, func() { releases.Add(1) },
		)
		t.Cleanup(func() { require.NoError(t, file.Close()) })
		return file
	}

	t.Run("free_closes_and_releases_once", func(t *testing.T) {
		releases.Store(0)
		file := newFile(t)
		fd, err := file.Open(context.Background())
		require.NoError(t, err)
		registry, err := mpool.NewAllocationAccountRegistry(1, 2)
		require.NoError(t, err)
		account, err := registry.Open(128 << 10)
		require.NoError(t, err)
		filter := NewSpillKeyFilter(mp, account, 1, 1<<20)
		require.NotNil(t, filter)
		require.Positive(t, account.Snapshot().Used)
		jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
		jm.IncRef(1)
		require.NoError(t, jm.SetSpillBuildPayload(SpillBuildPayload{
			KeyFilter: filter,
			Files:     []*SpillFile{file},
			BudgetRef: struct{}{},
		}))
		require.True(t, jm.IsSpilled())
		require.Equal(t, int64(7), file.Rows())
		require.Equal(t, uint64(11), file.Bytes())

		jm.FreeMemory()
		jm.FreeMemory()
		require.Zero(t, account.Snapshot().Used)
		require.Equal(t, int32(1), releases.Load())
		_, err = fd.Stat()
		require.Error(t, err)
		require.NoFileExists(t, fd.Name())
	})

	t.Run("take_moves_complete_ownership", func(t *testing.T) {
		releases.Store(0)
		file := newFile(t)
		jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
		jm.IncRef(1)
		budgetIdentity := &struct{ generation uint64 }{generation: 9}
		require.NoError(t, jm.SetSpillBuildPayload(SpillBuildPayload{
			Files:     []*SpillFile{file},
			BudgetRef: budgetIdentity,
		}))

		payload, err := jm.TakeSpillBuildPayload()
		require.NoError(t, err)
		require.Len(t, payload.Files, 1)
		require.True(t, payload.Files[0].NeedsOpen())
		require.Same(t, budgetIdentity, payload.BudgetRef)
		_, err = jm.TakeSpillBuildPayload()
		require.ErrorIs(t, err, ErrSpillBuildPayloadTaken)
		jm.FreeMemory()
		require.Zero(t, releases.Load())
		require.NoError(t, payload.Close())
		require.NoError(t, payload.Close())
		require.Equal(t, int32(1), releases.Load())
	})

	t.Run("shared_map_rejected_without_ownership_transfer", func(t *testing.T) {
		releases.Store(0)
		file := newFile(t)
		fd, err := file.Open(context.Background())
		require.NoError(t, err)
		jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
		jm.IncRef(2)
		payload := SpillBuildPayload{Files: []*SpillFile{file}, BudgetRef: struct{}{}}

		err = jm.SetSpillBuildPayload(payload)
		require.ErrorIs(t, err, ErrSpillBuildShared)
		require.False(t, jm.IsSpilled())
		jm.FreeMemory()
		require.Zero(t, releases.Load(), "rejected payload must remain caller-owned")
		_, err = fd.Stat()
		require.NoError(t, err)
		require.NoError(t, payload.Close())
		require.Equal(t, int32(1), releases.Load())
	})

	t.Run("missing_budget_reference_is_rejected_without_transfer", func(t *testing.T) {
		releases.Store(0)
		file := newFile(t)
		fd, err := file.Open(context.Background())
		require.NoError(t, err)
		jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
		jm.IncRef(1)
		payload := SpillBuildPayload{Files: []*SpillFile{file}}

		err = jm.SetSpillBuildPayload(payload)
		require.ErrorIs(t, err, ErrSpillBuildBudgetRef)
		require.False(t, jm.IsSpilled())
		jm.FreeMemory()
		require.Zero(t, releases.Load())
		_, err = fd.Stat()
		require.NoError(t, err)
		require.NoError(t, payload.Close())
		require.Equal(t, int32(1), releases.Load())
	})

	t.Run("concurrent_take_moves_files_and_budget_together_once", func(t *testing.T) {
		releases.Store(0)
		file := newFile(t)
		jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
		jm.IncRef(1)
		budgetIdentity := &struct{ generation uint64 }{generation: 11}
		require.NoError(t, jm.SetSpillBuildPayload(SpillBuildPayload{
			Files:     []*SpillFile{file},
			BudgetRef: budgetIdentity,
		}))

		const callers = 16
		type takeResult struct {
			payload SpillBuildPayload
			err     error
		}
		results := make(chan takeResult, callers)
		var wg sync.WaitGroup
		for range callers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				payload, err := jm.TakeSpillBuildPayload()
				results <- takeResult{payload: payload, err: err}
			}()
		}
		wg.Wait()
		close(results)

		var winner SpillBuildPayload
		successes := 0
		for result := range results {
			if result.err == nil {
				successes++
				winner = result.payload
				continue
			}
			require.ErrorIs(t, result.err, ErrSpillBuildPayloadTaken)
		}
		require.Equal(t, 1, successes)
		require.Len(t, winner.Files, 1)
		require.Same(t, budgetIdentity, winner.BudgetRef)
		require.NoError(t, winner.Close())
		require.Equal(t, int32(1), releases.Load())
	})
}

func TestIsDeleted(t *testing.T) {
	t.Run("nil_bitmap", func(t *testing.T) {
		jm := &JoinMap{delRows: nil}
		require.False(t, jm.IsDeleted(0))
		require.False(t, jm.IsDeleted(100))
	})

	t.Run("with_bitmap", func(t *testing.T) {
		var bm bitmap.Bitmap
		bm.Init(bitmapTestMP)
		mustBitmapOK(bm.InitWithSize(64, bitmapTestMP))
		bm.Add(5)
		bm.Add(42)

		jm := &JoinMap{delRows: &bm}
		require.False(t, jm.IsDeleted(0))
		require.True(t, jm.IsDeleted(5))
		require.True(t, jm.IsDeleted(42))
		require.False(t, jm.IsDeleted(10))
	})
}

func BenchmarkJoinMapResidentSpillCheck(b *testing.B) {
	jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mpool.MustNewZero())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if jm.IsSpilled() {
			b.Fatal("resident JoinMap reported spill")
		}
	}
}

func TestJoinMapRefCount(t *testing.T) {
	mp := mpool.MustNewZero()
	shm, err := hashmap.NewStrHashMap(false, mp)
	require.NoError(t, err)

	jm := NewJoinMap(GroupSels{}, nil, shm, nil, nil, mp)
	require.Equal(t, int64(0), jm.GetRefCount())

	jm.IncRef(2)
	require.Equal(t, int64(2), jm.GetRefCount())

	// First Free decrements but doesn't release
	jm.Free()
	require.Equal(t, int64(1), jm.GetRefCount())
	require.True(t, jm.IsValid())

	// Second Free releases memory
	jm.Free()
	require.False(t, jm.IsValid())
	require.Nil(t, jm.shm)
}

func TestJoinMapBuildPayloadChecks(t *testing.T) {
	mp := mpool.MustNewZero()
	build := batch.NewWithSize(3)
	jm := NewJoinMap(GroupSels{}, nil, nil, nil, []*batch.Batch{build}, mp)
	jm.IncRef(1)
	t.Cleanup(func() {
		jm.Free()
		require.Nil(t, jm.payloadColumnChecks)
		require.Zero(t, mp.CurrNB())
	})
	for i, width := range []int{32, 128, 512} {
		build.Vecs[i] = vector.NewVec(types.T_text.ToType(), mp)
		require.NoError(t, vector.AppendBytes(build.Vecs[i], make([]byte, width), false, mp))
	}
	build.SetRowCount(1)

	type checks struct{ fits, exceeds bool }
	const consumers = 8
	results := make(chan checks, consumers)
	jm.IncRef(consumers)
	for range consumers {
		go func() {
			result := checks{!jm.BuildPayloadExceeds(0, 64), jm.BuildPayloadExceeds(1, 64)}
			jm.Free()
			results <- result
		}()
	}
	for range consumers {
		require.Equal(t, checks{true, true}, <-results)
	}
	require.NotZero(t, jm.payloadColumnChecks[0])
	require.NotZero(t, jm.payloadColumnChecks[1])
	require.Zero(t, jm.payloadColumnChecks[2], "unprojected column")
	require.False(t, jm.BuildPayloadExceeds(1, 128), "use the caller's byte limit")
	require.True(t, jm.BuildPayloadExceeds(1, 64))
}

func TestSpillFileTransientRemoval(t *testing.T) {
	removes, releases := 0, 0
	file := NewReopenableSpillFile(nil, func() error {
		removes++
		if removes == 1 {
			return os.ErrPermission
		}
		return nil
	}, 1, 8, func() { releases++ })
	require.NoError(t, file.Close())
	require.NoError(t, file.Close())
	require.Equal(t, 2, removes)
	require.Equal(t, 1, releases)
}

func TestSpillPayloadRemovalRetry(t *testing.T) {
	fail := true
	releases := 0
	file := NewReopenableSpillFile(nil, func() error {
		if fail {
			return os.ErrPermission
		}
		return nil
	}, 1, 8, func() { releases++ })
	payload := SpillBuildPayload{Files: []*SpillFile{nil, file}}
	require.ErrorIs(t, payload.Close(), os.ErrPermission)
	require.Zero(t, releases)
	fail = false
	require.NoError(t, payload.Close())
	require.Nil(t, payload.Files)
	require.Equal(t, 1, releases)
}

func TestJoinMapLoanDelaysFree(t *testing.T) {
	mp := mpool.MustNewZero()
	jm := NewJoinMap(GroupSels{}, nil, nil, nil, nil, mp)
	require.False(t, jm.TryLend(), "never published")
	jm.IncRef(2)
	require.True(t, jm.TryLend())
	freed := make(chan struct{})
	go func() {
		jm.Free()
		jm.Free()
		close(freed)
	}()
	select {
	case <-freed:
		t.Fatal("freed while lent")
	case <-time.After(20 * time.Millisecond):
	}
	require.True(t, jm.IsValid())
	jm.Return()
	<-freed
	require.False(t, jm.TryLend())
}
