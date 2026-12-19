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

package multi_update

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type admissionThrottler struct {
	capacity, reserved  int64
	maximum             int64
	batchBytes          int64
	granted, released   int64
	acquires, refreshes int
	invalidRelease      bool
	beforeAcquire       func(*admissionThrottler)
	beforeWait          func(*admissionThrottler)
}

func (m *admissionThrottler) Refresh()         { m.refreshes++ }
func (m *admissionThrottler) ForceRefresh()    { m.refreshes++ }
func (m *admissionThrottler) PrintUsage()      {}
func (m *admissionThrottler) Available() int64 { return m.capacity - m.reserved }
func (m *admissionThrottler) Acquire(size int64) (int64, bool) {
	m.acquires++
	if m.beforeAcquire != nil {
		m.beforeAcquire(m)
	}
	if size > m.Available() {
		return m.Available(), false
	}
	m.reserved += size
	m.granted += size
	return m.Available(), true
}
func (m *admissionThrottler) MaxAcquire() int64 {
	if m.maximum > 0 {
		return m.maximum
	}
	return 1 << 40
}
func (m *admissionThrottler) BatchBytes() int64 {
	if m.batchBytes > 0 {
		return m.batchBytes
	}
	return 64 << 20
}
func (m *admissionThrottler) AcquireContext(ctx context.Context, size int64) error {
	if m.beforeWait != nil {
		m.beforeWait(m)
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if _, ok := m.Acquire(size); ok {
		return nil
	}
	if err := context.Cause(ctx); err != nil {
		return err
	}
	return errors.New("test admission has no release notification")
}
func (m *admissionThrottler) Release(size int64) int64 {
	if size > m.reserved {
		m.invalidRelease = true
	}
	m.reserved -= size
	m.released += size
	return m.Available()
}

func TestS3WriterRejectsWideBatchBeforeCopy(t *testing.T) {
	proc := testutil.NewProc(t)
	t.Cleanup(proc.Free)
	// A constant vector models a >=64 MiB logical batch with only one scalar
	// allocated. Denial must happen before any projection, clone, or FS access.
	vec, err := vector.NewConstFixed(types.T_int64.ToType(), int64(1), 1<<23, proc.Mp())
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vec
	bat.SetRowCount(1 << 23)
	t.Cleanup(func() { bat.Clean(proc.Mp()) })
	require.GreaterOrEqual(t, bat.Size(), 64<<20)
	m := &admissionThrottler{}
	ctx, cancel := context.WithCancel(proc.Ctx)
	t.Cleanup(cancel)
	proc.Ctx = ctx
	m.beforeAcquire = func(m *admissionThrottler) {
		if m.acquires == 2 {
			cancel()
		}
	}
	w := &s3WriterDelegate{
		updateCtxs:     []*MultiUpdateCtx{{InsertCols: []int{0}}},
		insertSinkers:  make([]*colexec.CNS3Writer, 1),
		flushThreshold: 64 << 20,
	}
	w.memController.throttler = m
	t.Cleanup(func() { require.NoError(t, w.free(proc)) })
	err = w.append(proc, process.NewAnalyzer(0, false, false, "admission"), bat)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 2, m.acquires)
	require.Zero(t, m.reserved)
	require.Nil(t, w.insertSinkers[0])
	require.Zero(t, w.batchSize)
}

type writeErrorFS struct {
	fileservice.FileService
	err error
}

func (fs *writeErrorFS) Write(context.Context, fileservice.IOVector) error { return fs.err }

func TestS3WriterMemoryPressure(t *testing.T) {
	for _, mode := range []string{
		"flush and retry", "wait for capacity", "flush error", "cancel before growth",
		"begin retries after flush", "autocommit waits", "begin capacity error",
		"autocommit off capacity error", "begin canceled after retry", "begin oversized request", "autocommit output waits",
	} {
		t.Run(mode, func(t *testing.T) {
			_, ctrl, proc := prepareTestCtx(t, true)
			t.Cleanup(proc.Free)
			fs := proc.GetFileService()
			t.Cleanup(func() { fs.Close(context.Background()) })
			writeErr := errors.New("injected object write failure")
			if mode == "flush error" {
				proc.Base.FileService = &writeErrorFS{FileService: fs, err: writeErr}
			}
			bat := batch.NewWithSize(6)
			t.Cleanup(func() { bat.Clean(proc.Mp()) })
			bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
			bat.Vecs[0] = testutil.MakeInt64Vector([]int64{1, 2}, nil, proc.Mp())
			bat.Vecs[1] = testutil.NewStringVector(2, types.T_varchar.ToType(), proc.Mp(), false, nil, nil)
			bat.Vecs[2] = testutil.NewInt32Vector(2, types.T_int32.ToType(), proc.Mp(), false, nil, nil)
			bat.Vecs[3] = testutil.NewInt32Vector(2, types.T_int32.ToType(), proc.Mp(), false, nil, nil)
			bat.Vecs[4] = testutil.MakeVarcharVector([]string{"1", "2"}, nil, proc.Mp())
			bat.Vecs[5] = testutil.MakeVarcharVector([]string{"1", "2"}, nil, proc.Mp())
			bat.SetRowCount(2)
			tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, true), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
			for i, c := range tc.op.MultiUpdateCtx {
				c.TableDef.TblId = uint64(100 + i)
			}
			t.Cleanup(func() { tc.op.Free(proc, false, nil) })
			require.NoError(t, tc.op.Prepare(proc))
			w := tc.op.ctr.s3Writer
			m := &admissionThrottler{capacity: 1 << 30}
			w.memController.throttler = m
			w.flushThreshold = 64 << 20
			waiting := mode == "wait for capacity" || mode == "autocommit waits"
			if !waiting {
				// Include the existing protocol envelope in this tiny-data fixture.
				output, err := colexec.InsertMetadataFrameLimit(int64(w.flushThreshold), len(w.updateCtxs))
				require.NoError(t, err)
				require.NoError(t, w.reserveMetadata(proc, output, 0))
				require.NoError(t, w.append(proc, tc.op.OpAnalyzer, bat))
				require.Positive(t, m.reserved)
				require.Equal(t, w.retainedBytes(), m.reserved, "data and output keep distinct owners")
			}
			first := append([]*colexec.CNS3Writer(nil), w.insertSinkers...)
			if !waiting {
				for _, sinker := range first {
					require.NotNil(t, sinker)
				}
			}
			beforeAcquires := m.acquires
			beforeReleased := m.released
			m.capacity = m.reserved // the next growth must flush the previous owner
			if mode == "begin retries after flush" || mode == "autocommit waits" ||
				mode == "begin capacity error" || mode == "autocommit off capacity error" || mode == "begin canceled after retry" || mode == "begin oversized request" || mode == "autocommit output waits" {
				options := txn.TxnOptions{Autocommit: true, ByBegin: mode != "autocommit waits" && mode != "autocommit output waits"}
				if mode == "autocommit off capacity error" {
					options = txn.TxnOptions{}
				}
				op := mock_frontend.NewMockTxnOperator(ctrl)
				op.EXPECT().TxnOptions().Return(options).AnyTimes()
				proc.Base.TxnOperator = op
			}
			if mode == "wait for capacity" || mode == "autocommit waits" || mode == "autocommit output waits" {
				m.capacity = 0
				m.beforeWait = func(m *admissionThrottler) { m.capacity = 1 << 30 }
			}
			if mode == "begin capacity error" || mode == "autocommit off capacity error" || mode == "begin canceled after retry" || mode == "begin oversized request" {
				m.capacity = 0
				m.beforeWait = func(*admissionThrottler) { t.Fatal("a transaction must not enqueue behind its own live resources") }
			}
			if mode == "begin oversized request" {
				m.maximum = 1
			}
			if mode == "begin canceled after retry" {
				ctx, cancel := context.WithCancel(proc.Ctx)
				t.Cleanup(cancel)
				proc.Ctx = ctx
				afterRetry := m.acquires + 2
				m.beforeAcquire = func(m *admissionThrottler) {
					if m.acquires == afterRetry {
						cancel()
					}
				}
			}
			if mode == "cancel before growth" {
				ctx, cancel := context.WithCancel(proc.Ctx)
				defer cancel()
				proc.Ctx = ctx
				cancel()
				require.ErrorIs(t, w.append(proc, tc.op.OpAnalyzer, bat), context.Canceled)
				require.Equal(t, beforeAcquires, m.acquires)
			} else if mode == "flush error" {
				require.ErrorIs(t, w.append(proc, tc.op.OpAnalyzer, bat), writeErr)
				require.Equal(t, beforeAcquires+1, m.acquires)
				require.Equal(t, beforeReleased, m.released, "failed flush retains its private vector owner")
			} else if mode == "begin capacity error" || mode == "autocommit off capacity error" {
				var capacity *rscthrottler.WorkingSetCapacityError
				require.ErrorAs(t, w.append(proc, tc.op.OpAnalyzer, bat), &capacity)
				require.Positive(t, capacity.Minimum)
				require.Less(t, capacity.Minimum, m.MaxAcquire(), "temporary pressure is not an oversized request")
				require.Zero(t, capacity.Available)
				require.Zero(t, m.reserved)
				require.Equal(t, 2, bat.RowCount(), "the caller still owns the input when admission fails")
			} else if mode == "begin canceled after retry" {
				require.ErrorIs(t, w.append(proc, tc.op.OpAnalyzer, bat), context.Canceled)
			} else if mode == "begin oversized request" {
				var tooLarge *rscthrottler.RequestTooLargeError
				require.ErrorAs(t, w.append(proc, tc.op.OpAnalyzer, bat), &tooLarge)
				require.Greater(t, tooLarge.Requested, tooLarge.Maximum)
				require.Equal(t, int64(1), tooLarge.Maximum)
			} else {
				require.NoError(t, w.append(proc, tc.op.OpAnalyzer, bat))
				if waiting {
					require.NoError(t, w.append(proc, tc.op.OpAnalyzer, bat))
				}
				for i, sinker := range w.insertSinkers {
					require.NotSame(t, first[i], sinker)
				}
				if !waiting {
					require.NotNil(t, w.metadataSpool, "first flush stays available for replay while Build continues")
				}
				m.capacity = 1 << 30 // Replay owns one decoded frame after source D retires.
				rows := map[uint64]uint64{}
				for {
					require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
					if w.outputBat == nil {
						break
					}
					tables := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[1])
					counts := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[2])
					for i, table := range tables {
						rows[table] += counts[i]
					}
				}
				for _, c := range w.updateCtxs {
					require.Equal(t, uint64(4), rows[c.TableDef.TblId], "each source row published once for main and indexes")
				}
				require.NoError(t, w.reset(proc))
				require.Zero(t, w.retainedBytes())
				require.Zero(t, m.reserved)
				m.capacity = 1 << 30
				require.NoError(t, w.append(proc, tc.op.OpAnalyzer, bat))
			}

			require.NoError(t, w.free(proc))
			require.Zero(t, m.reserved)
			require.Equal(t, m.granted, m.released)
			require.False(t, m.invalidRelease)
		})
	}
}

func TestS3WriterLegacyInsertDoesNotFragmentAtFlushThreshold(t *testing.T) {
	_, ctrl, proc := prepareTestCtx(t, true)
	t.Cleanup(proc.Free)
	fs := proc.GetFileService()
	t.Cleanup(func() { fs.Close(context.Background()) })

	tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, true), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
	for i, c := range tc.op.MultiUpdateCtx {
		c.TableDef.TblId = uint64(200 + i)
	}
	t.Cleanup(func() { tc.op.Free(proc, false, nil) })
	require.NoError(t, tc.op.Prepare(proc))
	w := tc.op.ctr.s3Writer
	m := &admissionThrottler{capacity: 1 << 30}
	w.memController.throttler = m
	// Set a small flushThreshold below the per-sinker 128 MiB auto-spill threshold.
	// Without ImportMemory, insert sinkers must not be flushed/closed at flushThreshold.
	w.flushThreshold = 1024

	makeBatch := func(base int64) *batch.Batch {
		bat := batch.NewWithSize(6)
		bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{base, base + 1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("a", 800), strings.Repeat("b", 800)}, nil, proc.Mp())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
		bat.Vecs[3] = testutil.MakeInt32Vector([]int32{3, 4}, nil, proc.Mp())
		bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%d", base), fmt.Sprintf("u%d", base+1)}, nil, proc.Mp())
		bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%d", base), fmt.Sprintf("s%d", base+1)}, nil, proc.Mp())
		bat.SetRowCount(2)
		return bat
	}

	b1 := makeBatch(1)
	defer b1.Clean(proc.Mp())
	require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b1))
	first := append([]*colexec.CNS3Writer(nil), w.insertSinkers...)
	for _, s := range first {
		require.NotNil(t, s)
	}

	b2 := makeBatch(10)
	defer b2.Clean(proc.Mp())
	require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b2))
	for i, s := range w.insertSinkers {
		require.Same(t, first[i], s, "legacy insert sinkers must stay open across flushThreshold to avoid tiny L0 objects")
	}
	require.Nil(t, w.metadataSpool, "no premature insert object metadata should be flushed before sinker threshold or EOF")

	rows := map[uint64]uint64{}
	objects := map[uint64]int{}
	for {
		require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
		if w.outputBat == nil {
			break
		}
		tables := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[1])
		counts := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[2])
		for i, table := range tables {
			rows[table] += counts[i]
			decoded := batch.NewOffHeapEmpty()
			require.NoError(t, decoded.UnmarshalBinary(w.outputBat.Vecs[4].GetBytesAt(i)))
			objects[table] += decoded.Vecs[1].Length()
			decoded.Clean(proc.Mp())
		}
	}
	for _, c := range w.updateCtxs {
		require.Equal(t, uint64(4), rows[c.TableDef.TblId])
		require.Equal(t, 1, objects[c.TableDef.TblId], "all rows should coalesce into one ObjectStats per table instead of per-batch fragments")
	}
	require.NoError(t, w.free(proc))
	require.Zero(t, m.reserved)
	require.Equal(t, m.granted, m.released)
	require.False(t, m.invalidRelease)
}

func TestS3WriterLegacyInsertPreReservesSpillMemory(t *testing.T) {
	makeWideBatch := func(proc *process.Process, base int64, payloadLen int) *batch.Batch {
		bat := batch.NewWithSize(6)
		bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{base, base + 1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("a", payloadLen), strings.Repeat("b", payloadLen)}, nil, proc.Mp())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
		bat.Vecs[3] = testutil.MakeInt32Vector([]int32{3, 4}, nil, proc.Mp())
		bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%d", base), fmt.Sprintf("u%d", base+1)}, nil, proc.Mp())
		bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%d", base), fmt.Sprintf("s%d", base+1)}, nil, proc.Mp())
		bat.SetRowCount(2)
		return bat
	}

	t.Run("reserves spill peak when crossing bufferBytes", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, true), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(300 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30, batchBytes: 4 << 10}
		w.memController.throttler = m
		w.insertSinkerThreshold = 16 << 10

		b1 := makeWideBatch(proc, 1, 1200)
		defer b1.Clean(proc.Mp())
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b1))
		require.Zero(t, w.insertSpillReserve(), "staged run within bufferBytes needs no extra spill reserve")
		require.Equal(t, w.retainedBytes(), m.reserved)

		b2 := makeWideBatch(proc, 10, 1200)
		defer b2.Clean(proc.Mp())
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b2))
		require.Positive(t, w.insertSpillReserve(), "crossing bufferBytes must pre-reserve merge/upload spill peak")
		require.Equal(t, w.chargedBytes(), m.reserved)
		require.Greater(t, m.reserved, w.retainedBytes())

		// Crossing threshold auto-spills and immediately releases the spill reserve.
		for base := int64(20); base < 100; base += 10 {
			bx := makeWideBatch(proc, base, 1200)
			err := w.append(proc, tc.op.OpAnalyzer, bx)
			bx.Clean(proc.Mp())
			require.NoError(t, err)
		}
		for {
			require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
			if w.outputBat == nil {
				break
			}
		}
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})

	t.Run("flushes instead of spilling unbudgeted under tight capacity", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, true), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(310 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30, batchBytes: 4 << 10}
		w.memController.throttler = m
		w.insertSinkerThreshold = 16 << 10

		b1 := makeWideBatch(proc, 1, 1200)
		defer b1.Clean(proc.Mp())
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b1))
		firstSinker := w.insertSinkers[0]
		require.NotNil(t, firstSinker)

		// Capacity fits b1 + b2 copy, but NOT the spill reserve required to cross bufferBytes.
		b2 := makeWideBatch(proc, 10, 1200)
		defer b2.Clean(proc.Mp())
		m.capacity = m.reserved + w.appendAllocation(b2, 4<<10) - 1
		m.beforeWait = func(*admissionThrottler) {
			t.Fatal("must flush staged <=bufferBytes run instead of waiting for spill reserve")
		}
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b2))
		require.NotSame(t, firstSinker, w.insertSinkers[0], "pressure must flush and reopen sinker at <=bufferBytes")
		require.Zero(t, w.insertSpillReserve())

		m.capacity = 1 << 30
		m.beforeWait = nil
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})
}

func TestS3WriterLegacyAutoSpillBoundedFramesAndCleanupOwnership(t *testing.T) {
	makeBatch := func(proc *process.Process, base int64) *batch.Batch {
		bat := batch.NewWithSize(6)
		bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{base, base + 1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("x", 1500), strings.Repeat("y", 1500)}, nil, proc.Mp())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
		bat.Vecs[3] = testutil.MakeInt32Vector([]int32{3, 4}, nil, proc.Mp())
		bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%06d", base), fmt.Sprintf("u%06d", base+1)}, nil, proc.Mp())
		bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%06d", base), fmt.Sprintf("s%06d", base+1)}, nil, proc.Mp())
		bat.SetRowCount(2)
		return bat
	}

	t.Run("incremental per-object frames fit tight MaxAcquire", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, true), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(400 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		for i := int64(0); i < 8; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		require.NotNil(t, w.metadataSpool, "auto-spilled objects must be harvested incrementally before EOF")

		// Enforce a tight MaxAcquire that fits one single-object frame (4x) under explicit txn.
		op := mock_frontend.NewMockTxnOperator(ctrl)
		op.EXPECT().TxnOptions().Return(txn.TxnOptions{Autocommit: true, ByBegin: true}).AnyTimes()
		proc.Base.TxnOperator = op
		m.maximum = 16 << 10

		rows := map[uint64]uint64{}
		objects := map[uint64]int{}
		frames := 0
		for {
			require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
			if w.outputBat == nil {
				break
			}
			frames++
			require.Equal(t, 1, w.outputBat.RowCount())
			table := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[1])[0]
			count := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[2])[0]
			rows[table] += count
			decoded := batch.NewOffHeapEmpty()
			require.NoError(t, decoded.UnmarshalBinary(w.outputBat.Vecs[4].GetBytesAt(0)))
			require.Equal(t, 1, decoded.Vecs[1].Length(), "each spooled legacy insert frame must hold one ObjectStats")
			objects[table] += decoded.Vecs[1].Length()
			decoded.Clean(proc.Mp())
		}
		require.Greater(t, objects[400], 2, "main table should have auto-spilled multiple objects")
		require.Greater(t, frames, 3)
		for _, c := range w.updateCtxs {
			require.Equal(t, uint64(16), rows[c.TableDef.TblId])
		}
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})

	t.Run("collectInsertStats failure deletes unspooled stats and free deletes spooled undelivered", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(410 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		// Produce two spooled auto-spilled objects plus one staged tail object.
		for i := int64(0); i < 4; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		// Sync main sinker to get one more persisted ObjectStats, then cancel ctx before collectInsertStats.
		_, err := w.insertSinkers[0].Sync(proc.Ctx)
		require.NoError(t, err)
		stats, err := w.insertSinkers[0].TakeCompletedStats()
		require.NoError(t, err)
		require.NotEmpty(t, stats)

		ctx, cancel := context.WithCancel(proc.Ctx)
		cancel()
		proc.Ctx = ctx
		w.cleanupUnpublished = true
		require.ErrorIs(t, w.collectInsertStats(proc, 0, stats), context.Canceled)

		// The taken-but-unspooled object must already be deleted.
		for _, st := range stats {
			_, statErr := fs.StatFile(context.Background(), st.ObjectName().String())
			require.Error(t, statErr, "unspooled object taken from sinker must be deleted on failure")
		}

		// Free must delete all previously spooled-but-undelivered objects as well.
		require.NoError(t, w.free(proc))
		entries, listErr := fileservice.SortedList(fs.List(context.Background(), ""))
		require.NoError(t, listErr)
		require.Empty(t, entries, "no unpublished objects should remain on fs after failure and free")
	})

	t.Run("partial Eval delivery preserves delivered object and deletes undelivered", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		tc.op.MultiUpdateCtx[0].TableDef.TblId = 420
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		for i := int64(0); i < 4; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		// Read exactly one frame, then abort/free before draining remaining frames.
		require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
		require.NotNil(t, w.outputBat)
		decoded := batch.NewOffHeapEmpty()
		require.NoError(t, decoded.UnmarshalBinary(w.outputBat.Vecs[4].GetBytesAt(0)))
		deliveredStats := objectio.ObjectStats(decoded.Vecs[1].GetBytesAt(0))
		deliveredObj := deliveredStats.ObjectName().String()
		decoded.Clean(proc.Mp())

		require.NoError(t, w.free(proc))
		entries, listErr := fileservice.SortedList(fs.List(context.Background(), ""))
		require.NoError(t, listErr)
		require.Len(t, entries, 1, "only the already-delivered frame's object should survive partial Eval cleanup")
		require.Equal(t, deliveredObj, entries[0].Name)
	})
}

func TestPartitionMultiUpdateReclaimsSiblingWritersUnderMemoryPressure(t *testing.T) {
	for _, explicitTxn := range []bool{false, true} {
		name := "autocommit"
		if explicitTxn {
			name = "explicit_txn"
		}
		t.Run(name, func(t *testing.T) {
			_, ctrl, proc := prepareTestCtx(t, true)
			t.Cleanup(proc.Free)
			fs := proc.GetFileService()
			t.Cleanup(func() { fs.Close(context.Background()) })

			if explicitTxn {
				op := mock_frontend.NewMockTxnOperator(ctrl)
				op.EXPECT().TxnOptions().Return(txn.TxnOptions{Autocommit: true, ByBegin: true}).AnyTimes()
				proc.Base.TxnOperator = op
			}

			tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
			for i, c := range tc.op.MultiUpdateCtx {
				c.TableDef.TblId = uint64(500 + i)
			}
			t.Cleanup(func() { tc.op.Free(proc, false, nil) })
			require.NoError(t, tc.op.Prepare(proc))

			partOp := &PartitionMultiUpdate{
				raw:     tc.op,
				writers: make(map[partitionWriterKey]*s3WriterDelegate, 2),
			}
			t.Cleanup(func() { partOp.freePartitionWriters(proc, false) })

			w1, err := partOp.getS3Writer(proc.GetService(), 1)
			require.NoError(t, err)
			w2, err := partOp.getS3Writer(proc.GetService(), 2)
			require.NoError(t, err)

			m := &admissionThrottler{capacity: 1 << 30}
			w1.memController.throttler = m
			w2.memController.throttler = m

			makeBatch := func(base int64) *batch.Batch {
				bat := batch.NewWithSize(6)
				bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
				bat.Vecs[0] = testutil.MakeInt64Vector([]int64{base, base + 1}, nil, proc.Mp())
				bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("p", 512), strings.Repeat("q", 512)}, nil, proc.Mp())
				bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
				bat.Vecs[3] = testutil.MakeInt32Vector([]int32{3, 4}, nil, proc.Mp())
				bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%d", base), fmt.Sprintf("u%d", base+1)}, nil, proc.Mp())
				bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%d", base), fmt.Sprintf("s%d", base+1)}, nil, proc.Mp())
				bat.SetRowCount(2)
				return bat
			}

			b1 := makeBatch(1)
			defer b1.Clean(proc.Mp())
			require.NoError(t, w1.append(proc, tc.op.OpAnalyzer, b1))
			w1Reserved := m.reserved
			require.Positive(t, w1Reserved)

			b2 := makeBatch(100)
			defer b2.Clean(proc.Mp())
			w2Need := w2.appendAllocation(b2, m.BatchBytes())
			require.Positive(t, w2Need)

			// Each single-partition append fits comfortably alone, but sibling w1's
			// retained credits leave insufficient room for w2 without reclaiming w1.
			m.capacity = max(w1Reserved, w2Need) + 1024
			require.Less(t, m.Available(), w2Need)
			m.beforeWait = func(*admissionThrottler) {
				t.Fatal("partition writer must reclaim sibling writers before waiting on its own credits")
			}

			require.NoError(t, w2.append(proc, tc.op.OpAnalyzer, b2))
			require.Zero(t, w1.chargedBytes(), "sibling partition writer must have been reclaimed")
			require.NotNil(t, w1.metadataSpool, "reclaimed sibling must preserve its spooled metadata")

			// Drain both partitions and verify all rows are published.
			m.capacity = 1 << 30
			m.beforeWait = nil
			rows := map[uint64]uint64{}
			for _, w := range []*s3WriterDelegate{w1, w2} {
				for {
					require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
					if w.outputBat == nil {
						break
					}
					tables := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[1])
					counts := vector.MustFixedColNoTypeCheck[uint64](w.outputBat.Vecs[2])
					for i, tbl := range tables {
						rows[tbl] += counts[i]
					}
				}
			}
			for _, c := range w1.updateCtxs {
				require.Equal(t, uint64(4), rows[c.TableDef.TblId])
			}
			partOp.freePartitionWriters(proc, false)
			require.Zero(t, m.reserved)
			require.Equal(t, m.granted, m.released)
			require.False(t, m.invalidRelease)
		})
	}
}

type failOnceDeleteFS struct {
	fileservice.FileService
	failRemaining atomic.Int32
	err           error
}

func (fs *failOnceDeleteFS) Delete(ctx context.Context, paths ...string) error {
	if fs.failRemaining.Add(-1) >= 0 {
		return fs.err
	}
	return fs.FileService.Delete(ctx, paths...)
}

func TestS3WriterLegacyInsertFirstAndOversizedWideRowPreReservesSpillMemory(t *testing.T) {
	makeSingleWideRow := func(proc *process.Process, id int64, payloadLen int) *batch.Batch {
		bat := batch.NewWithSize(6)
		bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{id}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("w", payloadLen)}, nil, proc.Mp())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
		bat.Vecs[3] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
		bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%d", id)}, nil, proc.Mp())
		bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%d", id)}, nil, proc.Mp())
		bat.SetRowCount(1)
		return bat
	}

	t.Run("first wide row and reopened oversized row pre-acquire spill peak before Write and Sync", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(600 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		const unit int64 = 4 << 10
		const runLimit int64 = 16 << 10
		m := &admissionThrottler{capacity: 1 << 30, batchBytes: unit}
		w.memController.throttler = m
		w.insertSinkerThreshold = int(runLimit)

		// First append (insertSinkers == nil): single 8 KiB row exceeds unit (4 KiB), < runLimit (16 KiB).
		wide1 := makeSingleWideRow(proc, 1, 8<<10)
		defer wide1.Clean(proc.Mp())
		proj1 := wide1.SelectColumns(w.updateCtxs[0].InsertCols, nil)
		attrTypes := make([]types.Type, len(proj1.Vecs))
		for col, vec := range proj1.Vecs {
			attrTypes[col] = *vec.GetType()
		}
		wantPeak1 := ioutil.LegacySpillMemoryPeakForSchema(attrTypes, w.sortIndexes[0], 0, unit, runLimit, proj1)
		require.Positive(t, wantPeak1)

		var grantedBeforeFirstWrite int64
		m.beforeAcquire = func(m *admissionThrottler) {
			grantedBeforeFirstWrite = m.reserved
		}
		require.Nil(t, w.insertSinkers[0])
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, wide1))
		require.Zero(t, grantedBeforeFirstWrite)
		// Before EOF Sync runs, reserved credit must already cover retained + spill peak.
		require.GreaterOrEqual(t, m.reserved, w.retainedBytes()+wantPeak1,
			"first wide row must acquire spill reserve before Write and hold it until Sync")
		require.Equal(t, w.chargedBytes(), m.reserved)

		// Reopen after closing sinkers (simulating pressure flush) and append a single 24 KiB row (> runLimit=16 KiB).
		require.NoError(t, w.flushForReclaim(proc, tc.op.OpAnalyzer))
		require.Nil(t, w.insertSinkers[0])
		require.Zero(t, m.reserved)

		oversized := makeSingleWideRow(proc, 2, 24<<10)
		defer oversized.Clean(proc.Mp())
		proj2 := oversized.SelectColumns(w.updateCtxs[0].InsertCols, nil)
		atRunLimit := makeSingleWideRow(proc, 99, 16<<10)
		defer atRunLimit.Clean(proc.Mp())
		wantPeakRunLimit := ioutil.LegacySpillMemoryPeakForSchema(attrTypes, w.sortIndexes[0], 0, unit, runLimit, atRunLimit.SelectColumns(w.updateCtxs[0].InsertCols, nil))
		wantPeakOversized := ioutil.LegacySpillMemoryPeakForSchema(attrTypes, w.sortIndexes[0], 0, unit, runLimit, proj2)
		require.Greater(t, wantPeakOversized, wantPeakRunLimit,
			"indivisible row larger than runLimit must predict peak from actual row size, not cap to runLimit")

		// Observe actual granted credit BEFORE the oversized row spills inside Write.
		var maxGranted int64
		m.beforeAcquire = nil
		beforeGranted := m.granted
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, oversized))
		maxGranted = m.granted - beforeGranted
		require.GreaterOrEqual(t, maxGranted, wantPeakOversized,
			"reopened writer must acquire full oversized-row spill reserve before Write auto-spills")

		for {
			require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
			if w.outputBat == nil {
				break
			}
		}
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})

	t.Run("PipelineFlushKey and faultInjected keep original delegate flush boundary", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer

		require.True(t, w.legacyBulkInsert(proc))
		origCtx := proc.Ctx
		proc.Ctx = context.WithValue(origCtx, ioutil.PipelineFlushKey, true)
		require.False(t, w.legacyBulkInsert(proc), "PipelineFlushKey must not bypass delegate flush")
		proc.Ctx = origCtx
		w.faultInjected = true
		require.False(t, w.legacyBulkInsert(proc), "faultInjected must keep synchronized delegate flush")
	})

	t.Run("base table spill releases merge buffer and preserves pending index spill reserve", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(605 + i)
		}
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		const unit int64 = 4 << 10
		const runLimit int64 = 16 << 10
		m := &admissionThrottler{capacity: 1 << 30, batchBytes: unit}
		w.memController.throttler = m
		w.insertSinkerThreshold = int(runLimit)

		// Both base table and unique index receive ~1 KiB per row (base is slightly
		// wider), so both approach runLimit together and base spills first while
		// the unique index stays staged > unit awaiting its next spill.
		makeDualNearLimitBatch := func(id int64) *batch.Batch {
			bat := batch.NewWithSize(6)
			bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
			bat.Vecs[0] = testutil.MakeInt64Vector([]int64{id}, nil, proc.Mp())
			bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("b", 1100)}, nil, proc.Mp())
			bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1}, nil, proc.Mp())
			bat.Vecs[3] = testutil.MakeInt32Vector([]int32{2}, nil, proc.Mp())
			bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%04d_%s", id, strings.Repeat("k", 900))}, nil, proc.Mp())
			bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%d", id)}, nil, proc.Mp())
			bat.SetRowCount(1)
			return bat
		}

		baseSpilled := false
		for id := int64(1); id <= 30; id++ {
			b := makeDualNearLimitBatch(id)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
			// Right after base table auto-spills while unique index is still staged > unit,
			// granted credit must still cover retainedBytes + index's full spill reserve.
			require.GreaterOrEqual(t, m.reserved, w.chargedBytes(),
				"reserved credit must never fall below retainedBytes + remaining sinker spill reserve")
			if w.metadataSpool != nil && w.insertSinkers[1].StagedSize() > unit && w.insertSinkers[0].StagedSize() < unit {
				baseSpilled = true
				require.Positive(t, w.insertSpillReserve())
				require.Equal(t, w.chargedBytes(), m.reserved)
				break
			}
		}
		require.True(t, baseSpilled, "expected base table to spill while unique index remained staged above unit")

		for {
			require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
			if w.outputBat == nil {
				break
			}
		}
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})

	t.Run("small tail flush reuses free-list buffer without extra allocation", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		tc.op.MultiUpdateCtx[0].TableDef.TblId = 606
		t.Cleanup(func() { tc.op.Free(proc, false, nil) })
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		const unit int64 = 4 << 10
		const runLimit int64 = 16 << 10
		m := &admissionThrottler{capacity: 1 << 30, batchBytes: unit}
		w.memController.throttler = m
		w.insertSinkerThreshold = int(runLimit)

		// First trigger a large-run auto-spill so insertFreeLists[0] holds warm reusable buffers,
		// then append one small row leaving a tail strictly <= unit.
		for id := int64(1); id <= 12 && w.metadataSpool == nil; id++ {
			b := makeSingleWideRow(proc, id, 2000)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		require.NotNil(t, w.metadataSpool)
		tailRow := makeSingleWideRow(proc, 100, 1500)
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, tailRow))
		tailRow.Clean(proc.Mp())
		require.Positive(t, w.insertFreeLists[0].Len(), "prior spill should leave warm buffer in free list")
		require.LessOrEqual(t, w.insertSinkers[0].StagedSize(), unit)
		require.Zero(t, w.insertSpillReserve(), "small tail <= unit holds zero extra spill reserve")

		// Measure peak live bytes on ownedMP DURING flushTail (before closeInsertSinkers
		// frees the buffers), so any fresh temporary merge buffer allocation is caught.
		mpBefore := w.ownedMP.AllocatedBytes()
		peakEpoch := w.ownedMP.StartResourcePeakEpoch()
		m.capacity = m.reserved
		require.NoError(t, w.flushTail(proc, tc.op.OpAnalyzer))
		peakDuringFlush, ok := w.ownedMP.EndResourcePeakEpoch(peakEpoch)
		require.True(t, ok)
		require.LessOrEqual(t, int64(peakDuringFlush), mpBefore,
			"small tail flush must reuse free-list buffer without exceeding pre-flush ownedMP peak")

		m.capacity = 1 << 30
		for {
			require.NoError(t, w.readMetadataFrame(proc))
			if w.outputBat == nil {
				break
			}
		}
		require.NoError(t, w.free(proc))
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
		require.False(t, m.invalidRelease)
	})
}

type engineWithCleanupRegistry struct {
	engine.Engine
	registry *colexec.LocalInsertObjectRegistry
}

func (e *engineWithCleanupRegistry) LocalInsertObjectRegistry() *colexec.LocalInsertObjectRegistry {
	return e.registry
}

func TestMultiUpdateTerminalFreeHandsOffPendingObjects(t *testing.T) {
	for _, partitioned := range []bool{false, true} {
		t.Run(fmt.Sprintf("partitioned=%t", partitioned), func(t *testing.T) {
			_, ctrl, proc := prepareTestCtx(t, true)
			t.Cleanup(proc.Free)
			baseFS := proc.GetFileService()
			t.Cleanup(func() { baseFS.Close(context.Background()) })
			sharedFS, err := colexec.GetSharedFSFromProc(proc)
			require.NoError(t, err)
			flaky := &failOnceDeleteFS{FileService: sharedFS, err: errors.New("injected delete failure")}
			proc.Base.FileService = flaky

			// Keep the background loop stopped so we can observe ownership
			// after Free, then exercise the registry's shutdown drain.
			workerCtx, stopWorker := context.WithCancel(t.Context())
			stopWorker()
			registry := colexec.NewLocalInsertObjectRegistry(workerCtx, flaky, 1)
			tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
			tc.op.Engine = &engine.EntireEngine{Engine: &engineWithCleanupRegistry{Engine: tc.op.Engine, registry: registry}}
			require.NoError(t, tc.op.Prepare(proc))
			writer := tc.op.ctr.s3Writer

			var op vm.Operator = tc.op
			if partitioned {
				part := &PartitionMultiUpdate{raw: tc.op, writers: map[partitionWriterKey]*s3WriterDelegate{{tableID: 1}: writer}}
				tc.op.ctr.s3Writer = nil
				op = part
			}

			id := objectio.MockObjectName().SegmentId()
			save := func(suffix uint16) string {
				name := objectio.BuildObjectName(&id, suffix).String()
				require.NoError(t, sharedFS.Write(t.Context(), fileservice.IOVector{
					FilePath: name, Entries: []fileservice.IOEntry{{Size: 1, Data: []byte{1}}},
				}))
				return name
			}
			unpublished := save(7)
			unrelated := save(0)
			writer.pendingCleanupObjects = []string{unpublished}
			flaky.failRemaining.Store(2)
			op.Reset(proc, true, flaky.err)
			require.Equal(t, []string{unpublished}, writer.pendingCleanupObjects)
			op.Free(proc, true, flaky.err)
			require.Empty(t, writer.pendingCleanupObjects, "cleanup ownership must leave the freed writer")
			require.Error(t, registry.CheckCleanupCapacity())
			_, err = sharedFS.StatFile(t.Context(), unpublished)
			require.NoError(t, err, "both foreground deletions failed")

			cleanupCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			require.NoError(t, registry.Close(cleanupCtx))
			_, err = sharedFS.StatFile(t.Context(), unpublished)
			require.True(t, moerr.IsMoErrCode(err, moerr.ErrFileNotFound), "the exact unpublished filename must be reclaimed: %v", err)
			_, err = sharedFS.StatFile(t.Context(), unrelated)
			require.NoError(t, err)
		})
	}
}

func TestMultiUpdateResetCleansUpUnpublishedObjectsAndRetriesDeleteFailure(t *testing.T) {
	makeBatch := func(proc *process.Process, base int64) *batch.Batch {
		bat := batch.NewWithSize(6)
		bat.Attrs = []string{"a", "b", "c", "d", "uk_pk", "sk_pk"}
		bat.Vecs[0] = testutil.MakeInt64Vector([]int64{base, base + 1}, nil, proc.Mp())
		bat.Vecs[1] = testutil.MakeVarcharVector([]string{strings.Repeat("r", 1500), strings.Repeat("s", 1500)}, nil, proc.Mp())
		bat.Vecs[2] = testutil.MakeInt32Vector([]int32{1, 2}, nil, proc.Mp())
		bat.Vecs[3] = testutil.MakeInt32Vector([]int32{3, 4}, nil, proc.Mp())
		bat.Vecs[4] = testutil.MakeVarcharVector([]string{fmt.Sprintf("u%06d", base), fmt.Sprintf("u%06d", base+1)}, nil, proc.Mp())
		bat.Vecs[5] = testutil.MakeVarcharVector([]string{fmt.Sprintf("s%06d", base), fmt.Sprintf("s%06d", base+1)}, nil, proc.Mp())
		bat.SetRowCount(2)
		return bat
	}

	t.Run("Reset then Free after Build abort deletes all spooled and staged objects", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(610 + i)
		}
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		for i := int64(0); i < 4; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		require.NotNil(t, w.metadataSpool)
		entries, err := fileservice.SortedList(fs.List(context.Background(), ""))
		require.NoError(t, err)
		require.NotEmpty(t, entries)

		// Production pipeline failure order: Reset first, then Free.
		tc.op.Reset(proc, true, errors.New("upstream build failed"))
		tc.op.Free(proc, true, errors.New("upstream build failed"))

		entries, err = fileservice.SortedList(fs.List(context.Background(), ""))
		require.NoError(t, err)
		require.Empty(t, entries, "MultiUpdate.Reset -> Free must delete all unpublished objects from Build abort")
		require.Zero(t, m.reserved)
		require.Equal(t, m.granted, m.released)
	})

	t.Run("Reset then Free after partial Eval preserves delivered object and deletes undelivered", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		fs := proc.GetFileService()
		t.Cleanup(func() { fs.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		tc.op.MultiUpdateCtx[0].TableDef.TblId = 620
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		for i := int64(0); i < 4; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
		require.NotNil(t, w.outputBat)
		decoded := batch.NewOffHeapEmpty()
		require.NoError(t, decoded.UnmarshalBinary(w.outputBat.Vecs[4].GetBytesAt(0)))
		deliveredStats := objectio.ObjectStats(decoded.Vecs[1].GetBytesAt(0))
		deliveredObj := deliveredStats.ObjectName().String()
		decoded.Clean(proc.Mp())

		tc.op.Reset(proc, true, errors.New("downstream eval failed"))
		tc.op.Free(proc, true, errors.New("downstream eval failed"))

		entries, err := fileservice.SortedList(fs.List(context.Background(), ""))
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, deliveredObj, entries[0].Name)
	})

	t.Run("failed immediate delete in collectInsertStats is retained and retried by Reset and Free", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		baseFS := proc.GetFileService()
		t.Cleanup(func() { baseFS.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		tc.op.MultiUpdateCtx[0].TableDef.TblId = 630
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 64 << 10

		b := makeBatch(proc, 1)
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b))
		b.Clean(proc.Mp())

		_, err := w.insertSinkers[0].Sync(proc.Ctx)
		require.NoError(t, err)
		stats, err := w.insertSinkers[0].TakeCompletedStats()
		require.NoError(t, err)
		require.Len(t, stats, 1)

		// Swap in flakyFS for SHARED deletes after Sync so LOCAL metadata spool lookup is unaffected.
		sharedFS, err := colexec.GetSharedFSFromProc(proc)
		require.NoError(t, err)
		flakyFS := &failOnceDeleteFS{FileService: sharedFS, err: errors.New("transient s3 delete error")}
		proc.Base.FileService = flakyFS

		// Fail both the immediate delete inside collectInsertStats AND the Reset retry,
		// then allow Free to succeed on retry.
		flakyFS.failRemaining.Store(2)
		ctx, cancel := context.WithCancel(proc.Ctx)
		cancel()
		proc.Ctx = ctx
		w.cleanupUnpublished = true

		collectErr := w.collectInsertStats(proc, 0, stats)
		require.ErrorIs(t, collectErr, context.Canceled)
		require.ErrorIs(t, collectErr, flakyFS.err)
		require.Len(t, w.pendingCleanupObjects, 1, "failed immediate delete must retain object name for subsequent cleanup")

		tc.op.Reset(proc, true, collectErr)
		require.Len(t, w.pendingCleanupObjects, 1, "failed Reset delete must retain object name for Free retry")

		tc.op.Free(proc, true, collectErr)
		entries, listErr := fileservice.SortedList(sharedFS.List(context.Background(), ""))
		require.NoError(t, listErr)
		require.Empty(t, entries, "Free must retry and remove retained unpublished objects")
	})

	t.Run("unharvested object inside insertSinker survives Reset delete failure and is deleted on Free", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		baseFS := proc.GetFileService()
		t.Cleanup(func() { baseFS.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(true, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		for i, c := range tc.op.MultiUpdateCtx {
			c.TableDef.TblId = uint64(640 + i)
		}
		require.NoError(t, tc.op.Prepare(proc))
		w := tc.op.ctr.s3Writer
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 64 << 10

		b := makeBatch(proc, 1)
		require.NoError(t, w.append(proc, tc.op.OpAnalyzer, b))
		b.Clean(proc.Mp())

		// Persist directly in sinker without harvesting (simulating base spill followed by index error
		// BEFORE the very first harvest, while cleanupUnpublished is still false).
		_, err := w.insertSinkers[0].Sync(proc.Ctx)
		require.NoError(t, err)
		require.False(t, w.cleanupUnpublished)

		sharedFS, err := colexec.GetSharedFSFromProc(proc)
		require.NoError(t, err)
		flakyFS := &failOnceDeleteFS{FileService: sharedFS, err: errors.New("transient reset delete error")}
		flakyFS.failRemaining.Store(1)
		proc.Base.FileService = flakyFS

		tc.op.Reset(proc, true, errors.New("index write failed before harvest"))
		require.Len(t, w.pendingCleanupObjects, 1, "unharvested sinker object failing delete in Reset must be retained for Free")

		tc.op.Free(proc, true, errors.New("index write failed before harvest"))
		entries, listErr := fileservice.SortedList(sharedFS.List(context.Background(), ""))
		require.NoError(t, listErr)
		require.Empty(t, entries, "Free must retry and remove unharvested sinker object")
	})

	t.Run("PartitionMultiUpdate Reset retains failed writer for Free retry and preserves delivered object", func(t *testing.T) {
		_, ctrl, proc := prepareTestCtx(t, true)
		t.Cleanup(proc.Free)
		baseFS := proc.GetFileService()
		t.Cleanup(func() { baseFS.Close(context.Background()) })

		tc := buildTestCase(prepareTestInsertMultiUpdateCtx(false, false), prepareTestEng(ctrl, false), nil, 0, UpdateWriteS3, false)
		tc.op.MultiUpdateCtx[0].TableDef.TblId = 650
		require.NoError(t, tc.op.Prepare(proc))

		partOp := &PartitionMultiUpdate{
			raw:     tc.op,
			writers: make(map[partitionWriterKey]*s3WriterDelegate, 1),
		}
		w, err := partOp.getS3Writer(proc.GetService(), 1)
		require.NoError(t, err)
		m := &admissionThrottler{capacity: 1 << 30}
		w.memController.throttler = m
		w.insertSinkerThreshold = 2048

		for i := int64(0); i < 4; i++ {
			b := makeBatch(proc, i*10+1)
			err := w.append(proc, tc.op.OpAnalyzer, b)
			b.Clean(proc.Mp())
			require.NoError(t, err)
		}
		// Deliver 1 frame, leave remaining frames undelivered.
		require.NoError(t, w.flushTailAndWriteToOutput(proc, tc.op.OpAnalyzer))
		require.NotNil(t, w.outputBat)
		decoded := batch.NewOffHeapEmpty()
		require.NoError(t, decoded.UnmarshalBinary(w.outputBat.Vecs[4].GetBytesAt(0)))
		deliveredStats := objectio.ObjectStats(decoded.Vecs[1].GetBytesAt(0))
		deliveredObj := deliveredStats.ObjectName().String()
		decoded.Clean(proc.Mp())

		sharedFS, err := colexec.GetSharedFSFromProc(proc)
		require.NoError(t, err)
		entriesBefore, err := fileservice.SortedList(sharedFS.List(context.Background(), ""))
		require.NoError(t, err)
		require.Greater(t, len(entriesBefore), 1)

		// Inject Delete failure for all undelivered objects during Reset, then recover for Free.
		flakyFS := &failOnceDeleteFS{FileService: sharedFS, err: errors.New("transient partition reset delete error")}
		flakyFS.failRemaining.Store(int32(len(entriesBefore)))
		proc.Base.FileService = flakyFS

		partOp.Reset(proc, true, errors.New("downstream eval error"))
		require.NotEmpty(t, partOp.freeWriters, "partition Reset must retain writer with failed deletes for Free retry")

		flakyFS.failRemaining.Store(0)
		partOp.Free(proc, true, errors.New("downstream eval error"))
		require.Empty(t, partOp.freeWriters)

		entriesAfter, err := fileservice.SortedList(sharedFS.List(context.Background(), ""))
		require.NoError(t, err)
		require.Len(t, entriesAfter, 1, "Free retry must delete all undelivered partition objects while preserving delivered object")
		require.Equal(t, deliveredObj, entriesAfter[0].Name)
	})
}
