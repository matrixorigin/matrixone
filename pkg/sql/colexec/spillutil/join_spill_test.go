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

package spillutil

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"github.com/stretchr/testify/require"
)

type spillRemovalFS struct {
	fileservice.MutableFileService
	err   error
	calls int
}

func (fs *spillRemovalFS) RemoveFile(context.Context, string) error {
	fs.calls++
	return fs.err
}

func TestBucketWriterRemovalAccounting(t *testing.T) {
	for _, tc := range []struct {
		err  error
		used uint64
	}{
		{os.ErrPermission, 8},
		{&os.PathError{Op: "remove", Path: "bucket", Err: os.ErrNotExist}, 0},
		{nil, 0},
	} {
		budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
		gen, err := budget.OpenGeneration(1)
		require.NoError(t, err)
		token, err := gen.ReserveSpillDisk(8)
		require.NoError(t, err)
		fs := &spillRemovalFS{err: tc.err}
		writer := BucketWriter{created: true, fileFS: fs, Name: "bucket", diskReservation: token}
		writer.Close()
		require.Equal(t, tc.used, gen.SpillDiskUsed())
		require.Equal(t, tc.used, budget.SpillDiskUsed())
		wantCalls := 1
		if tc.used != 0 {
			require.Equal(t, 2, fs.calls)
			fs.err = nil
			wantCalls = 3
		}
		for range 2 {
			writer.Close()
			require.Equal(t, wantCalls, fs.calls)
			require.Zero(t, gen.SpillDiskUsed())
			require.Zero(t, budget.SpillDiskUsed())
		}
	}
}

func TestJoinPendingCleanupAdoptsDiscardedWriterAndRejectedPayload(t *testing.T) {
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	gen, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	token, err := gen.ReserveSpillDisk(8)
	require.NoError(t, err)
	fs := &spillRemovalFS{err: os.ErrPermission}
	e := &SpillEngine{}
	writer := BucketWriter{created: true, fileFS: fs, Name: "bucket", diskReservation: token, spillFS: &e.spillFS}
	e.cleanup.closeWriter(&writer)
	require.Equal(t, 2, fs.calls)
	require.False(t, writer.Created())
	require.Nil(t, writer.diskReservation)
	require.Equal(t, uint64(8), budget.SpillDiskUsed())

	unlinks, refunds := 0, 0
	file := message.NewReopenableSpillFile(nil, func() error {
		unlinks++
		if unlinks <= 2 {
			return os.ErrPermission
		}
		return os.ErrNotExist
	}, 0, 0, func() { refunds++ })
	e.cleanup.CleanupPayload(message.SpillBuildPayload{Files: []*message.SpillFile{file}})
	require.Equal(t, 2, unlinks)
	require.Zero(t, refunds)

	var operator PendingSpillCleanup
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	operator.CleanupEngine(proc, &e)
	require.Nil(t, e)
	require.Equal(t, 2, fs.calls)
	require.Equal(t, 2, unlinks)
	fs.err = nil
	operator.CleanupEngine(proc, &e)
	operator.CleanupEngine(proc, &e)
	require.Equal(t, 3, fs.calls)
	require.Equal(t, 3, unlinks)
	require.Equal(t, 1, refunds)
	require.Zero(t, gen.SpillDiskUsed())
	require.Zero(t, budget.SpillDiskUsed())
}

func makeTestKeyExpr() []*plan.Expr {
	return []*plan.Expr{{
		Typ:  plan.Type{Id: int32(types.T_int32), Width: 32},
		Expr: &plan.Expr_Col{Col: &plan.ColRef{ColPos: 0}},
	}}
}

func makeTestEvalKeysFn() func(*batch.Batch) ([]*vector.Vector, error) {
	return func(bat *batch.Batch) ([]*vector.Vector, error) {
		return bat.Vecs[:1], nil
	}
}

func makeInt32Batch(proc *process.Process, values []int32) *batch.Batch {
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = testutil.MakeInt32Vector(values, nil, proc.Mp())
	bat.SetRowCount(len(values))
	return bat
}

func writeBuildFile(
	proc *process.Process,
	name string,
	bat *batch.Batch,
) *os.File {
	return writeBuildRecords(proc, name, bat)
}

func writeBuildRecords(
	proc *process.Process,
	name string,
	batches ...*batch.Batch,
) *os.File {
	spillfs, err := proc.GetSpillFileService()
	if err != nil {
		panic(err)
	}
	file, err := spillfs.CreateFile(context.Background(), name)
	if err != nil {
		panic(err)
	}
	for _, bat := range batches {
		if _, err := file.Write(marshalTestSpillRecord(bat)); err != nil {
			panic(err)
		}
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		panic(err)
	}
	return file
}

func makeCorruptBatchFile(t *testing.T) *os.File {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "corrupt-spill")
	require.NoError(t, err)
	rowCount, batchSize := int64(1), int64(1)
	var encoded bytes.Buffer
	encoded.Write(types.EncodeInt64(&rowCount))
	encoded.Write(types.EncodeInt64(&batchSize))
	encoded.WriteByte(0xff)
	_, err = file.Write(encoded.Bytes())
	require.NoError(t, err)
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)
	return file
}

func TestTakeSpillBuildPayloadRejectsWrongBudgetRef(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	_, _, err := TakeSpillBuildPayload(proc, nil)
	require.ErrorContains(t, err, message.ErrSpillBuildPayloadEmpty.Error())

	fd, err := os.CreateTemp(t.TempDir(), "wrong-budget-ref")
	require.NoError(t, err)
	_, err = fd.Write([]byte{1})
	require.NoError(t, err)
	_, err = fd.Seek(0, io.SeekStart)
	require.NoError(t, err)
	releases := 0
	file := newTestSpillFileWithSize(fd, 1, 1, func() { releases++ })
	defer file.Close()
	jm := message.NewJoinMap(
		message.GroupSels{}, nil, nil, nil, nil, proc.Mp(),
	)
	jm.SetRowCount(1)
	jm.IncRef(1)
	require.NoError(t, jm.SetSpillBuildPayload(message.SpillBuildPayload{
		Files:     []*message.SpillFile{file},
		BudgetRef: struct{}{},
	}))
	_, _, err = TakeSpillBuildPayload(proc, jm)
	require.ErrorContains(t, err, "missing its producer budget generation")
	require.Equal(t, 1, releases)
	jm.Free()
}

func TestTakeSpillBuildPayloadRejectsGlobalRowMismatch(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	fd, err := os.CreateTemp(t.TempDir(), "payload-row-mismatch")
	require.NoError(t, err)
	_, err = fd.Write([]byte{1})
	require.NoError(t, err)
	releases := 0
	file := newTestSpillFileWithSize(fd, 1, 1, func() { releases++ })
	defer file.Close()
	jm := message.NewJoinMap(
		message.GroupSels{}, nil, nil, nil, nil, proc.Mp(),
	)
	jm.SetRowCount(2)
	jm.IncRef(1)
	require.NoError(t, jm.SetSpillBuildPayload(message.SpillBuildPayload{
		Files: []*message.SpillFile{
			file,
		},
		BudgetRef: generation,
	}))
	_, _, err = TakeSpillBuildPayload(proc, jm)
	require.ErrorContains(t, err, "row count")
	require.Equal(t, 1, releases)
	jm.Free()
}

func TestBucketWriterQueuesWithoutOpenFD(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	writer := BucketWriter{
		Name:   "queued-spill",
		Budget: generation,
	}
	defer writer.Close()

	payload := []byte("complete-record")
	require.NoError(t, writeBucketPayload(proc, payload, 1, &writer, nil))
	require.True(t, writer.Created())
	// A second write reopens the same named file and appends, while the queued
	// writer still retains disk ownership only.
	require.NoError(t, writeBucketPayload(proc, payload, 1, &writer, nil))
	require.Zero(t, generation.SpillFDUsed())
	require.Equal(t, uint64(2*len(payload)), generation.SpillDiskUsed())

	file, err := writer.handOffSpillFile(proc.Ctx)
	require.NoError(t, err)
	require.NotNil(t, file)
	defer file.Close()
	require.True(t, file.NeedsOpen())
	require.Zero(t, generation.SpillFDUsed())

	reader := BucketReader{}
	require.NoError(t, reader.ResetForSpillFile(proc, generation, file))
	defer reader.Close()
	require.Equal(t, uint64(1), generation.SpillFDUsed())
	got, err := io.ReadAll(reader.fd)
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat(payload, 2), got)
	reader.Close()
	require.Zero(t, generation.SpillFDUsed())
	require.Zero(t, generation.SpillDiskUsed())
	spillFS, err := proc.GetSpillFileService()
	require.NoError(t, err)
	_, err = spillFS.OpenFile(context.Background(), "queued-spill")
	require.Error(t, err)
}

func TestClassifyRowsConservesRows(t *testing.T) {
	hashes := make([]uint64, 257)
	for i := range hashes {
		hashes[i] = uint64(i%7) | (uint64(i&3) << 5)
	}
	rowIDs := make([]int64, len(hashes))
	offsets := make([]int64, SpillNumBuckets+1)
	for _, shift := range []uint64{0, 5} {
		ids := slices.Clone(hashes)
		require.NoError(t, classifyRows(
			ids,
			SpillNumBuckets,
			shift,
			rowIDs,
			offsets,
		))
		for b := 0; b < SpillNumBuckets; b++ {
			for _, rowID := range rowIDs[offsets[b]:offsets[b+1]] {
				require.Equal(t, uint64(b), (hashes[rowID]>>shift)&(SpillNumBuckets-1))
			}
		}
		require.Equal(t, int64(len(hashes)), offsets[SpillNumBuckets])
		seen := make([]bool, len(hashes))
		for _, rowID := range rowIDs {
			row := int(rowID)
			require.GreaterOrEqual(t, row, 0)
			require.Less(t, row, len(hashes))
			require.False(t, seen[row])
			seen[row] = true
		}
	}
	require.ErrorIs(t, classifyRows(
		[]uint64{0},
		SpillNumBuckets*2,
		0,
		make([]int64, 1),
		make([]int64, SpillNumBuckets*2+1),
	), process.ErrExecutionResourceInvalid)
}

func TestAccountedBucketReaderRoundTripAndCorruption(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(8<<20, 8<<20)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)

	source := makeInt32Batch(proc, []int32{1, 2, 3})
	source.Vecs = append(source.Vecs, vector.NewVec(types.T_text.ToType(), proc.Mp()))
	for _, value := range []string{"raw", "text", "plain"} {
		require.NoError(t, vector.AppendBytes(source.Vecs[1], []byte(value), false, proc.Mp()))
	}
	defer source.Clean(proc.Mp())
	registry, err := mpool.NewAllocationAccountRegistry(1, 1<<20)
	require.NoError(t, err)
	account, err := registry.OpenWithController(8<<20, generation)
	require.NoError(t, err)
	allocation, err := NewSpillAllocationAccount(
		account,
		mpool.AllocationOwnerHashBuild,
	)
	require.NoError(t, err)
	reader := &BucketReader{
		fd:         writeBuildFile(proc, t.Name(), source),
		allocation: allocation,
	}
	decoded := newSpillBatch(0)
	got, err := reader.ReadBatch(proc, decoded)
	require.NoError(t, err)
	require.Equal(t, 3, got.RowCount())
	require.Equal(t, []int32{1, 2, 3}, vector.MustFixedColNoTypeCheck[int32](got.Vecs[0]))
	require.Equal(t, "raw", got.Vecs[1].GetStringAt(0))
	require.Equal(t, "text", got.Vecs[1].GetStringAt(1))
	cleanSpillBatch(got)
	_, err = reader.ReadBatch(proc, decoded)
	require.ErrorIs(t, err, io.EOF)
	reader.Close()
	require.Zero(t, account.Snapshot().Used)
	_, _, err = registry.CompleteTerminal(account)
	require.NoError(t, err)
	require.Zero(t, generation.Used())

	corruptState := newTestSpillAllocationAccount(t, 8<<20, 16)
	corrupt := &BucketReader{
		fd:         makeCorruptBatchFile(t),
		allocation: corruptState.allocation,
	}
	bad := newSpillBatch(0)
	_, err = corrupt.ReadBatch(proc, bad)
	require.Error(t, err)
	corrupt.Close()
	finalizeTestSpillAllocationAccount(t, corruptState)
}

func TestBucketReaderRejectsSchemaChangeBeforeMerge(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()

	textBatch := batch.NewWithSize(1)
	textBatch.Vecs[0] = vector.NewVec(types.T_varchar.ToType(), proc.Mp())
	require.NoError(t, vector.AppendBytes(
		textBatch.Vecs[0], []byte("x"), false, proc.Mp(),
	))
	textBatch.SetRowCount(1)
	defer textBatch.Clean(proc.Mp())
	intBatch := makeInt32Batch(proc, []int32{1})
	defer intBatch.Clean(proc.Mp())

	state := newTestSpillAllocationAccount(t, 8<<20, 16)
	reader := &BucketReader{
		fd: writeBuildRecords(
			proc,
			t.Name(),
			textBatch,
			intBatch,
		),
		mergeRecords: true,
		allocation:   state.allocation,
	}
	reuse := newSpillBatch(0)
	_, err := reader.ReadBatch(proc, reuse)
	require.ErrorContains(t, err, "spill batch schema changed")
	reader.Close()
	require.Zero(t, state.account.Snapshot().Used)
	finalizeTestSpillAllocationAccount(t, state)
}

func TestRebuildHashmapBasic(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	values := make([]int32, 100)
	for i := range values {
		values[i] = int32(i)
	}
	build := makeInt32Batch(proc, values)
	defer build.Clean(proc.Mp())
	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs:           makeTestKeyExpr(),
		NeedsBuildForEmptyProbe: true,
		AdaptiveMemory:          true,
	})
	defer engine.Cleanup(proc)
	initTestSpillFiles(engine, []*os.File{
		writeBuildFile(proc, t.Name(), build),
	}, int64(len(values)))
	jm, result, err := engine.RebuildHashmap(
		proc,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.NoError(t, err)
	func() {
		defer jm.Free()
		require.Equal(t, BucketReady, result)
		require.Equal(t, int64(100), jm.GetRowCount())
	}()
	_, result, err = engine.RebuildHashmap(
		proc,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.NoError(t, err)
	require.Equal(t, BucketQueueEmpty, result)
	engine.Cleanup(proc)
}

func TestReSpillCountsPartialTail(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	tail := batch.NewWithSize(1)
	tail.Vecs[0] = testutil.MakeVarcharVector([]string{string(bytes.Repeat([]byte("x"), 128<<10))}, nil, proc.Mp())
	tail.SetRowCount(1)
	defer tail.Clean(proc.Mp())
	builder := &hashbuild.HashmapBuilder{}
	builder.Batches.Buf = []*batch.Batch{tail}
	spill, adaptive, err := shouldReSpillBeforeRetain(builder, nil, int64(tail.Size())-1, nil)
	require.NoError(t, err)
	require.True(t, spill)
	require.False(t, adaptive)
}

func TestReSpillExplicitThresholdAndLiveLimit(t *testing.T) {
	builder := &hashbuild.HashmapBuilder{}
	builder.Batches.MemSize = 120_000

	spill, adaptive, err := shouldReSpillBeforeRetain(
		builder, nil, math.MaxInt64, nil,
	)
	require.NoError(t, err)
	require.False(t, spill)
	require.False(t, adaptive)

	spill, adaptive, err = shouldReSpillBeforeRetain(builder, nil, 100_001, nil)
	require.NoError(t, err)
	require.True(t, spill)
	require.False(t, adaptive)

	builder.Batches.MemSize = 140 * mpool.MB
	budget := process.MustNewExecutionResourceBudget(200*mpool.MB, 200*mpool.MB)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	retained, err := generation.ReserveTransientMemory(140 * mpool.MB)
	require.NoError(t, err)
	first, err := generation.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	second, err := generation.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)

	spill, adaptive, err = shouldReSpillBeforeRetain(
		builder, nil, math.MaxInt64, first,
	)
	require.NoError(t, err)
	require.True(t, spill)
	require.True(t, adaptive)

	require.True(t, first.Release())
	require.True(t, second.Release())
	retained.Release()
}

func TestReSpillConservesBuildAndProbeRows(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	values := make([]int32, 5_000)
	for i := range values {
		values[i] = int32(i)
	}
	build := makeInt32Batch(proc, values)
	probe := makeInt32Batch(proc, values)
	defer build.Clean(proc.Mp())
	defer probe.Clean(proc.Mp())
	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs:           makeTestKeyExpr(),
		SpillThreshold:          500,
		NeedsBuildForEmptyProbe: true,
		NeedsProbeForEmptyBuild: true,
	})
	initTestSpillFiles(engine, []*os.File{
		writeBuildFile(proc, t.Name()+"-build", build),
	}, int64(len(values)))
	engine.buckets[0].ProbeFd = newTestSpillFile(
		writeBuildFile(proc, t.Name()+"-probe", probe),
		int64(len(values)),
	)
	engine.buckets[0].ProbeRows = int64(len(values))
	engine.probeKeyEval = makeTestEvalKeysFn()
	jm, result, err := engine.RebuildHashmap(
		proc,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.NoError(t, err)
	require.Nil(t, jm)
	require.Equal(t, BucketReSpilled, result)
	var buildRows, probeRows int64
	for _, bucket := range engine.buckets {
		buildRows += bucket.BuildRows
		probeRows += bucket.ProbeRows
	}
	require.Equal(t, int64(len(values)), buildRows)
	require.Equal(t, int64(len(values)), probeRows)
	engine.Cleanup(proc)
}

func TestSpillRejectsCompleteRecordTruncation(t *testing.T) {
	for _, test := range []struct {
		name      string
		threshold int64
	}{
		{name: "rebuild", threshold: 1 << 30},
		{name: "re-spill", threshold: 1},
	} {
		for _, metadataRows := range []int64{0, 6} {
			t.Run(fmt.Sprintf("%s/metadata-%d", test.name, metadataRows), func(t *testing.T) {
				proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
				defer proc.Free()
				first := makeInt32Batch(proc, []int32{1, 2, 3})
				defer first.Clean(proc.Mp())
				engine := newExactTestSpillEngine(t, SpillEngineConfig{
					BuildKeyExprs:           makeTestKeyExpr(),
					SpillThreshold:          test.threshold,
					NeedsBuildForEmptyProbe: true,
				})
				engine.InitFromSpilledFiles([]*message.SpillFile{
					newTestSpillFile(
						writeBuildFile(proc, fmt.Sprintf("truncate-%s-%d", test.name, metadataRows), first),
						metadataRows,
					),
				})
				_, _, err := engine.RebuildHashmap(
					proc,
					process.NewAnalyzer(0, false, false, "test"),
				)
				require.ErrorContains(t, err, "row count")
				engine.Cleanup(proc)
			})
		}
	}
}

func TestSpillRejectsPhysicalTruncationBeforeFirstRecord(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	first := makeInt32Batch(proc, []int32{1})
	second := makeInt32Batch(proc, []int32{2})
	defer first.Clean(proc.Mp())
	defer second.Clean(proc.Mp())
	// The source batches stay live until the deferred cleanup.
	baseline := proc.Mp().CurrNB()

	file := writeBuildRecords(proc, t.Name(), first, second)
	info, err := file.Stat()
	require.NoError(t, err)
	require.NoError(t, file.Truncate(int64(len(marshalTestSpillRecord(first)))))
	_, err = file.Seek(0, io.SeekStart)
	require.NoError(t, err)

	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs:           makeTestKeyExpr(),
		NeedsBuildForEmptyProbe: true,
	})
	engine.InitFromSpilledFiles([]*message.SpillFile{
		newTestSpillFileWithSize(file, 2, uint64(info.Size()), nil),
	})
	jm, _, err := engine.RebuildHashmap(
		proc,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.Nil(t, jm)
	require.ErrorContains(t, err, "corrupted spill file size")
	engine.Cleanup(proc)
	require.Zero(t, engine.allocation.account.Snapshot().Used)
	require.Equal(t, baseline, proc.Mp().CurrNB())
}

func TestProbeRejectsCompleteRecordTruncation(t *testing.T) {
	for _, test := range []struct {
		name         string
		values       []int32
		metadataRows int64
		rebuildError bool
		firstError   bool
	}{
		{name: "zero metadata", values: []int32{1}, metadataRows: 0, rebuildError: true},
		{name: "row excess", values: []int32{1, 2}, metadataRows: 1, firstError: true},
		{name: "complete record truncation", values: []int32{1}, metadataRows: 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
			defer proc.Free()
			build := makeInt32Batch(proc, []int32{1})
			probe := makeInt32Batch(proc, test.values)
			defer build.Clean(proc.Mp())
			defer probe.Clean(proc.Mp())
			engine := newExactTestSpillEngine(t, SpillEngineConfig{
				BuildKeyExprs:           makeTestKeyExpr(),
				NeedsBuildForEmptyProbe: true,
			})
			engine.InitFromSpilledFiles([]*message.SpillFile{
				newTestSpillFile(writeBuildFile(proc, "probe-build", build), 1),
			})
			engine.buckets[0].ProbeFd = newTestSpillFile(
				writeBuildFile(proc, "probe-data", probe),
				test.metadataRows,
			)
			engine.buckets[0].ProbeRows = test.metadataRows
			jm, result, err := engine.RebuildHashmap(
				proc,
				process.NewAnalyzer(0, false, false, "test"),
			)
			if test.rebuildError {
				require.Nil(t, jm)
				require.ErrorContains(t, err, "row count")
				engine.Cleanup(proc)
				return
			}
			require.NoError(t, err)
			require.Equal(t, BucketReady, result)
			jm.Free()
			got, err := engine.NextProbeBatch(proc)
			if test.firstError {
				require.Nil(t, got)
				require.ErrorContains(t, err, "row count")
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, got.RowCount())
				_, err = engine.NextProbeBatch(proc)
				require.ErrorContains(t, err, "row count")
			}
			engine.Cleanup(proc)
		})
	}
}

func TestReSpillRejectsProbeRowMetadata(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	values := make([]int32, 100)
	for i := range values {
		values[i] = int32(i)
	}
	build := makeInt32Batch(proc, values)
	probe := makeInt32Batch(proc, []int32{1})
	defer build.Clean(proc.Mp())
	defer probe.Clean(proc.Mp())
	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs:           makeTestKeyExpr(),
		SpillThreshold:          1,
		NeedsBuildForEmptyProbe: true,
		NeedsProbeForEmptyBuild: true,
	})
	engine.InitFromSpilledFiles([]*message.SpillFile{
		newTestSpillFile(writeBuildFile(proc, t.Name()+"-build", build), int64(len(values))),
	})
	engine.buckets[0].ProbeFd = newTestSpillFile(
		writeBuildFile(proc, t.Name()+"-probe", probe),
		0,
	)
	engine.probeKeyEval = makeTestEvalKeysFn()
	_, _, err := engine.RebuildHashmap(
		proc,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.ErrorContains(t, err, "row count")
	engine.Cleanup(proc)
}

func TestRebuildRejectsRowsWithoutFile(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	for _, bucket := range []SpillBucket{
		{BuildRows: 1},
		{ProbeRows: 1},
	} {
		engine := newExactTestSpillEngine(t, SpillEngineConfig{
			BuildKeyExprs: makeTestKeyExpr(),
		})
		engine.buckets = []SpillBucket{bucket}
		_, _, err := engine.RebuildHashmap(
			proc,
			process.NewAnalyzer(0, false, false, "test"),
		)
		require.ErrorContains(t, err, "file/row metadata")
		engine.Cleanup(proc)
	}
}

func TestReSpillOmitsUnusedBatchMetadata(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	values := make([]int32, 100)
	for i := range values {
		values[i] = int32(i)
	}
	build := makeInt32Batch(proc, values)
	defer build.Clean(proc.Mp())
	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs:           makeTestKeyExpr(),
		NeedBatches:             true,
		SpillThreshold:          1,
		NeedsBuildForEmptyProbe: true,
	})
	engine.InitFromSpilledFiles([]*message.SpillFile{
		newTestSpillFile(writeBuildFile(proc, t.Name(), build), int64(len(values))),
	})
	engine.buckets[0].Depth = SpillMaxPass - 1
	analyzer := process.NewAnalyzer(0, false, false, "test")
	_, result, err := engine.RebuildHashmap(proc, analyzer)
	require.NoError(t, err)
	require.Equal(t, BucketReSpilled, result)

	found := false
	for len(engine.buckets) > 0 {
		jm, next, err := engine.RebuildHashmap(proc, analyzer)
		require.NoError(t, err)
		if next != BucketReady {
			continue
		}
		found = true
		jm.Free()
	}
	require.True(t, found)
	engine.Cleanup(proc)
}

func TestCleanupDoubleSafe(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	engine := newExactTestSpillEngine(t, SpillEngineConfig{
		BuildKeyExprs: makeTestKeyExpr(),
	})
	initTestSpillFiles(engine, []*os.File{nil, nil, nil}, 0, 0, 0)
	engine.Cleanup(proc)
	engine.Cleanup(proc)
	require.Nil(t, engine.buckets)
}

func TestBucketWriterRejectedAppendPreservesFile(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	budget := process.MustNewExecutionResourceBudget(1<<20, 1<<20)
	require.NoError(t, budget.SetSpillCaps(16, 4))
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	defer generation.Close()
	w := BucketWriter{Name: "rejected-append", Budget: generation}
	defer w.Close()
	require.NoError(t, writeBucketPayload(proc, []byte("original"), 1, &w, nil))
	require.ErrorIs(t, writeBucketPayload(proc, []byte("too-large"), 1, &w, nil), process.ErrExecutionResourceAdmission)
	require.Equal(t, uint64(8), w.Bytes)
	require.Equal(t, int64(1), w.Rows)
	f, err := w.fileFS.OpenFile(proc.Ctx, w.Name)
	require.NoError(t, err)
	defer f.Close()
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "original", string(got))
	require.NoError(t, f.Close())
	w.Close()
	require.Zero(t, generation.SpillDiskUsed())
	require.Zero(t, generation.SpillFDUsed())
}
