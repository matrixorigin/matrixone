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

package hashbuild

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm"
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

func TestSpillBundleRemovalAccounting(t *testing.T) {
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
		ctr := container{spillBundle: &spillFileBundle{entries: map[int]*spillFileEntry{
			0: {created: true, fs: fs, name: "bucket", diskToken: token},
		}}}
		ctr.retireSpillBundle()
		require.Equal(t, tc.used, gen.SpillDiskUsed())
		require.Equal(t, tc.used, budget.SpillDiskUsed())
		wantCalls := 1
		if tc.used != 0 {
			require.Equal(t, 2, fs.calls)
			fs.err = nil
			wantCalls = 3
		}
		for range 2 {
			ctr.retryPendingSpillDeletes()
			require.Equal(t, wantCalls, fs.calls)
			require.Zero(t, gen.SpillDiskUsed())
			require.Zero(t, budget.SpillDiskUsed())
		}
	}
}

type temporarilyBlockedSpillFS struct {
	fileservice.MutableFileService
	failures, calls int
}

func (fs *temporarilyBlockedSpillFS) RemoveFile(ctx context.Context, name string) error {
	fs.calls++
	if fs.calls <= fs.failures {
		return os.ErrPermission
	}
	return fs.MutableFileService.RemoveFile(ctx, name)
}

func TestHashBuildResetFreeRetriesOnlyPendingSpillDeletion(t *testing.T) {
	for _, missing := range []bool{false, true} {
		t.Run(fmt.Sprintf("already-removed=%t", missing), func(t *testing.T) {
			h := newSpillTestHarness(t, 1<<30)
			t.Cleanup(func() { h.close(t); h.generation.Close(); h.budget.Close() })
			fs, err := h.op.ctr.getSpillFS(h.proc)
			require.NoError(t, err)
			fault := &temporarilyBlockedSpillFS{MutableFileService: fs, failures: 2}
			h.op.ctr.spillFS = fault
			payload := make([]byte, (256<<10)+1)
			require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, payload, 1, nil))
			bundle := h.op.ctr.spillBundle
			entry := bundle.entries[0]
			require.NotNil(t, entry.cacheToken)
			fd, err := bundle.openFile(h.proc.Ctx, h.generation, 0, fault, entry.name)
			require.NoError(t, err)
			require.EqualValues(t, 1, h.generation.SpillFDUsed())
			h.op.ctr.terminalPublished = 1
			h.op.Reset(h.proc, true, context.Canceled)
			require.Equal(t, 2, fault.calls)
			require.Nil(t, h.op.ctr.spillBundle)
			require.Nil(t, h.op.ctr.spillFS)
			require.Empty(t, bundle.entries)
			require.Equal(t, []spillFileDelete{{fs: fault, name: entry.name, diskToken: entry.diskToken}}, h.op.ctr.pendingSpillDeletes)
			_, err = fd.Stat()
			require.ErrorIs(t, err, os.ErrClosed)
			require.Zero(t, h.generation.SpillFDUsed())
			require.Zero(t, h.generation.Used())
			require.EqualValues(t, len(payload), h.generation.SpillDiskUsed())
			require.FileExists(t, filepath.Clean(fd.Name()))
			if missing {
				require.NoError(t, fs.RemoveFile(h.proc.Ctx, entry.name))
			}
			h.generation.Close() // SpillDisk remains outstanding after generation shutdown.
			h.op.Free(h.proc, true, context.Canceled)
			require.Equal(t, 3, fault.calls)
			require.Nil(t, h.op.ctr.pendingSpillDeletes)
			require.NoFileExists(t, filepath.Clean(fd.Name()))
			require.Zero(t, h.generation.SpillDiskUsed())
			require.Zero(t, h.budget.SpillDiskUsed())
			h.op.Free(h.proc, true, context.Canceled)
			require.Equal(t, 3, fault.calls, "successful cleanup must not repeat")
		})
	}
}

func TestHashBuildUnpublishedSpillRetainsFailedRemoval(t *testing.T) {
	for _, mode := range []string{"shared", "nil-board", "closed-board", "queued"} {
		t.Run(mode, func(t *testing.T) {
			h := newSpillTestHarness(t, 1<<30)
			t.Cleanup(func() { h.close(t); h.generation.Close(); h.budget.Close() })
			fs, err := h.op.ctr.getSpillFS(h.proc)
			require.NoError(t, err)
			fault := &temporarilyBlockedSpillFS{MutableFileService: fs, failures: 4}
			h.op.ctr.spillFS = fault
			h.op.JoinMapTag = 42
			h.op.JoinMapRefCnt = 1
			board := message.NewMessageBoard()
			h.proc.SetMessageBoard(board)
			switch mode {
			case "shared":
				// The payload cannot be installed on a map with two recipients.
				h.op.JoinMapRefCnt = 2
			case "closed-board":
				board.Close()
			case "nil-board":
				// Installation succeeds, but there is no board to accept the map.
				h.proc.SetMessageBoard(nil)
			}
			h.op.ctr.hashmapBuilder.InputBatchRowCount = 1
			require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("value"), 1, nil))
			entry := h.op.ctr.spillBundle.entries[0]
			if mode == "queued" {
				require.NoError(t, h.op.sendJoinMap(h.proc))
				require.True(t, board.CloseAndDrain())
				require.Equal(t, 2, fault.calls)
				require.EqualValues(t, 5, h.budget.SpillDiskUsed())
				require.False(t, board.CloseAndDrain())
				require.Equal(t, 4, fault.calls)
				require.EqualValues(t, 5, h.generation.SpillDiskUsed())
				require.False(t, board.CloseAndDrain())
				require.False(t, board.CloseAndDrain())
				require.Equal(t, 5, fault.calls)
				require.Zero(t, h.budget.SpillDiskUsed())
				require.Zero(t, h.generation.SpillDiskUsed())
				_, err = fs.OpenFile(h.proc.Ctx, entry.name)
				require.ErrorIs(t, err, os.ErrNotExist)
				return
			}
			require.Error(t, h.op.sendJoinMap(h.proc))
			require.Nil(t, h.op.ctr.spillBundle)
			require.Nil(t, entry.diskToken)
			require.Len(t, h.op.ctr.pendingSpillDeletes, 1)
			require.NotNil(t, h.op.ctr.pendingSpillDeletes[0].handoff)
			require.Equal(t, 2, fault.calls)
			require.EqualValues(t, 5, h.generation.SpillDiskUsed())
			h.proc.SetMessageBoard(message.NewMessageBoard())
			h.op.Reset(h.proc, true, context.Canceled)
			require.Equal(t, 4, fault.calls)
			require.EqualValues(t, 5, h.generation.SpillDiskUsed())
			h.op.Free(h.proc, true, context.Canceled)
			require.Equal(t, 5, fault.calls)
			require.Nil(t, h.op.ctr.pendingSpillDeletes)
			require.Zero(t, h.budget.SpillDiskUsed())
			_, err = fs.OpenFile(h.proc.Ctx, entry.name)
			require.ErrorIs(t, err, os.ErrNotExist)
		})
	}
}

type spillTestHarness struct {
	op         *HashBuild
	proc       *process.Process
	budget     *process.ExecutionResourceBudget
	generation *process.ExecutionResourceGeneration
	registry   *mpool.AllocationAccountRegistry
	account    *mpool.AllocationAccount
	files      []*os.File
}

func newSpillTestHarness(t *testing.T, limit uint64) *spillTestHarness {
	t.Helper()
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	registry, err := mpool.NewAllocationAccountRegistry(1, 256)
	require.NoError(t, err)
	account, err := registry.OpenWithController(limit, generation)
	require.NoError(t, err)
	op := &HashBuild{NeedHashMap: true}
	require.NoError(t, op.SetAllocationAccount(account))
	op.ctr.hashmapBuilder.setBudget(generation)
	op.ctr.spillUUID = strings.ReplaceAll(t.Name(), "/", "_")
	return &spillTestHarness{
		op:         op,
		proc:       proc,
		budget:     budget,
		generation: generation,
		registry:   registry,
		account:    account,
		files:      make([]*os.File, spillNumBuckets),
	}
}

func TestSpillWriterAccountedCacheHandoff(t *testing.T) {
	for _, tc := range []struct {
		name      string
		limit     uint64
		pressure  bool
		autoSpill bool
		wantGrant uint64
	}{
		{name: "admitted", limit: 1 << 30, wantGrant: 4 << 20},
		{name: "tiny-envelope", limit: 8 << 20},
		{name: "memory-pressure", limit: 1 << 30, pressure: true},
		{name: "auto-no-share", limit: 1 << 30, autoSpill: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSpillTestHarness(t, tc.limit)
			t.Cleanup(func() { h.close(t) })
			h.op.ctr.autoSpill = tc.autoSpill
			if tc.pressure {
				require.NoError(t, h.budget.UpdateAggregateCap(1))
			}
			payload := bytes.Repeat([]byte("ab"), 64<<10)
			for range 2 {
				require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, payload, 1, nil))
			}
			entry := h.op.ctr.spillBundle.entries[0]
			require.Nil(t, entry.file)
			require.Zero(t, h.generation.Used(), "the default window covers the first 256 KiB")
			require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, payload, 1, nil))
			if tc.pressure {
				// A refused grant must not be retried on every subsequent append.
				require.NoError(t, h.budget.UpdateAggregateCap(tc.limit))
			}
			require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, payload, 1, nil))
			require.Nil(t, entry.file)
			require.Zero(t, h.generation.SpillFDUsed())
			require.Equal(t, tc.wantGrant, h.generation.Used())
			if tc.wantGrant != 0 {
				require.NotNil(t, entry.cacheToken)
			} else {
				require.Nil(t, entry.cacheToken)
			}
			files, err := h.op.ctr.spillBundle.accountedFiles(h.proc.Ctx, h.generation)
			require.NoError(t, err)
			t.Cleanup(func() {
				for _, f := range files {
					require.NoError(t, f.Close())
				}
			})
			require.Zero(t, h.generation.SpillFDUsed())
			require.Zero(t, h.generation.Used(), "writer grants must not crowd reader recovery")
			require.True(t, files[0].NeedsOpen())
			// Cleanup of the old owner cannot release the reader's disk.
			h.op.ctr.spillBundle.release()
			token, err := h.generation.ReserveSpillFD(1)
			require.NoError(t, err)
			t.Cleanup(func() { token.Release() })
			fd, err := files[0].Open(h.proc.Ctx)
			require.NoError(t, err)
			actual, err := io.ReadAll(fd)
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat(payload, 4), actual)
			require.NoError(t, files[0].Close())
			require.NoError(t, files[0].Close())
			token.Release()
			require.Zero(t, h.generation.Used())
			require.Zero(t, h.generation.SpillDiskUsed())
		})
	}
}

func TestSpillWriterSharesBuildAllowanceAcrossBuckets(t *testing.T) {
	h := newSpillTestHarness(t, 1<<30)
	t.Cleanup(func() { h.close(t) })
	ctr := &h.op.ctr
	ctr.autoSpill = true
	ctr.autoSpillTriggered = true
	ctr.autoSpillLimitAtTrigger = 64 << 20
	payload := make([]byte, 256<<10+1)
	for bucket := range spillNumBuckets {
		require.NoError(t, ctr.writeSpillPayload(h.proc, h.files, bucket, payload, 1, nil))
	}
	// The query could admit 128 MiB, twice the share that forced this
	// worker to spill in the first place.
	require.Equal(t, ctr.autoSpillLimitAtTrigger/4, h.generation.Used())
	ctr.spillBundle.release()
	require.Zero(t, h.generation.Used())
}

func TestSpillWriterPressureFallbackAndCleanup(t *testing.T) {
	h := newSpillTestHarness(t, 1<<30)
	t.Cleanup(func() { h.close(t) })
	require.NoError(t, h.budget.SetSpillCaps(1<<20, 2))
	// OpenGeneration snapshots its caps, so publish a generation under the
	// finite FD cap before starting the writer.
	g, err := h.budget.OpenGenerationWithSpillCaps(2, 1<<30, 1<<20, 2)
	require.NoError(t, err)
	h.op.ctr.hashmapBuilder.setBudget(g)
	require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("a"), 1, nil))
	require.Nil(t, h.op.ctr.spillBundle.entries[0].file)
	// Each physical write releases its FD before another bucket is opened.
	require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 1, []byte("b"), 1, nil))
	require.Zero(t, g.SpillFDUsed())
	ctx, cancel := context.WithCancelCause(h.proc.Ctx)
	h.proc.Ctx = ctx
	t.Cleanup(func() { cancel(context.Canceled) })
	cancel(context.Canceled)
	err = h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("stale"), 1, nil)
	require.ErrorIs(t, err, context.Canceled)
	h.op.ctr.spillBundle.release()
	h.op.ctr.spillBundle.release()
	require.Zero(t, g.Used())
	require.Zero(t, g.SpillFDUsed())
	require.Zero(t, g.SpillDiskUsed())
	_, err = h.op.ctr.spillBundle.accountedFiles(context.Background(), g)
	require.ErrorIs(t, err, process.ErrExecutionSpillReservationInactive)
	_, err = h.op.ctr.spillBundle.openFile(context.Background(), g, 0, h.op.ctr.spillFS, "after-release")
	require.ErrorIs(t, err, process.ErrExecutionSpillReservationInactive)
}

func TestSpillWriterHandoffUnderFDPressure(t *testing.T) {
	h := newSpillTestHarness(t, 1<<30)
	t.Cleanup(func() { h.close(t) })
	require.NoError(t, h.budget.SetSpillCaps(1<<20, 2))
	g, err := h.budget.OpenGenerationWithSpillCaps(2, 1<<30, 1<<20, 2)
	require.NoError(t, err)
	h.op.ctr.hashmapBuilder.setBudget(g)
	payloads := [][]byte{[]byte("small"), bytes.Repeat([]byte{1}, (256<<10)+1), bytes.Repeat([]byte{2}, 256<<10)}
	for bucket, payload := range payloads {
		require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, bucket, payload, 1, nil))
	}
	bundle := h.op.ctr.spillBundle
	require.Equal(t, uint64(4<<20), g.Used(), "only the oversized first write needs a grant")
	for bucket := range payloads {
		require.Nil(t, bundle.entries[bucket].file)
	}
	reader, err := g.ReserveSpillFD(1)
	require.NoError(t, err)
	t.Cleanup(func() { reader.Release() })
	require.Equal(t, uint64(1), g.SpillFDUsed())

	files, err := bundle.accountedFiles(h.proc.Ctx, g)
	require.NoError(t, err)
	t.Cleanup(func() {
		for _, file := range files {
			require.NoError(t, file.Close())
		}
	})
	require.Equal(t, uint64(1), g.SpillFDUsed(), "only the active reader keeps its FD")
	require.Zero(t, g.Used(), "handoff returns all writer cache grants")
	bundle.release() // The old owner must not remove transferred spill data.
	for bucket := range 3 {
		func() {
			token, err := g.ReserveSpillFD(1)
			require.NoError(t, err)
			defer token.Release()
			file, err := files[bucket].Open(h.proc.Ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, files[bucket].Close()) }()
			actual, err := io.ReadAll(file)
			require.NoError(t, err)
			require.Equal(t, payloads[bucket], actual)
		}()
	}
	require.Zero(t, g.SpillDiskUsed())
	reader.Release()
	require.Zero(t, g.SpillFDUsed())
}

func TestSpillWriterCrossOwnerFDPressure(t *testing.T) {
	for _, sharedGeneration := range []bool{true, false} {
		t.Run(fmt.Sprintf("shared-generation=%t", sharedGeneration), func(t *testing.T) {
			first := newSpillTestHarness(t, 1<<30)
			t.Cleanup(func() { first.close(t) })
			second := newSpillTestHarness(t, 1<<30)
			t.Cleanup(func() { second.close(t) })
			require.NoError(t, first.budget.SetSpillCaps(1<<20, 2))
			g := first.generation
			if !sharedGeneration {
				var err error
				g, err = first.budget.OpenGenerationWithSpillCaps(2, 1<<30, 1<<20, 2)
				require.NoError(t, err)
			}
			second.op.ctr.hashmapBuilder.setBudget(g)
			require.NoError(t, first.op.ctr.writeSpillPayload(first.proc, first.files, 0, []byte("a"), 1, nil))
			reader, err := first.generation.ReserveSpillFD(1)
			require.NoError(t, err)
			t.Cleanup(func() { reader.Release() })
			readerFile, err := os.CreateTemp(t.TempDir(), "active-reader")
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, readerFile.Close()) })
			require.NoError(t, second.op.ctr.writeSpillPayload(second.proc, second.files, 0, []byte("b"), 1, nil))
			require.NoError(t, first.op.ctr.writeSpillPayload(first.proc, first.files, 0, []byte("a"), 1, nil))
			require.Equal(t, uint64(1), first.budget.SpillFDUsed(), "only the active reader retains an FD")
			for i, h := range []*spillTestHarness{first, second} {
				func() {
					generation := h.op.ctr.hashmapBuilder.budget
					files, err := h.op.ctr.spillBundle.accountedFiles(h.proc.Ctx, generation)
					require.NoError(t, err)
					defer func() { require.NoError(t, files[0].Close()) }()
					token, err := generation.ReserveSpillFD(1)
					require.NoError(t, err)
					defer token.Release()
					file, err := files[0].Open(h.proc.Ctx)
					require.NoError(t, err)
					defer func() { require.NoError(t, files[0].Close()) }()
					actual, err := io.ReadAll(file)
					require.NoError(t, err)
					require.Equal(t, []byte([]string{"aa", "b"}[i]), actual)
				}()
			}
			require.Zero(t, first.generation.Used())
			require.Zero(t, g.Used())
			require.Zero(t, first.budget.SpillDiskUsed())
			require.Equal(t, uint64(1), first.budget.SpillFDUsed())
		})
	}
}

func TestSpillWriterFailedAdmissionReturnsResources(t *testing.T) {
	for _, phase := range []string{"open", "disk", "handoff", "handoff-open"} {
		t.Run(phase, func(t *testing.T) {
			h := newSpillTestHarness(t, 1<<30)
			t.Cleanup(func() { h.close(t) })
			fs, err := h.op.ctr.getSpillFS(h.proc)
			require.NoError(t, err)
			switch phase {
			case "open":
				b := &spillFileBundle{entries: map[int]*spillFileEntry{
					0: {bucket: 0, fs: fs, name: h.op.ctr.spillUUID, created: true},
				}}
				h.op.ctr.spillBundle = b
				_, err = b.openFile(h.proc.Ctx, h.generation, 0, fs, h.op.ctr.spillUUID)
				require.Error(t, err)
			case "disk":
				require.NoError(t, h.budget.SetSpillCaps(1, 2))
				err = h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("too-large"), 1, nil)
				require.ErrorIs(t, err, process.ErrExecutionResourceAdmission)
			case "handoff":
				require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("ok"), 1, nil))
				h.op.ctr.spillBundle.entries[0].bytes++
				_, err = h.op.ctr.spillBundle.accountedFiles(h.proc.Ctx, h.generation)
				require.ErrorContains(t, err, "corrupted spill file size")
			case "handoff-open":
				require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, make([]byte, (256<<10)+1), 1, nil))
				require.Positive(t, h.generation.Used())
				entry := h.op.ctr.spillBundle.entries[0]
				require.Nil(t, entry.file)
				require.NoError(t, fs.RemoveFile(h.proc.Ctx, entry.name))
				_, err = h.op.ctr.spillBundle.accountedFiles(h.proc.Ctx, h.generation)
				require.ErrorIs(t, err, os.ErrNotExist)
			}
			require.Zero(t, h.generation.SpillFDUsed())
			h.op.ctr.spillBundle.release()
			require.Zero(t, h.generation.Used())
			require.Zero(t, h.generation.SpillDiskUsed())
		})
	}
}

// Input keys are observed before either retained copies or direct spill.
// The second batch arrives when the first is already on disk.
func TestOrderedBitmapDirectSpill(t *testing.T) {
	h := newSpillTestHarness(t, 128<<20)
	t.Cleanup(func() {
		defer h.close(t)
		h.op.ctr.hashmapBuilder.Free(h.proc)
		h.op.ctr.dropSpillScratchBuffers()
		require.NoError(t, h.op.releaseRecoveryCapacity(h.account, true))
	})
	h.proc.SetMessageBoard(message.NewMessageBoard())
	require.NoError(t, h.proc.SetExecutionResourceBudgetForTesting(h.generation))
	d, _ := runtimefilter.NewLocalDomain(types.T_int64, 1000, 2, 2, 1e6)
	t.Cleanup(d.Close)
	d.PlanOrderedBitmap(d.OrderedBitmapCost(1, 4096, 10e6, 1000, false))
	require.NoError(t, d.PrepareOrderedBitmap(h.proc))
	h.op.LocalDomain, h.op.LocalDomainSources = d, 2
	require.NoError(t, h.op.beginLocalDomain(h.proc))
	s, err := d.Begin(h.proc, 1, 2)
	require.NoError(t, err)
	s.Complete(false)
	h.op.IsShuffle, h.op.JoinMapRefCnt = true, 1
	h.op.Conditions = []*plan.Expr{newExpr(0, types.T_int64.ToType())}
	h.op.ctr.setSpillThreshold(1)
	require.NoError(t, h.op.installRecoveryCapacity(h.generation))
	require.NoError(t, h.op.ctr.hashmapBuilder.Prepare(h.op.Conditions, 0, 0, nil, h.proc))
	child := colexec.NewMockOperator()
	t.Cleanup(func() { child.Free(h.proc, false, nil) })
	for _, key := range []int64{5, 99} {
		input := batch.NewWithSize(1)
		input.Vecs[0] = testutil.MakeInt64Vector([]int64{key, key}, nil, h.proc.Mp())
		input.SetRowCount(2)
		child.WithBatchs([]*batch.Batch{input})
	}
	h.op.SetChildren([]vm.Operator{child})
	require.NoError(t, h.op.build(h.proc, process.NewAnalyzer(0, false, false, "hash build")))
	require.EqualValues(t, 4, spillFileRows(t, h))
	b, _, err := d.Wait(waitContext(t))
	require.NoError(t, err)
	require.True(t, d.Snapshot().Ordered.Ready)
	keys := make([]int64, 1024)
	for i := range keys {
		keys[i] = int64(i)
	}
	v := testutil.MakeInt64Vector(keys, nil, h.proc.Mp())
	defer v.Free(h.proc.Mp())
	mask := make([]byte, len(keys))
	v.SetSorted(true)
	p := d.NewProbe(b)
	require.Equal(t, runtimefilter.LocalDomainTested, p.Test(h.proc.Ctx, v, mask, 0, nil))
	require.EqualValues(t, len(keys), p.Stats().Rows)
	require.EqualValues(t, 1, mask[5])
	require.EqualValues(t, 1, mask[99])
	require.Zero(t, mask[98])
}

func TestDirectSpillKeepsAdmittedRecoveryUntilBuildEnds(t *testing.T) {
	for _, cancelAtEnd := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancelAtEnd), func(t *testing.T) {
			h := newSpillTestHarness(t, 8<<20)
			t.Cleanup(func() {
				h.op.ctr.hashmapBuilder.Free(h.proc)
				h.op.ctr.dropSpillScratchBuffers()
				require.NoError(t, h.op.releaseRecoveryCapacity(h.account, true))
				h.close(t)
				require.Zero(t, h.proc.Mp().CurrNB())
			})
			h.op.IsShuffle = true
			h.op.JoinMapRefCnt = 1
			h.op.Conditions = []*plan.Expr{newExpr(0, types.T_int64.ToType())}
			h.op.ctr.setSpillThreshold(0)
			require.NoError(t, h.op.installRecoveryCapacity(h.generation))
			require.NoError(t, h.op.ctr.hashmapBuilder.Prepare(h.op.Conditions, 0, 0, nil, h.proc))
			ctx, cancel := context.WithCancelCause(h.proc.Ctx)
			h.proc.Ctx = ctx
			t.Cleanup(func() { cancel(context.Canceled) })
			child := colexec.NewMockOperator()
			t.Cleanup(func() { child.Free(h.proc, false, nil) })
			// One skewed bucket fits in memory, but retaining it plus two
			// whole-batch scratch copies would spill before the second input.
			const rows = 512
			payload := []byte(strings.Repeat("x", 6<<10))
			for _, count := range []int{rows, 1} {
				input := batch.NewWithSize(2)
				child.WithBatchs([]*batch.Batch{input})
				input.Vecs[0] = vector.NewVec(types.T_int64.ToType(), h.proc.Mp())
				input.Vecs[1] = vector.NewVec(types.T_text.ToType(), h.proc.Mp())
				for i := range count {
					value := payload
					if i == rows-1 {
						// The last row must fit even after smaller selections have
						// populated the reusable vectors and marshal buffer.
						value = make([]byte, 512<<10)
					}
					require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(1), false, h.proc.Mp()))
					require.NoError(t, vector.AppendBytes(input.Vecs[1], value, false, h.proc.Mp()))
				}
				input.SetRowCount(count)
			}
			var reserved uint64
			child.WithBatchCallback(func(index int) {
				if index == 1 {
					require.Len(t, h.op.ctr.hashmapBuilder.Batches.Buf, 1)
					reserved, _ = h.op.ctr.recoveryCapacity.Snapshot()
					require.Positive(t, reserved)
					// New allocations are denied; borrowing already-admitted
					// recovery bytes must still drain both retained and direct input.
					require.NoError(t, h.budget.UpdateAggregateCap(1))
				}
			})
			ended := false
			child.WithEndOfDataCallback(func() {
				ended = true
				require.NotNil(t, h.op.ctr.recoveryCapacity)
				capacity, _ := h.op.ctr.recoveryCapacity.Snapshot()
				require.Equal(t, reserved, capacity, "continuation must reuse, not grow, its admitted floor")
				if cancelAtEnd {
					cancel(context.Canceled)
				}
			})
			h.op.SetChildren([]vm.Operator{child})
			err := h.op.build(h.proc, process.NewAnalyzer(0, false, false, "hash build"))
			if cancelAtEnd {
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, h.op.ctr.spillBundle)
				require.Zero(t, h.generation.SpillDiskUsed())
			} else {
				require.NoError(t, err)
				require.Equal(t, int64(rows+1), spillFileRows(t, h))
			}
			require.True(t, ended)
			require.Nil(t, h.op.ctr.recoveryCapacity)
			require.Zero(t, h.account.Snapshot().Used)
			require.Zero(t, h.generation.Used())
		})
	}
}

func (h *spillTestHarness) close(t *testing.T) {
	t.Helper()
	h.op.ctr.dropSpillScratchBuffers()
	h.op.ctr.freeSpillExprExecs()
	for _, file := range h.files {
		if file != nil {
			require.NoError(t, file.Close())
		}
	}
	if h.op.ctr.spillBundle != nil {
		h.op.ctr.spillBundle.release()
		h.op.ctr.spillBundle = nil
	}
	require.Zero(t, h.account.Snapshot().Used)
	require.Zero(t, h.generation.Used())
	require.NoError(t, h.op.ClearAllocationAccount(h.account))
	terminal, first, err := h.registry.CompleteTerminal(h.account)
	require.NoError(t, err)
	require.True(t, first)
	require.Equal(t, mpool.AllocationAccountTerminalValid, terminal.State)
	h.proc.Free()
}

func spillFileRows(t *testing.T, h *spillTestHarness) int64 {
	t.Helper()
	require.NotNil(t, h.op.ctr.spillBundle)
	h.op.ctr.spillBundle.mu.Lock()
	entries := make([]*spillFileEntry, 0, len(h.op.ctr.spillBundle.entries))
	for _, entry := range h.op.ctr.spillBundle.entries {
		entries = append(entries, entry)
	}
	h.op.ctr.spillBundle.mu.Unlock()
	var total int64
	for _, entry := range entries {
		if entry == nil {
			continue
		}
		file, err := entry.fs.OpenFile(context.Background(), entry.name)
		require.NoError(t, err)
		defer func() { require.NoError(t, file.Close()) }()
		_, err = file.Seek(0, io.SeekStart)
		require.NoError(t, err)
		reader := bufio.NewReader(file)
		for {
			var header [16]byte
			_, err = io.ReadFull(reader, header[:])
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			rows := types.DecodeInt64(header[:8])
			payload := types.DecodeInt64(header[8:])
			require.GreaterOrEqual(t, rows, int64(0))
			require.GreaterOrEqual(t, payload, int64(0))
			_, err = io.CopyN(io.Discard, reader, payload)
			require.NoError(t, err)
			var magic [8]byte
			_, err = io.ReadFull(reader, magic[:])
			require.NoError(t, err)
			require.Equal(t, uint64(spillMagic), types.DecodeUint64(magic[:]))
			total += rows
		}
	}
	return total
}

func TestComputeXXHashBuild(t *testing.T) {
	mp := mpool.MustNewZero()
	first := testutil.MakeInt32Vector([]int32{1, 2, 3}, nil, mp)
	second := testutil.MakeVarcharVector([]string{"a", "b", "c"}, nil, mp)
	defer first.Free(mp)
	defer second.Free(mp)
	hashes := make([]uint64, 3)
	computeXXHash([]*vector.Vector{first, second}, hashes)
	require.NotEqual(t, hashes[0], hashes[1])

	constant := testutil.MakeInt32Vector([]int32{5}, nil, mp)
	defer constant.Free(mp)
	constant.SetClass(vector.CONSTANT)
	computeXXHash([]*vector.Vector{constant}, hashes)
	require.Equal(t, hashes[0], hashes[1])
	require.Equal(t, hashes[1], hashes[2])
}

func TestShouldSpillBatches(t *testing.T) {
	bat := batch.NewWithSize(0)
	bat.SetRowCount(2)
	op := &HashBuild{IsShuffle: true, NeedHashMap: true}
	op.ctr.setSpillThreshold(1)
	op.ctr.hashmapBuilder.Batches.Buf = []*batch.Batch{bat}
	op.ctr.hashmapBuilder.InputBatchRowCount = bat.RowCount()
	check := func(want bool) {
		t.Helper()
		spill, err := op.shouldSpill(0)
		require.NoError(t, err)
		require.Equal(t, want, spill)
	}
	check(true)
	op.IsShuffle = false
	check(false)
	op.IsShuffle = true
	op.NeedHashMap = false
	check(false)
}

func TestAutoSpillFollowsActiveOwners(t *testing.T) {
	const capacity = 8 << 30
	budget := process.MustNewExecutionResourceBudget(capacity, capacity)
	first, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	participant, err := first.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer participant.Release()
	op := &HashBuild{IsShuffle: true, NeedHashMap: true}
	op.ctr.autoSpill, op.ctr.spillThreshold = true, 128<<20
	op.ctr.memoryGrowthParticipant = participant
	check := func(want bool) {
		t.Helper()
		spill, err := op.shouldSpill(768 << 20)
		require.NoError(t, err)
		require.Equal(t, want, spill)
	}
	check(false)
	second, err := budget.OpenGeneration(2)
	require.NoError(t, err)
	other, err := second.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer other.Release()
	check(true)
	require.Equal(t, uint64(512<<20), op.ctr.autoSpillLimitAtTrigger)
	require.True(t, other.Release())
	check(false)
}

func TestAutoSpillUsesLiveExecutionHeadroom(t *testing.T) {
	budget := process.MustNewExecutionResourceBudget(512*mpool.MB, 512*mpool.MB)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	first, err := generation.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	second, err := generation.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer first.Release()
	defer second.Release()

	op := &HashBuild{IsShuffle: true, NeedHashMap: true}
	op.ctr.autoSpill, op.ctr.spillThreshold = true, 256*mpool.MB
	op.ctr.memoryGrowthParticipant = first
	// A capped share does not lower the baseline unless the build exceeds that share.
	spill, err := op.shouldSpill(192 * mpool.MB)
	require.NoError(t, err)
	require.False(t, spill)

	retained, err := generation.ReserveTransientMemory(300 * mpool.MB)
	require.NoError(t, err)
	defer retained.Release()
	spill, err = op.shouldSpill(140 * mpool.MB)
	require.NoError(t, err)
	require.True(t, spill)
	require.True(t, op.ctr.autoSpillTriggered)
	require.Equal(t, uint64(106*mpool.MB), op.ctr.autoSpillLimitAtTrigger)
}

func TestEstimatedResidentBuildBytesUsesRowCountUpperBound(t *testing.T) {
	builder := &HashmapBuilder{keyWidth: 8}
	got, err := builder.EstimatedHashMapBytes(513)
	require.NoError(t, err)
	require.Equal(t, hashtable.EstimateInt64HashMapSize(513), got)

	builder.keyWidth = 9
	got, err = builder.EstimatedHashMapBytes(513)
	require.NoError(t, err)
	require.Equal(t, hashtable.EstimateStringHashMapSize(513), got)

	got, err = builder.EstimatedResidentBuildBytes(math.MaxUint64, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), got)

	_, err = builder.EstimatedHashMapBytes(-1)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	var nilBuilder *HashmapBuilder
	_, err = nilBuilder.EstimatedHashMapBytes(1)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	got, err = builder.EstimatedResidentBuildBytesForInput(math.MaxUint64, 1)
	require.NoError(t, err)
	require.Equal(t, uint64(math.MaxUint64), got)
	_, err = builder.EstimatedResidentBuildBytesForInput(0, -1)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
	_, err = nilBuilder.EstimatedResidentBuildBytesForInput(0, 1)
	require.ErrorIs(t, err, process.ErrExecutionResourceInvalid)
}

func BenchmarkAutoSpillRetainedProjection(b *testing.B) {
	proc := testutil.NewProcessWithOwnedMPool(b, "", mpool.MustNewZero())
	defer proc.Free()
	input := testutil.NewBatch([]types.Type{types.T_int64.ToType()}, true, colexec.DefaultBatchSize, proc.Mp())
	defer input.Clean(proc.Mp())
	executor, err := colexec.NewExpressionExecutor(proc, newExpr(0, types.T_int64.ToType()))
	require.NoError(b, err)
	defer executor.Free()
	for _, retainedBatches := range []int{128, 1024, 8192} {
		b.Run(fmt.Sprintf("batches=%d", retainedBatches), func(b *testing.B) {
			budget := process.MustNewExecutionResourceBudget(1<<40, 1<<40)
			generation, err := budget.OpenGeneration(1)
			require.NoError(b, err)
			participant, err := generation.RegisterMemoryGrowthParticipant()
			require.NoError(b, err)
			defer participant.Release()
			op := &HashBuild{IsShuffle: true, NeedHashMap: true}
			op.ctr.setSpillThreshold(0)
			op.ctr.memoryGrowthParticipant = participant
			hb := &op.ctr.hashmapBuilder
			hb.keyWidth = 8
			hb.executors = []colexec.ExpressionExecutor{executor}
			hb.Batches.Buf = make([]*batch.Batch, retainedBatches)
			for i := range hb.Batches.Buf {
				hb.Batches.Buf[i] = input
			}
			hb.Batches.MemSize = int64(input.Size()) * int64(retainedBatches)
			hb.InputBatchRowCount = input.RowCount() * (retainedBatches + 1)
			inputBytes := int64(input.Size())
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := op.shouldSpill(inputBytes); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestAutoSpillProjectsIncomingKeys(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	input := testutil.NewBatch([]types.Type{types.T_int64.ToType(), types.T_int64.ToType()}, true, 513, proc.Mp())
	defer input.Clean(proc.Mp())
	// A NULL key no longer changes the projected map kind.
	input.Vecs[0].GetNulls().Add(0)
	expr := newExpr(0, types.T_int64.ToType())
	expr.GetCol().RelPos = 1 // Direct keys still resolve against the single build batch.
	executor, err := colexec.NewExpressionExecutor(proc, expr)
	require.NoError(t, err)
	defer executor.Free()
	inputBytes := int64(input.Size())
	intBytes := hashtable.EstimateInt64HashMapSize(513)
	strBytes := hashtable.EstimateStringHashMapSize(513)
	require.Greater(t, strBytes, intBytes)
	limit := uint64(inputBytes) + (intBytes+strBytes)/2
	budget := process.MustNewExecutionResourceBudget(limit, limit)
	generation, err := budget.OpenGeneration(1)
	require.NoError(t, err)
	participant, err := generation.RegisterMemoryGrowthParticipant()
	require.NoError(t, err)
	defer participant.Release()
	op := &HashBuild{IsShuffle: true, NeedHashMap: true}
	op.ctr.setSpillThreshold(0)
	op.ctr.memoryGrowthParticipant = participant
	op.ctr.hashmapBuilder.keyWidth = 8
	op.ctr.hashmapBuilder.InputBatchRowCount = 513
	op.ctr.hashmapBuilder.executors = []colexec.ExpressionExecutor{executor}
	spill, err := op.shouldSpill(inputBytes)
	require.NoError(t, err)
	require.False(t, spill)
	projected, err := op.ctr.hashmapBuilder.EstimatedResidentBuildBytesForInput(
		uint64(inputBytes), 513)
	require.NoError(t, err)
	require.Equal(t, uint64(inputBytes)+intBytes, projected)
}

func TestAccountedSpillAdaptsAndPreservesRows(t *testing.T) {
	h := newSpillTestHarness(t, 80<<10)
	defer h.close(t)
	values := make([]int64, colexec.DefaultBatchSize)
	for i := range values {
		values[i] = int64(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt64Vector(values, nil, h.proc.Mp())
	input.SetRowCount(len(values))
	defer input.Clean(h.proc.Mp())
	executors, err := h.op.ctr.initSpillExprExecs(
		h.proc,
		[]*plan.Expr{newExpr(0, types.T_int64.ToType())},
	)
	require.NoError(t, err)
	analyzer := process.NewAnalyzer(0, false, false, "test")
	require.NoError(t, h.op.ctr.spillBatchWithPressure(
		h.proc, input, h.files, executors, analyzer, false,
	))
	require.Positive(t, analyzer.GetOpStats().ExtraStats["HashBuildSpillInputReductions"])
	require.NoError(t, h.op.ctr.flushSpillBuffers(h.proc, h.files, analyzer))
	require.Equal(t, int64(len(values)), spillFileRows(t, h))
}

func TestAccountedSpillBroadcastsPreparedParamKey(t *testing.T) {
	h := newSpillTestHarness(t, 80<<10)
	defer h.close(t)
	params := vector.NewVec(types.T_text.ToType(), h.proc.Mp())
	require.NoError(t, vector.AppendBytes(params, []byte("prepared"), false, h.proc.Mp()))
	defer func() {
		h.op.ctr.freeSpillExprExecs()
		params.Free(h.proc.Mp())
	}()
	h.proc.SetPrepareParams(params)

	values := make([]int64, colexec.DefaultBatchSize)
	for i := range values {
		values[i] = int64(i)
	}
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt64Vector(values, nil, h.proc.Mp())
	input.SetRowCount(len(values))
	defer input.Clean(h.proc.Mp())
	paramExpr := &plan.Expr{
		Typ:  plan.Type{Id: int32(types.T_text)},
		Expr: &plan.Expr_P{P: &plan.ParamRef{Pos: 0}},
	}
	executors, err := h.op.ctr.initSpillExprExecs(h.proc, []*plan.Expr{
		paramExpr,
		newExpr(0, types.T_int64.ToType()),
	})
	require.NoError(t, err)
	analyzer := process.NewAnalyzer(0, false, false, "test")
	require.NoError(t, h.op.ctr.spillBatchWithPressure(
		h.proc, input, h.files, executors, analyzer, false,
	))
	require.Positive(t,
		analyzer.GetOpStats().ExtraStats["HashBuildSpillInputReductions"])
	require.NoError(t, h.op.ctr.flushSpillBuffers(h.proc, h.files, analyzer))
	require.Equal(t, int64(len(values)), spillFileRows(t, h))
}

func TestAccountedSpillCoalescesWithoutDuplicateOwnership(t *testing.T) {
	h := newSpillTestHarness(t, 8<<20)
	defer h.close(t)
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeInt32Vector([]int32{1, 1, 1}, nil, h.proc.Mp())
	input.SetRowCount(3)
	defer input.Clean(h.proc.Mp())
	executors, err := h.op.ctr.initSpillExprExecs(
		h.proc,
		[]*plan.Expr{newExpr(0, types.T_int32.ToType())},
	)
	require.NoError(t, err)
	analyzer := process.NewAnalyzer(0, false, false, "test")
	for range 2 {
		require.NoError(t, h.op.ctr.spillBatchWithPressure(
			h.proc, input, h.files, executors, analyzer, false,
		))
	}
	var pending int
	for _, buffer := range h.op.ctr.spillAccountedBuckets {
		if buffer != nil {
			pending += buffer.Len()
		}
	}
	require.Positive(t, pending)
	require.NoError(t, h.op.ctr.flushSpillBuffers(h.proc, h.files, analyzer))
	require.Equal(t, int64(6), spillFileRows(t, h))
	require.Equal(t, h.account.Snapshot().Used, h.generation.Used())
}

func TestSpillWithoutAllocationAccountFailsClosed(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	bat := testutil.NewBatch([]types.Type{types.T_int32.ToType()}, true, 1, proc.Mp())
	defer bat.Clean(proc.Mp())
	err := (&container{}).spillBatchBounded(
		proc,
		bat,
		make([]*os.File, spillNumBuckets),
		nil,
		process.NewAnalyzer(0, false, false, "test"),
		false,
	)
	require.ErrorIs(t, err, mpool.ErrAllocationAccountInvalid)
}

func TestSpillMinimumUnitPressureIsControlled(t *testing.T) {
	h := newSpillTestHarness(t, 1<<10)
	defer h.close(t)
	input := batch.NewWithSize(1)
	input.Vecs[0] = testutil.MakeVarcharVector(
		[]string{strings.Repeat("x", 64<<10)}, nil, h.proc.Mp(),
	)
	input.SetRowCount(1)
	defer input.Clean(h.proc.Mp())
	executors, err := h.op.ctr.initSpillExprExecs(
		h.proc,
		[]*plan.Expr{newExpr(0, types.T_varchar.ToType())},
	)
	require.NoError(t, err)
	err = h.op.ctr.spillBatchWithPressure(
		h.proc,
		input,
		h.files,
		executors,
		process.NewAnalyzer(0, false, false, "test"),
		false,
	)
	var minimum *MinimumAllocationPressureError
	require.True(t, errors.As(err, &minimum), "unexpected error: %v", err)
	require.Contains(t, err.Error(), "last capacity refusal:")
	require.Equal(t, MemoryPressureMinimumUnit, MemoryPressureReasonOf(err))
}

func TestWriteSpillPayloadCancellationStopsBeforeIO(t *testing.T) {
	proc := testutil.NewProcessWithOwnedMPool(t, "", mpool.MustNewZero())
	defer proc.Free()
	ctx, cancel := context.WithCancelCause(proc.Ctx)
	process.ReplacePipelineCtx(proc, ctx, cancel)
	spillfs, err := proc.GetSpillFileService()
	require.NoError(t, err)
	file, err := spillfs.CreateFile(context.Background(), t.Name())
	require.NoError(t, err)
	defer func() {
		require.NoError(t, file.Close())
		require.NoError(t, spillfs.RemoveFile(context.Background(), t.Name()))
	}()
	proc.Cancel(context.Canceled)
	err = (&container{}).writeOpenSpillPayload(
		proc,
		file,
		0,
		[]byte("stale"),
		1,
		process.NewAnalyzer(0, false, false, "test"),
	)
	require.ErrorIs(t, err, context.Canceled)
	info, statErr := file.Stat()
	require.NoError(t, statErr)
	require.Zero(t, info.Size())
}

func TestSpillAppendAdmissionAndTruncateFailure(t *testing.T) {
	h := newSpillTestHarness(t, 1<<20)
	t.Cleanup(func() { h.close(t) })
	require.NoError(t, h.budget.SetSpillCaps(16, 4))
	require.NoError(t, h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("original"), 1, nil))
	entry := h.op.ctr.spillBundle.entries[0]
	fs, err := h.op.ctr.getSpillFS(h.proc)
	require.NoError(t, err)
	f, err := fs.OpenFile(h.proc.Ctx, entry.name)
	require.NoError(t, err)
	defer f.Close()
	// Rejected growth cannot extend the existing record.
	err = h.op.ctr.writeSpillPayload(h.proc, h.files, 0, []byte("too-large"), 1, nil)
	require.ErrorIs(t, err, process.ErrExecutionResourceAdmission)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.Equal(t, "original", string(got))
	require.Equal(t, uint64(8), h.generation.SpillDiskUsed())
	// A truncate error after admission retains its charge until bundle cleanup.
	ro, err := os.Open(f.Name())
	require.NoError(t, err)
	defer ro.Close()
	_, err = ro.Seek(0, io.SeekEnd)
	require.NoError(t, err)
	err = h.op.ctr.writeOpenSpillPayload(h.proc, ro, 0, []byte("tail"), 1, nil)
	require.Error(t, err)
	require.Equal(t, uint64(12), h.generation.SpillDiskUsed())
	require.Equal(t, uint64(8), entry.bytes)
	require.Equal(t, int64(1), entry.rows)
	require.NoError(t, ro.Close())
	require.NoError(t, f.Close())
	h.op.ctr.spillBundle.release()
	require.Zero(t, h.generation.SpillDiskUsed())
	require.Zero(t, h.generation.SpillFDUsed())
}
