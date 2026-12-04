// Copyright 2021 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/stretchr/testify/require"
)

func TestCNS3DataWriterMemoryThresholdAndSyncAndFillBlockInfoBat(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
	require.NoError(t, err)

	tableDef := testCNS3WriterTableDef()

	t.Run("custom threshold", func(t *testing.T) {
		writer := NewCNS3DataWriter(proc.Mp(), fs, tableDef, 1, false)
		defer writer.Close()

		require.Equal(t, 1, writer.MemorySizeThreshold())

		bat := &batch.Batch{
			Vecs: []*vector.Vector{
				testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp()),
				testutil.MakeVarcharVector([]string{"x"}, nil, proc.Mp()),
			},
		}
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		err = writer.Write(proc.Ctx, bat)
		require.NoError(t, err)

		blockInfoBat, err := writer.SyncAndFillBlockInfoBat(proc.Ctx, proc.Mp())
		require.NoError(t, err)
		require.NotNil(t, blockInfoBat)
		require.Greater(t, blockInfoBat.RowCount(), 0)

		blockInfoBat, err = writer.SyncAndFillBlockInfoBat(proc.Ctx, proc.Mp())
		require.NoError(t, err)
		require.NotNil(t, blockInfoBat)
		require.Equal(t, 0, blockInfoBat.RowCount())
	})

	t.Run("flush on sync", func(t *testing.T) {
		writer := NewCNS3DataWriter(proc.Mp(), fs, tableDef, -1, true)
		defer writer.Close()
		require.Equal(t, math.MaxInt, writer.MemorySizeThreshold())
	})
}

func TestCNS3WriterTransfersOnlyUnpersistedTail(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
	require.NoError(t, err)
	for _, tc := range []struct {
		name      string
		threshold int
		tailCap   int
		retained  bool
	}{
		{name: "already spilled", threshold: 1, tailCap: 1 << 20},
		{name: "small staged tail", threshold: 1 << 20, tailCap: 1 << 20, retained: true},
		{name: "staged tail exceeds retention budget", threshold: 1 << 20, tailCap: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writer := NewCNS3DataWriter(proc.Mp(), fs, testCNS3WriterTableDef(), tc.threshold, false)
			defer writer.Close()
			input := batch.NewWithSize(2)
			input.Vecs[0] = testutil.MakeInt64Vector([]int64{7}, nil, proc.Mp())
			input.Vecs[1] = testutil.MakeVarcharVector([]string{"tail"}, nil, proc.Mp())
			input.SetRowCount(1)
			defer input.Clean(proc.Mp())
			require.NoError(t, writer.Write(proc.Ctx, input))
			tail := writer.TakeStagedBatches(tc.tailCap)
			defer func() {
				for _, bat := range tail {
					bat.Clean(proc.Mp())
				}
			}()
			stats, err := writer.Sync(proc.Ctx)
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			var keys []int64
			var values []string
			for _, bat := range tail {
				keys = append(keys, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
				values = append(values, bat.Vecs[1].GetStringAt(0))
			}
			for _, stat := range stats {
				reader, err := ioutil.NewObjectReader(fs, stat.ObjectLocation())
				require.NoError(t, err)
				for block := range stat.BlkCnt() {
					bat, release, err := reader.LoadColumns(proc.Ctx, []uint16{0, 1}, nil, uint16(block), proc.Mp())
					require.NoError(t, err)
					keys = append(keys, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0])...)
					values = append(values, bat.Vecs[1].GetStringAt(0))
					release()
				}
			}
			require.Equal(t, []int64{7}, keys)
			require.Equal(t, []string{"tail"}, values)
			if tc.retained {
				require.Empty(t, stats, "a transferred tail must not also be persisted")
			} else {
				require.Empty(t, tail, "rows outside the retention budget remain represented by durable object stats")
			}
		})
	}
}

func TestCNS3DataWriterChunkedColumnProtocolGateIsLive(t *testing.T) {
	previousObjectSizeLimit := objectio.ObjectSizeLimit
	objectio.SetObjectSizeLimit(3 * mpool.GB)
	t.Cleanup(func() { objectio.SetObjectSizeLimit(previousObjectSizeLimit) })

	proc := testutil.NewProc(t)
	defer proc.Free()
	fs, err := fileservice.Get[fileservice.FileService](
		proc.Base.FileService, defines.SharedFileServiceName,
	)
	require.NoError(t, err)

	serviceID := "chunked-column-" + t.Name()
	rt := moruntime.DefaultRuntime()
	originalVersion, hadOriginalVersion := rt.GetGlobalVariables(moruntime.MOProtocolVersion)
	t.Cleanup(func() {
		if hadOriginalVersion {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, originalVersion)
		} else {
			rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
		}
	})
	moruntime.SetupServiceBasedRuntime(serviceID, rt)

	tableDef := &plan.TableDef{
		Name: "wide_column",
		Cols: []*plan.ColDef{
			{ColId: 0, Name: "payload", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_text)}},
			{ColId: 1, Name: catalog.Row_ID, Seqnum: 1, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: &plan.PrimaryKeyDef{},
	}
	bat := batch.NewWithSize(1)
	bat.SetVector(0, vector.NewVec(types.T_text.ToType(), proc.Mp()))
	payload := make([]byte, 20<<10)
	for i := range 512 {
		payload[0] = byte(i)
		require.NoError(t, vector.AppendBytes(bat.Vecs[0], payload, false, proc.Mp()))
	}
	bat.SetRowCount(bat.Vecs[0].Length())
	defer bat.Clean(proc.Mp())

	writeAndColumnAlgorithm := func(writer *CNS3Writer) uint8 {
		t.Helper()
		defer writer.Close()
		require.NoError(t, writer.Write(proc.Ctx, bat))
		stats, syncErr := writer.Sync(proc.Ctx)
		require.NoError(t, syncErr)
		require.Len(t, stats, 1)
		location := stats[0].ObjectLocation()
		meta, loadErr := objectio.FastLoadObjectMeta(proc.Ctx, &location, false, fs)
		require.NoError(t, loadErr)
		dataMeta, ok := meta.DataMeta()
		require.True(t, ok)
		return dataMeta.GetBlockMeta(0).MustGetColumn(0).Location().Alg()
	}

	// The latest pre-feature protocol must remain on the legacy extent format.
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion28)
	enabledAfterConstruction := NewCNS3DataWriterForService(
		serviceID, proc.Mp(), fs, tableDef, -1, true,
	)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion29)
	require.Equal(t, uint8(compress.Lz4Chunked), writeAndColumnAlgorithm(enabledAfterConstruction))

	disabledAfterConstruction := NewCNS3DataWriterForService(
		serviceID, proc.Mp(), fs, tableDef, -1, true,
	)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion28)
	require.Equal(t, uint8(compress.Lz4), writeAndColumnAlgorithm(disabledAfterConstruction))

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion16)
	withoutServiceOwner := NewCNS3DataWriter(proc.Mp(), fs, tableDef, -1, true)
	require.Equal(t, uint8(compress.Lz4), writeAndColumnAlgorithm(withoutServiceOwner))
}

func TestChunkedColumnPolicyProtocolThreshold(t *testing.T) {
	require.Nil(t, chunkedColumnPolicyForService(""))

	serviceID := fmt.Sprintf("chunked-policy-%s", t.Name())
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)
	policy := chunkedColumnPolicyForService(serviceID)
	require.NotNil(t, policy)

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion28)
	require.False(t, policy())
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion29)
	require.True(t, policy())
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, int32(defines.MORPCVersion29))
	require.False(t, policy())

	missingPolicy := chunkedColumnPolicyForService("missing-" + serviceID)
	require.NotNil(t, missingPolicy)
	require.False(t, missingPolicy())
}

func TestCNS3TombstoneWriterProtocolGate(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	fs, err := fileservice.Get[fileservice.FileService](
		proc.Base.FileService, defines.SharedFileServiceName,
	)
	require.NoError(t, err)

	serviceID := fmt.Sprintf("chunked-tombstone-%s", t.Name())
	rt := moruntime.DefaultRuntime()
	moruntime.SetupServiceBasedRuntime(serviceID, rt)

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion28)
	legacy := NewCNS3TombstoneWriterForService(
		serviceID, proc.Mp(), fs, types.T_int32.ToType(), -1,
	)
	require.NotNil(t, legacy)
	require.NoError(t, legacy.Close())

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCVersion29)
	chunked := NewCNS3TombstoneWriterForService(
		serviceID, proc.Mp(), fs, types.T_int32.ToType(), -1,
	)
	require.NotNil(t, chunked)
	require.NoError(t, chunked.Close())

	withoutOwner := NewCNS3TombstoneWriter(
		proc.Mp(), fs, types.T_int32.ToType(), -1,
	)
	require.NotNil(t, withoutOwner)
	require.NoError(t, withoutOwner.Close())
}

func testCNS3WriterTableDef() *plan.TableDef {
	return &plan.TableDef{
		Name: "t1",
		Cols: []*plan.ColDef{
			{ColId: 0, Name: "a", Seqnum: 0, Typ: plan.Type{Id: int32(types.T_int64)}, NotNull: true, Primary: true, Default: &plan.Default{NullAbility: false}},
			{ColId: 1, Name: "b", Seqnum: 1, Typ: plan.Type{Id: int32(types.T_varchar), Width: 8192}, NotNull: true},
			{ColId: 2, Name: catalog.Row_ID, Seqnum: 2, Typ: plan.Type{Id: int32(types.T_Rowid)}},
		},
		Pkey: &plan.PrimaryKeyDef{
			Cols:        []uint64{0},
			PkeyColId:   0,
			PkeyColName: "a",
			Names:       []string{"a"},
		},
		Name2ColIndex: map[string]int32{
			"a":            0,
			"b":            1,
			catalog.Row_ID: 2,
		},
	}
}

func TestCNS3TombstoneMultipleObjectsReachConsumer(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()
	fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
	require.NoError(t, err)
	pkType := types.T_text.ToType()
	_, typs := objectio.GetTombstoneSchema(pkType, objectio.HiddenColumnSelection_None)
	input := batch.NewWithTypes(typs, proc.Mp())
	defer input.Clean(proc.Mp())
	want := make(map[types.Rowid]string)
	for i := 0; i < 4; i++ {
		row := types.BuildTestRowid(1, int64(i))
		value := fmt.Sprintf("%d:%s", i, strings.Repeat("x", 300))
		want[row] = value
		require.NoError(t, vector.AppendFixed(input.Vecs[0], row, false, proc.Mp()))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(value), false, proc.Mp()))
	}
	input.SetRowCount(len(want))
	writer := NewCNS3TombstoneWriter(proc.Mp(), fs, pkType, 512)
	defer writer.Close()
	require.NoError(t, writer.Write(proc.Ctx, input))
	stats, err := writer.Sync(proc.Ctx)
	require.NoError(t, err)
	require.Len(t, stats, len(want))
	seen := make(map[types.Rowid]string)
	for _, stat := range stats {
		objectio.ForeachBlkInObjStatsList(false, nil, func(info objectio.BlockInfo, _ objectio.BlockObject) bool {
			loc := objectio.Location(info.MetaLoc[:])
			reader, err := ioutil.NewObjectReader(fs, loc)
			require.NoError(t, err)
			got, release, err := reader.LoadColumns(proc.Ctx, objectio.TombstoneSeqnums_CN_Created, typs, loc.ID(), proc.Mp())
			require.NoError(t, err)
			defer release()
			for row, id := range vector.MustFixedColNoTypeCheck[types.Rowid](got.Vecs[0]) {
				seen[id] = string(got.Vecs[1].GetBytesAt(row))
			}
			return true
		}, stat)
	}
	require.Equal(t, want, seen)
	blocks, err := writer.FillBlockInfoBat(proc.Mp())
	require.NoError(t, err)
	require.Equal(t, len(stats), blocks.RowCount())
	actualNames := make([]string, 0, blocks.RowCount())
	for i := 0; i < blocks.RowCount(); i++ {
		var stat objectio.ObjectStats
		stat.UnMarshal(blocks.Vecs[0].GetBytesAt(i))
		actualNames = append(actualNames, stat.ObjectName().String())
	}
	wantNames := make([]string, 0, len(stats))
	for _, stat := range stats {
		wantNames = append(wantNames, stat.ObjectName().String())
	}
	require.ElementsMatch(t, wantNames, actualNames)
}

type cleanupDeadlineFS struct {
	fileservice.FileService
	failDelete bool
	deletes    int
	value      any
	deadline   time.Time
	contextErr error
}

type cleanupDeadlineKey struct{}

func (f *cleanupDeadlineFS) Write(ctx context.Context, data fileservice.IOVector) error {
	if err := f.FileService.Write(ctx, data); err != nil {
		return err
	}
	return errors.New("injected post-commit failure")
}
func (f *cleanupDeadlineFS) Delete(ctx context.Context, paths ...string) error {
	f.deletes++
	f.value = ctx.Value(cleanupDeadlineKey{})
	f.deadline, _ = ctx.Deadline()
	f.contextErr = ctx.Err()
	if f.failDelete {
		return errors.New("delete unavailable")
	}
	return f.FileService.Delete(ctx, paths...)
}

func TestCNS3CleanupHonorsOriginalDeadline(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprintf("expired=%v", expired), func(t *testing.T) {
			proc := testutil.NewProc(t)
			defer proc.Free()
			base, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
			require.NoError(t, err)
			fs := &cleanupDeadlineFS{FileService: base, failDelete: true}
			writer := NewCNS3DataWriter(proc.Mp(), fs, testCNS3WriterTableDef(), 1, false)
			defer writer.Close()
			input := &batch.Batch{Vecs: []*vector.Vector{
				testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp()),
				testutil.MakeVarcharVector([]string{"value"}, nil, proc.Mp()),
			}}
			input.SetRowCount(1)
			defer input.Clean(proc.Mp())
			require.ErrorContains(t, writer.Write(context.Background(), input), "post-commit failure")
			require.Len(t, writer.PendingUnpublishedRuns(), 1)
			fs.failDelete = false
			deadline := time.Now().Add(time.Minute)
			if expired {
				deadline = time.Now().Add(-time.Second)
			}
			ctx, cancel := context.WithDeadline(context.WithValue(context.Background(), cleanupDeadlineKey{}, "original value"), deadline)
			cancel() // teardown is allowed to outlive cancellation, but not the deadline
			priorDeletes := fs.deletes
			started := time.Now()
			err = writer.CleanupUnpublished(ctx)
			if expired {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, priorDeletes, fs.deletes, "expired teardown must not invoke storage")
				require.Len(t, writer.PendingUnpublishedRuns(), 1)
				_, err = writer.RetryUnpublishedRuns(context.Background())
				require.NoError(t, err)
			} else {
				require.NoError(t, err)
				require.Equal(t, priorDeletes+1, fs.deletes)
				require.Equal(t, "original value", fs.value)
				require.NoError(t, fs.contextErr)
				require.False(t, fs.deadline.Before(started))
				require.False(t, fs.deadline.After(time.Now().Add(10*time.Second)))
				require.False(t, fs.deadline.After(deadline))
			}
			require.Empty(t, writer.PendingUnpublishedRuns())
		})
	}
}
