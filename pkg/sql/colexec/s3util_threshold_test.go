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
	"sync/atomic"
	"testing"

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
			Attrs: []string{"a", "b"},
			Vecs: []*vector.Vector{
				testutil.MakeInt64Vector([]int64{1}, nil, proc.Mp()),
				testutil.MakeVarcharVector([]string{"x"}, nil, proc.Mp()),
			},
		}
		bat.SetRowCount(1)
		defer bat.Clean(proc.Mp())

		err = writer.Write(proc.Ctx, bat)
		require.NoError(t, err)

		blockInfoBat, err := writer.SyncAndFillBlockInfoBat(proc.Ctx)
		require.NoError(t, err)
		require.NotNil(t, blockInfoBat)
		require.Greater(t, blockInfoBat.RowCount(), 0)

		blockInfoBat, err = writer.SyncAndFillBlockInfoBat(proc.Ctx)
		require.NoError(t, err)
		require.NotNil(t, blockInfoBat)
		require.Equal(t, 0, blockInfoBat.RowCount())
	})

	t.Run("flush on sync", func(t *testing.T) {
		writer := NewCNS3DataWriter(proc.Mp(), fs, tableDef, -1, true)
		defer writer.Close()
		require.Equal(t, math.MaxInt, writer.MemorySizeThreshold())
	})

	t.Run("large input is split into readable objects", func(t *testing.T) {
		writer := NewCNS3DataWriter(proc.Mp(), fs, tableDef, 128, false)
		defer writer.Close()
		ids := []int64{7, 6, 5, 4, 3, 2, 1, 0}
		values := make([]string, len(ids))
		for i := range values {
			values[i] = strings.Repeat("x", 64)
		}
		bat := &batch.Batch{
			Attrs: []string{"a", "b"},
			Vecs: []*vector.Vector{
				testutil.MakeInt64Vector(ids, nil, proc.Mp()),
				testutil.MakeVarcharVector(values, nil, proc.Mp()),
			},
		}
		bat.SetRowCount(len(ids))
		defer bat.Clean(proc.Mp())
		require.NoError(t, writer.Write(proc.Ctx, bat))
		infos, err := writer.SyncAndFillBlockInfoBat(proc.Ctx)
		require.NoError(t, err)
		require.Greater(t, infos.RowCount(), 1)
		rows := 0
		for i := 0; i < infos.Vecs[0].Length(); i++ {
			info := objectio.DecodeBlockInfo(infos.Vecs[0].GetBytesAt(i))
			rows += int(objectio.Location(info.MetaLoc[:]).Rows())
		}
		require.Equal(t, len(ids), rows)
	})
}

func TestCNSTombstoneWriterBoundsVariableLengthRuns(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	fs, err := fileservice.Get[fileservice.FileService](proc.Base.FileService, defines.SharedFileServiceName)
	require.NoError(t, err)

	input, pkType, typs, want := newVarlenTombstoneInput(t, proc.Mp())
	defer input.Clean(proc.Mp())

	const threshold = 400
	writer := NewCNS3TombstoneWriter(proc.Mp(), fs, pkType, threshold)
	defer func() { require.NoError(t, writer.Close()) }()
	require.NoError(t, writer.Write(proc.Ctx, input))
	stats, err := writer.Sync(proc.Ctx)
	require.NoError(t, err)
	require.Equal(t, 2, len(stats), "the threshold crossing must start a new tombstone object")
	blockInfoBat, err := writer.FillBlockInfoBat()
	require.NoError(t, err)
	require.Equal(t, len(stats), blockInfoBat.RowCount(), "every tombstone object must reach the caller")

	seen := make(map[types.Rowid]bool, len(want))
	for _, stat := range stats {
		objectio.ForeachBlkInObjStatsList(false, nil, func(info objectio.BlockInfo, _ objectio.BlockObject) bool {
			loc := objectio.Location(info.MetaLoc[:])
			reader, err := ioutil.NewObjectReader(fs, loc)
			require.NoError(t, err)
			got, release, err := reader.LoadColumns(proc.Ctx, []uint16{0, 1}, typs, loc.ID(), proc.Mp())
			require.NoError(t, err)
			defer release()
			rowIDs := vector.MustFixedColNoTypeCheck[types.Rowid](got.Vecs[objectio.TombstoneAttr_Rowid_Idx])
			for i, rowID := range rowIDs {
				require.Equal(t, want[rowID], string(got.Vecs[objectio.TombstoneAttr_PK_Idx].GetBytesAt(i)))
				require.False(t, seen[rowID])
				seen[rowID] = true
			}
			return true
		}, stat)
	}
	require.Len(t, seen, len(want))
}

func TestCNSTombstoneWriterCleansEarlierRunOnFailure(t *testing.T) {
	proc := testutil.NewProc(t)
	defer proc.Free()

	base := testutil.NewSharedFS()
	defer base.Close(context.Background())
	writeErr := errors.New("injected second tombstone object failure")
	fs := &cnTombstoneFailureFS{FileService: base, failAt: 2, writeErr: writeErr}

	input, pkType, _, _ := newVarlenTombstoneInput(t, proc.Mp())
	defer input.Clean(proc.Mp())

	writer := NewCNS3TombstoneWriter(proc.Mp(), fs, pkType, 400)
	defer func() { require.NoError(t, writer.Close()) }()
	require.NoError(t, writer.Write(proc.Ctx, input))
	_, err := writer.Sync(proc.Ctx)
	require.ErrorIs(t, err, writeErr)

	files, err := fileservice.SortedList(base.List(context.Background(), ""))
	require.NoError(t, err)
	require.Empty(t, files, "a failed second run must remove the earlier unpublished object")
}

type cnTombstoneFailureFS struct {
	fileservice.FileService
	writes   atomic.Int32
	failAt   int32
	writeErr error
}

func (fs *cnTombstoneFailureFS) Write(ctx context.Context, vec fileservice.IOVector) error {
	if fs.writes.Add(1) == fs.failAt {
		return fs.writeErr
	}
	return fs.FileService.Write(ctx, vec)
}

func newVarlenTombstoneInput(
	t *testing.T,
	mp *mpool.MPool,
) (*batch.Batch, types.Type, []types.Type, map[types.Rowid]string) {
	t.Helper()
	pkType := types.T_varchar.ToType()
	attrs, typs := objectio.GetTombstoneSchema(pkType, objectio.HiddenColumnSelection_None)
	input := batch.NewWithSchema(false, attrs, typs)
	blockID := types.BuildTestBlockid(1, 2)
	want := make(map[types.Rowid]string, 3)
	for i := uint32(0); i < 3; i++ {
		rowID := types.NewRowid(&blockID, i)
		value := string(rune('a'+i)) + strings.Repeat("x", 128)
		require.NoError(t, vector.AppendFixed(input.Vecs[objectio.TombstoneAttr_Rowid_Idx], rowID, false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[objectio.TombstoneAttr_PK_Idx], []byte(value), false, mp))
		want[rowID] = value
	}
	input.SetRowCount(len(want))
	return input, pkType, typs, want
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
	bat.Attrs = []string{"payload"}
	bat.SetVector(0, vector.NewVec(types.T_text.ToType()))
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
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion-1)
	enabledAfterConstruction := NewCNS3DataWriterForService(
		serviceID, proc.Mp(), fs, tableDef, -1, true,
	)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion)
	require.Equal(t, uint8(compress.Lz4Chunked), writeAndColumnAlgorithm(enabledAfterConstruction))

	disabledAfterConstruction := NewCNS3DataWriterForService(
		serviceID, proc.Mp(), fs, tableDef, -1, true,
	)
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion-1)
	require.Equal(t, uint8(compress.Lz4), writeAndColumnAlgorithm(disabledAfterConstruction))

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, defines.MORPCLatestVersion)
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

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion-1)
	require.False(t, policy())
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion)
	require.True(t, policy())
	rt.SetGlobalVariables(moruntime.MOProtocolVersion, int32(chunkedColumnMinProtocolVersion))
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

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion-1)
	legacy := NewCNS3TombstoneWriterForService(
		serviceID, proc.Mp(), fs, types.T_int32.ToType(), -1,
	)
	require.NotNil(t, legacy)
	require.NoError(t, legacy.Close())

	rt.SetGlobalVariables(moruntime.MOProtocolVersion, chunkedColumnMinProtocolVersion)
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

type closeFailureFS struct {
	fileservice.FileService
	writes     int
	failDelete bool
}

func (f *closeFailureFS) Write(ctx context.Context, v fileservice.IOVector) error {
	f.writes++
	if f.writes == 2 {
		return errors.New("injected object write failure")
	}
	return f.FileService.Write(ctx, v)
}

func (f *closeFailureFS) Delete(ctx context.Context, names ...string) error {
	if f.failDelete {
		return errors.New("injected delete failure")
	}
	return f.FileService.Delete(ctx, names...)
}

func TestCNS3WriterCloseFreesBlockInfoWhenDeleteFails(t *testing.T) {
	ctx := context.Background()
	base := testutil.NewSharedFS()
	defer base.Close(ctx)
	fs := &closeFailureFS{FileService: base, failDelete: true}
	mp := mpool.MustNewZero()
	writer := NewCNS3DataWriter(mp, fs, testCNS3WriterTableDef(), 128, false)
	require.NoError(t, vector.AppendBytes(writer.blockInfoBat.Vecs[0], []byte(strings.Repeat("m", 128)), false, mp))
	writer.blockInfoBat.SetRowCount(1)
	input := batch.NewWithSchema(false, []string{"a", "b"}, []types.Type{types.T_int64.ToType(), types.T_varchar.ToType()})
	for i := 0; i < 8; i++ {
		require.NoError(t, vector.AppendFixed(input.Vecs[0], int64(i), false, mp))
		require.NoError(t, vector.AppendBytes(input.Vecs[1], []byte(strings.Repeat("x", 64)), false, mp))
	}
	input.SetRowCount(8)
	require.ErrorContains(t, writer.Write(ctx, input), "injected object write failure")
	input.Clean(mp)
	require.ErrorContains(t, writer.Close(), "injected delete failure")
	require.Nil(t, writer.blockInfoBat)
	require.NotNil(t, writer.sinker, "the caller can retry cleanup")
	require.Zero(t, mp.CurrNB(), "a discarded writer must not retain mpool buffers")
	onHeapBytes, onHeapObjects := mp.OnHeapOutstanding()
	require.Zero(t, onHeapBytes, "failed cleanup must release on-heap buffers")
	require.Zero(t, onHeapObjects, "failed cleanup must release on-heap allocations")
	fs.failDelete = false
	require.NoError(t, writer.Close())
	require.Nil(t, writer.sinker)
	files, err := fileservice.SortedList(base.List(ctx, ""))
	require.NoError(t, err)
	require.Empty(t, files)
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
