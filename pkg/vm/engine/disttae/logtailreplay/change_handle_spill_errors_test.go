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

package logtailreplay

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/plan/function"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

func TestChangeRangeSpillCreationFailuresReleaseReservations(t *testing.T) {
	sentinel := errors.New("spill storage unavailable")
	for _, stage := range []string{"disk reservation", "file creation", "file with error"} {
		t.Run(stage, func(t *testing.T) {
			config, tracker := newTestChangeRangeSpillConfig(t)
			switch stage {
			case "disk reservation":
				config.ReserveDisk = func(uint64) (engine.ChangeRangeGrowingSpillReservation, error) {
					return nil, sentinel
				}
			case "file creation":
				config.FileFactory = func(context.Context, string) (*os.File, error) {
					return nil, sentinel
				}
			case "file with error":
				config.FileFactory = func(context.Context, string) (*os.File, error) {
					file, err := os.CreateTemp(t.TempDir(), "spill-*")
					require.NoError(t, err)
					t.Cleanup(func() {
						_, statErr := file.Stat()
						require.ErrorIs(t, statErr, os.ErrClosed)
					})
					return file, sentinel
				}
			}
			file, err := newRangeSpillFile(context.Background(), config)
			require.Nil(t, file)
			require.ErrorIs(t, err, sentinel)
			require.Len(t, tracker.fileReservations, 1)
			require.True(t, tracker.fileReservations[0].released)
			if stage != "disk reservation" {
				require.Len(t, tracker.diskReservations, 1)
				require.True(t, tracker.diskReservations[0].released)
			}
		})
	}
}

func TestChangeRangeSpillRejectsCorruptRecordsAndReleasesMemory(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(17), false, mp))
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	baseline := mp.CurrNB()

	for _, stage := range []string{"invalid size", "truncated file", "corrupt payload", "wrong row count"} {
		t.Run(stage, func(t *testing.T) {
			config, tracker := newTestChangeRangeSpillConfig(t)
			file, err := newRangeSpillFile(context.Background(), config)
			require.NoError(t, err)
			defer func() {
				require.NoError(t, file.Close())
				require.True(t, tracker.diskReservations[0].released)
				require.True(t, tracker.fileReservations[0].released)
			}()
			require.NoError(t, file.Append(bat))
			switch stage {
			case "invalid size":
				file.records[0].size = -1
			case "truncated file":
				require.NoError(t, file.file.Truncate(file.records[0].offset))
			case "corrupt payload":
				_, err = file.file.WriteAt([]byte{0xff}, file.records[0].offset)
				require.NoError(t, err)
			case "wrong row count":
				file.records[0].rows = 2
			}
			got, err := file.Read(0, mp)
			require.Nil(t, got)
			require.Error(t, err)
			require.Equal(t, baseline, mp.CurrNB())
		})
	}
}

func TestChangeRangeSpillClosedOperationsAndInvalidAppend(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	var closed *legacyColumnSpill
	_, err := closed.ReadAt(make([]byte, 1), 0)
	require.ErrorIs(t, err, os.ErrClosed)
	_, err = closed.Write([]byte("x"))
	require.ErrorIs(t, err, os.ErrClosed)
	require.ErrorContains(t, closed.Grow(1), "reservation is missing")
	require.NoError(t, closed.Close())
	var nilFile *rangeSpillFile
	require.NoError(t, nilFile.Close())

	config, tracker := newTestChangeRangeSpillConfig(t)
	file, err := newRangeSpillFile(context.Background(), config)
	require.NoError(t, err)
	require.ErrorContains(t, file.Append(nil), "invalid change range spill append")
	empty := batch.NewWithSize(0)
	require.ErrorContains(t, file.Append(empty), "invalid change range spill append")
	_, err = newRangeSpillRunReader(file, rangeSpillRun{firstRecord: 0, endRecord: 1}, mp)
	require.ErrorContains(t, err, "invalid change range spill record")
	require.NoError(t, file.Close())
	require.True(t, tracker.diskReservations[0].released)
	require.True(t, tracker.fileReservations[0].released)
	_, err = file.Read(0, mp)
	require.ErrorContains(t, err, "invalid change range spill record")
	require.Zero(t, mp.CurrNB())
}

func TestPersistedReplayExactPrimaryKeyFilter(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	defer bat.Clean(mp)
	for _, key := range []int64{1, 2, 3} {
		require.NoError(t, vector.AppendFixed(bat.Vecs[0], key, false, mp))
	}
	bat.SetRowCount(3)
	packer := types.NewPacker()
	key := bytes.Clone(readutil.EncodePrimaryKey(int64(2), packer))
	packer.Close()
	filter := &engine.PKFilter{ReplaySpec: &engine.PKReplaySpec{
		Op: function.EQUAL, Keys: [][]byte{key},
	}}
	require.NoError(t, filterExactReplayBatch(bat, 0, false, filter))
	require.Equal(t, []int64{2}, vector.MustFixedColWithTypeCheck[int64](bat.Vecs[0]))
	require.Equal(t, 1, bat.RowCount())

	missing := batch.NewWithSize(1)
	defer missing.Clean(mp)
	require.ErrorContains(t, filterExactReplayBatch(missing, 0, false, filter),
		"missing primary key column")
	require.NoError(t, filterExactReplayBatch(missing, 0, false, nil),
		"without an exact filter, a missing key is not inspected")
}

func TestRangeNetEffectSelectionAcrossDeleteAndInsert(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		firstDelete, lastDelete        bool
		skipDeletes, initial, recovery bool
		wantFirst, wantLast            bool
	}{
		{name: "delete then delete", firstDelete: true, lastDelete: true,
			wantLast: true},
		{name: "delete then insert", firstDelete: true, wantFirst: true, wantLast: true},
		{name: "skip old delete", firstDelete: true, skipDeletes: true, wantLast: true},
		{name: "insert then delete", lastDelete: true},
		{name: "bootstrap omits deleted key", lastDelete: true, initial: true},
		{name: "insert then delete replay preserves tombstone", lastDelete: true, recovery: true, wantLast: true},
		{name: "bootstrap replay preserves tombstone", lastDelete: true, initial: true, recovery: true, wantLast: true},
		{name: "insert then insert", wantLast: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := &rangeNetEffectRow{isDelete: tc.firstDelete}
			last := &rangeNetEffectRow{isDelete: tc.lastDelete}
			keepFirst, keepLast := selectRangeNetEffectRows(first, last, tc.skipDeletes, tc.initial, tc.recovery)
			require.Equal(t, tc.wantFirst, keepFirst)
			require.Equal(t, tc.wantLast, keepLast)
		})
	}
}

type scriptedSpillSource struct {
	batch *batch.Batch
	err   error
}

func (*scriptedSpillSource) init(bool, *mpool.MPool) error { return nil }
func (*scriptedSpillSource) IsEmpty() bool                 { return false }
func (*scriptedSpillSource) Rows() int                     { return 1 }
func (*scriptedSpillSource) NextTS() types.TS              { return types.TS{} }
func (*scriptedSpillSource) Close()                        {}
func (s *scriptedSpillSource) Next(dst **batch.Batch, mp *mpool.MPool) error {
	return s.QuickNext(dst, mp)
}
func (s *scriptedSpillSource) QuickNext(dst **batch.Batch, _ *mpool.MPool) error {
	if s.batch == nil {
		return moerr.GetOkExpectedEOF()
	}
	*dst = s.batch
	s.batch = nil
	return s.err
}

func newScriptedSpillSource(t *testing.T, mp *mpool.MPool, nextErr error) *baseHandle {
	t.Helper()
	bat := batch.NewWithSize(2)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	bat.Vecs[1] = vector.NewVec(types.T_TS.ToType())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
	require.NoError(t, vector.AppendFixed(bat.Vecs[1], types.BuildTS(10, 0), false, mp))
	bat.SetRowCount(1)
	return &baseHandle{
		inMemoryHandle: &scriptedSpillSource{batch: bat, err: nextErr},
		changesHandle:  &ChangeHandler{coarseMaxRow: 10},
	}
}

func TestSmallChangeRangePropagatesSourceErrorAndCancellation(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	sentinel := errors.New("source read failed after producing a batch")
	for _, stage := range []string{"data", "tombstone", "cancel"} {
		t.Run(stage, func(t *testing.T) {
			config, tracker := newTestChangeRangeSpillConfig(t)
			ctx := context.Background()
			data := &baseHandle{changesHandle: &ChangeHandler{coarseMaxRow: 10}}
			tombstone := &baseHandle{changesHandle: &ChangeHandler{coarseMaxRow: 10}}
			switch stage {
			case "data":
				data = newScriptedSpillSource(t, mp, sentinel)
			case "tombstone":
				tombstone = newScriptedSpillSource(t, mp, sentinel)
			case "cancel":
				data = newScriptedSpillSource(t, mp, moerr.GetOkExpectedEOF())
				var stop context.CancelFunc
				ctx, stop = context.WithCancel(ctx)
				stop()
			}
			gotData, gotTombstone, err := prepareRangeNetEffect(
				ctx, data, tombstone, 0, false, false, false, config, mp, 1, 0,
			)
			require.Nil(t, gotData)
			require.Nil(t, gotTombstone)
			if stage == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.ErrorIs(t, err, sentinel)
			}
			require.Empty(t, tracker.diskReservations, "a failed one-row read needs no spill")
			require.Empty(t, tracker.fileReservations)
			require.Zero(t, mp.CurrNB())
		})
	}
}

func TestChangeRangeSpillGuardsAndDefaultReaderLimit(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	_, err := newLegacyColumnSpill(context.Background(), engine.ChangeRangeSpillConfig{})
	require.ErrorContains(t, err, "spill is unavailable")
	first, last := selectRangeNetEffectRows(nil, &rangeNetEffectRow{}, false, false, false)
	require.False(t, first)
	require.False(t, last)
	require.NoError(t, (&rangeNetEffectOutput{}).append(
		context.Background(), nil, engine.ChangeRangeSpillConfig{}, mp, 1, 0))

	withRowID := batch.NewWithSize(2)
	withRowID.Vecs[0] = vector.NewVec(types.T_Rowid.ToType())
	withRowID.Vecs[1] = vector.NewVec(types.T_int64.ToType())
	require.Equal(t, 1, batchPrimaryKeyIndex(withRowID, 0, false))
	withRowID.Clean(mp)

	config, tracker := newTestChangeRangeSpillConfig(t)
	file, err := newRangeSpillFile(context.Background(), config)
	require.NoError(t, err)
	bat := batch.NewWithSize(1)
	bat.Vecs[0] = vector.NewVec(types.T_int64.ToType())
	require.NoError(t, vector.AppendFixed(bat.Vecs[0], int64(7), false, mp))
	bat.SetRowCount(1)
	defer bat.Clean(mp)
	disk := file.disk
	file.disk = nil
	require.ErrorContains(t, file.Append(bat), "disk reservation is missing")
	file.disk = disk
	require.NoError(t, file.Append(bat))
	reader, err := newSpilledBatchHandle(file, 1, 0, 0, mp)
	require.NoError(t, err)
	require.Equal(t, int(objectio.BlockMaxRows), reader.maxRows)
	require.NoError(t, reader.reader.next())
	require.True(t, reader.reader.exhausted)
	require.NoError(t, reader.reader.next(), "advancing an exhausted spill is idempotent")
	reader.Close()
	require.True(t, tracker.diskReservations[0].released)
	require.True(t, tracker.fileReservations[0].released)
}
