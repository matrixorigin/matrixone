// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package backup

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/checkpoint"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/require"
)

func noCatalogPITR() executor.SQLExecutor {
	return executor.NewMemExecutor(func(string) (executor.Result, error) { return executor.Result{}, nil })
}

func TestBackupCatalogStart(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	now := time.Date(2026, 3, 31, 15, 16, 17, 0, time.UTC)
	cut := types.BuildTS(now.UnixNano(), 1)
	queryErr := errors.New("PITR lookup failed")
	failure := executor.NewMemExecutor(func(string) (executor.Result, error) { return executor.Result{}, queryErr })
	skipped, err := backupPITR(ctx, failure, types.TS{})
	require.NoError(t, err)
	require.Nil(t, skipped)
	_, err = backupPITR(ctx, failure, cut)
	require.ErrorIs(t, err, queryErr)
	got, err := backupPITR(ctx, noCatalogPITR(), cut)
	require.NoError(t, err)
	require.Nil(t, got)

	exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		require.Equal(t, 2, strings.Count(sql, "{MO_TS = '"+cut.ToString()+"'}"))
		res := executor.NewMemResult([]types.Type{types.T_uint8.ToType(), types.T_varchar.ToType(), types.T_varchar.ToType(), types.T_int64.ToType(), types.T_uuid.ToType(), types.T_uint64.ToType(), types.T_uint64.ToType()}, mp)
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendFixedRows(res, 0, []uint8{1}))
		require.NoError(t, executor.AppendStringRows(res, 1, []string{"h"}))
		require.NoError(t, executor.AppendStringRows(res, 2, []string{"table"}))
		require.NoError(t, executor.AppendFixedRows(res, 3, []int64{now.Add(-20 * time.Minute).UnixNano()}))
		require.NoError(t, executor.AppendFixedRows(res, 4, []types.Uuid{{1}}))
		require.NoError(t, executor.AppendFixedRows(res, 5, []uint64{33}))
		require.NoError(t, executor.AppendFixedRows(res, 6, []uint64{44}))
		return res.GetResult(), nil
	})
	got, err = backupPITR(ctx, exec, cut)
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Zero(t, mp.CurrNB())
	bad := executor.NewMemExecutor(func(string) (executor.Result, error) {
		res := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mp)
		res.NewBatchWithRowCount(1)
		require.NoError(t, executor.AppendStringRows(res, 0, []string{"invalid"}))
		return res.GetResult(), nil
	})
	_, err = backupPITR(ctx, bad, cut)
	require.Error(t, err)
	require.Zero(t, mp.CurrNB())
}

// Exercise the actual copied roots. A global checkpoint can sort before an
// older one in directory order, and the latest incremental may be separate.
func TestBackupPITRGlobalRoots(t *testing.T) {
	ctx := t.Context()
	ts := func(hour int64) types.TS { return types.BuildTS(hour*int64(time.Hour), 0) }
	src := newBackupMemoryFS(t, "source")
	defer src.Close(ctx)
	indexes := make(map[int64]objectio.Location)
	add := func(start, end int64) {
		t.Helper()
		data := logtail.NewCheckpointData_V2(common.CheckpointAllocator, logtail.DefaultCheckpointSize, src)
		defer data.Close()
		loc, _, err := data.Sync(ctx, src)
		require.NoError(t, err)
		kind := checkpoint.ET_Incremental
		if start == 0 {
			kind = checkpoint.ET_Global
		}
		writeBackupCheckpointMetadata(t, src, ts(start), ts(end), loc, kind)
		indexes[end] = loc
	}
	check := func(start, cut int64, expected ...int64) {
		t.Helper()
		dst := newBackupMemoryFS(t, "destination")
		defer dst.Close(ctx)
		_, copied, err := (backupFileCopier{}).copyCheckpointDir(ctx, src, dst, "ckp", ts(cut))
		require.NoError(t, err)
		pitr := logtail.NewBackupPITR(ts(cut), 42)
		require.NoError(t, pitr.AddPolicy(ctx, logtail.PitrLevelCluster, logtail.PitrUnitHour, uint8(cut-start), 0, types.Uuid{1}, 0))
		_, err = readBackupCheckpoints(ctx, "", dst, copied, ts(cut), pitr)
		require.NoError(t, err)
		files := make(map[string]*objectio.BackupObject)
		require.NoError(t, pitr.AddFiles(ctx, "", src, files))
		require.Len(t, files, len(expected))
		for _, end := range expected {
			require.Contains(t, files, indexes[end].Name().String(), "missing checkpoint ending at %d", end)
		}
	}
	add(10, 19)
	check(10, 19)
	add(0, 10)
	add(0, 20)
	add(20, 29)
	add(0, 30)
	add(30, 35)
	add(0, 40)
	check(15, 35, 10, 20, 30, 35)
	check(20, 35, 20, 30, 35)
	check(25, 30, 20, 30)
	check(31, 35, 30, 35)
	check(5, 40, 10, 20, 30, 40)
	writeBackupCheckpointMetadata(t, src, ts(0), ts(20), indexes[20], checkpoint.ET_Compacted)
	check(5, 35, 30, 35)
}

func TestBackupAccountSnapshotCut(t *testing.T) {
	ctx := t.Context()
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	cut := types.BuildTS(100, 1)
	errRead := errors.New("snapshot lookup failed")
	test := func(ts int64, id uint64, readErr error) (types.TS, error) {
		exec := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			if strings.Contains(sql, "mo_pitr") {
				return executor.Result{}, nil
			}
			require.Contains(t, sql, "mo_catalog.mo_snapshots {MO_TS = '100-1'}")
			require.Contains(t, sql, "level = 'account'")
			if readErr != nil {
				return executor.Result{}, readErr
			}
			res := executor.NewMemResult([]types.Type{types.T_int64.ToType(), types.T_uint64.ToType()}, mp)
			res.NewBatchWithRowCount(2)
			require.NoError(t, executor.AppendFixedRows(res, 0, []int64{90, ts}))
			require.NoError(t, executor.AppendFixedRows(res, 1, []uint64{7, id}))
			return res.GetResult(), nil
		})
		h, err := backupHistory(ctx, exec, cut)
		require.Zero(t, mp.CurrNB())
		if err != nil {
			return types.TS{}, err
		}
		require.NotNil(t, h)
		return h.HistoryStart(), nil
	}
	got, err := test(41, 7, nil)
	require.NoError(t, err)
	require.Equal(t, types.BuildTS(41, 0), got)
	_, err = test(1, 1, errRead)
	require.ErrorIs(t, err, errRead)
	for _, v := range []int64{-1, 0, 101} {
		_, err = test(v, 0, nil)
		require.Error(t, err)
	}
	_, err = test(50, 1<<32, nil)
	require.Error(t, err)
}
