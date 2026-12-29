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
	"github.com/matrixorigin/matrixone/pkg/util/executor"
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
	bad := executor.NewMemExecutor(func(string) (executor.Result, error) { return protectionResponse(mp, "invalid") })
	_, err = backupPITR(ctx, bad, cut)
	require.Error(t, err)
	require.Zero(t, mp.CurrNB())
}
