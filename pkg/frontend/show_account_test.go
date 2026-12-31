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

package frontend

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func normalizeSQL(sql string) string {
	return strings.Join(strings.Fields(sql), " ")
}

func Test_getSqlForAccountInfo(t *testing.T) {
	type arg struct {
		name            string
		s               string
		accID           int64
		needObjectCount bool
		wantContains    []string
		wantNotContains []string
	}
	args := []arg{
		{
			name:  "all accounts",
			s:     "show accounts;",
			accID: -1,
			wantContains: []string{
				"WITH db_counts AS (",
				"COUNT(DISTINCT md.dat_id) AS db_count",
				"tbl_counts AS (",
				"COUNT(*) AS tbl_count",
				"JOIN db_counts ON ma.account_id = db_counts.account_id",
				"JOIN tbl_counts ON ma.account_id = tbl_counts.account_id",
			},
			wantNotContains: []string{
				"mo_catalog.mo_tables AS mt JOIN mo_catalog.mo_database AS md",
				"db_tbl_counts",
				"LEFT JOIN",
			},
		},
		{
			name:  "like filter",
			s:     "show accounts like '%abc';",
			accID: -1,
			wantContains: []string{
				"where ma.account_name like '%abc'",
			},
		},
		{
			name:  "like filter with quote",
			s:     "show accounts like 'ab''cd';",
			accID: -1,
			wantContains: []string{
				"where ma.account_name like 'ab''cd'",
			},
		},
		{
			name:  "like filter with backslash",
			s:     "show accounts like 'ab\\_cd';",
			accID: -1,
			wantContains: []string{
				"where ma.account_name like 'ab\\\\_cd'",
			},
		},
		{
			name:  "exact account filter",
			s:     "show accounts;",
			accID: 100,
			wantContains: []string{
				"WHERE md.account_id = 100",
				"AND mt.account_id = 100",
				"where ma.account_id = 100",
			},
		},
		{
			name:  "like and exact account filter",
			s:     "show accounts like '%abc';",
			accID: 100,
			wantContains: []string{
				"where ma.account_name like '%abc' and ma.account_id = 100",
				"WHERE md.account_id = 100",
				"AND mt.account_id = 100",
			},
		},
		{
			name:            "object count",
			s:               "show accounts;",
			accID:           -1,
			needObjectCount: true,
			wantContains: []string{
				"CAST(0 AS BIGINT) AS object_count",
			},
		},
		{
			name:            "object count with exact account filter",
			s:               "show accounts;",
			accID:           100,
			needObjectCount: true,
			wantContains: []string{
				"CAST(0 AS BIGINT) AS object_count",
				"WHERE md.account_id = 100",
				"AND mt.account_id = 100",
				"where ma.account_id = 100",
			},
		},
	}

	for _, a := range args {
		t.Run(a.name, func(t *testing.T) {
			one, err := parsers.ParseOne(context.Background(), dialect.MYSQL, a.s, 1)
			require.NoError(t, err)
			sa1 := one.(*tree.ShowAccounts)
			got := normalizeSQL(getSqlForAccountInfo(sa1.Like, a.accID, a.needObjectCount))
			for _, fragment := range a.wantContains {
				assert.Contains(t, got, normalizeSQL(fragment))
			}
			for _, fragment := range a.wantNotContains {
				assert.NotContains(t, got, normalizeSQL(fragment))
			}
			_, err = parsers.ParseOne(context.Background(), dialect.MYSQL, got, 1)
			require.NoError(t, err)
		})
	}
}

func TestGetSpecialTableInfoSQLUsesMySQLCastSpacing(t *testing.T) {
	sql := fmt.Sprintf(getSpecialTablesInfoFormat, sysAccountID, sysAccountID)
	stmt, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
	require.NoError(t, err)
	stmt.Free()
}

func TestBuildShowAccountsSQL(t *testing.T) {
	sysAccount := &TenantInfo{Tenant: GetDefaultTenant()}
	tenantAccount := &TenantInfo{Tenant: "tenant", TenantID: 42}
	allAccounts := &tree.ShowAccounts{}
	filtered, err := parsers.ParseOne(context.Background(), dialect.MYSQL, "show accounts like 'tenant%'", 1)
	require.NoError(t, err)
	filteredAccounts := filtered.(*tree.ShowAccounts)

	tests := []struct {
		name            string
		account         *TenantInfo
		statement       *tree.ShowAccounts
		database        string
		wantObjectCount bool
		wantContains    []string
		wantNotContains []string
	}{
		{
			name:            "metrics cron query",
			account:         sysAccount,
			statement:       allAccounts,
			database:        mometric.MetricDBConst,
			wantObjectCount: true,
			wantContains: []string{
				"CAST(0 AS BIGINT) AS object_count",
			},
			wantNotContains: []string{
				"where ma.account_id =",
			},
		},
		{
			name:      "non metrics database",
			account:   sysAccount,
			statement: allAccounts,
			database:  "mo_catalog",
			wantNotContains: []string{
				"AS object_count",
			},
		},
		{
			name:      "filtered sys query",
			account:   sysAccount,
			statement: filteredAccounts,
			database:  mometric.MetricDBConst,
			wantContains: []string{
				"where ma.account_name like 'tenant%'",
			},
			wantNotContains: []string{
				"AS object_count",
			},
		},
		{
			name:      "tenant query",
			account:   tenantAccount,
			statement: filteredAccounts,
			database:  mometric.MetricDBConst,
			wantContains: []string{
				"WHERE md.account_id = 42",
				"AND mt.account_id = 42",
				"where ma.account_id = 42",
			},
			wantNotContains: []string{
				"AS object_count",
				"account_name like",
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rawSQL, needObjectCount := buildShowAccountsSQL(test.account, test.statement, test.database)
			sql := normalizeSQL(rawSQL)
			require.Equal(t, test.wantObjectCount, needObjectCount)
			for _, fragment := range test.wantContains {
				require.Contains(t, sql, normalizeSQL(fragment))
			}
			for _, fragment := range test.wantNotContains {
				require.NotContains(t, sql, normalizeSQL(fragment))
			}
			_, err := parsers.ParseOne(context.Background(), dialect.MYSQL, sql, 1)
			require.NoError(t, err)
		})
	}
}

func Test_updateStorageSize(t *testing.T) {

	proc := testutil.NewProc(t)

	size := uint64(9999 * 1024 * 1024)
	bat := batch.Batch{}
	bat.Vecs = append(bat.Vecs, vector.NewVec(types.T_float64.ToType(), proc.Mp()))
	vector.AppendFixed[float64](bat.Vecs[0], float64(0x00), false, proc.GetMPool())
	updateStorageSize(bat.Vecs[0], uint64(size), 0)
	require.Equal(t, float64(size)/1024/1024, vector.GetFixedAtWithTypeCheck[float64](bat.Vecs[0], 0))
}

func Test_updateCount(t *testing.T) {

	proc := testutil.NewProc(t)

	ori := int64(0x12)
	add := int64(0x12)
	bat := batch.Batch{}
	bat.Vecs = append(bat.Vecs, vector.NewVec(types.T_int64.ToType(), proc.Mp()))
	vector.AppendFixed[int64](bat.Vecs[0], ori, false, proc.GetMPool())
	updateCount(bat.Vecs[0], add, 0)
	require.Equal(t, ori+add, vector.GetFixedAtWithTypeCheck[int64](bat.Vecs[0], 0))
}

func TestRequestStorageUsageWithNoTN(t *testing.T) {
	rt := moruntime.ServiceRuntime("")
	oldCluster, hadOldCluster := rt.GetGlobalVariables(moruntime.ClusterService)
	emptyCluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh())
	rt.SetGlobalVariables(moruntime.ClusterService, emptyCluster)
	t.Cleanup(func() {
		if hadOldCluster {
			rt.SetGlobalVariables(moruntime.ClusterService, oldCluster)
		} else {
			rt.CompareAndDeleteGlobalVariables(moruntime.ClusterService, emptyCluster)
		}
		emptyCluster.Close()
	})

	ses := newTestSession(t)
	t.Cleanup(ses.Close)

	response, tried, err := requestStorageUsage(context.Background(), ses, nil)
	require.Nil(t, response)
	require.False(t, tried)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoAvailableBackend), err)
}

type accountTableSizeEngine struct {
	engine.Engine
	query func(context.Context, []uint64, bool) (map[uint64]uint64, bool, error)
}

func (e accountTableSizeEngine) QueryAccountTableSizes(ctx context.Context, accounts []uint64, force bool) (map[uint64]uint64, bool, error) {
	return e.query(ctx, accounts, force)
}

func TestTryGetSizeFromMTS(t *testing.T) {
	for _, test := range []struct {
		name     string
		accounts [][]int64
		wantIDs  []uint64
		force    bool
		wrapped  bool
	}{
		{name: "empty"},
		{name: "sys", accounts: [][]int64{{0}}, wantIDs: []uint64{0}},
		{name: "single tenant", accounts: [][]int64{{7}}, wantIDs: []uint64{7}, force: true},
		{name: "multiple batches", accounts: [][]int64{{7}, {9}}, wantIDs: []uint64{7, 9}},
		{name: "wrapped engine", accounts: [][]int64{{7, 9}}, wantIDs: []uint64{7, 9}, wrapped: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			var eng engine.Engine = accountTableSizeEngine{query: func(_ context.Context, ids []uint64, force bool) (map[uint64]uint64, bool, error) {
				calls++
				require.Equal(t, test.wantIDs, ids)
				require.Equal(t, test.force, force)
				result := make(map[uint64]uint64)
				for _, id := range ids {
					result[id] = 1<<53 + 1
				}
				return result, true, nil
			}}
			if test.wrapped {
				eng = &engine.EntireEngine{Engine: eng}
			}
			sizes, ok := tryGetSizeFromMTS(context.Background(), eng, test.accounts)
			require.True(t, ok)
			require.Len(t, sizes, len(test.wantIDs))
			for _, id := range test.wantIDs {
				require.Equal(t, uint64(1<<53+1), sizes[int64(id)])
			}
			require.Equal(t, 1, calls)
		})
	}
	sizes, ok := tryGetSizeFromMTS(context.Background(), nil, [][]int64{{7}})
	require.False(t, ok)
	require.Nil(t, sizes)
}

func TestGetAccountsStorageUsageMTS(t *testing.T) {
	for _, test := range []struct {
		name  string
		sizes map[uint64]uint64
		ok    bool
		err   error
		want  map[int64][]uint64
	}{
		{
			name: "aggregate replaces only size", sizes: map[uint64]uint64{7: 303, 9: 404}, ok: true,
			want: map[int64][]uint64{7: {303, 13}, 9: {404, 14}},
		},
		{
			name: "zero replaces size but absent account retains TN", sizes: map[uint64]uint64{7: 0}, ok: true,
			want: map[int64][]uint64{7: {0, 13}, 9: {202, 14}},
		},
		{
			name: "empty aggregate retains TN", ok: true,
			want: map[int64][]uint64{7: {101, 13}, 9: {202, 14}},
		},
		{
			name: "unhandled retains TN", sizes: map[uint64]uint64{7: 999},
			want: map[int64][]uint64{7: {101, 13}, 9: {202, 14}},
		},
		{
			name: "partial result on error is ignored", sizes: map[uint64]uint64{7: 999}, ok: true,
			err: errors.New("statistics query failed"), want: map[int64][]uint64{7: {101, 13}, 9: {202, 14}},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			previous := cnUsageCache
			cnUsageCache = logtail.NewStorageUsageCache(logtail.WithLazyThreshold(600))
			t.Cleanup(func() { cnUsageCache = previous })
			updateStorageUsageCache(&cmd_util.StorageUsageResp_V3{
				AccIds: []int64{7, 9}, Sizes: []uint64{101, 202}, SnapshotSizes: []uint64{13, 14},
				ObjCnts: []uint64{1, 2}, BlkCnts: []uint64{3, 4}, RowCnts: []uint64{5, 6},
			})
			calls := 0
			eng := accountTableSizeEngine{query: func(_ context.Context, accounts []uint64, force bool) (map[uint64]uint64, bool, error) {
				calls++
				require.Equal(t, []uint64{7, 9}, accounts)
				require.False(t, force)
				return test.sizes, test.ok, test.err
			}}
			usage, err := getAccountsStorageUsage(context.Background(), nil, eng, [][]int64{{7}, {9}})
			require.NoError(t, err)
			require.Equal(t, test.want, usage)
			require.Equal(t, 1, calls, "cache hits must still use MTS without refreshing individual tables")
			cached, ok := checkStorageUsageCache([][]int64{{7, 9}})
			require.True(t, ok)
			require.Equal(t, map[int64][]uint64{7: {101, 13}, 9: {202, 14}}, cached, "MTS must not mutate the TN cache")
		})
	}
}

func Test_updateStorageUsageCache_V2(t *testing.T) {
	rep := cmd_util.StorageUsageResp_V2{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache_V2(&rep)

	usages := cnUsageCache.GatherAllAccSize()
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, rep.Sizes[i], usages[uint64(i)][0])
	}
}

func Test_updateStorageUsageCache(t *testing.T) {
	rep := cmd_util.StorageUsageResp_V3{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.SnapshotSizes = append(rep.SnapshotSizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache(&rep)

	usages := cnUsageCache.GatherAllAccSize()
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, rep.Sizes[i], usages[uint64(i)][0])
		require.Equal(t, rep.SnapshotSizes[i], usages[uint64(i)][1])
	}
}

func Test_checkStorageUsageCache_V2(t *testing.T) {
	synctest.Test(t, testCheckStorageUsageCacheV2)
}

func testCheckStorageUsageCacheV2(t *testing.T) {
	origCache := cnUsageCache
	cnUsageCache = logtail.NewStorageUsageCache(logtail.WithLazyThreshold(1))
	t.Cleanup(func() {
		cnUsageCache = origCache
	})

	rep := cmd_util.StorageUsageResp_V2{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache_V2(&rep)

	usages, ok := checkStorageUsageCache([][]int64{rep.AccIds})
	require.True(t, ok)
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, rep.Sizes[i], usages[int64(i)][0])
	}

	// Advance the bubble's fake clock, not wall time. Synchronous checks
	// cannot leave an Eventually predicate racing the cache cleanup.
	time.Sleep(time.Second - time.Nanosecond)
	_, ok = checkStorageUsageCache([][]int64{rep.AccIds})
	require.True(t, ok, "cache must remain valid before the expiry boundary")
	time.Sleep(time.Nanosecond)
	usages, ok = checkStorageUsageCache([][]int64{rep.AccIds})
	require.False(t, ok, "cache must expire at the lazy threshold")
	require.Nil(t, usages)
}

func Test_checkStorageUsageCache(t *testing.T) {
	synctest.Test(t, testCheckStorageUsageCache)
}

func testCheckStorageUsageCache(t *testing.T) {
	origCache := cnUsageCache
	cnUsageCache = logtail.NewStorageUsageCache(logtail.WithLazyThreshold(1))
	t.Cleanup(func() {
		cnUsageCache = origCache
	})

	rep := cmd_util.StorageUsageResp_V3{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.SnapshotSizes = append(rep.SnapshotSizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache(&rep)

	usages, ok := checkStorageUsageCache([][]int64{rep.AccIds})
	require.True(t, ok)
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, rep.Sizes[i], usages[int64(i)][0])
		require.Equal(t, rep.SnapshotSizes[i], usages[int64(i)][1])
	}

	// The virtual-clock boundary is independent of scheduler delays and
	// has no polling goroutine that can outlive cache restoration.
	time.Sleep(time.Second - time.Nanosecond)
	_, ok = checkStorageUsageCache([][]int64{rep.AccIds})
	require.True(t, ok, "cache must remain valid before the expiry boundary")
	time.Sleep(time.Nanosecond)
	usages, ok = checkStorageUsageCache([][]int64{rep.AccIds})
	require.False(t, ok, "cache must expire at the lazy threshold")
	require.Nil(t, usages)
}

func Test_GetObjectCount_V2(t *testing.T) {
	rep := cmd_util.StorageUsageResp_V2{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache_V2(&rep)

	abstract := cnUsageCache.GatherObjectAbstractForAccounts()
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, int(rep.ObjCnts[i]), abstract[uint64(rep.AccIds[i])].TotalObjCnt)
	}
}

func Test_GetObjectCount(t *testing.T) {
	rep := cmd_util.StorageUsageResp_V3{}

	for i := 0; i < 10; i++ {
		rep.AccIds = append(rep.AccIds, int64(i))
		rep.Sizes = append(rep.Sizes, rand.Uint64())
		rep.SnapshotSizes = append(rep.SnapshotSizes, rand.Uint64())
		rep.ObjCnts = append(rep.ObjCnts, rand.Uint64())
		rep.BlkCnts = append(rep.BlkCnts, rand.Uint64())
		rep.RowCnts = append(rep.RowCnts, rand.Uint64())
	}

	updateStorageUsageCache(&rep)

	abstract := cnUsageCache.GatherObjectAbstractForAccounts()
	for i := 0; i < len(rep.AccIds); i++ {
		require.Equal(t, int(rep.ObjCnts[i]), abstract[uint64(rep.AccIds[i])].TotalObjCnt)
	}
}

type temporaryNameCountExec struct {
	BackgroundExec
	t     *testing.T
	count int64
	sql   string
	mp    *mpool.MPool
	bat   *batch.Batch
}

func (e *temporaryNameCountExec) ClearExecResultBatches() {
	if e.bat != nil {
		e.bat.Clean(e.mp)
		e.bat = nil
	}
}

func (e *temporaryNameCountExec) close() {
	defer mpool.DeleteMPool(e.mp)
	e.ClearExecResultBatches()
	require.Zero(e.t, e.mp.CurrNB())
}

func (e *temporaryNameCountExec) Exec(ctx context.Context, sql string) error {
	require.True(e.t, defines.HasTemporaryTableAccess(ctx))
	e.sql = sql
	return nil
}

func (e *temporaryNameCountExec) GetExecResultBatches() []*batch.Batch {
	e.ClearExecResultBatches()
	e.bat = batch.NewWithSize(1)
	e.bat.Vecs[0] = vector.NewVec(types.T_int64.ToType(), e.mp)
	require.NoError(e.t, vector.AppendFixed(e.bat.Vecs[0], e.count, false, e.mp))
	e.bat.SetRowCount(1)
	return []*batch.Batch{e.bat}
}

// The filter is only left out if no table has a name like a temporary table.
func TestWithoutTemporaryTableFilter(t *testing.T) {
	for _, test := range []struct {
		count      int64
		withFilter bool
	}{{0, false}, {1, true}} {
		func() {
			bh := &temporaryNameCountExec{t: t, count: test.count, mp: mpool.MustNew(t.Name())}
			defer bh.close()
			ctx, err := withoutTemporaryTableFilter(t.Context(), bh)
			require.NoError(t, err)
			require.Equal(t, test.withFilter, !defines.HasTemporaryTableAccess(ctx))
			require.Equal(t, catalog.OldTemporaryNameCountSQL, bh.sql)
		}()
	}
}
