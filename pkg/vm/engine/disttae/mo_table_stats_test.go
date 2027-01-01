// Copyright 2024 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestGetChangedTableListWithNoTN(t *testing.T) {
	ctx := context.Background()

	client.RunTxnTests(func(cli client.TxnClient, _ rpc.TxnSender) {
		rt := runtime.ServiceRuntime("")
		oldCluster, hadOldCluster := rt.GetGlobalVariables(runtime.ClusterService)
		emptyCluster := mockCluster{}
		rt.SetGlobalVariables(runtime.ClusterService, emptyCluster)
		t.Cleanup(func() {
			if hadOldCluster {
				rt.SetGlobalVariables(runtime.ClusterService, oldCluster)
			} else {
				rt.CompareAndDeleteGlobalVariables(runtime.ClusterService, emptyCluster)
			}
		})

		eng := &Engine{cli: cli}
		var (
			pairs        []tablePair
			to, oldest   types.TS
			from, latest timestamp.Timestamp
		)

		err := getChangedTableList(
			ctx,
			"",
			eng,
			nil,
			nil,
			nil,
			[]timestamp.Timestamp{from, latest},
			&pairs,
			&to,
			&oldest,
			cmd_util.CollectChanged,
			nil,
		)

		require.Error(t, err)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrNoAvailableBackend), err)
	})
}

func TestStatsRefreshTargets(t *testing.T) {
	// Repeated IDs in another database or account must not share an update time.
	accounts := []uint64{1, 1, 1, 2, 1}
	databases := []uint64{10, 10, 20, 10, 10}
	tables := []uint64{101, 101, 101, 101, 202}
	ids, positions := statsRefreshTargets(accounts, databases, tables)
	require.Equal(t, []uint64{1, 1, 2, 1}, ids.accounts)
	require.Equal(t, []uint64{10, 20, 10, 10}, ids.databases)
	require.Equal(t, []uint64{101, 101, 101, 202}, ids.tables)
	expanded := make([]int, len(tables))
	for i, id := range tables {
		pos, ok := positions[statsTableKey{accounts[i], databases[i], id}]
		require.True(t, ok)
		expanded[i] = pos
	}
	require.Equal(t, []int{0, 0, 1, 2, 3}, expanded)
}

func TestGetChangedTableListHandlerError(t *testing.T) {
	client.RunTxnTests(func(cli client.TxnClient, _ rpc.TxnSender) {
		eng := &Engine{cli: cli}
		want := errors.New("failed to read checkpoint")
		to, oldest := types.MaxTs(), types.MaxTs()
		var pairs []tablePair
		releases := 0
		err := getChangedTableList(t.Context(), "", eng, nil, nil, nil,
			[]timestamp.Timestamp{{PhysicalTime: 1}, {PhysicalTime: 2}},
			&pairs, &to, &oldest, cmd_util.CollectChanged,
			func(_ context.Context, _ txn.TxnMeta, _ *cmd_util.GetChangedTableListReq, resp *cmd_util.GetChangedTableListResp) (func(), error) {
				resp.Oldest = &timestamp.Timestamp{PhysicalTime: 1}
				return func() { releases++ }, want
			})
		require.ErrorIs(t, err, want)
		require.Equal(t, 1, releases)
		require.Equal(t, types.MaxTs(), to)
		require.Equal(t, types.MaxTs(), oldest)
	})
}

func TestGetChangedTableListMixedTimestamps(t *testing.T) {
	mp := mpool.MustNewZero()
	defer mpool.DeleteMPool(mp)
	eng := &Engine{mp: mp}
	eng.catalog.Store(cache.NewCatalog())
	packer := types.NewPacker()
	defer packer.Close()
	for _, tbl := range []catalog.Table{
		{AccountId: 1, DatabaseId: 10, TableId: 101, TableName: "a"},
		{AccountId: 2, DatabaseId: 20, TableId: 202, TableName: "b"},
	} {
		bat, err := catalog.GenCreateTableTuple(tbl, mp, packer)
		require.NoError(t, err)
		defer bat.Clean(mp)
		_, err = fillRandomRowidAndZeroTs(bat, mp)
		require.NoError(t, err)
		eng.GetLatestCatalogCache().InsertTable(bat)
	}

	client.RunTxnTests(func(cli client.TxnClient, _ rpc.TxnSender) {
		eng.cli = cli
		var to, oldest types.TS
		var got []int64
		releases := 0
		err := GetChangedTableList(t.Context(), "", eng,
			[]uint64{1, 2, 1, 1, 2, 2}, []uint64{10, 20, 10, 10, 20, 20}, []uint64{101, 202, 999, 101, 202, 202},
			[]timestamp.Timestamp{{PhysicalTime: 1}, {}, {}, {}, {}, {PhysicalTime: 3}}, &to, &oldest, cmd_util.CheckChanged,
			func(_, _, id int64, _, _, _ string, _ int, snapshot types.TS) {
				require.Equal(t, to, snapshot)
				got = append(got, id)
			},
			func(_ context.Context, _ txn.TxnMeta, req *cmd_util.GetChangedTableListReq, resp *cmd_util.GetChangedTableListResp) (func(), error) {
				require.Equal(t, []uint64{101, 202}, req.TableIds)
				require.Equal(t, []uint64{1, 2}, req.AccIds)
				require.Equal(t, []uint64{10, 20}, req.DatabaseIds)
				require.Equal(t, []*timestamp.Timestamp{{PhysicalTime: 1}, {PhysicalTime: 3}}, req.TS)
				resp.AccIds, resp.DatabaseIds, resp.TableIds = req.AccIds, req.DatabaseIds, req.TableIds
				return func() {
					releases++
					resp.Reset()
				}, nil
			})
		require.NoError(t, err)
		require.Equal(t, 1, releases)
		require.Equal(t, []int64{202, 101, 202, 101, 202}, got)
	})
}

func Test_intsJoin(t *testing.T) {
	wg := sync.WaitGroup{}

	for range 100 {
		wg.Add(1)
		go func() {
			defer func() {
				wg.Done()
			}()

			item := make([]uint64, max(rand.Int()%5, 1))
			for i := range item {
				item[i] = rand.Uint64() % 10
			}

			ret, release := intsJoin(item, ",")
			defer func() {
				release()
			}()

			split := strings.Split(ret, ",")

			//fmt.Println(item, ret)
			for j, s := range split {
				require.Equal(t, strconv.FormatUint(item[j], 10), s, fmt.Sprintf("%v(%d) %v", item, j, ret))
			}
		}()
	}

	wg.Wait()
}

func Test_joinAccountDatabase(t *testing.T) {
	wg := sync.WaitGroup{}
	for range 100 {
		wg.Add(1)

		go func() {
			defer func() {
				wg.Done()
			}()

			cnt := int(max(rand.Uint64()%10, uint64(1)))
			acc := make([]uint64, cnt)
			db := make([]uint64, cnt)

			for i := range acc {
				acc[i] = rand.Uint64() % uint64(cnt*2)
				db[i] = rand.Uint64() % uint64(cnt*2)
			}

			ret, release := joinAccountDatabase(acc, db)

			andStrs := strings.Split(ret, " OR ")
			require.Equal(t, int(cnt), len(andStrs), fmt.Sprintf("cnt = %d, andStrs=%s", cnt, andStrs))

			for i, str := range andStrs {
				str = str[1:]
				str = str[:len(str)-1]

				equalStr := strings.Split(str, " AND ")
				ll := fmt.Sprintf("account_id = %d", acc[i])
				rr := fmt.Sprintf("database_id = %d", db[i])

				require.Equal(t, ll, equalStr[0], fmt.Sprintf("acc: %v, db: %v, ret: %v", acc, db, ret))
				require.Equal(t, rr, equalStr[1], fmt.Sprintf("acc: %v, db: %v, ret: %v", acc, db, ret))
			}

			release()
		}()
	}

	wg.Wait()
}

func Test_constructInStmtByTableId(t *testing.T) {

	t.Run("A", func(t *testing.T) {
		var tblId []uint64
		tblId = append(tblId, 3)
		tblId = append(tblId, 5)
		tblId = append(tblId, 7)
		tblId = append(tblId, 9)

		str, release := constructInStmt(tblId, "table_id")
		defer release()

		require.Equal(t,
			"table_id in (3,5,7,9)",
			str)
	})

	t.Run("B", func(t *testing.T) {
		var tblId []uint64
		tblId = append(tblId, 3)

		str, release := constructInStmt(tblId, "table_id")
		defer release()

		require.Equal(t,
			"table_id in (3)",
			str)
	})
}

func Test_joinAccountDatabaseTable(t *testing.T) {
	wg := sync.WaitGroup{}
	for range 100 {
		wg.Add(1)
		go func() {

			defer func() {
				wg.Done()
			}()

			cnt := int(max(rand.Uint64()%10, uint64(1)))
			acc := make([]uint64, cnt)
			db := make([]uint64, cnt)
			tbl := make([]uint64, cnt)

			for i := range acc {
				acc[i] = rand.Uint64() % uint64(cnt*2)
				db[i] = rand.Uint64() % uint64(cnt*2)
				tbl[i] = rand.Uint64() % uint64(cnt*2)
			}

			ret, release := joinAccountDatabaseTable(acc, db, tbl)

			andStrs := strings.Split(ret, " OR ")
			require.Equal(t, int(cnt), len(andStrs), fmt.Sprintf("cnt = %d, andStrs=%s", cnt, andStrs))

			for i, str := range andStrs {
				str = str[1:]
				str = str[:len(str)-1]

				equalStr := strings.Split(str, " AND ")
				ll := fmt.Sprintf("account_id = %d", acc[i])
				mm := fmt.Sprintf("database_id = %d", db[i])
				rr := fmt.Sprintf("table_id = %d", tbl[i])

				require.Equal(t, ll, equalStr[0], fmt.Sprintf("acc: %v, db: %v, tbl: %v, ret: %v", acc, db, tbl, ret))
				require.Equal(t, mm, equalStr[1], fmt.Sprintf("acc: %v, db: %v, tbl: %v, ret: %v", acc, db, tbl, ret))
				require.Equal(t, rr, equalStr[2], fmt.Sprintf("acc: %v, db: %v, tbl: %v, ret: %v", acc, db, tbl, ret))
			}

			release()
		}()
	}

	wg.Wait()
}

func Benchmark_intsJoin(b *testing.B) {
	item := make([]uint64, 100)
	for i := range item {
		item[i] = rand.Uint64()
	}

	for range b.N {
		_, f := intsJoin(item, ",")
		f()
	}
}

func Benchmark_joinAccountDatabase(b *testing.B) {
	acc := make([]uint64, 100*100)
	db := make([]uint64, 100*100)

	for i := range acc {
		acc[i] = rand.Uint64()
		db[i] = rand.Uint64()
	}

	for range b.N {
		_, f := joinAccountDatabase(acc, db)
		f()
	}
}

func Benchmark_joinAccountDatabaseTable(b *testing.B) {
	acc := make([]uint64, 100*100)
	db := make([]uint64, 100*100)
	tbl := make([]uint64, 100*100)

	for i := range acc {
		acc[i] = rand.Uint64()
		db[i] = rand.Uint64()
		tbl[i] = rand.Uint64()
	}

	for range b.N {
		_, f := joinAccountDatabaseTable(acc, db, tbl)
		f()
	}
}

func TestAlphaTask(t *testing.T) {
	ctx := context.Background()

	t.Run("forbidden beta", func(t *testing.T) {
		eng := &Engine{}

		require.NoError(t, initMoTableStatsConfig(ctx, eng))
		t.Cleanup(func() { require.NoError(t, eng.Close()) })

		tps := []tablePair{
			{
				onlyUpdateTS: true,
				valid:        false,
			},
			{
				onlyUpdateTS: true,
				valid:        true,
			},
		}

		eng.dynamicCtx.beta.forbidden = true

		for _, tp := range tps {
			fmt.Println(tp.String())
		}

		fmt.Println(eng.dynamicCtx.beta.String())

		timedOut, err := eng.dynamicCtx.alphaTask(ctx, "", tps, t.Name())
		require.NoError(t, err)
		require.True(t, timedOut)
	})

	t.Run("normal", func(t *testing.T) {
		eng := &Engine{}

		require.NoError(t, initMoTableStatsConfig(ctx, eng))
		t.Cleanup(func() { require.NoError(t, eng.Close()) })

		tps := []tablePair{
			{
				onlyUpdateTS: true,
				valid:        false,
			},
			{
				onlyUpdateTS: true,
				valid:        true,
			},
		}

		for _, tp := range tps {
			fmt.Println(tp.String())
		}

		fmt.Println(eng.dynamicCtx.beta.String())

		timedOut, err := eng.dynamicCtx.alphaTask(ctx, "", tps, t.Name())
		require.NoError(t, err)
		require.False(t, timedOut)
		require.False(t, tps[1].valid)
	})

}

func TestNewTableStatsLogging(t *testing.T) {
	core, logs := observer.New(zap.DebugLevel)
	logger := zap.New(core)
	logNewTableStats(logger, 0, nil)
	require.Zero(t, logs.Len())

	logNewTableStats(logger, 3, nil)
	entries := logs.TakeAll()
	require.Len(t, entries, 1)
	require.Equal(t, zap.DebugLevel, entries[0].Level)
	require.EqualValues(t, 3, entries[0].ContextMap()["cnt"])

	for _, count := range []int{0, 2} {
		logNewTableStats(logger, count, context.Canceled)
		entries = logs.TakeAll()
		require.Len(t, entries, 1)
		require.Equal(t, zap.ErrorLevel, entries[0].Level)
		fields := entries[0].ContextMap()
		require.EqualValues(t, count, fields["cnt"])
		require.Equal(t, context.Canceled.Error(), fields["error"])
	}
}

func TestResolveStatsTablesByChunk(t *testing.T) {
	const count = 2*statsTablesPerRead + 3
	// Tables 0 to 9 are missing, and the last index repeats an earlier table.
	id := func(i int) statsTableID {
		if i == count-1 {
			i = 20
		}
		return statsTableID{uint64(1 + i%3), uint64(i)}
	}
	indexes := make([]int, count)
	for i := range indexes {
		indexes[i] = i
	}
	var chunks []int
	var resolved []int
	read := func(accounts, tables []uint64) (map[statsTableID]*cache.TableItem, error) {
		want := []uint64{1, 2, 3}
		if len(tables) == 3 { // the tables 2048, 2049 and 20
			want = []uint64{1, 3}
		}
		require.Equal(t, want, accounts, "each account once")
		require.Len(t, resolved, statsTablesPerRead*len(chunks), "the last chunk is resolved before the next one is read")
		chunks = append(chunks, len(tables))
		found := make(map[statsTableID]*cache.TableItem)
		for _, table := range tables {
			if table >= 10 {
				found[statsTableID{1 + table%3, table}] = &cache.TableItem{Id: table}
			}
		}
		return found, nil
	}
	resolve := func(i int, item *cache.TableItem) {
		resolved = append(resolved, i)
		if i < 10 {
			require.Nil(t, item)
		} else {
			require.Equal(t, id(i).table, item.Id)
		}
	}
	require.NoError(t, resolveStatsTables(indexes, id, read, resolve))
	require.Equal(t, []int{statsTablesPerRead, statsTablesPerRead, 3}, chunks)
	require.Equal(t, indexes, resolved)

	broken := errors.New("broken")
	reads := 0
	require.ErrorIs(t, resolveStatsTables(indexes, id, func([]uint64, []uint64) (map[statsTableID]*cache.TableItem, error) {
		reads++
		return nil, broken
	}, func(int, *cache.TableItem) { t.Fatal("resolved a failed chunk") }), broken)
	require.Equal(t, 1, reads)
}
