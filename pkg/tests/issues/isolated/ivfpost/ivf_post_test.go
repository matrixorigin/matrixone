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

package ivfpost

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/gpumode"
	"github.com/stretchr/testify/require"
)

func TestIvfPostCutoffsAcrossCNs(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithDataPath(t.TempDir()), embed.WithCNCount(2),
		embed.WithPreStart(func(s embed.ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_CN {
				s.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
					cfg.CN.Frontend.SkipCheckPrivilege = true
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	const schema = "ivf_post_34122"
	var cns [2]embed.ServiceOperator
	var conns [2]*sql.Conn
	for i := range cns {
		cns[i], err = cluster.GetCNService(i)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cns[i].GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		conns[i] = conn
	}
	execIvfSQL(t, ctx, conns[0], "create database "+schema)
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		execIvfSQL(t, cleanup, conns[0], "drop database "+schema)
	})
	fence := func(t *testing.T) {
		t.Helper()
		frontier, _ := cns[0].RawService().(cnservice.Service).GetClock().Now()
		for _, cn := range cns {
			testutils.WaitLogtailApplied(t, frontier, cn)
		}
	}
	fence(t)
	for i, conn := range conns {
		for _, stmt := range []string{"use " + schema, "set session probe_limit=1",
			"set session query_max_workers=2", "set session ivf_preload_entries=0", "set session enable_explain_scheduling=1"} {
			execIvfSQL(t, ctx, conn, stmt)
		}
		inventory := clusterservice.GetMOCluster(cns[i].ServiceID())
		refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			working := make(map[string]bool)
			inventory.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(s metadata.CNService) bool {
				working[s.ServiceID] = s.WorkState == metadata.WorkState_Working
				return true
			})
			return len(working) == 2 && working[cns[0].ServiceID()] && working[cns[1].ServiceID()]
		}, 20*time.Second, 100*time.Millisecond)
	}

	for _, tc := range []struct {
		table   string
		better  int
		dropped int
	}{
		{table: "candidate_cutoff", better: 259, dropped: 60},
		{table: "result_cutoff", better: 239, dropped: 40},
	} {
		t.Run(tc.table, func(t *testing.T) {
			writer := conns[0]
			execIvfSQL(t, ctx, writer, "create table "+tc.table+" (id int primary key, v vecf32(2) not null, keep int not null, payload varchar(16))")
			insert := "insert into " + tc.table
			execIvfSQL(t, ctx, writer, fmt.Sprintf("%s select result, '[1,0]', result>%d, concat('row-',result) from generate_series(1,%d) g", insert, tc.dropped, tc.better))
			execIvfSQL(t, ctx, writer, insert+" values(2000,'[2,0]',1,'later-key')")
			execIvfSQL(t, ctx, writer, "create index vi using ivfflat on "+tc.table+"(v) lists=1 op_type 'vector_l2_ops'")
			var entries string
			require.NoError(t, writer.QueryRowContext(ctx, "select index_table_name from mo_catalog.mo_indexes where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname=?) and name='vi' and algo_table_type='entries'", schema, tc.table).Scan(&entries))
			require.Regexp(t, regexp.MustCompile(`^__mo_index_secondary_[a-f0-9-]+$`), entries)
			var status string
			require.NoError(t, writer.QueryRowContext(ctx, "select mo_ctl('dn','inspect',?)", "merge switch off -t "+schema+"."+entries).Scan(&status))
			require.Contains(t, status, "merge disabled for table")
			flush := func() {
				execIvfSQL(t, ctx, writer, "select mo_ctl('dn','flush',?)", schema+"."+entries)
				fence(t)
			}
			flush()
			execIvfSQL(t, ctx, writer, insert+" values(1000,'[2,0]',1,'earlier-key')")
			execIvfSQL(t, ctx, writer, fmt.Sprintf("%s select result,'[3,0]',1,NULL from generate_series(3000,3023) g", insert))
			flush()
			// Appending a strictly worse group cannot change the oracle. Admit
			// the fixture only after inspecting immutable rows in both buckets.
			for i := 0; ; i++ {
				if ivfPostHasBothBuckets(t, ctx, writer, schema+"."+entries) {
					break
				}
				require.Less(t, i, 16, "fixture must populate both immutable object buckets")
				execIvfSQL(t, ctx, writer, fmt.Sprintf("%s values(%d,'[4,0]',1,NULL)", insert, 4000+i))
				flush()
			}
			execIvfSQL(t, ctx, writer, "select mo_ctl('dn','flush',?)", schema+"."+tc.table)
			fence(t)

			want := make([]ivfPostRow, 0, 200)
			for id := tc.dropped + 1; id <= tc.better; id++ {
				want = append(want, ivfPostRow{id, 1, fmt.Sprintf("row-%d", id)})
			}
			want = append(want, ivfPostRow{1000, 2, "earlier-key"})
			require.Len(t, want, 200)
			branch := "select id, l2_distance(v,'[0,0]') d,payload from " + tc.table +
				" where keep=1 order by d limit 200 by rank with option 'mode=post'"
			union := "select 1 as branch,id,d,payload from (" + branch + ") a union all " +
				"select 2 as branch,id,d,payload from (" + branch + ") b"

			oldForce := plan.GetForceScanOnMultiCN()
			plan.SetForceScanOnMultiCN(true)
			defer plan.SetForceScanOnMultiCN(oldForce)
			for i, conn := range conns {
				explain := ivfPostExplain(t, ctx, conn, "explain analyze "+branch)
				require.Contains(t, explain, "ivf_search")
				require.Contains(t, explain, "Table Scan on "+schema+"."+entries)
				require.Regexp(t, `(?m)^ +Index Reader Param:  Sort Key: l2_distance_sq\([^\n]*__mo_index_pri_col[^\n]*  Limit: 260$`, explain)
				require.Contains(t, explain, "Sort Key: __dist_func__")
				physical := ivfPostExplain(t, ctx, conn, "explain phyplan analyze "+branch)
				require.Contains(t, physical, cns[1-i].ServiceID(), "the query must actually run on the peer")
				require.Regexp(t, `merge top callnum:[1-9][0-9]*[^
]*outrows:260 `, strings.ToLower(physical))
				if tc.table == "result_cutoff" {
					checkIvfPostOrder(t, ctx, conn, branch, want)
				}
				checkIvfPostUnion(t, ctx, conn, union, want)
			}
			execIvfSQL(t, ctx, conns[0], "set session query_max_workers=1")
			defer execIvfSQL(t, ctx, conns[0], "set session query_max_workers=2")
			if tc.table == "result_cutoff" {
				checkIvfPostOrder(t, ctx, conns[0], branch, want)
			}
			checkIvfPostUnion(t, ctx, conns[0], union, want)
		})
	}
	t.Run("f64_raw_score", func(t *testing.T) {
		conn := conns[0]
		execIvfSQL(t, ctx, conn, "create table raw_score (id int primary key, v vecf64(2), payload varchar(16))")
		// 1 and 1+2^-52 have the same F64 square root. The raw
		// squared distance must win before considering source PK.
		execIvfSQL(t, ctx, conn, "insert into raw_score values(10,'[1,0]','raw-first'),(2,'[1,1.4901161193847656e-8]','pk-first'),(99,'[2,0]','other')")
		execIvfSQL(t, ctx, conn, "create index vi using ivfflat on raw_score(v) lists=1 op_type 'vector_l2_ops'")
		const query = "select payload,l2_distance(v,'[0,0]') d from raw_score order by d limit 1"
		for offset, expected := range []string{"raw-first", "pk-first"} {
			stmt := fmt.Sprintf("%s offset %d by rank with option 'mode=post'", query, offset)
			require.Contains(t, ivfPostExplain(t, ctx, conn, "explain "+stmt), "ivf_search")
			var payload string
			var score float64
			require.NoError(t, conn.QueryRowContext(ctx, stmt).Scan(&payload, &score))
			require.Equal(t, expected, payload)
			require.EqualValues(t, 1, score)
		}
	})
	t.Run("bounded_f32_post", func(t *testing.T) {
		conn := conns[0]
		execIvfSQL(t, ctx, conn, "create table bounded_l2 (id int primary key, shop_id int, v vecf32(2), key by_shop(shop_id))")
		execIvfSQL(t, ctx, conn, "insert into bounded_l2 values (1,1,'[1,0]'),(2,1,'[1,1]'),(3,1,'[1,2]'),(4,2,'[0,0]')")
		execIvfSQL(t, ctx, conn, "select mo_ctl('dn','flush',?)", schema+".bounded_l2")
		fence(t)

		wantSqrt2 := float64(float32(math.Sqrt(2)))
		queryIDDist := func(q string) []struct {
			id int
			d  float64
		} {
			rows, err := conn.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rows.Close()
			var out []struct {
				id int
				d  float64
			}
			for rows.Next() {
				var item struct {
					id int
					d  float64
				}
				require.NoError(t, rows.Scan(&item.id, &item.d))
				out = append(out, item)
			}
			require.NoError(t, rows.Err())
			return out
		}
		queryIDs := func(q string) []int {
			rows, err := conn.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rows.Close()
			var out []int
			for rows.Next() {
				var id int
				require.NoError(t, rows.Scan(&id))
				out = append(out, id)
			}
			require.NoError(t, rows.Err())
			return out
		}

		for _, idx := range []struct {
			name        string
			ddl         string
			checkNprobe bool
		}{
			{
				name:        "plain_implicit_f32",
				ddl:         "create index vi using ivfflat on bounded_l2(v) lists=1 op_type 'vector_l2_ops'",
				checkNprobe: true,
			},
			{
				name: "include_implicit_f32",
				ddl:  "create index vi using ivfflat on bounded_l2(v) lists=1 op_type 'vector_l2_ops' include(shop_id)",
			},
		} {
			t.Run(idx.name, func(t *testing.T) {
				execIvfSQL(t, ctx, conn, "drop index if exists vi on bounded_l2")
				execIvfSQL(t, ctx, conn, idx.ddl)
				var entries string
				require.NoError(t, conn.QueryRowContext(ctx,
					"select index_table_name from mo_catalog.mo_indexes where table_id=(select rel_id from mo_catalog.mo_tables where reldatabase=? and relname='bounded_l2') and name='vi' and algo_table_type='entries'",
					schema).Scan(&entries))
				execIvfSQL(t, ctx, conn, "select mo_ctl('dn','flush',?)", schema+"."+entries)
				fence(t)

				postQuery := "select id, l2_distance(v,'[0,0]') as d from bounded_l2 where shop_id=1 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'mode=post'"
				nprobeQuery := "select id, l2_distance(v,'[0,0]') as d from bounded_l2 where shop_id=1 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 4 by rank with option 'nprobe=1'"
				strictPost := "select id from bounded_l2 where shop_id=1 and l2_distance(v,'[0,0]')<cast('1.41421353816986083984375' as double) order by l2_distance(v,'[0,0]') limit 4 by rank with option 'mode=post'"
				require.Equal(t, []int{1}, queryIDs(strictPost))

				// Only CPU builds lift the bound and round projected F32 scores.
				if gpumode.GpuMode {
					checkReaderBound := func(query string) {
						t.Helper()
						explain := ivfPostExplain(t, ctx, conn, "explain "+query)
						require.Contains(t, explain, "ivf_search")
						require.Contains(t, explain, "DistRange:")
						require.NotContains(t, explain, "_ivf_f32_l2_score")
					}
					checkReaderBound(postQuery)
					if idx.checkNprobe {
						checkReaderBound(nprobeQuery)
					}
					return
				}

				explain := ivfPostExplain(t, ctx, conn, "explain analyze "+postQuery)
				require.Contains(t, explain, "ivf_search")
				require.NotContains(t, explain, "DistRange")
				require.Contains(t, explain, "_ivf_f32_l2_score")
				require.Regexp(t, `(?m)^ +Index Reader Param:  Sort Key: l2_distance_sq\([^\n]*__mo_index_pri_col[^\n]*  Limit: 20$`, explain)
				require.Contains(t, explain, "Sort Key: __dist_func__")

				got := queryIDDist(postQuery)
				require.Len(t, got, 2)
				require.Equal(t, 1, got[0].id)
				require.EqualValues(t, 1, got[0].d)
				require.Equal(t, 2, got[1].id)
				require.Equal(t, wantSqrt2, got[1].d)
				require.LessOrEqual(t, got[1].d, 1.41421355)

				// Bug 1D: non-lifted bounded mode=post (large budget) must still project SQL F32-rounded distance.
				deepPost := "select id, l2_distance(v,'[0,0]') as d from bounded_l2 where shop_id=1 and l2_distance(v,'[0,0]')<=cast('1.41421355' as double) order by d limit 151 by rank with option 'mode=post'"
				deepGot := queryIDDist(deepPost)
				require.Len(t, deepGot, 2)
				require.Equal(t, 2, deepGot[1].id)
				require.Equal(t, wantSqrt2, deepGot[1].d)
				require.LessOrEqual(t, deepGot[1].d, 1.41421355)

				if idx.checkNprobe {
					nprobeExplain := ivfPostExplain(t, ctx, conn, "explain analyze "+nprobeQuery)
					require.Contains(t, nprobeExplain, "ivf_search")
					require.NotContains(t, nprobeExplain, "DistRange")
					require.Regexp(t, `(?m)^ +Index Reader Param:  Sort Key: l2_distance_sq\([^\n]*__mo_index_pri_col[^\n]*  Limit: 20$`, nprobeExplain)
					require.Equal(t, got, queryIDDist(nprobeQuery))
				}
			})
		}
	})
}

func execIvfSQL(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string, args ...any) {
	t.Helper()
	_, err := conn.ExecContext(ctx, stmt, args...)
	require.NoError(t, err, stmt)
}

func ivfPostHasBothBuckets(t *testing.T, ctx context.Context, conn *sql.Conn, entries string) bool {
	t.Helper()
	rows, err := conn.QueryContext(ctx, "select object_name,rows_cnt from metadata_scan(?, '__mo_index_pri_col') g", entries)
	require.NoError(t, err)
	defer rows.Close()
	var buckets [2]int
	for rows.Next() {
		var name string
		var count int
		require.NoError(t, rows.Scan(&name, &count))
		segment, number, ok := strings.Cut(name, "_")
		require.True(t, ok, name)
		id, err := types.ParseUuid(segment)
		require.NoError(t, err, name)
		n, err := strconv.ParseUint(number, 10, 16)
		require.NoError(t, err, name)
		obj := objectio.BuildObjectName(&id, uint16(n))
		buckets[plan.IVFObjectIDHashToRange(*obj.ObjectId(), 2)] += count
	}
	require.NoError(t, rows.Err())
	return buckets[0] > 0 && buckets[1] > 0
}

func ivfPostExplain(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string) string {
	t.Helper()
	rows, err := conn.QueryContext(ctx, stmt)
	require.NoError(t, err, stmt)
	defer rows.Close()
	var result strings.Builder
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		result.WriteString(line)
		result.WriteByte('\n')
	}
	require.NoError(t, rows.Err())
	return result.String()
}

type ivfPostRow struct {
	id      int
	score   float64
	payload string
}

func checkIvfPostOrder(t *testing.T, ctx context.Context, conn *sql.Conn, query string, want []ivfPostRow) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err)
	defer rows.Close()
	i := 0
	for rows.Next() {
		var row ivfPostRow
		require.NoError(t, rows.Scan(&row.id, &row.score, &row.payload))
		require.Less(t, i, len(want), "unexpected row %d", i)
		require.Equal(t, want[i], row, "result row %d", i)
		i++
	}
	require.NoError(t, rows.Err())
	require.Len(t, want, i)
}

func checkIvfPostUnion(t *testing.T, ctx context.Context, conn *sql.Conn, query string, want []ivfPostRow) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err)
	defer rows.Close()
	var branches [2][]ivfPostRow
	for rows.Next() {
		var branch int
		var row ivfPostRow
		require.NoError(t, rows.Scan(&branch, &row.id, &row.score, &row.payload))
		require.Contains(t, []int{1, 2}, branch)
		branches[branch-1] = append(branches[branch-1], row)
	}
	require.NoError(t, rows.Err())
	for i, got := range branches {
		slices.SortFunc(got, func(a, b ivfPostRow) int { return a.id - b.id })
		require.Equal(t, want, got, "branch %d", i+1)
	}
}
