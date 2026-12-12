// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package multicn

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/vm/engine/shuffle"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIvfflatPreSingleRoundAcrossCNs(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		testIvfflatPreSingleRoundAcrossCNs(t, cluster)
	})
}

func TestIvfflatDefaultAutoPostFirst(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		read := func(statement string, columns int) [][]string {
			t.Helper()
			rows, err := conn.QueryContext(ctx, statement)
			require.NoError(t, err, statement)
			defer rows.Close()
			var result [][]string
			for rows.Next() {
				row := make([]string, columns)
				values := make([]any, columns)
				for i := range row {
					values[i] = &row[i]
				}
				require.NoError(t, rows.Scan(values...))
				result = append(result, row)
			}
			require.NoError(t, rows.Err())
			return result
		}

		exec("create database ivf_default_auto")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			_, err := conn.ExecContext(cleanup, "drop database ivf_default_auto")
			assert.NoError(t, err)
		}()
		exec("use ivf_default_auto")
		exec("set experimental_ivf_index=1")
		exec("set probe_limit=1")
		exec("set enable_vector_auto_mode_by_default=1")
		exec("create table docs(id varchar(16) primary key, label varchar(16), v vecf32(2), key idx_label(label))")
		exec(`insert into docs
			select cast(result as varchar(16)), if(result<=4096,'near','far'),
			       cast(concat('[', if(result<=4096,0,10)+result/10000,',0]') as vecf32(2))
			from generate_series(1,8192,1) g`)
		exec("create index idx using ivfflat on docs(v) lists=2 op_type 'vector_l2_ops'")
		exec("insert into docs values ('null-vector','near',null)")

		previous := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(previous)

		const query = `with ranked as (
			select id, label, l2_distance(v, '[0,0]') as distance from docs where v is not null
		)
		select id, label, distance from ranked
		where (%s) and distance<20
		order by distance limit 4`
		near := fmt.Sprintf(query, "locate('near',label)>0")
		far := fmt.Sprintf(query, "locate('far',label)>0")
		partial := fmt.Sprintf(query, "locate('far',label)>0 or id='1'")
		for _, tc := range []struct {
			sql string
			ids []string
		}{
			{near, []string{"1", "2", "3", "4"}},
			{far, []string{"4097", "4098", "4099", "4100"}},
			{partial, []string{"1", "4097", "4098", "4099"}},
		} {
			require.Contains(t, fmt.Sprint(read("explain analyze "+tc.sql, 1)), "Adaptive Top")
			rows := read(tc.sql, 3)
			require.Len(t, rows, len(tc.ids))
			for i, row := range rows {
				require.Equal(t, tc.ids[i], row[0])
				id, err := strconv.Atoi(row[0])
				require.NoError(t, err)
				label, distance := "near", float64(id)/10000
				if id > 4096 {
					label, distance = "far", distance+10
				}
				require.Equal(t, label, row[1])
				gotDistance, err := strconv.ParseFloat(row[2], 64)
				require.NoError(t, err)
				require.InDelta(t, distance, gotDistance, 0.00001)
			}
		}
		page := read(far+" offset 1", 3)
		require.Len(t, page, 4)
		require.Equal(t, "4098", page[0][0])
		require.Equal(t, "4101", page[3][0])
		require.Empty(t, read(fmt.Sprintf(query, "locate('missing',label)>0"), 3))
		require.Empty(t, read(strings.Replace(far, "distance<20", "distance<1", 1), 3))
		exec("prepare lookup from \"select id, label from docs where locate(?, label)>0 order by l2_distance(v,'[0,0]') limit 4\"")
		defer exec("deallocate prepare lookup")
		for _, label := range []string{"far", "near", "far"} {
			exec("set @label = '" + label + "'")
			rows := read("execute lookup using @label", 2)
			require.Len(t, rows, 4)
			for _, row := range rows {
				require.Equal(t, label, row[1])
				require.NotEqual(t, "null-vector", row[0])
			}
		}

		// The first probe has too few qualifying rows for either page.
		exec("set enable_vector_auto_mode_by_default=0")
		require.Empty(t, read(far, 3))
		require.Len(t, read(partial, 3), 1)
	})
}

func testIvfflatPreSingleRoundAcrossCNs(t *testing.T, cluster embed.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)

	inventory := clusterservice.GetMOCluster(cn.ServiceID())
	refresher := inventory.(clusterservice.AuthoritativeRefresher)
	updater := inventory.(clusterservice.CNWorkStateUpdaterWithContext)
	var peerAddress string
	waitWorkers := func(t *testing.T, want int) {
		t.Helper()
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			count := 0
			inventory.GetCNService(clusterservice.NewSelector(), func(service metadata.CNService) bool {
				if service.PipelineServiceAddress != "" && service.QueryAddress != "" {
					count++
					if service.ServiceID == peer.ServiceID() {
						peerAddress = service.PipelineServiceAddress
					}
				}
				return true
			})
			return count == want
		}, 30*time.Second, 100*time.Millisecond)
	}
	waitWorkers(t, 2)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer func() { assert.NoError(t, db.Close()) }()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { assert.NoError(t, conn.Close()) }()

	exec := func(statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	scalar := func(statement string, args ...any) string {
		t.Helper()
		var value string
		require.NoError(t, conn.QueryRowContext(ctx, statement, args...).Scan(&value), statement)
		return value
	}
	query := func(t *testing.T, statement string) []string {
		t.Helper()
		rows, err := conn.QueryContext(ctx, statement)
		require.NoError(t, err, statement)
		defer rows.Close()
		var values []string
		for rows.Next() {
			var value string
			require.NoError(t, rows.Scan(&value))
			values = append(values, value)
		}
		require.NoError(t, rows.Err())
		return values
	}

	const schema = "ivf_pre_single_round"
	exec("create database " + schema)
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_, err := conn.ExecContext(cleanup, "drop database "+schema)
		assert.NoError(t, err)
	}()
	exec("use " + schema)
	exec("set experimental_ivf_index=1")
	exec("create table docs(id bigint primary key, category int not null, eligible int not null, v vecf32(2))")
	// Train two well-separated centroids without any matching rows.
	exec("insert into docs select result+100,0,0,if(result<=128,'[0,0]','[100,0]') from generate_series(1,256,1) g")
	exec("create index idx using ivfflat on docs(v) lists=2 op_type 'vector_l2_ops' include(category)")
	entries := scalar("select distinct i.index_table_name from mo_catalog.mo_indexes i join mo_catalog.mo_tables t on i.table_id=t.rel_id where t.reldatabase=database() and t.relname='docs' and i.name='idx' and i.algo_table_type='entries'")
	target := schema + "." + entries
	require.Contains(t, scalar("select mo_ctl('dn','inspect',?)", "merge switch off -t "+target), "merge disabled for table")
	flush := func() {
		t.Helper()
		scalar("select mo_ctl('dn','flush',?)", target)
	}
	flush()
	seen := make(map[string]bool)
	flushOwner := func(wantRows int) uint64 {
		t.Helper()
		flush()
		var manifest struct {
			Objects []struct {
				Path string
				Rows int
			}
		}
		require.NoError(t, json.Unmarshal([]byte(scalar("select mo_ctl('dn','inspect',?)", "manifest -t "+target)), &manifest))
		var objects []string
		for _, obj := range manifest.Objects {
			if !seen[obj.Path] {
				seen[obj.Path] = true
				objects = append(objects, obj.Path)
				if wantRows > 0 {
					require.Equal(t, wantRows, obj.Rows)
				}
			}
		}
		if wantRows == 0 {
			require.NotEmpty(t, objects)
			return 0
		}
		require.Len(t, objects, 1)
		segment, offset, ok := strings.Cut(objects[0], "_")
		require.True(t, ok)
		id, err := uuid.Parse(segment)
		require.NoError(t, err)
		num, err := strconv.ParseUint(offset, 10, 16)
		require.NoError(t, err)
		objectID := objectio.NewObjectidWithSegmentIDAndNum((*objectio.Segmentid)(&id), uint16(num))
		return shuffle.IVFObjectIDHashToRange(*objectID, 2)
	}
	flushOwner(0)

	// Match in both lists. The first list must have persisted matches on
	// both owners, and the second list must have a row that a retry could add.
	exec("insert into docs values (1000,1,1,'[100,0]')")
	flushOwner(1)
	exec("insert into docs values (1,1,1,'[1,0]')")
	firstOwner := flushOwner(1)
	want := []string{"1"}
	split := false
	for id := 2; id <= 33; id++ {
		exec(fmt.Sprintf("insert into docs values (%d,1,1,'[%d,0]')", id, id))
		want = append(want, strconv.Itoa(id))
		if flushOwner(1) != firstOwner {
			split = true
			break
		}
	}
	require.True(t, split, "the initial list must have matching objects on both CNs")

	// Keep the uncovered predicate above the small-domain exact-search cutoff
	// without changing the initial list's expected page.
	exec("insert into docs select result+1000,0,1,'[100,0]' from generate_series(1,101,1) g")
	flushOwner(0)
	// Persist the base-table rows so row-fetch costing sees the qualifying data.
	scalar("select mo_ctl('dn','flush',?)", schema+".docs")
	require.Equal(t, strconv.Itoa(len(want)+102), scalar("select count(*) from docs where eligible=1"))

	oldForce := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	defer plan.SetForceScanOnMultiCN(oldForce)
	checkPages := func(t *testing.T, workers int) {
		t.Helper()
		for _, filter := range []struct {
			name                string
			predicate           string
			requireVectorFilter bool
			selection           bool
		}{
			{name: "include", predicate: "category=1", selection: true},
			{name: "membership", predicate: "eligible=1", requireVectorFilter: true},
		} {
			t.Run(filter.name, func(t *testing.T) {
				for _, page := range []struct {
					name  string
					limit int
				}{
					{name: "full", limit: len(want)},
					{name: "short", limit: len(want) + 1},
				} {
					t.Run(page.name, func(t *testing.T) {
						statement := fmt.Sprintf("select id from docs where %s order by l2_distance(v,'[0,0]') limit %d by rank with option 'mode=pre', 'nprobe=1'", filter.predicate, page.limit)
						require.Equal(t, want, query(t, statement))
						explain := strings.Join(query(t, "explain analyze "+statement), "\n")
						if filter.selection {
							// The readers include the selection's readers.
							require.Regexp(t, `Vector Index Execution: search_count=1 readers=\d+ [^\n]* selection_rows=[1-9]`, explain)
						} else {
							require.Contains(t, explain, fmt.Sprintf("Vector Index Execution: search_count=1 readers=%d ", workers))
						}
						require.Regexp(t, `NProbe: 1\b`, explain)
						if filter.requireVectorFilter {
							require.Regexp(t, `Vector Index Scan on idx[^\n]*\n[^\n]*Analyze:[^\n]*\n[ \t]*Runtime Filter Probe:`, explain)
						}
						require.Regexp(t, `Vector Index Search Summary: search_count=1 round_count=1 buckets_searched=1 bucket_windows=0:1 [^\n]*empty_rounds=0\b`, explain)
						if workers == 2 {
							physical := strings.Join(query(t, "explain phyplan analyze "+statement), "\n")
							require.Contains(t, physical, peerAddress)
						}
					})
				}
			})
		}
	}

	// Restore the peer before returning the shared fixture, even on failure.
	require.NotEmpty(t, peerAddress)
	t.Run("one CN", func(t *testing.T) {
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			assert.NoError(t, updater.DebugUpdateCNWorkStateWithContext(cleanup, peer.ServiceID(), int(metadata.WorkState_Working)))
		}()
		require.NoError(t, updater.DebugUpdateCNWorkStateWithContext(ctx, peer.ServiceID(), int(metadata.WorkState_Draining)))
		waitWorkers(t, 1)
		checkPages(t, 1)
	})
	waitWorkers(t, 2)
	t.Run("two CNs", func(t *testing.T) {
		checkPages(t, 2)
	})

	// An uncapped auto search with an uncovered filter above the exact cutoff widens
	// past its initial list to a full page.
	exec("insert into docs select result+2000,0,1,'[100,0]' from generate_series(1,20000,1) g")
	flushOwner(0)
	scalar("select mo_ctl('dn','flush',?)", schema+".docs")
	autoPage := func(t *testing.T) {
		statement := fmt.Sprintf("select id from docs where eligible=1 order by l2_distance(v,'[0,0]') limit %d by rank with option 'nprobe=1'", len(want)+5)
		got := query(t, statement)
		explain := strings.Join(query(t, "explain analyze "+statement), "\n")
		require.Len(t, got, len(want)+5, explain)
	}
	t.Run("auto two CNs", autoPage)
	// An explicit max_nprobe below the number of lists keeps the page to those lists.
	t.Run("auto capped two CNs", func(t *testing.T) {
		statement := fmt.Sprintf("select id from docs where eligible=1 order by l2_distance(v,'[0,0]') limit %d by rank with option 'nprobe=1', 'max_nprobe=1'", len(want)+5)
		require.Equal(t, want, query(t, statement))
	})
	t.Run("auto one CN", func(t *testing.T) {
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			assert.NoError(t, updater.DebugUpdateCNWorkStateWithContext(cleanup, peer.ServiceID(), int(metadata.WorkState_Working)))
		}()
		require.NoError(t, updater.DebugUpdateCNWorkStateWithContext(ctx, peer.ServiceID(), int(metadata.WorkState_Draining)))
		waitWorkers(t, 1)
		autoPage(t)
		exec("set optimizer_hints='vectorLocalDOP=1'")
		defer exec("set optimizer_hints=''")
		autoPage(t)
	})
}
