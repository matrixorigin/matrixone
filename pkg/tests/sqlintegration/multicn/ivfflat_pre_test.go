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
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestIvfflatPreFullPageAcrossCNs(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	cluster, err := embed.StartTestCluster(embed.WithCNCount(2), embed.WithTestAdmissionContext(ctx))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	cn, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)

	inventory := clusterservice.GetMOCluster(cn.ServiceID())
	refresher := inventory.(clusterservice.AuthoritativeRefresher)
	updater := inventory.(clusterservice.CNWorkStateUpdaterWithContext)
	var peerAddress string
	waitWorkers := func(want int) {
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
	waitWorkers(2)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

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
	query := func(statement string) []string {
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

	const schema = "ivf_pre_full_page"
	exec("create database " + schema)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		_, err := conn.ExecContext(cleanup, "drop database "+schema)
		require.NoError(t, err)
	})
	exec("use " + schema)
	exec("set experimental_ivf_index=1")
	exec("create table docs(id bigint primary key, category int not null, v vecf32(2))")
	// Train two well-separated centroids without any matching rows.
	exec("insert into docs select result+100,0,if(result<=128,'[0,0]','[100,0]') from generate_series(1,256,1) g")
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
		return plan.IVFObjectIDHashToRange(*objectID, 2)
	}
	flushOwner(0)
	// Both initial matches land in one immutable object. The query is closer
	// to their centroid, but the other list has better individual matches.
	exec("insert into docs values (1,1,'[30,0]'),(2,1,'[29,0]')")
	firstOwner := flushOwner(2)
	var farMatches []string
	split := false
	for i := range 16 {
		id := 1000 + i
		exec(fmt.Sprintf("insert into docs values (%d,1,'[51,%d]')", id, i))
		farMatches = append(farMatches, strconv.Itoa(id))
		if flushOwner(1) != firstOwner {
			split = true
			break
		}
	}
	require.True(t, split, "persisted matches from the next list must reach the other CN")

	oldForce := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	t.Cleanup(func() { plan.SetForceScanOnMultiCN(oldForce) })
	const fullPage = "select id from docs where category=1 order by l2_distance(v,'[49,0]') limit 2 by rank with option 'mode=pre', 'nprobe=1'"
	const uncapped = "select id from docs order by l2_distance(v,'[49,0]') limit 2 by rank with option 'mode=post', 'nprobe=2'"
	checkFullPage := func(t *testing.T) {
		t.Helper()
		require.Equal(t, []string{"1", "2"}, query(fullPage))
		explain := strings.Join(query("explain analyze "+fullPage), "\n")
		require.Contains(t, explain, "Vector Index Search Summary: search_count=1 round_count=1 buckets_searched=1 bucket_windows=0:1")
	}

	// Use the same data and ingress, changing only whether the peer can execute.
	require.NoError(t, updater.DebugUpdateCNWorkStateWithContext(ctx, peer.ServiceID(), int(metadata.WorkState_Draining)))
	waitWorkers(1)
	t.Run("one CN", checkFullPage)
	require.NoError(t, updater.DebugUpdateCNWorkStateWithContext(ctx, peer.ServiceID(), int(metadata.WorkState_Working)))
	waitWorkers(2)
	require.NotEmpty(t, peerAddress)
	require.Contains(t, strings.Join(query("explain phyplan analyze "+uncapped), "\n"), peerAddress, "single-round search must still run on the peer")
	t.Run("two CNs", checkFullPage)
	shortPage := strings.Replace(fullPage, "limit 2", "limit 3", 1)
	// Every additional match outranks either first-list match, in insertion order.
	require.Equal(t, append(farMatches, "1", "2")[:3], query(shortPage))
	require.Contains(t, strings.Join(query("explain analyze "+shortPage), "\n"),
		"Vector Index Search Summary: search_count=1 round_count=2 buckets_searched=2 bucket_windows=0:1, 1:2")
}
