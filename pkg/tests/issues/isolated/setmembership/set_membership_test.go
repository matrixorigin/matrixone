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

package setmembership

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestMultiCNSetMembership(t *testing.T) {
	cluster, err := embed.StartTestCluster(embed.WithDataPath(t.TempDir()), embed.WithCNCount(2),
		embed.WithPreStart(func(s embed.ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_CN {
				s.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				})
			}
		}))
	if cluster != nil {
		t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	}
	require.NoError(t, err)
	ingress, err := cluster.GetCNService(0)
	require.NoError(t, err)
	peer, err := cluster.GetCNService(1)
	require.NoError(t, err)

	setupCtx, cancelSetup := context.WithTimeout(t.Context(), time.Minute)
	defer cancelSetup()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", ingress.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	_, err = db.ExecContext(setupCtx, "create database qa_except_small")
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_, err := db.ExecContext(cleanCtx, "drop database qa_except_small")
		require.NoError(t, err)
	})
	for _, statement := range []string{
		"create table qa_except_small.d (d_w_id bigint primary key, d_id int, d_next_o_id bigint)",
		"create table qa_except_small.o (o_w_id bigint primary key, o_d_id int, o_id bigint)",
		"insert into qa_except_small.d values (1, 1, 100)",
		"insert into qa_except_small.o values (1, 1, 1)",
		"create table qa_except_small.a (k int)",
		"create table qa_except_small.b (k int)",
		"insert into qa_except_small.a values (7), (7), (7)",
		"insert into qa_except_small.b values (7), (7)",
		"create table qa_except_small.nullable_keys (k int)",
		"insert into qa_except_small.nullable_keys values (null), (null), (8)",
		"create table qa_except_small.empty_keys (k int)",
	} {
		_, err := db.ExecContext(setupCtx, statement)
		require.NoError(t, err, statement)
	}
	frontier := ingress.RawService().(cnservice.Service).GetTxnClient().GetLatestCommitTS()
	require.False(t, frontier.IsEmpty())
	testutils.WaitLogtailApplied(t, frontier, ingress)
	testutils.WaitLogtailApplied(t, frontier, peer)

	// Logtail visibility is independent of the ingress scheduler's CN inventory.
	inventory := clusterservice.GetMOCluster(ingress.ServiceID())
	refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
	require.True(t, ok)
	inventoryCtx, cancelInventory := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancelInventory()
	require.Eventually(t, func() bool {
		if refresher.Refresh(inventoryCtx) != nil {
			return false
		}
		states := make(map[string]metadata.WorkState)
		inventory.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(s metadata.CNService) bool {
			states[s.ServiceID] = s.WorkState
			return true
		})
		return len(states) == 2 && states[ingress.ServiceID()] == metadata.WorkState_Working &&
			states[peer.ServiceID()] == metadata.WorkState_Working
	}, 20*time.Second, 100*time.Millisecond, "expected both CNs to be Working in the ingress inventory")
	t.Logf("ingress inventory contains both Working CNs: %s, %s", ingress.ServiceID(), peer.ServiceID())

	peerScan := regexp.MustCompile(`(?m)^[ \t]*Scan [0-9]+: reason=multi-cn-scan local-only=false [^\n]*\{id=` +
		regexp.QuoteMeta(peer.ServiceID()) + ` route=available locality=remote[ }][^\n]*$`)
	const except = "(select d_w_id, d_id, d_next_o_id - 1 from qa_except_small.d) " +
		"except (select o_w_id, o_d_id, max(o_id) from qa_except_small.o group by o_w_id, o_d_id)"
	const intersectAll = "select k from qa_except_small.a intersect all select k from qa_except_small.b"
	const nullable = "select k from qa_except_small.nullable_keys"
	for _, tc := range []struct {
		name      string
		execType  int
		query     string
		cols      int
		want      [][]any
		peerScans int
		prepared  bool
	}{
		{name: "except_tp", execType: 1, query: except, cols: 3, want: [][]any{{int64(1), int64(1), int64(99)}}},
		{name: "except_ap", execType: 3, query: except, cols: 3, want: [][]any{{int64(1), int64(1), int64(99)}}, peerScans: 2},
		{name: "intersect_ap", execType: 3, query: "select k from qa_except_small.a intersect select k from qa_except_small.b",
			cols: 1, want: [][]any{{int64(7)}}, peerScans: 2},
		{name: "intersect_all_ap", execType: 3, query: intersectAll, cols: 1, want: [][]any{{int64(7)}, {int64(7)}}, peerScans: 2},
		{name: "except_null_ap", execType: 3, query: nullable + " except " + nullable + " where k is null",
			cols: 1, want: [][]any{{int64(8)}}},
		{name: "intersect_null_ap", execType: 3, query: nullable + " intersect " + nullable + " where k is null",
			cols: 1, want: [][]any{{nil}}},
		{name: "intersect_empty_right_ap", execType: 3, query: nullable + " intersect select k from qa_except_small.empty_keys", cols: 1},
		{name: "prepared_ap", execType: 3, query: intersectAll, cols: 1, want: [][]any{{int64(7)}, {int64(7)}}, prepared: true},
		{name: "prepared_tp", execType: 1, query: intersectAll, cols: 1, want: [][]any{{int64(7)}, {int64(7)}}, prepared: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			conn, err := db.Conn(ctx)
			require.NoError(t, err)
			defer conn.Close()
			exec := func(statement string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, statement)
				require.NoError(t, err, statement)
			}
			exec("set session query_max_workers=2")
			exec("set session max_dop=2")
			exec("set session enable_explain_scheduling=1")
			exec(fmt.Sprintf("set session optimizer_hints='execType=%d'", tc.execType))

			if tc.peerScans > 0 {
				physical, err := testutils.QueryText(ctx, conn, "explain phyplan analyze "+tc.query)
				require.NoError(t, err)
				scans := peerScan.FindAllString(physical, -1)
				require.Len(t, scans, tc.peerScans, "%s", physical)
				t.Logf("peer scan routing:\n%s", strings.Join(scans, "\n"))
			}
			if tc.prepared {
				exec("prepare membership from '" + tc.query + "'")
				for i := 1; i <= 2; i++ {
					t.Logf("prepared execution %d", i)
					requireMembershipRows(t, ctx, conn, "execute membership", tc.cols, tc.want)
				}
				exec("deallocate prepare membership")
				return
			}
			requireMembershipRows(t, ctx, conn, tc.query, tc.cols, tc.want)
		})
	}
}

func requireMembershipRows(t *testing.T, ctx context.Context, conn *sql.Conn, query string, cols int, want [][]any) {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	require.NoError(t, err, query)
	defer rows.Close()
	columns, err := rows.Columns()
	require.NoError(t, err)
	require.Len(t, columns, cols)
	var got [][]any
	for rows.Next() {
		row := make([]any, cols)
		dest := make([]any, cols)
		for i := range row {
			dest[i] = &row[i]
		}
		require.NoError(t, rows.Scan(dest...))
		got = append(got, row)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, want, got, query)
	t.Logf("rows: %v", got)
}
