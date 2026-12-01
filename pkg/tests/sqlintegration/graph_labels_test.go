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

package sqlintegration

import (
	"database/sql"
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestGraphMultipleLabels(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx := t.Context()
		withOneHopGraph(t, ctx, c, "pgq_labels", func(conn *sql.Conn) {
			execOneHopSQL(t, ctx, conn, "insert into employee values (1,'Alice',100)")
			execOneHopSQL(t, ctx, conn, "create table temps (id bigint primary key, name varchar(32))")
			execOneHopSQL(t, ctx, conn, "insert into temps values (1,'Alice'),(2,'Bob')")
			execOneHopSQL(t, ctx, conn, "create table links (id bigint primary key, src bigint, dst bigint)")
			execOneHopSQL(t, ctx, conn, "insert into links values (10,1,1),(11,1,1)")
			const vertices = ` vertex tables (
				employee as people key(id) label employee properties(id,name,manager_id as pay)
					label contractor properties(id,name),
				temps as temps_v key(id) label contractor properties(id,name) label seasonal no properties)`
			const edges = ` edge tables (
				links as rel key(id) source key(src) references people(id) destination key(dst) references people(id)
					label reports properties(id) label mentor no properties,
				links as other_rel key(id) source key(src) references temps_v(id) destination key(dst) references temps_v(id)
					label standby no properties)`
			execOneHopSQL(t, ctx, conn, "create property graph workforce"+vertices+edges)
			execOneHopSQL(t, ctx, conn, "create property graph roster"+vertices)

			t.Run("prepared_filter_across_vertex_tables", func(t *testing.T) {
				stmt, err := conn.PrepareContext(ctx, `select worker from graph_table(roster
					match (v is contractor where v.name = ?)
					columns(v.name as worker, v.id as worker_id)) as g where g.worker_id = ?`)
				require.NoError(t, err)
				defer stmt.Close()
				for _, tc := range []struct {
					name string
					id   int
					want []string
				}{
					{"Alice", 1, []string{"Alice", "Alice"}},
					{"Bob", 2, []string{"Bob"}},
					{"Alice", 2, nil},
					{"Alice", 1, []string{"Alice", "Alice"}},
				} {
					t.Run(fmt.Sprintf("%s_%d", tc.name, tc.id), func(t *testing.T) {
						rows, err := stmt.QueryContext(ctx, tc.name, tc.id)
						require.NoError(t, err)
						defer rows.Close()
						var got []string
						for rows.Next() {
							var worker string
							require.NoError(t, rows.Scan(&worker))
							got = append(got, worker)
						}
						require.NoError(t, rows.Err())
						require.Equal(t, tc.want, got)
					})
				}
			})

			for _, tc := range []struct{ graph, pattern, project, want string }{
				{"workforce", "(v is employee|contractor)", "v.name", "Alice\nAlice\nBob"},
				{"workforce", "(v is contractor|employee|contractor)", "v.id", "1\n1\n2"},
				{"roster", "(v)", "v.name", "Alice\nAlice\nBob"},
				{"roster", "(v is contractor where v.pay is null)", "v.name", "Alice\nBob"},
				{"roster", "(v is contractor) where v.pay is not null", "v.pay", "100"},
				{"roster", "(v where v.pay > 0)", "v.name", "Alice"},
				{"workforce", "(v)-[r is mentor]->(w)", "r.id", "10\n11"},
				{"workforce", "(v is employee|contractor)-[r is reports|mentor|reports]->(w)", "r.id", "10\n11"},
				{"workforce", "(v)-[r is reports|mentor]-(v is contractor)", "v.name", "Alice\nAlice"},
				{"workforce", "(v is employee)-[r is reports]->(w)<-[r is mentor]-(v is contractor)", "r.id", "10\n11"},
				{"workforce", "(v)-[r is standby|reports where r.id is null]->(w)", "v.name", "Alice\nAlice"},
				{"workforce", "(v is employee|seasonal)-[is standby]->(w) where v.pay is null", "w.name", "Alice\nAlice"},
			} {
				q := "select * from graph_table(" + tc.graph + " match " + tc.pattern + " columns(" + tc.project + " as val)) order by val"
				got, err := testutils.QueryText(ctx, conn, q)
				require.NoError(t, err, q)
				require.Equal(t, tc.want, got, q)
			}
			t.Run("property declared under another label", func(t *testing.T) {
				rows, err := conn.QueryContext(ctx, `select * from graph_table(roster
					match (v is contractor) columns(v.name as worker, v.pay as pay))
					order by worker, pay`)
				require.NoError(t, err)
				defer rows.Close()

				for _, want := range []struct {
					worker string
					pay    sql.NullInt64
				}{
					{"Alice", sql.NullInt64{}},
					{"Alice", sql.NullInt64{Int64: 100, Valid: true}},
					{"Bob", sql.NullInt64{}},
				} {
					require.True(t, rows.Next())
					var worker string
					var pay sql.NullInt64
					require.NoError(t, rows.Scan(&worker, &pay))
					require.Equal(t, want.worker, worker)
					require.Equal(t, want.pay, pay)
				}
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			})
			pay, err := testutils.QueryText(ctx, conn, "select coalesce(pay,-1) from graph_table(roster match (v) columns(v.pay as pay)) order by 1")
			require.NoError(t, err)
			require.Equal(t, "-1\n-1\n100", pay)
			// Inspect the physical input once per element table under overlapping labels.
			plan, err := testutils.QueryText(ctx, conn, "explain select * from graph_table(roster match (v is contractor|employee) columns(v.name as val))")
			require.NoError(t, err)
			for _, table := range []string{"employee", "temps"} {
				require.Equal(t, 1, strings.Count(plan, "Table Scan on pgq_labels."+table), plan)
			}
			for _, tc := range []struct{ pattern, prop, msg string }{
				{"(v is employee|typo)", "v.id", "unknown vertex label"},
				{"(v)-[is mentor|typo]->(w)", "v.id", "unknown edge label"},
				{"(v is seasonal)", "v.pay", "unknown graph property"},
				{"(v is employee|contractor)", "v.missing", "unknown graph property"},
			} {
				_, err := testutils.QueryText(ctx, conn, "select * from graph_table(workforce match "+tc.pattern+" columns("+tc.prop+" as val))")
				require.ErrorContains(t, err, tc.msg)
			}
		})
	})
}
