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

package correlatedexists

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

const groupedExists = `exists (
	select max(i.k) from inner_t i where i.k < o.k
	group by i.g having count(*) >= 2
)`

func TestCorrelatedGroupedExists(t *testing.T) {
	for _, cnCount := range []int{1, 2} {
		t.Run(fmt.Sprintf("%d-CN", cnCount), func(t *testing.T) {
			cluster, err := embed.StartTestCluster(embed.WithCNCount(cnCount), embed.WithTestAdmissionContext(t.Context()))
			if cluster != nil {
				t.Cleanup(func() { require.NoError(t, cluster.Close()) })
			}
			require.NoError(t, err)

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			for cn := range cnCount {
				t.Run(fmt.Sprintf("coordinator-%d", cn), func(t *testing.T) {
					service, err := cluster.GetCNService(cn)
					require.NoError(t, err)
					db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", service.GetServiceConfig().CN.Frontend.Port))
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, db.Close()) })
					require.NoError(t, testutils.WaitSystemBootstrap(ctx, db))

					conn, err := db.Conn(ctx)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, conn.Close()) })
					checkGroupedExists(t, ctx, conn, fmt.Sprintf("correlated_exists_%d", cn))
				})
			}
		})
	}
}

func checkGroupedExists(t *testing.T, ctx context.Context, conn *sql.Conn, schema string) {
	t.Helper()
	exec := func(statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	exec("create database " + schema)
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, err := conn.ExecContext(cleanupCtx, "drop database "+schema)
		require.NoError(t, err)
	})
	exec("use " + schema)
	exec("create table outer_t(k int)")
	exec("create table inner_t(k int, g int)")
	exec("insert into outer_t values (1),(2),(3),(4),(null)")
	exec("insert into inner_t values (1,1),(2,1),(3,1)")

	check := func(t *testing.T, query string, want ...int) {
		t.Helper()
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err, query)
		defer func() { require.NoError(t, rows.Close()) }()
		var got []int
		for rows.Next() {
			var value int
			require.NoError(t, rows.Scan(&value))
			got = append(got, value)
		}
		require.NoError(t, rows.Err())
		t.Logf("%s => %v", query, got)
		require.Equal(t, want, got, query)
	}
	t.Run("issue-34001", func(t *testing.T) {
		query := "select count(*) from outer_t o where " + groupedExists
		check(t, query, 2)
		check(t, "select o.k from outer_t o where "+groupedExists+" order by o.k", 3, 4)
		physical, err := testutils.QueryText(ctx, conn, "explain phyplan analyze "+query)
		require.NoError(t, err)
		require.NotEmpty(t, physical)
		t.Log(physical)
	})

	t.Run("plain-groups", func(t *testing.T) {
		const plain = "exists (select max(i.k) from inner_t i where i.k < o.k group by i.g)"
		check(t, "select o.k from outer_t o where "+plain+" order by o.k", 2, 3, 4)
		check(t, "select coalesce(o.k, -1) from outer_t o where not "+plain+" order by o.k", -1, 1)
	})

	setRollup := func(t *testing.T, algorithm string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, "set session rollup_algorithm = '"+algorithm+"'")
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := conn.ExecContext(cleanupCtx, "set session rollup_algorithm = default")
			require.NoError(t, err)
		})
	}
	t.Run("sort-outer-rollup", func(t *testing.T) {
		setRollup(t, "SORT")
		check(t, "select count(*) from outer_t o where "+groupedExists+
			" group by o.k with rollup having count(*) > 1", 2)
	})
	t.Run("derived-outer-rollup", func(t *testing.T) {
		setRollup(t, "HASH")
		query := "select k, cnt from (select o.k, count(*) as cnt from outer_t o where " +
			groupedExists + " group by o.k with rollup) d order by k"
		rows, err := conn.QueryContext(ctx, query)
		require.NoError(t, err)
		defer func() { require.NoError(t, rows.Close()) }()
		type row struct {
			key   sql.NullInt64
			count int
		}
		var got []row
		for rows.Next() {
			var r row
			require.NoError(t, rows.Scan(&r.key, &r.count))
			got = append(got, r)
		}
		require.NoError(t, rows.Err())
		require.Equal(t, []row{
			{count: 2},
			{key: sql.NullInt64{Int64: 3, Valid: true}, count: 1},
			{key: sql.NullInt64{Int64: 4, Valid: true}, count: 1},
		}, got)
	})

	const implicit = "select count(*) from inner_t i where i.k < o.k"
	t.Run("implicit-and-complement", func(t *testing.T) {
		check(t, "select coalesce(o.k, -1) from outer_t o where not "+groupedExists+" order by o.k", -1, 1, 2)
		check(t, "select coalesce(o.k, -1) from outer_t o where exists ("+implicit+" having count(*) = 0) order by o.k", -1, 1)
		check(t, "select o.k from outer_t o where exists ("+implicit+" having count(*) >= 2) order by o.k", 3, 4)
		check(t, "select coalesce(o.k, -1) from outer_t o where exists ("+implicit+") order by o.k", -1, 1, 2, 3, 4)
		check(t, `select coalesce(o.k, -1) from outer_t o where exists
			(select count(*) from inner_t i where i.k = o.k having count(*) = 0) order by o.k`, -1, 4)
		check(t, `select count(*) from outer_t o where exists
			(select count(*) from inner_t i where o.k < 2)`, 5)
		check(t, `select o.k from outer_t o where exists
			(select max(i.k) from inner_t i where i.k + o.k > 5 having max(i.k) >= 3 and count(*) >= 2) order by o.k`, 4)
	})

	exec("create table outer_keys(id int, k int, bucket int)")
	exec("create table inner_rows(k int, g int, bucket int)")
	exec("insert into outer_keys values (1,null,null),(2,1,null),(3,2,null),(4,3,null),(5,3,null),(6,3,7),(7,4,7),(8,4,8),(9,5,7)")
	exec("insert into inner_rows values (1,null,null),(2,null,null),(1,10,7),(2,10,7),(3,20,7),(4,20,7),(1,10,8),(2,20,8)")

	const grouped = "select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k + 1 group by i.g"
	const mixed = "exists (" + grouped + " having sum(i.k) >= 3)"
	t.Run("mixed-keys-and-boolean-consumers", func(t *testing.T) {
		check(t, "select id from outer_keys o where "+mixed+" order by id", 3, 4, 5, 6, 7, 9)
		check(t, "select id from outer_keys o where id = 1 or (id <> 9 and not "+mixed+") order by id", 1, 2, 8)
		check(t, "select case when "+mixed+" then id else -id end from outer_keys o order by id", -1, -2, 3, 4, 5, 6, 7, -8, 9)
		check(t, "select cast("+mixed+" as signed) from outer_keys o order by id", 0, 0, 1, 1, 1, 1, 1, 0, 1)
	})
	t.Run("group-pagination", func(t *testing.T) {
		paginated := "select max(i.k) from inner_rows i where i.bucket <=> o.bucket and i.k < o.k group by i.g"
		prefix := "select id from outer_keys o where exists (" + paginated
		check(t, prefix+" limit 0) order by id")
		check(t, prefix+" limit 1) order by id", 3, 4, 5, 6, 7, 8, 9)
		check(t, prefix+" limit 1 offset 1) order by id", 7, 8, 9)
		check(t, prefix+" having count(*) >= 2 limit 1 offset 1) order by id", 9)
	})

	t.Run("flattened-null-safe-equality", func(t *testing.T) {
		check(t, `select o.id from outer_keys o where exists
			(select max(i.k) from inner_rows i where i.bucket <=> o.bucket group by i.g having count(*) >= 2)
			order by o.id`, 1, 2, 3, 4, 5, 6, 7, 9)
	})

	t.Run("json-boolean-equality", func(t *testing.T) {
		exec("create table outer_bool(k bool)")
		exec("create table inner_json(k json, g int)")
		exec("insert into outer_bool values (true)")
		exec("insert into inner_json values ('1',10),('2',10)")
		for _, op := range []string{"=", "<=>"} {
			check(t, "select sum(cast(i.k "+op+" o.k as signed)) from inner_json i cross join outer_bool o", 2)
			check(t, "select count(*) from outer_bool o where exists (select count(*) from inner_json i where i.k "+
				op+" o.k group by i.g having count(*) >= 2)", 1)
		}
	})

	t.Run("equality-and-empty-input", func(t *testing.T) {
		exec("insert into inner_t values (2,1)")
		check(t, `select o.k from outer_t o where exists
			(select max(i.k) from inner_t i where i.k = o.k group by i.g having count(*) >= 2) order by o.k`, 2)
		check(t, `select o.k from outer_t o where exists
			(select max(i.k) from inner_t i where i.k + 1 = o.k group by i.g having count(*) >= 2) order by o.k`, 3)
		check(t, `select o.k from outer_t o where exists
			(select max(i.k) from inner_t i where i.k = o.k and i.g = o.k - 1 group by i.g having count(*) >= 2)
			order by o.k`, 2)
		exec("delete from inner_t")
		check(t, "select count(*) from outer_t o where "+groupedExists, 0)
		check(t, "select count(*) from outer_t o where exists ("+implicit+" having count(*) = 0)", 5)
		check(t, "select count(*) from outer_t o where exists ("+implicit+")", 5)
	})
}
