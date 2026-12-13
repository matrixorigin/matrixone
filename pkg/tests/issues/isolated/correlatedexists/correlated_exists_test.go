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
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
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
	execSQL := func(t *testing.T, statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	exec := func(statement string) { execSQL(t, statement) }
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

	checkQuery := func(t *testing.T, query string, run func() (*sql.Rows, error), want ...int) {
		t.Helper()
		rows, err := run()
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
	check := func(t *testing.T, query string, want ...int) {
		t.Helper()
		checkQuery(t, query, func() (*sql.Rows, error) {
			return conn.QueryContext(ctx, query)
		}, want...)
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

	t.Run("distinct-range", func(t *testing.T) {
		// Every matching row has g=1. Empty inputs (including a NULL
		// correlation key) must still produce one COUNT row containing zero.
		check(t, `select coalesce(o.k,0) from outer_t o
			where (case when o.k > 1 then 1 else 0 end) in
			    (select count(distinct i.g) from inner_t i where i.k < o.k)
			order by 1`, 0, 1, 2, 3, 4)
	})

	t.Run("observed-ordered-page", func(t *testing.T) {
		for _, consumer := range []struct{ name, query string }{
			{"filter", "select 1 from (%s) d where d.k < o.k - 1"},
			{"having", "select count(*) from (%s) d having min(d.k) < o.k - 1"},
		} {
			for _, order := range []struct {
				direction string
				want      []int
			}{
				{"asc", []int{3, 4}},
				{"desc", nil},
			} {
				t.Run(consumer.name+"/"+order.direction, func(t *testing.T) {
					// Mixed JSON/boolean equality selects the dependent path for both consumers.
					page := "select i.k from inner_t i where i.k < o.k and cast(i.g as json) <=> (o.k > 1) " +
						"order by i.k * 2 " + order.direction + " limit 1"
					query := "select o.k from outer_t o where exists (" +
						fmt.Sprintf(consumer.query, page) + ") order by o.k"
					explain, err := testutils.QueryText(ctx, conn, "explain verbose "+query)
					require.NoError(t, err)
					require.Contains(t, explain, "reducer=EXISTS")
					check(t, query, order.want...)
				})
			}
		}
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

	t.Run("volatile-aggregate-sibling", func(t *testing.T) {
		execSQL(t, "create table volatile_outer(k int)")
		execSQL(t, "insert into volatile_outer values (3),(3)")
		execSQL(t, "create table volatile_inner(k int, g int)")
		execSQL(t, "insert into volatile_inner values (3,1)")
		execSQL(t, "create sequence aggregate_sibling_seq increment 1 start with 1 no cycle")
		// Both outer rows have k=3. Exactly one invocation sees the first sequence value.
		check(t, `select count(*) from volatile_outer o where exists
			(select max(i.k) from volatile_inner i where i.k = o.k
			and nextval('aggregate_sibling_seq') = '1' group by i.g having count(*) = 1)`, 1)
		check(t, "select nextval('aggregate_sibling_seq')", 3)

		const aggregate = "select max(i.k) from %s where i.k = o.k %s group by i.g having %s"
		const outerQuery = "select count(*) from volatile_outer o where exists ("
		const cte = "with r as (select k, g from volatile_inner where nextval('%s') = '1') "
		for _, tc := range []struct {
			name, prefix, with, source, filter, having string
			count, next                                int
		}{
			{name: "having", source: "volatile_inner i", having: "count(*) = 1 and nextval('%s') = '1'", count: 1, next: 3},
			{name: "having_max", source: "volatile_inner i", having: "max(nextval('%s')) = '1'", count: 1, next: 3},
			{name: "local_cte", with: cte, source: "r i join r j on i.k = j.k", having: "count(*) = 1", count: 1, next: 3},
			{name: "values", source: "(values row(3, 1, nextval('%s'))) i(k, g, v)",
				filter: "and i.v = '1'", having: "count(*) = 1", count: 1, next: 3},
			{name: "window", source: "(select k, g, first_value(nextval('%s')) over (order by k) as v from volatile_inner) i",
				filter: "and i.v = '1'", having: "count(*) = 1", count: 1, next: 3},
			{name: "outer_cte", prefix: cte, source: "r i join r j on i.k = j.k", having: "count(*) = 1", count: 2, next: 2},
			{name: "count_distinct", source: "volatile_inner i", having: "count(distinct i.k) = 1", count: 2},
			{name: "sum_distinct", source: "volatile_inner i", having: "sum(distinct i.k) > 0", count: 2},
			{name: "volatile_distinct", source: "volatile_inner i", having: "count(distinct nextval('%s')) = 1", count: 2, next: 3},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query := tc.prefix + outerQuery + tc.with + fmt.Sprintf(aggregate, tc.source, tc.filter, tc.having) + ")"
				seq := "aggregate_" + tc.name + "_seq"
				if tc.next != 0 {
					execSQL(t, "create sequence "+seq+" increment 1 start with 1 no cycle")
					query = fmt.Sprintf(query, seq)
				}
				check(t, query, tc.count)
				if tc.next != 0 {
					check(t, "select nextval('"+seq+"')", tc.next)
				}
			})
		}
		t.Run("enclosing-cte", func(t *testing.T) {
			const volatile = "with e as (select k, g from volatile_inner where rand() >= 0) "
			const grouped = " from e i join e j on i.k = j.k where i.k = o.k group by i.g having count(*) = 1"
			t.Run("unused-projection", func(t *testing.T) {
				execSQL(t, "create sequence unused_projection_seq increment 1 start with 1 no cycle")
				for _, project := range []string{"1", "uuid()", "nextval('unused_projection_seq')"} {
					check(t, volatile+outerQuery+"select "+project+grouped+")", 2)
				}
				check(t, "select nextval('unused_projection_seq')", 1)
			})
			t.Run("unused-aggregate", func(t *testing.T) {
				execSQL(t, "create sequence unused_agg_seq increment 1 start with 1 no cycle")
				for _, project := range []string{"max(uuid())", "max(uuid()), row_number() over ()", "row_number() over (partition by max(uuid()) order by count(*))"} {
					check(t, volatile+outerQuery+"select "+project+grouped+")", 2)
				}
				check(t, volatile+outerQuery+"select max(nextval('unused_agg_seq'))"+grouped+")", 2)
				check(t, volatile+"select count(*) from volatile_outer o where not exists ("+
					"select max(nextval('unused_agg_seq'))"+grouped+")", 0)
				check(t, volatile+outerQuery+"select max(nextval('unused_agg_seq')) as m, count(*) as c"+
					grouped+" order by c limit 1)", 2)
				check(t, "select nextval('unused_agg_seq')", 1)
			})
			t.Run("consumed-aggregate", func(t *testing.T) {
				const query = volatile + outerQuery + "select max(uuid()) as m" + grouped
				for _, suffix := range []string{" and m is not null", " order by m limit 1"} {
					err := conn.QueryRowContext(ctx, query+suffix+")").Scan(new(int))
					require.ErrorContains(t, err, "shared CTE capture across dependent invocations", suffix)
				}
			})
			for _, tc := range []struct{ name, count string }{
				{"plain", "count(g)"},
				{"distinct", "count(distinct g)"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					seq := "count_" + tc.name + "_seq"
					execSQL(t, "create sequence "+seq+" increment 1 start with 1 no cycle")
					cte := "with e as (select k, g, " + tc.count + " c from volatile_inner group by k, g) "
					check(t, cte+outerQuery+"select 1"+grouped+
						" and max(i.c) = 1 and max(j.c) = 1 and nextval('"+seq+"') = '1')", 1)
					check(t, "select nextval('"+seq+"')", 3)
				})
			}
			t.Run("volatile-capture", func(t *testing.T) {
				execSQL(t, "create sequence rejected_capture_seq increment 1 start with 1 no cycle")
				err := conn.QueryRowContext(ctx, volatile+outerQuery+"select 1"+grouped+
					" and nextval('rejected_capture_seq') = '1')").Scan(new(int))
				require.ErrorContains(t, err, "shared CTE capture across dependent invocations")
				check(t, "select nextval('rejected_capture_seq')", 1)
			})
		})
	})

	t.Run("flattened-null-safe-equality", func(t *testing.T) {
		check(t, `select o.id from outer_keys o where exists
			(select max(i.k) from inner_rows i where i.bucket <=> o.bucket group by i.g having count(*) >= 2)
			order by o.id`, 1, 2, 3, 4, 5, 6, 7, 9)
	})

	exec("create table outer_bool(id int, k bool)")
	exec("create table inner_json(k json, g int)")
	exec("insert into outer_bool values (1,true)")
	exec("insert into inner_json values ('1',10),('2',10)")
	t.Run("json-boolean-equality", func(t *testing.T) {
		for _, op := range []string{"=", "<=>"} {
			check(t, "select sum(cast(i.k "+op+" o.k as signed)) from inner_json i cross join outer_bool o", 2)
			check(t, "select count(*) from outer_bool o where exists (select count(*) from inner_json i where i.k "+
				op+" o.k group by i.g having count(*) >= 2)", 1)
		}
	})

	exec("insert into outer_bool values (2,false),(3,null),(4,true)")
	exec("insert into inner_json values ('0',20),(null,20)")
	t.Run("json-boolean-pagination", func(t *testing.T) {
		for _, tc := range []struct {
			name, op, page    string
			exists, notExists []int
		}{
			{name: "eq-limit", op: "=", page: "limit 1", exists: []int{1, 2, 4}, notExists: []int{3}},
			{name: "eq-offset", op: "=", page: "limit 1 offset 1", exists: []int{1, 4}, notExists: []int{2, 3}},
			{name: "eq-zero", op: "=", page: "limit 0", notExists: []int{1, 2, 3, 4}},
			{name: "null-safe-limit", op: "<=>", page: "limit 1", exists: []int{1, 2, 3, 4}},
			{name: "null-safe-offset", op: "<=>", page: "limit 1 offset 1", exists: []int{1, 4}, notExists: []int{2, 3}},
			{name: "null-safe-zero", op: "<=>", page: "limit 0", notExists: []int{1, 2, 3, 4}},
		} {
			subquery := "(select 1 from inner_json i where i.k " + tc.op + " o.k " + tc.page + ")"
			t.Run(tc.name+"/exists", func(t *testing.T) {
				check(t, "select o.id from outer_bool o where exists "+subquery+" order by o.id", tc.exists...)
			})
			t.Run(tc.name+"/not-exists", func(t *testing.T) {
				check(t, "select o.id from outer_bool o where not exists "+subquery+" order by o.id", tc.notExists...)
			})
		}
	})

	t.Run("json-boolean-existential-pagination-boundaries", func(t *testing.T) {
		const shared = "with shared as (select k, rand() as r from inner_json) "
		const sharedInput = "select 1 from shared i where i.k <=> o.k and i.r >= 0 "
		const derived = "select * from (select i.g from inner_json i where i.k <=> o.k limit 1 offset 1) d "
		const local = "with matches as (select i.g from inner_json i where i.k <=> o.k and rand() >= 0 limit 1 offset 1) " +
			"select * from matches "
		for _, tc := range []struct {
			name, with, subquery string
			exists, notExists    []int
		}{
			{"shared-limit-one", shared, sharedInput + "limit 1", []int{1, 2, 3, 4}, nil},
			{"shared-limit-zero", shared, sharedInput + "limit 0", nil, []int{1, 2, 3, 4}},
			{"shared-zero-offset", shared, sharedInput + "limit 1 offset 0", []int{1, 2, 3, 4}, nil},
			{"shared-empty-page-with-offset", shared, sharedInput + "limit 0 offset 2", nil, []int{1, 2, 3, 4}},
			{"derived-page", "", derived + "limit 1", []int{1, 4}, []int{2, 3}},
			{"local-cte-page", "", local + "limit 1", []int{1, 4}, []int{2, 3}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body := "(" + tc.subquery + ") order by o.id"
				prefix := tc.with + "select o.id from outer_bool o where "
				check(t, prefix+"exists "+body, tc.exists...)
				check(t, prefix+"not exists "+body, tc.notExists...)
			})
		}
	})

	t.Run("json-boolean-empty-shared-page", func(t *testing.T) {
		const prefix = "with shared as (select k, g, rand() as r from inner_json) " +
			"select count(*) from outer_bool o where "
		const page = " (select i.g from shared i where i.k <=> o.k and i.r >= 0 limit 0"
		execSQL(t, "set @page_off = 1")
		for _, tc := range []struct {
			consumer string
			count    int
		}{
			{"exists", 0},
			{"not exists", 4},
			{"10 in", 0},
			{"10 not in", 4},
			{"9 < any", 0},
			{"19 > all", 4},
		} {
			t.Run(tc.consumer, func(t *testing.T) {
				query := prefix + tc.consumer + page
				literal := query + ")"
				check(t, literal, tc.count)
				planText, err := testutils.QueryText(ctx, conn, "explain verbose "+literal)
				require.NoError(t, err)
				require.NotEmpty(t, planText)
				require.NotContains(t, planText, "dependent program=")

				check(t, query+" offset @page_off)", tc.count)
				prepared := query + " offset ?)"
				stmt, err := conn.PrepareContext(ctx, prepared)
				require.NoError(t, err, prepared)
				defer func() { require.NoError(t, stmt.Close()) }()
				checkQuery(t, prepared, func() (*sql.Rows, error) {
					return stmt.QueryContext(ctx, 1)
				}, tc.count)
			})
		}
	})

	t.Run("json-boolean-quantified-and-scalar-pagination", func(t *testing.T) {
		const page = "(select i.g from inner_json i where i.k <=> o.k order by i.g limit 1 offset 1)"
		check(t, "select o.id from outer_bool o where 10 in "+page+" order by o.id", 1, 4)
		check(t, "select o.id from outer_bool o where 10 not in "+page+" order by o.id", 2, 3)
		check(t, "select o.id from outer_bool o where 9 < any "+page+" order by o.id", 1, 4)
		check(t, "select o.id from outer_bool o where 10 < all "+page+" order by o.id", 2, 3)
		check(t, `select coalesce((select o.id + i.g from inner_json i where o.k <=> i.k
			order by i.g limit 1 offset 1), -1) from outer_bool o order by o.id`, 11, -1, -1, 14)
	})

	t.Run("scalar-derived-null-limit", func(t *testing.T) {
		const query = `select (select d.g from
			(select i.g from inner_json i where i.k <=> o.k order by i.g limit ?) d)
			from outer_bool o order by o.id`
		planText, err := testutils.QueryText(ctx, conn, "explain verbose "+strings.Replace(query, "?", "1", 1))
		require.NoError(t, err)
		require.Contains(t, planText, "reducer=SCALAR")
		stmt, err := conn.PrepareContext(ctx, query)
		require.NoError(t, err)
		defer func() { require.NoError(t, stmt.Close()) }()
		for _, tc := range []struct {
			name string
			arg  any
			want []sql.NullInt64
		}{
			{"null page", nil, make([]sql.NullInt64, 4)},
			{"first row", 1, []sql.NullInt64{
				{Int64: 10, Valid: true}, {Int64: 20, Valid: true},
				{Int64: 20, Valid: true}, {Int64: 10, Valid: true},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := stmt.QueryContext(ctx, tc.arg)
				require.NoError(t, err)
				defer func() { require.NoError(t, rows.Close()) }()
				var got []sql.NullInt64
				for rows.Next() {
					var v sql.NullInt64
					require.NoError(t, rows.Scan(&v))
					got = append(got, v)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, tc.want, got)
			})
		}
	})

	t.Run("json-boolean-pagination-bounds", func(t *testing.T) {
		const input = "i.g from inner_json i where i.k <=> o.k order by i.g "
		const direct = "select " + input
		// The always-true volatile predicate forces a CTE source step.
		const cte = "with matches as (select i.g from inner_json i where i.k <=> o.k and rand() >= 0) " +
			"select g from matches order by g limit 1 offset 1"
		type execution struct {
			args    []any
			want    []int
			errCode uint16
		}
		for _, consumer := range []struct {
			name, query          string
			empty, first, second []int
		}{
			{"exists", "select o.id from outer_bool o where exists (%s) order by o.id",
				nil, []int{1, 2, 3, 4}, []int{1, 4}},
			{"not-exists", "select o.id from outer_bool o where not exists (%s) order by o.id",
				[]int{1, 2, 3, 4}, nil, []int{2, 3}},
			{"in", "select o.id from outer_bool o where 10 in (%s) order by o.id",
				nil, []int{1, 4}, []int{1, 4}},
			{"not-in", "select o.id from outer_bool o where 10 not in (%s) order by o.id",
				[]int{1, 2, 3, 4}, []int{2, 3}, []int{2, 3}},
			{"any", "select o.id from outer_bool o where 9 < any (%s) order by o.id",
				nil, []int{1, 2, 3, 4}, []int{1, 4}},
			{"all", "select o.id from outer_bool o where 19 > all (%s) order by o.id",
				[]int{1, 2, 3, 4}, []int{1, 4}, []int{1, 2, 3, 4}},
			{"scalar", "select coalesce((%s), -1) from outer_bool o order by o.id",
				[]int{-1, -1, -1, -1}, []int{10, 20, 20, 10}, []int{10, -1, -1, 10}},
		} {
			t.Run(consumer.name, func(t *testing.T) {
				check(t, fmt.Sprintf(consumer.query, direct+"limit 1"), consumer.first...)
				check(t, fmt.Sprintf(consumer.query, direct+"offset 1"), consumer.second...)
				check(t, fmt.Sprintf(consumer.query, cte), consumer.second...)
				execSQL(t, "set @page_lim = 1, @page_off = 1")
				check(t, fmt.Sprintf(consumer.query, direct+"limit @page_lim offset @page_off"), consumer.second...)

				standalone := direct
				standaloneSecond := consumer.second
				var nullLimitErrCode uint16
				if consumer.name == "scalar" {
					// The fixture repeats g=10 for true. Make the unbounded
					// scalar input single-row without dropping any keys.
					standalone = "select distinct " + input
					standaloneSecond = consumer.empty
					// #28296 preserves the correlated scalar LIMIT error.
					nullLimitErrCode = moerr.ErrInternal
				}
				for _, page := range []struct {
					input, clause string
					executions    []execution
				}{
					{direct, "limit ? offset 1", []execution{
						{args: []any{1}, want: consumer.second}, {args: []any{0}, want: consumer.empty},
					}},
					{direct, "limit 1 offset ?", []execution{
						{args: []any{nil}, want: consumer.first}, {args: []any{1}, want: consumer.second},
						{args: []any{0}, want: consumer.first},
					}},
					{direct, "limit ?", []execution{
						{args: []any{nil}, want: consumer.empty, errCode: nullLimitErrCode}, {args: []any{1}, want: consumer.first},
						{args: []any{0}, want: consumer.empty},
					}},
					{direct, "limit 0 offset ?", []execution{
						{args: []any{1}, want: consumer.empty}, {args: []any{-1}, errCode: moerr.ER_DATA_OUT_OF_RANGE},
					}},
					{direct, "limit ? offset ?", []execution{
						{args: []any{nil, nil}, want: consumer.empty, errCode: nullLimitErrCode},
						{args: []any{nil, 1}, want: consumer.empty, errCode: nullLimitErrCode},
						{args: []any{1, nil}, want: consumer.first}, {args: []any{1, 1}, want: consumer.second},
					}},
					{standalone, "offset ?", []execution{
						{args: []any{nil}, want: consumer.first}, {args: []any{1}, want: standaloneSecond},
					}},
				} {
					query := fmt.Sprintf(consumer.query, page.input+page.clause)
					runs := page.executions
					if consumer.name == "exists" && page.clause == "limit ? offset ?" {
						runs = append([]execution{
							{args: []any{-1, nil}, errCode: moerr.ER_DATA_OUT_OF_RANGE},
							{args: []any{nil, -1}, errCode: moerr.ER_DATA_OUT_OF_RANGE},
							{args: []any{"18446744073709551616", nil}, errCode: moerr.ER_WRONG_ARGUMENTS},
							{args: []any{nil, "18446744073709551616"}, errCode: moerr.ER_WRONG_ARGUMENTS},
						}, runs...)
					}
					checkExecutions := func(t *testing.T, run func(*testing.T, []any) (*sql.Rows, error)) {
						t.Helper()
						for _, execution := range runs {
							t.Run(fmt.Sprint(execution.args), func(t *testing.T) {
								if execution.errCode != 0 {
									rows, err := run(t, execution.args)
									if err == nil {
										defer func() { require.NoError(t, rows.Close()) }()
										require.False(t, rows.Next(), "invalid pagination returned a row")
										err = rows.Err()
									}
									var mysqlErr *mysql.MySQLError
									require.ErrorAs(t, err, &mysqlErr)
									require.Equal(t, execution.errCode, mysqlErr.Number)
									switch execution.errCode {
									case moerr.ErrInternal:
										require.Equal(t, "internal error: invalid dependent limit bound", mysqlErr.Message)
									case moerr.ER_DATA_OUT_OF_RANGE:
										require.Equal(t, "22003", string(mysqlErr.SQLState[:]))
									}
									return
								}
								checkQuery(t, query, func() (*sql.Rows, error) {
									return run(t, execution.args)
								}, execution.want...)
							})
						}
					}
					t.Run(page.clause+"/text", func(t *testing.T) {
						execSQL(t, "prepare mixed_page from '"+query+"'")
						t.Cleanup(func() {
							cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
							defer cancel()
							_, err := conn.ExecContext(cleanupCtx, "deallocate prepare mixed_page")
							require.NoError(t, err)
						})
						checkExecutions(t, func(t *testing.T, args []any) (*sql.Rows, error) {
							assignments, vars := make([]string, len(args)), make([]string, len(args))
							for i, arg := range args {
								vars[i] = fmt.Sprintf("@page_arg%d", i)
								value := "null"
								if arg != nil {
									value = fmt.Sprint(arg)
								}
								assignments[i] = vars[i] + " = " + value
							}
							execSQL(t, "set "+strings.Join(assignments, ", "))
							return conn.QueryContext(ctx, "execute mixed_page using "+strings.Join(vars, ", "))
						})
					})
					t.Run(page.clause+"/binary", func(t *testing.T) {
						stmt, err := conn.PrepareContext(ctx, query)
						require.NoError(t, err, query)
						defer func() { require.NoError(t, stmt.Close()) }()
						checkExecutions(t, func(_ *testing.T, args []any) (*sql.Rows, error) {
							return stmt.QueryContext(ctx, args...)
						})
					})
				}
			})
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
