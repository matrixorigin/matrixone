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

// Review 6100568489 maintained witnesses. The declined terminal-adoption
// fallback carries the authored unprojected local sort names through the
// derived boundary while the sort scalar keeps its authored physical owner:
// the binding is proven by row-dependent multiplicative keys whose result
// flips with the physical source value, not by an additive constant alone.
// The shared column_list accepts the bare END through JOIN USING and CTE
// output names end-to-end, exactly like the quoted twins.
package sqlintegration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestReview6100568489MixedSortCarryWitness(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.k148x (v int)",
			"insert into r6095_sort_db.k148x values (1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		// a is the sole projected output column everywhere; b stays the
		// authored unprojected local sort name inside the subject's own
		// scope; the scalar keeps its authored physical owner.
		shapes := []struct {
			name     string
			sql      string
			expected []int
		}{
			{"additive_enclosing_b0", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
			{"additive_no_enclosing_b", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a", []int{2}},
			{"additive_schema_qualified_physical", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from r6095_sort_db.k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
			// The multiplicative discriminator is row-dependent on every
			// operand: with the physical k147x(v) = -1 the authored answer
			// is 1, and both corrupted bindings (the nested CTE's +1 or the
			// enclosing b = 0) give 2 - so the result alone proves which
			// owner the scalar and the local sort name kept.
			{"multiplicative_physical_minus_one", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by a * (case when b = 0 then 1 else -1 end) * (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{1}},
			// Flipping the physical source's value to +1 through the same
			// shape flips the answer to 2: the scalar genuinely reads the
			// physical row, not a constant or the nested declaration.
			{"multiplicative_physical_plus_one_flip", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by a * (case when b = 0 then 1 else -1 end) * (select max(v) from k148x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
			{"multiplicative_two_depth", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 0 as z) (with k147x as (select 1 as v) select a from x)) order by a * (case when b = 0 then 1 else -1 end) * (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{1}},
			{"additive_two_depth", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 0 as z) (with k147x as (select 1 as v) select a from x)) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
			{"genuinely_correlated_scalar_keeps_outer_owner", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(kk.v) from r6095_sort_db.k147x kk where kk.v = o.z) limit 2) limit 1) as a from (select 0 as b, -1 as z) o", []int{2}},
			{"no_nested_with_adoption_unchanged", "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
		}
		for _, c := range shapes {
			conn, cerr := db.Conn(rt)
			require.NoError(t, cerr)
			defer conn.Close()
			_, err = conn.ExecContext(rt, "use r6095_sort_db")
			require.NoError(t, err)
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			rows, qerr := conn.QueryContext(qctx, c.sql)
			require.NoError(t, qerr, "shape %q must plan and run", c.name)
			defer rows.Close()
			defer qc()
			cols, cerr2 := rows.Columns()
			require.NoError(t, cerr2)
			require.Equal(t, []string{"a"}, cols, "shape %q keeps exactly the one authored output column", c.name)
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, c.expected, got, "shape %q", c.name)
		}
	})
}

func TestReview6100568489UsingAndCteOutputs(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_end_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_end_db")
		for _, ddl := range []string{
			"create table if not exists r6095_end_db.e1 (id int, `end` int)",
			"create table if not exists r6095_end_db.e2 (`end` int, z int)",
			"insert into r6095_end_db.e1 values (1, 10), (2, 5)",
			"insert into r6095_end_db.e2 values (5, 100), (10, 200)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		type expect struct {
			cols []string
			rows []int
		}
		shapes := []struct {
			name string
			sql  string
			want expect
		}{
			{"using_bare_end_join", "select e1.id from e1 join e2 using (end) order by e1.id", expect{[]string{"id"}, []int{1, 2}}},
			{"using_quoted_end_join", "select e1.id from e1 join e2 using (`end`) order by e1.id", expect{[]string{"id"}, []int{1, 2}}},
			{"cte_bare_end_output", "with q(end) as (select 7) select end from q", expect{[]string{"end"}, []int{7}}},
			{"cte_quoted_end_output", "with q(`end`) as (select 7) select `end` from q", expect{[]string{"end"}, []int{7}}},
			{"cte_bare_end_multi_output_order", "with q(id, end) as (select 1, 7 union all select 2, 3) select end from q order by id desc limit 1", expect{[]string{"end"}, []int{3}}},
		}
		for _, c := range shapes {
			conn, cerr := db.Conn(rt)
			require.NoError(t, cerr)
			defer conn.Close()
			_, err = conn.ExecContext(rt, "use r6095_end_db")
			require.NoError(t, err)
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			rows, qerr := conn.QueryContext(qctx, c.sql)
			require.NoError(t, qerr, "shape %q must plan and run: the bare END reads exactly like its quoted twin", c.name)
			defer rows.Close()
			defer qc()
			cols, cerr2 := rows.Columns()
			require.NoError(t, cerr2)
			require.Equal(t, c.want.cols, cols, "shape %q result shape", c.name)
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, c.want.rows, got, "shape %q rows", c.name)
		}
	})
}

func TestReview6100568489StoredViewReopenRegression(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.vtab (id int, a int, b int)",
			"insert into r6095_sort_db.vtab values (1, 1, 2), (2, 2, 1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		runQ := func(conn *sql.Conn, sqlText string) ([]int, []string, error) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			if qerr != nil {
				return nil, nil, qerr
			}
			defer rows.Close()
			cols, _ := rows.Columns()
			var got []int
			for rows.Next() {
				var v int
				if serr := rows.Scan(&v); serr != nil {
					return nil, nil, serr
				}
				got = append(got, v)
			}
			return got, cols, rows.Err()
		}
		persisted := func(conn *sql.Conn, view string) string {
			prow, perr := conn.QueryContext(rt, "show create view "+view)
			require.NoError(t, perr, "show create view %s", view)
			defer prow.Close()
			dest := make([]sql.RawBytes, 4)
			require.True(t, prow.Next(), "show create view %s returns a row", view)
			require.NoError(t, prow.Scan(&dest[0], &dest[1], &dest[2], &dest[3]))
			require.NoError(t, prow.Err(), "show create view %s rows", view)
			return string(dest[1])
		}
		// The exact region from the review's server trace.
		region := "((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from (select * from x) d) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		_, _ = conn.ExecContext(rt, "use r6095_sort_db")
		rows, cols, e1 := runQ(conn, "select "+region)
		require.NoError(t, e1, "direct region plans and runs")
		require.Equal(t, []string{"a"}, cols)
		require.Equal(t, []int{2}, rows, "direct row keeps the authored local sort binding")
		_, err = conn.ExecContext(rt, "create or replace view r6095_sort_db.vg6100568489 as select "+region)
		require.NoError(t, err, "CREATE VIEW binds the composed pagination without panic")
		vgPersisted := persisted(conn, "r6095_sort_db.vg6100568489")
		// Neither the carried plumbing projection nor a dangling synthetic
		// pagination alias may serialize into the stored definition.
		require.NotContains(t, vgPersisted, "ordinary_cte_page", "no synthetic pagination alias persists")
		require.NotContains(t, vgPersisted, "d`.`b", "no carried projection slot persists")
		conn.Close()
		// The reopen must run on a fresh connection: headings exactly [a]
		// and the same row as the direct composition.
		reopenConn, rerr := db.Conn(rt)
		require.NoError(t, rerr)
		rows2, cols2, e2 := runQ(reopenConn, "select * from r6095_sort_db.vg6100568489")
		require.NoError(t, e2, "stored view reopens without the 20301 arity failure")
		require.Equal(t, []string{"a"}, cols2, "stored view keeps exactly the authored output")
		require.Equal(t, []int{2}, rows2, "stored view row equals the direct composed row")
		_, _ = reopenConn.ExecContext(rt, "use r6095_sort_db")
		// The star-backed variant over the real base relation: the released
		// definition must keep its frozen shape and row through a supported
		// ADD COLUMN on the base.
		vsBody := "(((with k147x as (select 1 as v) select a from (select * from r6095_sort_db.vtab) d) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		_, err = reopenConn.ExecContext(rt, "create or replace view r6095_sort_db.vs6100568489 as select "+vsBody)
		require.NoError(t, err)
		vsPreRows, vsPreCols, e3 := runQ(reopenConn, "select * from r6095_sort_db.vs6100568489")
		require.NoError(t, e3)
		require.Equal(t, []string{"a"}, vsPreCols)
		// Review 6102072944 converged the two findings here: the carry now
		// REACHES this shape's authored terminal (the own-limit fix stopped
		// the composed star carrier from shadowing it), and finding 1's own
		// rule - a star-defined source contributes the columns its actual
		// owner exports - makes the derived (select * from vtab) genuinely
		// supply b, so the authored local binding replaces the prior
		// outer-bound answer that the accidental carrier decline produced.
		require.Equal(t, []int{2}, vsPreRows, "the star-derived terminal's authored local b carries through the composition")
		vsPersistedPre := persisted(reopenConn, "r6095_sort_db.vs6100568489")
		require.NotContains(t, vsPersistedPre, "ordinary_cte_page", "no synthetic pagination alias persists")
		_, err = reopenConn.ExecContext(rt, "alter table r6095_sort_db.vtab add column w int")
		require.NoError(t, err)
		_, _ = reopenConn.ExecContext(rt, "update r6095_sort_db.vtab set w = id")
		growth, _, e4 := runQ(reopenConn, "select w from r6095_sort_db.vtab order by id")
		require.NoError(t, e4)
		require.Equal(t, []int{1, 2}, growth, "base relation grew through the supported ADD COLUMN")
		vsPostRows, vsPostCols, e5 := runQ(reopenConn, "select * from r6095_sort_db.vs6100568489")
		require.NoError(t, e5)
		require.Equal(t, []string{"a"}, vsPostCols)
		require.Equal(t, vsPreRows, vsPostRows, "frozen view shape and row survive the base growth")
		vsPersistedPost := persisted(reopenConn, "r6095_sort_db.vs6100568489")
		require.Equal(t, vsPersistedPre, vsPersistedPost, "released definition text is stable through growth")
		// The same-route shadowed physical source sign flip: the physical
		// k147x row mutated in place, the collision and every name held.
		mult := "select ((with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with k147x as (select 1 as v) select a from x) order by a * (case when b = 0 then 1 else -1 end) * (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		f1, fc1, ef1 := runQ(reopenConn, mult)
		require.NoError(t, ef1)
		require.Equal(t, []string{"a"}, fc1)
		require.Equal(t, []int{1}, f1, "physical v=-1 selects the authored first row")
		_, err = reopenConn.ExecContext(rt, "update r6095_sort_db.k147x set v = 1")
		require.NoError(t, err)
		f2, _, ef2 := runQ(reopenConn, mult)
		require.NoError(t, ef2)
		require.Equal(t, []int{2}, f2, "flipping the physical source flips the selected row")
		_, err = reopenConn.ExecContext(rt, "update r6095_sort_db.k147x set v = -1")
		require.NoError(t, err)
		f3, _, ef3 := runQ(reopenConn, mult)
		require.NoError(t, ef3)
		require.Equal(t, []int{1}, f3, "restoring the physical source restores the row for later tests")
		reopenConn.Close()
	})
}

func TestReview6100568489FromReferencedOwnershipControls(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := "dump:111@tcp(127.0.0.1:%d)/?multiStatements=true"
		db, err := sql.Open("mysql", fmt.Sprintf(dsn, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.vtab (id int, a int, b int)",
			"insert into r6095_sort_db.vtab values (1, 1, 2), (2, 2, 1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, _ = conn.ExecContext(rt, "use r6095_sort_db")
		runQ := func(c2 *sql.Conn, sqlText string) ([]int, error) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := c2.QueryContext(qctx, sqlText)
			if qerr != nil {
				return nil, qerr
			}
			defer rows.Close()
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			return got, rows.Err()
		}
		mk := func(body, key, o string) string {
			return "select ((with x as (" + body + ") (with k147x as (select 1 as v) select a from x) order by " + key + " limit 2) limit 1) as a from " + o
		}
		// The carry's proven-local proof binds ONLY through the terminal's
		// actual bound FROM: a bare-column selected relation carries, an
		// explicitly declared CTE column list carries, the FIRST union arm
		// alone defines outputs, an unreferenced declaration contributes
		// nothing, and a genuinely outer name keeps its outer owner.
		shapes := []struct {
			name     string
			sql      string
			expected []int
		}{
			{"classic_union", mk("select 1 as a, 2 as bb union all select 2 as a, 1 as bb", "(case when bb = 0 then a else -a end) + (select max(v) from k147x)", "(select 0 as bb) o"), []int{2}},
			{"bare_cols_now_carried", mk("select a, b from vtab", "(case when b = 0 then a else -a end) + (select max(v) from k147x)", "(select 0 as b) o"), []int{2}},
			{"alias_twin_carries", mk("select id as a, id as b from vtab", "(case when b = 0 then a else -a end) + (select max(v) from k147x)", "(select 0 as b) o"), []int{2}},
			{"left_arm_provides", mk("select 1 as a, 0 as bb union all select 2 as a, 9 as q2", "(case when bb = 0 then a else -a end) + (select max(v) from k147x)", "(select 0 as bb) o"), []int{2}},
			{"right_arm_never_widens", mk("select 1 as a, 0 as bb union all select 2 as a, 9 as q2", "(case when q2 = 0 then a else -a end) + (select max(v) from k147x)", "(select 0 as q2) o"), []int{1}},
			{"unreferenced_with_not_harvested", "select ((with x as (select 1 as a, 2 as w union all select 2 as a, 1 as w), zcte as (select 0 as z) (with k147x as (select 1 as v) select a from x) order by (case when z = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 9 as z) o", []int{2}},
			{"declared_cte_cols_honored", "select ((with x(fid, sec) as (select 1, 2 union all select 2, 1) (with k147x as (select 1 as v) select fid as a from x) order by (case when sec = 0 then fid else -fid end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as sec) o", []int{2}},
		}
		for _, c := range shapes {
			got, e := runQ(conn, c.sql)
			require.NoError(t, e, "shape %q runs", c.name)
			require.Equal(t, c.expected, got, "shape %q rows", c.name)
		}
		// The stored composition of the mixed fallback with a nested star
		// inside the ORDER subquery must freeze the star at creation, carry
		// no synthetic pagination alias, and survive the base's growth on
		// a genuinely new connection (a distinct CONNECTION_ID).
		starBody := "(((with k147x as (select 1 as v) select a from (select a, b from r6095_sort_db.vtab) t) order by (case when b = 0 then a else -a end) + (select max(id) from (select * from r6095_sort_db.vtab) dd) limit 2) limit 1) as a from (select 0 as b) o"
		_, err = conn.ExecContext(rt, "create or replace view r6095_sort_db.vs6100568489star as select "+starBody)
		require.NoError(t, err, "the star-backed view creates")
		var origID, freshID string
		require.NoError(t, conn.QueryRowContext(rt, "select connection_id()").Scan(&origID))
		db2, oerr := sql.Open("mysql", fmt.Sprintf(dsn, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, oerr)
		defer db2.Close()
		fresh, ferr := db2.Conn(rt)
		require.NoError(t, ferr)
		defer fresh.Close()
		require.NoError(t, fresh.QueryRowContext(rt, "select connection_id()").Scan(&freshID))
		require.NotEqual(t, origID, freshID, "the reopen proof runs on a physically new connection")
		pre, e2 := runQ(fresh, "select * from r6095_sort_db.vs6100568489star")
		require.NoError(t, e2, "the star-backed view reopens")
		require.Equal(t, []int{2}, pre)
		// The SHOW CREATE rows close inside the helper's lexical scope, so
		// no result remains open when the ALTER runs on the same connection.
		readPersisted := func(view string) string {
			prow, perr := fresh.QueryContext(rt, "show create view "+view)
			require.NoError(t, perr)
			defer prow.Close()
			dest := make([]sql.RawBytes, 4)
			require.True(t, prow.Next())
			require.NoError(t, prow.Scan(&dest[0], &dest[1], &dest[2], &dest[3]))
			require.NoError(t, prow.Err())
			return string(dest[1])
		}
		persisted := readPersisted("r6095_sort_db.vs6100568489star")
		require.NotContains(t, persisted, "ordinary_cte_page", "no synthetic pagination alias persists")
		require.Contains(t, persisted, "max(id)", "the frozen nested-ORDER star keeps its captured reference")
		require.NotContains(t, persisted, "select *", "the nested ORDER star is frozen to explicit columns at creation")
		_, err = fresh.ExecContext(rt, "alter table r6095_sort_db.vtab add column w int")
		require.NoError(t, err)
		_, _ = fresh.ExecContext(rt, "update r6095_sort_db.vtab set w = id")
		var grewID int
		require.NoError(t, fresh.QueryRowContext(rt, "select id from r6095_sort_db.vtab where w = 2").Scan(&grewID), "the growth readback runs")
		require.Equal(t, 2, grewID, "the base relation grew through the supported ADD COLUMN")
		post, e3 := runQ(fresh, "select * from r6095_sort_db.vs6100568489star")
		require.NoError(t, e3)
		require.Equal(t, []int{2}, post, "the frozen view row survives the base growth")
	})
}

func TestReview6100568489OwnershipBoundariesAndDeepFreeze(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		dsn := "dump:111@tcp(127.0.0.1:%d)/?multiStatements=true"
		db, err := sql.Open("mysql", fmt.Sprintf(dsn, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.vtab (id int, a int, b int)",
			"insert into r6095_sort_db.vtab values (1, 1, 2), (2, 2, 1)",
			"create table if not exists r6095_sort_db.x (a int, cc int)",
			"insert into r6095_sort_db.x values (1, 5), (2, 9)",
			"create table if not exists r6095_sort_db.nocc (a int)",
			"insert into r6095_sort_db.nocc values (1), (2)",
			"create table if not exists r6095_sort_db.pgtab (a int, pv int)",
			"insert into r6095_sort_db.pgtab values (1, 1), (2, 9)",
			"create table if not exists r6095_sort_db.pgx (a int, zz int)",
			"insert into r6095_sort_db.pgx values (1, 0), (2, 5)",
			"create table if not exists r6095_sort_db.pgy (a int, qv int)",
			"insert into r6095_sort_db.pgy values (1, 7), (2, 8)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, _ = conn.ExecContext(rt, "use r6095_sort_db")
		runQ := func(c2 *sql.Conn, sqlText string) ([]int, []string, error) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := c2.QueryContext(qctx, sqlText)
			if qerr != nil {
				return nil, nil, qerr
			}
			defer rows.Close()
			cols, _ := rows.Columns()
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			return got, cols, rows.Err()
		}
		shapes := []struct {
			name     string
			sql      string
			expected []int
		}{
			// A starred derived projection still declares its explicit
			// sibling outputs: SELECT *, 2 AS b carries both.
			{"star_explicit_enclosing", "select ((with x as (select 1 as a union all select 2 as a) (with k147x as (select 1 as v) select a from (select *, 2 as b from x) d) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o", []int{2}},
			{"star_explicit_no_enclosing", "select ((with x as (select 1 as a union all select 2 as a) (with k147x as (select 1 as v) select a from (select *, 2 as b from x) d) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a", []int{2}},
			// A schema-qualified physical supplies its OWN cataloged
			// cc (5/9, live or snapshot-visible through the terminal's
			// effective scope): the local answer [2] agrees with the
			// flattened and adoption-route controls.
			{"schema_qualified_physical_local", "select ((with x as (select 3 as a, 0 as cc) (with k147x as (select 1 as v) select a from r6095_sort_db.x) order by (case when cc = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as cc) o", []int{2}},
			{"schema_qualified_flat_control", "select a from r6095_sort_db.x order by (case when cc = 0 then a else -a end) + (select max(v) from r6095_sort_db.k147x) limit 1", []int{2}},
			{"schema_qualified_no_outer", "select ((with x as (select 3 as a, 0 as cc) (with k147x as (select 1 as v) select a from r6095_sort_db.x) order by (case when cc = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a", []int{2}},
			{"qualified_negative_outer_zero", "select ((with x as (select 5 as a, 0 as cc) (with k147x as (select 1 as v) select a from r6095_sort_db.nocc) order by (case when cc = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as cc) o", []int{1}},
			{"qualified_negative_outer_seven", "select ((with x as (select 5 as a, 0 as cc) (with k147x as (select 1 as v) select a from r6095_sort_db.nocc) order by (case when cc = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 7 as cc) o", []int{2}},
			{"unqualified_physical_local", "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from pgtab) order by (case when pv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as pv) o", []int{2}},
			{"unqualified_physical_no_outer", "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from pgtab) order by (case when pv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a", []int{2}},
			{"join_star_local_zz", "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from (select pgx.* from pgx join pgy on pgx.a = pgy.a) d) order by (case when zz = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as zz) o", []int{2}},
			{"join_star_not_imported_qv", "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from (select pgx.* from pgx join pgy on pgx.a = pgy.a) d) order by (case when qv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as qv) o", []int{1}},
			{"join_star_explicit_sibling_qv", "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from (select pgx.*, pgy.qv as qv from pgx join pgy on pgx.a = pgy.a) d) order by (case when qv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as qv) o", []int{2}},
			// An explicit derived alias column list is the declared output
			// contract: pa rides out of the renamed physical projection.
			{"alias_cols_three_level", "select ((with x as (select 1 as a) (with k147x as (select 1 as v) select pb from (select * from r6095_sort_db.vtab) d(pa, pb, pc)) order by (case when pa = 0 then pb else -pb end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as pa) o", []int{2}},
		}
		for _, c := range shapes {
			got, _, e := runQ(conn, c.sql)
			require.NoError(t, e, "shape %q runs", c.name)
			require.Equal(t, c.expected, got, "shape %q rows", c.name)
		}
		// The absent nonprojected field keeps its typed unknown-column
		// rejection in the same two-holder geometry.
		_, _, eAbs := runQ(conn, "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from (select pgx.* from pgx join pgy on pgx.a = pgy.a) d) order by (case when qv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a")
		require.Error(t, eAbs, "an absent nonprojected sort field is rejected")
		require.Contains(t, eAbs.Error(), "1054", "the rejection is the typed unknown-column error")
		// The deep ORDER-condition star: BOTH stars inside the ORDER's
		// scalar subquery - one FROM-level, one inside a WHERE condition -
		// freeze at creation, reopen on a genuinely new connection with the
		// exact authored heading, and survive base growth with the stored
		// definition unchanged.
		deepBody := "(((with k147x as (select 1 as v) select a from (select a, b from r6095_sort_db.vtab) t) order by (case when b = 0 then a else -a end) + (select max(id) from (select * from r6095_sort_db.vtab) dd where id >= (select min(id) from (select * from r6095_sort_db.vtab) ee)) limit 2) limit 1) as a from (select 0 as b) o"
		_, err = conn.ExecContext(rt, "create or replace view r6095_sort_db.vs6100568489deep as select "+deepBody)
		require.NoError(t, err, "the deep-star view creates")
		var origID, freshID string
		require.NoError(t, conn.QueryRowContext(rt, "select connection_id()").Scan(&origID))
		require.NoError(t, conn.Close())
		db2, oerr := sql.Open("mysql", fmt.Sprintf(dsn, cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, oerr)
		defer db2.Close()
		fresh, ferr := db2.Conn(rt)
		require.NoError(t, ferr)
		defer fresh.Close()
		require.NoError(t, fresh.QueryRowContext(rt, "select connection_id()").Scan(&freshID))
		require.NotEqual(t, origID, freshID, "the reopen proof runs on a physically new connection")
		preRows, preCols, e2 := runQ(fresh, "select * from r6095_sort_db.vs6100568489deep")
		require.NoError(t, e2, "the deep-star view reopens")
		require.Equal(t, []string{"a"}, preCols, "the deep-star view keeps exactly the authored heading")
		require.Equal(t, []int{2}, preRows)
		readPersisted := func(view string) string {
			prow, perr := fresh.QueryContext(rt, "show create view "+view)
			require.NoError(t, perr)
			defer prow.Close()
			dest := make([]sql.RawBytes, 4)
			require.True(t, prow.Next())
			require.NoError(t, prow.Scan(&dest[0], &dest[1], &dest[2], &dest[3]))
			require.NoError(t, prow.Err())
			return string(dest[1])
		}
		preText := readPersisted("r6095_sort_db.vs6100568489deep")
		require.NotContains(t, preText, "ordinary_cte_page", "no synthetic pagination alias persists")
		require.NotContains(t, preText, "select *", "both ORDER-subquery stars freeze to explicit columns")
		require.Contains(t, preText, "min(id)", "the WHERE-condition star's reference survives the freeze")
		_, err = fresh.ExecContext(rt, "alter table r6095_sort_db.vtab add column w int")
		require.NoError(t, err)
		_, _ = fresh.ExecContext(rt, "update r6095_sort_db.vtab set w = id")
		var grewID int
		require.NoError(t, fresh.QueryRowContext(rt, "select id from r6095_sort_db.vtab where w = 2").Scan(&grewID), "the growth readback runs")
		require.Equal(t, 2, grewID, "the base relation grew through the supported ADD COLUMN")
		postRows, postCols, e3 := runQ(fresh, "select * from r6095_sort_db.vs6100568489deep")
		require.NoError(t, e3)
		require.Equal(t, []string{"a"}, postCols)
		require.Equal(t, []int{2}, postRows, "the frozen deep-star row survives the base growth")
		require.Equal(t, preText, readPersisted("r6095_sort_db.vs6100568489deep"), "the released definition text is stable through growth")
	})
}

// Review 6100568489: the named-snapshot AT references keep BOTH directions of
// the current-vs-historical column question under the SAME mixed fallback -
// the effective scope the terminal FROM bind resolves is the one the carry's
// catalog proof consults, on a maintained two-holder fixture.
func TestReview6100568489NamedSnapshotCarryDirections(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.snaptab (a int, cc int)",
			"insert into r6095_sort_db.snaptab values (1, 5), (2, 9)",
			"create table if not exists r6095_sort_db.snaptab2 (a int)",
			"insert into r6095_sort_db.snaptab2 values (1), (2)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		_, err = db.ExecContext(rt, "create snapshot s6095fwd for account")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop snapshot if exists s6095fwd")
		_, err = db.ExecContext(rt, "alter table r6095_sort_db.snaptab drop column cc")
		require.NoError(t, err)
		_, err = db.ExecContext(rt, "create snapshot s6095rev for account")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop snapshot if exists s6095rev")
		_, err = db.ExecContext(rt, "alter table r6095_sort_db.snaptab2 add column cc int")
		require.NoError(t, err)
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr, "the pinned session connects to the floor database")
		up5, uerr5 := conn.ExecContext(rt, "update r6095_sort_db.snaptab2 set cc = 5 where a = 1")
		require.NoError(t, uerr5, "the reverse update assigns the authored 5")
		n5, rerr5 := up5.RowsAffected()
		require.NoError(t, rerr5, "the reverse update reports its affected rows")
		require.EqualValues(t, 1, n5, "the reverse update touches the seeded row")
		up9, uerr9 := conn.ExecContext(rt, "update r6095_sort_db.snaptab2 set cc = 9 where a = 2")
		require.NoError(t, uerr9, "the reverse update assigns the authored 9")
		n9, rerr9 := up9.RowsAffected()
		require.NoError(t, rerr9, "the reverse update reports its affected rows")
		require.EqualValues(t, 1, n9, "the reverse update touches the seeded row")
		// The same pinned connection reads both values back: the live pair
		// 5/9 is what the reverse expectation keys on - never a NULL or an
		// unset default left behind by a silently skipped update.
		var ccA, ccB int
		require.NoError(t, conn.QueryRowContext(rt, "select cc from r6095_sort_db.snaptab2 where a = 1").Scan(&ccA), "the pinned connection reads cc back")
		require.Equal(t, 5, ccA, "the reverse live row carries the authored 5")
		require.NoError(t, conn.QueryRowContext(rt, "select cc from r6095_sort_db.snaptab2 where a = 2").Scan(&ccB), "the pinned connection reads cc back")
		require.Equal(t, 9, ccB, "the reverse live row carries the authored 9")
		pre := "select ((with x as (select 9 as q) (with k147x as (select 1 as v) "
		key := func(f string) string {
			return "(case when " + f + " = 0 then a else -a end) + (select max(v) from k147x)"
		}
		runQ := func(sqlText string) ([]int, error) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			if qerr != nil {
				return nil, qerr
			}
			defer rows.Close()
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			return got, rows.Err()
		}
		// FORWARD: cc exists only in the named snapshot (dropped live), so
		// only the snapshot-visible copy is a local sort column.
		fwdSnap, e1 := runQ(pre + "select a from r6095_sort_db.snaptab {SNAPSHOT = 's6095fwd'}) order by " + key("cc") + " limit 2) limit 1) as a from (select 0 as cc) o")
		require.NoError(t, e1, "the forward snapshot reference runs")
		require.Equal(t, []int{2}, fwdSnap, "the snapshot-only cc keys the order locally")
		fwdLive, e2 := runQ(pre + "select a from r6095_sort_db.snaptab) order by " + key("cc") + " limit 2) limit 1) as a from (select 0 as cc) o")
		require.NoError(t, e2, "the live twin without the hint runs")
		require.Equal(t, []int{1}, fwdLive, "the live table lost cc, so the outer cc wins")
		// REVERSE: the snapshot excludes cc while live has it - the live-only
		// column must NOT ride the snapshot reference.
		revSnap, e3 := runQ(pre + "select a from r6095_sort_db.snaptab2 {SNAPSHOT = 's6095rev'}) order by " + key("cc") + " limit 2) limit 1) as a from (select 0 as cc) o")
		require.NoError(t, e3, "the reverse snapshot reference runs")
		require.Equal(t, []int{1}, revSnap, "the snapshot-excluded cc stays outer")
		revLive, e4 := runQ(pre + "select a from r6095_sort_db.snaptab2) order by " + key("cc") + " limit 2) limit 1) as a from (select 0 as cc) o")
		require.NoError(t, e4, "the live twin runs")
		require.Equal(t, []int{2}, revLive, "the live cc keys the order locally")
		// The absent flat control keeps its typed unknown-column rejection
		// through the real binder - the visibility error is never bypassed.
		var flatErr error
		if _, flatErr = runQ("select a from r6095_sort_db.snaptab2 {SNAPSHOT = 's6095rev'} order by " + key("cc") + " limit 1"); flatErr == nil {
			t.Fatalf("the snapshot-excluded flat control must reject cc")
		} else {
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, flatErr, &mysqlErr, "the rejection is the driver's typed error")
			require.Equal(t, uint16(1054), mysqlErr.Number, "the flat control keeps the typed unknown-column rejection")
			require.Contains(t, mysqlErr.Message, "cc", "the missing column is named in the message")
		}
		// The fixed-name account snapshots drop synchronously BEFORE the
		// fixture release and their removal is read back, so a bounded
		// same-instance repeat never inherits residue.
		_, err = db.ExecContext(rt, "drop snapshot if exists s6095fwd")
		require.NoError(t, err, "the forward snapshot drops before release")
		_, err = db.ExecContext(rt, "drop snapshot if exists s6095rev")
		require.NoError(t, err, "the reverse snapshot drops before release")
		var snapCount int
		require.NoError(t, db.QueryRowContext(rt, "select count(*) from mo_catalog.mo_snapshots where sname in ('s6095fwd', 's6095rev')").Scan(&snapCount))
		require.Zero(t, snapCount, "both fixed-name account snapshots are gone")
	})
}

// Review 6100568489: a published view's subscriber reopen keeps the carried
// sort column: the proof consults the effective sub-bind namespace (the routed
// default database plus the active subscription window the real FROM bind
// uses), never the subscriber's session default - a same-spelling homonym in
// the session's own database with a DISTINCT column list cannot steal the
// binding.
func TestReview6100568489PublishedViewSubscriberCarry(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		sys, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer sys.Close()
		// Fresh-instance safety plus per-acquired-account synchronous cleanup
		// the cluster's own connection: partial acquisition stays covered, and
		// the readback below proves removal while the fixture pools are open.
		for _, acct := range []string{"pub6095acc", "sub6095acc"} {
			_, err = sys.ExecContext(rt, "drop account if exists "+acct)
			require.NoError(t, err)
		}
		_, err = sys.ExecContext(rt, "create account pub6095acc admin_name = 'root' identified by '111'")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop account if exists pub6095acc")
		_, err = sys.ExecContext(rt, "create account sub6095acc admin_name = 'root' identified by '111'")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop account if exists sub6095acc")
		pub, err := sql.Open("mysql", fmt.Sprintf("pub6095acc#root#accountadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer pub.Close()
		sub, err := sql.Open("mysql", fmt.Sprintf("sub6095acc#root#accountadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer sub.Close()
		// Both sides pin ONE connection, so the session USE rides the very
		// connection the reopen queries use.
		// The assertions ride a scoped closure: each pinned connection is
		// deferred-closed the moment the closure returns, so any failed
		// acquisition or assertion still returns the pin, and the pins are
		// always back in the pool BEFORE the explicit account drops and the
		// cleanup readbacks below.
		reopens := func() {
			pubConn, err := pub.Conn(rt)
			require.NoError(t, err)
			defer pubConn.Close()
			subConn, err := sub.Conn(rt)
			require.NoError(t, err)
			defer subConn.Close()
			unqBody := "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from ptab) order by (case when pv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as pv) o"
			qualBody := "select ((with x as (select 9 as q) (with k147x as (select 1 as v) select a from pub6095db.ptab) order by (case when pv = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as pv) o"
			for _, ddl := range []string{
				"create database pub6095db",
				"create table pub6095db.ptab (a int, pv int)",
				"insert into pub6095db.ptab values (1, 1), (2, 9)",
				"create table pub6095db.k147x (v int)",
				"insert into pub6095db.k147x values (-1)",
				"create publication pub6095pub database pub6095db account sub6095acc",
				"use pub6095db",
				"create or replace view v6095u as " + unqBody,
				"create or replace view v6095q as " + qualBody,
			} {
				_, err = pubConn.ExecContext(rt, ddl)
				require.NoError(t, err)
			}
			// The stored qualified body keeps the publisher qualifier.
			// QueryRow drains the single SHOW CREATE row before the same pinned
			// publisher connection is reused, so no rows remain open across it.
			var showName, showBody, showCharset, showCollation string
			require.NoError(t, pubConn.QueryRowContext(rt, "show create view pub6095db.v6095q").Scan(&showName, &showBody, &showCharset, &showCollation), "the qualified view shows its stored body")
			require.Contains(t, showBody, "pub6095db.ptab", "the persisted body keeps the publisher qualifier")
			// The subscriber holds a LOCAL same-spelling pub6095db whose ptab has
			// ONLY a - the sharper homonym: resolving the publisher spelling in
			// the subscriber catalog would lose pv exactly as the wrong owner.
			for _, ddl := range []string{
				"drop database if exists sub6095db",
				"drop database if exists pub6095db",
				"create database sub6095db from pub6095acc publication pub6095pub",
				"create database pub6095db",
				"create table pub6095db.ptab (a int)",
				"insert into pub6095db.ptab values (1), (2)",
				"create table pub6095db.k147x (v int)",
				"insert into pub6095db.k147x values (7)",
			} {
				_, err = subConn.ExecContext(rt, ddl)
				require.NoError(t, err)
			}
			runQ := func(c2 *sql.Conn, sqlText string) ([]int, error) {
				qctx, qc := context.WithTimeout(rt, 20*time.Second)
				defer qc()
				rows, qerr := c2.QueryContext(qctx, sqlText)
				if qerr != nil {
					return nil, qerr
				}
				defer rows.Close()
				var got []int
				for rows.Next() {
					var v int
					require.NoError(t, rows.Scan(&v))
					got = append(got, v)
				}
				return got, rows.Err()
			}
			pubRows, e1 := runQ(pubConn, "select * from pub6095db.v6095q")
			require.NoError(t, e1, "the publisher's own qualified view reads")
			require.Equal(t, []int{2}, pubRows)
			_, err = subConn.ExecContext(rt, "use pub6095db")
			require.NoError(t, err, "the subscriber session pins the same-spelling local database")
			unqRows, e2 := runQ(subConn, "select * from sub6095db.v6095u")
			require.NoError(t, e2, "the unqualified control reopens beside the homonym")
			require.Equal(t, []int{2}, unqRows, "the unqualified stored reference keeps the publisher's pv")
			qualRows, e3 := runQ(subConn, "select * from sub6095db.v6095q")
			require.NoError(t, e3, "the qualified published view reopens on the pinned connection")
			require.Equal(t, []int{2}, qualRows, "the same-spelling local homonym cannot steal the carried binding")
			_, err = subConn.ExecContext(rt, "drop database pub6095db")
			require.NoError(t, err, "the absent-db contrast drops the local homonym")
			absRows, e4 := runQ(subConn, "select * from sub6095db.v6095q")
			require.NoError(t, e4, "the qualified published view reopens without the local spelling")
			require.Equal(t, []int{2}, absRows, "the absent-db contrast keeps the publisher's pv")
		}
		reopens()
		// Accounts drop synchronously while the pools are open, and their
		// removal is read back for a bounded same-instance repeat.
		_, err = sys.ExecContext(rt, "drop account if exists sub6095acc")
		require.NoError(t, err, "the subscriber account drops before release")
		_, err = sys.ExecContext(rt, "drop account if exists pub6095acc")
		require.NoError(t, err, "the publisher account drops before release")
		var acctCount int
		require.NoError(t, sys.QueryRowContext(rt, "select count(*) from mo_catalog.mo_account where account_name in ('pub6095acc', 'sub6095acc')").Scan(&acctCount))
		require.Zero(t, acctCount, "both accounts are gone before release")
	})
}

// Review 6102072944 (finding 1): the star-defined CTE subject keeps its
// locally bound sort column. WITH x AS (SELECT * FROM (...t)) exports the
// columns its actual source exports - the carrier consults the same derived
// resolution the terminal FROM uses - so the authored local b both exists
// for the order and never leaks: the answer stays the authored 2 with o.b=0
// enclosing, stays 2 with NO enclosing b at all, and the row-dependent
// multiplicative discriminator flips to the authored-local answer (which
// proves the binding identity beyond an additive constant). The qualified
// outer control keeps its genuine correlation exactly.
func TestReview6102072944StarCarriedCTEOutput(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"delete from r6095_sort_db.k147x",
			"insert into r6095_sort_db.k147x values (-1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr, "the pinned session selects the fixture database")
		runQ := func(sqlText string) ([]int, []string) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			require.NoError(t, qerr, "the authored shape must bind")
			defer rows.Close()
			headings, herr := rows.Columns()
			require.NoError(t, herr)
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			return got, headings
		}
		base := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) %s (select max(v) from k147x) limit 2) limit 1) as a %s"
		rows, headings := runQ(fmt.Sprintf(base, "+", "from (select 0 as b) o"))
		require.Equal(t, []int{2}, rows, "the enclosing o.b must not steal the authored local b")
		require.Equal(t, []string{"a"}, headings, "the carried sort input never broadens the projection")
		rows, headings = runQ(fmt.Sprintf(base, "+", ""))
		require.Equal(t, []int{2}, rows, "with no enclosing b at all the authored local b still sorts")
		require.Equal(t, []string{"a"}, headings)
		rows, headings = runQ(fmt.Sprintf(base, "*", "from (select 0 as b) o"))
		require.Equal(t, []int{1}, rows, "the row-dependent multiplicative key proves the local binding identity")
		require.Equal(t, []string{"a"}, headings)
		corr := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a from x) order by (case when o.b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(corr)
		require.Equal(t, []int{1}, rows, "the genuinely correlated qualified outer reference keeps its actual outer owner")
		require.Equal(t, []string{"a"}, headings)
	})
}

// Review 6102072944 (findings :7280 and the root's nested-WITH ownership
// concern): the qualified local sort reference survives the synthetic page
// as the SAME owner - x.b binds the authored x across the boundary, an
// enclosing FROM alias x with a different b never steals it, a genuinely
// correlated o.b stays on its actual outer source, and a nested declaration
// body's OWN WITH (y) is the innermost owner for its stars, so x defined via
// (WITH y AS (...) SELECT y.* FROM y) contributes exactly the columns its
// authored source exports - never a same-name physical or enclosing capture.
func TestReview6102072944QualifiedNestedCarry(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"create table if not exists r6095_sort_db.y (v int)",
			"delete from r6095_sort_db.k147x",
			"delete from r6095_sort_db.y",
			"insert into r6095_sort_db.k147x values (-1)",
			"insert into r6095_sort_db.y values (-5)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr, "the pinned session selects the fixture database")
		runQ := func(sqlText string) ([]int, []string) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			require.NoError(t, qerr, "the authored shape must bind")
			defer rows.Close()
			headings, herr := rows.Columns()
			require.NoError(t, herr)
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			return got, headings
		}
		key := "case when %s = 0 then a else -a end"
		base := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a from x) order by (" + key + ") + (select max(v) from k147x) limit 2) limit 1) as a %s"
		rows, headings := runQ(fmt.Sprintf(base, "x.b", "from (select 0 as b) x"))
		require.Equal(t, []int{2}, rows, "the enclosing same-alias x with a different b must not steal the authored local x.b")
		require.Equal(t, []string{"a"}, headings)
		rows, headings = runQ(fmt.Sprintf(base, "x.b", ""))
		require.Equal(t, []int{2}, rows, "with no enclosing x at all the authored local x.b still sorts")
		require.Equal(t, []string{"a"}, headings)
		corr := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a from x) order by (case when o.b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(corr)
		require.Equal(t, []int{1}, rows, "the genuinely correlated qualified outer reference keeps its actual outer owner")
		require.Equal(t, []string{"a"}, headings)
		nested := "select ((with x as (with y as (select 1 as a, 2 as b union all select 2 as a, 1 as b) select y.* from y) (with k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(nested)
		require.Equal(t, []int{2}, rows, "the nested declaration body's own WITH is the innermost star owner, so the authored b carries")
		require.Equal(t, []string{"a"}, headings)
		nestedAlias := "select ((with x as (with y as (select 1 as a, 2 as b union all select 2 as a, 1 as b) select y.a as a, y.b as bb from y) (with k147x as (select 1 as v) select a from x) order by (case when bb = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(nestedAlias)
		require.Equal(t, []int{2}, rows, "the explicit sibling output plus the nested y ownership both ride out of the declaration")
		require.Equal(t, []string{"a"}, headings)
	})
}

// Review 6102072944 (finding :7204 and the root's P2 follow-ups): the exact
// own-limit top-level subject keeps its authored local sort input across the
// capture-declined composition - additive [2,1], the row-dependent physical
// sign flip [1,2]/[2,1], the no-shadow control and a deterministic own-LIMIT
// boundary - and the qualified local sort references keep their identities:
// a pure-qualified order carries, an unused ghost CTE never substitutes for a
// genuinely outer alias, coexisting local members bind their own qualifiers,
// and a projected alias shadowing the bare spelling never merges identities.
func TestReview6102072944OwnLimitQualifiedCarry(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"delete from r6095_sort_db.k147x",
			"insert into r6095_sort_db.k147x values (-1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr, "the pinned session selects the fixture database")
		expectMySQLErr := func(sqlText string, num int) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rowsE, qerr := conn.QueryContext(qctx, sqlText)
			if qerr == nil {
				defer rowsE.Close()
				require.NoError(t, rowsE.Err(), "an unexpectedly successful shape must still surface clean rows")
			}
			require.Error(t, qerr)
			me, okM := qerr.(*mysql.MySQLError)
			require.True(t, okM, "the typed driver error")
			require.EqualValues(t, num, me.Number)
		}

		runQ := func(sqlText string) ([]int, []string) {
			qctx, qc := context.WithTimeout(rt, 20*time.Second)
			defer qc()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			require.NoError(t, qerr, "the authored shape must bind")
			defer rows.Close()
			headings, herr := rows.Columns()
			require.NoError(t, herr)
			var got []int
			for rows.Next() {
				var v int
				require.NoError(t, rows.Scan(&v))
				got = append(got, v)
			}
			require.NoError(t, rows.Err())
			return got, headings
		}
		p3 := "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2"
		rows, headings := runQ("(" + p3 + ") order by b + (select max(v) from k147x)")
		require.Equal(t, []int{2, 1}, rows, "the exact review additive keeps the authored local b")
		require.Equal(t, []string{"a"}, headings)
		rows, headings = runQ("(" + p3 + ") order by b * (select max(v) from k147x)")
		require.Equal(t, []int{1, 2}, rows, "the multiplicative key flips on the physical -1")
		require.Equal(t, []string{"a"}, headings)
		_, derr := conn.ExecContext(rt, "update k147x set v = 1")
		require.NoError(t, derr)
		rows, headings = runQ("(" + p3 + ") order by b * (select max(v) from k147x)")
		require.Equal(t, []int{2, 1}, rows, "the physical +1 flip returns the authored order")
		require.Equal(t, []string{"a"}, headings)
		_, derr = conn.ExecContext(rt, "update k147x set v = -1")
		require.NoError(t, derr)
		p3NoShadow := "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) select a from x limit 2"
		rows, headings = runQ("(" + p3NoShadow + ") order by b + (select max(v) from k147x)")
		require.Equal(t, []int{2, 1}, rows, "without the declared collision the same page composes")
		require.Equal(t, []string{"a"}, headings)
		p3Limit1 := "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 1"
		rows, headings = runQ("(" + p3Limit1 + ") order by b + (select max(v) from k147x)")
		require.Len(t, rows, 1, "the own-LIMIT window keeps exactly one row")
		require.Contains(t, []int{1, 2}, rows[0], "the unordered union window stays membership-stable without a row-order assumption")
		require.Equal(t, []string{"a"}, headings)
		p3Limit0 := "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 0"
		rows, headings = runQ("(" + p3Limit0 + ") order by b + (select max(v) from k147x)")
		require.Empty(t, rows, "the deterministic no-row window composes to no rows")
		require.Equal(t, []string{"a"}, headings)
		singleRow := "with x as (select 5 as a, 7 as b), k147x as (select 1 as v) select a from x limit 1"
		rows, headings = runQ("(" + singleRow + ") order by b + (select max(v) from k147x)")
		require.Equal(t, []int{5}, rows, "the deterministic single-eligible-row window keeps its authored row")
		require.Equal(t, []string{"a"}, headings)
		base := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a from x) order by %s + (select max(v) from k147x) limit 2) limit 1) as a %s"
		rows, headings = runQ(fmt.Sprintf(base, "x.b", "from (select 0 as b) x"))
		require.Equal(t, []int{2}, rows, "a pure-qualified order plus the colliding scalar carries x.b")
		require.Equal(t, []string{"a"}, headings)
		ghost := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with o as (select 0 as b) (with k147x as (select 1 as v) select a from x)) order by (case when o.b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 5 as b) o"
		rows, headings = runQ(ghost)
		require.Equal(t, []int{2}, rows, "the unused ghost CTE never substitutes for the genuine outer alias o")
		require.Equal(t, []string{"a"}, headings)
		xy := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) (with y as (select 1 as a, 1 as b union all select 2 as a, 9 as b) (with k147x as (select 1 as v) select x.a as a from x join y on x.a = y.a) order by y.b + (select max(v) from k147x) limit 2)) order by b + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(xy)
		require.Equal(t, []int{1}, rows, "the coexisting local y.b binds its own qualifier, not the sibling x.b")
		require.Equal(t, []string{"a"}, headings)
		coll := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a as b from x) order by x.b + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(coll)
		require.Equal(t, []int{2}, rows, "a projected alias shadowing the bare spelling never merges identities with x.b")
		require.Equal(t, []string{"a"}, headings)

		// Both ordinary and wrapped pagination must give a top-level output
		// alias precedence through any number of parentheses. The second key
		// is an expression, so it still binds the input column and requires a
		// hidden carry in the wrapper. Opposite a/b order distinguishes them.
		ordinaryAlias := "with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b) select a as b from x order by ((b)), b + (select max(v) from k147x) limit 1"
		rows, headings = runQ(ordinaryAlias)
		require.Equal(t, []int{1}, rows, "ordinary ORDER BY unwraps the top-level alias")
		require.Equal(t, []string{"b"}, headings)
		wrappedAlias := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a as b from x) order by ((b)), b + (select max(v) from k147x) limit 2) limit 1) as b from (select 0 as b) o"
		rows, headings = runQ(wrappedAlias)
		require.Equal(t, []int{1}, rows, "wrapped ORDER BY keeps the ordinary top-level alias precedence")
		require.Equal(t, []string{"b"}, headings)
		q0coll := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t) (with k147x as (select 1 as v) select a as ordinary_carry_q0 from x) order by x.b + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(q0coll)
		require.Equal(t, []int{2}, rows, "the hidden alias selection never collides with an authored projection of the same spelling")
		require.Equal(t, []string{"a"}, headings)
		ordTie := "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2) order by x.b * 0 + (select max(v) from k147x), 1"
		rows, headings = runQ(ordTie)
		require.Equal(t, []int{1, 2}, rows, "a tied first key makes the valid positional 1 the deterministic tie-break, proving the authored position binds")
		require.Equal(t, []string{"a"}, headings)
		ordInvalidSuffix := "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2) order by x.b + (select max(v) from k147x), 2"
		expectMySQLErr(ordInvalidSuffix, 1149)
		ordValid := "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2) order by x.b + (select max(v) from k147x), 1"
		rows, headings = runQ(ordValid)
		require.Equal(t, []int{2, 1}, rows, "a valid positional key keeps the carried x.b and binds the authored ordinal position")
		require.Equal(t, []string{"a"}, headings)
		ordInvalidFirst := "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2) order by 2, x.b + (select max(v) from k147x)"
		expectMySQLErr(ordInvalidFirst, 1149)
		ordDecimal := "(with x as (select 1 as a, 2 as b union all select 2 as a, 1 as b), k147x as (select 1 as v) select a from x limit 2) order by x.b + (select max(v) from k147x), 1.5"
		rows, headings = runQ(ordDecimal)
		require.Equal(t, []int{2, 1}, rows, "a decimal second key stays a constant, never a positional or an over-declined carry")
		require.Equal(t, []string{"a"}, headings)
		reg1Reuse := "select ((with x as (select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t), y as (select 1 as a, 1 as b union all select 2 as a, 9 as b) (with k147x as (select 1 as v) select x.a as ordinary_carry_q0 from x join y on x.a = y.a) order by x.b + (select max(v) from k147x), y.b limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(reg1Reuse)
		require.Equal(t, []int{2}, rows, "two same-stage qualified carries reserve distinct hidden aliases behind an authored same-spelling projection")
		require.Equal(t, []string{"a"}, headings)
		g2inner := "select ((with y as (select 1 as a, 2 as b union all select 2 as a, 1 as b), x as (select * from y) (with y as (select 9 as a), k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o"
		rows, headings = runQ(g2inner)
		require.Equal(t, []int{2}, rows, "the inner consumer's same-name declaration never hides the definition owner's exports")
		require.Equal(t, []string{"a"}, headings)
		g2absent := "select ((with y as (select 1 as a, 2 as b union all select 2 as a, 1 as b), x as (select * from y) (with y as (select 9 as a), k147x as (select 1 as v) select a from x) order by (case when b = 0 then a else -a end) + (select max(v) from k147x) limit 2) limit 1) as a"
		rows, headings = runQ(g2absent)
		require.Equal(t, []int{2}, rows, "the definition-scope b binds locally, with or without the enclosing o.b")
		require.Equal(t, []string{"a"}, headings)
	})
}

// Review 6103121699: the terminal FROM's unqualified relation may be an
// earlier-sibling CTE declared at the outer definition level. The binder's
// own lazy bindNoRecursiveCte registers no occurrence at the pre-bind wrap
// time, so the buildCTE catalogOutputs callback consults ctx.findCTE and
// derives the declaration's authored output names from the AST (explicit
// Name.Cols, else the first-set-arm headings following a bare star through
// the single FROM source - the ParenTableExpr{Expr:*tree.Select} parser
// shape per mysql_sql.y:8664). A ctx-visible CTE returns its own proven
// output and never falls through to a same-name physical relation.
func TestReview6103121699SiblingCTEPositionalConsumer(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{
			"create table if not exists r6095_sort_db.k147x (v int)",
			"delete from r6095_sort_db.k147x",
			"insert into r6095_sort_db.k147x values (-1)",
			"create table if not exists r6095_sort_db.phys (a int, b int)",
			"delete from r6095_sort_db.phys",
			"insert into r6095_sort_db.phys values (1, 2), (2, 1)",
		} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr)
		X := "select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t"
		consume := func(sqlText string) ([][2]int, []string) {
			qctx, cancel := context.WithTimeout(rt, 20*time.Second)
			defer cancel()
			rows, qerr := conn.QueryContext(qctx, sqlText)
			require.NoError(t, qerr)
			defer rows.Close()
			cols, _ := rows.Columns()
			require.Equal(t, 2, len(cols), "the positional CTE consumer reads exactly two columns")
			var pairs [][2]int
			for rows.Next() {
				var x, y int
				require.NoError(t, rows.Scan(&x, &y))
				pairs = append(pairs, [2]int{x, y})
			}
			require.NoError(t, rows.Err())
			return pairs, cols
		}
		// THE REVIEW WITNESS: the implicit-star sibling CTE through the
		// CTE positional column list q(x, y) with duplicate aliased slots.
		pairs, cols := consume(fmt.Sprintf(`with x as (%s), q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from x) order by -a + (select max(v) from k147x) limit 2) limit 1) select x, y from q`, X))
		require.Equal(t, [][2]int{{2, 1}}, pairs, "the sibling CTE lookup provisions the input -a sort: the first pair is (2,1)")
		require.Equal(t, []string{"x", "y"}, cols, "the positional column list renames the duplicate-alias slots exactly")
		// The explicit Name.Cols sibling: the same composition evidence.
		pairs, cols = consume(fmt.Sprintf(`with x(a, b) as (%s), q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from x) order by -a + (select max(v) from k147x) limit 2) limit 1) select x, y from q`, X))
		require.Equal(t, [][2]int{{2, 1}}, pairs, "the explicit Name.Cols sibling provisions the same carry")
		require.Equal(t, []string{"x", "y"}, cols)
		// The same-name physical negative: the CTE phys(9,8) wins over the
		// same-name physical phys (the no-physical-fallback rule).
		pairs, _ = consume(`with phys(a, b) as (select * from (select 9 as a, 8 as b) t), q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from phys) order by -a + (select max(v) from k147x) limit 2) limit 1) select x, y from q`)
		require.Equal(t, [][2]int{{9, 8}}, pairs, "the CTE phys (9,8) wins over the same-name physical phys rows")
		// The physical control: the unaliased physical table through the
		// same paginated composition.
		pairs, _ = consume(`with q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from phys) order by -a + (select max(v) from k147x) limit 2) limit 1) select x, y from q`)
		require.Equal(t, [][2]int{{2, 1}}, pairs, "the physical phys drives the same paginated composition")
		// D1: the nested use site's own WITH REDECLARES x - the nearer AST
		// scope provisions its authored outputs (7,6),(8,5), NOT the outer
		// sibling's (1,2),(2,1): the proximate redeclaration wins.
		pairs, _ = consume(fmt.Sprintf(`with x as (%s), q(x, y) as (((with x as (select 7 as a, 6 as b union all select 8 as a, 5 as b), k147x as (select 1 as v) select a as b, b as b from x) order by -a + (select max(v) from k147x) limit 2) limit 1) select x, y from q`, X))
		require.Equal(t, [][2]int{{8, 5}}, pairs, "the nested redeclaration provisions the terminal FROM: the nearer AST scope wins over the outer sibling")
		// D2: q BEFORE x in the same WITH - x is PENDING at q's own
		// binding: the binder's authentic resolution must be preserved.
		drows, dqerr := conn.QueryContext(rt, fmt.Sprintf(`with q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from x) order by -a + (select max(v) from k147x) limit 2) limit 1), x as (%s) select x, y from q`, X))
		require.Error(t, dqerr, "the pending same-WITH sibling x is not visible at q's own definition")
		me2, ok2 := dqerr.(*mysql.MySQLError)
		require.True(t, ok2)
		require.Equal(t, 1146, int(me2.Number), "the authentic table-not-exist diagnostic for the pending sibling")
		if drows != nil {
			defer drows.Close()
			require.NoError(t, drows.Err())
		}
		// D3: the CONSUMER r's own local x(z,w) redeclaration must not
		// leak into the pre-bind proof for q's authored body - q
		// provisions through its own DECLARATION scope (the outer
		// x(a,b): [2,1]), mirroring the lazy bindNoRecursiveCte's
		// construction. The deliberately incompatible (z,w) schema
		// makes a use-site capture detectable.
		pairs, cols = consume(fmt.Sprintf(`with x(a, b) as (%s), q(x, y) as (((with k147x as (select 1 as v) select a as b, b as b from x) order by -a + (select max(v) from k147x) limit 2) limit 1), r as (with x(z, w) as (select * from (select 3 as z, 4 as w) t) select q.x as c, q.y as d, (select max(x.z) from x) as m from q) select c, d from r`, X))
		require.Equal(t, [][2]int{{2, 1}}, pairs, "q provisions through its declaration scope regardless of the consumer's local x redeclaration")
		require.Equal(t, []string{"c", "d"}, cols)
	})
}

// TestReview6105226098StarCarryOrdinalNestedDeclarations guards the
// star-carry pagination contract: an authored x.* expands to bound,
// ordered, collision-free slots (never a hidden leak), the standalone
// ORDER-BY ordinals keep their authored-visible arity, the bare
// same-heading ORDER stays the plain engine's typed ambiguity, and a
// declaration body carrying its OWN mixed star (SELECT 7 AS first, t.*,
// 5 AS last) provisions through the paginated consumer exactly like its
// explicit twin. Every case runs as an independent subtest: a failure in
// one never hides the evidence of the others.
func TestReview6105226098StarCarryOrdinalNestedDeclarations(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		rt, rc := context.WithTimeout(t.Context(), 3*time.Minute)
		defer rc()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		_, err = db.ExecContext(rt, "create database if not exists r6095_sort_db")
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6095_sort_db")
		for _, ddl := range []string{"create table if not exists r6095_sort_db.k147x (v int)", "delete from r6095_sort_db.k147x", "insert into r6095_sort_db.k147x values (-1)"} {
			_, err = db.ExecContext(rt, ddl)
			require.NoError(t, err)
		}
		conn, cerr := db.Conn(rt)
		require.NoError(t, cerr)
		defer conn.Close()
		_, uerr := conn.ExecContext(rt, "use r6095_sort_db")
		require.NoError(t, uerr)

		X1 := "select * from (select 1 as a union all select 2 as a) t0"
		X2 := "select * from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t0"
		Yc := "select * from (select 1 as a, 9 as c union all select 2 as a, 8 as c) t2"
		mixedDecl := "select 7 as first, t.*, 5 as last from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t"
		mixedTwin := "select 7 as first, t.a, t.b, 5 as last from (select 1 as a, 2 as b union all select 2 as a, 1 as b) t"

		rowsCase := func(tt *testing.T, query string) (string, []string) {
			tt.Helper()
			qctx, cancel := context.WithTimeout(rt, 20*time.Second)
			defer cancel()
			rows, qerr := conn.QueryContext(qctx, query)
			require.NoError(tt, qerr)
			defer rows.Close()
			cols, cerr := rows.Columns()
			require.NoError(tt, cerr)
			var pairs string
			for rows.Next() {
				vals := make([]sql.RawBytes, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				require.NoError(tt, rows.Scan(ptrs...))
				part := "("
				for i, v := range vals {
					if i > 0 {
						part += ","
					}
					if v == nil {
						part += "NULL"
					} else {
						part += string(v)
					}
				}
				pairs += part + ")"
			}
			require.NoError(tt, rows.Err())
			return pairs, cols
		}
		expectRows := func(name, query, wantRow, wantCols string) {
			t.Run(name, func(ts *testing.T) {
				gotRow, gotCols := rowsCase(ts, query)
				require.Equal(ts, wantRow, gotRow)
				require.Equal(ts, wantCols, fmt.Sprint(gotCols))
			})
		}
		expectTyped := func(name, query string, wantErr int, msgPart string) {
			t.Run(name, func(t *testing.T) {
				qctx, cancel := context.WithTimeout(rt, 20*time.Second)
				defer cancel()
				var sink string
				qerr := conn.QueryRowContext(qctx, query).Scan(&sink)
				require.Error(t, qerr)
				me, ok := qerr.(*mysql.MySQLError)
				require.True(t, ok, "not a typed mysql error: %v", qerr)
				require.Equal(t, wantErr, int(me.Number))
				require.Contains(t, me.Message, msgPart)
			})
		}

		// The exact reviewed star witness plus its matched controls.
		expectRows("star_carry_with_colliding_scalar", fmt.Sprintf(`select ((with x as (%s), y as (%s) (with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) as w from (select 5 as c) o`, X1, Yc), "(2)", "[w]")
		expectRows("explicit_xa_control", fmt.Sprintf(`select ((with x as (%s), y as (%s) (with k147x as (select 1 as v) select x.a from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) as w from (select 5 as c) o`, X1, Yc), "(2)", "[w]")
		expectRows("schema_qualified_physical_scalar", fmt.Sprintf(`select ((with x as (%s), y as (%s) (with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from r6095_sort_db.k147x) limit 2) limit 1) as w from (select 5 as c) o`, X1, Yc), "(2)", "[w]")
		expectRows("no_outer", fmt.Sprintf(`select ((with x as (%s), y as (%s) (with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) as w`, X1, Yc), "(2)", "[w]")
		// The wide and mixed-placement projections through the relation.
		expectRows("wide_multicol_relation", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) select * from q`, X2, Yc), "(2,1)", "[a b]")
		expectRows("mixed_placement_relation", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select 7 as first, x.*, 5 as last from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) select * from q`, X2, Yc), "(7,2,1,5)", "[first a b last]")
		// The nested mixed-star declaration and its explicit twin: identical
		// columns, values, width and order.
		expectRows("nested_mixed_star_declaration", fmt.Sprintf(`with t as (select 1 as a, 2 as b union all select 2 as a, 1 as b), x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) select * from q`, mixedDecl, Yc), "(7,2,1,5)", "[first a b last]")
		expectRows("nested_mixed_star_explicit_twin", fmt.Sprintf(`with t as (select 1 as a, 2 as b union all select 2 as a, 1 as b), x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by c + (select max(v) from k147x) limit 2) limit 1) select * from q`, mixedTwin, Yc), "(7,2,1,5)", "[first a b last]")
		// Valid authored ordinal versus the standalone out-of-range one:
		// hidden carried inputs never legalize a position.
		expectRows("valid_ordinal_one_leading_key", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by 1, c + (select max(v) from k147x) limit 2) limit 1) select * from q`, X1, Yc), "(1)", "[a]")
		expectRows("valid_ordinal_two_two_column", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by 2, c + (select max(v) from k147x) limit 2) limit 1) select * from q`, X2, Yc), "(2,1)", "[a b]")
		expectTyped("standalone_ordinal_out_of_range", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by 2, c + (select max(v) from k147x) limit 2) limit 1) select * from q`, X1, Yc), 1149, "ORDER BY position 2 is not in select list")
		// The validated grouping/aggregate/trim pairings for this family.
		expectRows("qualified_group_key_carried", fmt.Sprintf(`select ((with x as (%s) (with k147x as (select 1 as v) select max(a) as a from x group by x.b) order by b + (select max(v) from k147x) limit 2) limit 1) as a from (select 0 as b) o`, X2), "(2)", "[a]")
		expectRows("aggregate_alias_mixed_with_group_key", fmt.Sprintf(`select ((with x as (%s) (with k147x as (select 1 as v) select max(a) as m from x group by b) order by m + b*2 + (select max(v) from k147x) limit 2) limit 1) as m from (select 0 as b) o`, X2), "(2)", "[m]")
		expectTyped("invalid_non_grouped_input_rejected", fmt.Sprintf(`select ((with x as (%s) (with k147x as (select 1 as v) select max(a) as a from x group by b) order by c + (select max(v) from k147x) limit 2) limit 1) as a`, X2), 1054, "does not exist")
		expectRows("trim_alias_collision_two_rows", fmt.Sprintf(`with x as (%s), q as (((with k147x as (select 1 as v) select a+0, b as ordinary_trim_0 from x) order by b + (select max(v) from k147x) limit 2) limit 2) select * from q`, X2), "(2,1)(1,2)", "[a + 0 ordinary_trim_0]")

		// The bare same-heading ORDER keeps the plain typed ambiguity, and the
		// qualified spelling binds the authored input.
		expectTyped("bare_same_heading_ambiguous", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by a + (select max(v) from k147x) limit 2) limit 1) select * from q`, X2, Yc), 20301, "ambiguous column reference to 'a'")
		expectRows("qualified_same_heading_binds_input", fmt.Sprintf(`with x as (%s), y as (%s), q as (((with k147x as (select 1 as v) select x.* from x join y on x.a = y.a) order by x.a + (select max(v) from k147x) limit 2) limit 1) select * from q`, X2, Yc), "(1,2)", "[a b]")
	})
}

// Review 6254199080: the carried page's execution slots must never become
// authored output slots, either in a direct result or in stored-view replay.
func TestReview6254199080PaginationOwnership(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists r6254_db")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("create database r6254_db")
		exec("use r6254_db")
		exec("create table nation (n_nationkey int)")
		exec("insert into nation values (-1)")
		query := func(t *testing.T, q string, wantCols []string, want [][]int) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			require.Equal(t, wantCols, cols)
			var got [][]int
			for rows.Next() {
				vals := make([]int, len(cols))
				dest := make([]any, len(cols))
				for i := range vals {
					dest[i] = &vals[i]
				}
				require.NoError(t, rows.Scan(dest...))
				got = append(got, vals)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, want, got, q)
		}
		t.Run("view_qualified_star", func(t *testing.T) {
			exec("create view loom_page as with x as (select * from (select 1 as a union all select 2) t), y as (select 1 as j, 9 as c union all select 2,8), nation as (select -1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.* from x join y on x.a=y.j) order by c+(select max(n_nationkey) from nation) limit 2) limit 1) select * from q")
			query(t, "select * from loom_page", []string{"a"}, [][]int{{2}})
			var stored string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r6254_db' and relname='loom_page'").Scan(&stored))
			var def struct {
				Stmt       string
				Definition string
			}
			require.NoError(t, json.Unmarshal([]byte(stored), &def))
			for _, sql := range []string{def.Stmt, def.Definition} {
				sql = strings.ReplaceAll(strings.ToLower(sql), "`", "")
				require.Contains(t, sql, "x.a as a")
				require.NotContains(t, sql, "ordinary_trim_")
				require.NotContains(t, sql, "ordinary_carry_")
				require.NotContains(t, sql, "y.c as c")
			}

		})
		t.Run("duplicate_implicit_headings", func(t *testing.T) {
			query(t, "(with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey) select a,a from x limit 2) order by b+(select max(n_nationkey) from nation)", []string{"a", "a"}, [][]int{{2, 2}, {1, 1}})
		})
		t.Run("duplicate_explicit_headings", func(t *testing.T) {
			query(t, "(with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey) select a+0 as c,a+1 as c from x limit 2) order by b+(select max(n_nationkey) from nation)", []string{"c", "c"}, [][]int{{2, 3}, {1, 2}})
		})
		t.Run("correlated_sort_scalar", func(t *testing.T) {
			query(t, "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x) order by (select max(n_nationkey) from nation where n_nationkey=b) limit 2) limit 1) select a from q", []string{"a"}, [][]int{{1}})
		})
		t.Run("correlated_scalar_without_from", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(select %s) limit 2) limit 1) select a from q"
			// Exact review and explicit projection control. Only a remains
			// visible, but the correlated b determines the selected row.
			query(t, fmt.Sprintf(page, "x.a,x.b", "b"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "b"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "x.b"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "b from dual"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "b from dual d"), []string{"a"}, [][]int{{2}})
			// A nested scalar with no FROM inherits the same outer binding.
			query(t, fmt.Sprintf(page, "x.a", "(select b)"), []string{"a"}, [][]int{{2}})
		})
		t.Run("correlated_scalar_nested_cte", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s) limit 2) limit 1) select a from q"
			const exact = "with c as (select b as k from nation) select max(k) from c"
			query(t, fmt.Sprintf(page, "x.a,x.b", exact), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", exact), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "with c as (select x.b as k from nation) select max(k) from c"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "with c as (select b as k from nation), d as (select k from c) select max(k) from d"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "with c as (select b as k from nation), nation as (select 9 as b) select max(k) from c"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(page, "x.a", "with c as (select b as k from nation) select max(k) from (select k from c) d"), []string{"a"}, [][]int{{2}})
			// A local same-name column belongs to its declaration body,
			// while a same-name heading of a consumer is not visible there.
			query(t, fmt.Sprintf(page, "x.a", "with c as (select b as k from nation) select max(k) from c join (select 9 as b) l"), []string{"a"}, [][]int{{2}})
			// A lazy unused declaration (including an invalid column) must
			// not force binding or an otherwise unnecessary carry.
			query(t, fmt.Sprintf(strings.Replace(page, "limit 2", ", a limit 2", 1), "x.a", "with unused as (select no_such_column), c as (select 1 as k) select max(k) from c"), []string{"a"}, [][]int{{1}})
			// The subject itself has ambiguous b. Neither a lazy unused
			// definition mentioning b nor a locally-owned b is a carry.
			const local = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), y as (select 1 as j,9 as c,7 as b union all select 2,8,6), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.j) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			query(t, fmt.Sprintf(local, "with local_b as (select 1 as b), c as (select b as k from local_b) select max(k) from c"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(local, "with unused as (select b from nation), c as (select 1 as k) select max(k) from c"), []string{"a"}, [][]int{{2}})
		})

		t.Run("referenced_cte_named_window_correlation", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, spec := range []string{"partition by b", "order by b", "partition by x.b", "order by x.b"} {
				// The window is unused, but the real planner must validate
				// its keys at the referenced definition's lexical owner.
				scalar := "with c as (select 1 as k from nation window w as (" + spec + ")) select max(k) from c"
				query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
			}
			// The same spellings in SELECT aliases are not the window
			// definition's input ownership; neither are names of the
			// referencing CTE consumer.
			for _, scalar := range []string{
				"with c as (select 1 as b,1 as k from nation window w as (order by b)) select max(k) from c",
				"with c as (select 1 as k from nation window w as (partition by b)) select max(k) from c join (select 9 as b) l",
				"with c as (select 1 as k from nation window w0 as (partition by b), w1 as (w0 order by n_nationkey)) select max(k) from c",
				"select 1 as k from nation window w as (order by b)",
			} {
				query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
			}
			// The declaration is still lazy when its CTE is not referenced.
			query(t, fmt.Sprintf(page, "x.a", "with unused as (select 1 as k from nation window w as (order by no_such_column)), c as (select 1 as k) select max(k) from c"), []string{"a"}, [][]int{{2}})
			// A same-name local input must not be lifted into the
			// ambiguous subject; a valid unused declaration stays lazy.
			const local = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), y as (select 1 as j,9 as c,7 as b union all select 2,8,6), nation as (select 1 as n_nationkey,3 as b), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.j) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			query(t, fmt.Sprintf(local, "with c as (select 1 as k from nation window w as (partition by b order by b)) select max(k) from c"), []string{"a"}, [][]int{{2}})
			query(t, fmt.Sprintf(local, "with unused as (select 1 as k window w as (order by b)), c as (select 1 as k) select max(k) from c"), []string{"a"}, [][]int{{2}})
		})

		t.Run("table_function_named_window_ownership", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, source := range []string{"generate_series(1,2) g", "generate_random_int64(2,42) g", "generate_random_float64(2,42) g", "json_table('[1,2]', '$[*]' columns(j int path '$')) g"} {
				for _, spec := range []string{"partition by b", "order by x.b"} {
					scalar := "with c as (select 1 as k from " + source + " window w as (" + spec + ")) select max(k) from c"
					query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
				}
			}
			const local = "with x as (select 1 as a,2 as result,2 as nth,2 as j union all select 2,1,1,1), y as (select 1 as id,9 as c,7 as result,7 as nth,7 as j union all select 2,8,6,6,6), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.id) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			for _, source := range []struct{ from, key string }{
				{"generate_series(1,2) g", "result"},
				{"generate_random_int64(2,42) g", "nth"},
				{"json_table('[1,2]', '$[*]' columns(j int path '$')) g", "j"},
			} {
				for _, key := range []string{source.key, "g." + source.key} {
					scalar := "with c as (select 1 as k from " + source.from + " window w as (partition by " + key + ")) select max(k) from c"
					query(t, fmt.Sprintf(local, scalar), []string{"a"}, [][]int{{2}})
				}
			}
		})

		t.Run("parse_jsonl_named_window_ownership", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, source := range []string{
				"parse_jsonl_data('1') g",
				"parse_jsonl_data('[1]', 'I') g",
				`parse_jsonl_data('{"k":1}', '{"format":"object","cols":[{"name":"k","type":"int64"}]}') g`,
			} {
				for _, spec := range []string{"partition by b", "order by x.b"} {
					scalar := "with c as (select 1 as k from " + source + " window w as (" + spec + ")) select max(k) from c"
					query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
				}
			}
			// The source column of a declared schema can own the same name
			// as ambiguous subject columns. It must not become a carry.
			const local = "with x as (select 1 as a,2 as b,2 as value union all select 2,1,1), y as (select 1 as id,9 as c,7 as b,7 as value union all select 2,8,6,6), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.id) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			for _, scalar := range []string{
				"with c as (select 1 as k from parse_jsonl_data('1') g window w as (partition by value)) select max(k) from c",
				`with c as (select 1 as k from parse_jsonl_data('{"b":1}', '{"format":"object","cols":[{"name":"b","type":"int64"}]}') g window w as (order by b)) select max(k) from c`,
			} {
				query(t, fmt.Sprintf(local, scalar), []string{"a"}, [][]int{{2}})
			}
		})
		t.Run("inherited_table_function_star_ownership", func(t *testing.T) {
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), tv%s as (select %s from %s), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, src := range []struct{ from, column string }{
				{"json_table('[1,2]', '$[*]' columns(j int path '$')) g", "j"},
				{"parse_jsonl_data('1') g", "value"},
			} {
				for _, spec := range []string{"partition by b", "order by x.b"} {
					scalar := "with c as (select 1 as k from tv window w as (" + spec + ")) select max(k) from c"
					query(t, fmt.Sprintf(page, "("+src.column+")", "*", src.from, "x.a", scalar), []string{"a"}, [][]int{{2}})
					for _, star := range []string{"*", "g.*"} {
						query(t, fmt.Sprintf(page, "", star, src.from, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
						query(t, fmt.Sprintf(page, "", star, src.from, "x.a", scalar), []string{"a"}, [][]int{{2}})
					}
				}
			}
			// A star over an unmerged join must preserve the heading
			// order of the table function and the other leaf.
			scalar := "with c as (select 1 as k from tv window w as (partition by b)) select max(k) from c"
			query(t, fmt.Sprintf(page, "", "*", "json_table('[1,2]', '$[*]' columns(j int path '$')) g join (select 1 as v) z on true", "x.a", scalar), []string{"a"}, [][]int{{2}})
			const local = "with x as (select 1 as a,2 as j union all select 2,1), y as (select 1 as id,9 as c,7 as j union all select 2,8,6), tv as (select * from json_table('[1,2]', '$[*]' columns(j int path '$')) g), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.id) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			for _, key := range []string{"j", "tv.j"} {
				query(t, fmt.Sprintf(local, "with c as (select 1 as k from tv window w as (partition by "+key+")) select max(k) from c"), []string{"a"}, [][]int{{2}})
			}
		})

		t.Run("table_changes_named_window_ownership", func(t *testing.T) {
			exec("create table change_rows(id int primary key, value int)")
			exec("set @before_change=(select watermark from change_watermark() w)")
			exec("insert into change_rows values(1,7)")
			exec("set @after_change=(select watermark from change_watermark() w)")
			const source = "table_changes('r6254_db','change_rows',@before_change,@after_change) g"
			query(t, "select value from "+source, []string{"value"}, [][]int{{7}})
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), change_rows as (select 99 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, spec := range []string{"partition by b", "order by x.b"} {
				scalar := "with c as (select 1 as k from " + source + " window w as (" + spec + ")) select max(k) from c"
				query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
			}
			const local = "with x as (select 1 as a,2 as value union all select 2,1), y as (select 1 as id,9 as c,7 as value union all select 2,8,6), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.id) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			for _, key := range []string{"value", "g.value"} {
				query(t, fmt.Sprintf(local, "with c as (select 1 as k from "+source+" window w as (partition by "+key+")) select max(k) from c"), []string{"a"}, [][]int{{2}})
			}
		})
		t.Run("inherited_table_changes_star_ownership", func(t *testing.T) {
			exec("create table change_star(id int primary key, value int)")
			exec("set @before_star=(select watermark from change_watermark() w)")
			exec("insert into change_star values(1,7)")
			exec("set @after_star=(select watermark from change_watermark() w)")
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), tv as (select %s from table_changes('r6254_db','change_star',@before_star,@after_star) g), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, star := range []string{"*", "g.*"} {
				for _, spec := range []string{"partition by b", "order by x.b"} {
					scalar := "with c as (select 1 as k from tv window w as (" + spec + ")) select max(k) from c"
					query(t, fmt.Sprintf(page, star, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, star, "x.a", scalar), []string{"a"}, [][]int{{2}})
				}
			}
		})

		t.Run("unknown_schema_page_correlation", func(t *testing.T) {
			exec("create table page_result(value int, ordinary_carry_probe_0_0_v int)")
			exec("insert into page_result values(7,99)")
			exec("set save_query_result=on")
			defer exec("set save_query_result=off")
			query(t, "/* save_result */ select value,ordinary_carry_probe_0_0_v from page_result", []string{"value", "ordinary_carry_probe_0_0_v"}, [][]int{{7, 99}})
			var id string
			require.NoError(t, conn.QueryRowContext(ctx, "select last_query_id()").Scan(&id))
			require.NotEmpty(t, id)
			source := fmt.Sprintf("result_scan('%s') g", id)
			query(t, "select value from "+source, []string{"value"}, [][]int{{7}})
			const page = "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from x) order by (select max(n_nationkey) from nation)+(%s), a desc limit 2) limit 1) select a from q"
			for _, spec := range []string{"partition by b", "order by x.b"} {
				scalar := "with c as (select 1 as k from " + source + " window w as (" + spec + ")) select max(k) from c"
				query(t, fmt.Sprintf(page, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(page, "x.a", scalar), []string{"a"}, [][]int{{2}})
			}
			// The value-producing reference distinguishes an input b from
			// the same-named projection alias. The unknown local metadata
			// also contains a generated-looking heading; the reference must
			// never be rewritten to that local spelling.
			for _, key := range []string{"b", "x.b"} {
				scalar := "select " + key + " from " + source + " limit 1"
				query(t, fmt.Sprintf(page, "x.a,x.a as b", scalar), []string{"a"}, [][]int{{2}})
			}
			// The subject can itself author an internal-looking heading.
			query(t, fmt.Sprintf(page, "x.a,x.a as ORDINARY_CARRY_PROBE_0_0_V", "select b from "+source+" limit 1"), []string{"a"}, [][]int{{2}})
			for _, grouping := range []string{"x.a,x.b", "a,b"} {
				grouped := strings.Replace(page, "select %s from x)", "select %s from x group by "+grouping+")", 1)
				for _, key := range []string{"b", "x.b"} {
					scalar := "with c as (select 1 as k from " + source + " window w as (partition by " + key + ")) select max(k) from c"
					query(t, fmt.Sprintf(grouped, "x.a,x.b", scalar), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(grouped, "x.a", scalar), []string{"a"}, [][]int{{2}})
				}
			}
			t.Run("database_qualified_correlation", func(t *testing.T) {
				exec("create table page_physical(a int,b int)")
				exec("insert into page_physical values(1,2),(2,1)")
				const physical = "r6254_db.page_physical"
				const physicalPage = "with nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select %s from " + physical + " %s) order by (select max(n_nationkey) from nation)+(%s), a asc limit 2) limit 1) select a from q"
				for _, grouping := range []string{"group by page_physical.a,page_physical.b", "group by " + physical + ".a," + physical + ".b", "group by 1," + physical + ".b"} {
					windowScalar := "with c as (select 1 as k from " + source + " window w as (partition by " + physical + ".b)) select max(k) from c"
					query(t, "select page_physical.a from "+physical+" "+grouping+" order by ("+windowScalar+"),a asc limit 1", []string{"a"}, [][]int{{1}})
					query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, windowScalar), []string{"a"}, [][]int{{1}})
					valueScalar := "select " + physical + ".b from " + source + " limit 1"
					query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, valueScalar), []string{"a"}, [][]int{{2}})
				}
				// The direct sort key must retain its full input identity, just
				// as a nested scalar reference does. Tie cases distinguish a
				// correctly bound key from an ignored or constant sort.
				directPage := strings.Replace(physicalPage, ", a asc", ", "+physical+".a asc", 1)
				for _, grouping := range []string{"", "group by page_physical.a,page_physical.b", "group by " + physical + ".a," + physical + ".b", "group by 1," + physical + ".b"} {
					valueScalar := "select " + physical + ".b from " + source + " limit 1"
					query(t, fmt.Sprintf(directPage, "page_physical.a", grouping, valueScalar), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(directPage, "page_physical.a", grouping, "select 1"), []string{"a"}, [][]int{{1}})
					descPage := strings.Replace(directPage, physical+".a asc", "("+physical+".a) desc", 1)
					query(t, fmt.Sprintf(descPage, "page_physical.a", grouping, "select 1"), []string{"a"}, [][]int{{2}})
				}
				t.Run("distinct_qualified_direct_key", func(t *testing.T) {
					exec("create table page_distinct(a int,b int)")
					defer exec("drop table page_distinct")
					exec("insert into page_distinct values(1,2),(1,3),(2,1)")
					const relation = "r6254_db.page_distinct"
					pageSQL := strings.ReplaceAll(physicalPage, physical, relation)
					pageSQL = strings.Replace(pageSQL, "select %s from", "select distinct %s from", 1)
					query(t, fmt.Sprintf(pageSQL, "page_distinct.a", "", "select 1"), []string{"a"}, [][]int{{1}})
					qualified := strings.Replace(pageSQL, ", a asc", ", "+relation+".a desc", 1)
					query(t, fmt.Sprintf(qualified, "page_distinct.a", "", "select 1"), []string{"a"}, [][]int{{2}})
					twoPart := strings.Replace(qualified, relation+".a desc", "page_distinct.a desc", 1)
					query(t, fmt.Sprintf(twoPart, "page_distinct.a", "", "select 1"), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(qualified, "page_distinct.*", "", "select 1"), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(qualified, "page_distinct.a", "group by page_distinct.a", "select 1"), []string{"a"}, [][]int{{2}})
					// The same selected binding remains accessible under a
					// different output alias and inside a direct expression.
					aliasOrder := strings.Replace(qualified, relation+".a desc", "("+relation+".a+0) desc", 1)
					aliasOrder = strings.Replace(aliasOrder, "select a from q", "select shown from q", 1)
					query(t, fmt.Sprintf(aliasOrder, "page_distinct.a as shown", "", "select 1"), []string{"shown"}, [][]int{{2}})
					// Both rows with a=1 collapse even though their b differs.
					all := strings.Replace(pageSQL, ", a asc", ", "+relation+".a asc", 1)
					all = strings.Replace(all, ") limit 1) select a from q", ") limit 2) select a from q order by a", 1)
					query(t, fmt.Sprintf(all, "page_distinct.a", "", "select 1"), []string{"a"}, [][]int{{1}, {2}})
					nonprojected := strings.Replace(qualified, relation+".a desc", relation+".b asc", 1)
					_, err := conn.ExecContext(ctx, fmt.Sprintf(nonprojected, "page_distinct.a", "", "select 1"))
					require.Error(t, err, "DISTINCT cannot widen its projection for an unselected key")
					_, err = conn.ExecContext(ctx, fmt.Sprintf(qualified, "page_distinct.b as a", "", "select 1"))
					require.Error(t, err, "a same-named projection alias must not impersonate a qualified input")
					wrong := strings.Replace(qualified, relation+".a desc", "r6254_absent.page_distinct.a desc", 1)
					_, err = conn.ExecContext(ctx, fmt.Sprintf(wrong, "page_distinct.a", "", "select 1"))
					require.ErrorContains(t, err, "missing FROM-clause entry")
				})
				t.Run("distinct_projection_through_with_carrier", func(t *testing.T) {
					exec("create table page_distinct(a int,b int)")
					defer exec("drop table page_distinct")
					exec("insert into page_distinct values(1,2),(1,3),(2,1)")
					const page = "(with page_distinct as (select -1 as b) select distinct page_distinct.a from r6254_db.page_distinct limit 2) order by %s*(select max(b) from page_distinct) desc limit 1"
					query(t, fmt.Sprintf(page, "a"), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, "r6254_db.page_distinct.a"), []string{"a"}, [][]int{{2}})
				})
				t.Run("distinct_projected_key_inside_order_scalar", func(t *testing.T) {
					exec("create table page_distinct(a int,b int)")
					defer exec("drop table page_distinct")
					exec("insert into page_distinct values(1,2),(1,3),(2,1)")
					const page = "with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct page_distinct.a from r6254_db.page_distinct) order by %s desc,a asc limit 2) limit 1) select a from q"
					query(t, fmt.Sprintf(page, "(select r6254_db.page_distinct.a*k from n)"), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, "(select page_distinct.a*k from n)"), []string{"a"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, "(select page_distinct.a*k from n)-(select page_distinct.a from (select 7 as a) page_distinct)"), []string{"a"}, [][]int{{2}})
					_, err := conn.ExecContext(ctx, fmt.Sprintf(page, "(select r6254_db.page_distinct.b*k from n)"))
					require.ErrorContains(t, err, "missing FROM-clause entry")
				})

				t.Run("distinct_unqualified_order_scalar_source", func(t *testing.T) {
					exec("create table page_distinct(a int,b int)")
					defer exec("drop table page_distinct")
					exec("insert into page_distinct values(1,2),(1,3),(2,1)")
					const page = "with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct %s from %s) order by %s desc,shown asc limit 2) limit 1) select shown from q"
					const projection = "x.a as shown,x.b as a"
					const relation = "r6254_db.page_distinct x"
					query(t, fmt.Sprintf(page, projection, relation, "(select x.a*k from n)"), []string{"shown"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, projection, relation, "(select a*k from n)"), []string{"shown"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, projection, relation, "(select a*k from n)-(select a from (select 7 as a) local_n)"), []string{"shown"}, [][]int{{2}})
					ambiguous := relation + " join r6254_db.page_distinct y on x.a=y.a"
					_, err := conn.ExecContext(ctx, fmt.Sprintf(page, projection, ambiguous, "(select a*k from n)"))
					require.ErrorContains(t, err, "ambiguous column reference")
					_, err = conn.ExecContext(ctx, fmt.Sprintf(page, "x.b as shown,x.b as a", relation, "(select a*k from n)"))
					require.ErrorContains(t, err, "Unknown column")
				})

				t.Run("distinct_merged_using_order_scalar_source", func(t *testing.T) {
					exec("create table page_distinct(a int,b int)")
					defer exec("drop table page_distinct")
					exec("insert into page_distinct values(1,2),(1,3),(2,1)")
					const page = "with n as (select 1 as k), q as (((with n as (select -1 as k) select distinct %s from %s) order by %s desc,shown asc limit 2) limit 1) select shown from q"
					const projection = "a as shown,x.a as source_a,x.b as a"
					const joined = "r6254_db.page_distinct x full outer join (select distinct a from r6254_db.page_distinct) y using (a)"
					const bare = "(select a*k from n)"
					query(t, fmt.Sprintf(page, projection, joined, "(select x.a*k from n)"), []string{"shown"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, projection, joined, bare), []string{"shown"}, [][]int{{2}})
					query(t, fmt.Sprintf(page, projection, joined, bare+"-(select a from (select 7 as a) local_n)"), []string{"shown"}, [][]int{{2}})
					const withRightOnly = "r6254_db.page_distinct x full outer join (select distinct b as a from r6254_db.page_distinct) y using (a)"
					query(t, fmt.Sprintf(page, projection, withRightOnly, bare), []string{"shown"}, [][]int{{3}})
					_, err := conn.ExecContext(ctx, fmt.Sprintf(page, "x.a as shown,x.b as a", joined, bare))
					require.ErrorContains(t, err, "Unknown column 'a' in 'order clause'")
				})

				// A compound sort may carry a hidden nonprojected input.
				// Likewise a projection alias named b must not replace the
				// database-qualified physical b used by ORDER BY.
				compoundPage := strings.Replace(directPage, physical+".a asc", "("+physical+".b+0) asc", 1)
				query(t, fmt.Sprintf(compoundPage, "page_physical.a", "", "select 1"), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(compoundPage, "page_physical.a,page_physical.a as b", "group by 1,"+physical+".b", "select 1"), []string{"a"}, [][]int{{2}})
				_, directGroupErr := conn.ExecContext(ctx, fmt.Sprintf(compoundPage, "page_physical.a", "group by "+physical+".a", "select 1"))
				require.Error(t, directGroupErr, "a nongrouped input must not become a valid hidden sort key")
				// Neither a known local schema nor an ungrouped terminal
				// should erase the database-qualified input identity.
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", "", "select "+physical+".b from dual"), []string{"a"}, [][]int{{2}})
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", "", "select "+physical+".b from "+source+" limit 1"), []string{"a"}, [][]int{{2}})
				exec("create database r6254_peer")
				defer cleanupSQLIntegration(t, cn, "drop database if exists r6254_peer")
				exec("create table r6254_peer.page_physical(a int,b int)")
				exec("insert into r6254_peer.page_physical values(1,99)")
				wrongDirect := strings.Replace(directPage, physical+".a asc", "r6254_peer.page_physical.a asc", 1)
				_, wrongDirectErr := conn.ExecContext(ctx, fmt.Sprintf(wrongDirect, "page_physical.a", "", "select 1"))
				require.ErrorContains(t, wrongDirectErr, "missing FROM-clause entry")
				grouping := "group by page_physical.a,page_physical.b"
				// The same table spelling in a different schema must not
				// shadow the outer physical relation's qualified column.
				peer := "select " + physical + ".b from " + source + " join r6254_peer.page_physical on true limit 1"
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, peer), []string{"a"}, [][]int{{2}})
				combined := "(" + peer + ")+(select r6254_peer.page_physical.b from " + source + " join r6254_peer.page_physical on true limit 1)"
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, combined), []string{"a"}, [][]int{{2}})
				windowBoth := "with c as (select 1 as k from " + source + " join r6254_peer.page_physical on true window w as (partition by " + physical + ".b,r6254_peer.page_physical.b)) select max(k) from c"
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, windowBoth), []string{"a"}, [][]int{{1}})
				// In the matching namespace the real local lookup must
				// win even when the subject column is also a group key.
				local := "select " + physical + ".b from " + source + " join " + physical + " on true where " + physical + ".a=1 limit 1"
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", grouping, local), []string{"a"}, [][]int{{1}})
				query(t, fmt.Sprintf(physicalPage, "page_physical.a", "group by page_physical.a", local), []string{"a"}, [][]int{{1}})
				_, groupErr := conn.ExecContext(ctx, fmt.Sprintf(physicalPage, "page_physical.a", "group by page_physical.a,2", "select "+physical+".b from "+source+" limit 1"))
				require.Error(t, groupErr, "a deferred carry must not make authored GROUP BY ordinal 2 valid")

				_, err := conn.ExecContext(ctx, fmt.Sprintf(physicalPage, "page_physical.a", grouping, "select r6254_absent.page_physical.b from "+source+" limit 1"))
				require.ErrorContains(t, err, "missing FROM-clause entry")
			})
			// The inherited star has an unproved schema as well; the real
			// binder, not the source-specific inference, owns the lookup.
			inherited := strings.Replace(page, "nation as (select 1 as n_nationkey), q", "tv as (select * from "+source+"), nation as (select 1 as n_nationkey), q", 1)
			query(t, fmt.Sprintf(inherited, "x.a", "with c as (select 1 as k from tv window w as (partition by b)) select max(k) from c"), []string{"a"}, [][]int{{2}})
			// The mechanism also applies to an unproved derived heading,
			// independent of the kind of table function.
			query(t, fmt.Sprintf(page, "x.a", "with c as (select 1 as k from (select 1+1) g window w as (partition by b)) select max(k) from c"), []string{"a"}, [][]int{{2}})
			const ambiguous = "with x as (select 1 as a,2 as value,2 as b union all select 2,1,1), y as (select 1 as id,9 as c,7 as value,7 as b union all select 2,8,6,6), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.id) order by y.c+(%s)+(select max(n_nationkey) from nation) limit 2) limit 1) select a from q"
			// A local key must not cause an eager error even if the
			// subject has two contributors of the same spelling.
			for _, key := range []string{"value", "g.value"} {
				scalar := "with c as (select 1 as k from " + source + " window w as (partition by " + key + ")) select max(k) from c"
				query(t, fmt.Sprintf(ambiguous, scalar), []string{"a"}, [][]int{{2}})
			}
			assertBindingError := func(sql, contains string) {
				t.Helper()
				_, err := conn.ExecContext(ctx, sql)
				require.ErrorContains(t, err, contains, sql)
			}
			// An ambiguous subject is an error only if the real local
			// lookup misses. Local ambiguity must also remain an error.
			assertBindingError(fmt.Sprintf(ambiguous, "with c as (select 1 as k from "+source+" window w as (partition by b)) select max(k) from c"), "ambiguous column")
			assertBindingError(fmt.Sprintf(page, "x.a", "with c as (select 1 as k from "+source+" join "+fmt.Sprintf("result_scan('%s') h", id)+" on true window w as (partition by value)) select max(k) from c"), "ambiguous column")
			assertBindingError(fmt.Sprintf(page, "x.a", "with c as (select 1 as k from "+source+" window w as (partition by no_such_page_col)) select max(k) from c"), "does not exist")
			// The grouped path still defers ambiguous and non-key subject
			// names until the real local lookup. A same-spelled column
			// belonging to another input must not become a group key.
			groupedAmb := strings.Replace(ambiguous, "select x.a from x join y on x.a=y.id)", "select x.a from x join y on x.a=y.id group by x.a,x.b,y.c)", 1)
			for _, key := range []string{"value", "g.value"} {
				scalar := "with c as (select 1 as k from " + source + " window w as (partition by " + key + ")) select max(k) from c"
				query(t, fmt.Sprintf(groupedAmb, scalar), []string{"a"}, [][]int{{2}})
			}
			assertBindingError(fmt.Sprintf(groupedAmb, "with c as (select 1 as k from "+source+" window w as (partition by b)) select max(k) from c"), "ambiguous column")
			query(t, "/* save_result */ select value as b from page_result", []string{"b"}, [][]int{{7}})
			var localID string
			require.NoError(t, conn.QueryRowContext(ctx, "select last_query_id()").Scan(&localID))
			require.NotEmpty(t, localID)
			localSource := fmt.Sprintf("result_scan('%s') y", localID)
			query(t, fmt.Sprintf(groupedAmb, "with c as (select 1 as k from "+localSource+" window w as (partition by y.b)) select max(k) from c"), []string{"a"}, [][]int{{2}})

		})

		t.Run("correlated_sort_scalar_explicit_control", func(t *testing.T) {
			query(t, "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a,x.b from x) order by (select max(n_nationkey) from nation where n_nationkey=b) limit 2) limit 1) select a from q", []string{"a"}, [][]int{{1}})
		})
		t.Run("qualified_correlation_avoids_local_generated_name", func(t *testing.T) {
			query(t, "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey,1 as ordinary_carry_q0), q as (((with nation as (select 1 as n_nationkey) select x.a from x) order by (select max(n_nationkey) from nation where n_nationkey=x.b) limit 2) limit 1) select a from q", []string{"a"}, [][]int{{1}})
		})
		t.Run("correlation_uses_input_not_output_alias", func(t *testing.T) {
			query(t, "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), nation as (select 1 as n_nationkey), q as (((with nation as (select 1 as n_nationkey) select x.a as b from x) order by (select max(n_nationkey) from nation where n_nationkey=b) limit 2) limit 1) select b from q", []string{"b"}, [][]int{{1}})
		})
		t.Run("scalar_local_name_not_carried", func(t *testing.T) {
			// Both subject inputs expose b; the scalar's local b is not
			// ambiguous and must never be projected through the subject.
			query(t, "with x as (select 1 as a,2 as b union all select 2 as a,1 as b), y as (select 1 as j,9 as c,7 as b union all select 2,8,6), nation as (select 1 as b), q as (((with nation as (select 1 as n_nationkey) select x.a from x join y on x.a=y.j) order by c+(select max(b) from nation) limit 2) limit 1) select a from q", []string{"a"}, [][]int{{2}})
		})

	})
}

func TestReview6255500336BareStarSortCarry(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists r625550_db")
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		query := func(t *testing.T, q string, headings []string, want [][]int) {
			t.Helper()
			rs, err := conn.QueryContext(ctx, q)
			require.NoError(t, err, q)
			defer rs.Close()
			cols, err := rs.Columns()
			require.NoError(t, err)
			require.Equal(t, headings, cols)
			var got [][]int
			for rs.Next() {
				row := make([]int, len(cols))
				args := make([]any, len(cols))
				for i := range row {
					args[i] = &row[i]
				}
				require.NoError(t, rs.Scan(args...))
				got = append(got, row)
			}
			require.NoError(t, rs.Err())
			require.Equal(t, want, got)
		}
		exec(t, "create database r625550_db")
		exec(t, "use r625550_db")
		exec(t, "create table nation(n_nationkey int)")
		exec(t, "insert into nation values (1)")
		exec(t, "create table paging_physical(a int,b int)")
		exec(t, "insert into paging_physical values (1,2),(2,1)")
		const source = "select * from (select 1 as a,2 as b union all select 2 as a,1 as b) t"
		// Outer +1 versus inner -1 makes a scalar scope capture change
		// the first row, not merely add a constant to both sort keys.
		const page = "with x as (%s), nation as (select 1 as n_nationkey), q as (((with nation as (select -1 as n_nationkey) select %s from x) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q"
		t.Run("qualified_star_control", func(t *testing.T) {
			query(t, fmt.Sprintf(page, source, "x.*"), []string{"a", "b"}, [][]int{{2, 1}})
		})
		t.Run("bare_star_single_source", func(t *testing.T) {
			query(t, fmt.Sprintf(page, source, "*"), []string{"a", "b"}, [][]int{{2, 1}})
		})
		t.Run("bare_star_join_preserves_order_and_duplicate_headings", func(t *testing.T) {
			query(t, "with x as ("+source+"), y as (select 1 as j,9 as b union all select 2,8), nation as (select 1 as n_nationkey), q(a,b,j,other_b) as (((with nation as (select -1 as n_nationkey) select * from x join y on x.a=y.j) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q", []string{"a", "b", "j", "other_b"}, [][]int{{2, 1, 2, 8}})
		})
		t.Run("nested_join_bare_star", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			headings, want := []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}}
			query(t, fmt.Sprintf(page, "select l.a,l.b,r.j,r.c"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, "select *"+from, "*"), headings, want)
		})
		t.Run("nested_join_qualified_star", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			headings, want := []string{"a", "b"}, [][]int{{2, 1}}
			query(t, fmt.Sprintf(page, "select l.a,l.b"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, "select l.*"+from, "*"), headings, want)
		})
		t.Run("nested_column_alias_star", func(t *testing.T) {
			const from = " from (select 1 as original_a,2 as original_b union all select 2,1) l(a,b) join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			const local = "with nation as (select 1 as n_nationkey), q as (((with x as (%s), nation as (select -1 as n_nationkey) select * from x) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q"
			headings, want := []string{"a", "b"}, [][]int{{2, 1}}
			query(t, fmt.Sprintf(page, "select l.a,l.b"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, "select l.*"+from, "*"), headings, want)
			query(t, fmt.Sprintf(local, "select l.*"+from), headings, want)
			// buildTable requires exactly as many derived aliases as projected
			// columns, before addBinding. A partial alias is invalid even with
			// the explicit projection, and pagination must not mask error 1353.
			partial := strings.Replace(from, "l(a,b)", "l(a)", 1)
			for _, projection := range []string{"select l.a,l.b", "select l.*", "select *"} {
				for _, statement := range []string{
					projection + partial,
					fmt.Sprintf(page, projection+partial, "*"),
					fmt.Sprintf(local, projection+partial),
				} {
					var unexpected int
					err := conn.QueryRowContext(ctx, statement).Scan(&unexpected)
					var mysqlErr *mysql.MySQLError
					require.ErrorAs(t, err, &mysqlErr, statement)
					require.EqualValues(t, 1353, mysqlErr.Number, statement)
				}
			}

			query(t, fmt.Sprintf(page, "select *"+from, "*"), []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}})
			query(t, fmt.Sprintf(local, "select r.*,l.*"+from), []string{"j", "c", "a", "b"}, [][]int{{2, 8, 2, 1}})
			exec(t, "create view p_alias as "+fmt.Sprintf(page, "select l.*"+from, "*"))
			query(t, "select * from p_alias", headings, want)
			var raw string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r625550_db' and relname='p_alias'").Scan(&raw))
			var def struct{ Stmt, Definition string }
			require.NoError(t, json.Unmarshal([]byte(raw), &def))
			for _, text := range []string{def.Stmt, def.Definition} {
				require.NotEmpty(t, text)
				require.NotContains(t, text, "ordinary_trim_")
				require.NotContains(t, text, "ordinary_carry_")
			}
		})
		t.Run("nested_join_right_qualified_star", func(t *testing.T) {
			const from = " from (select 1 as j,9 as c union all select 2,8) l join (select 1 as a,2 as b union all select 2,1) r on l.j=r.a"
			headings, want := []string{"first", "a", "b", "last"}, [][]int{{7, 2, 1, 5}}
			query(t, fmt.Sprintf(page, "select 7 as first,r.a,r.b,5 as last"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, "select 7 as first,r.*,5 as last"+from, "*"), headings, want)
		})
		t.Run("nested_join_physical_star", func(t *testing.T) {
			const from = " from paging_physical l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			query(t, fmt.Sprintf(page, "select l.a,l.b"+from, "*"), []string{"a", "b"}, [][]int{{2, 1}})
			query(t, fmt.Sprintf(page, "select l.*"+from, "*"), []string{"a", "b"}, [][]int{{2, 1}})
			query(t, fmt.Sprintf(page, "select l.a,l.b,r.j,r.c"+from, "*"), []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}})
			query(t, fmt.Sprintf(page, "select *"+from, "*"), []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}})
		})
		t.Run("nested_join_named_cte_scope", func(t *testing.T) {
			const from = " from paging_physical l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			const prior = "with paging_physical as (select 1 as a,2 as b,11 as extra union all select 2,1,22), "
			const nested = "with paging_physical as (select 1 as a,2 as b,11 as extra union all select 2,1,22) "
			headings, want := []string{"a", "b", "extra"}, [][]int{{2, 1, 22}}
			// The CTE visible to x has a different shape from the same-name
			// physical table. A catalog fallback would silently lose extra.
			query(t, prior+strings.TrimPrefix(fmt.Sprintf(page, "select l.a,l.b,l.extra"+from, "*"), "with "), headings, want)
			query(t, prior+strings.TrimPrefix(fmt.Sprintf(page, "select l.*"+from, "*"), "with "), headings, want)
			query(t, fmt.Sprintf(page, nested+"select l.a,l.b,l.extra"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, nested+"select l.*"+from, "*"), headings, want)
			const qualifiedFrom = " from r625550_db.paging_physical l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			query(t, prior+strings.TrimPrefix(fmt.Sprintf(page, "select l.a,l.b"+qualifiedFrom, "*"), "with "), []string{"a", "b"}, [][]int{{2, 1}})
			query(t, prior+strings.TrimPrefix(fmt.Sprintf(page, "select l.*"+qualifiedFrom, "*"), "with "), []string{"a", "b"}, [][]int{{2, 1}})
		})
		t.Run("nested_join_physical_view_replay", func(t *testing.T) {
			const from = " from paging_physical l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			exec(t, "create view p_physical as "+fmt.Sprintf(page, "select l.*"+from, "*"))
			query(t, "select * from p_physical", []string{"a", "b"}, [][]int{{2, 1}})
			var raw string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r625550_db' and relname='p_physical'").Scan(&raw))
			var def struct{ Stmt, Definition string }
			require.NoError(t, json.Unmarshal([]byte(raw), &def))
			for _, text := range []string{def.Stmt, def.Definition} {
				require.NotEmpty(t, text)
				require.NotContains(t, text, "ordinary_trim_")
				require.NotContains(t, text, "ordinary_carry_")
			}
		})
		t.Run("nested_join_multiple_qualified_stars", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			const local = "with nation as (select 1 as n_nationkey), q as (((with x as (%s), nation as (select -1 as n_nationkey) select * from x) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q"
			headings, want := []string{"j", "c", "middle", "a", "b"}, [][]int{{2, 8, 7, 2, 1}}
			explicit := "select r.j,r.c,7 as middle,l.a,l.b" + from
			starred := "select r.*,7 as middle,l.*" + from
			query(t, fmt.Sprintf(page, explicit, "*"), headings, want)
			query(t, fmt.Sprintf(page, starred, "*"), headings, want)
			query(t, fmt.Sprintf(local, explicit), headings, want)
			query(t, fmt.Sprintf(local, starred), headings, want)
			exec(t, "create view p_qualified as "+fmt.Sprintf(page, starred, "*"))
			query(t, "select * from p_qualified", headings, want)
			var raw string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r625550_db' and relname='p_qualified'").Scan(&raw))
			var def struct{ Stmt, Definition string }
			require.NoError(t, json.Unmarshal([]byte(raw), &def))
			for _, text := range []string{def.Stmt, def.Definition} {
				require.NotEmpty(t, text)
				require.NotContains(t, text, "ordinary_trim_")
				require.NotContains(t, text, "ordinary_carry_")
			}
		})
		t.Run("nested_right_join_mixed_star", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l right join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			headings, want := []string{"first", "a", "b", "j", "c", "last"}, [][]int{{7, 2, 1, 2, 8, 5}}
			query(t, fmt.Sprintf(page, "select 7 as first,l.a,l.b,r.j,r.c,5 as last"+from, "*"), headings, want)
			query(t, fmt.Sprintf(page, "select 7 as first,*,5 as last"+from, "*"), headings, want)
		})
		t.Run("subject_local_nested_join_star", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			const local = "with nation as (select 1 as n_nationkey), q as (((with x as (%s), nation as (select -1 as n_nationkey) select * from x) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q"
			headings, want := []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}}
			query(t, fmt.Sprintf(local, "select l.a,l.b,r.j,r.c"+from), headings, want)
			query(t, fmt.Sprintf(local, "select *"+from), headings, want)
		})
		t.Run("bare_star_view_replay", func(t *testing.T) {
			exec(t, "create view p as with x as ("+source+"), y as (select 1 as j,9 as c union all select 2,8), nation as (select 1 as n_nationkey), q as (((with nation as (select -1 as n_nationkey) select * from x join y on x.a=y.j) order by x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q")
			query(t, "select * from p", []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}})
			var raw string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r625550_db' and relname='p'").Scan(&raw))
			var def struct{ Stmt, Definition string }
			require.NoError(t, json.Unmarshal([]byte(raw), &def))
			for _, sql := range []string{def.Stmt, def.Definition} {
				require.NotEmpty(t, sql)
				require.NotContains(t, sql, "ordinary_trim_")
				require.NotContains(t, sql, "ordinary_carry_")
			}
		})
		t.Run("nested_join_star_view_replay", func(t *testing.T) {
			const from = " from (select 1 as a,2 as b union all select 2,1) l join (select 1 as j,9 as c union all select 2,8) r on l.a=r.j"
			exec(t, "create view p_nested as "+fmt.Sprintf(page, "select *"+from, "*"))
			query(t, "select * from p_nested", []string{"a", "b", "j", "c"}, [][]int{{2, 1, 2, 8}})
			var raw string
			require.NoError(t, conn.QueryRowContext(ctx, "select viewdef from mo_catalog.mo_tables where account_id=0 and reldatabase='r625550_db' and relname='p_nested'").Scan(&raw))
			var def struct{ Stmt, Definition string }
			require.NoError(t, json.Unmarshal([]byte(raw), &def))
			for _, sql := range []string{def.Stmt, def.Definition} {
				require.NotEmpty(t, sql)
				require.NotContains(t, sql, "ordinary_trim_")
				require.NotContains(t, sql, "ordinary_carry_")
			}
		})
		t.Run("physical_source_visible_heading_control", func(t *testing.T) {
			exec(t, "create table physical_x(`A` int,`B` int)")
			exec(t, "insert into physical_x values (1,2),(2,1)")
			// Compare the actual visible headings of the ordinary CTE
			// consumer, not guessed case-folded catalog keys.
			headings := func() []string {
				control, err := conn.QueryContext(ctx, "with q as (select * from physical_x) select * from q order by b limit 1")
				require.NoError(t, err)
				defer control.Close()
				cols, err := control.Columns()
				require.NoError(t, err)
				require.True(t, control.Next())
				var a, b int
				require.NoError(t, control.Scan(&a, &b))
				require.Equal(t, []int{2, 1}, []int{a, b})
				require.False(t, control.Next())
				require.NoError(t, control.Err())
				return cols
			}()
			query(t, "with nation as (select 1 as n_nationkey), q as (((with nation as (select -1 as n_nationkey) select * from physical_x) order by physical_x.b*(select max(n_nationkey) from nation) limit 2) limit 1) select * from q", headings, [][]int{{2, 1}})
		})
		t.Run("invalid_visible_ordinal", func(t *testing.T) {
			var got int
			err := conn.QueryRowContext(ctx, "with x as ("+source+"), nation as (select 1 as n_nationkey), q as (((with nation as (select -1 as n_nationkey) select * from x) order by x.b*(select max(n_nationkey) from nation),3 limit 2) limit 1) select * from q").Scan(&got)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.EqualValues(t, 1149, mysqlErr.Number)
		})
	})
}
