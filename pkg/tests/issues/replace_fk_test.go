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

package issues

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

func withReplaceDatabase(t testing.TB, run func(*sql.Conn)) {
	t.Helper()
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		db := testutils.OpenCN(t, testutils.RequireCN(t, c, 0))
		defer db.Close()
		conn := testutils.RequireConn(t, t.Context(), db)
		defer conn.Close()
		testutils.RequireExec(t, t.Context(), conn, "create database replace_fk_test")
		defer testutils.RequireExec(t, t.Context(), conn, "drop database replace_fk_test")
		testutils.RequireExec(t, t.Context(), conn, "use replace_fk_test")
		run(conn)
	})
}

func TestReplaceCrossBatchOwners(t *testing.T) {
	withReplaceDatabase(t, func(conn *sql.Conn) {
		ctx := t.Context()
		testutils.RequireExec(t, ctx, conn, "create table t(k int primary key, v int unique)")
		// Each later batch displaces the previous batch on v. The final
		// singleton displaces the first row of the second batch as well.
		res, err := conn.ExecContext(ctx, "replace into t select result, result % 8192 from generate_series(1,16385) g order by result")
		require.NoError(t, err)
		affected, err := res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(16385+8193), affected)
		var count, first, last int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*), min(k), max(k) from t").Scan(&count, &first, &last))
		require.Equal(t, 8192, count)
		require.Equal(t, 8194, first)
		require.Equal(t, 16385, last)

		// With payload columns only the keys are replayed. The surviving
		// payload must come from the last claim, even across input batches.
		testutils.RequireExec(t, ctx, conn, "create table p(k int primary key, v int unique, payload int)")
		res, err = conn.ExecContext(ctx, "replace into p select result, result % 8192, result * 2 from generate_series(1,16385) g order by result")
		require.NoError(t, err)
		affected, err = res.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(16385+8193), affected)
		var valid int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*), sum(if(k >= 8194 and payload = k * 2, 1, 0)) from p").Scan(&count, &valid))
		require.Equal(t, 8192, count)
		require.Equal(t, count, valid)
	})
}

func TestReplaceForeignKeyActions(t *testing.T) {
	withReplaceDatabase(t, func(conn *sql.Conn) {
		ctx := t.Context()
		exec := func(stmt string) {
			t.Helper()
			testutils.RequireExec(t, ctx, conn, stmt)
		}
		check := func(query string, expected int) {
			t.Helper()
			var n int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&n))
			require.Equal(t, expected, n)
		}
		restrict := func(stmt string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, stmt)
			var fkErr *mysql.MySQLError
			require.ErrorAs(t, err, &fkErr)
			require.Equal(t, uint16(1451), fkErr.Number)
		}

		exec("create table r(i int primary key, p int, foreign key(p) references r(i) on delete restrict)")
		restrict("replace into r values (1,1),(1,null)")
		check("select count(*) from r", 0)
		exec("insert into r values (9,null)")
		restrict("replace into r values (1,1),(1,null)")
		check("select count(*) from r where i=9", 1)
		exec("begin")
		exec("insert into r values (1,1)")
		restrict("replace into r values (1,null)")
		check("select count(*) from r where i=1 and p=1", 1)
		exec("rollback")

		exec("create table s(i int, j int, p int, q int, primary key(i,j), foreign key(p,q) references s(i,j) on delete restrict)")
		exec("replace into s values (1,2,1,null),(1,2,1,2)")
		restrict("replace into s values (1,2,null,null)")
		check("select count(*) from s where p=1 and q=2", 1)

		exec("create table parent(k varchar(24) primary key, u int unique)")
		exec("create table child(i int primary key, p varchar(24), foreign key(p) references parent(k) on delete cascade)")
		exec("insert into parent values ('existing',1)")
		exec("insert into child values (1,'existing'),(2,null)")
		exec("set foreign_key_checks=0")
		exec("insert into child values (3,'orphan')")
		exec("replace into r values (1,1),(1,null)")
		exec("set foreign_key_checks=1")
		exec("replace into parent values ('orphan',2),('other',2)")
		check("select count(*) from child where i=3", 0)
		check("select count(*) from child", 2)
		exec("replace into parent values ('existing',3),('existing',4)")
		check("select count(*) from child where p is null", 1)
		check("select count(*) from child", 1)

		// Distinct inputs can reach stored parents through a secondary key.
		// Deleting a first removes the row that blocks deletion of b.
		exec("create table roots(k varchar(24) primary key, u int unique)")
		exec("create table shared(i int primary key, a varchar(24), b varchar(24), foreign key(a) references roots(k) on delete cascade, foreign key(b) references roots(k) on delete restrict)")
		exec("create table other_child(k varchar(24), foreign key(k) references roots(k) on delete set null)")
		exec("insert into roots values ('a',1),('b',2)")
		exec("insert into shared values (1,'a','b'), (2,'a','b'), (3,'a','b')")
		exec("insert into other_child values ('a')")
		// A large parent table with few referenced rows. A RESTRICT-only
		// hit must still fail when no CASCADE victim is offered.
		exec("replace into roots select concat('s',result),result+2 from generate_series(1,300) g")
		check("select count(*) from roots", 302)
		// Cross the replay boundary before hitting a stored parent by
		// UNIQUE alone. No insert from the successful prefix may persist.
		restrict("replace into roots select concat('n',result),if(result=8194,2,result+400) from generate_series(1,8194) g order by result")
		check("select count(*) from roots", 302)
		check("select count(*) from roots where k='b' and u=2", 1)
		check("select count(*) from shared", 3)
		restrict("replace into roots values ('x',2),('z',303)")
		check("select count(*) from roots where k='z'", 0)
		restrict("replace into roots values ('x',2),('y',1)")
		check("select count(*) from shared", 3)
		check("select count(*) from other_child where k='a'", 1)
		exec("replace into roots values ('y',1),('x',2)")
		check("select count(*) from shared", 0)
		check("select count(*) from other_child where k is null", 1)
		check("select count(*) from roots where k in ('x','y')", 2)

		// The replay window uses table order, not packed key order.
		// The second batch has a duplicate after a distinct first batch.
		exec("create table reordered(payload int, u int unique, k varchar(24) primary key)")
		exec("create table leaf(p varchar(24), foreign key(p) references reordered(k))")
		result, err := conn.ExecContext(ctx, "replace into reordered select result,if(result=8194,8193,result),concat('k',result) from generate_series(1,8194) g order by result")
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.Equal(t, int64(8195), affected)
		check("select count(*) from reordered", 8193)
		check("select count(*) from reordered where payload=8194 and u=8193 and k='k8194'", 1)

		exec("create table region(id int primary key)")
		exec("insert into region values (1)")
		exec("create table middle(k varchar(24) primary key, r int, foreign key(r) references region(id))")
		exec("create table downstream(k varchar(24), foreign key(k) references middle(k) on delete restrict)")
		exec("insert into middle values ('seed',1)")
		exec("insert into downstream values ('seed')")
		exec("replace into middle select concat('k',result),1 from generate_series(1,1001) g")
		restrict("replace into middle values ('new',1),('seed',1)")
		for _, stmt := range []string{
			"replace into middle values ('new',1),('other',2)",
			"replace into middle values ('new',2),('new',1)",
		} {
			_, err := conn.ExecContext(ctx, stmt)
			var fkErr *mysql.MySQLError
			require.ErrorAs(t, err, &fkErr)
			require.Equal(t, uint16(1452), fkErr.Number)
		}
		check("select count(*) from middle", 1002)
		check("select count(*) from middle where k='seed' and r=1", 1)

		exec("create table guarded(k varchar(24) primary key)")
		exec("create table referrer(p varchar(24), foreign key(p) references guarded(k) on delete restrict)")
		exec("create table independent_child(p varchar(24), foreign key(p) references guarded(k) on delete cascade)")
		exec("set foreign_key_checks=0")
		exec("insert into referrer values ('missing')")
		exec("set foreign_key_checks=1")
		restrict("replace into guarded values ('missing'),('missing')")
		check("select count(*) from guarded", 0)

		exec("create table pairs(i int, j int, v int, primary key(i,j))")
		exec("create table dependent(a int, b int, foreign key(a,b) references pairs(i,j) on delete cascade)")
		exec("set foreign_key_checks=0")
		exec("insert into dependent values (1,2),(1,null)")
		exec("set foreign_key_checks=1")
		exec("replace into pairs values (1,2,3),(1,2,4)")
		check("select count(*) from dependent", 1)
		check("select count(*) from dependent where b is null", 1)

		// Three-table chain with downstream CASCADE: distinct new rows skip
		// delete actions, while a sparse stored hit still cascades cleanly.
		exec("create table mid_cas(k varchar(24) primary key, r int, foreign key(r) references region(id))")
		exec("create table leaf_cas(id int primary key, p varchar(24), foreign key(p) references mid_cas(k) on delete cascade)")
		exec("insert into mid_cas values ('seed',1)")
		exec("insert into leaf_cas values (1,'seed')")
		exec("replace into mid_cas select concat('k',result),1 from generate_series(1,500) g")
		check("select count(*) from mid_cas", 501)
		check("select count(*) from leaf_cas", 1)
		exec("replace into mid_cas select if(result=500,'seed',concat('m',result)),1 from generate_series(1,500) g order by result")
		check("select count(*) from mid_cas", 1000)
		check("select count(*) from leaf_cas", 0)

		// Read-only grandchild chain on a composite PK stays batched.
		exec("create table gp(a int, b int, v int, primary key(a,b))")
		exec("create table gc_mid(id int primary key, a int, b int, foreign key(a,b) references gp(a,b) on delete restrict)")
		exec("create table gc_leaf(id int primary key, mid int, foreign key(mid) references gc_mid(id) on delete restrict)")
		exec("insert into gp values (0,0,1)")
		exec("insert into gc_mid values (1,0,0)")
		exec("insert into gc_leaf values (1,1)")
		exec("replace into gp select result,result,2 from generate_series(1,500) g")
		check("select count(*) from gp", 501)
		restrict("replace into gp select if(result=500,0,result+1000),if(result=500,0,result+1000),3 from generate_series(1,500) g order by result")
		check("select count(*) from gp", 501)
	})
}

// Measure the full SQL path with a populated but unrelated child table.
// Roll back each import so iterations have identical stored victims.
func BenchmarkReplaceUnrelatedChild(b *testing.B) {
	withReplaceDatabase(b, func(conn *sql.Conn) {
		for _, tc := range []struct {
			name, def, key, seed, input string
			children                    int
		}{
			{"varchar", "k varchar(24)", "k", "'seed'", "concat('k', result)", 1},
			{"varchar_two_children", "k varchar(24)", "k", "'seed'", "concat('k', result)", 2},
			{"composite_two_children", "i int, j int", "i,j", "0,0", "result,result", 2},
		} {
			b.Run(tc.name, func(b *testing.B) {
				ctx := b.Context()
				exec := func(stmt string) { b.Helper(); testutils.RequireExec(b, ctx, conn, stmt) }
				exec(fmt.Sprintf("create table parent(%s, primary key(%s))", tc.def, tc.key))
				defer exec("drop table parent")
				exec("insert into parent values (" + tc.seed + ")")
				for i := range tc.children {
					child := fmt.Sprintf("child%d", i)
					exec(fmt.Sprintf("create table %s(%s, foreign key(%s) references parent(%s))", child, tc.def, tc.key, tc.key))
					defer exec("drop table " + child)
					exec("insert into " + child + " values (" + tc.seed + ")")
				}
				stmt := "replace into parent select " + tc.input + " from generate_series(1,8192) g"
				for b.Loop() {
					b.StopTimer()
					tx, err := conn.BeginTx(ctx, nil)
					require.NoError(b, err)
					b.StartTimer()
					res, err := tx.ExecContext(ctx, stmt)
					b.StopTimer()
					require.NoError(b, tx.Rollback())
					require.NoError(b, err)
					affected, err := res.RowsAffected()
					require.NoError(b, err)
					require.Equal(b, int64(8192), affected)
					b.StartTimer()
				}
			})
		}
	})
}
