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

// The direct SQL follows the employee foreign key. The general SQL reads a
// separate edge alias for each hop, as required for a distinct edge relation.
func chainQueries(hops int, down bool) []graphQueryForm {
	var path, direct, general strings.Builder
	direct.WriteString(" FROM employee AS v0")
	general.WriteString(" FROM employee AS v0")
	for i := 1; i <= hops; i++ {
		fmt.Fprintf(&path, "-[IS reports_to]->(v%d IS person)", i)
		if down {
			fmt.Fprintf(&direct, " JOIN employee AS v%d ON v%d.manager_id = v%d.id", i, i, i-1)
			fmt.Fprintf(&general, " JOIN employee AS e%d ON e%d.manager_id = v%d.id JOIN employee AS v%d ON e%d.id = v%d.id", i, i, i-1, i, i, i)
		} else {
			fmt.Fprintf(&direct, " JOIN employee AS v%d ON v%d.id = v%d.manager_id", i, i, i-1)
			fmt.Fprintf(&general, " JOIN employee AS e%d ON e%d.id = v%d.id JOIN employee AS v%d ON e%d.manager_id = v%d.id", i, i, i-1, i, i, i)
		}
	}
	projection := fmt.Sprintf("v%d.name AS manager_name", hops)
	graphName := "org_graph"
	if down {
		graphName = "downward"
	}
	graph := "SELECT * FROM GRAPH_TABLE(" + graphName + " MATCH (v0 IS person WHERE v0.name = '%s')" + path.String() + " COLUMNS (" + projection + "))"
	prefix := "SELECT " + projection
	filter := " WHERE v0.name = '%s'"
	forms := []graphQueryForm{{"graph", graph}, {"direct", prefix + direct.String() + filter}, {"general", prefix + general.String() + filter}}
	if down {
		incoming := strings.NewReplacer("downward", "org_graph", "-[IS reports_to]->", "<-[IS reports_to]-").Replace(graph)
		forms = append(forms, graphQueryForm{"incoming", incoming})
	}
	return forms
}

func TestMultiHopGraphTable(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx := t.Context()
		withOneHopGraph(t, ctx, c, "pgq_chain", func(conn *sql.Conn) {
			execOneHopSQL(t, ctx, conn, createDownwardGraph())
			execOneHopSQL(t, ctx, conn, `insert into employee values (1,'Robin',6),(2,'Alice',1),(3,'Alice',1),
                (4,'Alice',null),(5,'Alice',99),(6,'Dana',7),(7,'Lee',null),(8,'Alice',9),
                (9,'Kim',10),(10,'Pat',99),(11,'Sol',11)`)
			for _, tc := range []struct {
				hops   int
				down   bool
				filter string
				want   map[string]int
			}{
				{2, false, "Alice", map[string]int{"Dana": 2, "Pat": 1}},
				{3, false, "Alice", map[string]int{"Lee": 2}},
				{2, true, "Dana", map[string]int{"Alice": 2}},
				{3, true, "Lee", map[string]int{"Alice": 2}},
				{4, false, "Sol", map[string]int{"Sol": 1}},
			} {
				for _, form := range chainQueries(tc.hops, tc.down) {
					q := fmt.Sprintf(form.sql, tc.filter)
					got := map[string]int{}
					readManagerNames(t, ctx, conn, q, got)
					require.Equal(t, tc.want, got, q)
					if form.name == "graph" || form.name == "incoming" {
						plan, err := testutils.QueryText(ctx, conn, "EXPLAIN "+q)
						require.NoError(t, err)
						require.Equal(t, tc.hops+1, strings.Count(plan, "Table Scan on pgq_chain.employee"), plan)
						require.Equal(t, tc.hops, strings.Count(plan, "Join Type: INNER"), plan)
					}
				}
			}
			cycle := strings.NewReplacer("v3 IS person", "v0 IS person", "v3.name AS", "v0.name AS").Replace(chainQueries(3, false)[0].sql)
			for _, name := range []string{"Sol", "Alice"} {
				got := map[string]int{}
				readManagerNames(t, ctx, conn, fmt.Sprintf(cycle, name), got)
				want := map[string]int{}
				if name == "Sol" {
					want[name] = 1
				}
				require.Equal(t, want, got)
			}
			checkGraphEdgeWalks(t, ctx, conn)
			checkCompositeGraphWalk(t, ctx, conn)
			checkPreparedGraphParameters(t, ctx, conn)
			t.Run("cancel_running_query", func(t *testing.T) {
				checkGraphQueryCancellation(t, c, conn)
			})
		})
	})
}

func checkGraphQueryCancellation(t *testing.T, c embed.Cluster, reader *sql.Conn) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/pgq_chain", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()

	var readerID uint32
	require.NoError(t, reader.QueryRowContext(ctx, "select connection_id()").Scan(&readerID))
	var tableID string
	require.NoError(t, db.QueryRowContext(ctx, "select rel_id from mo_catalog.mo_tables where reldatabase=database() and relname='employee'").Scan(&tableID))
	writer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer writer.Rollback()
	_, err = writer.ExecContext(ctx, "update employee set name='Terry' where id=7")
	require.NoError(t, err)

	forms := chainQueries(3, false)
	graph := fmt.Sprintf(forms[0].sql, "Alice")
	// Lee is the only employee named by the graph result. FOR UPDATE must
	// reach execution and wait for the writer before we can cancel it.
	lockingQuery := "select id from employee where name in (" + graph + ") for update"
	queryDone := make(chan struct{})
	var queryErr error
	go func() {
		defer close(queryDone)
		var id int
		queryErr = reader.QueryRowContext(ctx, lockingQuery).Scan(&id)
	}()
	defer func() {
		cancel()
		<-queryDone
	}()

	const waiting = `select t.txn_id, t.snapshot_ts from mo_transactions() t
		join information_schema.processlist s on t.txn_id = replace(s.txn_id,'-','')
		where s.conn_id=? and t.table_id=? and t.lock_mode='Exclusive'`
	var txnID, snapshot string
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := db.QueryRowContext(ctx, waiting, readerID, tableID).Scan(&txnID, &snapshot)
		if err == nil {
			break
		}
		require.ErrorIs(t, err, sql.ErrNoRows)
		select {
		case <-queryDone:
			t.Fatalf("graph query ended before the row-lock wait: %v", queryErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
	require.NotEmpty(t, txnID)
	require.NotEmpty(t, snapshot)
	require.NotEqual(t, "0-0", snapshot)
	_, err = db.ExecContext(ctx, fmt.Sprintf("kill query %d", readerID))
	require.NoError(t, err)
	select {
	case <-queryDone:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var interrupted *mysql.MySQLError
	require.ErrorAs(t, queryErr, &interrupted)
	require.Equal(t, uint16(moerr.ER_QUERY_INTERRUPTED), interrupted.Number)
	require.Equal(t, "70100", string(interrupted.SQLState[:]))
	var active int
	require.NoError(t, db.QueryRowContext(ctx, "select count(*) from mo_transactions() t where txn_id=?", txnID).Scan(&active))
	require.Zero(t, active, "canceled transaction %s still holds snapshot %s", txnID, snapshot)

	require.NoError(t, writer.Commit())
	var reusedID uint32
	require.NoError(t, reader.QueryRowContext(ctx, "select connection_id()").Scan(&reusedID))
	require.Equal(t, readerID, reusedID)
	got, direct := map[string]int{}, map[string]int{}
	readManagerNames(t, ctx, reader, graph, got)
	readManagerNames(t, ctx, reader, fmt.Sprintf(forms[1].sql, "Alice"), direct)
	require.Equal(t, map[string]int{"Terry": 2}, direct)
	require.Equal(t, direct, got)
}

func checkGraphEdgeWalks(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	execOneHopSQL(t, ctx, conn, "create table links (id int primary key, src bigint, dst bigint)")
	execOneHopSQL(t, ctx, conn, "insert into links values (1,11,11),(2,11,11),(3,2,1)")
	execOneHopSQL(t, ctx, conn, `create property graph routes vertex tables(
        employee as people key(id) label person properties(name),
        employee as isolated key(id) label island properties(name),
        employee as backup key(id) label person properties(name))
        edge tables(
        links as arcs key(id) source key(src) references people(id) destination key(dst) references people(id) label route properties(id),
        links as second_arcs key(id) source key(src) references backup(id) destination key(dst) references backup(id) label route properties(id),
        employee as reporting key(id) source key(id) references people(id) destination key(manager_id) references people(id) label reports_to no properties,
        links as islands key(id) source key(src) references isolated(id) destination key(dst) references isolated(id) label route properties(id))`)
	for _, tc := range []struct {
		pattern string
		want    map[string]int
	}{
		{"(s is person where s.name='Sol')-[r is route]-(m is person)-[r is route]-(s is person)", map[string]int{"Sol": 4}},
		{"(s is person where s.name='Sol')-[is route]-(m is person)-[is route]-(s is person)", map[string]int{"Sol": 8}},
		{"(s is person where s.name='Alice')-[r is route]->(m is person)<-[r is route]-(s is person)", map[string]int{"Alice": 2}},
		{"(s is person where s.name='Alice')-[is reports_to]->(m is person)<-[r is route where r.id=3]-(z is person)", map[string]int{"Alice": 2}},
		{"(s is person)-[is route]->(m is island)-[is route]->(z is island)", map[string]int{}},
	} {
		got := map[string]int{}
		readManagerNames(t, ctx, conn, "select * from graph_table(routes match "+tc.pattern+" columns(s.name as manager_name))", got)
		require.Equal(t, tc.want, got, tc.pattern)
	}
	const disconnected = "graph_table(routes match (s is person)-[is route]->(m is island)-[is route]->(z is island) columns(z.name as manager_name))"
	var preserved, matched int
	err := conn.QueryRowContext(ctx, "select count(*),count(g.manager_name) from employee as e left join "+disconnected+" as g on e.name=g.manager_name where e.id=1 group by e.id").Scan(&preserved, &matched)
	require.NoError(t, err)
	require.Equal(t, 1, preserved)
	require.Zero(t, matched)
	for _, tc := range []struct{ from, to, msg string }{
		{"z is island", "z is nowhere", "unknown vertex label"},
		{"z.name as", "z.missing as", "unknown graph property"},
		{"[is route]", "[s is route]", "both vertex and edge"},
	} {
		_, err := testutils.QueryText(ctx, conn, "select * from "+strings.Replace(disconnected, tc.from, tc.to, 1))
		require.ErrorContains(t, err, tc.msg)
	}
}

func checkCompositeGraphWalk(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	execOneHopSQL(t, ctx, conn, "create table nodes(site bigint, id int, name varchar(32), primary key(site,id))")
	execOneHopSQL(t, ctx, conn, "create table crossings(kind int, edge_id int, a int,b int, c int,d int, primary key(kind,edge_id))")
	// The endpoints share id=1 and differ in site. The parallel edges share
	// edge_id=7 and differ in kind. Testing just one key component changes the count.
	execOneHopSQL(t, ctx, conn, "insert into nodes values(1,1,'A'),(2,1,'B'),(3,1,'C'),(1,2,'D')")
	execOneHopSQL(t, ctx, conn, "insert into crossings values(1,7,1,1,2,1),(2,7,1,1,2,1),(3,7,3,1,2,1)")
	execOneHopSQL(t, ctx, conn, `create property graph crossings_graph vertex tables(nodes as n key(site,id) label node properties(name))
        edge tables(crossings as x key(kind,edge_id) source key(a,b) references n(site,id)
        destination key(c,d) references n(site,id) label crossing no properties)`)
	for _, tc := range []struct {
		last, edge string
		want       int
	}{
		{"z", "", 6}, {"s", "", 4}, {"z", "r", 2}, {"s", "r", 2},
	} {
		q := fmt.Sprintf("select * from graph_table(crossings_graph match (s is node where s.name='A')-[r is crossing]-(m is node)-[%s is crossing]-(%s is node) columns(s.name as manager_name))", tc.edge, tc.last)
		got := map[string]int{}
		readManagerNames(t, ctx, conn, q, got)
		require.Equal(t, map[string]int{"A": tc.want}, got, q)
	}
	// B now has three incoming and two outgoing edges. Only one outgoing
	// edge ends at A. Count both the full walk and its filtered subset.
	execOneHopSQL(t, ctx, conn, "insert into crossings values(4,7,2,1,1,1),(5,7,2,1,3,1)")
	const graphWalk = `select count(*) from graph_table(crossings_graph match
		(s is node)-[is crossing]->(m is node)-[is crossing]->(z is node)`
	const graphColumns = " columns(s.name as start_name)) as paths"
	const directWalk = `select count(*) from nodes as s
		join crossings as x on s.site=x.a and s.id=x.b
		join nodes as m on m.site=x.c and m.id=x.d
		join crossings as y on m.site=y.a and m.id=y.b
		join nodes as z on z.site=y.c and z.id=y.d`
	for _, tc := range []struct {
		graph, direct string
		want          int
	}{
		{graphWalk + graphColumns, directWalk, 9},
		{graphWalk + " where m.name='B' and z.name='A'" + graphColumns, directWalk + " where m.name='B' and z.name='A'", 3},
	} {
		for _, query := range []string{tc.direct, tc.graph} {
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&count))
			require.Equal(t, tc.want, count, query)
		}
	}
}

func checkPreparedGraphParameters(t *testing.T, ctx context.Context, conn *sql.Conn) {
	t.Helper()
	for _, tc := range []struct {
		hops         int
		alice, robin map[string]int
	}{
		{1, map[string]int{"Robin": 2, "Kim": 1}, map[string]int{"Dana": 1}},
		{3, map[string]int{"Lee": 2}, map[string]int{}},
	} {
		// Run the graph query and its direct SQL equivalent against the same expected rows.
		for _, form := range chainQueries(tc.hops, false)[:2] {
			t.Run(fmt.Sprintf("prepared_%d_hop_%s", tc.hops, form.name), func(t *testing.T) {
				query := strings.Replace(form.sql, "'%s'", "?", 1)
				stmt, err := conn.PrepareContext(ctx, query)
				require.NoError(t, err)
				defer stmt.Close()

				for _, call := range []struct {
					name any
					want map[string]int
				}{
					{"Alice", tc.alice},
					{"Robin", tc.robin},
					{"Sol", map[string]int{"Sol": 1}},
					{nil, map[string]int{}},
					{"Alice", tc.alice},
				} {
					rows, err := stmt.QueryContext(ctx, call.name)
					require.NoError(t, err, "name=%v", call.name)
					got := map[string]int{}
					scanManagerNames(t, rows, got)
					require.Equal(t, call.want, got, "name=%v", call.name)
				}
			})
		}
	}
}
