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

package multicn

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func testCorrelatedGroupedExists(t *testing.T, cluster embed.Cluster) {
	ingress, err := cluster.GetCNService(0)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", ingress.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	exec := func(t *testing.T, statement string) {
		t.Helper()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
	query := func(t *testing.T, statement, want string) {
		t.Helper()
		got, err := testutils.QueryText(ctx, conn, statement)
		require.NoError(t, err, statement)
		require.Equal(t, want, got, statement)
	}
	exec(t, "create database grouped_exists")
	exec(t, "use grouped_exists")
	exec(t, "create table outer_t(k int)")
	exec(t, "create table inner_t(k int, g int)")
	exec(t, "insert into outer_t values (1),(2),(3),(4),(null)")
	exec(t, "insert into inner_t values (1,1),(2,1),(3,1)")

	const witness = "exists (select max(k) from inner_t i where i.k < o.k group by i.g having count(*) >= 2)"
	t.Run("issue_34001", func(t *testing.T) {
		query(t, "select count(*) from outer_t o where "+witness, "2")
		query(t, "select o.k from outer_t o where "+witness+" order by o.k", "3\n4")
		t.Log("issue #34001 returned count 2 and keys 3, 4")
	})
	t.Run("aggregate_semantics", func(t *testing.T) {
		query(t, "select coalesce(cast(o.k as char),'NULL') from outer_t o where not "+witness+" order by o.k", "NULL\n1\n2")
		const implicit = "exists (select count(*) from inner_t i where i.k < o.k"
		query(t, "select coalesce(cast(o.k as char),'NULL') from outer_t o where "+implicit+
			" having count(*) = 0 and sum(i.k) is null and max(i.k) is null and min(1) is null) order by o.k", "NULL\n1")
		for _, page := range []struct{ suffix, want string }{
			{"", "5"}, {" limit 0", "0"}, {" limit 1", "5"}, {" limit 1 offset 1", "0"},
		} {
			query(t, "select count(*) from outer_t o where "+implicit+page.suffix+")", page.want)
		}
		exec(t, "create table empty_t(k int, g int)")
		query(t, "select count(*) from outer_t o where exists (select 1 from empty_t i where i.k < o.k group by i.g)", "0")
		query(t, "select count(*) from outer_t o where exists (select count(*) from empty_t i where i.k < o.k having count(*)=0)", "5")
	})

	t.Run("tuple_and_boolean_contexts", func(t *testing.T) {
		exec(t, "create table outer_many(id int primary key,k int,t int)")
		exec(t, "create table inner_many(k int,t int,g int)")
		exec(t, "insert into outer_many values (1,3,10),(2,3,10),(3,3,20),(4,4,10),(5,3,null),(6,null,10),(7,1,10)")
		exec(t, "insert into inner_many values (1,10,null),(2,10,null),(2,10,9),(3,10,9),(1,20,null),(1,null,null),(2,null,null)")
		const body = "exists (select max(i.k) from inner_many i where i.k < o.k and i.t <=> o.t group by i.g having count(*)>=2"
		const equal = "exists (select max(i.k) from inner_many i where i.t = o.t group by i.g having count(*)>=2)"
		const ids = "select o.id from outer_many o where "
		query(t, ids+body+") order by o.id", "1\n2\n4\n5")
		query(t, ids+"not "+body+") order by o.id", "3\n6\n7")
		query(t, ids+equal+" order by o.id", "1\n2\n4\n6\n7")
		query(t, ids+body+" limit 0) order by o.id", "")
		query(t, ids+body+" limit 1) order by o.id", "1\n2\n4\n5")
		query(t, ids+body+" order by max(i.k) limit 1 offset 1) order by o.id", "4")
		query(t, ids+"o.id=7 or "+body+") order by o.id", "1\n2\n4\n5\n7")
		query(t, ids+body+") and not "+body+" limit 1 offset 1) order by o.id", "1\n2\n5")
		query(t, "select case when o.id > 0 then "+body+") else false end as hit from outer_many o order by o.id",
			"1\n1\n0\n1\n1\n0\n0")
		query(t, "select "+body+") as hit from outer_many o order by o.id", "1\n1\n0\n1\n1\n0\n0")
	})

	exec(t, "create table review_outer(id int primary key, k int)")
	exec(t, "create table review_inner(k int, g int, s varchar(16))")
	exec(t, "insert into review_outer values (1,1),(2,2),(3,3),(4,4),(5,null),(6,null)")
	exec(t, "insert into review_inner values (1,1,'a'),(1,1,'b'),(2,1,'c'),(3,1,'d')")
	const ids = "select o.id from review_outer o where "
	const existsSum = "exists (select sum(h.v) from huge h where h.k "
	exec(t, "create table huge(k int, g int, v decimal(38,0))")
	exec(t, "insert into huge values (1,1,99999999999999999999999999999999999999),"+
		"(1,1,99999999999999999999999999999999999999),(0,1,1),(2,1,1)")
	t.Run("zero_limit_skips_overflow", func(t *testing.T) {
		for _, body := range []string{
			existsSum + "= o.k group by h.k having sum(h.v)>0 limit 0)",
			existsSum + "= o.k group by h.k having sum(h.v)>0 order by sum(h.v) limit 0 offset 9223372036854775808)",
			existsSum + "= o.k having sum(h.v)>0 limit 0 offset 7)",
		} {
			query(t, ids+body+" order by o.id", "")
			query(t, ids+"not "+body+" order by o.id", "1\n2\n3\n4\n5\n6")
		}
	})
	t.Run("safe_pullup", func(t *testing.T) {
		for _, tc := range []struct{ name, body, want string }{
			{"like", "select 1 from review_inner i where i.k=o.k and i.s like 'a%' group by i.g having count(*)>=1", "1"},
			{"distinct", "select distinct max(i.k) from review_inner i where i.k=o.k group by i.g having count(*)>=1", "1\n2\n3"},
			{"group_concat", "select 1 from review_inner i where i.k=o.k group by i.g having group_concat(i.s) is not null", "1\n2\n3"},
			{"inner_union", "select 1 from (select k,g from review_inner where k<2 union all select k,g from review_inner where k>=2) a " +
				"where a.k=o.k group by a.g having count(*)>=2", "1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query(t, ids+"exists ("+tc.body+") order by o.id", tc.want)
			})
		}
		const plain = "exists (select count(*) from review_inner i where i.k<o.k group by i.g)"
		query(t, "with a as (select * from review_outer) select o.id from a o where "+plain+" order by o.id", "2\n3\n4")
		const derived = "select o.id from (select * from review_outer where id<3 union all " +
			"select * from review_outer where id>=3) o where "
		query(t, derived+plain+" order by o.id", "2\n3\n4")
		query(t, derived+"not "+plain+" order by o.id", "1\n5\n6")
	})
	t.Run("sum_exact_equality", func(t *testing.T) {
		for _, tc := range []struct{ name, body, want string }{
			{"like", "select 1 from review_inner i where i.k=o.k and i.s like 'a%' group by i.g having sum(i.k)>0", "1"},
			{"distinct", "select distinct sum(i.k) from review_inner i where i.k=o.k group by i.g having sum(i.k)>0", "1\n2\n3"},
			{"inner_union", "select 1 from (select k,g from review_inner where k<2 union all " +
				"select k,g from review_inner where k>=2) a where a.k=o.k group by a.g having sum(a.k)>0", "1\n2\n3"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				query(t, ids+"exists ("+tc.body+") order by o.id", tc.want)
			})
		}
	})
	t.Run("outer_union_domain", func(t *testing.T) {
		const witness = ") o where exists (select 1 from review_inner i " +
			"where i.k<o.k group by i.g having count(*)>=1) order by o.id"
		query(t, "select o.id from (select * from review_outer where id<3 union all "+
			"select * from review_outer where id>=3"+witness, "2\n3\n4")
		query(t, "select o.id from (select * from review_outer where id<0 union all "+
			"select * from review_outer"+witness, "2\n3\n4")
	})
	t.Run("having_demand", func(t *testing.T) {
		exec(t, "create table having_outer(k int)")
		exec(t, "create table having_inner(k int, g int, s varchar(16))")
		exec(t, "insert into having_outer values (1)")
		exec(t, "insert into having_inner values (0,1,'invalid'),(1,1,'1')")
		const from = " from having_inner i where i.k=o.k"
		const group = " group by i.g"
		const having = " having cast(min(i.s) as json) is not null"
		const exists = "exists (select 1" + from + group + having + ")"
		const outer = " from having_outer o"
		const filtered = "select o.k" + outer + " where "
		query(t, filtered+exists, "1")
		query(t, filtered+"exists (select 1"+from+" and i.s like '%'"+group+having+")", "1")
		query(t, filtered+"exists (select distinct min(i.s)"+from+group+having+")", "1")
		query(t, "select case when o.k=1 then exists (select 1"+from+group+
			" having rand()>=0) else false end"+outer, "1")
		for _, statement := range []string{
			"select case when rand()<0 then " + exists + " else false end" + outer,
			filtered + "exists (select 1" + from + group +
				" having case when rand()>=0 then cast(min(i.s) as json) is not null else false end)",
			filtered + "exists (select 1 from having_inner i where i.k<=o.k" + group + " having rand()>=0)",
		} {
			_, err := testutils.QueryText(ctx, conn, statement)
			var serverErr *mysql.MySQLError
			require.ErrorAs(t, err, &serverErr, statement)
			require.EqualValues(t, moerr.ErrNYI, serverErr.Number, statement)
		}
		exec(t, "insert into having_outer values (0)")
		query(t, "select case when o.k=1 then "+exists+" else false end"+outer+" order by o.k", "0\n1")
		_, err := testutils.QueryText(ctx, conn, "select o.k"+outer+" where "+exists)
		var serverErr *mysql.MySQLError
		require.ErrorAs(t, err, &serverErr)
		require.Equal(t, moerr.ER_INVALID_JSON_TEXT_IN_PARAM, serverErr.Number)
		require.Equal(t, "22032", string(serverErr.SQLState[:]))
		require.Equal(t, "Invalid JSON text in argument 1 to function cast_as_json: invalid JSON document.", serverErr.Message)
	})
	t.Run("having_demand_like_escape", func(t *testing.T) {
		exec(t, "create table ot(k int)")
		exec(t, "create table it(k int, g int, s varchar(16), keep int)")
		exec(t, "insert into ot values (1),(2),(3)")
		exec(t, "insert into it values (0,1,'invalid',1),(1,1,'1',1),(1,2,'1',1),(1,3,'2',1),"+
			"(2,1,'1',1),(2,2,'1',1),(3,1,'3',1)")
		query(t, "select o.k from ot o where exists (select 1 from it i "+
			"where i.k=o.k and i.s like '%' escape '!' group by i.g "+
			"having cast(min(i.s) as json) is not null) order by o.k", "1\n2\n3")
	})
	t.Run("case_demand", func(t *testing.T) {
		for _, tc := range []struct{ op, want string }{{"=", "1\n1\n1\n0\n0\n0"}, {"<", "0\n1\n1\n1\n0\n0"}} {
			query(t, "select case when o.k>0 then exists (select 1 from review_inner i where i.k"+tc.op+
				"o.k group by i.g having sum(i.k)>0) else false end from review_outer o order by o.id", tc.want)
		}
		query(t, "select case when o.k=2 then "+existsSum+"= o.k group by h.g having sum(h.v)>0)"+
			" else false end from review_outer o order by o.id", "0\n1\n0\n0\n0\n0")
		query(t, "select case when o.k=1 then "+existsSum+"< o.k group by h.g having sum(h.v)>0)"+
			" else false end from review_outer o order by o.id", "1\n0\n0\n0\n0\n0")
		_, err := testutils.QueryText(ctx, conn, ids+existsSum+"= o.k group by h.g having sum(h.v)>0)")
		require.ErrorContains(t, err, "Decimal128 Add overflow")
	})
	t.Run("implicit_empty_values", func(t *testing.T) {
		const empty = "exists (select 1 from review_inner i where i.k<o.k having "
		query(t, ids+empty+"bit_and(i.k)=18446744073709551615 and bit_or(i.k)=0 and bit_xor(i.k)=0 and "+
			"stddev(i.k) is null and stddev_samp(i.k) is null) order by o.id", "1\n5\n6")
		exec(t, "create table bits(k int, v varbinary(2))")
		exec(t, "insert into bits values (1,x'0f0f')")
		query(t, ids+"exists (select 1 from bits i where i.k<o.k having bit_and(i.v)=_binary x'ffff' and "+
			"bit_or(i.v)=_binary x'0000' and bit_xor(i.v)=_binary x'0000') order by o.id", "1\n5\n6")
	})
	t.Run("grouped_set_results", func(t *testing.T) {
		const groupedSet = "exists ((select 1 from review_inner i where i.k<o.k group by i.g having count(*)>=3) union all " +
			"(select 1 from review_inner i where i.k>o.k group by i.g having count(*)>=2))"
		// The left arm witnesses 3 and 4, the right arm witnesses 1, and
		// neither arm has a witness for 2 or either NULL tuple.
		query(t, ids+groupedSet+" order by o.id", "1\n3\n4")
		query(t, ids+"not "+groupedSet+" order by o.id", "2\n5\n6")
		const emptyArm = "exists ((select 1 from review_inner i where i.k<o.k and i.k<0 group by i.g having count(*)>=2) union all " +
			"(select 1 from review_inner i where i.k<o.k group by i.g having count(*)>=3))"
		query(t, ids+emptyArm+" order by o.id", "3\n4")
		query(t, ids+"not "+emptyArm+" order by o.id", "1\n2\n5\n6")
	})
	t.Run("noninjective_equality", func(t *testing.T) {
		exec(t, "create table json_inner(k json not null, g int)")
		exec(t, "create table json_outer(id int primary key, k json)")
		exec(t, "insert into json_inner values ('1',1),('1.0',1),('2',1)")
		exec(t, "insert into json_outer values (1,'1'),(2,'2'),(3,null)")
		// JSON numeric equality matches both encodings of 1 in one group.
		query(t, "select cast('1' as json)=cast('1.0' as json)", "1")
		query(t, "select o.id from json_outer o where exists (select 1 from json_inner i where i.k=o.k "+
			"group by i.g having count(*)>=2) order by o.id", "1")
		query(t, ids+"exists (select 1 from review_outer i where i.k <=> o.k group by i.k having count(*)>=2) order by o.id", "5\n6")
	})
	t.Run("collated_and_float_tuples", func(t *testing.T) {
		exec(t, "create table collated_inner(k varchar(8) collate utf8mb4_bin, g int)")
		exec(t, "create table collated_outer(id int primary key,k varchar(8) collate utf8mb4_general_ci)")
		exec(t, "insert into collated_inner values ('A',1),('A',1),('a',1),('b',1)")
		exec(t, "insert into collated_outer values (1,'A'),(2,'a'),(3,'b')")
		query(t, "select o.id from collated_outer o where exists (select 1 from collated_inner i where i.k=o.k and i.g<=o.id "+
			"group by i.g having count(*)>=2) order by o.id", "1")
		exec(t, "create table float_outer(id int primary key,k double)")
		exec(t, "create table float_inner(k double,g int)")
		exec(t, "insert into float_outer values (1,cast('-0' as double)),(2,cast('0' as double)),"+
			"(3,cast('NaN' as double)),(4,cast('+Inf' as double)),(5,cast('-Inf' as double))")
		exec(t, "insert into float_inner values (cast('-0' as double),1),(cast('0' as double),1),"+
			"(cast('NaN' as double),1),(cast('+Inf' as double),1),(cast('-Inf' as double),1)")
		query(t, "select o.id from float_outer o where exists (select 1 from float_inner i where i.k=o.k "+
			"group by i.g having count(*)>=2) order by o.id", "1\n2")
		query(t, "select o.id from float_outer o where exists (select count(*) from float_inner i where i.k=o.k "+
			"having count(*)=0) order by o.id", "3")
	})

	t.Run("distributed_merge", func(t *testing.T) {
		peer, err := cluster.GetCNService(1)
		require.NoError(t, err)
		exec(t, "create table split_outer(k int,t int)")
		exec(t, "insert into split_outer values (2000000,10)")
		exec(t, "create table split_inner(k int primary key,t int,g int)")
		setMerge := func(ctx context.Context, mode, want string) {
			t.Helper()
			var status string
			require.NoError(t, conn.QueryRowContext(ctx, "select mo_ctl('dn','inspect',?)", "merge switch "+mode+" -t grouped_exists.split_inner").Scan(&status))
			require.Contains(t, status, want)
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
			defer stop()
			setMerge(cleanup, "on", "merge enabled for table")
		}()
		setMerge(ctx, "off", "merge disabled for table")
		service := ingress.RawService().(cnservice.Service)
		// Each PK range lives in a separately flushed object and contains
		// one row with t=10. The other rows make the PK eligible for range
		// partitioning, which keeps placement independent of object IDs.
		for _, base := range []int{1, 1000001} {
			exec(t, fmt.Sprintf("insert into split_inner select result+%d, case when result=0 then 10 else 20 end, 7 from generate_series(0,29999) g", base))
			exec(t, "select mo_ctl('dn','flush','grouped_exists.split_inner')")
			frontier, _ := service.GetClock().Now()
			testutils.WaitLogtailApplied(t, frontier, ingress)
			testutils.WaitLogtailApplied(t, frontier, peer)
		}
		query(t, "select count(*) from metadata_scan('grouped_exists.split_inner','k') m", "2")
		exec(t, "select table_cnt from table_stats('grouped_exists.split_inner','refresh','full') g")
		// Use the exact fixture bounds for the two scan buckets. The
		// sampled NDV and histogram are not placement oracles.
		exec(t, `select table_cnt from table_stats('grouped_exists.split_inner','patch',
			'{"ndv_map":{"k":60000},"min_val_map":{"k":1},"max_val_map":{"k":1030000},"shuffle_range_map":{"k":{"result":[]}}}') g`)
		inventory := clusterservice.GetMOCluster(ingress.ServiceID())
		refresher, ok := inventory.(clusterservice.AuthoritativeRefresher)
		require.True(t, ok)
		require.Eventually(t, func() bool {
			if refresher.Refresh(ctx) != nil {
				return false
			}
			working := 0
			inventory.GetCNServiceWithoutWorkingState(clusterservice.NewSelector(), func(s metadata.CNService) bool {
				if s.WorkState == metadata.WorkState_Working && (s.ServiceID == ingress.ServiceID() || s.ServiceID == peer.ServiceID()) {
					working++
				}
				return true
			})
			return working == 2
		}, 20*time.Second, 100*time.Millisecond)

		// Use a fresh session so setup cannot leave a cached estimate
		// from before the second object was flushed.
		probe, err := db.Conn(ctx)
		require.NoError(t, err)
		defer probe.Close()
		for _, statement := range []string{
			"use grouped_exists",
			"set session query_max_workers=2",
			"set session max_dop=1",
			"set session enable_explain_scheduling=1",
			"set session optimizer_hints='execType=3'",
		} {
			_, err := probe.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		previousForce := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(previousForce)

		const distributed = "select o.k from split_outer o where exists (select max(i.k) from split_inner i " +
			"where i.t = o.t and i.k < o.k group by i.g having count(*) >= 2)"
		physical, err := testutils.QueryText(ctx, probe, "explain phyplan analyze "+distributed)
		require.NoError(t, err)
		t.Logf("AP plan:\n%s", physical)
		require.Regexp(t, regexp.MustCompile(`(?m)^[ \t]*Scan [0-9]+: reason=multi-cn-scan local-only=false [^\n]*\{id=`+
			regexp.QuoteMeta(peer.ServiceID())+` route=available locality=remote[ }]`), physical)
		// Only the two t=10 rows can enter this aggregate. The local
		// group uses one row and the final merge consumes two partial
		// groups before HAVING emits the witness.
		require.Regexp(t, `(?m)DataSource: grouped_exists\.split_inner\[[^\n]+\]\n[^\n]+\n[^\n]*\bgroup CallNum:[^\n]* InRows:1 OutRows:1\b`, physical)
		require.Regexp(t, `(?m)\bfilter CallNum:[^\n]* InRows:1 OutRows:1\b[^\n]*\n[^\n]*\bmerge group CallNum:[^\n]* InRows:2 OutRows:1\b`, physical)
		got, err := testutils.QueryText(ctx, probe, distributed)
		require.NoError(t, err, distributed)
		require.Equal(t, "2000000", got)
	})
}
