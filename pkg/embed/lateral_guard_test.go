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

package embed

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"
)

func TestLateralGuardMySQL(t *testing.T) {
	RunBaseClusterTests(t, func(cluster Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?charset=utf8mb4&timeout=5s", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(q string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		const database = "issue25376_guard"
		exec("create database " + database)
		defer exec("drop database " + database)
		exec("use " + database)

		exec("create table p(id int primary key, k int)")
		exec("insert into p values(1,10),(2,20)")
		exec("create table q(k int)")
		exec("insert into q values(1)")
		exec("create table dv(id int primary key, v decimal(12,0))")
		exec("insert into dv values(1,100000000),(2,1),(3,1)")
		exec("create table wsrc(id int primary key, v int)")
		exec("insert into wsrc values(1,10),(2,10),(3,20)")
		exec("create table bmp_t(id int primary key, b varbinary(64))")
		exec("insert into bmp_t select id, bitmap_construct_agg(cast(id as bigint unsigned)) from dv group by id")
		exec("create table qc(id int primary key, v varchar(30) collate utf8mb4_0900_ai_ci, w varchar(30) collate utf8mb4_0900_as_cs, pat varchar(30))")
		exec("insert into qc values(1,'A','A','a'),(2,'a!b','a!b','A!!%'),(3,null,'A',null)")
		exec("create table qd(id int primary key, v varchar(30)) default collate = utf8mb4_0900_ai_ci")
		exec("insert into qd values(1,'A')")
		exec("create table qc_cs(id int primary key, v varchar(30) collate utf8mb4_0900_as_cs)")
		exec("insert into qc_cs values(1,'A')")
		exec("create table pidx(k int, index ix(k))")
		exec("insert into pidx values(10),(20)")
		exec("create table pret(k int primary key, returning varchar(20))")
		exec("insert into pret values(1,'abcdef')")
		exec("create table pret_n(k int primary key, returning int)")
		exec("insert into pret_n values(1,1)")
		exec("create table pret_s(k int primary key, returning varchar(20))")
		exec("insert into pret_s values(1,'a!!%')")
		exec("create table qret(k int primary key, s varchar(20))")
		exec("insert into qret values(1,'a!b')")
		exec("create table pbin(k int primary key, v varchar(20))")
		exec("insert into pbin values(1,'a')")
		exec("create table qbin(k int primary key, v varchar(20))")
		exec("insert into qbin values(1,'a')")
		exec("create table rbin(k int primary key)")
		exec("create table rbin2(k int primary key)")
		exec("create table rbin3(k int primary key)")
		exec("create table returning(k int primary key)")
		exec("insert into returning values(1)")
		exec("create function lateral(x int) returns int language sql as '$1'")

		query := func(t *testing.T, q string) ([]string, error) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, q)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			var got []string
			for rows.Next() {
				refs := make([]any, len(cols))
				values := make([]sql.NullString, len(cols))
				for i := range refs {
					refs[i] = &values[i]
				}
				require.NoError(t, rows.Scan(refs...))
				record := make([]string, len(cols))
				for i, val := range values {
					record[i] = "NULL"
					if val.Valid {
						record[i] = val.String
					}
				}
				got = append(got, strings.Join(record, ","))
			}
			return got, rows.Err()
		}

		for _, tc := range []struct {
			name, sql string
			want      []string
		}{
			{"comma_scalar_udf", "select 1, lateral((select 7))", []string{"1,7"}},
			{"ifnull_scalar_udf", "select ifnull(lateral((select 7)), 0)", []string{"7"}},
			{"paren_scalar_udf", "select (lateral((select 7)))", []string{"7"}},
			{"subquery_from_then_comma_udf", "select (select 1 from q), lateral((select 7))", []string{"1,7"}},
			{"comma_lateral_positive", "select p.id, x.k from p, lateral ((select p.k)) x order by p.id", []string{"1,10", "2,20"}},
			{"paren_lateral_positive", "select x.v from (lateral (select 7 v) x)", []string{"7"}},
			{"on_then_comma_lateral", "select x.k from q join q q2 on q.k = q2.k, lateral (select q.k) x", []string{"1"}},
			{"alias_id_not_brace", "select k lateral from q", []string{"1"}},
			{"allow_median_decimal", "select a.s, x.z from (select median(v) s from dv) a join lateral (select a.s z) x on true", []string{"1.0,1.0"}},
			{"allow_bit_xor", "select a.s, x.z from (select bit_xor(id) s from dv) a join lateral (select a.s z) x on true", []string{"0,0"}},
			{"allow_single_row_var_pop", "select a.id, a.s, x.z from (select id, var_pop(v) s from dv group by id) a join lateral (select a.s z) x on true order by a.id", []string{"1,0.000000,0.000000", "2,0.000000,0.000000", "3,0.000000,0.000000"}},
			{"cte_window_variant1", "with w as (select id, v, row_number() over (order by v) rn from wsrc) select b.id, y.z from w b join (select a.id, x.z from w a join lateral (select a.rn z) x on true) y on b.id = y.id order by b.id", []string{"1,1", "2,2", "3,3"}},
			{"cte_window_variant2", "with w as (select s.v, row_number() over (order by s.v) rn from (select v from wsrc) s) select b.rn, y.z from w b join (select a.rn, x.z from w a join lateral (select a.rn z) x on true) y on b.rn = y.rn order by b.rn", []string{"1,1", "2,2", "3,3"}},
			{"allow_single_row_bitmap_construct_agg", "select a.id, hex(a.s) = hex(x.z) from (select id, bitmap_construct_agg(cast(id as bigint unsigned)) s from dv group by id) a join lateral (select a.s z) x on true order by a.id", []string{"1,1", "2,1", "3,1"}},
			{"allow_single_row_bitmap_or_agg", "select a.id, hex(a.s) = hex(x.z) from (select id, bitmap_or_agg(b) s from bmp_t group by id) a join lateral (select a.s z) x on true order by a.id", []string{"1,1", "2,1", "3,1"}},
			{"like_0900_direct", "select id, v like 'a', w like 'a' from qc where id = 1", []string{"1,1,0"}},
			{"like_0900_lateral", "select q.id, x.m1, x.m2 from qc q join lateral (select q.v like 'a' m1, q.w like 'a' m2) x on true where q.id = 1", []string{"1,1,0"}},
			{"like_0900_not_like", "select q.id, x.m1, x.m2 from qc q join lateral (select q.v not like 'a' m1, q.w not like 'a' m2) x on true where q.id = 1", []string{"1,0,1"}},
			{"like_0900_escape", "select q.id, x.m1 from qc q join lateral (select q.v like 'A!!%' escape '!' m1) x on true where q.id = 2", []string{"2,1"}},
			{"like_0900_pattern_col", "select q.id, x.m1, x.m2 from qc q join lateral (select q.v like q.pat m1, q.w like q.pat m2) x on true where q.id = 1", []string{"1,1,0"}},
			{"like_0900_null", "select q.id, x.m1 from qc q join lateral (select q.v like 'a' m1) x on true where q.id = 3", []string{"3,NULL"}},
			{"like_0900_table_default", "select q.id, x.m1 from qd q join lateral (select q.v like 'a' m1) x on true", []string{"1,1"}},
			{"like_0900_comma_prefix", "select q.id, x.m1 from p, qc q join lateral (select q.v like 'a' m1) x on true where p.id = 1 and q.id = 1", []string{"1,1"}},
			{"like_0900_nested_subquery", "select q.id, x.m1 from qc q join lateral (select (select q.v like 'a') m1) x on true where q.id = 1", []string{"1,1"}},
			{"like_0900_explicit_override", "select q.id, x.m1 from qc q join lateral (select q.v like ('a' collate utf8mb4_0900_as_cs) m1) x on true where q.id = 1", []string{"1,0"}},
			{"substring_from_udf", "select substring('abcdef' from lateral((select 2)))", []string{"bcdef"}},
			{"substr_from_udf", "select substr('abcdef' from lateral((select 2)))", []string{"bcdef"}},
			{"mid_from_udf", "select mid('abcdef' from lateral((select 2)))", []string{"bcdef"}},
			{"trim_from_udf", "select trim('7' from lateral((select 717)))", []string{"1"}},
			{"trim_subquery_from_udf", "select trim((select '7') from lateral((select 717)))", []string{"1"}},
			{"extract_from_udf", "select extract(day from lateral((select 20261227))::varchar)", []string{"27"}},
			{"straight_join_select_udf", "select straight_join 0, lateral((select 7))", []string{"0,7"}},
			{"index_hint_order_by_lateral", "select pidx.k, x.z from pidx use index for order by (ix), lateral (select pidx.k z) x order by pidx.k", []string{"10,10", "20,20"}},
			{"index_hint_group_by_lateral", "select pidx.k, x.z from pidx force index for group by (ix), lateral (select pidx.k z) x order by pidx.k", []string{"10,10", "20,20"}},
			{"index_hint_join_lateral", "select pidx.k, x.z from pidx use index for join (ix), lateral (select pidx.k z) x order by pidx.k", []string{"10,10", "20,20"}},
			{"substring_from_lateral_subquery", "select substring('abcdef' from (select x.k from q, lateral (select q.k + 1 k) x limit 1))", []string{"bcdef"}},
			{"like_0900_chained_lateral", "select x.direct_hit, x.via_alias from qc q join lateral (select q.v as z) a on true join lateral (select q.v like 'a' as direct_hit, a.z like 'a' as via_alias) x on true where q.id = 1", []string{"1,1"}},
			{"like_0900_derived_prefix", "select x.hit from (select v as z from qc where id = 1) a join lateral (select a.z like 'a' as hit) x on true", []string{"1"}},
			{"like_0900_outer_groupby", "select q.v, (select d.hit from lateral (select q.v like 'a' as hit) d) from qc q where q.id = 1 group by q.v", []string{"A,1"}},
			{"like_0900_swapped_columns", "select x.m1, x.m2 from (select w as z, v as y from qc where id = 1) a join lateral (select a.z like 'a' as m1, a.y like 'a' as m2) x on true", []string{"0,1"}},
			{"like_0900_same_col_name_diff_collation", "select x.m1, x.m2 from qc q1 join qc_cs q2 on q1.id = q2.id join lateral (select q1.v as a, q2.v as b) m on true join lateral (select m.a like 'a' as m1, m.b like 'a' as m2) x on true where q1.id = 1", []string{"1,0"}},
			{"like_0900_derived_table_default", "select x.hit from (select v as z from qd) a join lateral (select a.z like 'a' as hit) x on true", []string{"1"}},
			{"like_0900_derived_not_like", "select x.hit from (select v as z from qc where id = 1) a join lateral (select a.z not like 'a' as hit) x on true", []string{"0"}},
			{"like_0900_derived_null", "select x.hit from (select v as z from qc where id = 3) a join lateral (select a.z like 'a' as hit) x on true", []string{"NULL"}},
			{"like_0900_derived_explicit_override", "select x.hit from (select (v collate utf8mb4_0900_as_cs) as z from qc where id = 1) a join lateral (select a.z like 'a' as hit) x on true", []string{"0"}},
			{"like_0900_derived_concat_negative", "select x.hit from (select concat(v, '') as z from qc where id = 1) a join lateral (select a.z like 'a' as hit) x on true", []string{"0"}},
			{"returning_as_alias_join_lateral", "select returning.k, x.z from pret as returning join lateral (select returning.k z) x on true", []string{"1,1"}},
			{"returning_as_alias_comma_lateral", "select returning.k, x.z from pret as returning, lateral (select 1 z) x", []string{"1,1"}},
			{"returning_table_join_lateral", "select returning.k, x.z from returning join lateral (select returning.k z) x on true", []string{"1,1"}},
			{"substring_returning_col_udf", "select substring(returning from lateral((select 2))) from pret", []string{"bcdef"}},
			{"on_case_returning_comma_lateral", "select x.z from pret_n join qret on case returning when 1 then true else false end, lateral (select 7 as z) x", []string{"7"}},
			{"on_between_returning_arith_join_lateral", "select x.z from pret_n join qret on qret.k between returning + 0 and 2 join lateral (select pret_n.k as z) x on true", []string{"1"}},
			{"on_like_returning_escape_comma_lateral", "select x.z from pret_s join qret on qret.s like returning escape '!', lateral (select 7 as z) x", []string{"7"}},
			{"on_returning_left_join_lateral", "select x.z from pret_n join qret on qret.k = returning left join lateral (select 7 as z) x on true", []string{"7"}},
			{"insert_select_on_typecast_binary_returning_values", "insert into rbin select pbin.k from pbin join qbin on pbin.v::binary = qbin.v::binary returning 1, lateral(values(k))", []string{"1,1"}},
			{"insert_select_on_typecast_binary_returning_left_values", "insert into rbin2 select pbin.k from pbin join qbin on pbin.v::binary = qbin.v::binary returning left('abc', 1), lateral(values(k))", []string{"a,1"}},
			{"insert_select_case_expr_returning_values", "insert into rbin3 select case when pbin.k = 1 then pbin.k else 2 end from pbin join qbin on pbin.k = qbin.k returning 1, lateral(values(k))", []string{"1,1"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, err := query(t, tc.sql)
				require.NoError(t, err, tc.sql)
				require.ElementsMatch(t, tc.want, got)
			})
		}

		t.Run("legacy_view_comma_scalar_subquery", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create view vl_sub as select 0 as pad, lateral((select 7)) as v")
			require.NoError(t, err)
			got, err := query(t, "select pad, v from vl_sub")
			require.NoError(t, err)
			require.Equal(t, []string{"0,7"}, got)
		})

		t.Run("legacy_view_substring_from_udf", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create view vl_sub_from as select substring('abcdef' from lateral((select 2))) as s")
			require.NoError(t, err)
			got, err := query(t, "select s from vl_sub_from")
			require.NoError(t, err)
			require.Equal(t, []string{"bcdef"}, got)
		})

		t.Run("legacy_view_substring_returning_col", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create view vl_sub_ret as select substring(returning from lateral((select 2))) as s from pret")
			require.NoError(t, err)
			got, err := query(t, "select s from vl_sub_ret")
			require.NoError(t, err)
			require.Equal(t, []string{"bcdef"}, got)
		})

		t.Run("view_on_case_returning_lateral", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "create or replace view v_case_ret as select x.z from pret_n join qret on case returning when 1 then true else false end, lateral (select 7 as z) x")
			require.NoError(t, err)
			got, err := query(t, "select z from v_case_ret")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_if_merge_insert_cols_returning_udf", func(t *testing.T) {
			exec("create procedure r8_guard() 'begin if 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end if; select 7; end'")
			got, err := query(t, "call r8_guard()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_elseif_data_branch_pick_merge_else_lateral", func(t *testing.T) {
			exec("create procedure r9_guard() 'begin if 1 then select 7; elseif 0 then data branch pick merge into dst keys (1) else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end'")
			got, err := query(t, "call r9_guard()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_elseif_real_merge_else_lateral", func(t *testing.T) {
			exec("create procedure r9_merge_else() 'begin if 1 then select 7; elseif 0 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) else select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x; end if; end'")
			got, err := query(t, "call r9_merge_else()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_if_cte_merge_returning_udf", func(t *testing.T) {
			exec("create procedure r9_cte() 'begin if 0 then with c as (merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7))) select 1; end if; select 7; end'")
			got, err := query(t, "call r9_cte()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_while_do_ident_case_merge_returning", func(t *testing.T) {
			exec("create procedure r10_while_do() 'begin declare do int default 0; while do = 1 do case 1 when 1 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1, lateral((select 7)); end case; end while; select 7; end'")
			got, err := query(t, "call r10_while_do()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_case_merge_returning_then_when_no_semi", func(t *testing.T) {
			exec("create procedure r10_merge_ret_when() 'begin case 1 when 1 then select 7; when 2 then merge into t using s on t.k = s.k when not matched then insert (k) values (s.k) returning 1 when 3 then select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x end case; end'")
			got, err := query(t, "call r10_merge_ret_when()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_cte_insert_snapshot_lateral", func(t *testing.T) {
			exec("create procedure r10_cte_snap() 'begin if 0 then with c as (insert into r select 1 from p {timestamp = 1 + returning}, lateral (select 7 as z) x returning 1) select 1; end if; select 7; end'")
			got, err := query(t, "call r10_cte_snap()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("procedure_insert_cte_block_semi_returning", func(t *testing.T) {
			exec("create procedure r10_cte_block_semi() 'begin if 0 then insert into r with c as (begin select 1; end) select p.k from p join q on p.k = q.k returning 1, lateral((select 7)); end if; select 7; end'")
			got, err := query(t, "call r10_cte_block_semi()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		t.Run("typecast_set_oj_lateral_single_paren", func(t *testing.T) {
			got, err := query(t, "select x.z from (select 1 as u) p join (select 2 as v) q on null::set('a') is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, lateral (select p.u as z) x")
			require.NoError(t, err)
			require.Equal(t, []string{"1"}, got)
		})

		t.Run("typecast_set_oj_lateral_double_paren", func(t *testing.T) {
			got, err := query(t, "select x.z from (select 1 as u) p join (select 2 as v) q on null::set('a') is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, lateral ((select p.u as z)) x")
			require.NoError(t, err)
			require.Equal(t, []string{"1"}, got)
		})

		t.Run("typecast_binary_json_oj_lateral", func(t *testing.T) {
			got, err := query(t, "select x.z from (select 1 as u) p join (select 2 as v) q on null::binary is null and null::json is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, lateral ((select p.u as z)) x")
			require.NoError(t, err)
			require.Equal(t, []string{"1"}, got)
		})

		t.Run("procedure_typecast_set_oj_lateral", func(t *testing.T) {
			exec("create procedure r12_set_oj() 'begin if 0 then select 1 from p join q on null::set(''a'') is null, {oj r join s using(k)}, lateral (select 7) x; end if; select 7; end'")
			got, err := query(t, "call r12_set_oj()")
			require.NoError(t, err)
			require.Equal(t, []string{"7"}, got)
		})

		// All five function keywords are also legal table names. A query
		// immediately following such a target in parentheses must retain its
		// LATERAL derived table semantics at the MySQL protocol entry point.
		t.Run("parenthesized_write_query_func_name_target", func(t *testing.T) {
			type sourceQuery struct {
				name, query, lateralSelect string
				want                       []string
			}
			sources := []sourceQuery{
				{"select", "select x.z from q, %s", "select 7 as z", []string{"7"}},
				{"with", "with c as (select 7 as u) select x.z from c join %s on true", "select c.u as z", []string{"7"}},
				{"union", "(select 1 as z) union all select x.z from q, %s", "select 7 as z", []string{"1", "7"}},
			}
			for _, keyword := range []string{"trim", "substring", "substr", "mid", "extract"} {
				for _, qualified := range []bool{false, true} {
					target, qualification := keyword, "bare"
					if qualified {
						target, qualification = database+"."+keyword, "qualified"
					}
					for _, op := range []struct {
						name, prefix string
					}{
						{"insert", "insert into "},
						{"replace", "replace into "},
						{"create", "create table "},
					} {
						t.Run(keyword+"/"+qualification+"/"+op.name, func(t *testing.T) {
							execOK := func(t *testing.T, stmt string) {
								t.Helper()
								_, err := conn.ExecContext(ctx, stmt)
								require.NoError(t, err, stmt)
							}
							// Reuse a target for this group of INSERT/REPLACE cases.
							// Quote setup and cleanup so they cannot share the bug
							// under test; the write statement uses the raw keyword.
							quotedTarget := database + ".`" + keyword + "`"
							drop := "drop table if exists " + quotedTarget
							if op.name != "create" {
								execOK(t, "create table "+quotedTarget+"(z int primary key)")
								defer execOK(t, drop)
							}
							groupSources := append([]sourceQuery(nil), sources...)
							if keyword == "trim" {
								groupSources = append(groupSources, sourceQuery{
									"typecast_set_oj", "select x.z from (select 1 as u) p join (select 2 as v) q on null::set('a') is null, {oj (select 1 as k) r left join (select 1 as k) s using(k)}, %s", "select p.u as z", []string{"1"},
								})
								if qualified && op.name == "insert" {
									groupSources = append(groupSources,
										sourceQuery{"correlated", "select x.z from (select 7 as u) p, %s", "select p.u as z", []string{"7"}},
										sourceQuery{"first_table", "select x.z from %s", "select 7 as z", []string{"7"}},
										sourceQuery{"oj_inner", "select x.z from {oj %s}", "select 7 as z", []string{"7"}},
										sourceQuery{"table_union", "table q union all select x.z from q, %s", "select 7 as z", []string{"1", "7"}},
										sourceQuery{"values_union", "values row(1) union all select x.z from q, %s", "select 7 as z", []string{"1", "7"}},
									)
								}
							}
							for _, source := range groupSources {
								for _, parens := range []struct{ name, format string }{
									{"single", "lateral (%s) x"},
									{"double", "lateral ((%s)) x"},
								} {
									t.Run(source.name+"/"+parens.name, func(t *testing.T) {
										if op.name == "create" {
											// CTAS owns this target even if execution fails
											// after the table creation step.
											defer execOK(t, drop)
										} else {
											execOK(t, "delete from "+quotedTarget)
										}
										lateral := fmt.Sprintf(parens.format, source.lateralSelect)
										sql := op.prefix + target + " (" + fmt.Sprintf(source.query, lateral) + ")"
										execOK(t, sql)
										got, err := query(t, "select * from "+quotedTarget)
										require.NoError(t, err, sql)
										require.ElementsMatch(t, source.want, got, sql)
									})
								}
							}
						})
					}
				}
			}
		})

		t.Run("like_0900_prepared_param", func(t *testing.T) {
			exec("prepare lat_like from 'select q.id, x.m1 from qc q join lateral (select q.v like ? m1) x on true where q.id = 1'")
			defer exec("deallocate prepare lat_like")
			exec("set @pat = 'a'")
			got, err := query(t, "execute lat_like using @pat")
			require.NoError(t, err)
			require.Equal(t, []string{"1,1"}, got)
		})

		for _, tc := range []struct{ name, sql, msg string }{
			{"var_pop_decimal", "select a.s, x.z from (select var_pop(v) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"stddev_pop_decimal", "select a.s, x.z from (select stddev_pop(v) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"approx_percentile_decimal", "select a.s, x.z from (select approx_percentile(v, 0.5) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"avg_tw_cache_double", "select a.s, x.z from (select avg_tw_cache(cast(v as double)) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"bitmap_construct_agg", "select a.s, x.z from (select bitmap_construct_agg(cast(id as bigint unsigned)) s from dv) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"bitmap_or_agg", "select a.s, x.z from (select bitmap_or_agg(b) s from bmp_t) a join lateral (select a.s z) x on true", "repeatable left input"},
			{"like_0900_explicit_conflict", "select q.id, x.m1 from qc q join lateral (select (q.v collate utf8mb4_0900_ai_ci) like ('a' collate utf8mb4_0900_as_cs) m1) x on true", "Illegal mix of collations"},
		} {
			t.Run("reject_"+tc.name, func(t *testing.T) {
				_, err := query(t, tc.sql)
				require.ErrorContains(t, err, tc.msg)
			})
		}
	})
}
