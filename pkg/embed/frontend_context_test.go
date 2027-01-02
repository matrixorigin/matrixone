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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/stretchr/testify/require"
)

func TestFrontendExpressionContextAcrossRequests(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for _, tc := range []struct {
			name, query string
			want        [][][]string
		}{
			{"LIKE", "show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"ILIKE", "show variables where value ilike '%matrixone%' and variable_name = 'version_comment'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"collation", "show collation where Charset = 'utf8mb4' and Collation like '%bin%'", [][][]string{{
				{"utf8mb4_0900_bin", "utf8mb4", "309", "", "Yes", "1", "NO PAD"},
				{"utf8mb4_bin", "utf8mb4", "46", "", "Yes", "1", "NO PAD"},
			}}},
			{"empty result", "show variables where variable_name like 'system%' and variable_name != 'system_time_zone'", [][][]string{nil}},
			{"multi statement", "select 1; show variables where variable_name like 'version_comm%'; select 2; show variables where variable_name like 'version_comm%'", [][][]string{{{"1"}}, {{"version_comment", "MatrixOne"}}, {{"2"}}, {{"version_comment", "MatrixOne"}}}},
			{"nested SET", "set @context_probe = (select 'ok'); show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}}},
			{"staged sql_mode", "set sql_mode=''; show variables where variable_name like 'version_comm%'; set sql_mode=default; show variables where variable_name like 'version_comm%'", [][][]string{{{"version_comment", "MatrixOne"}}, {{"version_comment", "MatrixOne"}}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// A completed engine request must not poison the next frontend request.
				var one int
				require.NoError(t, conn.QueryRowContext(ctx, "select 1").Scan(&one))
				require.Equal(t, 1, one)
				rows, err := conn.QueryContext(ctx, tc.query)
				require.NoError(t, err)
				defer rows.Close()
				resultSet := 0
				for {
					columns, err := rows.Columns()
					require.NoError(t, err)
					var got [][]string
					for rows.Next() {
						values := make([]string, len(columns))
						args := make([]any, len(values))
						for i := range values {
							args[i] = &values[i]
						}
						require.NoError(t, rows.Scan(args...))
						got = append(got, values)
					}
					require.NoError(t, rows.Err())
					require.Less(t, resultSet, len(tc.want))
					require.ElementsMatch(t, tc.want[resultSet], got)
					resultSet++
					if !rows.NextResultSet() {
						break
					}
				}
				require.NoError(t, rows.Err())
				require.Equal(t, len(tc.want), resultSet)
			})
		}
	})
}

func TestSessionDependentPlansAcrossRequests(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		const timeout = time.Minute
		setup, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		conn, err := db.Conn(setup)
		require.NoError(t, err)
		defer conn.Close()
		mustExecAll(t, setup, conn, "create database session_bound_plans")
		defer func() {
			cleanup, stop := context.WithTimeout(t.Context(), timeout)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database if exists session_bound_plans")
			require.NoError(t, err)
		}()
		mustExecAll(t, setup, conn, "use session_bound_plans")
		mustExecAll(t, setup, conn, "create table src(id int)")
		mustExecAll(t, setup, conn, "insert into src values (7)")

		// Separate text requests with identical SQL exercise the plan cache.
		// A tableless SELECT or INSERT VALUES would bypass it via VALUE_SCAN.
		run := func(name string, check func(*testing.T, context.Context)) {
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				check(t, ctx)
			})
		}
		run("precision", func(t *testing.T, ctx context.Context) {
			for _, tc := range []struct {
				scale int
				want  string
			}{
				{2, "0.33"},
				{8, "0.33333333"},
				{19, "0.3333333333333333333"},
				{30, "0.333333333333333333333333333333"},
			} {
				mustExecAll(t, ctx, conn, fmt.Sprintf("set session div_precision_increment=%d", tc.scale))
				var id int
				var quotient string
				require.NoError(t, conn.QueryRowContext(ctx, "select id, 1/3 from src").Scan(&id, &quotient))
				require.Equal(t, 7, id)
				require.Equal(t, tc.want, quotient)
				var negative string
				require.NoError(t, conn.QueryRowContext(ctx, "select -1/3 from src").Scan(&negative))
				require.Equal(t, "-"+tc.want, negative)
			}
		})
		run("signed division", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var positive, negative, divisor, outer string
			var canceled, equivalent int
			row := conn.QueryRowContext(ctx, "select +2/3, -2/3, 2/(-3), -(2/3), 2/3 + (-2)/3 = 0, 2/3 + (-(2/3)) = 0")
			require.NoError(t, row.Scan(&positive, &negative, &divisor, &outer, &canceled, &equivalent))
			require.Equal(t, "0.6667", positive)
			require.Equal(t, "-0.6667", negative)
			require.Equal(t, negative, divisor)
			require.Equal(t, negative, outer)
			require.Equal(t, 1, canceled)
			require.Equal(t, 1, equivalent)
		})
		run("decimal cast precision", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var standalone, rounded, exact, padded string
			row := conn.QueryRowContext(ctx, "select -1/32, cast(-1/32 as decimal(24,6)), cast(-1/16 as decimal(24,6)), cast(2/3 as decimal(24,12))")
			require.NoError(t, row.Scan(&standalone, &rounded, &exact, &padded))
			require.Equal(t, "-0.0313", standalone)
			require.Equal(t, "-0.031250", rounded)
			require.Equal(t, "-0.062500", exact)
			var neg, pos, twice string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(-(1/32) as decimal(24,6)), cast(+(1/32) as decimal(24,6)), cast(-(-(1/32)) as decimal(24,6))").Scan(&neg, &pos, &twice))
			require.Equal(t, rounded, neg)
			require.Equal(t, "0.031250", pos)
			require.Equal(t, pos, twice)
			require.Equal(t, "0.666666666000", padded)
		})
		run("division comparison precision", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var equal, control, rounded int
			var absolute, display string
			row := conn.QueryRowContext(ctx, "select 1/32=cast(1/32 as decimal(24,6)), 1/16=cast(1/16 as decimal(24,6)), 1/3=cast(1/3 as decimal(24,6)), cast(abs(-1/32) as decimal(24,6)), 1/32")
			require.NoError(t, row.Scan(&equal, &control, &rounded, &absolute, &display))
			require.Equal(t, 1, equal)
			require.Equal(t, 1, control)
			require.Equal(t, 0, rounded)
			require.Equal(t, "0.031250", absolute)
			require.Equal(t, "0.0313", display)
			var inside, outside, bound int
			row = conn.QueryRowContext(ctx, "select 1/32 between 0.031250 and 0.031250, 1/32 not between 0.031250 and 0.031250, 0.031250 between 1/32 and 1/16")
			require.NoError(t, row.Scan(&inside, &outside, &bound))
			require.Equal(t, 1, inside)
			require.Equal(t, 0, outside)
			require.Equal(t, 1, bound)
			var sum, difference, product, nested string
			var same, upper, upperControl int
			row = conn.QueryRowContext(ctx, "select 1/32 + 1/32, 1/32 + 1/32 = 1/16, 1/32 not between 0 and cast(1/32 as decimal(24,6)), 1/16 not between 0 and cast(1/16 as decimal(24,6)), 1/16 - 1/32, 2 * (1/32), cast((1/32 + 1/32) * 2 as decimal(24,6))")
			require.NoError(t, row.Scan(&sum, &same, &upper, &upperControl, &difference, &product, &nested))
			require.Equal(t, "0.0625", sum)
			require.Equal(t, 1, same)
			require.Equal(t, 0, upper)
			require.Equal(t, 0, upperControl)
			require.Equal(t, "0.0313", difference)
			require.Equal(t, "0.0625", product)
			require.Equal(t, "0.125000", nested)
			// An explicit conversion rounds at the cast, not at the outer sum.
			// The next projection must not inherit the previous one's scale.
			var converted, chained, standalone string
			row = conn.QueryRowContext(ctx, "select 2 * cast(1/32 as decimal(10,4)), (1/3 + 1/3) + 1/3, 1/32")
			require.NoError(t, row.Scan(&converted, &chained, &standalone))
			require.Equal(t, "0.0626", converted)
			require.Equal(t, "1.0000", chained)
			require.Equal(t, "0.0313", standalone)
		})
		run("conditional comparison precision", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var signed, exact, fallback, selected, branch, text int
			row := conn.QueryRowContext(ctx, `select coalesce(-1/32,-1/32)=-1/32,
 coalesce(-1/16,-1/16)=-1/16, ifnull(null,-1/32)=-1/32,
 if(true,-1/32,0)=-1/32, (case when true then -1/32 else 0 end)=-1/32,
 coalesce(length(concat('',1/3)),0)=6`)
			require.NoError(t, row.Scan(&signed, &exact, &fallback, &selected, &branch, &text))
			require.Equal(t, []int{1, 1, 1, 1, 1, 1}, []int{signed, exact, fallback, selected, branch, text})
		})
		run("text scale in predicates", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var text string
			var size, same, explicit, equal, inRange, sum int
			row := conn.QueryRowContext(ctx, `select concat('',1/3), length(concat('',1/3)),
 length(concat('',1/3))=6, length(concat('',cast(1/3 as decimal(24,4))))=6,
 1/3=0.3333, 1/3 between 0.3333 and 0.3333, length(concat('',1/3+1/3))=6`)
			require.NoError(t, row.Scan(&text, &size, &same, &explicit, &equal, &inRange, &sum))
			require.Equal(t, "0.3333", text)
			require.Equal(t, []int{6, 1, 1, 0, 0, 1}, []int{size, same, explicit, equal, inRange, sum})
		})
		run("rounding consumes working precision", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var floor, same, control, ceil, converted int
			row := conn.QueryRowContext(ctx, "select floor(32767/32768), floor(32767/32768)=0, floor(32766/32768), ceil(-32767/32768), floor(cast(32767/32768 as decimal(24,4)))")
			require.NoError(t, row.Scan(&floor, &same, &control, &ceil, &converted))
			require.Equal(t, []int{0, 1, 0, 0, 1}, []int{floor, same, control, ceil, converted})
			var rounded, truncated, wideRound, wideTruncate string
			row = conn.QueryRowContext(ctx, "select round(16383/32768), truncate(32767/32768,0), round(1/3,6), truncate(1/3,6)")
			require.NoError(t, row.Scan(&rounded, &truncated, &wideRound, &wideTruncate))
			require.Equal(t, []string{"0", "0", "0.3333", "0.3333"}, []string{rounded, truncated, wideRound, wideTruncate})
			// Conditional results keep the working quotient for rounding and
			// arithmetic consumers and still display at the session scale.
			var viaCoalesce, coalesceControl, viaIfNull, viaIf int
			var conditionalSum string
			row = conn.QueryRowContext(ctx, "select floor(coalesce(32767/32768,32767/32768)), floor(coalesce(32766/32768,32766/32768)), floor(ifnull(32767/32768,0)), floor(if(1,32767/32768,0)), coalesce(1/3,1/3)+0")
			require.NoError(t, row.Scan(&viaCoalesce, &coalesceControl, &viaIfNull, &viaIf, &conditionalSum))
			require.Equal(t, []int{0, 0, 0, 0}, []int{viaCoalesce, coalesceControl, viaIfNull, viaIf})
			require.Equal(t, "0.3333", conditionalSum)
			var signDirect, signConditional, signNegative, signControl, signEqual int
			row = conn.QueryRowContext(ctx, "select sign(1/32768), sign(coalesce(1/32768,2/32768)), sign(-1/32768), sign(2/32768), sign(1/32768)=1")
			require.NoError(t, row.Scan(&signDirect, &signConditional, &signNegative, &signControl, &signEqual))
			require.Equal(t, []int{1, 1, -1, 1, 1}, []int{signDirect, signConditional, signNegative, signControl, signEqual})
		})
		run("decimal truth operands", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var selected, compared, control, zero, negated, branch int
			var unknown sql.NullBool
			row := conn.QueryRowContext(ctx, `select if(1/32768,10,20), if(1/32768,10,20)=10,
 if(2/32768,10,20), if(0/32768,10,20), not (1/32768),
 case when -1/32768 then 1 else 0 end, not cast(null as decimal(10,4))
 from src where 1/32768 and coalesce(1/32768,0) is true`)
			require.NoError(t, row.Scan(&selected, &compared, &control, &zero, &negated, &branch, &unknown))
			require.Equal(t, []int{10, 1, 10, 20, 0, 1}, []int{selected, compared, control, zero, negated, branch})
			require.False(t, unknown.Valid)

			// A scalar subquery already exposes its result type before flattening.
			var isZero bool
			row = conn.QueryRowContext(ctx, `select not (select cast(0 as decimal(10,4)))
 from src where (select cast(0.01 as decimal(10,4)))`)
			require.NoError(t, row.Scan(&isZero))
			require.True(t, isZero)
		})
		run("floating inputs preserve working precision", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var id, negative, positive int
			var displayed string
			var sameCell bool
			// ST_GeoHash has two floating-point inputs and an integer length.
			row := conn.QueryRowContext(ctx, `select id, sign(sin(-1/32768)), sign(atan2(1/32768,1)), 1/32768,
 st_geohash(-1/32768,0,11)=st_geohash(-0.000030517,0,11)
 from src where sin(1/32768)>0`)
			require.NoError(t, row.Scan(&id, &negative, &positive, &displayed, &sameCell))
			require.True(t, sameCell)
			require.Equal(t, []int{7, -1, 1}, []int{id, negative, positive})
			require.Equal(t, "0.0000", displayed)
		})
		run("integer consumers round only at the destination", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			// The displayed operands are 0.5000 and 1.0000. Using either
			// displayed value in the filter would incorrectly lose this row.
			row := conn.QueryRowContext(ctx, `select id, cast(-16383/32768 as signed),
 cast(16383/32768 as unsigned), cast(16385/32768 as signed),
 cast(cast(16383/32768 as decimal(12,4)) as signed), 1 div (32769/32768),
 (1/32768) div (1/32768), cast(16383/32768 as char)
 from src where cast(16383/32768 as signed)=0 and (32767/32768) div (32768/32768)=0`)
			var id, neg, unsigned, above, explicit, denominator, tiny int
			var text string
			require.NoError(t, row.Scan(&id, &neg, &unsigned, &above, &explicit, &denominator, &tiny, &text))
			require.Equal(t, []int{7, 0, 0, 1, 1, 0, 1}, []int{id, neg, unsigned, above, explicit, denominator, tiny})
			require.Equal(t, "0.5000", text)
		})
		run("division across query boundaries", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			// The same aggregate is both displayed and consumed at working
			// precision. The registered aggregate itself must remain callable.
			var display string
			var converted, scalar, empty int
			row := conn.QueryRowContext(ctx, `select min(16383/32768),
 cast(min(16383/32768) as signed), (select 32767/32768) div 1,
 cast((select 1/32768 from src where id=0) as signed) is null
 from src having min(16383/32768)<0.5`)
			require.NoError(t, row.Scan(&display, &converted, &scalar, &empty))
			require.Equal(t, "0.5000", display)
			require.Equal(t, []int{0, 0, 1}, []int{converted, scalar, empty})
			// A window over a table scan reads a materialized input, unlike
			// a scalar aggregate or a window without a FROM clause.
			for _, tc := range []struct {
				from string
				want int
			}{{" from src", 1}, {"", 0}} {
				row = conn.QueryRowContext(ctx, "select cast(max(16383/32768) over () as signed), max(16383/32768) over ()"+tc.from)
				require.NoError(t, row.Scan(&converted, &display))
				require.Equal(t, tc.want, converted)
				require.Equal(t, "0.5000", display)
			}
		})
		members, stop := context.WithTimeout(t.Context(), timeout)
		defer stop()
		mustExecAll(t, members, conn,
			"set session div_precision_increment=4",
			"create table members(id int primary key, v int)",
			"insert into members values (1,1),(2,0),(3,null)",
		)

		run("conditional decimal text and ordering", func(t *testing.T, ctx context.Context) {
			// The first arm displays as 0.5000 but sorts below 0.499980.
			stmt, err := conn.PrepareContext(ctx, `select id, if(id=1,16383/32768,0.499980) p,
 cast(case when id=1 then 16383/32768 else 0.499980 end as char),
 cast(if(id=1,16383/32768,0.499980) as signed)
 from members order by p,id limit 1`)
			require.NoError(t, err)
			defer stmt.Close()
			var id, integer int
			var display float64
			var text string
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&id, &display, &text, &integer))
			require.Equal(t, 1, id)
			require.Equal(t, 0.5, display)
			require.Equal(t, "0.5000", text)
			require.Zero(t, integer)

			// A buffered window materializes the common scale.
			var total int
			row := conn.QueryRowContext(ctx, `select if(id=1,16383/32768,0.499980),sum(id) over()
 from members order by id limit 1`)
			require.NoError(t, row.Scan(&display, &total))
			require.Equal(t, 0.499969, display)
			require.Equal(t, 6, total)

			// A text predicate reads the chosen branch. GROUP_CONCAT stores
			// a common-scale value before formatting it.
			tx, err := conn.BeginTx(ctx, nil)
			require.NoError(t, err)
			defer tx.Rollback()
			_, err = tx.ExecContext(ctx, `delete from members
 where concat('v=',if(id=1,1/40000,0.123456))='v=0.0000'`)
			require.NoError(t, err)
			var ids string
			require.NoError(t, tx.QueryRowContext(ctx, `select group_concat(id order by id),
 group_concat(if(id=2,1/40000,0.123456) order by id) from members`).Scan(&ids, &text))
			require.Equal(t, "2,3", ids)
			require.Equal(t, "0.000025,0.123456", text)
		})
		run("aggregate keys and window inputs", func(t *testing.T, ctx context.Context) {
			var distinct, ordinary, materialized int
			var text string
			require.NoError(t, conn.QueryRowContext(ctx, `select count(distinct if(id=1,1/40000,0/40000)),
 sum(1/40000)>0, sum(distinct 1/40000)>0, group_concat(1/32)
 from members where 1/32 = any(select 1/32 union all select null)`).Scan(&distinct, &ordinary, &materialized, &text))
			require.Equal(t, []int{1, 1, 0}, []int{distinct, ordinary, materialized})
			require.Equal(t, "0.0313,0.0313,0.0313", text)
			var first, last, n int
			require.NoError(t, conn.QueryRowContext(ctx, `select cast(min(19999/40000) over () as signed),
 count(*), cast(max(19999/40000) over () as signed) from members`).Scan(&first, &n, &last))
			require.Equal(t, []int{0, 3, 0}, []int{first, n, last})
		})
		run("DISTINCT determines keys before assignment", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "create table keys_out(x decimal(12,9))")
			const keys = "select distinct if(id=1,1/40000,1/50000) from members"
			mustExecAll(t, ctx, conn, "insert into keys_out "+keys)
			var count, positive int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*),max(x)>0 from keys_out").Scan(&count, &positive))
			require.Equal(t, []int{1, 0}, []int{count, positive})
			require.NoError(t, conn.QueryRowContext(ctx, "select ("+keys+")>0").Scan(&positive))
			require.Zero(t, positive)
			// Neither a membership test nor an already unique projection
			// needs to round the value for duplicate elimination.
			require.NoError(t, conn.QueryRowContext(ctx, "select 1/40000 in ("+keys+")").Scan(&positive))
			require.Equal(t, 1, positive)
			var id int
			var display string
			row := conn.QueryRowContext(ctx, "select distinct id,if(id=1,1/40000,0) p from members having p")
			require.NoError(t, row.Scan(&id, &display))
			require.Equal(t, 1, id)
			require.Equal(t, "0.0000", display)
		})
		run("pagination survives HAVING pushdown", func(t *testing.T, ctx context.Context) {
			for _, tc := range []struct {
				query string
				want  int
			}{
				{"select id as p from members having p limit 0", 0},
				{"select 1/40000 as p from members having p limit 1 offset 1", 1},
				{"select v as p from members having p limit 1 offset 1", 0},
			} {
				var n int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from ("+tc.query+") d").Scan(&n), tc.query)
				require.Equal(t, tc.want, n, tc.query)
			}
		})
		run("membership must not change the write set", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "update members set v=99 where 0 in (select 1/40000)")
			mustExecAll(t, ctx, conn, "delete from members where 1/40000 not in (select 1/40000)")
			var ids, values string
			require.NoError(t, conn.QueryRowContext(ctx, `select group_concat(id order by id),
 group_concat(coalesce(v,-1) order by id) from members`).Scan(&ids, &values))
			require.Equal(t, "1,2,3", ids)
			require.Equal(t, "1,0,-1", values)
			// NULL must stay unknown when no arm matches, including nested
			// set operations and binary protocol execution.
			stmt, err := conn.PrepareContext(ctx, `select 1/32 in (select 0 union all (select 1/32 union all select 1)),
 0 not in (select 1/40000 union all select null)`)
			require.NoError(t, err)
			defer stmt.Close()
			var match bool
			var unknown sql.NullBool
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&match, &unknown))
			require.True(t, match)
			require.False(t, unknown.Valid)
		})
		run("numeric consumers and materialized columns", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			var id, rounded int
			var display string
			row := conn.QueryRowContext(ctx, `with d as (select id, 19999/40000 x from src)
 select id, x, cast(x as signed) from d where x<0.5`)
			require.NoError(t, row.Scan(&id, &display, &rounded))
			require.Equal(t, 7, id)
			require.Equal(t, "0.5000", display)
			require.Zero(t, rounded)
			require.NoError(t, conn.QueryRowContext(ctx, `select cast(x as signed)
 from (select 19999/40000 x from src limit 1) d`).Scan(&rounded))
			require.Equal(t, 1, rounded)
			require.NoError(t, conn.QueryRowContext(ctx, "select 1/40000 as p having p").Scan(&display))
			require.Equal(t, "0.0000", display)
		})
		run("assignment preserves the quotient", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			mustExecAll(t, ctx, conn, "create table quotients(i bigint, f double, d decimal(12,9), s varchar(32))")
			mustExecAll(t, ctx, conn, "insert into quotients values (16383/32768, 1/32768, 16383/32768, 1/32)")
			mustExecAll(t, ctx, conn, "insert into quotients select -16383/32768, 1/32768, 16383/32768, 1/32 from src")
			var count int
			require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from quotients
 where i=0 and f>0 and d=0.499969482 and s='0.031250000'`).Scan(&count))
			require.Equal(t, 2, count)
			mustExecAll(t, ctx, conn, "update quotients set i=if(f>0,16383/32768,1), f=-1/32768, s=cast(1/32 as char) where d<0.5")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from quotients where i=0 and f<0 and s='0.0313'").Scan(&count))
			require.Equal(t, 2, count)
		})
		run("arithmetic preserves quotient precision", func(t *testing.T, ctx context.Context) {
			// A complete group of nine has no hidden digits. The integer
			// coefficient still needs room to grow when the scales align.
			mustExecAll(t, ctx, conn, "set session div_precision_increment=9")
			var aligned string
			const whole = "999999999999999999999999999999"
			require.NoError(t, conn.QueryRowContext(ctx,
				"select cast('"+whole+"' as decimal(38,0)) + 1/2").Scan(&aligned))
			require.Equal(t, whole+".500000000", aligned)

			for _, scale := range []int{27, 28, 30} {
				mustExecAll(t, ctx, conn, fmt.Sprintf("set session div_precision_increment=%d", scale))
				var sum, reverseSum, diff, reverseDiff, small string
				row := conn.QueryRowContext(ctx, "select 200 + 1/2, 1/2 + 200, 200 - 1/2, 1/2 - 200, 20 + 1/2")
				require.NoError(t, row.Scan(&sum, &reverseSum, &diff, &reverseDiff, &small))
				suffix := ".5" + strings.Repeat("0", scale-1)
				require.Equal(t, "200"+suffix, sum)
				require.Equal(t, sum, reverseSum)
				require.Equal(t, "199"+suffix, diff)
				require.Equal(t, "-"+diff, reverseDiff)
				require.Equal(t, "20"+suffix, small)
				var wide string
				row = conn.QueryRowContext(ctx, "select 1000000000000 + 1/2 from src")
				require.NoError(t, row.Scan(&wide))
				require.Equal(t, "1000000000000"+suffix, wide)

				// A carry or product can overflow at working scale 36 even
				// when each of the input coefficients fits on its own.
				zeros := strings.Repeat("0", scale)
				for _, tc := range []struct{ expr, want string }{
					{"179/2 + 181/2", "180." + zeros},
					{"179/2 - (-181/2)", "180." + zeros},
					{"180/2 - 180/2", "0." + zeros},
					{"(1/2) * 360", "180." + zeros},
					{"(1/2) * 360 = 180", "1"},
					{"cast(179/2 + 181/2 as decimal(10,2))", "180.00"},
					{"360 * (1/2)", "180." + zeros},
					{"(1/2) * -360", "-180." + zeros},
					{"(1/2) * 1000000000000", "500000000000." + zeros},
					{"(90/1) / (1/2)", "180." + strings.Repeat("0", 30)},
					{"(9007199254740992/1) * (1/2)", "4503599627370496." + zeros},
					{"(1/2) * 340", "170." + zeros},
					{"(1/2) * 341", "170" + suffix},
					{"cast(1/3 as decimal(10,2)) * 360", "118.80"},
				} {
					var got string
					require.NoError(t, conn.QueryRowContext(ctx, "select "+tc.expr).Scan(&got), tc.expr)
					require.Equal(t, tc.want, got, tc.expr)
				}
			}
			var rounded, explicit, large string
			row := conn.QueryRowContext(ctx, `select 200 + 1/3 + 1/3,
 200 + cast(1/2 as decimal(38,30)), 100000000 + 1/2 from src`)
			require.NoError(t, row.Scan(&rounded, &explicit, &large))
			require.Equal(t, "200.666666666666666666666666666667", rounded)
			require.Equal(t, "200.500000000000000000000000000000", explicit)
			require.Equal(t, "100000000.500000000000000000000000000000", large)

			// Markers must not expose the six working digits. At scale 36
			// 170 fits on its own but the sum with 0.5 overflows DECIMAL128.
			stmt, err := conn.PrepareContext(ctx, `select id * 100 + 1/2, 1/2 - ?,
 ? + 1/2, ? + 1/3 + 1/3 from src`)
			require.NoError(t, err)
			defer stmt.Close()
			var positive, negative, carry, chained string
			require.NoError(t, stmt.QueryRowContext(ctx, 700, 170, 200).Scan(&positive, &negative, &carry, &chained))
			require.Equal(t, "700.500000000000000000000000000000", positive)
			require.Equal(t, "-699.500000000000000000000000000000", negative)
			require.Equal(t, "170.500000000000000000000000000000", carry)
			require.Equal(t, rounded, chained)
		})
		run("quotient intermediates and aggregate inputs", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "create table amounts (d decimal(38,0), v int)")
			mustExecAll(t, ctx, conn, "insert into amounts values (1,0),(3,0)")
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			// Both coefficients end in a negative low limb. Neither fits in
			// int64, even when the low limb alone would also fit in int32.
			var small, large string
			require.NoError(t, conn.QueryRowContext(ctx, `select
 cast('-18446744073709551617' as decimal(38,0)) * (1/2),
 (1/2) * cast('-18446744078004518912' as decimal(38,0))`).Scan(&small, &large))
			require.Equal(t, "-9223372036854775808.5000", small)
			require.Equal(t, "-9223372039002259456.0000", large)

			var variance, deviation, median float64
			require.NoError(t, conn.QueryRowContext(ctx,
				"select variance(d+0.5), stddev(d-0.5), median(d+0.5) from amounts").
				Scan(&variance, &deviation, &median))
			require.Equal(t, 1.0, variance)
			require.Equal(t, 1.0, deviation)
			require.Equal(t, 2.5, median)

			mustExecAll(t, ctx, conn, "set session div_precision_increment=18")
			var product string
			require.NoError(t, conn.QueryRowContext(ctx, "select (18446744073709551615/1)*10").Scan(&product))
			require.Equal(t, "184467440737095516150.000000000000000000", product)

			mustExecAll(t, ctx, conn, "set session div_precision_increment=30")
			mustExecAll(t, ctx, conn, "update amounts set v=179/2+181/2 where (1/2)*360=180 and d=1")
			var changed int
			require.NoError(t, conn.QueryRowContext(ctx, "select sum(v) from amounts").Scan(&changed))
			require.Equal(t, 180, changed)
		})
		run("nested division preserves predicate and write sets", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "create table quotient_batch (id int primary key, n bigint, d decimal(28,0), hits int default 0)")
			mustExecAll(t, ctx, conn, "insert into quotient_batch(id,n,d) values (1,0,1000000000000)")
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			// The display is zero, but the exact result 2.5e-13 is positive.
			var value string
			var positive, negative, rounded int
			require.NoError(t, conn.QueryRowContext(ctx, `select (n+1/4)/d, (n+1/4)/d>0,
 (n-1/4)/d<0, cast((n+1/4)/d as decimal(12,8))=0 from quotient_batch`).
				Scan(&value, &positive, &negative, &rounded))
			require.Equal(t, "0.00000000", value)
			require.Equal(t, []int{1, 1, 1}, []int{positive, negative, rounded})
			mustExecAll(t, ctx, conn, "update quotient_batch set hits=hits+1 where (n+1/4)/d>0")
			mustExecAll(t, ctx, conn, "delete from quotient_batch where (n+1/4)/d=0")
			var hits int
			require.NoError(t, conn.QueryRowContext(ctx, "select hits from quotient_batch where id=1").Scan(&hits))
			require.Equal(t, 1, hits)

			// Comparing the two quotients only to each other can mask an
			// early rounding to zero. Check each against an independent bound.
			var inline, alias, product, scalar, converted int
			require.NoError(t, conn.QueryRowContext(ctx, `select 10000.0/d>0, v>0,
 (10000.0/d)*0.000001>0, (select 10000.0/d)>0, cast(v as decimal(12,4))>0
 from (select d,10000.0/d v from quotient_batch) s`).
				Scan(&inline, &alias, &product, &scalar, &converted))
			require.Equal(t, []int{1, 1, 1, 1, 0}, []int{inline, alias, product, scalar, converted})
			mustExecAll(t, ctx, conn, "delete from quotient_batch where 10000.0/d in (0,1)")
			require.NoError(t, conn.QueryRowContext(ctx, "select id from quotient_batch").Scan(&hits))
			require.Equal(t, 1, hits)

			// At a group boundary the first division's working and visible
			// scales coincide. A second division still adds precision.
			mustExecAll(t, ctx, conn, "set session div_precision_increment=27")
			mustExecAll(t, ctx, conn, "update quotient_batch set d='1000000000000000000000000000'")
			check := func() {
				t.Helper()
				var id int
				require.NoError(t, conn.QueryRowContext(ctx,
					"select id, (n+3/4)/d, (n+1/4)/d > 0 from quotient_batch order by id").Scan(&id, &value, &positive))
				require.Equal(t, 1, id)
				require.Equal(t, "0."+strings.Repeat("0", 27)+"750", value)
				require.Equal(t, 1, positive)
				mustExecAll(t, ctx, conn, "update quotient_batch set hits=hits+1 where (n+3/4)/d > 0")
			}
			check()
			mustExecAll(t, ctx, conn, "insert into quotient_batch(id,n,d) values (2, 1000000000000, '1000000000000000000000000000')")
			check()
			require.NoError(t, conn.QueryRowContext(ctx, "select hits from quotient_batch where id=1").Scan(&hits))
			require.Equal(t, 3, hits)

			mustExecAll(t, ctx, conn, "set session div_precision_increment=30")
			mustExecAll(t, ctx, conn, "create table wide_divisor(n bigint, d decimal(65,0))")
			mustExecAll(t, ctx, conn, "insert into wide_divisor values (0,'1"+strings.Repeat("0", 64)+"')")
			require.NoError(t, conn.QueryRowContext(ctx, "select (n+1/4)/d>0 from wide_divisor").Scan(&positive))
			require.Equal(t, 1, positive)
			mustExecAll(t, ctx, conn, "insert into wide_divisor values (0,'"+strings.Repeat("9", 65)+"')")
			_, err := conn.ExecContext(ctx, "delete from wide_divisor where (n+1/4)/d=0")
			var rangeErr *mysql.MySQLError
			require.ErrorAs(t, err, &rangeErr)
			require.Equal(t, uint16(1690), rangeErr.Number)
			var remaining int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from wide_divisor").Scan(&remaining))
			require.Equal(t, 2, remaining)
		})
		run("division uses the selected arm before coercion", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			mustExecAll(t, ctx, conn, "create table denominators(id int primary key, n int, d int)")
			mustExecAll(t, ctx, conn, "insert into denominators values (1,1,3),(2,1,3),(3,0,3),(4,0,-3)")
			const different = "(n+1/4)/d <> (n+1/4)/(case when id=2 then 1/2 else d end)"
			stmt, err := conn.PrepareContext(ctx, "select "+different+" from denominators where id=?")
			require.NoError(t, err)
			defer stmt.Close()
			for id, want := range []int{0, 1, 0, 0} {
				var got int
				require.NoError(t, stmt.QueryRowContext(ctx, id+1).Scan(&got))
				require.Equal(t, want, got)
			}
			// The arms can have identical display scales and different
			// working scales. Both forms must select only the second row.
			var changed int
			require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from denominators where
 (n+1/4)/cast(d as decimal(20,4)) <> (n+1/4)/if(id=2,1/2,cast(d as decimal(20,4)))`).Scan(&changed))
			require.Equal(t, 1, changed)
			// Only two fractional operands require a second nine-digit
			// group here. Check the selected rows against a fixed bound.
			var ids string
			require.NoError(t, conn.QueryRowContext(ctx, `select group_concat(id order by id)
 from denominators where abs(1.0/if(id%2=0,cast(d as decimal(12,1)),d))>0.333333333`).Scan(&ids))
			require.Equal(t, "2,4", ids)
			require.NoError(t, conn.QueryRowContext(ctx, `select group_concat(id order by id)
 from denominators where abs(if(id<=2,1.0,1)/if(id%2=0,cast(d as decimal(12,1)),d))>0.333333333`).Scan(&ids))
			require.Equal(t, "2", ids)

			// Read the affected keys inside the transaction. Counts alone
			// cannot tell whether the condition selected the right row.
			mustExecAll(t, ctx, conn, "begin")
			mustExecAll(t, ctx, conn, "delete from denominators where 1.0/cast(d as decimal(12,1)) <> 1.0/cast(d as decimal(12,5))")
			mustExecAll(t, ctx, conn, "delete from denominators where (n+1/4)/abs(d) <> (n+1/4)/(select if(false,1/2,3))")
			require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(id order by id) from denominators").Scan(&ids))
			require.Equal(t, "1,2,3,4", ids)
			for _, divisor := range []string{
				"abs(if(id=2,1/2,d)+0)",
				"(select if(id=2,1/2,abs(d)))",
				"(select if(x.id=2,1/2,abs(x.d)) from denominators x where x.id=t.id)",
				"(select max(if(x.id=2,1/2,abs(x.d))) from denominators x where x.id=t.id)",
			} {
				mustExecAll(t, ctx, conn, "update denominators t set n=n+10 where (n+1/4)/abs(d) <> (n+1/4)/"+divisor)
			}
			require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(n order by id) from denominators").Scan(&ids))
			require.Equal(t, "1,41,0,0", ids)
			mustExecAll(t, ctx, conn, "rollback")
			// A derived filter must not delete equal integer arms because
			// another arm adds fractional digits to the storage type.
			const arm = "select id,n,d,if(id=2,0.250000,d) as v from denominators"
			for _, source := range []string{
				"select distinct id,n,d,if(id=2,0.250000,d) as v from denominators",
				arm + " where id<3 union all " + arm + " where id>=3",
				arm + " where id<3 union all select id,n,d,cast(d as decimal(12,4)) from denominators where id>=3",
			} {
				mustExecAll(t, ctx, conn, "begin")
				mustExecAll(t, ctx, conn, "delete from denominators where id in (select id from ("+source+") q where (n+1/4)/d <> (n+1/4)/v)")
				require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(id order by id) from denominators").Scan(&ids))
				require.Equal(t, "1,3,4", ids, source)
				mustExecAll(t, ctx, conn, "rollback")
			}
			// A predicate using both inputs cannot run inside just one of
			// them. It observes the declared scale of the stored value.
			require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from
 (select distinct id,n,d,if(id=2,0.250000,d) v from denominators) q
 where exists (select 1 from denominators x where x.id=q.id
 and (q.n+1/4)/x.d<>(q.n+1/4)/q.v)`).Scan(&changed))
			require.Equal(t, 4, changed)
			// Equal visible results collapse even when their selected scales differ.
			require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from
 (select distinct if(id=1,3.000000,d) as v from denominators) q`).Scan(&changed))
			require.Equal(t, 2, changed)

			// An alias must behave like its inline operand both with and
			// without a surrounding exact division. A CAST still rounds.
			require.NoError(t, conn.QueryRowContext(ctx, `select count(*) from
 (select d,1.0/d as v,cast(1.0/d as decimal(10,4)) as r from denominators) q
 where v<>1.0/d or abs(1.0/d)<>abs(v) or 1/v<>1/(1.0/d) or (1+1/4)/v<>(1+1/4)/(1.0/d)
 or (1+1/4)/r=(1+1/4)/(1.0/d)`).Scan(&changed))
			require.Zero(t, changed)

			// LIMIT materializes 1/3 as 0.3333. Only that row differs from
			// the inline value. The other rows are already exact.
			require.NoError(t, conn.QueryRowContext(ctx, `select group_concat(id) from
 (select id,if(id=1,1/3,0.3333) v from denominators order by id limit 4) q
 where 1/v<>1/if(id=1,1/3,0.3333)`).Scan(&ids))
			require.Equal(t, "1", ids)

			// MIN and MAX take the scale of the winning row. SUM also
			// includes the fractional row, which wins neither extremum.
			var lo, hi, total int
			require.NoError(t, conn.QueryRowContext(ctx, `select
 (1+1/4)/min(if(id=2,1/2,d)) = (1+1/4)/(-3),
 (1+1/4)/max(if(id=2,1/2,d)) = (1+1/4)/3,
 (1+1/4)/sum(if(id=2,1/2,d)) = (1+1/4)/(7/2) from denominators`).Scan(&lo, &hi, &total))
			require.Equal(t, []int{1, 1, 1}, []int{lo, hi, total})

			// The physical selector is not a fifth CTE column.
			const projected = `with q(label,n,d,v) as
 (select id+100,n,d,if(id=2,1/2,d) from denominators order by id)
 select group_concat(label order by label) from q where `
			for _, filter := range []string{
				"(n+1/4)/d <> (n+1/4)/(v*1)",
				"exists(select 1 from denominators x where x.id+100=q.label and (q.n+1/4)/q.d <> (q.n+1/4)/q.v)",
			} {
				require.NoError(t, conn.QueryRowContext(ctx, projected+filter).Scan(&ids), filter)
				require.Equal(t, "102", ids, filter)
			}
			err = conn.QueryRowContext(ctx, "with q(i,n,d,v,extra) as ("+arm+") select count(*) from q").Scan(&changed)
			require.ErrorContains(t, err, "4 columns available but 5 columns specified")
			// Membership compares one value from each arm, even when
			// the first arm computes its quotient at a row-dependent scale.
			require.NoError(t, conn.QueryRowContext(ctx, `select 0 in (
 select distinct (1+1/4)/if(id=2,0.250000,d) from denominators where id<3
 union all select 0 from denominators where id>=3)`).Scan(&changed))
			require.Equal(t, 1, changed)
			// Hidden precision cannot change a scalar's arity, NULL on
			// empty input, or the error on more than one row.
			var empty sql.NullString
			require.NoError(t, conn.QueryRowContext(ctx, "select (1+1/4)/(select if(id=2,1/2,d) from denominators where id=0)").Scan(&empty))
			require.False(t, empty.Valid)
			err = conn.QueryRowContext(ctx, "select (1+1/4)/(select if(id=2,1/2,d) from denominators)").Scan(&empty)
			var multi *mysql.MySQLError
			require.ErrorAs(t, err, &multi)
			require.Equal(t, uint16(1242), multi.Number)

			// The fractional scales add in the product. At 9+6 the
			// selected quotient needs a fourth group, not three.
			var product string
			require.NoError(t, conn.QueryRowContext(ctx, `select
 cast((n+1/4)/(if(id=1,7/2,d)*1.000000) as decimal(48,30))
 from denominators where id=1`).Scan(&product))
			require.Equal(t, "0.357142857142857142857142857143", product)
			// The storage width of an arithmetic wrapper must not change
			// precision when the quotient reaches the coefficient limit.
			mustExecAll(t, ctx, conn, "set session div_precision_increment=30")
			require.NoError(t, conn.QueryRowContext(ctx, `select group_concat(id order by id)
 from denominators where (n+1/4)/d <> (n+1/4)/((if(id=2,1/2,d)+0)*1)`).Scan(&ids))
			require.Equal(t, "2", ids)
			mustExecAll(t, ctx, conn, "set session div_precision_increment=4")
			_, err = conn.ExecContext(ctx, "delete from denominators where (n+1/4)/if(rand()>0.5,1/2,d)>0")
			require.ErrorContains(t, err, "volatile condition")
			// The same selector is safe when only the numeric value is used.
			const volatileMax = "(select max(if(rand()>=0,1/2,d)) from denominators)"
			require.NoError(t, conn.QueryRowContext(ctx, "select 1+"+volatileMax+">0").Scan(&changed))
			require.Equal(t, 1, changed)
			err = conn.QueryRowContext(ctx, "select (1+1/4)/"+volatileMax).Scan(&empty)
			require.ErrorContains(t, err, "volatile condition")
			mustExecAll(t, ctx, conn, "delete from denominators where "+different)
			require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(id order by id) from denominators").Scan(&ids))
			require.Equal(t, "1,3,4", ids)

			// At increment 1 a DECIMAL sub-division contributes a full group
			// of nine digits, even when selected inside another expression.
			mustExecAll(t, ctx, conn, "set session div_precision_increment=1")
			mustExecAll(t, ctx, conn, "alter table denominators modify d decimal(20,0)")
			mustExecAll(t, ctx, conn, "update denominators set d='1000000000000000000' where id=3")
			var direct, mixed, uniform int
			require.NoError(t, conn.QueryRowContext(ctx, `select (n+1/4)/(d/2)>0,
 (n+1/4)/if(id=1,1/2,d/2)>0, (n+1/4)/if(id=1,d/3,d/2)>0
 from denominators where id=3`).Scan(&direct, &mixed, &uniform))
			require.Equal(t, []int{1, 1, 1}, []int{direct, mixed, uniform})
			// Equal scales still require the unrounded working value.
			require.NoError(t, conn.QueryRowContext(ctx, `select id from
 (select id,n,if(id=1,d/3,d/2) v from denominators) q where id=3 and (n+1/4)/v>0`).Scan(&direct))
			require.Equal(t, 3, direct)
			require.NoError(t, conn.QueryRowContext(ctx, `select (0+1/4)/max(if(id=1,d/3,d/2))>0
 from denominators where id=3`).Scan(&direct))
			require.Equal(t, 1, direct)
		})
		run("precision limits", func(t *testing.T, ctx context.Context) {
			mustExecAll(t, ctx, conn, "set session div_precision_increment=30")
			// 100.5 fits at scale 30 but not at the full working scale of 36.
			// A floating fallback would round the tie to the even integer.
			var direct, nested, negative, match, approximate int64
			var displayed string
			stmt, err := conn.PrepareContext(ctx, `select cast(201/2 as signed), cast(x as signed),
 cast(-2000000000001/2 as signed), x, 0 in (select 201/2), 1e0 < 201/2
 from (select abs(201/2) x from src) d`)
			require.NoError(t, err)
			defer stmt.Close()
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&direct, &nested, &negative, &displayed, &match, &approximate))
			require.Equal(t, []int64{101, 101, -1000000000001, 0, 1}, []int64{direct, nested, negative, match, approximate})
			require.Equal(t, "100.500000000000000000000000000000", displayed)

			// The first coefficient reaches 10^38; the second exceeds 128 bits.
			var boundary, large string
			var zeroDivisor sql.NullString
			row := conn.QueryRowContext(ctx, "select 100000000/1, 1000000000/1, 1/0 from src")
			require.NoError(t, row.Scan(&boundary, &large, &zeroDivisor))
			require.Equal(t, "100000000.000000000000000000000000000000", boundary)
			require.Equal(t, "1000000000.000000000000000000000000000000", large)
			require.False(t, zeroDivisor.Valid)
			var ordinary float64
			row = conn.QueryRowContext(ctx, "select -100000000/1, -id/3, 1/(-0) from src")
			require.NoError(t, row.Scan(&boundary, &ordinary, &zeroDivisor))
			require.Equal(t, "-100000000.000000000000000000000000000000", boundary)
			require.Equal(t, -7.0/3, ordinary)
			require.False(t, zeroDivisor.Valid)
		})
		run("dropped and explicit NULL defaults", func(t *testing.T, ctx context.Context) {
			noDefault := func(err error) {
				t.Helper()
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1364), mysqlErr.Number)
				require.Equal(t, "HY000", string(mysqlErr.SQLState[:]))
			}
			mustExecAll(t, ctx, conn, "create table dst(id int primary key, v int default 7)")
			mustExecAll(t, ctx, conn, "insert into dst(id) values (1)")
			stmt, err := conn.PrepareContext(ctx, "select default(v) from dst where id=?")
			require.NoError(t, err)
			defer stmt.Close()
			var v sql.NullInt64
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&v))
			require.Equal(t, sql.NullInt64{Int64: 7, Valid: true}, v)
			mustExecAll(t, ctx, conn, "alter table dst alter column v drop default")
			mustExecAll(t, ctx, conn, "set session sql_mode=''")
			noDefault(stmt.QueryRowContext(ctx, 1).Scan(&v))
			const insert = "insert into dst(id) select id from src"
			mustExecAll(t, ctx, conn, insert)
			mustExecAll(t, ctx, conn, "delete from dst where id=7 and v is null")
			update, err := conn.PrepareContext(ctx, "update dst set v=default where id=?")
			require.NoError(t, err)
			defer update.Close()
			_, err = update.ExecContext(ctx, 1)
			require.NoError(t, err)
			require.NoError(t, conn.QueryRowContext(ctx, "select v from dst where id=1").Scan(&v))
			require.Equal(t, sql.NullInt64{Valid: true}, v)
			mustExecAll(t, ctx, conn, "update dst set v=7 where id=1")
			mustExecAll(t, ctx, conn, "set session sql_mode='STRICT_TRANS_TABLES'")
			_, err = update.ExecContext(ctx, 1)
			noDefault(err)
			for _, query := range []string{insert, "insert into dst select 2, default(v) from dst where id=1",
				"update dst set v=default(v) where id=1", "update dst set v=default order by id limit 1",
				"replace into dst(id) values (1)"} {
				_, err = conn.ExecContext(ctx, query)
				noDefault(err)
			}
			mustExecAll(t, ctx, conn, "update dst set v=default where id=-1")
			mustExecAll(t, ctx, conn, "insert into dst(id) select id from src where id=-1")
			mustExecAll(t, ctx, conn, "set session sql_mode='TRADITIONAL'")
			_, err = conn.ExecContext(ctx, "insert into dst values(2,default)")
			noDefault(err)
			mustExecAll(t, ctx, conn, "insert into dst values(2,NULL)")
			mustExecAll(t, ctx, conn, "insert ignore into dst(id) values (3)")
			var count, sum int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(v) from dst").Scan(&count, &sum))
			require.Equal(t, 3, count)
			require.Equal(t, 7, sum)
			mustExecAll(t, ctx, conn, "update ignore dst set v=default order by id limit 1")
			require.NoError(t, conn.QueryRowContext(ctx, "select v from dst where id=1").Scan(&v))
			require.Equal(t, sql.NullInt64{Valid: true}, v)
			mustExecAll(t, ctx, conn, "alter table dst alter column v set default NULL")
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&v))
			require.False(t, v.Valid)
			mustExecAll(t, ctx, conn, "alter table dst alter column v set default 74")
			require.NoError(t, stmt.QueryRowContext(ctx, 1).Scan(&v))
			require.Equal(t, sql.NullInt64{Int64: 74, Valid: true}, v)
			mustExecAll(t, ctx, conn, "insert into dst values (1,-1),(4,default(dst.v)) on duplicate key update v=default(dst.v)")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from dst where v=74").Scan(&count))
			require.Equal(t, 2, count)
			_, err = conn.ExecContext(ctx, "insert into dst values (5,default(other.v))")
			require.ErrorContains(t, err, "unknown table 'other'")

			// Named lookup returns labels. After DROP, ENUM still supports
			// implicit assignment while a named lookup requires a default.
			mustExecAll(t, ctx, conn, "create table choices(id int primary key, e enum('a','b') default 'b', s set('x','y') default 'x,y', j json default null)")
			mustExecAll(t, ctx, conn, "insert into choices(id,j) values(1,'{}')")
			var label, members string
			require.NoError(t, conn.QueryRowContext(ctx, "select default(e),default(s) from choices").Scan(&label, &members))
			require.Equal(t, "b", label)
			require.Equal(t, "x,y", members)
			mustExecAll(t, ctx, conn, "alter table choices alter e drop default")
			noDefault(conn.QueryRowContext(ctx, "select default(e) from choices").Scan(&label))
			mustExecAll(t, ctx, conn, "update choices set e=default")
			mustExecAll(t, ctx, conn, "insert into choices(id) values(2)")
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from choices where e is null").Scan(&count))
			require.Equal(t, 2, count)
			mustExecAll(t, ctx, conn, "alter table choices alter j drop default")
			mustExecAll(t, ctx, conn, "update ignore choices set j=default where id=1")
			var jsonValue string
			require.NoError(t, conn.QueryRowContext(ctx, "select cast(j as char) from choices where id=1").Scan(&jsonValue))
			require.Equal(t, "null", jsonValue)
		})
	})
}

func TestExplicitRangeCollation(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "set names utf8mb4 collate utf8mb4_bin")
		require.NoError(t, err)
		t.Run("scalar subquery in selective range", func(t *testing.T) {
			for _, stmt := range []string{"create database range_subqueries", "create table range_subqueries.t(n int)", "insert into range_subqueries.t values (2),(5)"} {
				_, err := conn.ExecContext(ctx, stmt)
				require.NoError(t, err)
			}
			defer conn.ExecContext(ctx, "drop database range_subqueries")
			rows, err := conn.QueryContext(ctx, `select n,
 case when n>0 then (select max(n) from range_subqueries.t) not between 2 and 10 else false end,
 (select max(n) from range_subqueries.t) not between 2 and 10
 from range_subqueries.t order by n`)
			require.NoError(t, err)
			defer rows.Close()
			for _, want := range []int{2, 5} {
				require.True(t, rows.Next())
				var n, conditional, plain int
				require.NoError(t, rows.Scan(&n, &conditional, &plain))
				require.Equal(t, []int{want, 0, 0}, []int{n, conditional, plain})
			}
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
		for _, tc := range []struct {
			sql  string
			want int
		}{
			{"(select max(n) from (select 2 n union all select 5) t) not between (select min(n) from (select 2 n union all select 5) t) and 10", 0},
			{"'a\t' not between 'a ' collate utf8mb4_bin and 'b'", 1},
			{"'a!' not between 'a ' collate utf8mb4_bin and 'b'", 0},
			{"'a\t' not between 'a ' collate utf8mb4_general_ci and 'b'", 1},
			{"'a!' not between 'a ' collate utf8mb4_general_ci and 'b'", 0},
			{"'a\t' not between 'a ' collate utf8mb4_unicode_ci and 'b'", 1},
			{"'a!' not between 'a ' collate utf8mb4_unicode_ci and 'b'", 0},
			{"'a\t' < 'a ' collate utf8mb4_unicode_ci", 1},
			{"'a\u00a0' = 'a ' collate utf8mb4_unicode_ci", 1},
			{"'Z' not between 'a' collate utf8mb4_unicode_ci and 'c'", 1},
			{"'Z' between lower('a' collate utf8mb4_unicode_ci) and 'c'", 0},
			{"'Z' not between lower('a' collate utf8mb4_unicode_ci) and 'c'", 1},
			{"'B' not between 'a' and lower('C' collate utf8mb4_unicode_ci)", 0},
			{"('B' not between null and lower('C' collate utf8mb4_unicode_ci)) is null", 1},
			{"'Z' not between 'a' collate utf8mb4_unicode_ci and 'c' collate utf8mb4_unicode_ci", 1},
			{"'B' between 'a' and 'c' collate utf8mb4_unicode_ci", 1},
			{"'B' between 'a' and 'c'", 0},
			{"'Z' not between null and 'c' collate utf8mb4_unicode_ci", 1},
			{"('B' not between null and 'c' collate utf8mb4_unicode_ci) is null", 1},
			{"'A' not between 'b' collate utf8mb4_general_ci and null", 1},
			{"(null between 'b' collate utf8mb4_general_ci and 'c') is null", 1},
		} {
			var got int
			require.NoError(t, conn.QueryRowContext(ctx, "select "+tc.sql).Scan(&got), tc.sql)
			require.Equal(t, tc.want, got, tc.sql)
		}
	})
}

func TestDatabaseContextAcrossStatements(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const d1 = "database_context_d1"
		const d2 = "database_context_d2"
		exec := func(t *testing.T, statement string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, statement)
			require.NoError(t, err, statement)
		}
		for _, name := range []string{d1, d2} {
			exec(t, "create database "+name)
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if _, err := db.ExecContext(cleanup, "drop database if exists "+name); err != nil {
					t.Error(err)
				}
			}()
		}

		const query = "select database(), schema(), database() is null, schema() is null"
		noDB := sql.NullString{}
		first := sql.NullString{String: d1, Valid: true}
		second := sql.NullString{String: d2, Valid: true}
		check := func(t *testing.T, statement string, want ...sql.NullString) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, statement)
			require.NoError(t, err)
			defer rows.Close()
			for i, expected := range want {
				if i > 0 {
					require.True(t, rows.NextResultSet(), "missing result set %d", i)
				}
				require.True(t, rows.Next())
				var database, schema sql.NullString
				var databaseIsNull, schemaIsNull bool
				require.NoError(t, rows.Scan(&database, &schema, &databaseIsNull, &schemaIsNull))
				require.Equal(t, expected, database)
				require.Equal(t, expected, schema)
				require.Equal(t, !expected.Valid, databaseIsNull)
				require.Equal(t, !expected.Valid, schemaIsNull)
				require.False(t, rows.Next())
				require.NoError(t, rows.Err())
			}
			require.False(t, rows.NextResultSet())
			require.NoError(t, rows.Err())
		}

		check(t, query, noDB)
		t.Run("use", func(t *testing.T) {
			check(t, "use "+d1+"; "+query, first)
		})
		t.Run("switch", func(t *testing.T) {
			check(t, "use "+d1+"; "+query+"; use "+d2+"; "+query, first, second)
		})
		t.Run("procedure local and qualified columns", func(t *testing.T) {
			exec(t, "use "+d1)
			exec(t, "create table t(id int primary key, x int, v int)")
			exec(t, "insert into t values(1,5,0)")
			exec(t, "create procedure shadow_x() 'begin declare x int default 99; update t set v=x where id=1; select x, t.x, v from t where id=1; end'")
			var local, stored, updated int
			require.NoError(t, conn.QueryRowContext(ctx, "call shadow_x()").Scan(&local, &stored, &updated))
			require.Equal(t, []int{99, 5, 99}, []int{local, stored, updated})
			exec(t, "create procedure upsert_x() 'begin declare x int default 99; insert into t values(1,7,11) as n on duplicate key update v=x*10000+n.x*1000+t.x*10+values(v); end'")
			exec(t, "call upsert_x()")
			require.NoError(t, conn.QueryRowContext(ctx, "select v from t where id=1").Scan(&updated))
			require.Equal(t, 997061, updated)
		})
		t.Run("prepared update count survives time zone rebuild", func(t *testing.T) {
			exec(t, "use "+d1)
			exec(t, "create table count_mode(id int primary key,v int)")
			exec(t, "insert into count_mode values(1,7)")
			exec(t, "set session time_zone='+00:00'")
			exec(t, "set session mo_update_changed_rows=1")
			exec(t, "prepare p_count from 'update count_mode set v=7 where id=1'")
			exec(t, "set session mo_update_changed_rows=0")
			checkCount := func(want int64) {
				t.Helper()
				res, err := conn.ExecContext(ctx, "execute p_count")
				require.NoError(t, err)
				got, err := res.RowsAffected()
				require.NoError(t, err)
				require.Equal(t, want, got)
			}
			checkCount(0)
			exec(t, "set session time_zone='+01:00'")
			checkCount(0)
			exec(t, "update count_mode set v=8 where id=1")
			checkCount(1)
			checkCount(0)
			exec(t, "deallocate prepare p_count")
		})
		t.Run("drop current database", func(t *testing.T) {
			check(t, "use "+d1+"; drop database "+d1+"; "+query, noDB)
		})
		t.Run("separate requests", func(t *testing.T) {
			check(t, query, noDB)
			exec(t, "use "+d2)
			check(t, query, second)
			exec(t, "drop database "+d2)
			check(t, query, noDB)
		})
	})
}

func TestMemberOfDocumentOverMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		const wantErr = "Invalid data type for JSON data in argument 2 to function member of"
		t.Run("NULL precedes document validation", func(t *testing.T) {
			var got sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "select null member of (1)").Scan(&got))
			require.False(t, got.Valid)
			var invalid *mysql.MySQLError
			err := conn.QueryRowContext(ctx, "select 1 member of (1)").Scan(&got)
			require.ErrorAs(t, err, &invalid)
			require.Contains(t, invalid.Message, wantErr)
		})

		t.Run("parameter type follows each execute", func(t *testing.T) {
			stmt, err := conn.PrepareContext(ctx, "select 1 member of (?)")
			require.NoError(t, err)
			defer stmt.Close()
			var got int64
			var invalid *mysql.MySQLError
			err = stmt.QueryRowContext(ctx, int64(1)).Scan(&got)
			require.ErrorAs(t, err, &invalid)
			require.Contains(t, invalid.Message, wantErr)
			require.NoError(t, stmt.QueryRowContext(ctx, "1").Scan(&got))
			require.Equal(t, int64(1), got)
		})
	})
}

func TestPreparedDoStatementContext(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(s string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, s)
			require.NoError(t, err, s)
		}
		for i, name := range []string{"do_src", "do_live", "do_dst"} {
			exec("create database " + name)
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if _, err := db.ExecContext(cleanup, "drop database "+name); err != nil {
					t.Error(err)
				}
			}()
			exec("create table " + name + ".t(id int)")
			exec(fmt.Sprintf("insert into %s.t values (%d)", name, i+1))
		}
		exec("use do_live")
		t.Run("view", func(t *testing.T) {
			_, err := conn.ExecContext(ctx, "prepare noop from 'do 1'")
			require.NoError(t, err)
			const create = "create view v as select 1"
			_, err = conn.ExecContext(ctx, "execute noop; "+create)
			require.NoError(t, err)
			var value int
			require.NoError(t, conn.QueryRowContext(ctx, "select * from v").Scan(&value))
			require.Equal(t, 1, value)
			var name, ddl, charset, collation string
			require.NoError(t, conn.QueryRowContext(ctx, "show create view v").Scan(&name, &ddl, &charset, &collation))
			require.Equal(t, "v", name)
			require.Equal(t, create, strings.TrimSuffix(ddl, ";"))

			// Keep a quoted semicolon inside the view and exclude the trailing DO.
			_, err = conn.ExecContext(ctx, "execute noop; alter view v as select 'a;b' as x; do 2")
			require.NoError(t, err)
			var result string
			require.NoError(t, conn.QueryRowContext(ctx, "select * from v").Scan(&result))
			require.Equal(t, "a;b", result)
		})
		t.Run("quoted comment in view", func(t *testing.T) {
			const create = "create view quoted_v as select 'a/*keep*/b' as x"
			_, err := conn.ExecContext(ctx, "do 1; "+create)
			require.NoError(t, err)
			var result string
			require.NoError(t, conn.QueryRowContext(ctx, "select x from quoted_v").Scan(&result))
			require.Equal(t, "a/*keep*/b", result)
		})

		exec("use do_src")
		exec("set enable_remap_hint=1")
		exec(`set remap_rewrites='{"remapdb":{"do_src":"do_dst"}}'`)
		const stmt = "do @x := (select max(id) from t), @q := (select max(id) from do_src.t)"
		exec("prepare d from '" + stmt + "'")
		binary, err := conn.PrepareContext(ctx, stmt)
		require.NoError(t, err)
		defer binary.Close()
		exec("use do_live")
		for _, protocol := range []string{"execute", "com_stmt_execute"} {
			t.Run(protocol, func(t *testing.T) {
				_, err := conn.ExecContext(ctx, "set @x = 0, @q = 0")
				require.NoError(t, err)
				if protocol == "execute" {
					_, err = conn.ExecContext(ctx, "execute d")
				} else {
					_, err = binary.ExecContext(ctx)
				}
				require.NoError(t, err)
				var x, qualified, live int
				var current string
				require.NoError(t, conn.QueryRowContext(ctx, "select @x, @q, database(), (select max(id) from t)").Scan(&x, &qualified, &current, &live))
				require.Equal(t, 3, x)
				require.Equal(t, 3, qualified)
				require.Equal(t, "do_live", current)
				require.Equal(t, 2, live)
			})
		}
	})
}

// SHOW PITR reads a system-owned catalog while filtering on the requesting
// tenant. Planning must preserve that read scope through compilation without
// carrying it into the next frontend request.
func TestShowPitrPreservesTenantRouting(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		system, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer system.Close()
		defer func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			for _, statement := range []string{"drop account if exists pitr_scope_regression", "drop pitr if exists pitr_scope_sys"} {
				if _, err := system.ExecContext(cleanup, statement); err != nil {
					t.Errorf("%s: %v", statement, err)
				}
			}
		}()
		_, err = system.ExecContext(ctx, "create account pitr_scope_regression admin_name='admin' identified by '111'")
		require.NoError(t, err)
		_, err = system.ExecContext(ctx, "create pitr pitr_scope_sys for cluster range 1 'd'")
		require.NoError(t, err)
		tenant, err := sql.Open("mysql", fmt.Sprintf("pitr_scope_regression#admin#accountadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer tenant.Close()
		conn, err := tenant.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "create pitr pitr_scope_tenant for account range 2 'd'")
		require.NoError(t, err)
		for _, query := range []string{"show pitr", "show pitr where pitr_name='pitr_scope_tenant'"} {
			func() {
				rows, err := conn.QueryContext(ctx, query)
				require.NoError(t, err, query)
				defer rows.Close()
				var got []string
				for rows.Next() {
					var name, created, modified, level, account, database, table, length, unit string
					require.NoError(t, rows.Scan(&name, &created, &modified, &level, &account, &database, &table, &length, &unit))
					got = append(got, name+":"+level+":"+account+":"+database+":"+table+":"+length+":"+unit)
				}
				require.NoError(t, rows.Err())
				require.Equal(t, []string{"pitr_scope_tenant:account:pitr_scope_regression:*:*:2:d"}, got)
			}()
			var account string
			require.NoError(t, conn.QueryRowContext(ctx, "select current_account_name()").Scan(&account))
			require.Equal(t, "pitr_scope_regression", account)
			_, err = conn.ExecContext(ctx, "select * from mo_catalog.mo_pitr")
			var sqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &sqlErr)
			require.Equal(t, uint16(moerr.ER_NO_SUCH_TABLE), sqlErr.Number)
			require.Contains(t, sqlErr.Message, `table "mo_pitr" does not exist`, "a later direct query must use the tenant catalog")
		}
	})
}

func TestShowCollationTextAndPreparedFilters(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		read := func(t *testing.T, rows *sql.Rows) [][7]string {
			t.Helper()
			var result [][7]string
			for rows.Next() {
				var row [7]string
				require.NoError(t, rows.Scan(&row[0], &row[1], &row[2], &row[3], &row[4], &row[5], &row[6]))
				result = append(result, row)
			}
			return result
		}
		for _, tc := range []struct {
			query string
			want  [][7]string
		}{
			{"show collation like '%bin' where Charset = 'utf8mb4'", [][7]string{
				{"utf8mb4_0900_bin", "utf8mb4", "309", "", "Yes", "1", "NO PAD"},
				{"utf8mb4_bin", "utf8mb4", "46", "", "Yes", "1", "NO PAD"},
			}},
			{"show collation where Collation = 'utf8mb4_0900_ai_ci'", [][7]string{
				{"utf8mb4_0900_ai_ci", "utf8mb4", "255", "Yes", "Yes", "0", "NO PAD"},
			}},
			{"show collation like '%bin' where Collation = 'utf8mb4_0900_ai_ci'", nil},
		} {
			t.Run(tc.query, func(t *testing.T) {
				rows, err := db.QueryContext(ctx, tc.query)
				require.NoError(t, err)
				defer rows.Close()
				require.ElementsMatch(t, tc.want, read(t, rows))
				require.NoError(t, rows.Err())
				stmt, err := db.PrepareContext(ctx, tc.query)
				require.NoError(t, err)
				defer stmt.Close()
				preparedRows, err := stmt.QueryContext(ctx)
				require.NoError(t, err)
				defer preparedRows.Close()
				require.ElementsMatch(t, tc.want, read(t, preparedRows))
				require.NoError(t, preparedRows.Err())
			})
		}
	})
}

func TestPartitionPrefixAndQuotedViewHeader(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		exec := func(q string) { _, err := db.ExecContext(ctx, q); require.NoError(t, err, q) }
		exec("create database prefix_headers")
		defer func() {
			cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			_, err := db.ExecContext(cleanup, "drop database if exists prefix_headers")
			require.NoError(t, err)
		}()
		exec("use prefix_headers")
		exec("create table demo_index_log(i int) partition by hash(i) partitions 2")
		exec("create table demo_index_plain(i int, key idx(i))")
		for name, want := range map[string]int{"demo_index_log": 2, "demo_index_plain": 1, "__mo_index_": 0} {
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from information_schema.partitions where table_schema='prefix_headers' and left(table_name,?)=?", len(name), name).Scan(&count))
			require.Equal(t, want, count, name)
		}
		for i, sep := range []string{"", " "} {
			name := fmt.Sprintf("view%d", i)
			exec("CREATE VIEW \x60" + name + "\x60" + sep + "AS SELECT i AS k FROM demo_index_plain WITH LOCAL CHECK OPTION")
			var def string
			require.NoError(t, db.QueryRowContext(ctx, "select view_definition from information_schema.views where table_schema='prefix_headers' and table_name=?", name).Scan(&def))
			require.Equal(t, "SELECT i AS k FROM demo_index_plain", def)
		}
		exec("create table mixed(a varchar(20), b varchar(20) collate utf8_general_ci) default charset=latin1")
		var metadata string
		require.NoError(t, db.QueryRowContext(ctx, "select group_concat(concat(character_set_name, ':', collation_name) order by ordinal_position) from information_schema.columns where table_schema='prefix_headers' and table_name='mixed'").Scan(&metadata))
		require.Equal(t, "latin1:latin1_swedish_ci,utf8:utf8_general_ci", metadata)

		for i, tc := range []struct{ suffix, want string }{
			{" -- WITH LOCAL CHECK OPTION\n;", "NONE"},
			{" WITH /*policy*/ LOCAL CHECK OPTION", "LOCAL"},
			{" # WITH CHECK OPTION\n;", "NONE"},
		} {
			name := fmt.Sprintf("comment%d", i)
			body := "SELECT i FROM demo_index_plain WHERE '/*text*/'='/*text*/'"
			exec("CREATE VIEW " + name + " AS " + body + tc.suffix)
			var def, option string
			require.NoError(t, db.QueryRowContext(ctx, "select view_definition, check_option from information_schema.views where table_schema='prefix_headers' and table_name=?", name).Scan(&def, &option))
			require.Equal(t, tc.want, option)
			require.Equal(t, body, def)
		}
		exec("create table string_filter(i int, code varchar(20))")
		// The reader's mode differs from the creator's. A backslash is the
		// final character of the string, not an escape for the closing quote.
		body := `SELECT i FROM string_filter WHERE code='a\'`
		exec("set sql_mode='NO_BACKSLASH_ESCAPES'")
		exec("CREATE VIEW real_option AS " + body + " WITH /*policy*/ LOCAL CHECK OPTION")
		exec("CREATE VIEW fake_option AS " + body + " -- WITH LOCAL CHECK OPTION\n;")
		exec("CREATE VIEW slash_option AS " + body + " // WITH CHECK OPTION\n;")
		exec("set sql_mode=''")
		for _, tc := range []struct{ name, want string }{
			{"real_option", "LOCAL"}, {"fake_option", "NONE"}, {"slash_option", "NONE"},
		} {
			var def, option string
			require.NoError(t, db.QueryRowContext(ctx, "select view_definition, check_option from information_schema.views where table_schema='prefix_headers' and table_name=?", tc.name).Scan(&def, &option))
			require.Equal(t, tc.want, option, tc.name)
			require.Equal(t, body, def, tc.name)
		}
		for j, gap := range []string{"", " "} {
			name := fmt.Sprintf("literal%d", j)
			body := "SELECT i FROM string_filter WHERE code='active'"
			exec("CREATE VIEW " + name + " AS " + body + gap + "WITH LOCAL CHECK OPTION")
			var def, option string
			require.NoError(t, db.QueryRowContext(ctx, "select view_definition, check_option from information_schema.views where table_schema='prefix_headers' and table_name=?", name).Scan(&def, &option))
			require.Equal(t, "LOCAL", option, name)
			require.Equal(t, body, def, name)
		}

		exec("set sql_mode='ANSI_QUOTES'")
		for i, quote := range []string{"\x60", `"`} {
			for j, gap := range []string{"", " "} {
				name := fmt.Sprintf("quoted%d%d", i, j)
				body := "SELECT i AS k FROM " + quote + "demo_index_plain" + quote
				exec("CREATE VIEW " + quote + name + quote + gap + "AS " + body + gap + "WITH LOCAL CHECK OPTION")
				var def, option string
				require.NoError(t, db.QueryRowContext(ctx, "select view_definition, check_option from information_schema.views where table_schema='prefix_headers' and table_name=?", name).Scan(&def, &option))
				require.Equal(t, "LOCAL", option, name)
				require.Equal(t, body, def, name)
			}
		}
	})
}

func TestShowGrantsIncludesDirectAndRolePrivileges(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		exec := func(q string) {
			t.Helper()
			_, err := db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		exec("create database grant_inventory")
		defer exec("drop database grant_inventory")
		exec("create table grant_inventory.t (id int primary key)")
		exec("create role inventory_role")
		defer exec("drop role inventory_role")
		exec("create user inventory_user identified by 'InventoryPass123!'")
		defer exec("drop user inventory_user")
		exec("grant inventory_role to inventory_user")
		exec("grant insert on table grant_inventory.t to inventory_role")

		grants := func() []string {
			t.Helper()
			rows, err := db.QueryContext(ctx, "show grants for 'inventory_user'@'%'")
			require.NoError(t, err)
			defer rows.Close()
			var result []string
			for rows.Next() {
				var row string
				require.NoError(t, rows.Scan(&row))
				result = append(result, row)
			}
			require.NoError(t, rows.Err())
			return result
		}
		const target = " `inventory_user`@`localhost`"
		inherited := grants()
		require.Contains(t, inherited, "GRANT insert ON table d.t"+target)
		exec("grant select on table grant_inventory.t to 'inventory_user'@'%'")
		exec("grant update on table grant_inventory.* to inventory_user")
		tableGrant := "GRANT select ON table d.t" + target
		databaseGrant := "GRANT update ON table d.*" + target
		require.ElementsMatch(t, append(inherited, tableGrant, databaseGrant), grants())
		exec("revoke select on table grant_inventory.t from inventory_user")
		require.ElementsMatch(t, append(inherited, databaseGrant), grants())
		exec("revoke update on table grant_inventory.* from 'inventory_user'@'%'")
		require.ElementsMatch(t, inherited, grants())
	})
}

func TestKeyColumnUsageReportsDeclaredKeyOrder(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		exec := func(stmt string) {
			t.Helper()
			_, err := db.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}

		exec("CREATE DATABASE key_usage_order")
		defer exec("DROP DATABASE key_usage_order")
		exec("USE key_usage_order")
		exec("CREATE TABLE par(a INT,b INT,c VARCHAR(50),PRIMARY KEY(b,a),UNIQUE KEY uq_a(a,b),UNIQUE KEY prefix_c(c(10)),KEY regular_a(a))")
		exec("CREATE TABLE ch(id INT PRIMARY KEY,x INT,y INT,CONSTRAINT named_fk FOREIGN KEY(x,y) REFERENCES par(a,b))")
		exec("CREATE TABLE loose(x INT,y INT,KEY ix(x),UNIQUE KEY ux(y))")
		exec("CREATE TABLE demo_index_data(id INT PRIMARY KEY,u INT,UNIQUE KEY uq_demo(u))")
		exec("CREATE TABLE __mo_index_kcu_control(id INT PRIMARY KEY)")
		exec("CREATE TEMPORARY TABLE ephemeral(a INT PRIMARY KEY,b INT UNIQUE)")
		defer exec("DROP TEMPORARY TABLE ephemeral")

		// The control has a cataloged key, so its absence from KEY_COLUMN_USAGE
		// exercises the literal internal-table prefix filter.
		var internalKeys int
		require.NoError(t, db.QueryRowContext(ctx, "SELECT count(*) FROM mo_catalog.mo_indexes i "+
			"JOIN mo_catalog.mo_tables t ON i.table_id=t.rel_id "+
			"JOIN mo_catalog.mo_columns c ON c.att_relname_id=t.rel_id AND c.attname=i.column_name "+
			"WHERE t.account_id=current_account_id() AND c.account_id=t.account_id "+
			"AND t.reldatabase=database() AND t.relname='__mo_index_kcu_control' "+
			"AND i.type='PRIMARY' AND c.att_is_hidden=0").Scan(&internalKeys))
		require.Equal(t, 1, internalKeys)

		rows, err := db.QueryContext(ctx, "SELECT table_name,constraint_name,column_name,ordinal_position,"+
			"position_in_unique_constraint,referenced_column_name FROM information_schema.key_column_usage "+
			"WHERE table_schema=database() ORDER BY table_name,constraint_name,ordinal_position")
		require.NoError(t, err)
		defer rows.Close()
		var actual []string
		for rows.Next() {
			var table, key, column string
			var ordinal int
			var referencedOrdinal sql.NullInt64
			var referencedColumn sql.NullString
			require.NoError(t, rows.Scan(&table, &key, &column, &ordinal, &referencedOrdinal, &referencedColumn))
			prefix := fmt.Sprintf("%s.%s.%s:%d", table, key, column, ordinal)
			require.Equal(t, referencedOrdinal.Valid, referencedColumn.Valid, prefix)
			if referencedOrdinal.Valid {
				prefix += fmt.Sprintf(":%d:%s", referencedOrdinal.Int64, referencedColumn.String)
			}
			actual = append(actual, prefix)
		}
		require.NoError(t, rows.Err())
		require.ElementsMatch(t, []string{
			"ch.named_fk.x:1:1:a", "ch.named_fk.y:2:2:b", "ch.PRIMARY.id:1",
			"demo_index_data.PRIMARY.id:1", "demo_index_data.uq_demo.u:1",
			"loose.ux.y:1", "par.prefix_c.c:1", "par.PRIMARY.b:1", "par.PRIMARY.a:2",
			"par.uq_a.a:1", "par.uq_a.b:2",
		}, actual)
	})
}

func TestSchemataMatchesShowCreateDatabase(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()

		for _, tc := range []struct {
			name, options, charset, collation string
			declared                          bool
		}{
			{"sc_bare", "charset $utf8 collate utf8mb4_bin", "utf8mb4", "utf8mb4_0900_ai_ci", false},
			{"sc_opaque", "collate $$x collate utf8mb4_bin $$", "utf8mb4", "utf8mb4_0900_ai_ci", false},
			{"sc_decoded", `charset utf8 collate _utf8mb4'utf8_bin\t'`, "utf8", "utf8_bin", true},
			{"sc_quoted", "collate $tag$utf8mb4_bin$tag$", "utf8mb4", "utf8mb4_bin", true},
			{"sc_binary", "character set binary", "binary", "binary", true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := db.ExecContext(ctx, "create database "+tc.name+" "+tc.options)
				require.NoError(t, err)
				defer func() {
					_, err := db.ExecContext(ctx, "drop database "+tc.name)
					require.NoError(t, err)
				}()
				var name, ddl, charset, collation string
				require.NoError(t, db.QueryRowContext(ctx, "show create database "+tc.name).Scan(&name, &ddl))
				require.NoError(t, db.QueryRowContext(ctx, "select default_character_set_name, default_collation_name "+
					"from information_schema.schemata where schema_name = ?", tc.name).Scan(&charset, &collation))
				require.Equal(t, tc.charset, charset)
				require.Equal(t, tc.collation, collation)
				if tc.declared {
					require.Contains(t, ddl, "CHARACTER SET "+charset+" COLLATE "+collation)
				} else {
					require.NotContains(t, ddl, " COLLATE ")
				}
			})
		}
	})
}

func TestPreparedSelectIntoUserVariableMySQLProtocol(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		readAmount := func(expected string) {
			t.Helper()
			var amount string
			require.NoError(t, conn.QueryRowContext(ctx, "select @amount").Scan(&amount))
			require.Equal(t, expected, amount)
		}
		exec("create database prepared_select_into")
		defer exec("drop database prepared_select_into")
		exec("use prepared_select_into")
		exec("create table bills(id int primary key, amount decimal(8,2))")
		exec("insert into bills values (1,19.50),(2,22.50)")

		stmt, err := conn.PrepareContext(ctx, "select amount into @amount from bills where id <= ?")
		require.NoError(t, err)
		defer stmt.Close()
		result, err := stmt.ExecContext(ctx, 1)
		require.NoError(t, err)
		affected, err := result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 1, affected)
		readAmount("19.50")

		result, err = stmt.ExecContext(ctx, 0)
		require.NoError(t, err)
		affected, err = result.RowsAffected()
		require.NoError(t, err)
		require.EqualValues(t, 0, affected)
		readAmount("19.50")

		_, err = stmt.ExecContext(ctx, 2)
		require.ErrorContains(t, err, "1172")
		readAmount("19.50")

		exec("prepare select_amount from 'select amount into @amount from bills where id = ?'")
		defer exec("deallocate prepare select_amount")
		exec("set @id=2")
		exec("execute select_amount using @id")
		readAmount("22.50")
	})
}

func TestStandaloneTableValuesAndRowSubquery(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "create database row_query_24500")
		require.NoError(t, err)
		defer conn.ExecContext(ctx, "drop database row_query_24500")
		for _, q := range []string{"use row_query_24500", "create table t(id int primary key,v varchar(8))", "insert into t values (1,'a'),(2,'b')"} {
			_, err = conn.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
		var id int
		var v string
		require.NoError(t, conn.QueryRowContext(ctx, "table t order by id desc limit 1").Scan(&id, &v))
		require.Equal(t, 2, id)
		require.Equal(t, "b", v)
		require.NoError(t, conn.QueryRowContext(ctx, "select * from t where (id,v)=(select id,v from t order by id limit 1)").Scan(&id, &v))
		require.Equal(t, 1, id)
		require.Equal(t, "a", v)
		for _, q := range []string{"values row(?,?)", "table t order by id limit 1"} {
			func() {
				stmt, err := conn.PrepareContext(ctx, q)
				require.NoError(t, err, q)
				defer stmt.Close()
				var args []any
				if strings.Contains(q, "?") {
					args = []any{1, "a"}
				}
				require.NoError(t, stmt.QueryRowContext(ctx, args...).Scan(&id, &v))
				require.Equal(t, 1, id)
				require.Equal(t, "a", v)
			}()
		}
		stmt, err := conn.PrepareContext(ctx, "select (1,'a')=(select id,v from t where id=?)")
		require.NoError(t, err)
		defer stmt.Close()
		for _, key := range []int{1, 2, 3, 1} {
			var got sql.NullBool
			require.NoError(t, stmt.QueryRowContext(ctx, key).Scan(&got))
			require.Equal(t, sql.NullBool{Bool: key == 1, Valid: key != 3}, got)
		}
		for _, tc := range []struct {
			query string
			want  sql.NullBool
		}{
			{"select (1,2)=(select 1,2)", sql.NullBool{Bool: true, Valid: true}},
			{"select (1,2)=(select 1,3)", sql.NullBool{Valid: true}},
			{"select (1,2)=(select 1,null)", sql.NullBool{}},
			{"select (1,2)=(select 2,null)", sql.NullBool{Valid: true}},
			{"select (1,2)=(select 1,2 limit 0)", sql.NullBool{}},
			{"select (1,2)=(select 1,2 limit 1 offset 1)", sql.NullBool{}},
		} {
			var got sql.NullBool
			require.NoError(t, conn.QueryRowContext(ctx, tc.query).Scan(&got), tc.query)
			require.Equal(t, tc.want, got, tc.query)
			func() {
				prepared, err := conn.PrepareContext(ctx, tc.query)
				require.NoError(t, err, tc.query)
				defer prepared.Close()
				require.NoError(t, prepared.QueryRowContext(ctx).Scan(&got), tc.query)
				require.Equal(t, tc.want, got, tc.query)
			}()
		}
		_, err = conn.ExecContext(ctx, "create table names_24500(id int primary key, ci varchar(15) collate utf8mb4_general_ci, u varchar(15) collate utf8mb4_unicode_ci, b varchar(15) collate utf8mb4_bin)")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into names_24500 values(1,'Alice','Alice','Alice')")
		require.NoError(t, err)
		for _, tc := range []struct {
			col  string
			want bool
		}{{"ci", true}, {"u", true}, {"b", false}} {
			q := fmt.Sprintf(`select (id,%[1]s)=(1,'alice'),
 (id,%[1]s)=(select 1,'alice'),
 (id,%[1]s)<(select 1,'alice'),
 (id,%[1]s)=(select 1,'alice' order by 1 limit 1),
 (id,%[1]s)=(select distinct 1,'alice'),
 (id,%[1]s)=(select 1,'alice' collate utf8mb4_bin order by 1),
 (id,%[1]s)=(select distinct 1,'alice' collate utf8mb4_general_ci),
 (id,%[1]s)<(select id,'alice' from t where id=1 group by 1),
 (id,%[1]s)<(select id,'alice' from t where id=1 group by 1,2),
 (id,%[1]s)=(select id,'alice' collate utf8mb4_bin from t where id=1 group by 1,2),
 (id,%[1]s)=(select id,'alice' collate utf8mb4_general_ci from t where id=1 group by 1,2) from names_24500`, tc.col)
			check := func(row *sql.Row) {
				t.Helper()
				var direct, projected, less, ordered, distinct, explicitBin, explicitCI bool
				var grouped, groupedLiteral, groupedBin, groupedCI bool
				require.NoError(t, row.Scan(&direct, &projected, &less, &ordered, &distinct, &explicitBin, &explicitCI,
					&grouped, &groupedLiteral, &groupedBin, &groupedCI), q)
				require.Equal(t, less, grouped, q)
				require.Equal(t, grouped, groupedLiteral, q)
				require.False(t, groupedBin, q)
				require.True(t, groupedCI, q)
				require.Equal(t, tc.want, direct, q)
				require.Equal(t, direct, projected, q)
				require.Equal(t, !tc.want, less, q)
				require.Equal(t, direct, ordered, q)
				require.Equal(t, direct, distinct, q)
				require.False(t, explicitBin, q)
				require.True(t, explicitCI, q)
			}
			check(conn.QueryRowContext(ctx, q))
			func() {
				prepared, err := conn.PrepareContext(ctx, q)
				require.NoError(t, err)
				defer prepared.Close()
				check(prepared.QueryRowContext(ctx))
			}()
		}
		for _, source := range []string{
			"select id,'alice' as a from t where id=1 group by id,a",
			"select d.id,d.a from (select 1 id,'alice' a) d",
			"with d as (select 1 id,'alice' a) select id,a from d",
			"select 1,'alice' union select 1,'alice'",
			"select 1,'alice' union all select 1,'alice' order by 1 limit 1",
		} {
			var ci, binary bool
			q := fmt.Sprintf("select (id,ci)=(%[1]s), (id,b)=(%[1]s) from names_24500", source)
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&ci, &binary), q)
			require.True(t, ci, q)
			require.False(t, binary, q)
		}
		_, err = conn.ExecContext(ctx, "create sequence seq_24500 start with 1")
		require.NoError(t, err)
		require.NoError(t, conn.QueryRowContext(ctx, "select nextval('seq_24500')").Scan(&id))
		require.Equal(t, 1, id)
		const volatilePrefix = "select (nextval('seq_24500'),2)<(select 2,3)"
		err = conn.QueryRowContext(ctx, volatilePrefix).Scan(&id)
		require.ErrorContains(t, err, "volatile row comparison prefix")
		unexpected, err := conn.PrepareContext(ctx, volatilePrefix)
		if unexpected != nil {
			defer unexpected.Close()
		}
		require.ErrorContains(t, err, "volatile row comparison prefix")
		require.NoError(t, conn.QueryRowContext(ctx, "select currval('seq_24500')").Scan(&id))
		require.Equal(t, 1, id)
		for _, q := range []string{
			"select (1,nextval('seq_24500'))<(select 1,9)",
			"select (nextval('seq_24500'),2)=(select 3,2)",
			"select (1,2)<(select 1,3)",
		} {
			var match bool
			require.NoError(t, conn.QueryRowContext(ctx, q).Scan(&match), q)
			require.True(t, match, q)
		}
		require.NoError(t, conn.QueryRowContext(ctx, "select currval('seq_24500')").Scan(&id))
		require.Equal(t, 3, id)
		for q, code := range map[string]uint16{
			"select (1,'a')=(select id from t limit 1)": 1241,
			"select (1,'a')=(select id,v from t)":       1242,
		} {
			err = conn.QueryRowContext(ctx, q).Scan(&id)
			var me *mysql.MySQLError
			require.ErrorAs(t, err, &me, q)
			require.Equal(t, code, me.Number)
			require.Equal(t, "21000", string(me.SQLState[:]))
		}
	})
}

func TestLiteralConnectionCollation(t *testing.T) {
	RunBaseClusterTests(t, func(c Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		for name, args := range map[string]string{
			"regexp_substr":  "'abc','b',1,1,'4'",
			"regexp_replace": "'abc','b','X',1,1,'4'",
			"regexp_like":    "'abc','b','4'",
			"regexp_instr":   "'abc','b',1,1,0,'4'",
		} {
			_, err := conn.ExecContext(ctx, "select "+name+"("+args+")")
			require.ErrorContains(t, err, "Incorrect arguments to "+name)
		}
		for _, tc := range []struct {
			name string
			want [6]int
		}{
			{"utf8mb4_general_ci", [6]int{1, 1, 0, 1, 0, 0}},
			{"utf8mb4_bin", [6]int{1, 0, 0, 1, 0, 0}},
			{"utf8mb4_0900_ai_ci", [6]int{0, 0, 1, 0, 0, 0}},
		} {
			_, err = conn.ExecContext(ctx, "set names utf8mb4 collate "+tc.name)
			require.NoError(t, err)
			var got [6]int
			err = conn.QueryRowContext(ctx, "select 'a '='a','A '='a','a '>'a','a ' in ('a','b'),'a ' like 'a',binary 'a '='a'").Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5])
			require.NoError(t, err)
			require.Equal(t, tc.want, got, tc.name)
		}
	})
}
