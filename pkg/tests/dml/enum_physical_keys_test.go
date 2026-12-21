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

package dml

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mysqlWarningCodes(t *testing.T, ctx context.Context, db *sql.DB) []uint16 {
	t.Helper()
	rows, err := db.QueryContext(ctx, "show warnings")
	require.NoError(t, err)
	defer rows.Close()
	var codes []uint16
	for rows.Next() {
		var level, message string
		var code uint16
		require.NoError(t, rows.Scan(&level, &code, &message))
		codes = append(codes, code)
	}
	require.NoError(t, rows.Err())
	return codes
}

func TestEnumPhysicalKeysAndParametersOnRemoteCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1) // keep the non-strict mode on the executing session
		execSQLDB(t, ctx, db, "set session sql_mode=''")
		t.Run("prefix_in row candidates", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table prefix_input(id int, e enum('abc','bcd') collate utf8mb4_bin, p varchar(8))")
			execSQLDB(t, ctx, db, "insert into prefix_input values (1,'abc','a'),(2,'abc','b'),(3,'bcd',''),(4,null,'a'),(5,'abc',null),(6,'bcd',null)")
			rows, err := db.QueryContext(ctx, `select id, prefix_in(e,p), prefix_in(e,(p,'a')),
				prefix_in(cast(e as char),p) from prefix_input order by id`)
			require.NoError(t, err)
			defer rows.Close()
			truth := func(v bool) sql.NullBool { return sql.NullBool{Bool: v, Valid: true} }
			want := [][2]sql.NullBool{
				{truth(true), truth(true)}, {truth(false), truth(true)}, {truth(true), truth(true)},
				{{}, {}}, {{}, truth(true)}, {{}, {}},
			}
			for i := range want {
				require.True(t, rows.Next())
				var id int
				var scalar, list, castControl sql.NullBool
				require.NoError(t, rows.Scan(&id, &scalar, &list, &castControl))
				require.Equal(t, i+1, id)
				assert.Equal(t, want[i][0], scalar, "scalar candidate, row %d", id)
				assert.Equal(t, want[i][1], list, "candidate list, row %d", id)
				assert.Equal(t, scalar, castControl, "explicit text control, row %d", id)
			}
			assert.False(t, rows.Next())
			require.NoError(t, rows.Err())
		})
		t.Run("expression result collation", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table collation_input(e enum('A') collate utf8mb4_general_ci, b varbinary(4), v varchar(4))")
			execSQLDB(t, ctx, db, "insert into collation_input values ('A', _binary 'a', 'A'), (null, null, null)")
			// A function's result collation comes from its value inputs or its
			// declared result, not every expression it happens to evaluate.
			var got [12]int
			err := db.QueryRowContext(ctx, `select
				(cast(e as char) = 'a') = (cast('A' as char) = 'a'),
				(if(e like 'A%', 'X', 'Y') = 'x') = (if(1, 'X', 'Y') = 'x'),
				upper(e) = 'a', e = _binary 'a', e = binary 'a', e = b,
				e in ('a', _binary 'z'), e in ('a', binary 'z'),
				e like _binary 'a', e like 'a' escape _binary '#',
				e like 'a' escape binary '#', concat(e,v) = 'aa'
				from collation_input where e is not null`).Scan(
				&got[0], &got[1], &got[2], &got[3], &got[4], &got[5],
				&got[6], &got[7], &got[8], &got[9], &got[10], &got[11],
			)
			require.NoError(t, err)
			checks := [...]struct {
				name string
				want int
			}{
				{"CAST result uses its own collation", 1},
				{"IF condition does not determine result collation", 1},
				{"UPPER retains input collation", 1},
				{"coercible binary literal", 1},
				{"binary cast", 0},
				{"binary column", 0},
				{"IN with coercible binary literal", 1},
				{"IN with binary cast", 0},
				{"LIKE coercible binary pattern", 1},
				{"LIKE coercible binary escape", 1},
				{"LIKE binary escape cast", 0},
				{"CONCAT with binary-collated column", 0},
			}
			for i, check := range checks {
				assert.Equal(t, check.want, got[i], check.name)
			}
			var equalNull, likeNull sql.NullBool
			err = db.QueryRowContext(ctx, "select e = _binary 'a', e like _binary 'a' from collation_input where e is null").
				Scan(&equalNull, &likeNull)
			require.NoError(t, err)
			assert.False(t, equalNull.Valid)
			assert.False(t, likeNull.Valid)
			var nullif, ifnull, coalesce, conditional int
			err = db.QueryRowContext(ctx, `select nullif(e,'z')='a', ifnull(e,'Z')='a',
				coalesce(e,'Z')='a', if(e is null,'Z',e)='a'
				from collation_input where e is not null`).Scan(&nullif, &ifnull, &coalesce, &conditional)
			require.NoError(t, err)
			assert.Equal(t, []int{1, 1, 1, 1}, []int{nullif, ifnull, coalesce, conditional})
			var nullifNull sql.NullBool
			err = db.QueryRowContext(ctx, `select nullif(e,'z')='a', ifnull(e,'Z')='a',
				coalesce(e,'Z')='a', if(e is null,'Z',e)='a'
				from collation_input where e is null`).Scan(&nullifNull, &ifnull, &coalesce, &conditional)
			require.NoError(t, err)
			assert.False(t, nullifNull.Valid)
			assert.Equal(t, []int{0, 0, 0}, []int{ifnull, coalesce, conditional})
			var skippedIf, skippedCase int
			err = db.QueryRowContext(ctx, `select if(0,e = _binary 0xFF,1),
				case when 0 then e like _binary 0xFF else 1 end
				from collation_input where e is not null`).Scan(&skippedIf, &skippedCase)
			require.NoError(t, err)
			assert.Equal(t, 1, skippedIf)
			assert.Equal(t, 1, skippedCase)
			execSQLDB(t, ctx, db, "set @escape_character = binary '#'")
			var binaryEscape int
			require.NoError(t, db.QueryRowContext(ctx, "select e like 'a' escape @escape_character from collation_input where e is not null").Scan(&binaryEscape))
			assert.Zero(t, binaryEscape)
			execSQLDB(t, ctx, db, "set session collation_connection='utf8mb4_general_ci'")
			defer execSQLDB(t, ctx, db, "set session collation_connection='default'")
			for _, tc := range []struct {
				value string
				want  int
			}{
				{value: "'a'", want: 1},
				{value: "binary 'a'", want: 0},
			} {
				execSQLDB(t, ctx, db, "set @collation_value="+tc.value)
				var direct, derived int
				require.NoError(t, db.QueryRowContext(ctx, "select e=@collation_value, concat(e,@collation_value)='aa' from collation_input where e is not null").Scan(&direct, &derived))
				assert.Equal(t, tc.want, direct, "direct comparison for %s", tc.value)
				assert.Equal(t, tc.want, derived, "derived comparison for %s", tc.value)
			}
			execSQLDB(t, ctx, db, "set @collation_source=binary 'a'")
			for _, assignment := range []string{
				"cast(@collation_source as char)",
				"(select e from collation_input where e is not null)",
			} {
				execSQLDB(t, ctx, db, "set @collation_value="+assignment)
				var direct, derived int
				require.NoError(t, db.QueryRowContext(ctx, "select e=@collation_value, concat(e,@collation_value)='aa' from collation_input where e is not null").Scan(&direct, &derived))
				assert.Equal(t, []int{1, 1}, []int{direct, derived}, assignment)
			}
			execSQLDB(t, ctx, db, "set @collation_value=1")
			var numeric, numericInText int
			require.NoError(t, db.QueryRowContext(ctx, "select e=@collation_value, concat(e,@collation_value)='a1' from collation_input where e is not null").Scan(&numeric, &numericInText))
			assert.Equal(t, []int{1, 1}, []int{numeric, numericInText})

			// A prepared statement retains the variable type from PREPARE even
			// when a later assignment changes the value's source type.
			execSQLDB(t, ctx, db, "set @collation_value='a'")
			execSQLDB(t, ctx, db, `prepare collation_stmt from "select e=@collation_value, concat(e,@collation_value)='aa' from collation_input where e is not null"`)
			execSQLDB(t, ctx, db, "set @collation_value=binary 'a'")
			var preparedDirect, preparedDerived int
			require.NoError(t, db.QueryRowContext(ctx, "execute collation_stmt").Scan(&preparedDirect, &preparedDerived))
			assert.Equal(t, []int{1, 1}, []int{preparedDirect, preparedDerived})
			execSQLDB(t, ctx, db, "deallocate prepare collation_stmt")
			execSQLDB(t, ctx, db, `prepare collation_stmt from "select e=@collation_value, concat(e,@collation_value)='aa' from collation_input where e is not null"`)
			execSQLDB(t, ctx, db, "set @collation_value='a'")
			require.NoError(t, db.QueryRowContext(ctx, "execute collation_stmt").Scan(&preparedDirect, &preparedDerived))
			assert.Equal(t, []int{0, 0}, []int{preparedDirect, preparedDerived})
			execSQLDB(t, ctx, db, "deallocate prepare collation_stmt")

			// The variable retains its assignment collation. Expressions whose
			// result no longer carries an ENUM domain follow ordinary string
			// behavior, regardless of the input used to produce that result.
			execSQLDB(t, ctx, db, "set @collation_value='a'")
			for _, name := range []string{"utf8mb4_general_ci", "utf8mb4_bin", "utf8mb4_general_ci"} {
				execSQLDB(t, ctx, db, "set session collation_connection='"+name+"'")
				var literal, captured, independent, ordinary int
				require.NoError(t, db.QueryRowContext(ctx, "select cast('A' as char)='a', e=@collation_value, hex(concat(e,'j'))='416a', hex(concat('A','j'))='416a' from collation_input where e is not null").Scan(&literal, &captured, &independent, &ordinary))
				assert.Zero(t, literal, "ordinary CAST preserves the 4.2 baseline: %s", name)
				assert.Equal(t, 1, captured, "assignment collation stays fixed")
				assert.Equal(t, ordinary, independent, "HEX result is independent of the ENUM input: %s", name)
			}

			for _, query := range []string{
				"select e = _binary 0xFF from collation_input where e is not null",
				"select e like _binary 0xFF from collation_input where e is not null",
			} {
				var value any
				err := db.QueryRowContext(ctx, query).Scan(&value)
				var mysqlErr *mysql.MySQLError
				if assert.ErrorAs(t, err, &mysqlErr, query) {
					assert.Equal(t, uint16(3854), mysqlErr.Number, query)
				}
			}
		})
		t.Run("prepared numeric user variable conversion", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table numeric_variable(e enum('A','B'))")
			execSQLDB(t, ctx, db, "insert into numeric_variable values (1),(2)")
			execSQLDB(t, ctx, db, "set @numeric_variable=1")
			execSQLDB(t, ctx, db, `prepare numeric_variable_stmt from "select count(*) from numeric_variable where e=@numeric_variable"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare numeric_variable_stmt")
			for _, tc := range []struct {
				value string
				want  int
				warn  bool
			}{
				{"'1'", 1, false},
				{"'1.9'", 0, false},
				{"'1x'", 1, true},
				{"'foo'", 0, true},
			} {
				execSQLDB(t, ctx, db, "set @numeric_variable="+tc.value)
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "execute numeric_variable_stmt").Scan(&count), tc.value)
				assert.Equal(t, tc.want, count, tc.value)
				codes := mysqlWarningCodes(t, ctx, db)
				if tc.warn {
					assert.Equal(t, []uint16{1292}, codes, tc.value)
				} else {
					assert.Empty(t, codes, tc.value)
				}
			}
			execSQLDB(t, ctx, db, "set @numeric_variable=1")
			execSQLDB(t, ctx, db, `prepare diagnostic_occurrences from "select sum(case when e=@numeric_variable then 1 else 0 end), sum(case when e>@numeric_variable then 1 else 0 end) from numeric_variable"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare diagnostic_occurrences")
			execSQLDB(t, ctx, db, `prepare skipped_diagnostic from "select count(*) from numeric_variable where if(0,e=@numeric_variable,true)"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare skipped_diagnostic")
			execSQLDB(t, ctx, db, "set @numeric_variable='1x'")
			var equal, greater int
			require.NoError(t, db.QueryRowContext(ctx, "execute diagnostic_occurrences").Scan(&equal, &greater))
			require.Equal(t, []int{1, 1}, []int{equal, greater})
			require.Equal(t, []uint16{1292, 1292}, mysqlWarningCodes(t, ctx, db))
			require.NoError(t, db.QueryRowContext(ctx, "execute skipped_diagnostic").Scan(&equal))
			require.Equal(t, 2, equal)
			require.Empty(t, mysqlWarningCodes(t, ctx, db))

			execSQLDB(t, ctx, db, "set max_error_count=0")
			defer execSQLDB(t, ctx, db, "set max_error_count=default")
			require.NoError(t, db.QueryRowContext(ctx, "execute diagnostic_occurrences").Scan(&equal, &greater))
			require.Empty(t, mysqlWarningCodes(t, ctx, db))
		})
		t.Run("CHECK uses result collation", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table collation_checked(e enum('A') collate utf8mb4_general_ci, check(cast(e as char) = 'a'))")
			_, err := db.ExecContext(ctx, "insert into collation_checked values ('A')")
			var mysqlErr *mysql.MySQLError
			if assert.ErrorAs(t, err, &mysqlErr) {
				assert.Equal(t, uint16(3819), mysqlErr.Number)
			}
		})
		t.Run("derived expression collation", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table derived_collation(e enum('A','a') collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into derived_collation values (1),(2)")
			for _, check := range []struct {
				name  string
				query string
				want  int
			}{
				{"derived filter", "select count(*) from (select concat(e,'') x from derived_collation) q where x='a'", 2},
				{"grouping", "select count(*) from (select concat(e,'') x from derived_collation group by x) q", 1},
				{"distinct", "select count(*) from (select distinct concat(e,'') x from derived_collation) q", 1},
				{"count distinct", "select count(distinct concat(e,'')) from derived_collation", 1},
				{"union with null", "select count(*) from (select concat(e,'') x from derived_collation union select null) q", 2},
				{"union all retains duplicates", "select count(*) from (select concat(e,'') x from derived_collation union all select null) q", 3},
				{"intersection", "select count(*) from (select concat(e,'') x from derived_collation intersect select 'a') q", 1},
				{"difference", "select count(*) from (select concat(e,'') x from derived_collation except select 'a') q", 0},
				{"join", "select count(*) from derived_collation l join derived_collation r on concat(l.e,'')=concat(r.e,'')", 4},
			} {
				var got int
				require.NoError(t, db.QueryRowContext(ctx, check.query).Scan(&got), check.name)
				assert.Equal(t, check.want, got, check.name)
			}
		})
		t.Run("ordered and distinct expression values", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table collation_order(id int, e enum('a','A','B') collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into collation_order values(9,1),(1,2),(2,3),(3,null)")
			rows, err := db.QueryContext(ctx, `select id, rank() over (order by concat(e,''))
				from collation_order order by concat(e,''), id`)
			require.NoError(t, err)
			defer rows.Close()
			var ids, ranks []int
			for rows.Next() {
				var id, rank int
				require.NoError(t, rows.Scan(&id, &rank))
				ids, ranks = append(ids, id), append(ranks, rank)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, []int{3, 1, 9, 2}, ids)
			assert.Equal(t, []int{1, 2, 2, 4}, ranks)
			var distinctValues string
			require.NoError(t, db.QueryRowContext(ctx, "select group_concat(distinct concat(e,'') order by concat(e,'')) from collation_order").Scan(&distinctValues))
			assert.Contains(t, []string{"a,B", "A,B"}, distinctValues)
		})
		t.Run("materialized expression collation", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table collation_source(e enum('A','a') collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into collation_source values (1),(2)")
			execSQLDB(t, ctx, db, "create table collation_materialized as select concat(e,'') x from collation_source")
			var matches int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from collation_materialized where x='a'").Scan(&matches))
			assert.Equal(t, 2, matches)
			_, err := db.ExecContext(ctx, "create unique index ux_collation_materialized on collation_materialized(x)")
			var mysqlErr *mysql.MySQLError
			if assert.ErrorAs(t, err, &mysqlErr) {
				assert.Equal(t, uint16(1062), mysqlErr.Number)
			}
		})
		t.Run("binary text collation padding", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table bin_padding(id int, e enum('a') collate utf8mb4_bin)")
			execSQLDB(t, ctx, db, "insert into bin_padding values (1,1),(2,1),(3,null)")
			// CHAR defaults to binary; keep the control byte textual so these
			// expressions test utf8mb4_bin padding rather than bytewise ordering.
			const textControl = "'\x01'"
			var eq, less, controlOrder int
			require.NoError(t, db.QueryRowContext(ctx, `select concat(e,repeat(' ',id))='a',
				concat(e,'')<'a ',concat(e,'')>concat('a',`+textControl+`) from bin_padding where id=1`).
				Scan(&eq, &less, &controlOrder))
			assert.Equal(t, []int{1, 0, 1}, []int{eq, less, controlOrder})
			for _, query := range []string{
				"select count(*) from (select concat(e,repeat(' ',id)) x from bin_padding where e is not null group by x) q",
				"select count(distinct concat(e,repeat(' ',id))) from bin_padding",
			} {
				var count int
				require.NoError(t, db.QueryRowContext(ctx, query).Scan(&count), query)
				assert.Equal(t, 1, count, query)
			}
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from (select concat(e,repeat(' ',id)) x from bin_padding union select 'a') q").Scan(&count))
			assert.Equal(t, 2, count)
			var ordered string
			require.NoError(t, db.QueryRowContext(ctx, `select group_concat(id order by
				concat(e,case when id=1 then '' when id=2 then `+textControl+` else '' end),id) from bin_padding`).Scan(&ordered))
			assert.Equal(t, "3,2,1", ordered)
		})
		execSQLDB(t, ctx, db, "create table t(g bigint, e enum('a','A') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, db, "insert into t select (result-1) div 2, case result%2 when 0 then 1 else 2 end from generate_series(1,65536) x")
		execSQLDB(t, ctx, db, "create table set_seed(e enum('','x'))")
		execSQLDB(t, ctx, db, "insert into set_seed values(0),(1),(2),(null)")
		execSQLDB(t, ctx, db, "create table set_input(id bigint, e enum('','x'))")
		execSQLDB(t, ctx, db, "insert into set_input select result,e from set_seed cross join generate_series(1,16384) x")

		previous := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(previous)
		t.Run("variable assignment from scanned rows", func(t *testing.T) {
			for _, tc := range []struct {
				value string
				want  int
			}{
				{"binary 'a'", 32768},
				{"'a'", 65536},
			} {
				execSQLDB(t, ctx, db, "set @source="+tc.value)
				execSQLDB(t, ctx, db, "set @copy=(select @source from t where g=0 limit 1)")
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*) from t where e=@copy").Scan(&count))
				require.Equal(t, tc.want, count, "source %s", tc.value)
			}
		})

		var groups, total, minCount, maxCount int
		err := db.QueryRowContext(ctx, "select count(*),sum(n),min(n),max(n) from (select g,e,count(*) n from t group by g,e) q").
			Scan(&groups, &total, &minCount, &maxCount)
		require.NoError(t, err)
		require.Equal(t, []int{32768, 65536, 2, 2}, []int{groups, total, minCount, maxCount})

		// UNION's logical ENUM equality folds the two collation-equivalent
		// members but keeps the original representative ordinal and NULL.
		var unionCount, nonNull, ordinalMatches int
		err = db.QueryRowContext(ctx, "select count(*),count(e),sum(case when e+0 in (1,2) then 1 else 0 end) from (select e from t union select null) q").
			Scan(&unionCount, &nonNull, &ordinalMatches)
		require.NoError(t, err)
		require.Equal(t, []int{2, 1, 1}, []int{unionCount, nonNull, ordinalMatches})
		execSQLDB(t, ctx, db, "create table union_dst(e enum('a','A') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, db, "insert into union_dst select e from (select e from t union select null) q")
		err = db.QueryRowContext(ctx, "select count(*),count(e),sum(case when e+0 in (1,2) then 1 else 0 end) from union_dst").
			Scan(&unionCount, &nonNull, &ordinalMatches)
		require.NoError(t, err)
		require.Equal(t, []int{2, 1, 1}, []int{unionCount, nonNull, ordinalMatches})

		var setCount, ordinalSum int
		// Each composite key has two equivalent ENUM representatives; a
		// multi-CN scan must still emit one row per key.
		err = db.QueryRowContext(ctx, "select count(*) from (select g,e from t except select null,null) q").Scan(&setCount)
		require.NoError(t, err)
		require.Equal(t, 32768, setCount)
		// Set membership must distinguish the error ordinal from a declared
		// empty member, including after the input is scanned across CNs.
		err = db.QueryRowContext(ctx, "select count(*),sum(e+0) from (select e from set_input except select null) q").Scan(&setCount, &ordinalSum)
		require.NoError(t, err)
		require.Equal(t, []int{3, 3}, []int{setCount, ordinalSum})
		err = db.QueryRowContext(ctx, "select count(*) from (select e from set_input intersect all (select null union all select null)) q").Scan(&setCount)
		require.NoError(t, err)
		require.Equal(t, 2, setCount)
		err = db.QueryRowContext(ctx, "select count(*) from (select e,id%4 from set_input except select null,0) q").Scan(&setCount)
		require.NoError(t, err)
		require.Equal(t, 15, setCount)

		// Correlated UNION retains each remote input and the correlation key;
		// an empty scalar COUNT still produces zero on the coordinator.
		execSQLDB(t, ctx, db, "create table outer_keys(g bigint)")
		execSQLDB(t, ctx, db, "insert into outer_keys values (0),(1),(32767),(32768),(null)")
		var matches int
		err = db.QueryRowContext(ctx, "select count(*) from outer_keys o where exists ((select e from t where t.g=o.g and e=1) union (select e from t where o.g=t.g and e=2))").Scan(&matches)
		require.NoError(t, err)
		require.Equal(t, 3, matches)
		err = db.QueryRowContext(ctx, "select sum(case when (select count(*) from t where t.g=o.g union select count(*) from t where t.g=o.g) = case when o.g between 0 and 32767 then 2 else 0 end then 1 else 0 end) from outer_keys o").Scan(&matches)
		require.NoError(t, err)
		require.Equal(t, 5, matches)

		// The reused UNION compares its text result, while an inner DISTINCT
		// still needs the ENUM representative and the correlation key.
		err = db.QueryRowContext(ctx, "select count(*),count(e),sum(case when e='' then 1 else 0 end) from (select e from set_input union select e from set_input) q").
			Scan(&setCount, &nonNull, &ordinalSum)
		require.NoError(t, err)
		require.Equal(t, []int{3, 2, 1}, []int{setCount, nonNull, ordinalSum})
		execSQLDB(t, ctx, db, "create table correlation_keys(k bigint)")
		execSQLDB(t, ctx, db, "insert into correlation_keys values (0),(1),(2),(8192),(16384),(16385),(null)")
		err = db.QueryRowContext(ctx, "select count(*) from correlation_keys o where exists ((select distinct e from set_input i where i.id=o.k) union (select distinct e from set_input i where i.id=o.k))").Scan(&matches)
		require.NoError(t, err)
		require.Equal(t, 4, matches)
		err = db.QueryRowContext(ctx, "select count(*) from correlation_keys o where '' in (select distinct e from set_input i where i.id=o.k union select distinct e from set_input i where i.id=o.k)").Scan(&matches)
		require.NoError(t, err)
		require.Equal(t, 4, matches)

		stmt, err := db.PrepareContext(ctx, "select count(*) from t where e=?")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			param any
			want  int
		}{{int64(1), 32768}, {"a", 65536}, {[]byte("a"), 65536}, {int64(2), 32768}, {nil, 0}} {
			var count int
			require.NoError(t, stmt.QueryRowContext(ctx, tc.param).Scan(&count))
			require.Equal(t, tc.want, count)
		}
		likeStmt, err := db.PrepareContext(ctx, "select count(*) from t where e like ?")
		require.NoError(t, err)
		defer likeStmt.Close()
		for _, value := range []any{"a", []byte("a")} {
			var count int
			require.NoError(t, likeStmt.QueryRowContext(ctx, value).Scan(&count))
			require.Equal(t, 65536, count)
		}

		for _, tc := range []struct {
			value string
			query string
			want  int
		}{
			{"1", "e=@v", 32768},
			{"'a'", "e=@v", 65536},
			{"binary 'a'", "e=@v", 32768},
			{"binary 'a'", "e like @v", 32768},
			{"binary 'A'", "e like @v", 32768},
			{"'A'", "e like @v", 65536},
		} {
			execSQLDB(t, ctx, db, "set @v="+tc.value)
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from t where "+tc.query).Scan(&count))
			require.Equal(t, tc.want, count, "@v=%s, %s", tc.value, tc.query)
		}
		t.Run("prepared numeric variable across CNs", func(t *testing.T) {
			execSQLDB(t, ctx, db, "set @remote_numeric=1")
			execSQLDB(t, ctx, db, `prepare remote_numeric_stmt from "select count(*) from t where e=@remote_numeric"`)
			defer execSQLDB(t, ctx, db, "deallocate prepare remote_numeric_stmt")
			execSQLDB(t, ctx, db, "set @remote_numeric='1x'")
			var remoteMatches int
			require.NoError(t, db.QueryRowContext(ctx, "execute remote_numeric_stmt").Scan(&remoteMatches))
			require.Equal(t, 32768, remoteMatches)
			require.Equal(t, []uint16{1292}, mysqlWarningCodes(t, ctx, db), "a statement-constant conversion warns once across CNs")
		})

		// Invalid values occur in several source blocks distributed across CNs.
		// The coordinator must collect their warnings exactly once.
		execSQLDB(t, ctx, db, "create table warning_src(id bigint, v varchar(16))")
		execSQLDB(t, ctx, db, "insert into warning_src select result, case when result%4000=0 then 'bad' else 'a' end from generate_series(1,24000) x")
		execSQLDB(t, ctx, db, "create table warning_dst(id bigint, e enum('a','b'))")
		execSQLDB(t, ctx, db, "insert into warning_dst select id,v from warning_src")
		warningCount := 0
		func() {
			rows, err := db.QueryContext(ctx, "show warnings")
			require.NoError(t, err)
			defer rows.Close()
			for rows.Next() {
				var level, message string
				var code int
				require.NoError(t, rows.Scan(&level, &code, &message))
				require.Equal(t, "Warning", level)
				require.Equal(t, 1265, code)
				require.Contains(t, message, "bad")
				warningCount++
			}
			require.NoError(t, rows.Err())
		}()
		require.Equal(t, 6, warningCount)
		var stored, invalid int
		require.NoError(t, db.QueryRowContext(ctx, "select count(*),sum(case when e+0=0 then 1 else 0 end) from warning_dst").Scan(&stored, &invalid))
		require.Equal(t, []int{24000, 6}, []int{stored, invalid})
	})
}
