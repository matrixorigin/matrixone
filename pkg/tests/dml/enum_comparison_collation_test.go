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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestEnumComparisonUsesOperandCollation(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx := t.Context()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "create table t(e enum('A') collate utf8mb4_general_ci, v varchar(4))")
		execSQLDB(t, ctx, db, "insert into t values ('A','a'),(null,null)")
		execSQLDB(t, ctx, db, "create table labels(id int primary key, e enum('','2','1') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, db, "insert ignore into labels values (1,0),(2,1),(3,2),(4,null)")
		execSQLDB(t, ctx, db, "create table binary_labels(e enum('A') collate utf8mb4_bin)")
		execSQLDB(t, ctx, db, "insert into binary_labels values ('A'),(null)")

		t.Run("numeric membership through distinct", func(t *testing.T) {
			var got sql.NullBool
			err := db.QueryRowContext(ctx, "select 1 in (select distinct e from t where e is not null)").Scan(&got)
			require.NoError(t, err)
			require.Equal(t, sql.NullBool{Bool: true, Valid: true}, got)
		})
		t.Run("prepared subquery membership", func(t *testing.T) {
			stmt, err := db.PrepareContext(ctx, "select ? in (select e from t where e is not null)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				name  string
				value any
				want  sql.NullBool
			}{
				{"numeric ordinal", int64(1), sql.NullBool{Bool: true, Valid: true}},
				{"numeric label", "1", sql.NullBool{Valid: true}},
				{"text label", "a", sql.NullBool{Bool: true, Valid: true}},
				{"null", nil, sql.NullBool{}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var got sql.NullBool
					require.NoError(t, stmt.QueryRowContext(ctx, tc.value).Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
			for _, value := range [][]byte{[]byte("A"), []byte("a"), []byte("1")} {
				var membership, direct sql.NullBool
				require.NoError(t, stmt.QueryRowContext(ctx, value).Scan(&membership))
				require.NoError(t, db.QueryRowContext(ctx, "select e=? from t where e is not null", value).Scan(&direct))
				require.Equal(t, direct, membership, "binary parameter %q", value)
			}
			for _, tc := range []struct {
				query string
				value any
				want  sql.NullBool
			}{
				{"select ? not in (select e from t)", int64(1), sql.NullBool{Valid: true}},
				{"select ? not in (select e from t)", int64(2), sql.NullBool{}},
				{"select (?,7) in (select e,7 from t where e is not null)", int64(1), sql.NullBool{Bool: true, Valid: true}},
				{"select (?,7) in (select e,7 from t where e is not null)", "a", sql.NullBool{Bool: true, Valid: true}},
				{"select ? in (select e from (select e from t where e is not null) d)", int64(1), sql.NullBool{Bool: true, Valid: true}},
				{"select ? in (select e from (select distinct e from t where e is not null) d)", "a", sql.NullBool{Bool: true, Valid: true}},
				{"select ? in (select i.e from t i where i.v=o.v) from t o where o.v is not null", int64(1), sql.NullBool{Bool: true, Valid: true}},
				{"select ? in (select i.e from t i where i.v=o.v) from t o where o.v is not null", "a", sql.NullBool{Bool: true, Valid: true}},
			} {
				t.Run(tc.query+fmt.Sprint(tc.value), func(t *testing.T) {
					var got sql.NullBool
					require.NoError(t, db.QueryRowContext(ctx, tc.query, tc.value).Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
		})
		t.Run("explicit text uses ordinary string comparison", func(t *testing.T) {
			for _, value := range []any{int64(1), "1", "A", nil} {
				var membership, ordinary sql.NullBool
				require.NoError(t, db.QueryRowContext(ctx, "select ? in (select cast(e as char) from t where e is not null)", value).Scan(&membership))
				require.NoError(t, db.QueryRowContext(ctx, "select ?=cast('A' as char)", value).Scan(&ordinary))
				require.Equal(t, ordinary, membership, "parameter %v", value)
				require.NoError(t, db.QueryRowContext(ctx, "select ? in (select e from t where e is not null union all select cast('A' as char))", value).Scan(&membership))
				require.Equal(t, ordinary, membership, "UNION parameter %v", value)
			}
		})
		t.Run("distinct preserves empty and numeric labels", func(t *testing.T) {
			stmt, err := db.PrepareContext(ctx, "select ? in (select distinct e from labels where id=?)")
			require.NoError(t, err)
			defer stmt.Close()
			for _, tc := range []struct {
				name  string
				value any
				id    int
				want  sql.NullBool
			}{
				{"zero ordinal", int64(0), 1, sql.NullBool{Bool: true, Valid: true}},
				{"zero is not empty member", int64(0), 2, sql.NullBool{Valid: true}},
				{"empty member ordinal", int64(1), 2, sql.NullBool{Bool: true, Valid: true}},
				{"empty text matches zero", "", 1, sql.NullBool{Bool: true, Valid: true}},
				{"empty text matches member", "", 2, sql.NullBool{Bool: true, Valid: true}},
				{"numeric label", "2", 3, sql.NullBool{Bool: true, Valid: true}},
				{"other numeric label", "1", 3, sql.NullBool{Valid: true}},
				{"null member", int64(1), 4, sql.NullBool{}},
				{"empty result", int64(1), 99, sql.NullBool{Valid: true}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var got sql.NullBool
					require.NoError(t, stmt.QueryRowContext(ctx, tc.value, tc.id).Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
		})
		t.Run("literal subquery comparisons", func(t *testing.T) {
			for _, tc := range []struct {
				query string
				want  sql.NullBool
			}{
				{"select 'z' in (select e from t)", sql.NullBool{}},
				{"select 'z' not in (select e from t)", sql.NullBool{}},
				{"select 'z' in (select e from t where e is not null)", sql.NullBool{Valid: true}},
				{"select 'z' not in (select e from t where e is not null)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'z' in (select e from t where 1=0)", sql.NullBool{Valid: true}},
				{"select 'z' not in (select e from t where 1=0)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'a' in (select e from t)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'á' in (select e from t)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'a  ' in (select e from t)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'a' = any (select e from t)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'z' <> all (select e from t)", sql.NullBool{}},
				{"select 'z' in (select distinct e from t where e is not null)", sql.NullBool{Valid: true}},
				{"select 'a' in (select e from (select e from t where e is not null) d)", sql.NullBool{Bool: true, Valid: true}},
				{"select 'a' in (select i.e from t i where i.v=o.v) from t o where o.v is not null", sql.NullBool{Bool: true, Valid: true}},
				{"select ('z',7) in (select e,7 from t where e is not null)", sql.NullBool{Valid: true}},
				{"select ('a',7) in (select e,7 from t where e is not null)", sql.NullBool{Bool: true, Valid: true}},
				{"select '' in (select e from labels where id=1)", sql.NullBool{Bool: true, Valid: true}},
				{"select '' in (select e from labels where id=2)", sql.NullBool{Bool: true, Valid: true}},
				{"select '' in (select distinct e from labels where id in (1,2))", sql.NullBool{Bool: true, Valid: true}},
				{"select '' not in (select distinct e from labels where id in (1,2,4))", sql.NullBool{Valid: true}},
				{"select binary '2' in (select distinct e from labels where id=3)", sql.NullBool{Bool: true, Valid: true}},
				{"select binary '0' in (select distinct e from labels where id=1)", sql.NullBool{Valid: true}},
				{"select binary 'a' in (select distinct e from t where e is not null)", sql.NullBool{Valid: true}},
				{"select 'a' in (select distinct e from binary_labels where e is not null)", sql.NullBool{Valid: true}},
				{"select '2' in (select e from labels where id=3)", sql.NullBool{Bool: true, Valid: true}},
				{"select '1' < any (select e from labels where id=3)", sql.NullBool{Bool: true, Valid: true}},
				{"select binary 'a' in (select e from t where e is not null)", sql.NullBool{Valid: true}},
				{"select 'z' in (select e from t where e is not null union all select cast('z' as char))", sql.NullBool{Bool: true, Valid: true}},
				{"select 'z' in (select cast(e as char) from t where e is not null)", sql.NullBool{Valid: true}},
			} {
				t.Run(tc.query, func(t *testing.T) {
					var got sql.NullBool
					require.NoError(t, db.QueryRowContext(ctx, tc.query).Scan(&got))
					require.Equal(t, tc.want, got)
				})
			}
		})
		t.Run("text column comparison through distinct", func(t *testing.T) {
			var direct, membership sql.NullBool
			err := db.QueryRowContext(ctx, "select v=e, v in (select distinct e from t where e is not null) from t where v is not null").Scan(&direct, &membership)
			require.NoError(t, err)
			require.Equal(t, direct, membership)
		})

		for _, tc := range []struct {
			collation string
			want      int
		}{
			{"utf8mb4_general_ci", 1},
			{"utf8mb4_bin", 0},
			{"utf8mb4_general_ci", 1},
		} {
			execSQLDB(t, ctx, db, "set session collation_connection='"+tc.collation+"'")
			var direct, nested, column, equalCasts int
			err := db.QueryRowContext(ctx, `select e=cast('a' as char),
				e=coalesce(cast('a' as char),'z'), e=concat(v,''),
				(cast(e as char)='a')=(cast('A' as char)='a') from t where e is not null`).
				Scan(&direct, &nested, &column, &equalCasts)
			require.NoError(t, err)
			require.Equal(t, []int{tc.want, tc.want, 0, 1}, []int{direct, nested, column, equalCasts}, tc.collation)

			var nullResult sql.NullBool
			require.NoError(t, db.QueryRowContext(ctx, "select e=cast('a' as char) from t where e is null").Scan(&nullResult))
			require.False(t, nullResult.Valid)
		}

		execSQLDB(t, ctx, db, `prepare p from "select e=cast('a' as char) from t where e is not null"`)
		defer execSQLDB(t, ctx, db, "deallocate prepare p")
		var got int
		require.NoError(t, db.QueryRowContext(ctx, "execute p").Scan(&got))
		require.Equal(t, 1, got)
		execSQLDB(t, ctx, db, "set session collation_connection='utf8mb4_bin'")
		require.NoError(t, db.QueryRowContext(ctx, "execute p").Scan(&got))
		require.Equal(t, 1, got, "PREPARE retains its bound operand collation")
	})
}

func TestSetCollationAcrossCNs(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		writer, database := openBranchTestDatabase(t, cluster)
		first, err := cluster.GetCNService(0)
		require.NoError(t, err)
		second, err := cluster.GetCNService(1)
		require.NoError(t, err)
		services := [2]cnservice.Service{first.RawService().(cnservice.Service), second.RawService().(cnservice.Service)}
		fence := func(from, to int) {
			t.Helper()
			committed := services[from].GetTxnClient().GetLatestCommitTS()
			require.False(t, committed.IsEmpty())
			_, err := services[to].GetTxnClient().WaitLogTailAppliedAt(ctx, committed)
			require.NoError(t, err)
			require.NoError(t, services[to].GetTxnClient().SyncLatestCommitTS(ctx, committed))
		}

		execSQLDB(t, ctx, writer, "create table t(id int primary key,b set('a','A') collate utf8mb4_bin,c set('a','b') collate utf8mb4_general_ci,e set('') collate utf8mb4_bin,key ix(e))")
		execSQLDB(t, ctx, writer, "insert into t values(1,'A','a',1),(2,'a','b',0)")
		fence(0, 1)
		peer, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s", second.GetServiceConfig().CN.Frontend.Port, database))
		require.NoError(t, err)
		defer peer.Close()
		var binary, equal, empty int
		require.NoError(t, peer.QueryRowContext(ctx, "select cast(b as unsigned),c='A',cast(e as unsigned) from t where id=1").Scan(&binary, &equal, &empty))
		require.Equal(t, []int{2, 1, 1}, []int{binary, equal, empty})
		var name, ddl string
		require.NoError(t, peer.QueryRowContext(ctx, "show create table t").Scan(&name, &ddl))
		require.Contains(t, ddl, "set('')")
		require.Contains(t, ddl, "utf8mb4_general_ci")

		execSQLDB(t, ctx, peer, "update t set c='A,B',e=1 where id=2")
		fence(1, 0)
		require.NoError(t, writer.QueryRowContext(ctx, "select cast(c as unsigned),cast(e as unsigned) from t where id=2").Scan(&equal, &empty))
		require.Equal(t, []int{3, 1}, []int{equal, empty})
		execSQLDB(t, ctx, writer, "delete from t where id=1")
		fence(0, 1)
		require.NoError(t, peer.QueryRowContext(ctx, "select count(*) from t force index(ix) where e=1").Scan(&empty))
		require.Equal(t, 1, empty)
	})
}

func TestColumnCollationBetweenComplement(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx := t.Context()
		db, _ := openBranchTestDatabase(t, c)
		t.Run("scalar and derived Unicode bounds", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table bounds_t(id int primary key, k varchar(16) collate utf8mb4_unicode_ci)")
			execSQLDB(t, ctx, db, "insert into bounds_t values (41,'Maß'),(42,'Mas'),(43,'Other'),(44,null)")
			execSQLDB(t, ctx, db, "create table bounds_src(k varchar(16) collate utf8mb4_unicode_ci, g varchar(16) collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into bounds_src values ('Mas','mas')")
			for _, tc := range []struct {
				projection      string
				inside, outside []int
			}{
				{"lower(k)", []int{42}, []int{41, 43}},
				{"lower(k) collate utf8mb4_general_ci", []int{41, 42}, []int{43}},
				{"g", []int{41, 42}, []int{43}},
				{"g collate utf8mb4_unicode_ci", []int{42}, []int{41, 43}},
				{"'mas'", []int{42}, []int{41, 43}},
				{"lower('MAS')", []int{42}, []int{41, 43}},
			} {
				bound := "(select " + tc.projection + " as v from bounds_src)"
				check := func(from, value string) {
					t.Helper()
					prefix := "select id from " + from + " where k "
					for _, test := range []struct {
						predicate string
						want      []int
					}{
						{"= " + value, tc.inside},
						{"between " + value + " and " + value, tc.inside},
						{"not between " + value + " and " + value, tc.outside},
					} {
						query := prefix + test.predicate + " order by id"
						require.Equal(t, test.want, queryIntColumn(t, ctx, db, query), query)
					}
				}
				check("bounds_t", bound)
				check("bounds_t cross join "+bound+" b", "b.v")
			}
			const scalar = "(select g from bounds_src)"
			execSQLDB(t, ctx, db, "delete from bounds_t where k not between "+scalar+" and "+scalar)
			require.Equal(t, []int{41, 42, 44}, queryIntColumn(t, ctx, db, "select id from bounds_t order by id"))
		})
		t.Run("selective scalar subject", func(t *testing.T) {
			execSQLDB(t, ctx, db, "create table ranges_t(id int primary key, lo varchar(8) collate utf8mb4_general_ci, hi varbinary(8), hi_ci varchar(8) collate utf8mb4_general_ci)")
			execSQLDB(t, ctx, db, "insert into ranges_t values (0,'a','a','a'),(1,'a','c','c'),(2,'a','a','a'),(3,'a',null,null),(4,'a','C','C')")
			execSQLDB(t, ctx, db, "create table subjects_t(v varchar(8), v_ci varchar(8) collate utf8mb4_general_ci, v_bin varbinary(8))")
			execSQLDB(t, ctx, db, "insert into subjects_t values ('b','b','b')")
			// The binary bound wins the collation tie. Only the CI range contains 'b' through 'C'.
			got := fetchDiffRowsAsStrings(t, ctx, db, `select id,
				case when id > 0 then (select max(v) from subjects_t) not between lo and hi else false end,
				case when id > 0 then (select max(v_ci) from subjects_t) not between lo and hi_ci else false end,
				case when id > 0 then (select max(v_bin) from subjects_t) not between lo and hi else false end
				from ranges_t order by id`)
			require.Equal(t, [][]string{
				{"0", "0", "0", "0"}, {"1", "0", "0", "0"}, {"2", "1", "1", "1"},
				{"3", "NULL", "NULL", "NULL"}, {"4", "1", "0", "1"},
			}, got)
		})
		for _, collation := range []string{"utf8mb4_general_ci", "utf8mb4_unicode_ci"} {
			t.Run(collation, func(t *testing.T) {
				tbl := "fees_" + collation
				execSQLDB(t, ctx, db, "create table "+tbl+" (id int primary key, region varchar(12) collate "+collation+", fee int default 0)")
				execSQLDB(t, ctx, db, "insert into "+tbl+"(id,region) values (1,'Berlin'),(2,'Delhi'),(3,'c '),(4,null)")
				// A bytewise range misses Berlin with 'a' and includes Delhi with 'A'.
				for _, lo := range []string{"a", "A"} {
					execSQLDB(t, ctx, db, "update "+tbl+" set fee=fee+10 where region between '"+lo+"' and 'c'")
					execSQLDB(t, ctx, db, "update "+tbl+" set fee=fee+20 where region not between '"+lo+"' and 'c'")
					got := fetchDiffRowsAsStrings(t, ctx, db, "select id,fee from "+tbl+" order by id")
					require.Equal(t, [][]string{{"1", "10"}, {"2", "20"}, {"3", "10"}, {"4", "0"}}, got)
					execSQLDB(t, ctx, db, "update "+tbl+" set fee=0")
				}
			})
		}
	})
}
