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
	"github.com/stretchr/testify/require"
)

func TestEnumCorrelatedUnionWithEquivalentMembers(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		execSQLDB(t, ctx, db, "set session sql_mode=''")
		execSQLDB(t, ctx, db, "create table union_outer(k int)")
		execSQLDB(t, ctx, db, "create table union_inner(k int, e enum('one','ONE','two') collate utf8mb4_general_ci, g int)")
		execSQLDB(t, ctx, db, "insert into union_outer values (1),(2),(3),(4),(null)")
		execSQLDB(t, ctx, db, "insert into union_inner values (1,1,1),(2,2,1),(3,3,1)")

		branch := "select distinct e from union_inner i where i.k<o.k"
		reversed := "select distinct e from union_inner i where o.k>i.k"
		ordinary := "select distinct k from union_inner i where i.k<o.k"
		notEqual := "select distinct e from union_inner i where i.k<>o.k"
		tuple := "select distinct e,g from union_inner i where i.k<o.k"
		upperOnly := "select distinct e from union_inner i where i.k<o.k and i.k=2"
		for _, test := range []struct {
			name, predicate string
			want            int
		}{
			{"exists", "exists ((" + branch + ") union (" + branch + "))", 3},
			{"not exists", "not exists ((" + branch + ") union (" + branch + "))", 2},
			{"exists outer operand first", "exists ((" + reversed + ") union (" + reversed + "))", 3},
			{"exists ordinary values", "exists ((" + ordinary + ") union all (" + ordinary + "))", 3},
			{"exists not equal", "exists ((" + notEqual + ") union (" + notEqual + "))", 4},
			{"in", "'one' in (" + branch + " union " + branch + ")", 3},
			{"in case insensitive", "'ONE' in (" + branch + " union " + branch + ")", 3},
			{"in binary", "binary 'ONE' in (" + upperOnly + " union " + upperOnly + ")", 2},
			{"in binary mismatch", "binary 'one' in (" + upperOnly + " union " + upperOnly + ")", 0},
			{"tuple in case insensitive", "('ONE',1) in (" + tuple + " union " + tuple + ")", 3},
		} {
			t.Run(test.name, func(t *testing.T) {
				var count int
				err := db.QueryRowContext(ctx, "select count(*) from union_outer o where "+test.predicate).Scan(&count)
				require.NoError(t, err)
				require.Equal(t, test.want, count)
			})
		}
		t.Run("grouping uses each outer row's matches", func(t *testing.T) {
			left := "select max(k) from union_inner i where i.k<o.k group by i.g having count(*)>=2"
			right := "select max(k) from union_inner i where i.k<o.k and i.k>0 group by i.g having count(*)>=2"
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from union_outer o where exists (("+left+") union ("+right+"))").Scan(&count))
			require.Equal(t, 2, count)
		})
		scalar := "(select distinct e from union_inner i where i.k<o.k union select distinct e from union_inner i where i.k<o.k)"
		t.Run("scalar equivalent members", func(t *testing.T) {
			var value string
			require.NoError(t, db.QueryRowContext(ctx, "select lower("+scalar+") from union_outer o where k=3").Scan(&value))
			require.Equal(t, "one", value)
		})
		t.Run("scalar distinct values", func(t *testing.T) {
			var value string
			err := db.QueryRowContext(ctx, "select "+scalar+" from union_outer o where k=4").Scan(&value)
			var mysqlErr *mysql.MySQLError
			require.ErrorAs(t, err, &mysqlErr)
			require.Equal(t, uint16(1242), mysqlErr.Number)
		})
		t.Run("duplicate outer rows and empty scalar results", func(t *testing.T) {
			execSQLDB(t, ctx, db, "insert into union_outer values (3)")
			var rows, values int
			query := "select count(*), count(v) from (select " + scalar + " as v from union_outer o where k<=3 or k is null) q"
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&rows, &values))
			require.Equal(t, 5, rows)
			require.Equal(t, 3, values)
		})
		t.Run("prepared text membership", func(t *testing.T) {
			var value bool
			query := "select ? in (" + branch + " union " + branch + ") from union_outer o where o.k=2"
			require.NoError(t, db.QueryRowContext(ctx, query, "ONE").Scan(&value))
			require.True(t, value)
		})
		t.Run("not in preserves null", func(t *testing.T) {
			execSQLDB(t, ctx, db, "insert into union_inner values (4,null,1)")
			branch := "select e from union_inner i where i.k=o.k"
			var value sql.NullBool
			query := "select 'ONE' not in (" + branch + " union " + branch + ") from union_outer o where o.k=4"
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&value))
			require.False(t, value.Valid)
		})
	})
}
