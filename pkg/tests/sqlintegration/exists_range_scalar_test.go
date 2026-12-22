// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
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
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// Issue 35582: an EXISTS that becomes a join keeps its value above a scalar
// aggregate that is correlated through a range.
func TestExistsBelowRangeScalar(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx := context.Background()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		execSQLRequire(t, ctx, db, "create database exists_range_scalar_it")
		defer cleanupSQLIntegration(t, cn, "drop database if exists exists_range_scalar_it")
		for _, statement := range []string{
			"use exists_range_scalar_it",
			"create table o(id int primary key, k int)",
			"insert into o values(1,1),(2,4),(3,4),(4,null),(5,0)",
			"create table i(k int, v int)",
			"create table u(k int primary key)",
			"insert into u values(1),(2)",
			"insert into u select result+9 from generate_series(1,40) g",
			"insert into i values(1,5),(2,3),(2,3),(null,9)",
			"insert into i select result+9, 1 from generate_series(1,40) g",
		} {
			execSQLRequire(t, ctx, db, statement)
		}
		read := func(query string) string {
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err, query)
			defer rows.Close()
			columns, err := rows.Columns()
			require.NoError(t, err)
			got := ""
			for rows.Next() {
				values, args := make([]sql.NullInt64, len(columns)), make([]any, len(columns))
				for i := range values {
					args[i] = &values[i]
				}
				require.NoError(t, rows.Scan(args...))
				for i, value := range values {
					if i > 0 {
						got += ":"
					}
					if value.Valid {
						got += fmt.Sprint(value.Int64)
					} else {
						got += "NULL"
					}
				}
				got += " "
			}
			require.NoError(t, rows.Err(), query)
			return got
		}
		const scalar = "(select min(i.v) from i where i.k<=g.k)"
		for _, inner := range []string{"i", "u"} {
			exists := "exists(select 1 from " + inner + " where " + inner + ".k=g.k)"
			for query, want := range map[string]string{
				"select g.id, " + exists + " e, " + scalar + " m from o g":                                              "1:1:5 2:0:3 3:0:3 4:0:NULL 5:0:NULL ",
				"with g as (select id,k from o where id>1) select g.id, " + exists + " e, " + scalar + " m from g":      "2:0:3 3:0:3 4:0:NULL 5:0:NULL ",
				"select g.id, not " + exists + " n, " + exists + " e, " + scalar + " m, " + scalar + "+1 p from o g":    "1:0:1:5:6 2:1:0:3:4 3:1:0:3:4 4:1:0:NULL:NULL 5:1:0:NULL:NULL ",
				"select g.id from o g where (g.id=3 or " + exists + ") and " + scalar + ">1":                            "1 3 ",
				"select e, count(*) n from (select " + exists + " e, " + scalar + " m from o g) x where m>1 group by e": "0:2 1:1 ",
			} {
				got := read(query + " order by 1")
				require.Equal(t, want, got, query)
			}
		}
	})
}
