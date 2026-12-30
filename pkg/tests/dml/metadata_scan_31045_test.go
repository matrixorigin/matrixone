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
	"fmt"
	"strings"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestMetadataScanPersistedNullCounts(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx := t.Context()
		db := openRetestSQLDB(t, c)
		defer db.Close()
		defer cleanupTestDatabases(t, db, "meta31045")
		execSQLDB(t, ctx, db, "create database meta31045")
		execSQLDB(t, ctx, db, "create table meta31045.t(id int primary key, v varchar(20), n int)")
		// Distinct counts make swaps between columns or objects observable.
		for _, part := range []struct{ start, end, nNulls, vNulls int }{
			{1, 20, 1, 2},
			{21, 50, 3, 4},
		} {
			var vals []string
			for id := part.start; id <= part.end; id++ {
				n, v := fmt.Sprint(id), fmt.Sprintf("'v%d'", id)
				if id-part.start < part.nNulls {
					n = "NULL"
				}
				if id-part.start < part.vNulls {
					v = "NULL"
				}
				vals = append(vals, fmt.Sprintf("(%d,%s,%s)", id, v, n))
			}
			execSQLDB(t, ctx, db, "insert into meta31045.t values "+strings.Join(vals, ","))
			queryStringRows(t, ctx, db, "select mo_ctl('dn','checkpoint','')")
		}
		require.Equal(t, [][]string{{"50", "44", "46"}}, queryStringRows(t, ctx, db, "select count(*),count(v),count(n) from meta31045.t"))
		const scan = "select object_name, col_name, rows_cnt, null_cnt from metadata_scan('meta31045.t','%s') g order by col_name, rows_cnt"
		all := queryStringRows(t, ctx, db, fmt.Sprintf(scan, "*"))
		require.Len(t, all, 6)
		require.NotEqual(t, all[0][0], all[1][0])
		for i, col := range []string{"id", "n", "v"} {
			named := queryStringRows(t, ctx, db, fmt.Sprintf(scan, col))
			require.Equal(t, named, all[2*i:2*i+2], "column %s", col)
			want := [3][2]string{{"0", "0"}, {"1", "3"}, {"2", "4"}}[i]
			require.Equal(t, []string{all[0][0], col, "20", want[0]}, named[0])
			require.Equal(t, []string{all[1][0], col, "30", want[1]}, named[1])
		}

		// Wildcard sizes describe the entire object even when NULL counts
		// make the scan fetch per-column metadata.
		const inventory = "select object_name, col_name, rows_cnt, origin_size, compress_size%s from metadata_scan('meta31045.t','*') g order by col_name, rows_cnt"
		stats := queryStringRows(t, ctx, db, fmt.Sprintf(inventory, ""))
		withNulls := queryStringRows(t, ctx, db, fmt.Sprintf(inventory, ", null_cnt"))
		require.Len(t, stats, len(all))
		require.Len(t, withNulls, len(all))
		for i, row := range stats {
			require.Equal(t, row, withNulls[i][:5])
			require.Equal(t, all[i][3], withNulls[i][5])
		}
		require.Equal(t, [][]string{{"4"}}, queryStringRows(t, ctx, db,
			"select count(*) from metadata_scan('meta31045.t','*') g where null_cnt > 0"))
	})
}
