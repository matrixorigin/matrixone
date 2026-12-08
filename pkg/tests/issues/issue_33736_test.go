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

package issues

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue33736ConstantFalseFilterSkipsInput(t *testing.T) {
	runAuthenticatedClusterTest(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()

		count := func(query string) int {
			var n int
			require.NoError(t, db.QueryRowContext(ctx, query).Scan(&n))
			return n
		}
		require.Zero(t, count("select count(*) from generate_series(1,16384) g where 1=0"))
		require.Zero(t, count("select count(*) from generate_series(1,16384) g where null"))
		require.Zero(t, count("select count(*) from generate_series(1,0,1) g"))
		require.Equal(t, 4, count("select count(*) from generate_series(1,4) g where 1=1"))
		require.Equal(t, 2, count("select count(*) from generate_series(1,4) g where 1=0 or g.result>2"))

		rows, err := db.QueryContext(ctx, "select g.result from generate_series(1,16384) g where 1=0")
		require.NoError(t, err)
		require.False(t, rows.Next())
		require.NoError(t, rows.Err())
		require.NoError(t, rows.Close())
		var sum sql.NullInt64
		require.NoError(t, db.QueryRowContext(ctx,
			"select sum(g.result) from generate_series(1,16384) g where 1=0").Scan(&sum))
		require.False(t, sum.Valid)

		stmt, err := db.PrepareContext(ctx, "select count(*) from generate_series(1,16384) g where 1=0")
		require.NoError(t, err)
		defer stmt.Close()
		for range 2 {
			var n int
			require.NoError(t, stmt.QueryRowContext(ctx).Scan(&n))
			require.Zero(t, n)
		}

		for _, predicate := range []string{"1=0", "null"} {
			physical, err := testutils.QueryTextResult(ctx, db,
				"explain phyplan analyze select count(*) from generate_series(1,16384) g where "+predicate)
			require.NoError(t, err)
			require.Contains(t, physical.Text, "tablefunction CallNum:0", physical.Text)
		}
	})
}
