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
	"database/sql"
	"testing"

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
