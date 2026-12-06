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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/stretchr/testify/require"
)

func TestEnumPhysicalKeysAndParametersOnRemoteCN(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1) // keep the non-strict mode on the executing session
		execSQLDB(t, ctx, db, "set session sql_mode=''")
		execSQLDB(t, ctx, db, "create table t(g bigint, e enum('a','A') collate utf8mb4_general_ci)")
		execSQLDB(t, ctx, db, "insert into t select (result-1) div 2, case result%2 when 0 then 1 else 2 end from generate_series(1,65536) x")

		previous := plan.GetForceScanOnMultiCN()
		plan.SetForceScanOnMultiCN(true)
		defer plan.SetForceScanOnMultiCN(previous)

		var groups, total, minCount, maxCount int
		err := db.QueryRowContext(ctx, "select count(*),sum(n),min(n),max(n) from (select g,e,count(*) n from t group by g,e) q").
			Scan(&groups, &total, &minCount, &maxCount)
		require.NoError(t, err)
		require.Equal(t, []int{32768, 65536, 2, 2}, []int{groups, total, minCount, maxCount})

		stmt, err := db.PrepareContext(ctx, "select count(*) from t where e=?")
		require.NoError(t, err)
		defer stmt.Close()
		for _, tc := range []struct {
			param any
			want  int
		}{{int64(1), 32768}, {"a", 65536}, {int64(2), 32768}, {nil, 0}} {
			var count int
			require.NoError(t, stmt.QueryRowContext(ctx, tc.param).Scan(&count))
			require.Equal(t, tc.want, count)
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
