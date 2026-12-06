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
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

// A retained generated-column contribution is derived, not a separate user
// write. Both candidate admission and final storage must ignore that stale
// intermediate value when deciding whether an automatic timestamp changes.
func TestRepeatedTargetGeneratedOnUpdateFinalImage(t *testing.T) {
	runSQLIntegration(t, func(cluster embed.Cluster) {
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		database := testutils.GetDatabaseName(t)
		_, err = db.ExecContext(ctx, "CREATE DATABASE "+database)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "DROP DATABASE "+database)
		for _, tc := range []struct {
			name, mode, constraint string
		}{
			{"plain", "", ""},
			{"ignore", "IGNORE ", ""},
			{"ignore_check", "IGNORE ", ", CHECK (n <> 0 OR ts = '2000-01-01 00:00:00')"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := database + ".t_" + tc.name
				exec := func(stmt string) {
					t.Helper()
					_, err := db.ExecContext(ctx, stmt)
					require.NoError(t, err, stmt)
				}
				exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, n INT, g INT GENERATED ALWAYS AS (n + 1) STORED, ts TIMESTAMP(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)" + tc.constraint + ")")
				exec("INSERT INTO " + table + " (id,n,ts) VALUES (1,0,'2000-01-01 00:00:00')")
				read := func(wantN, wantG, fixed int) {
					t.Helper()
					var n, g, kept int
					require.NoError(t, db.QueryRowContext(ctx, "SELECT n,g,ts = '2000-01-01 00:00:00' FROM "+table).Scan(&n, &g, &kept))
					require.Equal(t, []int{wantN, wantG, fixed}, []int{n, g, kept})
				}
				// Both aliases address the same row. The second restores n;
				// the generated value and timestamp must match the snapshot.
				exec("UPDATE " + tc.mode + table + " a JOIN " + table + " b ON a.id=b.id SET a.n=1,b.n=0")
				read(0, 1, 1)
				// A genuinely changed image still refreshes and recomputes.
				exec("UPDATE " + tc.mode + table + " a JOIN " + table + " b ON a.id=b.id SET a.n=1,b.n=2")
				read(2, 3, 0)
				var refreshed int
				require.NoError(t, db.QueryRowContext(ctx, "SELECT ts > '2000-01-01 00:00:00' FROM "+table).Scan(&refreshed))
				require.Equal(t, 1, refreshed)
				// Explicit timestamp assignments continue to win on the final image.
				exec("UPDATE " + tc.mode + table + " a JOIN " + table + " b ON a.id=b.id SET a.ts='2010-01-01 00:00:00',b.n=3")
				var n, g, explicit int
				require.NoError(t, db.QueryRowContext(ctx, "SELECT n,g,ts = '2010-01-01 00:00:00' FROM "+table).Scan(&n, &g, &explicit))
				require.Equal(t, []int{3, 4, 1}, []int{n, g, explicit})
			})
		}
	})
}
