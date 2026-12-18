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

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestBinaryAssignmentWidthDiagnostics(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		db.SetMaxOpenConns(1)
		for _, tc := range []struct {
			name    string
			typ     string
			fitting string
		}{
			{"fixed", "BINARY(4)", "FF000000"},
			{"variable", "VARBINARY(4)", "FF"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				table := "t_" + tc.name
				execSQLDB(t, ctx, db, "create table "+table+" (v "+tc.typ+")")
				execSQLDB(t, ctx, db, "set session sql_mode='STRICT_TRANS_TABLES'")
				_, err := db.ExecContext(ctx, "insert into "+table+" values (0x6162636465)")
				var mysqlErr *mysql.MySQLError
				require.ErrorAs(t, err, &mysqlErr)
				require.Equal(t, uint16(1406), mysqlErr.Number)
				require.Equal(t, "22001", string(mysqlErr.SQLState[:]))
				var count int
				require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+table).Scan(&count))
				require.Zero(t, count)

				execSQLDB(t, ctx, db, "insert into "+table+" values (0xff)")
				require.Empty(t, mysqlWarningCodes(t, ctx, db))
				var value string
				require.NoError(t, db.QueryRowContext(ctx, "select hex(v) from "+table).Scan(&value))
				require.Equal(t, tc.fitting, value)
				execSQLDB(t, ctx, db, "delete from "+table)

				execSQLDB(t, ctx, db, "insert ignore into "+table+" values (0x6162636465)")
				require.Equal(t, []uint16{1265}, mysqlWarningCodes(t, ctx, db))
				require.NoError(t, db.QueryRowContext(ctx, "select hex(v) from "+table).Scan(&value))
				require.Equal(t, "61626364", value)
				execSQLDB(t, ctx, db, "delete from "+table)

				execSQLDB(t, ctx, db, "set session sql_mode=''")
				for _, literal := range []string{"'abcde'", "0x6162636465"} {
					execSQLDB(t, ctx, db, "insert into "+table+" values ("+literal+")")
					require.Equal(t, []uint16{1265}, mysqlWarningCodes(t, ctx, db), literal)
					require.NoError(t, db.QueryRowContext(ctx, "select hex(v) from "+table).Scan(&value))
					require.Equal(t, "61626364", value, literal)
					execSQLDB(t, ctx, db, "delete from "+table)
				}
			})
		}
	})
}
