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

package sqlintegration

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/stretchr/testify/require"
)

func TestReleasedEnumPartitionRouting(t *testing.T) {
	// The fixture is the partition_expression column for each partition of
	// this CREATE, read from mo_catalog.mo_partition_tables on v4.2.9.
	data, err := os.ReadFile("testdata/enum_partition_v4.2.9.json")
	require.NoError(t, err)
	var predicates map[string][]byte
	require.NoError(t, json.Unmarshal(data, &predicates))
	require.Len(t, predicates, 2)

	runSQLIntegration(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string, args ...any) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query, args...)
			require.NoError(t, err, query)
		}
		const schema = "enum_partition_upgrade"
		exec("create database " + schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		exec("use " + schema)
		exec("create table t(id int, dom varchar(16), v varchar(16)) partition by range(cast(cast_value_to_index(dom,v) as unsigned)) (partition pzero values less than (1), partition pvalid values less than (3))")
		exec("set session sql_mode='STRICT_ALL_TABLES'")
		const insert = "insert into t values (?, 'a,b', '0x2')"
		_, err = conn.ExecContext(ctx, insert, 1)
		var truncation *mysql.MySQLError
		require.ErrorAs(t, err, &truncation)
		require.Equal(t, uint16(1265), truncation.Number)

		var tableID uint64
		require.NoError(t, conn.QueryRowContext(ctx, "select table_id from mo_catalog.mo_partition_metadata where database_name=? and table_name='t'", schema).Scan(&tableID))
		// The partition service writes these system-owned blobs through its SQL
		// executor. Perform subsequent DML as an ordinary client.
		writer := cn.RawService().(cnservice.Service).GetSQLExecutor()
		opts := executor.Options{}.WithAccountID(0).WithWaitCommittedLogApplied()
		for _, name := range []string{"pzero", "pvalid"} {
			params := []string{string(predicates[name]), strconv.FormatUint(tableID, 10), name}
			res, err := writer.Exec(defines.AttachAccountId(ctx, 0),
				"update mo_catalog.mo_partition_tables set partition_expression=? where primary_table_id=? and partition_name=?",
				opts.WithStatementOption(executor.StatementOption{}.WithParams(params)))
			require.NoError(t, err)
			res.Close()
			require.Equal(t, uint64(1), res.AffectedRows)
		}
		exec(insert, 2)
		exec("set session sql_mode=''")
		exec(insert, 3)
		var count int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from `%!%pzero%!%t`").Scan(&count))
		require.Zero(t, count)
		var ids string
		require.NoError(t, conn.QueryRowContext(ctx, "select group_concat(id order by id) from `%!%pvalid%!%t`").Scan(&ids))
		require.Equal(t, "2,3", ids)
	})
}
