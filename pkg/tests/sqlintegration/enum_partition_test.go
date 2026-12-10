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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestEnumPartitionRouting(t *testing.T) {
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
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		const schema = "enum_partition_routing"
		exec("create database " + schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		exec("use " + schema)
		exec("create table t(id int, dom varchar(16), v varchar(16)) partition by range(cast(cast_value_to_index(dom,v) as unsigned)) (partition pzero values less than (1), partition pvalid values less than (3))")
		exec("set session sql_mode='STRICT_ALL_TABLES'")
		exec("insert into t values (1,'a,b','0x2')")
		_, err = conn.ExecContext(ctx, "insert into t values (2,'a,b','invalid')")
		require.Error(t, err)

		var count, id int
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*) from `%!%pzero%!%t`").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, conn.QueryRowContext(ctx, "select count(*),min(id) from `%!%pvalid%!%t`").Scan(&count, &id))
		require.Equal(t, 1, count)
		require.Equal(t, 1, id)
	})
}
