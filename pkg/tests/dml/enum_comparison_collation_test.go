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
	"fmt"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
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

func TestSetCollationAcrossCNs(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		writer, database := openBranchTestDatabase(t, cluster)
		first, err := cluster.GetCNService(0)
		require.NoError(t, err)
		second, err := cluster.GetCNService(1)
		require.NoError(t, err)
		services := [2]cnservice.Service{first.RawService().(cnservice.Service), second.RawService().(cnservice.Service)}
		fence := func(from, to int) {
			t.Helper()
			committed := services[from].GetTxnClient().GetLatestCommitTS()
			require.False(t, committed.IsEmpty())
			_, err := services[to].GetTxnClient().WaitLogTailAppliedAt(ctx, committed)
			require.NoError(t, err)
			require.NoError(t, services[to].GetTxnClient().SyncLatestCommitTS(ctx, committed))
		}

		execSQLDB(t, ctx, writer, "create table t(id int primary key,b set('a','A') collate utf8mb4_bin,c set('a','b') collate utf8mb4_general_ci,e set('') collate utf8mb4_bin,key ix(e))")
		execSQLDB(t, ctx, writer, "insert into t values(1,'A','a',1),(2,'a','b',0)")
		fence(0, 1)
		peer, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/%s", second.GetServiceConfig().CN.Frontend.Port, database))
		require.NoError(t, err)
		defer peer.Close()
		var binary, equal, empty int
		require.NoError(t, peer.QueryRowContext(ctx, "select cast(b as unsigned),c='A',cast(e as unsigned) from t where id=1").Scan(&binary, &equal, &empty))
		require.Equal(t, []int{2, 1, 1}, []int{binary, equal, empty})
		var name, ddl string
		require.NoError(t, peer.QueryRowContext(ctx, "show create table t").Scan(&name, &ddl))
		require.Contains(t, ddl, "set('')")
		require.Contains(t, ddl, "utf8mb4_general_ci")

		execSQLDB(t, ctx, peer, "update t set c='A,B',e=1 where id=2")
		fence(1, 0)
		require.NoError(t, writer.QueryRowContext(ctx, "select cast(c as unsigned),cast(e as unsigned) from t where id=2").Scan(&equal, &empty))
		require.Equal(t, []int{3, 1}, []int{equal, empty})
		execSQLDB(t, ctx, writer, "delete from t where id=1")
		fence(0, 1)
		require.NoError(t, peer.QueryRowContext(ctx, "select count(*) from t force index(ix) where e=1").Scan(&empty))
		require.Equal(t, 1, empty)
	})
}
