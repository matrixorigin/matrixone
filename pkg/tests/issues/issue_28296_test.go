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

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue28296CorrelatedPaginationForms(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?multiStatements=true", port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()
		db.SetMaxOpenConns(1)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		dbName := testutils.GetDatabaseName(t)
		execIssue28296(t, ctx, conn, fmt.Sprintf("CREATE DATABASE `%s`", dbName))
		execIssue28296(t, ctx, conn, fmt.Sprintf("USE `%s`", dbName))
		defer func() {
			execIssue28296(t, context.Background(), conn, "USE mo_catalog")
			execIssue28296(t, context.Background(), conn, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", dbName))
		}()
		execIssue28296(t, ctx, conn, `
CREATE TABLE o(id INT PRIMARY KEY, grp INT, val INT);
CREATE TABLE i(id INT PRIMARY KEY, grp INT, val INT);
INSERT INTO o VALUES (1,1,5),(2,1,NULL),(3,2,10),(4,3,7);
INSERT INTO i VALUES (10,1,5),(11,1,NULL),(12,2,8),(13,2,10),(14,4,NULL);
`)

		const firstByID = `SELECT o.id,
 (SELECT i.val FROM i WHERE i.grp=o.grp ORDER BY i.id LIMIT 1) AS v
 FROM o ORDER BY o.id`
		firstRows := []string{"1:5", "2:5", "3:8", "4:NULL"}
		allNullRows := []string{"1:NULL", "2:NULL", "3:NULL", "4:NULL"}
		require.Equal(t, []string{"1:5", "2:5", "3:5", "4:5"}, queryIssue28296(ctx, conn, t, `SELECT o.id,
 (SELECT i.val FROM i WHERE i.grp <= o.grp ORDER BY i.id LIMIT 1) AS v
 FROM o ORDER BY o.id`))
		require.Equal(t, firstRows, queryIssue28296(ctx, conn, t, firstByID))
		require.Equal(t, firstRows, queryIssue28296(ctx, conn, t, `SELECT o.id,
 (SELECT i.val FROM i WHERE i.grp=o.grp ORDER BY o.id,i.id LIMIT 1) AS v
 FROM o ORDER BY o.id`))

		execIssue28296(t, ctx, conn, `PREPARE ps_limit FROM
 'SELECT o.id,(SELECT i.val FROM i WHERE i.grp=o.grp ORDER BY i.id LIMIT ?) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, firstRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=0")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=2")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=-1")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=NULL")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, firstRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_limit USING @lim"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_limit")

		// The only outer reference is in the scalar projection; pagination
		// still belongs to the complete per-outer-row relation.
		execIssue28296(t, ctx, conn, `PREPARE ps_projection FROM
 'SELECT o.id,(SELECT o.val FROM i ORDER BY i.id LIMIT ?) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, []string{"1:5", "2:NULL", "3:10", "4:7"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=0")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=2")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_projection USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, []string{"1:5", "2:NULL", "3:10", "4:7"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection USING @lim"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_projection")

		// The derived LIMIT is independent of o; only the predicate above it is
		// correlated. The source must retain the ordinary scalar join route.
		execIssue28296(t, ctx, conn, `PREPARE ps_independent FROM
 'SELECT o.id,(SELECT d.id FROM (SELECT id FROM i ORDER BY id LIMIT ?) d WHERE d.id=o.id+9) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, []string{"1:10", "2:NULL", "3:NULL", "4:NULL"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=2")
		require.Equal(t, []string{"1:10", "2:11", "3:NULL", "4:NULL"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=0")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=14")
		require.Equal(t, []string{"1:10", "2:11", "3:12", "4:13"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_independent USING @lim"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_independent")

		execIssue28296(t, ctx, conn, `PREPARE ps_projection_independent FROM
 'SELECT o.id,(SELECT d.id+o.id FROM (SELECT id FROM i ORDER BY id LIMIT ?) d) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, []string{"1:11", "2:12", "3:13", "4:14"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=0")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=2")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_projection_independent USING @lim"))
		execIssue28296(t, ctx, conn, "SET @lim=1")
		require.Equal(t, []string{"1:11", "2:12", "3:13", "4:14"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection_independent USING @lim"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_projection_independent")

		execIssue28296(t, ctx, conn, `PREPARE ps_projection_offset FROM
 'SELECT o.id,(SELECT o.val FROM i ORDER BY i.id LIMIT 1 OFFSET ?) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @off=0")
		require.Equal(t, []string{"1:5", "2:NULL", "3:10", "4:7"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=5")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_projection_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=-1")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_projection_offset USING @off"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_projection_offset")

		execIssue28296(t, ctx, conn, `PREPARE ps_offset FROM
 'SELECT o.id,(SELECT i.val FROM i WHERE i.grp=o.grp ORDER BY i.id LIMIT 1 OFFSET ?) FROM o ORDER BY o.id'`)
		execIssue28296(t, ctx, conn, "SET @off=1")
		require.Equal(t, []string{"1:NULL", "2:NULL", "3:10", "4:NULL"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=0")
		require.Equal(t, firstRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=2")
		require.Equal(t, allNullRows, queryIssue28296(ctx, conn, t, "EXECUTE ps_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=-1")
		require.Error(t, queryIssue28296Error(ctx, conn, "EXECUTE ps_offset USING @off"))
		execIssue28296(t, ctx, conn, "SET @off=1")
		require.Equal(t, []string{"1:NULL", "2:NULL", "3:10", "4:NULL"}, queryIssue28296(ctx, conn, t, "EXECUTE ps_offset USING @off"))
		execIssue28296(t, ctx, conn, "DEALLOCATE PREPARE ps_offset")

		// Equal correlated distances must use the inner id as a deterministic tie-breaker.
		execIssue28296(t, ctx, conn, "INSERT INTO o VALUES (5,5,5)")
		execIssue28296(t, ctx, conn, "INSERT INTO i VALUES (15,5,4),(16,5,6)")
		require.Equal(t, []string{"1:5", "2:NULL", "3:10", "4:NULL", "5:4"}, queryIssue28296(ctx, conn, t, `SELECT o.id,
 (SELECT i.val FROM i WHERE i.grp=o.grp
  ORDER BY ABS(COALESCE(i.val,0)-COALESCE(o.val,0)),i.id LIMIT 1) AS v
 FROM o ORDER BY o.id`))
	})
}

func execIssue28296(t *testing.T, ctx context.Context, conn *sql.Conn, stmt string) {
	t.Helper()
	_, err := conn.ExecContext(ctx, stmt)
	require.NoError(t, err, stmt)
}

func queryIssue28296(ctx context.Context, conn *sql.Conn, t *testing.T, stmt string) []string {
	t.Helper()
	rows, err := conn.QueryContext(ctx, stmt)
	require.NoError(t, err, stmt)
	defer rows.Close()
	var result []string
	for rows.Next() {
		var id int64
		var value sql.NullInt64
		require.NoError(t, rows.Scan(&id, &value))
		if value.Valid {
			result = append(result, fmt.Sprintf("%d:%d", id, value.Int64))
		} else {
			result = append(result, fmt.Sprintf("%d:NULL", id))
		}
	}
	require.NoError(t, rows.Err(), stmt)
	return result
}

func queryIssue28296Error(ctx context.Context, conn *sql.Conn, stmt string) error {
	rows, err := conn.QueryContext(ctx, stmt)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
	}
	return rows.Err()
}
