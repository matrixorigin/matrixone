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

package issues

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestIssue33828CopyAlterIndexDeletes(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn, err := cluster.GetCNService(0)
		require.NoError(t, err)
		db := openIssue29715DB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		_, err = conn.ExecContext(ctx, "create database issue_33828_copy")
		require.NoError(t, err)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			if _, err := conn.ExecContext(cleanupCtx, "drop database issue_33828_copy"); err != nil {
				t.Errorf("drop test database: %v", err)
			}
		}()
		_, err = conn.ExecContext(ctx, "create table issue_33828_copy.outbox (id int primary key, status int, code int, "+
			"index idx_status(status, code), unique key uk_code(code, status))")
		require.NoError(t, err)
		_, err = conn.ExecContext(ctx, "insert into issue_33828_copy.outbox values (1, 7, 101), (2, 7, 102)")
		require.NoError(t, err)

		tx, err := conn.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		for _, stmt := range []string{
			"update issue_33828_copy.outbox set status = 8 where id = 1",
			"delete from issue_33828_copy.outbox where id = 2",
			"alter table issue_33828_copy.outbox add column work_id int default 12, algorithm=copy",
		} {
			_, err = tx.ExecContext(ctx, stmt)
			require.NoError(t, err, stmt)
		}
		require.NoError(t, tx.Commit())

		// Base-table reads alone cannot detect stale covering index entries.
		const lookup = "select id from issue_33828_copy.outbox force index(idx_status) where status = ? and code = ?"
		var id int
		for _, code := range []int{101, 102} {
			err = conn.QueryRowContext(ctx, lookup, 7, code).Scan(&id)
			require.ErrorIs(t, err, sql.ErrNoRows, "stale index entry for code %d", code)
		}
		err = conn.QueryRowContext(ctx, lookup, 8, 101).Scan(&id)
		require.NoError(t, err)
		require.Equal(t, 1, id)
		_, err = conn.ExecContext(ctx, "insert into issue_33828_copy.outbox (id, status, code) values (3, 7, 101), (4, 7, 102)")
		require.NoError(t, err, "the replaced and deleted unique keys must be reusable")
	})
}
