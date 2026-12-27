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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestIssue30582CommentOnlyQueriesInTransaction(t *testing.T) {
	runAuthenticatedClusterTest(t, func(cluster embed.Cluster) {
		cn := testutils.RequireCN(t, cluster, 0)
		db := openIssue277xxDB(t, cn.GetServiceConfig().CN.Frontend.Port)
		defer db.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		const database = "issue_30582"
		const table = database + ".t"
		resetIssue277xxDatabase(t, ctx, db, database)
		defer func() {
			cleanupCtx, stop := context.WithTimeout(context.Background(), 10*time.Second)
			defer stop()
			testutils.RequireExec(t, cleanupCtx, db, "drop database "+database)
		}()
		testutils.RequireExec(t, ctx, db, "create table "+table+" (a int primary key)")

		comments := []struct {
			name string
			sql  string
		}{
			{name: "dash", sql: "-- a comment"},
			{name: "hash", sql: "# a comment"},
		}
		for _, comment := range comments {
			t.Run("outside_"+comment.name, func(t *testing.T) {
				result, err := db.ExecContext(ctx, comment.sql)
				require.NoError(t, err)
				rows, err := result.RowsAffected()
				require.NoError(t, err)
				require.Zero(t, rows)
			})
		}

		tx, err := db.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer tx.Rollback()
		testutils.RequireExec(t, ctx, tx, "insert into "+table+" values (1)")
		for _, comment := range comments {
			t.Run("inside_"+comment.name, func(t *testing.T) {
				// Each comment is sent as a separate COM_QUERY.
				result, err := tx.ExecContext(ctx, comment.sql)
				require.NoError(t, err)
				rows, err := result.RowsAffected()
				require.NoError(t, err)
				require.Zero(t, rows)
			})
		}
		testutils.RequireExec(t, ctx, tx, "insert into "+table+" values (2)")
		const count = "select count(*) from " + table
		require.Zero(t, queryIssue277xxInt(t, ctx, db, count), "neither insert should be visible before commit")
		require.NoError(t, tx.Commit())
		require.Equal(t, 2, queryIssue277xxInt(t, ctx, db, count))
	})
}
