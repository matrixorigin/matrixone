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
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestShowCreateTableSequenceReplay(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn := testutils.RequireCN(t, c, 0)
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		conn := testutils.RequireConn(t, ctx, db)
		defer conn.Close()

		const schema = "sequence_show_create"
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		testutils.RequireExec(t, ctx, conn, "create database "+schema)
		testutils.RequireExec(t, ctx, conn, "use "+schema)
		const definition = `CREATE SEQUENCE meta AS INT
			INCREMENT BY 2
			MINVALUE 1
			MAXVALUE 99
			START WITH 3
			CYCLE`
		testutils.RequireExec(t, ctx, conn, definition)

		var name, ddl string
		require.NoError(t, conn.QueryRowContext(ctx, "SHOW CREATE TABLE meta").Scan(&name, &ddl))
		require.Equal(t, "meta", name)
		// The first two values alone cannot verify the bounds or CYCLE.
		normalized := strings.TrimSuffix(strings.TrimSpace(strings.ToLower(ddl)), ";")
		normalized = strings.Replace(normalized, "`meta`", "meta", 1)
		require.Equal(t, strings.Fields(strings.ToLower(definition)), strings.Fields(normalized))

		// Replay the server's output with only the sequence name changed.
		testutils.RequireExec(t, ctx, conn, strings.Replace(ddl, "meta", "meta_copy", 1))
		for _, want := range []int{3, 5} {
			var got int
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT NEXTVAL('meta_copy')").Scan(&got))
			require.Equal(t, want, got)
		}
	})
}
