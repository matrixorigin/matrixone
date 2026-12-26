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
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestTextExecuteSelectAssignment(t *testing.T) {
	embed.RunBaseClusterTests(t, func(cluster embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		db, _ := openBranchTestDatabase(t, cluster)
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec("set @assignment_target = 99")
		exec("prepare assign_stmt from 'select @assignment_target := cast(? as signed) as assigned'")
		defer func() { _, _ = conn.ExecContext(ctx, "deallocate prepare assign_stmt") }()

		for _, tc := range []struct {
			input string
			want  sql.NullInt64
		}{
			{"12", sql.NullInt64{Int64: 12, Valid: true}},
			{"27", sql.NullInt64{Int64: 27, Valid: true}},
			{"null", sql.NullInt64{}},
		} {
			exec("set @assignment_input = " + tc.input)
			var returned, stored sql.NullInt64
			require.NoError(t, conn.QueryRowContext(ctx, "execute assign_stmt using @assignment_input").Scan(&returned))
			require.Equal(t, tc.want, returned, tc.input)
			require.NoError(t, conn.QueryRowContext(ctx, "select @assignment_target").Scan(&stored))
			require.Equal(t, tc.want, stored, tc.input)
		}
	})
}
