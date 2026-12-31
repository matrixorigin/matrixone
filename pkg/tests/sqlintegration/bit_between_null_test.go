// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"math"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/stretchr/testify/require"
)

func TestMixedBitSignedBetweenPreparedNullBound(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cn := testutils.RequireCN(t, c, 0)
		db := testutils.OpenCN(t, cn)
		defer db.Close()
		conn := testutils.RequireConn(t, ctx, db)
		defer conn.Close()

		const schema = "mixed_bit_between_prepared_null"
		testutils.RequireExec(t, ctx, conn, "create database "+schema)
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+schema)
		testutils.RequireExec(t, ctx, conn, "use "+schema)
		testutils.RequireExec(t, ctx, conn, "create table t(id int primary key,j bigint,v bit(64))")
		testutils.RequireExec(t, ctx, conn, "insert into t values (1,9223372036854775807,9223372036854775808)")

		// A single COM_STMT_PREPARE handle per shape: MYSQL_TYPE_NULL reuses
		// its generic binding after signed or unsigned executions.
		for _, tc := range []struct {
			name string
			expr string
			null sql.NullBool
			nonn sql.NullBool
		}{
			{"upper", "j between v and ?", sql.NullBool{Valid: true}, sql.NullBool{Valid: true}},
			{"lower", "j between ? and v", sql.NullBool{}, sql.NullBool{Bool: true, Valid: true}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				stmt := testutils.RequirePrepare(t, ctx, conn, "select "+tc.expr+" from t where id=1")
				defer stmt.Close()
				for _, binding := range []struct {
					arg  any
					want sql.NullBool
				}{
					{int64(math.MaxInt64), tc.nonn},
					{nil, tc.null},
					{uint64(0), tc.nonn},
					{nil, tc.null},
					{int64(0), tc.nonn},
				} {
					var got sql.NullBool
					require.NoError(t, stmt.QueryRowContext(ctx, binding.arg).Scan(&got), "binding %T(%v)", binding.arg, binding.arg)
					require.Equal(t, binding.want, got, "binding %T(%v)", binding.arg, binding.arg)
				}
			})
		}
	})
}
