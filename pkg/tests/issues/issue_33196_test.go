// Copyright 2021 - 2026 Matrix Origin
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
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
)

// TestIssue33196GeometryPredicateColumnMetadata proves the wire-level NULL
// advertisement for ST_Intersects and ST_Disjoint results on the real MySQL
// query path. With stored declared-NOT-NULL WGS 84 geometry that contains a
// valid empty row, both predicate columns must read ColumnTypes().Nullable()
// as true and must actually return NULL for the empty row, while the stored
// geometry column itself advertises NOT NULL (false) and never yields NULL.
func TestIssue33196GeometryPredicateColumnMetadata(t *testing.T) {
	embed.RunBaseClusterTests(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()

		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		port := cn.GetServiceConfig().CN.Frontend.Port
		dsn := fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/?interpolateParams=false", port)
		db, err := sql.Open("mysql", dsn)
		require.NoError(t, err)
		defer db.Close()

		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		dbName := testutils.GetDatabaseName(t)
		mustExec(t, ctx, conn, fmt.Sprintf("create database `%s`", dbName))
		defer func() {
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cleanupCancel()
			_, _ = db.ExecContext(cleanupCtx, fmt.Sprintf("drop database if exists `%s`", dbName))
		}()
		mustExec(t, ctx, conn, fmt.Sprintf("use `%s`", dbName))
		mustExec(t, ctx, conn, "create table t_geo_pred_meta (id bigint primary key, g geometry not null srid 4326)")
		mustExec(t, ctx, conn, "insert into t_geo_pred_meta values (1, st_geomfromtext('point(0 0)', 4326)), (2, st_geomfromtext('point empty', 4326)), (3, st_geomfromtext('point(2 2)', 4326))")

		rows, err := conn.QueryContext(ctx, "select st_intersects(g, st_geomfromtext('point(0 0)', 4326)) as r_intersects, st_disjoint(g, st_geomfromtext('point(0 0)', 4326)) as r_disjoint, g from t_geo_pred_meta order by id")
		require.NoError(t, err)
		defer rows.Close()

		cols, err := rows.ColumnTypes()
		require.NoError(t, err)
		require.Len(t, cols, 3)
		require.Equal(t, "r_intersects", cols[0].Name())
		require.Equal(t, "r_disjoint", cols[1].Name())
		// A valid empty operand makes either predicate synthesize NULL even
		// when both arguments are declared NOT NULL (issue #33196), so the
		// protocol metadata must advertise both result columns nullable.
		// The pinned driver reports (nullable, ok); ok must hold, otherwise
		// the column definition was not observed at all.
		nullable, known := cols[0].Nullable()
		require.True(t, known, "st_intersects nullability must be observed")
		require.True(t, nullable, "st_intersects result column must be nullable")
		nullable, known = cols[1].Nullable()
		require.True(t, known, "st_disjoint nullability must be observed")
		require.True(t, nullable, "st_disjoint result column must be nullable")
		// Control: the stored declared-NOT-NULL geometry column advertises
		// not-nullable on the same result set and never holds NULL.
		nullable, known = cols[2].Nullable()
		require.True(t, known, "stored column nullability must be observed")
		require.False(t, nullable, "stored geometry column must stay NOT NULL")

		total, emptyRows := 0, 0
		for rows.Next() {
			var intersects, disjoint, geom sql.RawBytes
			require.NoError(t, rows.Scan(&intersects, &disjoint, &geom))
			total++
			if intersects == nil && disjoint == nil {
				// The valid empty row: both predicates returned an actual
				// NULL, while the stored column carries a real geometry.
				emptyRows++
				require.NotNil(t, geom, "stored NOT NULL column returned a NULL value")
				continue
			}
			require.NotNil(t, intersects, "regular row intersect result must not be NULL")
			require.NotNil(t, disjoint, "regular row disjoint result must not be NULL")
		}
		require.NoError(t, rows.Err())
		require.Equal(t, 3, total)
		require.Equal(t, 1, emptyRows, "exactly the empty geometry row yields NULL predicates")
	})
}
