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

package embed

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/stretchr/testify/require"
)

func TestDataBranchDiffReplayFloatRows(t *testing.T) {
	// The ISCP executor is process-wide. Release this cluster before the
	// next test needs to register an executor on its own CN.
	var cluster SharedTestCluster
	t.Cleanup(func() { require.NoError(t, cluster.Close()) })
	cluster.Run(t, startBasicCluster, func(c Cluster) {
		db := openIcebergTestDB(t, c)
		defer db.Close()

		const schema = "branch_diff_float_replay"
		mustExec(t, db, "create database "+schema)
		defer func() { mustExec(t, db, "drop database "+schema) }()

		for _, tc := range []struct {
			name    string
			primary string
			seed    string
			change  func(src, dest string) string
			verb    string
			want    [][3]string
		}{
			{
				name:    "float_pk",
				primary: ", primary key(f32, f64)",
				seed:    "(1.25, 1, 'finite'), (bit_cast(unhex('ffff7f7f') as float), bit_cast(unhex('0100000000000000') as double), 'extreme')",
				change: func(src, _ string) string {
					return "update " + src + " set note = concat(note, ';updated')"
				},
				verb: "update",
				want: [][3]string{
					{"20BFA00000", "21BFF0000000000000", "finite;updated"},
					{"20FF7FFFFF", "218000000000000001", "extreme;updated"},
				},
			},
			{
				name: "fake_pk",
				seed: "(1.25, 1, 'duplicate'), (1.25, 2, 'duplicate')",
				// Replaying the diff must delete exactly one extra copy from dest.
				change: func(_, dest string) string {
					return "insert into " + dest + " values (1.25, 1, 'duplicate')"
				},
				verb: "delete",
				want: [][3]string{
					{"20BFA00000", "21BFF0000000000000", "duplicate"},
					{"20BFA00000", "21C000000000000000", "duplicate"},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
				defer cancel()
				dest, src := schema+"."+tc.name+"_dst", schema+"."+tc.name+"_src"
				mustExec(t, db, "create table "+dest+" (f32 float, f64 double, note varchar(32)"+tc.primary+")")
				mustExec(t, db, "insert into "+dest+" values "+tc.seed)
				mustExec(t, db, "data branch create table "+src+" from "+dest)
				mustExec(t, db, tc.change(src, dest))

				want := readBranchFloatRows(t, ctx, db, src)
				require.Equal(t, tc.want, want)
				require.NotEqual(t, want, readBranchFloatRows(t, ctx, db, dest))

				dir := t.TempDir()
				var output, hint string
				err := db.QueryRowContext(ctx, "data branch diff "+src+" against "+dest+
					" output file "+sqlquote.String(dir+"/")).Scan(&output, &hint)
				require.NoError(t, err)
				require.Equal(t, dir, filepath.Dir(output))

				script, err := os.ReadFile(output)
				require.NoError(t, err)
				require.Contains(t, string(script), "\n"+tc.verb+" ")
				statements, err := parsers.SplitSqlByStatement(ctx, string(script))
				require.NoError(t, err)

				// BEGIN, the generated DML and COMMIT must use one session.
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				for _, statement := range statements {
					_, err := conn.ExecContext(ctx, statement)
					if err != nil {
						_, _ = conn.ExecContext(ctx, "rollback")
					}
					require.NoError(t, err, statement)
				}
				require.Equal(t, want, readBranchFloatRows(t, ctx, db, dest))
			})
		}
	})
}

func readBranchFloatRows(t *testing.T, ctx context.Context, db *sql.DB, table string) [][3]string {
	t.Helper()
	rows, err := db.QueryContext(ctx, "select hex(serial(f32)), hex(serial(f64)), note from "+table+" order by 1, 2, 3")
	require.NoError(t, err)
	defer rows.Close()

	var result [][3]string
	for rows.Next() {
		var row [3]string
		require.NoError(t, rows.Scan(&row[0], &row[1], &row[2]))
		result = append(result, row)
	}
	require.NoError(t, rows.Err())
	return result
}
