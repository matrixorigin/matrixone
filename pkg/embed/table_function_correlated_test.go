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
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/stretchr/testify/require"
)

func TestCorrelatedStageListAndJSONLNullSources(t *testing.T) {
	RunSingleCNBaseClusterTests(t, func(c Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		check := func(t *testing.T, stmt string, want [][]string) {
			t.Helper()
			rows, err := conn.QueryContext(ctx, stmt)
			require.NoError(t, err, stmt)
			defer rows.Close()
			cols, err := rows.Columns()
			require.NoError(t, err)
			got := make([][]string, 0)
			for rows.Next() {
				row := make([]string, len(cols))
				args := make([]any, len(cols))
				for i := range row {
					args[i] = &row[i]
				}
				require.NoError(t, rows.Scan(args...))
				got = append(got, row)
			}
			require.NoError(t, rows.Err(), stmt)
			require.Equal(t, want, got, stmt)
		}

		// #34454: each APPLY row must list its own directory.
		dir := t.TempDir()
		for _, name := range []string{"a", "b"} {
			require.NoError(t, os.Mkdir(filepath.Join(dir, name), 0700))
			require.NoError(t, os.WriteFile(filepath.Join(dir, name, name+".txt"), []byte(name), 0600))
		}
		_, err = conn.ExecContext(ctx, "create stage correlated_stage_list url="+sqlquote.String("file://"+dir))
		require.NoError(t, err)
		defer func() { _, _ = conn.ExecContext(ctx, "drop stage correlated_stage_list") }()
		check(t, "select n.result, f.file from generate_series(1, 4) n cross apply stage_list("+
			"case when n.result % 2 = 1 then 'stage://correlated_stage_list/a/' else 'stage://correlated_stage_list/b/' end"+
			") f order by n.result, f.file", [][]string{
			{"1", filepath.Join(dir, "a", "a.txt")}, {"2", filepath.Join(dir, "b", "b.txt")},
			{"3", filepath.Join(dir, "a", "a.txt")}, {"4", filepath.Join(dir, "b", "b.txt")},
		})

		// #34453: NULL before, between, or after valid sources produces no
		// rows in all formats, for both inline and file-backed input.
		for _, tc := range []struct{ name, data, options, column string }{
			{"array", "[7]", ", 'i'", "col0"},
			{"object", `{"x":7}`, `, '{"format":"object","cols":[{"name":"x","type":"int64"}]}'`, "x"},
			{"line", "7", "", "value"},
		} {
			for _, function := range []string{"parse_jsonl_data", "parse_jsonl_file"} {
				t.Run(function+"/"+tc.name, func(t *testing.T) {
					src := tc.data
					if function == "parse_jsonl_file" {
						src = filepath.Join(t.TempDir(), "rows.jsonl")
						require.NoError(t, os.WriteFile(src, []byte(tc.data), 0600))
					}
					for _, null := range []string{"NULL", "CAST(NULL AS VARCHAR)"} {
						check(t, "select j."+tc.column+" from "+function+"("+null+tc.options+") j", [][]string{})
					}
					check(t, "select n.result, j."+tc.column+" from generate_series(1, 5) n cross apply "+function+
						"(case when n.result % 2 = 1 then CAST(NULL AS VARCHAR) else "+sqlquote.String(src)+" end"+
						tc.options+") j order by n.result", [][]string{{"2", "7"}, {"4", "7"}})
					check(t, "select j."+tc.column+" from "+function+"("+sqlquote.String(src)+tc.options+") j", [][]string{{"7"}})
				})
			}
		}
		_, err = conn.ExecContext(ctx, "select * from parse_jsonl_data('invalid json', 'i') j")
		require.ErrorContains(t, err, "invalid character")
		check(t, "select j.col0 from parse_jsonl_data('[8]', 'i') j", [][]string{{"8"}})
	})
}
