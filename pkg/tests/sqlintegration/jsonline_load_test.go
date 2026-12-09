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
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

func TestLoadPreparedJSONLineAfterFileShrinks(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists jsonline_prepared_load")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		ctx := t.Context()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()
		exec := func(query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		checkRows := func(table string, wantCount, wantSum int) {
			t.Helper()
			var count, sum int
			require.NoError(t, conn.QueryRowContext(ctx, "select count(*), sum(id) from "+table).Scan(&count, &sum))
			require.Equal(t, wantCount, count)
			require.Equal(t, wantSum, sum)
		}
		exec("create database jsonline_prepared_load")
		exec("use jsonline_prepared_load")
		exec("set max_dop=2")
		exec("set optimizer_hints='execType=2'")
		for _, table := range []string{"stable_rows", "prepared_rows", "fresh_rows"} {
			exec("create table " + table + "(id bigint)")
		}

		path := filepath.Join(t.TempDir(), "records.jsonl")
		const row = "{\"id\":100}\n"
		require.NoError(t, os.WriteFile(path, []byte(strings.Repeat(row, 100)), 0600))
		var observed struct {
			sync.Mutex
			offsets []int64
		}
		testingContext := moruntime.MustGetTestingContext(cn.ServiceID())
		previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
			Filepath: path,
			MinSize:  50 * int64(len(row)),
			OnRanges: func(_ int, offsets []int64) {
				observed.Lock()
				defer observed.Unlock()
				observed.offsets = offsets
			},
		})
		defer testingContext.SetLoadDataTestConfig(previous)
		checkOffsets := func(want []int64) {
			t.Helper()
			observed.Lock()
			offsets := observed.offsets
			observed.Unlock()
			require.Equal(t, want, offsets)
		}

		load := func(table string) string {
			return "load data infile {'filepath'='" + strings.ReplaceAll(path, "'", "''") +
				"','format'='jsonline','jsondata'='object'} into table " + table + " parallel 'true' strict 'false'"
		}
		prepare := func(name, table string) {
			exec("prepare " + name + " from '" + strings.ReplaceAll(load(table), "'", "''") + "'")
		}
		prepare("stable_load", "stable_rows")
		exec("execute stable_load")
		checkRows("stable_rows", 100, 10000)
		checkOffsets([]int64{0, 561, 561, -1})

		prepare("shortened_load", "prepared_rows")
		require.NoError(t, os.WriteFile(path, []byte("{\"id\":7}\n{\"id\":8}\n"), 0600))
		exec("execute shortened_load")
		checkRows("prepared_rows", 2, 15)
		// Fresh binding of the 18-byte file would skip split planning entirely.
		checkOffsets([]int64{0, -1})

		exec(load("fresh_rows"))
		checkRows("fresh_rows", 2, 15)
	})
}
