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
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// A BOM is stream metadata only at absolute file offset zero. In particular,
// IGNORE prescan and CSV range splitting can make data begin with U+FEFF.
func TestLoadCSVBOMAbsoluteOffsets(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists csv_bom_absolute_offsets")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(ctx)
		require.NoError(t, err)
		defer conn.Close()

		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(ctx, query)
			require.NoError(t, err, query)
		}
		exec(t, "create database csv_bom_absolute_offsets")
		exec(t, "use csv_bom_absolute_offsets")
		exec(t, "set max_dop=2")
		exec(t, "create table dst(s varchar(64))")
		testingContext := moruntime.MustGetTestingContext(cn.ServiceID())

		type hexRowCount struct {
			hex   string
			count int
		}
		readHexRows := func(t *testing.T) []hexRowCount {
			t.Helper()
			rows, err := conn.QueryContext(ctx, "select hex(s),count(*) from dst group by hex(s) order by hex(s)")
			require.NoError(t, err)
			defer rows.Close()
			var got []hexRowCount
			for rows.Next() {
				var row hexRowCount
				require.NoError(t, rows.Scan(&row.hex, &row.count))
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			return got
		}

		exercise := func(t *testing.T, loadPath string, ignore int, want []hexRowCount, wantRanges []int64) {
			t.Helper()
			var observed struct {
				sync.Mutex
				readers int
				offsets []int64
			}
			previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
				Filepath: loadPath,
				MinSize:  1,
				OnRanges: func(readers int, offsets []int64) {
					observed.Lock()
					defer observed.Unlock()
					observed.readers = readers
					observed.offsets = append([]int64(nil), offsets...)
				},
			})
			defer testingContext.SetLoadDataTestConfig(previous)

			load := "load data infile '" + strings.ReplaceAll(loadPath, "'", "''") +
				"' into table dst fields terminated by ',' lines terminated by '\\n' " +
				fmt.Sprintf("ignore %d lines", ignore)
			for _, parallel := range []bool{false, true} {
				exec(t, "truncate table dst")
				observed.Lock()
				observed.readers = 0
				observed.offsets = nil
				observed.Unlock()
				exec(t, fmt.Sprintf("%s parallel '%t' strict 'false'", load, parallel))
				got := readHexRows(t)
				t.Logf("kind=%s parallel=%t selected_kinds=%d hex_counts=%v", t.Name(), parallel, len(got), got)
				if parallel && wantRanges != nil {
					observed.Lock()
					readers, offsets := observed.readers, append([]int64(nil), observed.offsets...)
					observed.Unlock()
					t.Logf("kind=%s readers=%d actual_ranges=%v", t.Name(), readers, offsets)
					require.Equal(t, 2, readers, "SQL must admit two actual readers")
					require.Equal(t, wantRanges, offsets, "observer must see the actual per-file absolute ranges")
				}
				require.Equal(t, want, got)
			}
		}

		t.Run("ignore_prescan_nonzero_bom", func(t *testing.T) {
			data := []byte("header\n\xef\xbb\xbfaaa\nbbb\n")
			require.Len(t, data, 18)
			path := filepath.Join(t.TempDir(), "bom.csv")
			require.NoError(t, os.WriteFile(path, data, 0600))
			t.Logf("kind=%s bytes=%d file_hex=%s", t.Name(), len(data), hex.EncodeToString(data))
			exercise(t, path, 1, []hexRowCount{{"626262", 1}, {"EFBBBF616161", 1}}, []int64{7, 14, 14, -1})
		})

		t.Run("true_bom_at_file_offset_zero", func(t *testing.T) {
			data := []byte("\xef\xbb\xbfaaa\nbbbbbbbb\ncccc\n")
			path := filepath.Join(t.TempDir(), "bom.csv")
			require.NoError(t, os.WriteFile(path, data, 0600))
			t.Logf("kind=%s bytes=%d file_hex=%s", t.Name(), len(data), hex.EncodeToString(data))
			exercise(t, path, 0, []hexRowCount{{"616161", 1}, {"6262626262626262", 1}, {"63636363", 1}}, []int64{0, 16, 16, -1})
		})

		t.Run("real_shard_starts_with_bom", func(t *testing.T) {
			data := []byte("aaaaaaaa\n\xef\xbb\xbfbbb\n")
			path := filepath.Join(t.TempDir(), "bom.csv")
			require.NoError(t, os.WriteFile(path, data, 0600))
			t.Logf("kind=%s bytes=%d file_hex=%s", t.Name(), len(data), hex.EncodeToString(data))
			exercise(t, path, 0, []hexRowCount{{"6161616161616161", 1}, {"EFBBBF626262", 1}}, []int64{0, 9, 9, -1})
		})

		t.Run("non_bom_after_ignore", func(t *testing.T) {
			data := []byte("header\naaa\nbbb\n")
			path := filepath.Join(t.TempDir(), "plain.csv")
			require.NoError(t, os.WriteFile(path, data, 0600))
			t.Logf("kind=%s bytes=%d file_hex=%s", t.Name(), len(data), hex.EncodeToString(data))
			exercise(t, path, 1, []hexRowCount{{"616161", 1}, {"626262", 1}}, []int64{7, 11, 11, -1})
		})

		t.Run("multiple_files_per_file_ignore", func(t *testing.T) {
			data := []byte("header\n\xef\xbb\xbfaaa\nbbb\n")
			dir := t.TempDir()
			for _, name := range []string{"a.csv", "b.csv"} {
				require.NoError(t, os.WriteFile(filepath.Join(dir, name), data, 0600))
			}
			t.Logf("kind=%s files=2 bytes_per_file=%d file_hex=%s", t.Name(), len(data), hex.EncodeToString(data))
			exercise(t, filepath.Join(dir, "*.csv"), 1, []hexRowCount{{"626262", 2}, {"EFBBBF616161", 2}}, nil)
		})
	})
}
