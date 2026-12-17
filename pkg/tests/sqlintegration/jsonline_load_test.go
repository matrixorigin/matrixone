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
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/system"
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
			result  moruntime.LoadJSONLineResult
		}
		testingContext := moruntime.MustGetTestingContext(cn.ServiceID())
		previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
			Filepath:          path,
			MinSize:           50 * int64(len(row)),
			JSONLineRangeSize: 9,
			OnRanges: func(_ int, offsets []int64) {
				observed.Lock()
				defer observed.Unlock()
				observed.offsets = offsets
			},
			OnJSONLineFinish: func(result moruntime.LoadJSONLineResult) {
				observed.Lock()
				defer observed.Unlock()
				observed.result = result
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

		// The strict path binds the runtime file identity and size in Open.
		// Its compile budget may still be based on the cached logical plan.
		exec("truncate table prepared_rows")
		require.NoError(t, os.WriteFile(path, []byte(strings.Repeat(row, 100)), 0600))
		strictLoad := strings.TrimSuffix(load("prepared_rows"), " strict 'false'")
		exec("prepare strict_shortened_load from '" + strings.ReplaceAll(strictLoad, "'", "''") + "'")
		require.NoError(t, os.WriteFile(path, []byte("{\"id\":7}\n{\"id\":8}\n"), 0600))
		exec("execute strict_shortened_load")
		checkRows("prepared_rows", 2, 15)
		checkOffsets([]int64{0, 9, 9, -1})
		observed.Lock()
		result := observed.result
		observed.Unlock()
		require.NoError(t, result.Err)
		require.EqualValues(t, 18, result.Size)
		require.EqualValues(t, 18, result.LastPublished)
	})
}

// The test code is sequential, but it loads with parallel workers in the server.
// ut:race
func TestLoadStrictJSONLineParallelWork(t *testing.T) {
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		defer cleanupSQLIntegration(t, cn, "drop database if exists jsonline_parallel_load")
		db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		require.NoError(t, err)
		defer db.Close()
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer conn.Close()
		exec := func(t *testing.T, query string) {
			t.Helper()
			_, err := conn.ExecContext(t.Context(), query)
			require.NoError(t, err, query)
		}
		exec(t, "create database jsonline_parallel_load")
		exec(t, "use jsonline_parallel_load")
		exec(t, "set optimizer_hints='execType=2'")
		exec(t, "create table wide(id bigint primary key, p varchar(20))")
		exec(t, "create table narrow(id bigint primary key)")

		type record struct {
			id int
			p  string
		}
		checkRows := func(t *testing.T, table string, want []record) {
			t.Helper()
			query := "select id,p from wide order by id"
			if table == "narrow" {
				query = "select id,'' from narrow order by id"
			}
			rows, err := conn.QueryContext(t.Context(), query)
			require.NoError(t, err)
			defer rows.Close()
			got := make([]record, 0, len(want))
			for rows.Next() {
				var row record
				require.NoError(t, rows.Scan(&row.id, &row.p))
				got = append(got, row)
			}
			require.NoError(t, rows.Err())
			require.Equal(t, want, got)
		}
		testingContext := moruntime.MustGetTestingContext(cn.ServiceID())
		coordinatorCPUs := system.GoMaxProcs()
		require.GreaterOrEqual(t, coordinatorCPUs, 2, "the fixture needs two coordinator workers to observe overlap")
		for _, tc := range []struct {
			name, shape, table, mode string
			dop                      int
			nonStrict                bool
		}{
			{"object default", "object", "wide", "STRICT_TRANS_TABLES", 2, false},
			{"array empty sql mode", "array", "wide", "", 3, false},
			{"single bigint", "object", "narrow", "STRICT_TRANS_TABLES", 3, false},
			{"explicit nonstrict", "object", "wide", "", 2, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				// The embedded UT runner can cap the coordinator at two CPUs
				// even when the SQL statement requests three workers.
				workers := min(tc.dop, coordinatorCPUs)
				exec(t, "truncate table "+tc.table)
				exec(t, "set sql_mode='"+tc.mode+"'")
				exec(t, fmt.Sprintf("set max_dop=%d", tc.dop))
				var data strings.Builder
				const header = "id,p\n"
				data.WriteString(header)
				const count = 1030 // Multiple groups and a nonempty tail at DOP 3.
				want := make([]record, count)
				ends := make([]int64, count)
				for i := range count {
					id, payload := 10000+i, fmt.Sprintf("p%04d", i)
					if tc.table == "narrow" {
						payload = ""
						fmt.Fprintf(&data, "{\"id\":%d}\n", id)
					} else if tc.shape == "array" {
						fmt.Fprintf(&data, "[%d,%q]\n", id, payload)
					} else {
						fmt.Fprintf(&data, "{\"id\":%d,\"p\":%q}\n", id, payload)
					}
					want[i], ends[i] = record{id, payload}, int64(data.Len())
				}
				path := filepath.Join(t.TempDir(), "rows.jsonl")
				require.NoError(t, os.WriteFile(path, []byte(data.String()), 0600))
				var observed struct {
					sync.Mutex
					plans   []moruntime.LoadJSONLinePlan
					reads   []moruntime.LoadJSONLineRead
					work    []moruntime.LoadJSONLineConvert
					results []moruntime.LoadJSONLineResult
					ranges  [][]int64
				}
				var readArrivals, workArrivals atomic.Int64
				readReady, workReady := make(chan struct{}), make(chan struct{})
				barrier := func(ctx context.Context, seen *atomic.Int64, ready chan struct{}) {
					if seen.Add(1) == int64(workers) {
						close(ready)
					}
					select {
					case <-ready:
					case <-ctx.Done():
					}
				}
				previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
					Filepath: path, MinSize: int64(data.Len() / tc.dop), JSONLineRangeSize: 1700,
					OnJSONLinePlan: func(event moruntime.LoadJSONLinePlan) {
						observed.Lock()
						defer observed.Unlock()
						observed.plans = append(observed.plans, event)
					},
					OnJSONLineRead: func(ctx context.Context, event moruntime.LoadJSONLineRead) {
						observed.Lock()
						observed.reads = append(observed.reads, event)
						observed.Unlock()
						if event.Begin {
							barrier(ctx, &readArrivals, readReady)
						}
					},
					OnJSONLineConvert: func(ctx context.Context, event moruntime.LoadJSONLineConvert) {
						observed.Lock()
						observed.work = append(observed.work, event)
						observed.Unlock()
						if event.Begin {
							barrier(ctx, &workArrivals, workReady)
						}
					},
					OnJSONLineFinish: func(event moruntime.LoadJSONLineResult) {
						observed.Lock()
						defer observed.Unlock()
						observed.results = append(observed.results, event)
					},
					OnRanges: func(_ int, offsets []int64) {
						observed.Lock()
						defer observed.Unlock()
						observed.ranges = append(observed.ranges, offsets)
					},
				})
				defer testingContext.SetLoadDataTestConfig(previous)
				load := fmt.Sprintf("load data infile {'filepath'='%s','format'='jsonline','jsondata'='%s'} into table %s ignore 1 lines parallel 'true'",
					strings.ReplaceAll(path, "'", "''"), tc.shape, tc.table)
				if tc.nonStrict {
					load += " strict 'false'"
				}
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				_, err := conn.ExecContext(ctx, load)
				require.NoError(t, err, load)
				checkRows(t, tc.table, want)

				observed.Lock()
				defer observed.Unlock()
				require.Len(t, observed.ranges, 1)
				offsets := observed.ranges[0]
				require.Len(t, offsets, 2*workers)
				require.EqualValues(t, len(header), offsets[0])
				require.EqualValues(t, -1, offsets[len(offsets)-1])
				if tc.nonStrict {
					require.Empty(t, observed.plans)
					require.Empty(t, observed.results)
					require.Empty(t, observed.reads)
					require.Empty(t, observed.work)
					return
				}
				require.Len(t, observed.plans, 1)
				require.Equal(t, workers, observed.plans[0].Readers)
				require.Equal(t, workers, observed.plans[0].Candidates)
				require.NotEmpty(t, observed.plans[0].Coordinator)
				require.Len(t, observed.results, 1)
				result := observed.results[0]
				require.NoError(t, result.Err)
				require.Empty(t, result.Reasons)
				require.Equal(t, workers, result.RawReaders)
				require.Equal(t, workers, result.ConvertWorkers)
				require.Equal(t, ends[len(ends)-1], result.LastPublished)
				require.Len(t, result.Cuts, workers-1)
				wantRows := make([]int, workers)
				start, span := offsets[0], result.Size-offsets[0]
				first := 0
				for i, cut := range result.Cuts {
					target := start + span/int64(workers)*int64(i+1) + min(int64(i+1), span%int64(workers))
					j, _ := slices.BinarySearch(ends, target)
					require.Equal(t, ends[j], cut)
					require.Equal(t, cut, offsets[2*i+1])
					require.Equal(t, cut, offsets[2*i+2])
					wantRows[i], first = j+1-first, j+1
				}
				wantRows[workers-1] = count - first
				checkJSONLineReadWork(t, result, observed.reads)
				checkJSONLineConvertWork(t, wantRows, observed.work)
			})
		}
		testJSONLineLoadRollback(t, conn, testingContext)
	})
}

func checkJSONLineReadWork(t *testing.T, result moruntime.LoadJSONLineResult, events []moruntime.LoadJSONLineRead) {
	t.Helper()
	active, ended := make(map[int64]moruntime.LoadJSONLineRead), make(map[int64]moruntime.LoadJSONLineRead)
	peak := 0
	for _, event := range events {
		if event.Begin {
			require.NotContains(t, active, event.Worker)
			active[event.Worker] = event
			peak = max(peak, len(active))
			continue
		}
		event.Begin = true
		require.Equal(t, active[event.Worker], event)
		delete(active, event.Worker)
		require.NotContains(t, ended, event.Sequence)
		ended[event.Sequence] = event
	}
	require.Empty(t, active)
	require.Equal(t, result.RawReaders, peak)
	pos := result.Start
	for seq := range len(ended) {
		event, exists := ended[int64(seq)]
		require.True(t, exists)
		require.Equal(t, pos, event.Offset)
		require.Positive(t, event.Size)
		pos += event.Size
	}
	require.Equal(t, result.Size, pos)
}

func checkJSONLineConvertWork(t *testing.T, wantRows []int, events []moruntime.LoadJSONLineConvert) {
	t.Helper()
	active := make(map[int]moruntime.LoadJSONLineConvert)
	gotRows := make([]int, len(wantRows))
	peak := 0
	for _, event := range events {
		if event.Begin {
			require.NotContains(t, active, event.Worker)
			require.Positive(t, event.Rows)
			require.Positive(t, event.Bytes)
			active[event.Worker] = event
			peak = max(peak, len(active))
			continue
		}
		event.Begin = true
		require.Equal(t, active[event.Worker], event)
		delete(active, event.Worker)
		gotRows[event.Segment] += event.Rows
	}
	require.Empty(t, active)
	require.Equal(t, len(wantRows), peak)
	require.Equal(t, wantRows, gotRows)
}

func testJSONLineLoadRollback(t *testing.T, conn *sql.Conn, testingContext *moruntime.TestingContext) {
	t.Helper()
	ctx := t.Context()
	_, err := conn.ExecContext(ctx, "set sql_mode='STRICT_TRANS_TABLES'")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "set max_dop=2")
	require.NoError(t, err)
	for _, tc := range []struct {
		name, tail string
		success    bool
	}{
		{"complete continuation", "{\"id\":\n601}\n", true},
		{"incomplete continuation", "{\"id\":\n", false},
		{"missing column", "{\"other\":7}\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var content strings.Builder
			for i := 1; i <= 600; i++ {
				fmt.Fprintf(&content, "{\"id\":%d}\n", i)
			}
			content.WriteString(tc.tail)
			path := filepath.Join(t.TempDir(), "continuation.jsonl")
			require.NoError(t, os.WriteFile(path, []byte(content.String()), 0600))
			terminal := make(chan moruntime.LoadJSONLineResult, 2)
			ranges := make(chan []int64, 2)
			previous := testingContext.SetLoadDataTestConfig(moruntime.LoadDataTestConfig{
				Filepath: path, MinSize: int64(content.Len() / 2), JSONLineRangeSize: 137,
				OnJSONLineFinish: func(result moruntime.LoadJSONLineResult) { terminal <- result },
				OnRanges:         func(_ int, offsets []int64) { ranges <- offsets },
			})
			defer testingContext.SetLoadDataTestConfig(previous)
			var serial *mysql.MySQLError
			for _, parallel := range []bool{false, true} {
				_, err := conn.ExecContext(ctx, "truncate table narrow")
				require.NoError(t, err)
				_, err = conn.ExecContext(ctx, "insert into narrow values(-1)")
				require.NoError(t, err)
				load := fmt.Sprintf("load data infile {'filepath'='%s','format'='jsonline','jsondata'='object'} into table narrow parallel '%t'",
					strings.ReplaceAll(path, "'", "''"), parallel)
				_, err = conn.ExecContext(ctx, load)
				if tc.success {
					require.NoError(t, err)
				} else {
					var actual *mysql.MySQLError
					require.ErrorAs(t, err, &actual)
					if parallel {
						require.Equal(t, serial.Number, actual.Number)
						require.Equal(t, serial.Message, actual.Message)
					} else {
						serial = actual
					}
				}
				var count, sum int
				require.NoError(t, conn.QueryRowContext(ctx, "select count(*),sum(id) from narrow").Scan(&count, &sum))
				if tc.success {
					require.Equal(t, 602, count)
					require.Equal(t, 601*602/2-1, sum)
				} else {
					require.Equal(t, 1, count)
					require.Equal(t, -1, sum)
				}
			}
			require.Len(t, terminal, 1)
			result := <-terminal
			if tc.success {
				require.NoError(t, result.Err)
				require.Len(t, ranges, 1)
			} else {
				require.Error(t, result.Err)
				require.Empty(t, ranges)
				require.Positive(t, result.LastPublished, "a batch reached the pipeline before rollback")
				require.Less(t, result.LastPublished, result.Size)
			}
		})
	}
}
