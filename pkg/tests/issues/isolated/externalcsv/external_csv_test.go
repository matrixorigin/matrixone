// Copyright 2026 Matrix Origin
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

package externalcsv

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/stretchr/testify/require"
)

func TestExternalCSVSelect34397(t *testing.T) {
	// The invalid RSS sample replaces the throttler for every session on this
	// CN. Keep it off the shared cluster and run all cases on one local CN.
	c, err := embed.StartTestCluster(embed.WithDataPath(t.TempDir()), embed.WithCNCount(1),
		embed.WithPreStart(func(s embed.ServiceOperator) {
			if s.ServiceType() == metadata.ServiceType_CN {
				s.Adjust(func(cfg *embed.ServiceConfig) {
					cfg.CN.Frontend.SkipCheckUser = false
					cfg.CN.SQLAddress = fmt.Sprintf("127.0.0.1:%d", cfg.CN.Frontend.Port)
				})
			}
		}))
	if c != nil {
		t.Cleanup(func() { require.NoError(t, c.Close()) })
	}
	require.NoError(t, err)
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("sys#root#moadmin:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()

	dir := t.TempDir()
	for file, content := range map[string]string{"rows.csv": "1,one\n2,two\n", "empty.csv": "", "bad.csv": "bad,three\n"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte(content), 0600))
	}
	const timeout = 10 * time.Second
	exec := func(t *testing.T, q string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		_, err := db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	exec(t, "create database extscan_repro")
	exec(t, "create table extscan_repro.dst (id int, v varchar(12))")
	exec(t, "create stage csv34397 url="+sqlquote.String("file://"+dir+"/"))

	// An unavailable physical sample prevents granting any import ticket.
	// Ordinary reads must still run, regardless of their physical operators.
	rt := runtime.ServiceRuntime(cn.ServiceID())
	prev, ok := rt.GetGlobalVariables(runtime.CNMemoryThrottler)
	require.True(t, ok)
	rt.SetGlobalVariables(runtime.CNMemoryThrottler, rscthrottler.NewMemThrottler(t.Name(), 1,
		rscthrottler.WithMemorySampleForTesting(16<<30, -1)))
	defer rt.SetGlobalVariables(runtime.CNMemoryThrottler, prev)

	type row struct {
		ID int
		V  string
	}
	want := []row{{1, "one"}, {2, "two"}}
	for _, src := range []struct{ name, prefix string }{{"stage", "stage://csv34397/"}, {"direct", dir + "/"}} {
		t.Run(src.name, func(t *testing.T) {
			table := "extscan_repro." + src.name
			for _, file := range []string{"rows", "empty", "bad"} {
				exec(t, "create external table "+table+"_"+file+" (id int, v varchar(12)) infile "+
					sqlquote.String(src.prefix+file+".csv")+" fields terminated by ','")
			}
			read := func(q string) ([]row, error) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				rows, err := db.QueryContext(ctx, q)
				if err != nil {
					return nil, err
				}
				defer rows.Close()
				var got []row
				for rows.Next() {
					var r row
					require.NoError(t, rows.Scan(&r.ID, &r.V))
					got = append(got, r)
				}
				return got, rows.Err()
			}
			sel := "select id, v from " + table
			q := sel + "_rows"
			got, err := read(q)
			require.NoError(t, err)
			require.ElementsMatch(t, want, got)
			got, err = read(q + " order by id")
			require.NoError(t, err)
			require.Equal(t, want, got)
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			var count int
			require.NoError(t, db.QueryRowContext(ctx, "select count(*) from "+table+"_rows").Scan(&count))
			require.Equal(t, 2, count)
			got, err = read(q + " limit 1")
			require.NoError(t, err)
			require.Len(t, got, 1)
			require.Contains(t, want, got[0])
			got, err = read(sel + "_empty")
			require.NoError(t, err)
			require.Empty(t, got)
			_, err = read(sel + "_bad")
			require.ErrorContains(t, err, "not int32")
			t.Run("cancel", func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				rows, err := db.QueryContext(ctx, q)
				require.NoError(t, err)
				defer rows.Close()
				require.True(t, rows.Next())
				cancel()
				// database/sql propagates context cancellation to open rows asynchronously.
				rowErr := rows.Err
				require.Eventually(t, func() bool { return rowErr() != nil }, timeout, time.Millisecond)
				require.ErrorIs(t, rows.Err(), context.Canceled)
			})
			got, err = read(q)
			require.NoError(t, err)
			require.ElementsMatch(t, want, got)

			t.Run("write_admission", func(t *testing.T) {
				// With no first row to sample, the planner uses its large estimate
				// and selects the S3 writer. A transaction retaining an earlier
				// write fails admission without waiting.
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				defer tx.Rollback()
				_, err = tx.ExecContext(ctx, "insert into extscan_repro.dst values (9, 'nine')")
				require.NoError(t, err)
				_, err = tx.ExecContext(ctx, "insert into extscan_repro.dst "+sel+"_empty")
				require.ErrorContains(t, err, "import minimum working layout needs")
				require.ErrorContains(t, err, "available 0")
			})
			t.Run("write_admission_waits_without_retained_resources", func(t *testing.T) {
				// The same import as the first write of BEGIN retains no
				// workspace or locks, so it waits like autocommit instead of
				// failing on a pressure snapshot. The sample never recovers here;
				// KILL QUERY proves the statement was waiting and is cancellable.
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				conn, err := db.Conn(ctx)
				require.NoError(t, err)
				defer conn.Close()
				_, err = conn.ExecContext(ctx, "begin")
				require.NoError(t, err)
				defer conn.ExecContext(context.Background(), "rollback")
				var id uint64
				require.NoError(t, conn.QueryRowContext(ctx, "select connection_id()").Scan(&id))
				done := make(chan error, 1)
				go func() {
					_, err := conn.ExecContext(ctx, "insert into extscan_repro.dst "+sel+"_empty")
					done <- err
				}()
				select {
				case err := <-done:
					t.Fatalf("import returned without waiting: %v", err)
				case <-time.After(time.Second):
				}
				_, err = db.ExecContext(ctx, fmt.Sprintf("kill query %d", id))
				require.NoError(t, err)
				select {
				case err = <-done:
				case <-ctx.Done():
					t.Fatal("killed import did not return")
				}
				require.Error(t, err)
				require.NotContains(t, err.Error(), "import minimum working layout needs")
			})
		})
	}
}
