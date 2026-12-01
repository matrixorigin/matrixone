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

package isolated

import (
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

type ivfBenchRow struct {
	id       int
	title    string
	category int
	distance float64
}

// Use -benchtime=48x -count=1 -v for balanced rounds and raw latency samples.
// Run this same file on each revision. Each size starts its own single-CN cluster.
func BenchmarkIVFNullableOrder(b *testing.B) {
	for _, size := range []int{4096, 32768} {
		b.Run(fmt.Sprint(size), func(b *testing.B) { benchmarkIVFNullableOrder(b, size) })
	}
}

func benchmarkIVFNullableOrder(b *testing.B, size int) {
	const limit = 20
	ctx := b.Context()
	cluster, err := embed.NewCluster(embed.WithTesting(), embed.WithDataPath(b.TempDir()), embed.WithCNCount(1))
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, cluster.Close()) })
	require.NoError(b, cluster.Start())
	cn, err := cluster.GetCNService(0)
	require.NoError(b, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, db.Close()) })
	loader, err := db.Conn(ctx)
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, loader.Close()) })

	exec := func(c *sql.Conn, q string) {
		b.Helper()
		_, err := c.ExecContext(ctx, q)
		require.NoError(b, err, q)
	}
	exec(loader, "create database ivf_nullable_bench")
	exec(loader, "use ivf_nullable_bench")
	for _, schema := range []struct{ table, constraint string }{{"documents", ""}, {"required_docs", " NOT NULL"}} {
		exec(loader, "create table "+schema.table+" (id int primary key, title varchar(32), category int, embedding vecf32(3)"+schema.constraint+")")
	}
	exec(loader, fmt.Sprintf("insert into documents select result, concat('title_', result), mod(result, 64), "+
		"cast(concat('[', mod(result * 131, %d), ',0,0]') as vecf32(3)) from generate_series(1, %d) g", size, size))
	exec(loader, "insert into required_docs select * from documents")

	// 131 is odd and both sizes are powers of two. Distances are distinct,
	// with the nearest IDs spread across the table's primary-key order.
	want := make([]ivfBenchRow, limit)
	for id := 1; id <= size; id++ {
		d := id * 131 % size
		if d < limit {
			want[d] = ivfBenchRow{id, fmt.Sprintf("title_%d", id), id % 64, float64(d)}
		}
	}
	const probe = "[0,0,0]"
	statement := func(table, predicate, operand string) string {
		return fmt.Sprintf("select id, title, category, l2_distance(embedding, cast(%s as vecf32(3))) as d from %s%s order by d limit %d",
			operand, table, predicate, limit)
	}
	literal := "'" + probe + "'"
	unindexed := statement("documents", "", literal)
	rows, err := loader.QueryContext(ctx, unindexed)
	require.NoError(b, err)
	require.Equal(b, want, readIVFBenchPage(b, rows), "unindexed SQL oracle")
	for _, table := range []string{"documents", "required_docs"} {
		var total, populated int
		err := loader.QueryRowContext(ctx, "select count(*), count(embedding) from "+table).Scan(&total, &populated)
		require.NoError(b, err)
		require.Equal(b, size, total)
		require.Equal(b, size, populated)
		exec(loader, "create index vi using ivfflat on "+table+"(embedding) lists=4 op_type 'vector_l2_ops' include(title, category)")
		exec(loader, "analyze table "+table)
	}

	reader, err := db.Conn(ctx) // loader still holds its connection
	require.NoError(b, err)
	b.Cleanup(func() { require.NoError(b, reader.Close()) })
	exec(reader, "use ivf_nullable_bench")
	exec(reader, "set session probe_limit = 4") // the oracle and IVF cover the same candidate universe
	var probes int
	require.NoError(b, reader.QueryRowContext(ctx, "select @@session.probe_limit").Scan(&probes))
	require.Equal(b, 4, probes)
	b.Logf("rows=%d k=%d lists=4 probe_limit=%d prepared_arg=%s", size, limit, probes, probe)
	openQuery := func(q string, prepared bool) func() (*sql.Rows, error) {
		if !prepared {
			return func() (*sql.Rows, error) { return reader.QueryContext(ctx, q) }
		}
		stmt, err := reader.PrepareContext(ctx, q)
		require.NoError(b, err, q)
		b.Cleanup(func() { require.NoError(b, stmt.Close()) })
		return func() (*sql.Rows, error) { return stmt.QueryContext(ctx, probe) }
	}

	cases := []struct {
		name     string
		query    string
		prepared bool
	}{
		{"nullable", unindexed, false},
		{"filtered", statement("documents", " where embedding is not null", literal), false},
		{"required", statement("required_docs", "", literal), false},
		{"nullable-prepared", statement("documents", "", "?"), true},
		{"filtered-prepared", statement("documents", " where embedding is not null", "?"), true},
		{"required-prepared", statement("required_docs", "", "?"), true},
	}
	run := make([]func() (*sql.Rows, error), len(cases))
	first := make([]int64, len(cases))
	samples := make([][]int64, len(cases))
	for i, c := range cases {
		run[i] = openQuery(c.query, c.prepared)
		samples[i] = make([]int64, 0, b.N)
	}

	// First use is after setup in a shared engine, with no cache flush. Keep
	// it separate from three warm-up rounds and the balanced timed rounds.
	const warmups = 3
	for round := 0; round < 1+warmups+b.N; round++ {
		if round == 1+warmups {
			b.ResetTimer()
		}
		for j := range cases {
			i := (j + round) % len(cases)
			start := time.Now()
			rows, err := run[i]()
			if err != nil {
				b.Fatalf("%s: %v", cases[i].name, err)
			}
			got := readIVFBenchPage(b, rows)
			ns := time.Since(start).Nanoseconds()
			require.Equal(b, want, got, cases[i].name)
			if round == 0 {
				first[i] = ns
			} else if round > warmups {
				samples[i] = append(samples[i], ns)
			}
		}
	}
	b.StopTimer()
	b.ReportMetric(0, "ns/op") // one benchmark iteration contains six different queries
	for i, c := range cases {
		values := samples[i]
		b.Logf("%s rows=%d k=%d first_use_ns=%d warm_samples_ns=%v SQL=%s", c.name, size, limit, first[i], values, c.query)
		slices.Sort(values)
		b.ReportMetric(float64(values[(50*len(values)-1)/100])/1e3, c.name+"-p50-us")
		b.ReportMetric(float64(values[(95*len(values)-1)/100])/1e3, c.name+"-p95-us")

		// Explain the same protocol and parameter as the timed query. Per-node
		// inputRows, inputBlocks, ReadSize (total/S3/disk) and MemorySize are
		// left in the plan, preserving their scope for index-internal reads.
		rows, err := openQuery("explain analyze "+c.query, c.prepared)()
		require.NoError(b, err)
		var lines []string
		for rows.Next() {
			var line string
			require.NoError(b, rows.Scan(&line))
			lines = append(lines, line)
		}
		require.NoError(b, rows.Err())
		require.NoError(b, rows.Close())
		require.NotEmpty(b, lines)
		plan := strings.Join(lines, "\n")
		b.Logf("%s EXPLAIN ANALYZE\n%s", c.name, plan)
		if c.name == "required" {
			require.Contains(b, strings.ToLower(plan), "table function on ivf_search", "NOT NULL / literal positive control")
		}
	}
}

func readIVFBenchPage(b *testing.B, rows *sql.Rows) []ivfBenchRow {
	b.Helper()
	defer rows.Close()
	var result []ivfBenchRow
	for rows.Next() {
		var row ivfBenchRow
		if err := rows.Scan(&row.id, &row.title, &row.category, &row.distance); err != nil {
			b.Fatal(err)
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		b.Fatal(err)
	}
	return result
}
