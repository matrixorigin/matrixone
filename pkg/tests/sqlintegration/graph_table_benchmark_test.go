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
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/tests/testutils"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace/statistic"
	"github.com/stretchr/testify/require"
)

type oneHopTiming struct {
	tag       string
	plan, run time.Duration
}

// Run with -run '^$' -bench '^BenchmarkOneHopGraphTable$' -benchtime=1x -v.
// One benchmark iteration is the complete experiment on a fresh database.
func BenchmarkOneHopGraphTable(b *testing.B) { benchmarkGraphTables(b, false, benchmarkOneHopOnConn) }
func BenchmarkMultiHopGraphTable(b *testing.B) {
	benchmarkGraphTables(b, false, benchmarkMultiHopOnConn)
}
func BenchmarkDistributedThreeHopGraphTable(b *testing.B) {
	benchmarkGraphTables(b, true, benchmarkDistributedThreeHopOnConn)
}

func benchmarkGraphTables(b *testing.B, twoCN bool, run func(*testing.B, *sql.Conn, <-chan oneHopTiming)) {
	// Install the observer only while the embedded server is stopped. It copies
	// two request-local durations before the normal terminal reporter releases
	// the statement. Untagged client and background SQL never publish samples.
	require.NoError(b, embed.CloseBaseClusterTests())
	require.NoError(b, embed.CloseSingleCNBaseClusterTests())
	originalReport := motrace.ReportStatement
	samples := make(chan oneHopTiming, 1)
	motrace.ReportStatement = func(ctx context.Context, s *motrace.StatementInfo) error {
		if s.Status == motrace.StatementStatusSuccess && bytes.HasPrefix(s.Statement, []byte("SELECT /*pgq_sample_")) {
			tag, _, _ := strings.Cut(string(s.Statement), "*/")
			sample := oneHopTiming{tag: tag}
			if stats := statistic.StatsInfoFromContext(ctx); stats != nil {
				sample.plan = stats.PlanStage.PlanDuration
				sample.run = stats.ExecuteStage.ExecutionDuration
			}
			select {
			case samples <- sample:
			default:
				b.Errorf("unexpected extra terminal timing for %s", tag)
			}
		}
		return originalReport(ctx, s)
	}
	defer func() { motrace.ReportStatement = originalReport }()
	runCluster, closeCluster := embed.RunSingleCNBaseClusterTests, embed.CloseSingleCNBaseClusterTests
	if twoCN {
		runCluster, closeCluster = embed.RunBaseClusterTests, embed.CloseBaseClusterTests
	}
	defer func() { require.NoError(b, closeCluster()) }()

	runCluster(b, func(c embed.Cluster) {
		if twoCN {
			cn, err := c.GetCNService(0)
			require.NoError(b, err)
			coordinator := cn.RawService().(cnservice.Service)
			require.Eventually(b, func() bool {
				clusterservice.GetMOCluster(cn.ServiceID()).ForceRefresh(true)
				nodes, err := coordinator.GetEngine().Nodes(false, "sys", "dump", nil)
				return err == nil && len(nodes) == 2
			}, 15*time.Second, 100*time.Millisecond, "both CNs must be available for query scheduling")
		}
		tp := motrace.GetTracerProvider()
		enabled := tp.IsEnable()
		tp.SetEnable(true)
		defer tp.SetEnable(enabled)
		for range b.N {
			withOneHopGraph(b, b.Context(), c, "pgq_benchmark", func(conn *sql.Conn) {
				run(b, conn, samples)
			})
		}
	})
	b.ReportMetric(0, "ns/op") // setup and profiling are outside the reported query timings
}

type graphBenchmarkCase struct {
	name, filter string
	counts       map[string]int
	queries      []graphQueryForm
}

func loadGraphBenchEmployees(b *testing.B, conn *sql.Conn) {
	ctx := b.Context()
	execOneHopSQL(b, ctx, conn, "insert into employee values (1, 'Robin', null), (2, 'Dana', null)")
	execOneHopSQL(b, ctx, conn, `insert into employee
		select result + 2, case when mod(result, 1001) = 0 then 'Alice' else 'Staff' end,
		case when mod(result, 10) < 9 then 1 else 2 end from generate_series(1, 1000000) g`)
}

func benchmarkOneHopOnConn(b *testing.B, conn *sql.Conn, samples <-chan oneHopTiming) {
	loadGraphBenchEmployees(b, conn)
	benchmarkGraphCases(b, conn, samples, false, []graphBenchmarkCase{
		{"Alice", "Alice", map[string]int{"Robin": 899, "Dana": 100}, oneHopQueries[:]},
		{"Staff", "Staff", map[string]int{"Robin": 899101, "Dana": 99900}, oneHopQueries[:]},
	})
}

func addGraphBenchManagers(b *testing.B, conn *sql.Conn) {
	ctx := b.Context()
	execOneHopSQL(b, ctx, conn, createDownwardGraph())
	execOneHopSQL(b, ctx, conn, "insert into employee values (1000003,'Kim',1000005),(1000004,'Pat',1000005),(1000005,'Lee',null)")
	execOneHopSQL(b, ctx, conn, "update employee set manager_id = 1000003 where id = 1")
	execOneHopSQL(b, ctx, conn, "update employee set manager_id = 1000004 where id = 2")
}

func benchmarkMultiHopOnConn(b *testing.B, conn *sql.Conn, samples <-chan oneHopTiming) {
	loadGraphBenchEmployees(b, conn)
	addGraphBenchManagers(b, conn)
	benchmarkGraphCases(b, conn, samples, false, []graphBenchmarkCase{
		{"2_up_Alice", "Alice", map[string]int{"Kim": 899, "Pat": 100}, chainQueries(2, false)},
		{"2_up_Staff", "Staff", map[string]int{"Kim": 899101, "Pat": 99900}, chainQueries(2, false)},
		{"2_down_Kim", "Kim", map[string]int{"Alice": 899, "Staff": 899101}, chainQueries(2, true)},
		{"3_up_Alice", "Alice", map[string]int{"Lee": 999}, chainQueries(3, false)},
		{"3_up_Staff", "Staff", map[string]int{"Lee": 999001}, chainQueries(3, false)},
		{"3_down_Lee", "Lee", map[string]int{"Alice": 999, "Staff": 999001}, chainQueries(3, true)},
	})
}

func benchmarkDistributedThreeHopOnConn(b *testing.B, conn *sql.Conn, samples <-chan oneHopTiming) {
	loadGraphBenchEmployees(b, conn)
	execOneHopSQL(b, b.Context(), conn, "select mo_ctl('dn','flush','pgq_benchmark.employee')")
	addGraphBenchManagers(b, conn)
	execOneHopSQL(b, b.Context(), conn, "select mo_ctl('dn','flush','pgq_benchmark.employee')")
	previous := plan.GetForceScanOnMultiCN()
	plan.SetForceScanOnMultiCN(true)
	defer plan.SetForceScanOnMultiCN(previous)
	benchmarkGraphCases(b, conn, samples, true, []graphBenchmarkCase{
		{"3_down_Lee", "Lee", map[string]int{"Alice": 999, "Staff": 999001}, chainQueries(3, true)[:2]},
	})
}

func benchmarkGraphCases(b *testing.B, conn *sql.Conn, samples <-chan oneHopTiming, requireRemote bool, filters []graphBenchmarkCase) {
	ctx := b.Context()
	for _, filter := range filters {
		for _, form := range filter.queries {
			got := make(map[string]int)
			readManagerNames(b, ctx, conn, fmt.Sprintf(form.sql, filter.filter), got)
			require.Equal(b, filter.counts, got, "%s/%s", filter.name, form.name)
		}
	}
	const warmups, rounds = 3, 9
	for _, filter := range filters {
		type durations struct{ plan, run, client []time.Duration }
		byForm := make([]durations, len(filter.queries))
		for round := 0; round < warmups+rounds; round++ {
			for offset := range filter.queries {
				i := (round + offset) % len(filter.queries)
				form := filter.queries[i]
				query := fmt.Sprintf(form.sql, filter.filter)
				// A distinct raw SQL hash misses the session's ordinary plan
				// cache. Check the actual PlanDuration for each exact tag below.
				tag := fmt.Sprintf("SELECT /*pgq_sample_%s_%s_%02d", filter.name, form.name, round)
				query = tag + "*/" + strings.TrimPrefix(query, "SELECT")
				start := time.Now()
				readManagerNames(b, ctx, conn, query, nil)
				client := time.Since(start)
				var server oneHopTiming
				select {
				case server = <-samples:
				case <-time.After(5 * time.Second):
					b.Fatalf("no terminal statement timing for %s", tag)
				}
				require.Equal(b, tag, server.tag)
				require.Positive(b, server.plan, "missing fresh plan for %s", tag)
				require.Positive(b, server.run, "missing execution timing for %s", tag)
				if round >= warmups {
					d := &byForm[i]
					d.plan = append(d.plan, server.plan)
					d.run = append(d.run, server.run)
					d.client = append(d.client, client)
				}
			}
		}
		for i, form := range filter.queries {
			d := byForm[i]
			for _, metric := range []struct {
				name   string
				values []time.Duration
			}{{"plan", d.plan}, {"run", d.run}, {"client", d.client}} {
				slices.Sort(metric.values)
				median := metric.values[rounds/2]
				b.ReportMetric(float64(median.Nanoseconds())/1e6, filter.name+"/"+form.name+"/"+metric.name+"-ms")
			}
		}
	}
	// Profile after all measurements so operator instrumentation and discarding
	// EXPLAIN's result stream cannot change a timed query.
	for _, filter := range filters {
		for _, form := range filter.queries {
			for _, explain := range []string{"EXPLAIN", "EXPLAIN PHYPLAN ANALYZE"} {
				plan, err := testutils.QueryText(ctx, conn, explain+" "+fmt.Sprintf(form.sql, filter.filter))
				require.NoError(b, err)
				require.NotEmpty(b, plan)
				b.Logf("PGQ PLAN %s/%s %s\n%s\nEND PGQ PLAN", filter.name, form.name, explain, plan)
				if requireRemote && explain == "EXPLAIN PHYPLAN ANALYZE" {
					// A broadcast sends its output to every receiver. Match the
					// measured row count and peer address on that same operator.
					const broadcast = `dispatch CallNum:[1-9]\d* .*OutRows:[1-9]\d* .*bytes +to all of MergeReceiver \[[^]]*\] cross-cn receiver info: \[addr: [^,]+`
					require.Regexp(b, broadcast, plan, form.name)
				}
			}
		}
	}
}
