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

//go:build graphbench

package graphbench

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// TestGraphBench runs the configured dataset on one embedded cluster per
// GRAPHBENCH_CNS entry and writes JSON and Markdown reports to GRAPHBENCH_OUT.
// A result mismatch between a graph query and a baseline fails the test; the
// acceptance verdicts are reported, not asserted.
func TestGraphBench(t *testing.T) {
	cfg, err := LoadConfig()
	require.NoError(t, err)
	ds, err := datasetFor(t, cfg)
	require.NoError(t, err)
	stamp := time.Now().UTC().Format("20060102-150405")
	var verdicts []Verdict
	var measurements []Measurement
	for _, cns := range cfg.CNCounts {
		ms, vs := runTopology(t, cfg, ds, cns)
		measurements = append(measurements, ms...)
		verdicts = append(verdicts, vs...)
	}
	base := filepath.Join(cfg.Out, fmt.Sprintf("graphbench-%s-%s", ds.Name, stamp))
	report := Markdown(fmt.Sprintf("%s (runs=%d, warmup=%d)", ds.Name, cfg.Runs, cfg.Warmup), verdicts)
	require.NoError(t, os.WriteFile(base+".md", []byte(report), 0o644))
	raw, err := json.MarshalIndent(struct {
		Config       Config
		Measurements []Measurement
		Verdicts     []Verdict
	}{cfg, measurements, verdicts}, "", "  ")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(base+".json", raw, 0o644))
	t.Logf("reports: %s.md and %s.json\n%s", base, base, report)
}

func datasetFor(t *testing.T, cfg Config) (Dataset, error) {
	switch cfg.Dataset {
	case "synthetic":
		return SyntheticDataset(cfg.Scale), nil
	case "ldbc-fixture":
		dir := t.TempDir()
		if err := WriteLDBCFixture(dir); err != nil {
			return Dataset{}, err
		}
		return LDBCDataset(dir)
	default:
		return LDBCDataset(cfg.LDBCDir)
	}
}

// runTopology starts a cluster with cns compute nodes, loads the dataset,
// declares its graphs and runs every selected case.
func runTopology(t *testing.T, cfg Config, ds Dataset, cns int) ([]Measurement, []Verdict) {
	ctx := context.Background()
	// Production defaults: no test-mode memory or spill limits.
	c, err := embed.NewCluster(embed.WithCNCount(cns))
	require.NoError(t, err)
	require.NoError(t, c.Start())
	defer func() { require.NoError(t, c.Close()) }()
	cn, err := c.GetCNService(0)
	require.NoError(t, err)
	db, err := sql.Open("mysql", fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
	require.NoError(t, err)
	defer db.Close()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	// DDL can fail until every compute node has registered its query service.
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err = conn.ExecContext(ctx, "create database "+ds.Database)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Second)
	}
	require.NoError(t, err)
	exec := func(statement string) {
		started := time.Now()
		_, err := conn.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
		t.Logf("%d CN: %.1fs %s", cns, time.Since(started).Seconds(), firstLine(statement))
	}
	exec("use " + ds.Database)
	for _, statement := range ds.Setup {
		exec(statement)
	}
	for _, table := range ds.Tables {
		exec(fmt.Sprintf("select mo_ctl('dn', 'flush', '%s.%s')", ds.Database, table))
	}
	for _, ddl := range ds.Graphs {
		exec(ddl)
	}

	values := map[string]string{}
	for _, p := range ds.Params {
		var v string
		query := Substitute(p.SQL, values)
		require.NoError(t, conn.QueryRowContext(ctx, query).Scan(&v), query)
		values[p.Name] = v
		t.Logf("%d CN: parameter %s = %s", cns, p.Name, v)
	}

	var measurements []Measurement
	var verdicts []Verdict
	for _, cs := range ds.Cases {
		if !cfg.Cases.MatchString(cs.Name) {
			continue
		}
		cs = cs.WithParams(values)
		started := time.Now()
		ms, err := RunCase(ctx, conn, cfg, cns, cs)
		require.NoError(t, err)
		vs := Evaluate(ms)
		measurements = append(measurements, ms...)
		verdicts = append(verdicts, vs...)
		t.Logf("%d CN: %s done in %.1fs, %d rows, pass=%t", cns, cs.Name, time.Since(started).Seconds(), ms[0].Digest.Rows, vs[0].Pass())
	}
	return measurements, verdicts
}

func firstLine(s string) string {
	s = strings.TrimSpace(s)
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if len(s) > 120 {
		s = s[:120] + "..."
	}
	return s
}
