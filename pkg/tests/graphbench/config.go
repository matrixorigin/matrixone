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

package graphbench

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Config selects what one benchmark invocation runs. It is read once from
// GRAPHBENCH_* environment variables so that `go test` needs no custom flags.
type Config struct {
	Dataset      string         // "synthetic", "ldbc" or "ldbc-fixture"
	Scale        int64          // synthetic: vertices of the employee table
	LDBCDir      string         // ldbc: the dataset's root directory
	CNCounts     []int          // one cluster per entry, in order
	Warmup       int            // unmeasured runs of every query
	Runs         int            // measured runs of every query
	PlanRuns     int            // EXPLAIN PHYPLAN ANALYZE runs of every query
	Cases        *regexp.Regexp // case names to run
	Out          string         // directory for the reports
	QueryTimeout time.Duration
}

func envOr(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func envInt(name string, fallback int64) (int64, error) {
	v := envOr(name, strconv.FormatInt(fallback, 10))
	n, err := strconv.ParseInt(strings.ReplaceAll(v, "_", ""), 10, 64)
	if err != nil || n < 0 {
		return 0, moerr.NewInternalErrorNoCtxf("%s=%q: want a non-negative integer", name, v)
	}
	return n, nil
}

// LoadConfig reads the configuration; the defaults are a quick smoke run.
func LoadConfig() (Config, error) {
	c := Config{
		Dataset: envOr("GRAPHBENCH_DATASET", "synthetic"),
		LDBCDir: os.Getenv("GRAPHBENCH_LDBC_DIR"),
		Out:     envOr("GRAPHBENCH_OUT", os.TempDir()),
	}
	switch c.Dataset {
	case "synthetic", "ldbc-fixture":
	case "ldbc":
		if c.LDBCDir == "" {
			return c, moerr.NewInternalErrorNoCtx("GRAPHBENCH_DATASET=ldbc needs GRAPHBENCH_LDBC_DIR")
		}
	default:
		return c, moerr.NewInternalErrorNoCtxf("GRAPHBENCH_DATASET=%q: want synthetic, ldbc or ldbc-fixture", c.Dataset)
	}
	var err error
	ints := []struct {
		name     string
		fallback int64
		dst      *int
	}{
		{"GRAPHBENCH_WARMUP", 2, &c.Warmup},
		{"GRAPHBENCH_RUNS", 10, &c.Runs},
		{"GRAPHBENCH_PLAN_RUNS", 5, &c.PlanRuns},
	}
	for _, f := range ints {
		n, err := envInt(f.name, f.fallback)
		if err != nil {
			return c, err
		}
		*f.dst = int(n)
	}
	if c.Runs == 0 || c.PlanRuns == 0 {
		return c, moerr.NewInternalErrorNoCtx("GRAPHBENCH_RUNS and GRAPHBENCH_PLAN_RUNS must be positive")
	}
	if c.Scale, err = envInt("GRAPHBENCH_SCALE", 3000); err != nil {
		return c, err
	}
	if c.Scale < 3000 {
		return c, moerr.NewInternalErrorNoCtxf("GRAPHBENCH_SCALE=%d: want at least 3000 vertices", c.Scale)
	}
	timeout, err := envInt("GRAPHBENCH_QUERY_TIMEOUT_SECONDS", 1800)
	if err != nil {
		return c, err
	}
	c.QueryTimeout = time.Duration(timeout) * time.Second
	for _, part := range strings.Split(envOr("GRAPHBENCH_CNS", "1"), ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n < 1 {
			return c, moerr.NewInternalErrorNoCtxf("GRAPHBENCH_CNS=%q: want a comma-separated list of positive counts", part)
		}
		c.CNCounts = append(c.CNCounts, n)
	}
	if c.Cases, err = regexp.Compile(envOr("GRAPHBENCH_CASES", ".")); err != nil {
		return c, moerr.NewInternalErrorNoCtxf("GRAPHBENCH_CASES: %v", err)
	}
	return c, nil
}
