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
	"context"
	"database/sql"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"strings"
	"time"
)

// Querier is the part of *sql.Conn the runner uses.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Measurement is what one query of a case recorded on one topology.
type Measurement struct {
	Case      string
	Row       string
	Query     string // "graph" or a baseline name
	SQL       string
	CNs       int
	Digest    Digest
	LatencyNS []int64
	Logical   LogicalSummary
	Physical  []PhysicalPlan // one per EXPLAIN PHYPLAN ANALYZE run
}

// scanRows runs a query, passes every row, joined with '|' and with NULL
// spelled out, to visit, and returns the elapsed time including the drain.
func scanRows(ctx context.Context, q Querier, query string, visit func(string)) (time.Duration, error) {
	start := time.Now()
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	values := make([]sql.RawBytes, len(cols))
	ptrs := make([]any, len(cols))
	for i := range values {
		ptrs[i] = &values[i]
	}
	fields := make([]string, len(cols))
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return 0, err
		}
		if visit == nil {
			continue
		}
		for i, v := range values {
			fields[i] = "NULL"
			if v != nil {
				fields[i] = string(v)
			}
		}
		visit(strings.Join(fields, "|"))
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	return time.Since(start), nil
}

func (r *caseRun) query(ctx context.Context, query string, visit func(string)) (time.Duration, error) {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.QueryTimeout)
	defer cancel()
	d, err := scanRows(ctx, r.q, query, visit)
	if err != nil {
		return 0, moerr.NewInternalErrorNoCtxf("%s: %v\n%s", r.c.Name, err, query)
	}
	return d, nil
}

func (r *caseRun) lines(ctx context.Context, query string) ([]string, error) {
	var out []string
	_, err := r.query(ctx, query, func(row string) { out = append(out, row) })
	return out, err
}

type caseRun struct {
	q   Querier
	cfg Config
	c   Case
}

// RunCase checks that every query of the case returns the graph's bag of
// rows, then measures them on the connected topology.
func RunCase(ctx context.Context, q Querier, cfg Config, cns int, c Case) ([]Measurement, error) {
	r := &caseRun{q: q, cfg: cfg, c: c}
	queries := append([]Query{c.Graph}, c.Baselines...)
	ms := make([]Measurement, len(queries))
	for i, query := range queries {
		ms[i] = Measurement{Case: c.Name, Row: c.Row, Query: query.Name, SQL: query.SQL, CNs: cns}
		d := &ms[i].Digest
		if _, err := r.query(ctx, query.SQL, d.Add); err != nil {
			return nil, err
		}
		if i > 0 && ms[i].Digest != ms[0].Digest {
			return nil, moerr.NewInternalErrorNoCtxf("%s: %s returns %d rows %+v, the graph query %d rows %+v",
				c.Name, query.Name, ms[i].Digest.Rows, ms[i].Digest, ms[0].Digest.Rows, ms[0].Digest)
		}
	}
	for w := 0; w < cfg.Warmup; w++ {
		for _, query := range queries {
			if _, err := r.query(ctx, query.SQL, nil); err != nil {
				return nil, err
			}
		}
	}
	// Rotate the order every round so that no query always runs first.
	for round := 0; round < cfg.Runs; round++ {
		for k := range queries {
			i := (k + round) % len(queries)
			d, err := r.query(ctx, queries[i].SQL, nil)
			if err != nil {
				return nil, err
			}
			ms[i].LatencyNS = append(ms[i].LatencyNS, d.Nanoseconds())
		}
	}
	for i, query := range queries {
		lines, err := r.lines(ctx, "explain analyze "+query.SQL)
		if err != nil {
			return nil, err
		}
		ms[i].Logical = SummarizeLogical(ParseLogical(lines))
		for p := 0; p < cfg.PlanRuns; p++ {
			lines, err := r.lines(ctx, "explain phyplan analyze "+query.SQL)
			if err != nil {
				return nil, err
			}
			ms[i].Physical = append(ms[i].Physical, ParsePhysical(lines))
		}
	}
	return ms, nil
}
