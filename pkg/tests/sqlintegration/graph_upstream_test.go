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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// Cases adapted from other systems' SQL/PGQ regression suites and
// documentation. Each case keeps its upstream location so a reviewer can
// compare the adaptation with the original statement and result.
//
// Adaptations are limited to rewrites that keep the statement's meaning in
// MatrixOne's supported subset (docs/design/sql-pgq-one-multi-hops.md):
//   - a graph declaration spells out the alias, KEY, labels and properties
//     that the upstream declaration left implicit, and KEY is the primary key;
//   - a property defined by an expression or a rename is stored in a base
//     column of the property's name with the same values;
//   - an edge pattern without a label carries the disjunction of every edge
//     label of the graph, which selects the same edge tables;
//   - a COLUMNS item whose name an earlier item already uses gets an alias,
//     since MatrixOne, like MySQL for a derived table, rejects duplicate
//     column names where DuckDB renames them;
//   - result values use MatrixOne's text format (dates as YYYY-MM-DD, NULL).
// A case whose upstream semantics MatrixOne deliberately does not share
// states the deviation in its note and asserts MatrixOne's documented result.

// upstreamGraphCase is one adapted statement.
type upstreamGraphCase struct {
	ref     string   // upstream file and line, or documentation example
	sql     string   // adapted statement
	args    []any    // prepared-statement parameters
	want    []string // expected rows: columns joined by '|', NULL spelled out
	ordered bool     // the statement orders every row
	err     string   // MatrixOne rejects the statement with this message fragment
	note    string   // adaptation, rejection reason or deviation
}

// upstreamGraphStep installs tables and graph declarations, then runs cases.
// A declaration replaces an earlier one with the same name, which stands in
// for the upstream ALTER PROPERTY GRAPH between steps.
type upstreamGraphStep struct {
	setup  []string
	graphs []string
	cases  []upstreamGraphCase
}

var graphDeclName = regexp.MustCompile(`(?i)create\s+property\s+graph\s+(\w+)`)

// runUpstreamGraphSuite runs the steps in a fresh database on the shared
// single-CN cluster and removes the database and declarations afterwards.
func runUpstreamGraphSuite(t *testing.T, database string, steps []upstreamGraphStep) {
	t.Helper()
	runSQLIntegration(t, func(c embed.Cluster) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		db, conn := openGraphDatabase(t, ctx, cn, database)
		defer db.Close()
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		defer conn.Close()

		removers := map[string]func(){}
		defer func() {
			for _, remove := range removers {
				remove()
			}
		}()
		for _, step := range steps {
			graphExec(t, ctx, conn, step.setup...)
			for _, ddl := range step.graphs {
				m := graphDeclName.FindStringSubmatch(ddl)
				require.NotNil(t, m, ddl)
				name := strings.ToLower(m[1])
				if remove, ok := removers[name]; ok {
					remove()
				}
				removers[name] = registerGraph(t, ctx, conn, ddl)
			}
			for _, tc := range step.cases {
				t.Run(tc.ref, func(t *testing.T) {
					runUpstreamGraphCase(t, ctx, conn, tc)
				})
			}
		}
	})
}

func runUpstreamGraphCase(t *testing.T, ctx context.Context, q graphQuerier, tc upstreamGraphCase) {
	t.Helper()
	if tc.err != "" {
		err := graphQueryError(ctx, q, tc.sql, tc.args...)
		require.Error(t, err, "%s\n%s", tc.sql, tc.note)
		require.Contains(t, err.Error(), tc.err, "%s\n%s", tc.sql, tc.note)
		return
	}
	got := graphRows(t, ctx, q, tc.sql, tc.args...)
	want := tc.want
	if want == nil {
		want = []string{}
	}
	if tc.ordered {
		require.Equal(t, want, got, "%s\n%s", tc.sql, tc.note)
		return
	}
	require.ElementsMatch(t, want, got, "%s\n%s", tc.sql, tc.note)
}
