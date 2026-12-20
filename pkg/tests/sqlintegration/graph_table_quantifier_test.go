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
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/embed"
	"github.com/stretchr/testify/require"
)

// walkEdge is an edge of the test graph. Road edges connect towns and have a
// length; ferries connect a town to an island and back.
type walkEdge struct {
	table, from, to string
	length          int
}

type walkStep struct {
	table      string // "" is any edge table
	reverse    bool   // follow edges from their end to their start
	either     bool
	longer     int // 0, or roads must be longer
	least, max int
}

// walkKey is the two ends and the number of edges of a walk.
type walkKey struct {
	from, to string
	length   int
}

// countWalks lists the walks of least to max edges from each vertex by
// following edges one at a time, and counts them per pair of ends and length.
func countWalks(vertices []string, edges []walkEdge, s walkStep) map[walkKey]int {
	found := make(map[walkKey]int)
	var follow func(start, at string, length int)
	follow = func(start, at string, length int) {
		if length >= s.least {
			found[walkKey{start, at, length}]++
		}
		if length == s.max {
			return
		}
		for _, e := range edges {
			if (s.table != "" && e.table != s.table) || (s.longer > 0 && (e.table != "road" || e.length <= s.longer)) {
				continue
			}
			if (s.either || !s.reverse) && e.from == at {
				follow(start, e.to, length+1)
			}
			// A loop is one edge, not one per direction.
			if (s.either || s.reverse) && e.to == at && (!s.either || e.from != e.to) {
				follow(start, e.from, length+1)
			}
		}
	}
	for _, v := range vertices {
		follow(v, v, 0)
	}
	return found
}

// A bounded quantifier returns one row per walk. The expected walks are
// enumerated edge by edge, independently of the plan.
func TestGraphTableBoundedQuantifiers(t *testing.T) {
	towns, islands := []string{"t1", "t2", "t3", "t4"}, []string{"i1", "i2"}
	edges := []walkEdge{
		// A cycle of three towns, a parallel road, a loop and a dead end.
		{"road", "t1", "t2", 300}, {"road", "t2", "t3", 500}, {"road", "t3", "t1", 400},
		{"road", "t1", "t2", 900}, {"road", "t2", "t2", 100}, {"road", "t3", "t4", 200},
		{"ferry", "t1", "i1", 0}, {"ferry", "t4", "i1", 0}, {"ferry", "t4", "i2", 0},
		{"back", "i1", "t2", 0}, {"back", "i2", "t4", 0},
	}
	runSQLIntegration(t, func(c embed.Cluster) {
		cn, err := c.GetCNService(0)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		const database = "pgq_quantifier"
		conn := pgOpen(t, ctx, fmt.Sprintf("dump:111@tcp(127.0.0.1:%d)/", cn.GetServiceConfig().CN.Frontend.Port))
		defer cleanupSQLIntegration(t, cn, "drop database if exists "+database)
		setup := []string{"create database " + database, "use " + database}
		for _, table := range []string{"town", "island"} {
			setup = append(setup, "create table "+table+" (name varbinary(8) primary key)")
		}
		setup = append(setup, "insert into town values ('"+strings.Join(towns, "'), ('")+"')", "insert into island values ('"+strings.Join(islands, "'), ('")+"')")
		for _, table := range []string{"road", "ferry", "back"} {
			setup = append(setup, "create table "+table+" (id int primary key, src varbinary(8), dst varbinary(8), length int)")
		}
		for i, e := range edges {
			setup = append(setup, fmt.Sprintf("insert into %s values (%d, '%s', '%s', %d)", e.table, i, e.from, e.to, e.length))
		}
		edgeTable := func(table, source, destination, properties string) string {
			return fmt.Sprintf("%[1]s as %[1]s key (id) source key (src) references %[2]s (name) destination key (dst) references %[3]s (name) label %[1]s %[4]s", table, source, destination, properties)
		}
		setup = append(setup, "create property graph map vertex tables (town as town key (name) label town properties (name), island as island key (name) label island properties (name)) edge tables ("+
			edgeTable("road", "town", "town", "properties (length)")+", "+edgeTable("ferry", "town", "island", "no properties")+", "+edgeTable("back", "island", "town", "no properties")+")")
		pgExec(t, ctx, conn, setup...)
		// Filters on flushed rows also skip blocks, by the names of columns. No
		// other column has values as large as the lengths.
		for _, table := range []string{"town", "island", "road", "ferry", "back"} {
			require.Len(t, graphRows(t, ctx, conn, "select mo_ctl('dn', 'flush', '"+database+"."+table+"')"), 1)
		}

		all := append(append([]string{}, towns...), islands...)
		for _, tc := range []struct {
			edge string
			walk walkStep
		}{
			{"-[is road]->{1,4}", walkStep{table: "road", least: 1, max: 4}},
			{"-[is road]->{3}", walkStep{table: "road", least: 3, max: 3}},
			{"-[is road]->{,3}", walkStep{table: "road", max: 3}},
			{"<-[is road]-{2,3}", walkStep{table: "road", reverse: true, least: 2, max: 3}},
			{"-[is road]-{0,3}", walkStep{table: "road", either: true, max: 3}},
			{"-[e is road where e.length > 200]->{1,3}", walkStep{table: "road", longer: 200, least: 1, max: 3}},
			// Edges of several tables, also in one walk.
			{"->{1,4}", walkStep{least: 1, max: 4}},
			{"-{2}", walkStep{either: true, least: 2, max: 2}},
		} {
			t.Run(tc.edge, func(t *testing.T) {
				want := countWalks(all, edges, tc.walk)
				for _, end := range []struct{ match, where string }{{"(a)" + tc.edge + "(b)", ""}, {"(a)" + tc.edge + "(b)", " where a.name = 't1'"}, {"(a is town)" + tc.edge + "(a)", ""}, {"(a)" + tc.edge + "(b is island)", ""}} {
					var rows []string
					for walk, n := range want {
						loop, toIsland := strings.HasSuffix(end.match, "(a)"), strings.HasSuffix(end.match, "island)")
						if (end.where != "" && walk.from != "t1") || (loop && (walk.from != walk.to || walk.from[0] != 't')) || (toIsland && walk.to[0] != 'i') {
							continue
						}
						rows = append(rows, fmt.Sprintf("%s|%s|%d|%d", walk.from, walk.to, walk.length, n))
					}
					last := "b.name"
					if strings.HasSuffix(end.match, "(a)") {
						last = "a.name"
					}
					require.ElementsMatch(t, rows, graphRows(t, ctx, conn, "select x, y, edges, count(*) from graph_table(map match p = "+end.match+end.where+" columns (a.name as x, "+last+" as y, path_length(p) as edges)) g group by x, y, edges"), end.match+end.where)
				}
			})
		}
	})
}
