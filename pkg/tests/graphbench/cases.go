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
	"fmt"
	"strings"
)

// Query is one SQL statement the benchmark runs.
type Query struct {
	Name string
	SQL  string
}

// Case is a GRAPH_TABLE query and hand-written SQL written independently
// from the graph definition. Every baseline must return the same bag of rows.
// The first baseline is the matching one: the acceptance rules compare the
// graph plan with it.
type Case struct {
	Name      string
	Row       string // the acceptance-matrix row the case covers
	Graph     Query
	Baselines []Query
}

// Param is a value a case needs that depends on the loaded data. Its query
// returns one value and may use the parameters resolved before it.
type Param struct {
	Name string
	SQL  string
}

// Dataset is the schema, data, graph declarations and cases of one run.
type Dataset struct {
	Name     string
	Database string
	Setup    []string // DDL and data statements, in order
	Tables   []string // tables to flush to storage after loading
	Graphs   []string // CREATE PROPERTY GRAPH declarations
	Params   []Param  // resolved in order after loading
	Cases    []Case
}

// Substitute replaces every {{name}} with its value.
func Substitute(sql string, values map[string]string) string {
	for name, value := range values {
		sql = strings.ReplaceAll(sql, "{{"+name+"}}", value)
	}
	return sql
}

// WithParams returns the case with its parameters substituted.
func (c Case) WithParams(values map[string]string) Case {
	out := c
	out.Graph.SQL = Substitute(c.Graph.SQL, values)
	out.Baselines = make([]Query, len(c.Baselines))
	for i, b := range c.Baselines {
		out.Baselines[i] = Query{Name: b.Name, SQL: Substitute(b.SQL, values)}
	}
	return out
}

func newCase(name, row, graph string, baselines ...string) Case {
	c := Case{Name: name, Row: row, Graph: Query{Name: "graph", SQL: graph}}
	for i, sql := range baselines {
		name := "matching"
		if i > 0 {
			name = fmt.Sprintf("alternative%d", i)
		}
		c.Baselines = append(c.Baselines, Query{Name: name, SQL: sql})
	}
	return c
}

// unionAll joins branch queries the way a hand-written baseline spells out a
// label expansion or an either-direction edge.
func unionAll(branches ...string) string {
	return strings.Join(branches, " union all ")
}

// batches splits [0, n) into ranges of at most size rows, so that a large
// INSERT ... SELECT never materializes the whole table at once.
func batches(n, size int64) [][2]int64 {
	var out [][2]int64
	for lo := int64(0); lo < n; lo += size {
		hi := lo + size
		if hi > n {
			hi = n
		}
		out = append(out, [2]int64{lo, hi - 1})
	}
	return out
}
