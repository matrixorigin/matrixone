// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package plan

import (
	"testing"

	planpb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/stretchr/testify/require"
)

// fullTextScoreSource follows a remapped output column down to the node that produces it.
// It returns the fulltext scan if the column is that scan's score, otherwise -1.
func fullTextScoreSource(query *planpb.Query, nodeID, colPos int32) int32 {
	for {
		node := query.Nodes[nodeID]
		if int(colPos) >= len(node.ProjectList) {
			return -1
		}
		col := node.ProjectList[colPos].GetCol()
		if col == nil {
			return -1
		}
		if isFullTextSearchScan(node) || isFulltext2SearchScan(node) {
			name := node.TableDef.Cols[col.ColPos].Name
			if name != ftIndexColdefs[1].Name && name != ft2SearchBaseColDefs()[1].Name {
				return -1
			}
			return nodeID
		}
		if col.RelPos < 0 || int(col.RelPos) >= len(node.Children) {
			return -1
		}
		nodeID, colPos = node.Children[col.RelPos], col.ColPos
	}
}

func TestFullTextDuplicateProjectedMatchReadsScore(t *testing.T) {
	const hello = "match(title, body) against('hello')"
	const world = "match(title, body) against('world')"
	for _, tc := range []struct {
		name, sql string
		scores    []int32 // output positions that must all read one scan's score
		others    []int32 // output positions that must read another scan's score
		streams   int
	}{
		{"two", "select " + hello + " a, " + hello + " b from ft where " + hello,
			[]int32{0, 1}, nil, 1},
		{"three", "select " + hello + " a, id, " + hello + " b, " + hello + " c from ft where " + hello,
			[]int32{0, 2, 3}, nil, 1},
		{"explicit order", "select id, " + hello + " a, " + hello + " b from ft where " + hello + " order by id",
			[]int32{1, 2}, nil, 1},
		{"with another match", "select " + hello + " a, " + world + " w, " + hello + " b from ft where " + hello,
			[]int32{0, 2}, []int32{1}, 2},
		{"two filters", "select " + hello + " a, " + world + " w, " + hello + " b, " + world + " x from ft where " + hello + " and " + world,
			[]int32{0, 2}, []int32{1, 3}, 2},
		{"derived table under a join", "select b.title, d.a, d.b from base b join (select id, " + hello + " a, " + hello + " b from ft where " + hello + ") d on b.id = d.id",
			[]int32{1, 2}, nil, 1},
	} {
		for _, ft2 := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: "/classic", true: "/fulltext2"}[ft2], func(t *testing.T) {
				query := buildBooleanFullTextPublicPlan(t, tc.sql, ft2, false)
				require.Equal(t, tc.streams, countReachableFullTextScans(query)+countReachableFullText2Scans(query))

				source := func(positions []int32) int32 {
					first := int32(-1)
					for i, pos := range positions {
						id := fullTextScoreSource(query, query.Steps[0], pos)
						require.GreaterOrEqual(t, id, int32(0), "output column %d is not a fulltext score", pos)
						if i == 0 {
							first = id
						}
						require.Equal(t, first, id, "equal matches must share one scan")
					}
					return first
				}
				scores := source(tc.scores)
				if len(tc.others) > 0 {
					require.NotEqual(t, scores, source(tc.others))
				}
			})
		}
	}
}

// Ordering by any of the equal score columns bounds the search as ordering by a single one does.
func TestFullTextDuplicateProjectedMatchKeepsScoreLimit(t *testing.T) {
	const hello = "match(title, body) against('hello')"
	const from = " from ft where " + hello + " order by "
	for _, ft2 := range []bool{false, true} {
		t.Run(map[bool]string{false: "classic", true: "fulltext2"}[ft2], func(t *testing.T) {
			limit := func(sql string) *planpb.Expr {
				query := buildBooleanFullTextPublicPlan(t, sql, ft2, false)
				var limits []*planpb.Expr
				for _, node := range booleanFullTextNodes(query, query.Steps[0]) {
					if isFullTextSearchScan(node) || isFulltext2SearchScan(node) {
						limits = append(limits, fulltextScanLimit(node))
					}
				}
				require.Len(t, limits, 1)
				return limits[0]
			}
			want := limit("select id, " + hello + " a" + from + "a desc limit 2")
			require.Equal(t, ft2, want != nil)
			for _, key := range []string{"a", "b"} {
				require.Equal(t, want, limit("select id, "+hello+" a, "+hello+" b"+from+key+" desc limit 2"), "order by %s", key)
			}
		})
	}
}
