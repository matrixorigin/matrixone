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

package plan

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
)

// A recursive CTE the planner generates can deduplicate on some of its
// columns: the lowering sets DedupKeys on the tree.CTE it builds. No SQL
// syntax sets it. A search for shortest paths, for example, builds
//
//	WITH RECURSIVE paths(src, dst, hops) AS (
//	    SELECT v.id, v.id, 0 FROM v
//	    UNION DISTINCT
//	    SELECT p.src, e.dst, p.hops + 1 FROM paths p JOIN e ON e.src = p.dst)
//
// and sets
//
//	cte.DedupKeys = []int32{0, 1} // src, dst
//
// A round joins only the rows the round before kept, so the first row of a
// (src, dst) pair has the fewest hops. Which of several rows of one round is
// kept is not defined. The recursion ends when a round finds no new key, and
// cte_max_recursion_depth does not limit it: the lowering must build keys that
// take finitely many values.

// recursiveDedupKeys checks the DedupKeys of a recursive CTE of columns
// columns and returns the positions its RECURSIVE_CTE node carries.
func (builder *QueryBuilder) recursiveDedupKeys(cteRef *CTERef, distinct bool, columns int) ([]int32, error) {
	keys := cteRef.ast.DedupKeys
	if len(keys) == 0 {
		return nil, nil
	}
	if !distinct {
		return nil, moerr.NewInternalError(builder.GetContext(), "recursive CTE dedup keys need UNION DISTINCT")
	}
	for i, pos := range keys {
		if pos < 0 || int(pos) >= columns || slices.Contains(keys[:i], pos) {
			return nil, moerr.NewInternalErrorf(builder.GetContext(),
				"invalid recursive CTE dedup keys %v for %d columns", keys, columns)
		}
	}
	return slices.Clone(keys), nil
}

// remapRecursiveDedupKeys moves the dedup keys to the columns' positions in
// the rows the source sinks deliver after column pruning. The anchor and every
// recursive member must agree, because one hash table holds all their keys.
func (builder *QueryBuilder) remapRecursiveDedupKeys(sinkColRef map[[2]int32]int) error {
	for _, node := range builder.qry.Nodes {
		if node.NodeType != plan.Node_RECURSIVE_CTE {
			continue
		}
		for i, key := range node.RecursiveDedupKey {
			pos, ok := sinkColRef[[2]int32{node.SourceStep[0], key}]
			for _, step := range node.SourceStep[1:] {
				other, found := sinkColRef[[2]int32{step, key}]
				ok = ok && found && other == pos
			}
			if !ok {
				return moerr.NewInternalErrorf(builder.GetContext(),
					"recursive CTE sources disagree on dedup key %d", key)
			}
			node.RecursiveDedupKey[i] = int32(pos)
		}
	}
	return nil
}
