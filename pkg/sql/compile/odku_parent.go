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

package compile

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/fklookup"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

func hasODKUParentLookup(n *plan.Node) bool {
	for _, check := range n.GetDedupJoinCtx().GetForeignKeyChecks() {
		if check.ParentScan != nil {
			return true
		}
	}
	return false
}

func (c *Compile) compileODKUParents(checks []plan.ODKUForeignKeyCheck) []fklookup.Constraint {
	var parents []fklookup.Constraint
	for i, check := range checks {
		if check.ParentScan == nil {
			continue
		}
		input := make([]int32, len(check.OfferedCols))
		for j, ref := range check.OfferedCols {
			input[j] = ref.ColPos
		}
		if slices.ContainsFunc(check.ParentScan.FilterList, plan2.IsFalseExpr) {
			parents = append(parents, fklookup.Constraint{
				Index: i, Cols: check.ColIdxList, OfferedCols: input, EmptyParent: true,
			})
			continue
		}
		sourceFactory := c.compileTableSource(check.ParentScan)
		parents = append(parents, fklookup.Constraint{
			Index: i, Cols: check.ColIdxList,
			OfferedCols: input,
			ParentKeys:  check.ParentKeys, ChildKeys: check.ChildKeys,
			PointLookup: canProbeODKUParentKey(check),
			Visit: func(proc *process.Process, mp *mpool.MPool, account *mpool.AllocationAccount, key *vector.Vector, visit func(*batch.Batch) error) (err error) {
				var filter *plan.Expr
				if key != nil {
					filter, err = readutil.ConstructInExpr(proc.Ctx, check.ParentScan.TableDef.Cols[0].Name, key)
					if err != nil {
						return err
					}
				}
				source, err := sourceFactory(filter)(proc, mp, account)
				if err != nil {
					return err
				}
				defer func() { err = joinAllocationLifecycleErrors(err, source.Close()) }()
				for {
					bat, err := source.Read(proc.Ctx)
					if err != nil || bat == nil {
						return err
					}
					if !bat.IsEmpty() {
						if err := visit(bat); err != nil || key != nil {
							return err
						}
					}
				}
			},
		})
	}
	return parents
}

// Key pruning is exact for a full scalar parent PK when the bound equality
// uses the physical values directly. Other key representations reuse the
// canonical FK expressions in the statement-local membership set.
func canProbeODKUParentKey(check plan.ODKUForeignKeyCheck) bool {
	table := check.ParentScan.TableDef
	if len(table.Cols) != 1 || table.Pkey.GetPkeyColName() != table.Cols[0].Name ||
		len(check.ParentKeys) != 1 || len(check.ChildKeys) != 1 {
		return false
	}
	parent, child := check.ParentKeys[0], check.ChildKeys[0]
	if parent.GetCol() == nil || child.GetCol() == nil || parent.Typ.PadSpace || child.Typ.PadSpace ||
		parent.Typ.CollationVersion != 0 || child.Typ.CollationVersion != 0 {
		return false
	}
	parentType, parentErr := types.TypeFromPlan(parent.Typ)
	childType, childErr := types.TypeFromPlan(child.Typ)
	return parentErr == nil && childErr == nil && keycodec.SupportsExactRawRuntimeFilterPair(parentType, childType)
}
