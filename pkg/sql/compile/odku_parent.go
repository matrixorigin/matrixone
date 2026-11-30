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
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dedupjoin"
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

func (c *Compile) compileODKUParents(n *plan.Node) []dedupjoin.ParentConstraint {
	var parents []dedupjoin.ParentConstraint
	for i, check := range n.GetDedupJoinCtx().GetForeignKeyChecks() {
		if check.ParentScan == nil {
			continue
		}
		open := c.compileTableSource(check.ParentScan)
		input := make([]int32, len(check.OfferedCols))
		for j, ref := range check.OfferedCols {
			input[j] = ref.ColPos
		}
		parents = append(parents, dedupjoin.ParentConstraint{
			Index: i, Cols: check.ColIdxList,
			OfferedCols: input, OfferedMatch: check.EligibilityCol.ColPos,
			ParentKeys: check.ParentKeys, ChildKeys: check.ChildKeys,
			Visit: func(proc *process.Process, mp *mpool.MPool, account *mpool.AllocationAccount, visit func(*batch.Batch) error) (err error) {
				source, err := open(proc, mp, account)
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
						if err := visit(bat); err != nil {
							return err
						}
					}
				}
			},
		})
	}
	return parents
}
