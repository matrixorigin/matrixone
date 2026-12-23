// Copyright 2024 Matrix Origin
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

package colexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type Projection struct {
	jsonFrame        *ProjectionJSONFrame
	inputAllocation  *mpool.MPool
	projectBat       *batch.Batch
	ProjectList      []*plan.Expr
	ProjectExecutors []ExpressionExecutor
	ProjectAllocSize int64
}

// CanPruneProjectionForRejectAll accepts only literal and column projections.
// Even non-volatile functions can report errors or warnings, so they retain the
// legacy evaluation path rather than being treated as side-effect free.
func CanPruneProjectionForRejectAll(exprs []*plan.Expr) bool {
	for _, expr := range exprs {
		if expr == nil {
			return false
		}
		switch expr.Expr.(type) {
		case *plan.Expr_Lit, *plan.Expr_Col:
		default:
			return false
		}
	}
	return true
}

func (projection *Projection) PrepareProjection(proc *process.Process) (err error) {
	return projection.PrepareProjectionWithAllocation(proc, nil)
}

// PrepareProjectionWithAllocation prepares projection-owned expression
// storage under one immutable physical allocation selection. A nil selection
// preserves the legacy unaccounted behavior.
func (projection *Projection) PrepareProjectionWithAllocation(
	proc *process.Process,
	selection *mpool.MPool,
) (err error) {
	if len(projection.ProjectList) == 0 {
		return
	}
	projection.inputAllocation = selection
	projection.ProjectAllocSize = 0
	if projection.ProjectExecutors == nil {
		projection.ProjectExecutors, projection.jsonFrame, err = NewProjectionExecutors(
			proc, projection.ProjectList, selection)
		if err != nil {
			return
		}
	}
	if projection.projectBat == nil {
		projection.projectBat = batch.NewWithSize(len(projection.ProjectList))
	}

	return
}

// HasPreparedProjection reports whether projection-owned state can still
// retain or allocate physical storage.
func (projection *Projection) HasPreparedProjection() bool {
	return projection != nil &&
		(len(projection.ProjectExecutors) != 0 || projection.projectBat != nil)
}

func (projection *Projection) EvalProjection(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	if len(projection.ProjectExecutors) == 0 || bat == nil || bat.IsEmpty() || bat.Last() {
		return bat, nil
	}

	if projection.jsonFrame != nil {
		if bat.HasSelection() {
			projection.jsonFrame.NewBatch()
		} else {
			projection.jsonFrame.Begin(bat)
			defer projection.jsonFrame.End()
		}
	}
	projection.projectBat.ShuffleIDX = bat.ShuffleIDX
	projection.projectBat.SkippedGroups, projection.projectBat.SkippedKeys = bat.SkippedGroups, bat.SkippedKeys

	for i := range projection.ProjectExecutors {
		vec, err := projection.ProjectExecutors[i].Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return nil, err
		}
		// for projection operator, all Vectors of projectBat come from executor.Eval
		// and will not be modified within projection operator. so we can used the result of executor.Eval directly.
		// (if operator will modify vector/agg of batch, you should make a copy)
		// however, it should be noted that since they directly come from executor.Eval
		// these vectors cannot be free by batch.Clean directly and must be handed over executor.Free
		projection.projectBat.Vecs[i] = vec
	}
	projection.ProjectAllocSize = max(projection.ProjectAllocSize, int64(projection.projectBat.Size()))
	projection.projectBat.SetRowCount(bat.RowCount())
	return projection.projectBat, nil
}

// EvalProjectionSelected evaluates the projection of a selected bat on its
// physical rows (physical, a PhysicalView of bat), masked to the selection,
// so filtered-out rows are not evaluated. The result carries bat's selection
// and borrows it: it is valid until bat changes.
func (projection *Projection) EvalProjectionSelected(bat, physical *batch.Batch, mask *bitmap.Bitmap, proc *process.Process) (*batch.Batch, error) {
	if !bat.HasSelection() {
		return projection.EvalProjection(bat, proc)
	}
	if len(projection.ProjectExecutors) == 0 || bat.IsEmpty() || bat.Last() {
		return bat, nil
	}
	if projection.jsonFrame != nil {
		projection.jsonFrame.Begin(physical)
		defer projection.jsonFrame.End()
	}
	projection.projectBat.ShuffleIDX = bat.ShuffleIDX
	projection.projectBat.SkippedGroups, projection.projectBat.SkippedKeys = bat.SkippedGroups, bat.SkippedKeys
	for i := range projection.ProjectExecutors {
		vec, err := projection.ProjectExecutors[i].Eval(proc, []*batch.Batch{physical}, mask)
		if err != nil {
			return nil, err
		}
		projection.projectBat.Vecs[i] = vec
	}
	projection.ProjectAllocSize = max(projection.ProjectAllocSize, int64(projection.projectBat.Size()))
	projection.projectBat.SetSelection(bat.Selection())
	return projection.projectBat, nil
}

func (projection *Projection) ResetProjection(proc *process.Process) {
	for i := range projection.ProjectExecutors {
		if projection.ProjectExecutors[i] != nil {
			projection.ProjectExecutors[i].ResetForNextQuery()
		}
	}
	projection.ProjectAllocSize = 0
}

func (projection *Projection) FreeProjection(proc *process.Process) {
	for i := range projection.ProjectExecutors {
		if projection.ProjectExecutors[i] != nil {
			projection.ProjectExecutors[i].Free()
		}
	}
	projection.ProjectExecutors = nil
	projection.jsonFrame = nil

	if projection.projectBat != nil {
		// Vectors are borrowed from the child/expression executors. Retire
		// only the wrapper; each payload has its own effective owner.
		clear(projection.projectBat.Vecs)
		projection.projectBat.Clean(proc.Mp())
		projection.projectBat = nil
	}
}
