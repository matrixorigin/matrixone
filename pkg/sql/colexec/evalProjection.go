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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type Projection struct {
	projectBat       *batch.Batch
	sequence         *SequenceProjection
	ProjectList      []*plan.Expr
	ProjectExecutors []ExpressionExecutor
	ProjectAllocSize int64
}

func (projection *Projection) PrepareProjection(proc *process.Process) (err error) {
	if len(projection.ProjectList) == 0 {
		return
	}
	projection.ProjectAllocSize = 0
	if projection.ProjectExecutors == nil {
		projection.ProjectExecutors, err = NewExpressionExecutorsFromPlanExpressions(proc, projection.ProjectList)
		if err != nil {
			return
		}
	}
	if projection.projectBat == nil {
		projection.sequence = PrepareSequenceProjection(projection.ProjectList, projection.ProjectExecutors)
		projection.projectBat = batch.NewOffHeapWithSize(len(projection.ProjectList))
	}

	return
}

func (projection *Projection) EvalProjection(bat *batch.Batch, proc *process.Process) (*batch.Batch, error) {
	if len(projection.ProjectExecutors) == 0 || bat == nil || bat.IsEmpty() || bat.Last() {
		return bat, nil
	}

	projection.projectBat.ShuffleIDX = bat.ShuffleIDX

	if err := projection.sequence.Eval(proc, bat, projection.ProjectExecutors, projection.projectBat); err != nil {
		return nil, err
	}
	projection.ProjectAllocSize = max(projection.ProjectAllocSize, int64(projection.projectBat.Size()))
	projection.projectBat.SetRowCount(bat.RowCount())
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
	projection.sequence.Free(proc)
	projection.sequence = nil

	if projection.projectBat != nil {
		// The executors and sequence projection own the vectors.
		clear(projection.projectBat.Vecs)
		projection.projectBat.Clean(proc.Mp())
		projection.projectBat = nil
	}
}
