// Copyright 2021 Matrix Origin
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

package partition

import (
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Partition)

const (
	receive = iota
	eval
)

type Partition struct {
	ctr     container
	top     *topNContainer
	hash    *hashContainer
	partial *batchRankState

	// BatchRank is local-only. Non-nil on branch prefilters only, never on the exact final reducer.
	BatchRank *BatchRankSpec

	OrderBySpecs []*plan.OrderBySpec
	Limit        *plan.Expr
	// PartitionByCount splits OrderBySpecs into equality keys followed by
	// per-partition ordering keys when Limit is non-nil.
	PartitionByCount int32
	// PreReduce is set when the consumer can recover partition boundaries from
	// keys. It emits dense candidate batches instead of one batch per group.
	PreReduce bool
	// WithTies retains every peer of the Nth row in each partition. This makes
	// the bounded path exact for RANK predicates, whose boundary is peer-aware.
	WithTies bool
	// Algorithm is ignored by the bounded Partition Top-N path.
	Algorithm plan.Node_PartitionAlgorithm
	SpillMem  int64

	vm.OperatorBase
}

func (partition *Partition) GetOperatorBase() *vm.OperatorBase {
	return &partition.OperatorBase
}

func init() {
	reuse.CreatePool[Partition](
		func() *Partition {
			return &Partition{}
		},
		func(a *Partition) {
			*a = Partition{}
		},
		reuse.DefaultOptions[Partition]().
			WithEnableChecker(),
	)
}

func (partition Partition) TypeName() string {
	return opName
}

func NewArgument() *Partition {
	return reuse.Alloc[Partition](nil)
}

func (partition *Partition) Release() {
	if partition != nil {
		reuse.Free[Partition](partition, nil)
	}
}

type container struct {

	// operator status
	status int

	// batchList is the data structure to store the all the received batches
	batchList []*batch.Batch
	orderCols [][]*vector.Vector
	orderKeys [][]vector.SQLColumn // of orderCols
	i         int
	// indexList[i] = k means the number of rows before k in batchList[i] has been merged and send.
	indexList []int64
	// mergeHeap contains stable batchList indexes; exhausted slots are cleared,
	// not compacted, so equal keys retain input-run order.
	mergeHeap    []int
	useMergeHeap bool

	// expression executors for order columns.
	executors []colexec.ExpressionExecutor
	compares  vector.SQLCompares

	buf *batch.Batch
}

func (partition *Partition) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if partition.partial != nil {
		partition.partial.release(proc)
		partition.partial = nil
		return
	}
	if partition.top != nil {
		partition.top.reset(proc)
		return
	}
	if partition.hash != nil {
		partition.hash.reset(proc)
		return
	}
	ctr := &partition.ctr

	ctr.resetExes()
	ctr.resetParam()
	ctr.freeVector(proc.Mp())
	ctr.freeBatch(proc.Mp())
	if ctr.buf != nil {
		ctr.buf.CleanOnlyData()
	}
}

func (partition *Partition) Free(proc *process.Process, pipelineFailed bool, err error) {
	if partition.partial != nil {
		partition.partial.release(proc)
		partition.partial = nil
		return
	}
	if partition.top != nil {
		partition.top.free(proc)
		partition.top = nil
		return
	}
	if partition.hash != nil {
		partition.hash.free(proc)
		partition.hash = nil
		return
	}
	ctr := &partition.ctr
	ctr.resetParam()
	ctr.freeVector(proc.Mp())
	ctr.freeBatch(proc.Mp())
	ctr.freeExes()
	ctr.compares = nil
	if ctr.buf != nil {
		ctr.buf.Clean(proc.Mp())
		ctr.buf = nil
	}
}

func (ctr *container) freeBatch(mp *mpool.MPool) {
	for _, bat := range ctr.batchList {
		if bat != nil {
			bat.Clean(mp)
		}
	}
	ctr.batchList = nil
}

func (ctr *container) freeVector(mp *mpool.MPool) {
	for i := range ctr.orderCols {
		if ctr.orderCols[i] != nil {
			for j := range ctr.orderCols[i] {
				if ctr.orderCols[i][j] != nil {
					ctr.orderCols[i][j].Free(mp)
				}
			}
		}
	}
	ctr.orderCols = nil
	ctr.orderKeys = nil
}

func (ctr *container) freeExes() {
	for i := range ctr.executors {
		if ctr.executors[i] != nil {
			ctr.executors[i].Free()
		}
	}
	ctr.executors = nil
}

func (ctr *container) resetExes() {
	for i := range ctr.executors {
		if ctr.executors[i] != nil {
			ctr.executors[i].ResetForNextQuery()
		}
	}
}

func (ctr *container) resetParam() {
	ctr.i = 0
	ctr.indexList = nil
	ctr.mergeHeap = nil
	ctr.status = receive
}
