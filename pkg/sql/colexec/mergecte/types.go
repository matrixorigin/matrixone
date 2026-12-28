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

package mergecte

import (
	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/cteaccount"
	"github.com/matrixorigin/matrixone/pkg/vm"

	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(MergeCTE)

const (
	sendInitial   = 0
	sendLastTag   = 1
	sendRecursive = 2
)

const (
	moDefaultRecursionMax = 1000
)

type container struct {
	allocation  colexec.SetOperationAllocation
	directories colexec.AnalyticAllocation
	accounted   bool
	buf         *batch.Batch
	bats        []*batch.Batch
	curNodeCnt  int32
	status      int32
	last        bool
	// freeBats owns the cached batches. buf and bats are only aliases.
	freeBats       []*batch.Batch
	i              int
	recursiveLevel int
	// hasRecursiveRows tracks whether the current recursive round added rows
	// to the CTE frontier. It spans all sender Last markers in that round.
	hasRecursiveRows bool
	// dedupKeys is the operator's DedupKeys. keyVecs is scratch for those
	// columns of the batch being filtered.
	dedupKeys []int32
	keyVecs   []*vector.Vector
	distinct  bool
	// keys holds the rows seen so far. It is created with the first rows,
	// whose types decide its kind.
	keys keySet
	// keysPeak is the largest size keys had, of which the analyzer has been
	// told. Buffers a set frees and makes again count once.
	keysPeak int64
	// dedupWorkers and splitRows, when not 0, replace the defaults of the
	// sets that split their keys over workers.
	dedupWorkers int
	splitRows    int
	insertedRows bitmap.Bitmap
	memory       cteaccount.Accountant
}

// keySet finds the new rows of a key.
type keySet interface {
	// insert adds the n rows of vecs from start and marks the new ones in
	// inserted, at their index.
	insert(vecs []*vector.Vector, start, n int, inserted *bitmap.Bitmap) error
	// size is the memory the set holds.
	size() int64
	// release frees what the set holds only to go faster, and reports
	// whether it held anything.
	release() bool
	free()
}

type MergeCTE struct {
	ctr container

	NodeCnt  int
	Distinct bool
	// Workers, when not 0, bounds the workers that deduplicate the rows.
	Workers int
	// DedupKeys holds the positions of the columns Distinct compares; empty
	// compares the whole row. The first row of a key is kept.
	DedupKeys []int32

	// FirstVisitKeys may replace whole-row DISTINCT for bounded SQL
	// recursion. Unlike DedupKeys they never exempt it from the depth limit.
	FirstVisitKeys  []int32
	FirstVisitBound int64

	vm.OperatorBase
}

func (mergeCTE *MergeCTE) SetAllocationAccount(account *mpool.AllocationAccount) error {
	if err := mergeCTE.ctr.allocation.SetAllocationAccount(account); err != nil {
		return err
	}
	mergeCTE.ctr.accounted = true
	mergeCTE.ctr.directories.Account = account
	return nil
}
func (mergeCTE *MergeCTE) ClearAllocationAccount(account *mpool.AllocationAccount) error {
	if err := mergeCTE.ctr.directories.Clear(account); err != nil {
		return err
	}
	if err := mergeCTE.ctr.allocation.ClearAllocationAccount(account); err != nil {
		return err
	}
	mergeCTE.ctr.accounted = false
	return nil
}

func (mergeCTE *MergeCTE) GetOperatorBase() *vm.OperatorBase {
	return &mergeCTE.OperatorBase
}

func init() {
	reuse.CreatePool[MergeCTE](
		func() *MergeCTE {
			return &MergeCTE{}
		},
		func(a *MergeCTE) {
			*a = MergeCTE{}
		},
		reuse.DefaultOptions[MergeCTE]().
			WithEnableChecker(),
	)
}

func (mergeCTE MergeCTE) TypeName() string {
	return opName
}

func NewArgument() *MergeCTE {
	return reuse.Alloc[MergeCTE](nil)
}

func (mergeCTE *MergeCTE) WithNodeCnt(nodeCnt int) *MergeCTE {
	mergeCTE.NodeCnt = nodeCnt
	return mergeCTE
}

// WithWorkers bounds the workers that deduplicate the rows, as max_dop does.
func (mergeCTE *MergeCTE) WithWorkers(workers int) *MergeCTE {
	mergeCTE.Workers = workers
	return mergeCTE
}

func (mergeCTE *MergeCTE) WithDistinct(distinct bool) *MergeCTE {
	mergeCTE.Distinct = distinct
	return mergeCTE
}

func (mergeCTE *MergeCTE) WithDedupKeys(keys []int32) *MergeCTE {
	mergeCTE.DedupKeys = keys
	return mergeCTE
}

func (mergeCTE *MergeCTE) Release() {
	if mergeCTE != nil {
		reuse.Free[MergeCTE](mergeCTE, nil)
	}
}

func (mergeCTE *MergeCTE) Reset(proc *process.Process, pipelineFailed bool, err error) {
	defer func() {
		if mergeCTE.ctr.accounted {
			mergeCTE.Free(proc, pipelineFailed, err)
		}
	}()
	ctr := &mergeCTE.ctr
	// Discard references from the previous execution without destroying the
	// reusable cache owned by freeBats.
	ctr.buf = nil
	ctr.bats = nil
	ctr.curNodeCnt = int32(mergeCTE.NodeCnt)
	ctr.status = sendInitial
	ctr.i = 0
	ctr.last = false
	ctr.recursiveLevel = 0
	ctr.hasRecursiveRows = false
	ctr.cleanHashTable(proc.Mp())
}

func (mergeCTE *MergeCTE) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &mergeCTE.ctr
	ctr.memory.Release()
	for _, bat := range ctr.freeBats {
		if bat != nil {
			ctr.allocation.CleanBatch(proc, bat)
		}
	}
	ctr.buf = nil
	ctr.bats = nil
	ctr.freeBats = nil
	ctr.i = 0
	ctr.hasRecursiveRows = false
	ctr.cleanHashTable(proc.Mp())
	ctr.directories.FreeMetadata()
}

func (ctr *container) cleanHashTable(mp *mpool.MPool) {
	ctr.insertedRows.Free()
	if ctr.keys != nil {
		ctr.keys.free()
		ctr.keys = nil
	}
	ctr.keysPeak = 0
}
