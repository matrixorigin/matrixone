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

package pipeline

import (
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/connector"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/dispatch"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/merge"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"sync"
)

type Pipeline struct {
	tableID uint64
	// attrs, column list.
	attrs []string
	// orders to be executed
	// instructions vm.Instructions
	rootOp vm.Operator
	// SkipGlobalMarkFailed keeps speculative recursive producer errors from
	// marking the shared QueryBaseContext as failed while primary consumers
	// are still draining valid prefixes.
	SkipGlobalMarkFailed bool
}

type deferredSpoolCleaner interface {
	CleanupDeferredSpool()
}

type resetBeforeChildren interface {
	ResetBeforeChildren() bool
}

func resetOperatorTree(
	op vm.Operator,
	skip vm.Operator,
	resetDone map[vm.Operator]struct{},
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	if op == nil || op == skip {
		return
	}
	_, alreadyReset := resetDone[op]
	resetFirst, ok := op.(resetBeforeChildren)
	resetFirstEnabled := !alreadyReset && ok && resetFirst.ResetBeforeChildren()
	if resetFirstEnabled {
		vm.Reset(op, proc, pipelineFailed, err)
		resetDone[op] = struct{}{}
	}
	for _, child := range op.GetOperatorBase().Children {
		resetOperatorTree(child, skip, resetDone, proc, pipelineFailed, err)
	}
	if !alreadyReset && !resetFirstEnabled {
		vm.Reset(op, proc, pipelineFailed, err)
		resetDone[op] = struct{}{}
	}
}

// resetChildOwners seals asynchronous child-owning operators before any
// special sender/receiver cleanup resets a descendant out of traversal order.
func resetChildOwners(
	op vm.Operator,
	resetDone map[vm.Operator]struct{},
	proc *process.Process,
	pipelineFailed bool,
	err error,
) {
	if op == nil {
		return
	}
	if _, ok := resetDone[op]; ok {
		return
	}
	if resetFirst, ok := op.(resetBeforeChildren); ok && resetFirst.ResetBeforeChildren() {
		vm.Reset(op, proc, pipelineFailed, err)
		resetDone[op] = struct{}{}
	}
	for _, child := range op.GetOperatorBase().Children {
		resetChildOwners(child, resetDone, proc, pipelineFailed, err)
	}
}

func cleanupDeferredSpool(op vm.Operator) {
	if cleaner, ok := op.(deferredSpoolCleaner); ok {
		cleaner.CleanupDeferredSpool()
	}
}

func cleanupDeferredSpools(root vm.Operator) {
	if root == nil {
		return
	}
	_ = vm.HandleAllOp(root, func(_ vm.Operator, op vm.Operator) error {
		cleanupDeferredSpool(op)
		return nil
	})
}

func IsCtePipelineAtLoop(rootOp vm.Operator) (isMergeCte bool, atLoop bool) {
	// required:
	// 1. it is a linked tree.
	// 2. it holds `merge-cte` or `merge-recursive`.
	if d, ok := rootOp.(*dispatch.Dispatch); ok {
		return d.RecCTE, d.RecCTE || d.RecSink
	}
	return false, false
}

func getLeafMerge(root vm.Operator) (*merge.Merge, bool) {
	if root == nil {
		return nil, false
	}
	for {
		children := root.GetOperatorBase().Children
		if len(children) == 0 {
			m, ok := root.(*merge.Merge)
			return m, ok
		}
		if len(children) != 1 {
			return nil, false
		}
		root = children[0]
	}
}

func isTerminalSender(root vm.Operator) bool {
	switch root.(type) {
	case *connector.Connector, *dispatch.Dispatch:
		return true
	default:
		return false
	}
}

// CleanRootOperator only do free or reset work for the last operator.
// this is just used for RemoteRun because we kept the root operator of remote-pipeline at local.
func (p *Pipeline) CleanRootOperator(proc *process.Process, pipelineFailed bool, isPrepare bool, err error) {
	if p.rootOp == nil {
		return
	}
	vm.Reset(p.rootOp, proc, pipelineFailed, err)
	cleanupDeferredSpool(p.rootOp)
	if !isPrepare {
		vm.Free(p.rootOp, proc, pipelineFailed, err)
	}
}

// Cleanup do memory release work for whole pipeline.
// we deliver the error because some operator may need to know what the error it is.
func (p *Pipeline) Cleanup(proc *process.Process, pipelineFailed bool, isPrepare bool, err error) {
	// Cancel controls liveness; it is not the execution result. Successful
	// consumers retire inputs with explicit provenance, while failures survive.
	err = process.NormalizePipelineCleanupError(pipelineFailed, err)
	if pipelineFailed && !p.SkipGlobalMarkFailed {
		proc.MarkFailed(err)
	}
	cause := err
	if cause == nil {
		cause = process.ErrPipelineStopped
	}
	proc.Cancel(cause)
	resetDone := make(map[vm.Operator]struct{})
	resetChildOwners(p.rootOp, resetDone, proc, pipelineFailed, err)

	// Every pipeline of a recursive loop publishes its own end before it
	// waits for its inputs: the RECURSIVE_CTE step and each recursive member
	// wait on each other, so one that waited first could hold the other until
	// the merge timeout when the query fails (#35708).
	_, isSpecial := IsCtePipelineAtLoop(p.rootOp)
	if isSpecial {
		p.cleanupLoopPipeline(proc, pipelineFailed, isPrepare, err, resetDone)
		return
	}

	if isTerminalSender(p.rootOp) {
		if mergeOperator, ok := getLeafMerge(p.rootOp); ok {
			p.cleanupSenderReceiverPipeline(proc, pipelineFailed, isPrepare, err, mergeOperator, resetDone)
			return
		}
	}

	p.cleanupInOrder(proc, pipelineFailed, isPrepare, err, resetDone)
}

// cleanupInOrder call reset and free methods of operator from first index to the last.
func (p *Pipeline) cleanupInOrder(
	proc *process.Process,
	pipelineFailed bool,
	isPrepare bool,
	err error,
	resetDone map[vm.Operator]struct{},
) {
	if root := p.rootOp; root != nil {
		resetOperatorTree(p.rootOp, nil, resetDone, proc, pipelineFailed, err)
		cleanupDeferredSpools(root)

		if !isPrepare {
			_ = vm.HandleAllOp(p.rootOp, func(aprentOp vm.Operator, op vm.Operator) error {
				vm.Free(op, proc, pipelineFailed, err)
				return nil
			})
		}
	}
}

func (p *Pipeline) cleanupSenderReceiverPipeline(
	proc *process.Process,
	pipelineFailed bool,
	isPrepare bool,
	err error,
	mergeOperator *merge.Merge,
	resetDone map[vm.Operator]struct{}) {
	// This cleanup order assumes the terminal sender Reset
	// (Connector/Dispatch) does not read child operator state. It only sends
	// terminal signals to unblock the leaf Merge, then the remaining children
	// are reset in their original post-order.
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		vm.Reset(mergeOperator, proc, pipelineFailed, err)
		if !isPrepare {
			vm.Free(mergeOperator, proc, pipelineFailed, err)
		}
	}()

	vm.Reset(p.rootOp, proc, pipelineFailed, err)
	if !isPrepare {
		vm.Free(p.rootOp, proc, pipelineFailed, err)
	}
	wg.Wait()
	cleanupDeferredSpool(p.rootOp)

	p.cleanupChildrenExceptMerge(proc, pipelineFailed, isPrepare, err, mergeOperator, resetDone)
}

func (p *Pipeline) cleanupChildrenExceptMerge(
	proc *process.Process,
	pipelineFailed bool,
	isPrepare bool,
	err error,
	skip *merge.Merge,
	resetDone map[vm.Operator]struct{}) {
	for _, child := range p.rootOp.GetOperatorBase().Children {
		resetOperatorTree(child, skip, resetDone, proc, pipelineFailed, err)
		cleanupDeferredSpools(child)
		if !isPrepare {
			_ = vm.HandleAllOp(child, func(_ vm.Operator, op vm.Operator) error {
				if op == skip {
					return nil
				}
				vm.Free(op, proc, pipelineFailed, err)
				return nil
			})
		}
	}
}

// cleanupLoopPipeline cleanup pipeline in a special order to avoid pipeline-loop deadlock.
//
// pipeline-loop, for example,
// pipelineA send data to pipelineB and pipelineC, pipelineB send data to pipelineA.
// pipelineA and pipelineB is a pipeline-loop.
func (p *Pipeline) cleanupLoopPipeline(
	proc *process.Process,
	pipelineFailed bool,
	isPrepare bool,
	err error,
	resetDone map[vm.Operator]struct{},
) {

	// get Merge and Dispatch operators from pipeline.
	var mergeOperator *merge.Merge
	var dispatchOperator *dispatch.Dispatch
	{
		dispatchOperator = p.rootOp.(*dispatch.Dispatch)

		root := p.rootOp
		for len(root.GetOperatorBase().Children) > 0 {
			root = root.GetOperatorBase().Children[0]
		}
		mergeOperator = root.(*merge.Merge)
	}

	// listen to Dispatch and Merge at the same time.
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		vm.Reset(mergeOperator, proc, pipelineFailed, err)
		if !isPrepare {
			vm.Free(mergeOperator, proc, pipelineFailed, err)
		}
	}()

	vm.Reset(dispatchOperator, proc, pipelineFailed, err)
	if !isPrepare {
		vm.Free(dispatchOperator, proc, pipelineFailed, err)
	}
	wg.Wait()
	cleanupDeferredSpool(dispatchOperator)

	// from first to last to clean up the left operators.

	p.cleanupChildrenExceptMerge(proc, pipelineFailed, isPrepare, err, mergeOperator, resetDone)
}
