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

package dispatch

import (
	"github.com/matrixorigin/matrixone/pkg/common/hashmap/keycodec"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/runtimefilter"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const keyFilterPrefixBytes = 128 * mpool.KB
const keyFilterAllocationOwner mpool.AllocationOwner = 1

const (
	keyFilterVectorData mpool.AllocationSite = iota + 1
	keyFilterVectorArea
	keyFilterVectorNulls
	keyFilterVectorGrouping
	keyFilterPayload
)

// A sink can supply exact keys to local readers that must start before its one
// row consumer can run. Publish IN only after end of input, and PASS before
// forwarding anything if the prefix exceeds the budget. The crossing batch
// stays owned by the child and is forwarded without a copy here.
func (dispatch *Dispatch) readKeyFilterPrefix(proc *process.Process) (vm.CallResult, error) {
	defer dispatch.publishKeyFilterPass(proc)
	selection, err := vector.NewAllocationAccountSelection(
		dispatch.allocationAccount, keyFilterAllocationOwner, keyFilterVectorData,
		keyFilterVectorArea, keyFilterVectorNulls, keyFilterVectorGrouping,
	)
	if err != nil {
		return vm.CallResult{}, err
	}
	dispatch.ctr.sp.SetCopyAllocationAccount(selection)
	rowLimit := int(dispatch.KeyFilterSpecs[0].UpperLimit)
	for _, spec := range dispatch.KeyFilterSpecs[1:] {
		rowLimit = min(rowLimit, int(spec.UpperLimit))
	}
	var prefix []*batch.Batch
	defer func() {
		for _, bat := range prefix {
			bat.Clean(proc.Mp())
		}
	}()
	rows, bytes := 0, 0
	for {
		result, err := vm.ChildrenCall(dispatch.GetChildren(0), proc, dispatch.OpAnalyzer)
		if err != nil {
			return result, err
		}
		bat := result.Batch
		if bat == nil {
			if err := dispatch.publishKeyFilters(proc, prefix, selection); err != nil {
				return result, err
			}
		} else if result.Status != vm.ExecStop && !bat.Last() && bat.RowCount() <= rowLimit-rows {
			if bat.IsEmpty() {
				continue
			}
			size := keyFilterBatchSize(bat)
			if size <= keyFilterPrefixBytes-bytes {
				copied, err := copyKeyFilterBatch(proc, bat, selection)
				if err == nil {
					prefix = append(prefix, copied)
					rows += bat.RowCount()
					bytes += size
					continue
				}
				if !keyFilterOptionalFailure(err) {
					return result, err
				}
			}
		}
		dispatch.publishKeyFilterPass(proc)
		for _, buffered := range prefix {
			done, err := dispatch.ctr.sendFunc(buffered, dispatch, proc)
			if done || err != nil {
				return vm.CallResult{Status: vm.ExecStop}, err
			}
			dispatch.OpAnalyzer.Output(buffered)
		}
		return result, nil
	}
}

func keyFilterBatchSize(bat *batch.Batch) int {
	size := bat.Size() + len(bat.ExtraBuf)
	for _, vec := range bat.Vecs {
		if vec.GetType().IsVarlen() && vec.IsConst() && !vec.IsConstNull() {
			size += (bat.RowCount() - 1) * len(vec.GetBytesAt(0))
		}
	}
	return size
}

func copyKeyFilterBatch(
	proc *process.Process, source *batch.Batch, selection *vector.AllocationAccountSelection,
) (*batch.Batch, error) {
	copied := batch.NewOffHeapEmpty()
	if err := copied.SetAllocationAccount(selection); err != nil {
		return nil, err
	}
	if err := copied.CopyFrom(proc.Ctx, source, proc.Mp()); err != nil {
		copied.Clean(proc.Mp())
		return nil, err
	}
	return copied, nil
}

func (dispatch *Dispatch) publishKeyFilterPass(proc *process.Process) {
	if len(dispatch.KeyFilterSpecs) == 0 || dispatch.ctr == nil || dispatch.ctr.keyFiltersPublished {
		return
	}
	dispatch.ctr.keyFiltersPublished = true
	for _, spec := range dispatch.KeyFilterSpecs {
		message.FinalizeRuntimeFilterOnBuildError(spec, proc.GetMessageBoard())
	}
}

func (dispatch *Dispatch) publishKeyFilters(
	proc *process.Process, prefix []*batch.Batch, selection *vector.AllocationAccountSelection,
) error {
	filters := make([]message.RuntimeFilterMessage, 0, len(dispatch.KeyFilterSpecs))
	defer func() {
		if !dispatch.ctr.keyFiltersPublished {
			for _, filter := range filters {
				filter.Destroy()
			}
		}
	}()
	remaining := keyFilterPrefixBytes
	for _, spec := range dispatch.KeyFilterSpecs {
		filter, err := dispatch.buildKeyFilter(proc, spec, prefix, selection, remaining)
		if err != nil && !keyFilterOptionalFailure(err) {
			return err
		}
		remaining -= len(filter.Data)
		filters = append(filters, filter)
	}
	dispatch.ctr.keyFiltersPublished = true
	for i, filter := range filters {
		message.SendRuntimeFilter(filter, dispatch.KeyFilterSpecs[i], proc.GetMessageBoard())
	}
	return nil
}

func (dispatch *Dispatch) buildKeyFilter(
	proc *process.Process, spec *plan.RuntimeFilterSpec, prefix []*batch.Batch,
	selection *vector.AllocationAccountSelection, maxBytes int,
) (message.RuntimeFilterMessage, error) {
	filter := message.RuntimeFilterMessage{Tag: spec.Tag, Typ: message.RuntimeFilter_PASS}
	expr := runtimefilter.BuildKeyExpr(spec)
	if expr == nil || maxBytes <= 0 {
		return filter, nil
	}
	if len(prefix) == 0 {
		filter.Typ = message.RuntimeFilter_DROP
		return filter, nil
	}
	executor, err := colexec.NewExpressionExecutorWithAllocation(proc, expr, selection)
	if err != nil {
		return filter, err
	}
	defer executor.Free()
	var keys *vector.Vector
	defer func() {
		if keys != nil {
			keys.Free(proc.Mp())
		}
	}()
	bytes := 0
	var components []types.Type
	f := expr.GetF()
	if f != nil {
		components = make([]types.Type, len(f.Args))
	}
	for _, bat := range prefix {
		for i := range components {
			slot, _, ok := runtimefilter.TupleComponentSlot(f.Args[i])
			if !ok || slot >= len(bat.Vecs) {
				return filter, nil
			}
			components[i] = *bat.Vecs[slot].GetType()
		}
		vec, err := executor.Eval(proc, []*batch.Batch{bat}, nil)
		if err != nil {
			return filter, err
		}
		if runtimefilter.ExactKeyEncodingWithComponents(spec, *vec.GetType(), components) != keycodec.ExactRuntimeFilterRaw {
			return filter, nil
		}
		if keys == nil {
			keys, err = vector.NewOffHeapVecWithTypeAndAllocation(*vec.GetType(), selection)
			if err != nil {
				return filter, err
			}
		}
		for i := 0; i < vec.Length(); i++ {
			if vec.IsNull(uint64(i)) {
				continue
			}
			bytes += vec.GetType().TypeSize()
			if vec.GetType().IsVarlen() {
				bytes += len(vec.GetBytesAt(i))
			}
			if bytes > maxBytes {
				return filter, nil
			}
			if err := keys.UnionOne(vec, int64(i), proc.Mp()); err != nil {
				return filter, err
			}
		}
	}
	if keys.Length() == 0 {
		filter.Typ = message.RuntimeFilter_DROP
		return filter, nil
	}
	keys.InplaceSort()
	keys.SetSorted(true)
	data, release, err := runtimefilter.MarshalExactFilterVector(
		keys, proc.Mp(), dispatch.allocationAccount, keyFilterAllocationOwner, keyFilterPayload,
	)
	if err != nil {
		return filter, err
	}
	if len(data) > maxBytes {
		release()
		return filter, nil
	}
	filter.Typ = message.RuntimeFilter_IN
	filter.Card = int32(keys.Length())
	filter.Data = data
	filter.SetMemoryRelease(release)
	return filter, nil
}

func keyFilterOptionalFailure(err error) bool {
	return runtimefilter.ClassifyOptionalFallback(runtimefilter.MarkOptionalAllocationError(err)) !=
		runtimefilter.OptionalFallbackNone
}
