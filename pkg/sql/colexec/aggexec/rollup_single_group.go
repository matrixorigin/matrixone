// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package aggexec

import (
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"math"
)

// This optional capability belongs only to fixed-state executors whose result
// can be copied without transferring their live state. It is deliberately not
// part of AggFuncExec, nor implemented by the shared aggExec base.
type singleGroupReuse interface {
	singleGroupReuseState() (*aggExec, bool)
	appendSingleGroupResult(*vector.Vector) error
	bulkFillSingleGroupRange(int, int, []*vector.Vector) error
}

func reusableSingleGroup(agg AggFuncExec) (singleGroupReuse, *aggExec, bool) {
	reuse, ok := agg.(singleGroupReuse)
	if !ok {
		return nil, nil, false
	}
	state, ok := reuse.singleGroupReuseState()
	if !ok || state == nil || state.chunkSize != 1 || state.isDistinct || state.saveArg ||
		len(state.state) != 1 || len(state.standby) != 0 {
		return nil, nil, false
	}
	s := &state.state[0]
	if s.length != 1 || s.capacity != 1 || len(s.vecs) != len(state.stateTypes) ||
		!s.allocation.sameGeneration(state.allocation) {
		return nil, nil, false
	}
	for i, v := range s.vecs {
		if v == nil || v.IsConst() || v.Length() != 1 || v.Capacity() < AggBatchSize ||
			!v.GetType().Eq(state.stateTypes[i]) {
			return nil, nil, false
		}
	}
	return reuse, state, true
}

// SupportsSingleGroupReuse probes the entire initialized aggregate list. Callers
// must retain their ordinary execution path if any aggregate is unsupported.
func SupportsSingleGroupReuse(aggs []GroupAggFuncExec) bool {
	if len(aggs) == 0 {
		return false
	}
	for _, agg := range aggs {
		if _, _, ok := reusableSingleGroup(agg); !ok {
			return false
		}
	}
	return true
}

// SupportsSingleGroupReuseInput reports whether an initialized aggregate can
// reuse its state for this input. Rich MIN/MAX metadata must use BulkFill.
func SupportsSingleGroupReuseInput(agg AggFuncExec, vectors []*vector.Vector) bool {
	if check, ok := agg.(interface{ singleGroupReuseInput([]*vector.Vector) bool }); ok {
		return check.singleGroupReuseInput(vectors)
	}
	return true
}

// AppendSingleGroupResultAndReset copies the completed value into dst, then
// resets the live state without allocation. A successful newly created vector
// belongs to the caller. On failure a new vector is freed here; an existing dst
// remains caller-owned. State is reset only after append succeeds. Callers must
// abort the whole output row on error, including any earlier successful columns.
func AppendSingleGroupResultAndReset(agg AggFuncExec, dst *vector.Vector) (*vector.Vector, error) {
	reuse, state, ok := reusableSingleGroup(agg)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("aggregate does not support single-group reuse")
	}
	created := dst == nil
	if created {
		var err error
		dst, err = state.allocation.newVector(state.retType, state.mp)
		if err != nil {
			return nil, err
		}
	} else {
		if dst.IsConst() || !dst.GetType().Eq(state.retType) {
			return nil, moerr.NewInternalErrorNoCtx("invalid single-group result destination")
		}
		for _, v := range state.state[0].vecs {
			if dst == v {
				return nil, moerr.NewInternalErrorNoCtx("single-group result aliases live state")
			}
		}
	}
	if err := reuse.appendSingleGroupResult(dst); err != nil {
		if created {
			dst.Free(state.mp)
		}
		return nil, err
	}
	return dst, nil
}

// BulkFillSingleGroupRange borrows the original input for [offset, offset+rows).
// It preserves BulkFill's local accumulation and final merge order.
func BulkFillSingleGroupRange(agg AggFuncExec, offset, rows int, vectors []*vector.Vector) error {
	reuse, state, ok := reusableSingleGroup(agg)
	if !ok {
		return moerr.NewInternalErrorNoCtx("aggregate does not support single-group reuse")
	}
	if len(vectors) != 1 || vectors[0] == nil || offset < 0 || rows < 0 ||
		offset > math.MaxInt-rows || !vectors[0].CoversLogicalRows(offset, rows) {
		return moerr.NewInternalErrorNoCtx("invalid single-group input range")
	}
	if !rowsOnly(agg) &&
		(len(state.argTypes) != 1 || !vectors[0].GetType().Eq(state.argTypes[0])) {
		return moerr.NewInternalErrorNoCtx("invalid single-group input type")
	}
	if !SupportsSingleGroupReuseInput(agg, vectors) {
		return moerr.NewInternalErrorNoCtx("unsupported single-group input metadata")
	}
	return reuse.bulkFillSingleGroupRange(offset, rows, vectors)
}

// A definition whose one fixed-width state column is its result can reuse
// the state: the result is a copy of the state, and resetting the state is
// writing its initial value. A definition with a runtime cannot: what the
// runtime holds (rows Step buffers) is not in the state.
func (exec *groupAggExec) singleGroupReuseState() (*aggExec, bool) {
	if exec == nil {
		return nil, false
	}
	// The reuse path fills from one argument vector, or none.
	args := len(exec.argTypes)
	if exec.seed != nil || exec.def.Runtime != nil || exec.IsDistinct() || len(exec.varlena) != 0 ||
		args > 1 || (args == 0 && !exec.def.Props.RowsOnly) ||
		len(exec.state) != 1 || exec.widenIfNarrow() != nil {
		return nil, false
	}
	return &exec.aggExec, true
}

// appendSingleGroupResult appends the group's result to dst and resets its
// state to the initial value in place.
func (exec *groupAggExec) appendSingleGroupResult(dst *vector.Vector) error {
	cols := exec.state[0].vecs
	var err error
	if exec.def.Final == nil {
		err = dst.UnionOne(cols[0], 0, dst.MPool())
	} else {
		err = exec.def.Final(&exec.states, 0, dst)
	}
	if err != nil {
		return err
	}
	for _, col := range cols {
		clear(col.GetRawBytesAt(0))
		col.CleanOnlyData()
		col.SetLength(1)
		if exec.emptyNull {
			col.SetNull(0)
		}
	}
	exec.live = 0
	return nil
}

func (exec *groupAggExec) bulkFillSingleGroupRange(offset, rows int, vectors []*vector.Vector) error {
	return exec.stepGroup(0, offset, rows, vectors)
}

// rowsOnly reports whether agg reads only the number of its input rows.
func rowsOnly(agg AggFuncExec) bool {
	exec, ok := agg.(*groupAggExec)
	return ok && exec.def.Props.RowsOnly
}
