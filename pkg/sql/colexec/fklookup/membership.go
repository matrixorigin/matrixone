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

package fklookup

import (
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec/hashbuild"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// Constraint is immutable across executions. Visit opens a projected
// reader in the current transaction and releases it before returning.
type Constraint struct {
	Index                 int
	Cols                  []int32
	OfferedCols           []int32
	ParentKeys, ChildKeys []*plan.Expr
	PointLookup           bool
	EmptyParent           bool // planner proved that no parent key can match
	// A nil key visits all projected parent rows. A point visit returns at
	// most one nonempty batch after verifying the predicate on visible rows.
	Visit func(*process.Process, *mpool.MPool, *mpool.AllocationAccount, *vector.Vector, func(*batch.Batch) error) error
}

type Membership struct {
	*Constraint
	account    *mpool.AllocationAccount
	allocation *mpool.MPool
	index      *message.JoinMap
	iter       hashmap.Iterator
	child      []colexec.ExpressionExecutor
	vecs       []*vector.Vector
	keyRow     *batch.Batch
	pointKeys  *vector.Vector
	pointHits  uint64
}

// Bind creates per-statement state. Readers and indexes are opened on first demand.
func Bind(constraints []Constraint, allocation *mpool.MPool, account *mpool.AllocationAccount) []Membership {
	if len(constraints) == 0 {
		return nil
	}
	checks := make([]Membership, len(constraints))
	for i := range constraints {
		checks[i] = Membership{Constraint: &constraints[i], allocation: allocation, account: account}
	}
	return checks
}

// Admit tests the offered tuple before a new row claims its unique keys.
func Admit(checks []Membership, proc *process.Process, bat *batch.Batch, row int) (bool, error) {
	for i := range checks {
		if ok, err := checks[i].Lookup(proc, bat, row, checks[i].OfferedCols); err != nil || !ok {
			return ok, err
		}
	}
	return true, nil
}

func (p *Membership) Free() {
	for _, e := range p.child {
		e.Free()
	}
	if p.iter != nil {
		hashmap.IteratorClearOwner(p.iter)
	}
	if p.index != nil {
		p.index.Free()
	}
	if p.pointKeys != nil {
		p.pointKeys.Free(p.allocation)
	}
	p.child, p.index, p.iter, p.vecs, p.keyRow, p.pointKeys = nil, nil, nil, nil, nil, nil
	p.pointHits = 0
}

func (p *Membership) Lookup(proc *process.Process, bat *batch.Batch, row int, cols []int32) (bool, error) {
	if err := context.Cause(proc.Ctx); err != nil {
		return false, err
	}
	for _, pos := range cols {
		if bat.Vecs[pos].IsNull(uint64(row)) {
			return true, nil // MATCH SIMPLE
		}
	}
	if p.EmptyParent {
		return false, nil // avoid opening the parent or evaluating comparison casts
	}
	if p.index == nil && p.PointLookup {
		key := bat.Vecs[cols[0]]
		if p.pointKeys == nil {
			p.pointKeys = vector.NewVec(*key.GetType(), p.allocation)
		}
		n := p.pointKeys.Length()
		raw := key.GetRawBytesAt(row)
		for i := 0; i < n; i++ {
			if bytes.Equal(raw, p.pointKeys.GetRawBytesAt(i)) {
				return p.pointHits&(uint64(1)<<i) != 0, nil
			}
		}
		// One bit per distinct positive or negative lookup. Beyond this bounded
		// number of storage reads a bulk statement builds the parent set once.
		if n < 64 {
			view, err := key.WindowByLogicalRows(row, row+1)
			if err != nil {
				return false, err
			}
			if key.GetType().IsVarlen() {
				// Borrowed string windows retain the source batch's entire area.
				// Serialize only this key into the storage predicate.
				view, err = view.CloneWindow(0, 1, p.allocation)
				if err != nil {
					return false, err
				}
				defer view.Free(p.allocation)
			}
			found := false
			err = p.Visit(proc, p.allocation, p.account, view, func(*batch.Batch) error {
				found = true
				return nil
			})
			if err != nil {
				return false, err
			}
			if err = p.pointKeys.UnionOne(key, int64(row), p.allocation); err != nil {
				return false, err
			}
			if found {
				p.pointHits |= uint64(1) << n
			}
			return found, nil
		}
		p.pointKeys.Free(p.allocation)
		p.pointKeys, p.pointHits = nil, 0
	}
	if p.index == nil {
		if err := p.build(proc); err != nil {
			return false, err
		}
	}
	defer clear(p.keyRow.Vecs)
	defer clear(p.vecs)
	for i, pos := range cols {
		view, err := bat.Vecs[pos].WindowByLogicalRows(row, row+1)
		if err != nil {
			return false, err
		}
		p.keyRow.Vecs[i] = view
	}
	for i, expr := range p.child {
		vec, err := expr.Eval(proc, []*batch.Batch{p.keyRow}, nil)
		if err != nil {
			return false, err
		}
		p.vecs[i] = vec
	}
	values, nonnull, err := p.iter.Find(0, 1, p.vecs)
	if err != nil {
		return false, err
	}
	return nonnull[0] != 0 && values[0] != 0, nil
}

func (p *Membership) build(proc *process.Process) (retErr error) {
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	defer func() {
		if retErr != nil {
			p.Free()
		}
	}()
	keys := p.ParentKeys
	width := 0
	var rejectNaN bool
	for _, key := range keys {
		t := types.T(key.Typ.Id)
		if t.FixedLength() < 0 {
			width += 128 // variable-width keys require the string hash map
		} else {
			width += t.TypeLen()
		}
		rejectNaN = rejectNaN || hashmap.KeyNeedsNaNCheck(t)
	}
	var err error
	p.index, err = hashbuild.NewAccountedEmptyJoinMap(width, rejectNaN, p.account, proc.Mp())
	if err != nil {
		return err
	}
	p.iter = p.index.NewIterator()
	p.child, err = hashbuild.NewExpressionExecutors(proc, p.ChildKeys, p.account)
	if err != nil {
		return err
	}
	parent, err := hashbuild.NewExpressionExecutors(proc, keys, p.account)
	if err != nil {
		return err
	}
	defer func() {
		for _, e := range parent {
			e.Free()
		}
	}()
	p.keyRow = batch.NewWithSize(len(keys))
	p.keyRow.SetRowCount(1)
	p.vecs = make([]*vector.Vector, len(keys))
	defer clear(p.vecs)
	return p.Visit(proc, p.allocation, p.account, nil, func(rows *batch.Batch) error {
		for i, expr := range parent {
			v, err := expr.Eval(proc, []*batch.Batch{rows}, nil)
			if err != nil {
				return err
			}
			p.vecs[i] = v
		}
		for start := 0; start < rows.RowCount(); start += hashmap.UnitLimit {
			if err := context.Cause(proc.Ctx); err != nil {
				return err
			}
			if _, _, err := p.iter.Insert(start, min(hashmap.UnitLimit, rows.RowCount()-start), p.vecs); err != nil {
				return err
			}
		}
		return nil
	})
}
