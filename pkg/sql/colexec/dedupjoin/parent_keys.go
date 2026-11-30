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

package dedupjoin

import (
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

// ParentConstraint is immutable across executions. Visit opens a projected
// reader in the current transaction and releases it before returning.
type ParentConstraint struct {
	Index                 int
	Cols                  []int32
	OfferedCols           []int32
	OfferedMatch          int32
	ParentKeys, ChildKeys []*plan.Expr
	Visit                 func(*process.Process, *mpool.MPool, *mpool.AllocationAccount, func(*batch.Batch) error) error
}

type parentMembership struct {
	constraint *ParentConstraint
	account    *mpool.AllocationAccount
	allocation *mpool.MPool
	index      *message.JoinMap
	iter       hashmap.Iterator
	child      []colexec.ExpressionExecutor
	vecs       []*vector.Vector
}

func (p *parentMembership) free() {
	for _, e := range p.child {
		e.Free()
	}
	if p.iter != nil {
		hashmap.IteratorClearOwner(p.iter)
	}
	if p.index != nil {
		p.index.Free()
	}
	p.child, p.index, p.iter, p.vecs = nil, nil, nil, nil
}

func (p *parentMembership) contains(proc *process.Process, row, offered *batch.Batch) (bool, error) {
	sameOffer := offered != nil
	for i, pos := range p.constraint.Cols {
		if row.Vecs[pos].IsNull(0) {
			return true, nil // MATCH SIMPLE
		}
		if sameOffer && odkuValueChanged(row.Vecs[pos], offered.Vecs[p.constraint.OfferedCols[i]]) {
			sameOffer = false
		}
	}
	if sameOffer {
		// The offered tuple has already been MARK-joined to this same parent.
		flag := offered.Vecs[p.constraint.OfferedMatch]
		return !flag.IsNull(0) && vector.GetFixedAtNoTypeCheck[bool](flag, 0), nil
	}
	if p.index == nil {
		if err := p.build(proc); err != nil {
			return false, err
		}
	}
	for i, expr := range p.child {
		vec, err := expr.Eval(proc, []*batch.Batch{row}, nil)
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

func (p *parentMembership) build(proc *process.Process) (retErr error) {
	if err := context.Cause(proc.Ctx); err != nil {
		return err
	}
	defer func() {
		if retErr != nil {
			p.free()
		}
	}()
	keys := p.constraint.ParentKeys
	width := 0
	var rejectNaN bool
	for _, key := range keys {
		t := types.T(key.Typ.Id)
		if t.FixedLength() < 0 {
			width += 128 // variable-width keys require the string hash map
		} else {
			width += t.TypeLen()
		}
		rejectNaN = rejectNaN || t == types.T_float32 || t == types.T_float64 || t.IsArrayRelate()
	}
	var err error
	p.index, err = hashbuild.NewAccountedEmptyJoinMap(width, rejectNaN, p.account, proc.Mp())
	if err != nil {
		return err
	}
	p.iter = p.index.NewIterator()
	p.child, err = hashbuild.NewExpressionExecutors(proc, p.constraint.ChildKeys, p.account)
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
	p.vecs = make([]*vector.Vector, len(keys))
	defer clear(p.vecs)
	return p.constraint.Visit(proc, p.allocation, p.account, func(rows *batch.Batch) error {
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
