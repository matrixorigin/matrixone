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

package aggexec

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	mosort "github.com/matrixorigin/matrixone/pkg/sort"
)

// OrderKey is a key of an aggregate's ORDER BY: the argument it sorts by.
type OrderKey struct {
	Arg       int
	Desc      bool
	NullsLast bool
}

// MakeOrderKey makes the key of argument arg with plan.OrderBySpec flag
// bits. NULLs sort first ascending and last descending unless the flags
// say otherwise, as ORDER BY sorts them.
func MakeOrderKey(arg int, flag uint32) (OrderKey, error) {
	f := plan.OrderBySpec_OrderByFlag(flag)
	if f&^(plan.OrderBySpec_ASC|plan.OrderBySpec_DESC|plan.OrderBySpec_NULLS_FIRST|plan.OrderBySpec_NULLS_LAST) != 0 ||
		f&plan.OrderBySpec_ASC != 0 && f&plan.OrderBySpec_DESC != 0 ||
		f&plan.OrderBySpec_NULLS_FIRST != 0 && f&plan.OrderBySpec_NULLS_LAST != 0 {
		return OrderKey{}, moerr.NewInternalErrorNoCtxf("invalid aggregate order flag %d", flag)
	}
	k := OrderKey{Arg: arg, Desc: f&plan.OrderBySpec_DESC != 0}
	k.NullsLast = k.Desc
	switch {
	case f&plan.OrderBySpec_NULLS_FIRST != 0:
		k.NullsLast = false
	case f&plan.OrderBySpec_NULLS_LAST != 0:
		k.NullsLast = true
	}
	return k, nil
}

// ordered is OrderedDef's definition: each group keeps its rows, and Final
// runs the inner definition over them in order.
type ordered struct {
	inner     *AggregateDef
	args      []types.Type
	keys      []int
	desc      []bool
	nullsLast []bool
}

// OrderedDef is inner, an aggregate of the first len(inner.Args) of args,
// taking each group's rows sorted by keys, which name any of args. Each
// group keeps its rows (one SavedArgs column), so a partial state merges
// whatever inner's Combine; Final steps the sorted rows into a state of
// inner, then runs inner's Final.
func OrderedDef(inner *AggregateDef, args []types.Type, keys []OrderKey) (*AggregateDef, error) {
	n := len(inner.Args)
	if len(keys) == 0 || n > len(args) {
		return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid ORDER BY", inner.Name)
	}
	for i := range n {
		if !inner.Args[i].Eq(args[i]) {
			return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid ORDER BY", inner.Name)
		}
	}
	o := &ordered{inner: inner, args: args}
	for _, k := range keys {
		if k.Arg < 0 || k.Arg >= len(args) || !mosort.IsSupportedType(args[k.Arg].Oid) {
			return nil, moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid ORDER BY", inner.Name)
		}
		o.keys = append(o.keys, k.Arg)
		o.desc = append(o.desc, k.Desc)
		o.nullsLast = append(o.nullsLast, k.NullsLast)
	}
	return &AggregateDef{
		Name:   inner.Name,
		Args:   args,
		Result: inner.Result,
		State:  []StateColumn{{Kind: StateSavedArgs, Init: InitNull, Encode: o.encode}},
		Step:   SaveEncoded,
		Final:  o.final,
		// The inner definition took its configuration.
		Configure: func([]byte) error { return nil },
	}, nil
}

// encode saves every argument of each row, NULLs included: inner's Step
// decides what a NULL does.
func (o *ordered) encode(args []*vector.Vector) (RowEncoder, error) {
	if len(args) != len(o.args) {
		return RowEncoder{}, moerr.NewInternalErrorNoCtxf(
			"aggregate %s takes %d arguments, got %d", o.inner.Name, len(o.args), len(args))
	}
	cols := make([]groupConcatColumn, len(args))
	for i, a := range args {
		cols[i] = groupConcatColumn{vec: a, stride: 1}
		if a.IsConst() {
			cols[i].stride = 0
		}
	}
	return RowEncoder{
		Size: func(row int) (int, error) {
			n := 0
			for i := range cols {
				data, null := cols[i].at(row)
				if null {
					n++
					continue
				}
				if uint64(len(data)) > math.MaxUint32 || len(data) > math.MaxInt-n-5 {
					return 0, mpool.ErrAllocationAllocatorLimit
				}
				n += 5 + len(data)
			}
			return n, nil
		},
		Append: func(dst []byte, row int) ([]byte, error) {
			for i := range cols {
				data, null := cols[i].at(row)
				dst = appendPayloadField(dst, data, null)
			}
			return dst, nil
		},
	}, nil
}

// final runs, for each group of chunk, inner over the group's rows in
// order, in a state of its own.
func (o *ordered) final(s *States, chunk int, out *vector.Vector) (err error) {
	ae := s.ae
	mp := ae.mp
	ctx := s.Context()
	rows := s.Rows(chunk)
	if rows == 0 {
		return nil
	}
	scratch, err := newGroupAggExec(mp, ae.aggId, o.inner, false)
	if err != nil {
		return err
	}
	defer scratch.Free()
	if err = scratch.growExact(rows); err != nil {
		return err
	}
	saved := make([]*vector.Vector, len(o.args))
	sorted := make([]*vector.Vector, len(o.inner.Args))
	defer func() {
		freeVectors(saved, mp)
		freeVectors(sorted, mp)
	}()
	for i, t := range o.args {
		saved[i] = vector.NewVec(t, mp)
	}
	for i, t := range o.inner.Args {
		sorted[i] = vector.NewVec(t, mp)
	}
	keys := make([]*vector.Vector, len(o.keys))
	for i, arg := range o.keys {
		keys[i] = saved[arg]
	}
	var sels []int64
	var groups []uint64
	for row := range rows {
		if err = context.Cause(ctx); err != nil {
			return err
		}
		n, err := o.restore(s, chunk, row, saved)
		if err != nil {
			return err
		}
		sels = sels[:0]
		for i := range n {
			sels = append(sels, int64(i))
		}
		mosort.SortByVectors(sels, keys, o.desc, o.nullsLast)
		for i := range sorted {
			sorted[i].CleanOnlyData()
			if err = sorted[i].Union(saved[i], sels, mp); err != nil {
				return err
			}
		}
		groups = groups[:0]
		for range n {
			groups = append(groups, uint64(row+1))
		}
		for at := 0; at < n; at += hashmap.UnitLimit {
			end := min(at+hashmap.UnitLimit, n)
			if err = scratch.step(at, groups[at:end], sorted); err != nil {
				return err
			}
		}
	}
	flushed, err := scratch.Flush()
	if err != nil {
		return err
	}
	defer freeVectors(flushed, mp)
	if len(flushed) != 1 || flushed[0].Length() != rows {
		return mpool.ErrAllocationAccountInvariant
	}
	return out.UnionBatch(flushed[0], 0, rows, nil, mp)
}

// restore makes saved the rows row of chunk keeps, in the order they
// arrived, and returns their number.
func (o *ordered) restore(s *States, chunk, row int, saved []*vector.Vector) (int, error) {
	mp := s.ae.mp
	n := s.SavedRows(chunk, row)
	for _, v := range saved {
		v.CleanOnlyData()
		if err := v.PreExtend(n, mp); err != nil {
			return 0, err
		}
		v.SetLength(n)
	}
	i := 0
	err := s.EachSaved(chunk, row, func(entry []byte) error {
		if i == n {
			return mpool.ErrAllocationAccountInvariant
		}
		err := payloadFieldIterator(entry, len(saved), func(c int, null bool, data []byte) error {
			v := saved[c]
			if null {
				v.GetNulls().Add(uint64(i))
				return nil
			}
			if !o.args[c].IsVarlen() && len(data) != o.args[c].TypeSize() {
				return moerr.NewInternalErrorNoCtxf("aggregate %s has an invalid saved row", o.inner.Name)
			}
			return v.SetRawBytesAt(i, data, mp)
		})
		i++
		return err
	})
	if err == nil && i != n {
		err = mpool.ErrAllocationAccountInvariant
	}
	return n, err
}
