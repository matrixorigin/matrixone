// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package table_scan

import (
	"context"
	"errors"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	pb "github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// A partial group needs one representative value, chosen from passing
// rows if any, and two facts about the other values. The layout check
// bounds the total number of copies by 2^31.
type witnessRow struct {
	key, value          int64
	copies              uint32
	different, conflict bool
}

// Merge two nonempty sets of non-NULL values with the same key. A second
// distinct passing value rejects every candidate, even on another lane.
func (a *witnessRow) combine(b witnessRow) {
	a.different = a.different || b.different || a.value != b.value
	if b.copies != 0 {
		a.conflict = a.conflict || b.conflict || (a.copies != 0 && a.value != b.value)
		a.value = b.value
		a.copies += b.copies
	}
}

// WitnessSortBytes is reserved once at plan admission, independent of DOP.
// On spill this same allocation backs the run read buffers.
const WitnessSortBytes = 16 << 20

// Most small scans retain only two records per block. Allow for both
// allocations at the point where a larger scan outgrows the small buffer.
const initialWitnessRows = 1024
const maxWitnessRows = WitnessSortBytes/24 - initialWitnessRows

type witnessSet struct {
	sync.Mutex
	witnessSpill
	remaining, active int
	failure           error
	rows              []witnessRow
}

type witnessReader struct {
	key, value witnessOps
	engine.Reader
	spec                           plan.WitnessPlan
	set                            *witnessSet
	input                          *batch.Batch
	pool                           *mpool.MPool
	request                        engine.ReaderFilterRequest
	slots                          []int
	selected                       []int64
	bounds                         []int
	winner                         witnessRow
	copies                         int
	done                           bool
	preferScalar                   bool // break ties between batches on this reader
	seen, deferred, bytes, winners int64
	merge                          bool
}

// WrapWitnessReaders creates a generation after all local readers are built.
// Its last EOF claims the edges. An early EOF never waits for another lane.
// The attempt owner calls the returned function after workers quiesce,
// including on failure to start some of the workers.
func WrapWitnessReaders(readers []engine.Reader, spec plan.WitnessPlan, proc *process.Process) func() {
	set := &witnessSet{remaining: len(readers), active: len(readers), witnessSpill: witnessSpill{proc: proc}}
	for i, r := range readers {
		readers[i] = &witnessReader{Reader: r, spec: spec, set: set}
	}
	return func() {
		for _, reader := range readers {
			_ = reader.Close()
		}
	}
}

func (r *witnessReader) Close() error {
	if r.input != nil {
		r.input.Clean(r.pool)
		r.input = nil
		r.request.ReleasePins()
	}
	var err error
	if s := r.set; s != nil {
		s.Lock()
		s.active--
		if s.active == 0 {
			err = s.close()
			s.rows = nil
		}
		s.Unlock()
		r.set = nil
	}
	if r.Reader == nil {
		return nil
	}
	inner := r.Reader
	r.Reader = nil
	return errors.Join(inner.Close(), err)
}

func keepWitnessInputs(*batch.Batch, []int) (engine.ReaderFilterResult, error) {
	return engine.ReaderFilterResult{All: true}, nil
}

func (r *witnessReader) Read(ctx context.Context, cols []string, _ *pb.Expr, mp *mpool.MPool, out *batch.Batch) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	out.CleanOnlyData()
	if r.done {
		if !r.merge {
			return true, nil
		}
		return r.emit(ctx, out, mp)
	}
	if r.input == nil {
		// Even a lane that sees no input can own the final merge.
		if err := r.bind(ctx, out); err != nil {
			return false, err
		}
		r.pool = mp
		r.input = batch.NewWithSize(len(cols))
		r.slots = make([]int, len(cols))
		for i, v := range out.Vecs {
			r.input.Vecs[i] = vector.NewVec(*v.GetType(), mp)
			r.slots[i] = i
		}
		// Borrow the visible columns until the next read. The scan output
		// owns every selected K,V. No predicate operand leaves the read.
		r.request = engine.ReaderFilterRequest{ColumnUses: make([]engine.ReaderColumnUse, len(cols)), Apply: keepWitnessInputs, Select: keepWitnessInputs, OutputAllocation: mp}
	}
	r.input.CleanOnlyData()
	var end bool
	var err error
	if late, ok := r.Reader.(engine.LateMaterializationReader); ok {
		end, err = late.ReadWithFilter(ctx, cols, r.slots, &r.request, mp, r.input)
	} else {
		end, err = r.Reader.Read(ctx, cols, nil, mp, r.input)
	}
	if err != nil {
		return false, err
	}
	if end {
		r.done = true
		s := r.set
		s.Lock()
		s.remaining--
		last := s.remaining == 0
		failure := s.failure
		s.Unlock()
		if failure != nil {
			return false, failure
		}
		if !last {
			return true, nil
		}
		r.merge = true
		if err = s.startMerge(ctx); err != nil {
			return false, err
		}
		return r.emit(ctx, out, mp)
	}
	r.bytes += int64(r.input.Size())
	marker, ok := r.Reader.(engine.KeyRunReader)
	if err = r.classify(ctx, r.input, ok && marker.LastReadHasKeyRuns()); err != nil {
		return false, err
	}
	if len(r.selected) == 0 {
		return false, nil
	}
	for _, col := range []int{r.spec.Key, r.spec.Value} {
		if err = out.Vecs[col].Union(r.input.Vecs[col], r.selected, mp); err != nil {
			return false, err
		}
	}
	r.winners += int64(len(r.selected))
	out.SetRowCount(len(r.selected))
	return false, nil
}

// The positive witness needs a distinct non-NULL value. Every passing
// candidate is its own filtered witness, so two distinct filtered values
// disqualify the entire group. Do not collapse duplicate candidates.
func (r *witnessReader) classify(ctx context.Context, b *batch.Batch, marked bool) error {
	n := b.RowCount()
	r.selected = r.selected[:0]
	r.seen += int64(n)
	if n == 0 {
		return nil
	}
	s := r.spec
	k, v, x, y := b.Vecs[s.Key], b.Vecs[s.Value], b.Vecs[s.Left], b.Vecs[s.Right]
	if !marked || k.IsConst() || k.IsDict() || k.HasNull() {
		return r.save(ctx, b, n, n)
	}
	bounds, ordered := r.key.bounds(r.bounds[:0], k, n)
	r.bounds = bounds
	if !ordered {
		return r.save(ctx, b, n, n)
	}
	firstEnd, lastStart := n, n
	if len(bounds) != 0 {
		firstEnd, lastStart = bounds[0], bounds[len(bounds)-1]
	}
	for _, a := range []*vector.Vector{v, x, y} {
		if a.IsConst() || a.IsDict() || a.HasNull() {
			for i := 1; i < len(bounds); i++ {
				r.nullableGroup(v, x, y, bounds[i-1], bounds[i])
			}
			return r.save(ctx, b, firstEnd, lastStart)
		}
	}
	r.value.classify(r, bounds, v, x, y)
	// Each certified edge is a single run. Read the key only once,
	// even if one group covers the entire block.
	var edges [2]witnessRow
	edges[0] = r.value.edge(v, x, y, 0, firstEnd)
	edges[0].key = r.key.read(k, 0)
	r.deferred += int64(firstEnd + n - lastStart)
	if lastStart == n {
		return r.set.add(ctx, edges[:1])
	}
	edges[1] = r.value.edge(v, x, y, lastStart, n)
	edges[1].key = r.key.read(k, lastStart)
	return r.set.add(ctx, edges[:])
}

func summarizeEdge[T witnessInteger](v, x, y *vector.Vector, lo, hi int) witnessRow {
	values := vector.MustFixedColNoTypeCheck[T](v)
	left, right := vector.MustFixedColNoTypeCheck[int32](x), vector.MustFixedColNoTypeCheck[int32](y)
	a := witnessRow{value: int64(values[lo])}
	for i := lo; i < hi; i++ {
		val := int64(values[i])
		a.different = a.different || val != a.value
		if left[i] > right[i] {
			if a.copies != 0 && val != a.value {
				a.conflict = true
				break
			}
			a.value = val
			a.copies++
		}
	}
	return a
}

func keyBounds[T runValue](bounds []int, keys []T) ([]int, bool) {
	i := 1
	// Reuse the reader's existing space. Append as before if it fills.
	if len(keys) >= minRunBlockRows && cap(bounds)-len(bounds) >= 8 {
		var n int
		i, n = compactRunStarts(keys, i, bounds[:cap(bounds)], len(bounds))
		if n < 0 {
			return bounds[:0], false
		}
		bounds = bounds[:n]
	}
	for ; i < len(keys); i++ {
		if keys[i] != keys[i-1] {
			if keys[i] < keys[i-1] {
				return bounds[:0], false
			}
			bounds = append(bounds, i)
		}
	}
	return bounds, true
}

func classifyValues[T witnessInteger](r *witnessReader, bounds []int, v, x, y *vector.Vector) {
	values := vector.MustFixedColNoTypeCheck[T](v)
	left, right := vector.MustFixedColNoTypeCheck[int32](x), vector.MustFixedColNoTypeCheck[int32](y)
	for j := 1; j < len(bounds); j++ {
		lo, hi := bounds[j-1], bounds[j]
		if hi-lo < 2 {
			continue
		}
		base := len(r.selected)
		different := false
		var chosen T
		for i := lo; i < hi; i++ {
			val := values[i]
			different = different || val != values[lo]
			if left[i] > right[i] {
				if len(r.selected) > base && chosen != val {
					r.selected = r.selected[:base]
					break
				}
				chosen = val
				r.selected = append(r.selected, int64(i))
			}
		}
		if !different {
			r.selected = r.selected[:base]
		}
	}
}

type witnessInteger interface {
	int16 | int32 | int64 | uint16 | uint32 | uint64
}

type witnessOps struct {
	read     func(*vector.Vector, int) int64
	append   func(*vector.Vector, int64, *mpool.MPool) error
	bounds   func([]int, *vector.Vector, int) ([]int, bool)
	edge     func(*vector.Vector, *vector.Vector, *vector.Vector, int, int) witnessRow
	classify func(*witnessReader, []int, *vector.Vector, *vector.Vector, *vector.Vector)
}

// Temporary int64 preserves all bits. Ordering spill records by signed
// key only has to group equal keys. Check block order in the original type.
func integerOps[T witnessInteger]() witnessOps {
	return witnessOps{
		read:   func(v *vector.Vector, i int) int64 { return int64(vector.GetFixedAtNoTypeCheck[T](v, i)) },
		append: func(v *vector.Vector, a int64, mp *mpool.MPool) error { return vector.AppendFixed(v, T(a), false, mp) },
		edge:   summarizeEdge[T],
		bounds: func(b []int, v *vector.Vector, n int) ([]int, bool) {
			return keyBounds(b, vector.MustFixedColNoTypeCheck[T](v)[:n])
		},
		classify: classifyBatch[T],
	}
}

func (r *witnessReader) bind(ctx context.Context, b *batch.Batch) error {
	for _, p := range []struct {
		slot int
		ops  *witnessOps
	}{{r.spec.Key, &r.key}, {r.spec.Value, &r.value}} {
		t := b.Vecs[p.slot].GetType().Oid
		switch t {
		case types.T_int16:
			*p.ops = integerOps[int16]()
		case types.T_int32:
			*p.ops = integerOps[int32]()
		case types.T_int64:
			*p.ops = integerOps[int64]()
		case types.T_uint16:
			*p.ops = integerOps[uint16]()
		case types.T_uint32:
			*p.ops = integerOps[uint32]()
		case types.T_uint64:
			*p.ops = integerOps[uint64]()
		default:
			return moerr.NewInternalErrorf(ctx, "unexpected witness integer type %s", t)
		}
	}
	return nil
}

func witnessPass(x, y *vector.Vector, i int) bool {
	return !x.IsNull(uint64(i)) && !y.IsNull(uint64(i)) && vector.GetFixedAtNoTypeCheck[int32](x, i) > vector.GetFixedAtNoTypeCheck[int32](y, i)
}

func (r *witnessReader) nullableGroup(v, x, y *vector.Vector, lo, hi int) {
	base := len(r.selected)
	var first, chosen int64
	seen, different := false, false
	for i := lo; i < hi; i++ {
		if v.IsNull(uint64(i)) {
			continue
		}
		a := r.value.read(v, i)
		if !seen {
			first, seen = a, true
		}
		different = different || a != first
		if witnessPass(x, y, i) {
			if len(r.selected) > base && chosen != a {
				r.selected = r.selected[:base]
				return
			}
			chosen = a
			r.selected = append(r.selected, int64(i))
		}
	}
	if !different {
		r.selected = r.selected[:base]
	}
}

// Coalesce consecutive equal keys before taking the shared lock. A key
// occupying many whole blocks then costs one record per block. This also
// works for uncertified input: disjoint runs meet again at the final merge.
func (r *witnessReader) save(ctx context.Context, b *batch.Batch, firstEnd, lastStart int) error {
	p := r.spec
	k, v := b.Vecs[p.Key], b.Vecs[p.Value]
	var local [32]witnessRow
	n := 0
	for _, interval := range [2][2]int{{0, firstEnd}, {lastStart, b.RowCount()}} {
		for i := interval[0]; i < interval[1]; i++ {
			if k.IsNull(uint64(i)) || v.IsNull(uint64(i)) {
				continue
			}
			a := witnessRow{key: r.key.read(k, i), value: r.value.read(v, i)}
			if witnessPass(b.Vecs[p.Left], b.Vecs[p.Right], i) {
				a.copies = 1
			}
			r.deferred++
			if n > 0 && local[n-1].key == a.key {
				local[n-1].combine(a)
				continue
			}
			if n == len(local) {
				if err := r.set.add(ctx, local[:]); err != nil {
					return err
				}
				n = 0
			}
			local[n] = a
			n++
		}
	}
	return r.set.add(ctx, local[:n])
}

func (s *witnessSet) add(ctx context.Context, rows []witnessRow) error {
	s.Lock()
	defer s.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.failure != nil {
		return s.failure
	}
	for len(rows) > 0 {
		if s.rows == nil {
			s.rows = make([]witnessRow, 0, initialWitnessRows)
		}
		if cap(s.rows) < maxWitnessRows && len(rows) > cap(s.rows)-len(s.rows) {
			large := make([]witnessRow, len(s.rows), maxWitnessRows)
			copy(large, s.rows)
			s.rows = large
		}
		if len(s.rows) == maxWitnessRows {
			if err := s.flush(ctx); err != nil {
				s.failure = err
				return err
			}
		}
		n := min(len(rows), maxWitnessRows-len(s.rows))
		s.rows = append(s.rows, rows[:n]...)
		rows = rows[n:]
	}
	return nil
}

func (r *witnessReader) emit(ctx context.Context, b *batch.Batch, mp *mpool.MPool) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	n := 0
	for n < 8192 {
		if r.copies == 0 {
			if len(r.set.runs) == 0 {
				break
			}
			var err error
			r.winner, r.copies, err = r.set.group(ctx)
			if err != nil {
				return false, err
			}
			continue
		}
		row := r.winner
		if err := r.key.append(b.Vecs[r.spec.Key], row.key, mp); err != nil {
			return false, err
		}
		if err := r.value.append(b.Vecs[r.spec.Value], row.value, mp); err != nil {
			return false, err
		}
		r.copies--
		n++
	}
	r.winners += int64(n)
	b.SetRowCount(n)
	return n == 0, nil
}
