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

package batch

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BatchWithDeletes is a Batch with a delete bitmap over its physical rows. TAE
// uses it. Like a Batch it has no column names: whoever reads it knows its
// columns from the schema it was made by.
//
// Its users append to the vectors directly, so the row count is the vectors'
// length (Length, RowCount), not the count the embedded Batch stores. Pass the
// vectors to code that takes a *Batch in a batch with its own row count, not
// as &bat.Batch. Methods here that share a name with Batch's replace them:
// Window, CloneWindow and Split take (offset, length).
type BatchWithDeletes struct {
	Batch
	// Deletes are the deleted rows; nil is none. The batch owns it: replace
	// it with SetDeletes.
	Deletes *nulls.Nulls

	// release, when set, gives back memory the vectors reference (the
	// FileService reads behind a zero-copy load). Close calls it.
	release func()
}

// emptyVector is the shared placeholder of AppendPlaceholder. It is read-only
// and never written to.
var emptyVector = vector.NewVec(types.T_int8.ToType(), nil)

// IsPlaceholder reports whether vec is AppendPlaceholder's.
func IsPlaceholder(vec *vector.Vector) bool {
	return vec == emptyVector
}

// NewBatchWithDeletes returns a batch without columns, with room for capacity.
func NewBatchWithDeletes(capacity int) *BatchWithDeletes {
	return &BatchWithDeletes{
		Batch: Batch{Vecs: make([]*vector.Vector, 0, capacity)},
	}
}

// NewBatchWithDeletesTypes returns a batch of empty vectors of colTypes, all
// from mp.
func NewBatchWithDeletesTypes(colTypes []types.Type, mp *mpool.MPool) *BatchWithDeletes {
	return &BatchWithDeletes{Batch: *NewWithTypes(colTypes, mp)}
}

// NewBatchWithDeletesFromPool returns a batch of empty vectors of colTypes lent
// by pool, with room for rows rows.
func NewBatchWithDeletesFromPool(colTypes []types.Type, rows int, pool *vector.VectorPool) (*BatchWithDeletes, error) {
	bat := NewBatchWithDeletes(len(colTypes))
	for i := range colTypes {
		vec := pool.GetVector(&colTypes[i])
		bat.AddVector(vec)
		if rows <= 0 {
			continue
		}
		if err := vec.PreExtend(rows, vec.MPool()); err != nil {
			bat.Close()
			return nil, err
		}
	}
	return bat, nil
}

// NewBatchWithDeletesOf returns a batch, without deletes, sharing bat's vectors.
func NewBatchWithDeletesOf(bat *Batch) *BatchWithDeletes {
	b := NewBatchWithDeletes(len(bat.Vecs))
	b.Vecs = append(b.Vecs, bat.Vecs...)
	return b
}

// AsBatch returns a Batch sharing bat's vectors, deleted rows included.
func (bat *BatchWithDeletes) AsBatch() *Batch {
	b := NewWithSize(len(bat.Vecs))
	copy(b.Vecs, bat.Vecs)
	b.SetRowCount(bat.Length())
	return b
}

// AddVector appends a column.
func (bat *BatchWithDeletes) AddVector(vec *vector.Vector) {
	bat.Vecs = append(bat.Vecs, vec)
}

// AppendPlaceholder appends an empty column, for a batch sent to a CN. Its
// vectors are sorted by seqnum, and a dropped seqnum gets a placeholder.
func (bat *BatchWithDeletes) AppendPlaceholder() {
	bat.Vecs = append(bat.Vecs, emptyVector)
}

// SetRelease makes Close call release, after which the vectors' referenced
// memory is gone.
func (bat *BatchWithDeletes) SetRelease(release func()) {
	bat.release = release
}

// RowCount is Length.
func (bat *BatchWithDeletes) RowCount() int {
	return bat.Length()
}

// ReleaseDeletes frees bat's delete bitmap (a view only drops its reference)
// and clears it. A batch owns its Deletes: every replacement of Deletes must
// release the old one first.
func (bat *BatchWithDeletes) ReleaseDeletes() {
	if bat.Deletes != nil {
		bat.Deletes.Free()
		bat.Deletes = nil
	}
}

// SetDeletes makes deletes bat's delete bitmap, releasing the old one. bat
// takes ownership of deletes.
func (bat *BatchWithDeletes) SetDeletes(deletes *nulls.Nulls) {
	if bat.Deletes != deletes {
		bat.ReleaseDeletes()
	}
	bat.Deletes = deletes
}

func (bat *BatchWithDeletes) ensureDeletes(size int, mp *mpool.MPool) {
	if bat.Deletes != nil {
		return
	}
	deletes, err := nulls.NewWithSize(size, mp)
	if err != nil {
		panic(err)
	}
	bat.Deletes = deletes
}

// RangeDelete deletes rows [start, end). The bitmap, if bat has none yet, is
// allocated from mp.
func (bat *BatchWithDeletes) RangeDelete(start, end int, mp *mpool.MPool) {
	bat.ensureDeletes(end, mp)
	bat.Deletes.AddRange(uint64(start), uint64(end))
}

// Delete deletes row i. The bitmap, if bat has none yet, is allocated from mp.
func (bat *BatchWithDeletes) Delete(i int, mp *mpool.MPool) {
	bat.ensureDeletes(i, mp)
	bat.Deletes.Add(uint64(i))
}

func (bat *BatchWithDeletes) HasDelete() bool {
	return !bat.Deletes.IsEmpty()
}

func (bat *BatchWithDeletes) IsDeleted(i int) bool {
	return bat.Deletes.Contains(uint64(i))
}

func (bat *BatchWithDeletes) DeleteCnt() int {
	if !bat.HasDelete() {
		return 0
	}
	return int(bat.Deletes.Count())
}

func (bat *BatchWithDeletes) Compact() {
	if !bat.HasDelete() {
		return
	}
	for _, vec := range bat.Vecs {
		if err := vec.ShrinkByMask(bat.Deletes.GetBitmap(), true, 0, vec.MPool()); err != nil {
			panic(err)
		}
	}
	bat.ReleaseDeletes()
}

// Length is the number of rows: the length of the first vector that is there.
func (bat *BatchWithDeletes) Length() int {
	for _, vec := range bat.Vecs {
		if vec != nil {
			return vec.Length()
		}
	}
	panic(moerr.NewInternalErrorNoCtx("length of a batch without columns"))
}

// ApproxSize is the data size of the vectors that are not read-only.
func (bat *BatchWithDeletes) ApproxSize() int {
	size := 0
	for _, vec := range bat.Vecs {
		if !vec.IsReadOnly() {
			size += vec.Size()
		}
	}
	return size
}

// Allocated is the memory of the vectors that are not read-only.
func (bat *BatchWithDeletes) Allocated() int {
	allocated := 0
	for _, vec := range bat.Vecs {
		if !vec.IsReadOnly() {
			allocated += vec.Allocated()
		}
	}
	return allocated
}

// WindowDeletes returns a read-only view of the deletes of rows
// [offset, offset+length), or nil if there are none. The caller frees it.
func (bat *BatchWithDeletes) WindowDeletes(offset, length int) *nulls.Nulls {
	if !bat.checkWindow(offset, length) {
		return nil
	}
	ret := new(nulls.Nulls)
	ret.InitView(bat.Deletes, offset, offset+length)
	return ret
}

// cloneWindowDeletes is WindowDeletes as a copy from mp.
func (bat *BatchWithDeletes) cloneWindowDeletes(offset, length int, mp *mpool.MPool) *nulls.Nulls {
	if !bat.checkWindow(offset, length) {
		return nil
	}
	ret := new(nulls.Nulls)
	if err := nulls.Range(bat.Deletes, uint64(offset), uint64(offset+length), uint64(offset), ret, mp); err != nil {
		panic(err)
	}
	return ret
}

// checkWindow reports whether a window may hold deletes, and panics if it
// does and is out of range.
func (bat *BatchWithDeletes) checkWindow(offset, length int) bool {
	if bat.Deletes.IsEmpty() || length <= 0 {
		return false
	}
	if offset+length > bat.Length() {
		panic(moerr.NewInternalErrorNoCtxf("out of range: %d, %d", offset, length))
	}
	return true
}

// Window returns a read-only view of rows [offset, offset+length), deletes
// included.
func (bat *BatchWithDeletes) Window(offset, length int) *BatchWithDeletes {
	win := new(BatchWithDeletes)
	win.Deletes = bat.WindowDeletes(offset, length)
	win.Vecs = make([]*vector.Vector, len(bat.Vecs))
	for i := range win.Vecs {
		vec, err := bat.Vecs[i].Window(offset, offset+length)
		if err != nil {
			panic(err)
		}
		win.Vecs[i] = vec
	}
	return win
}

// CloneWindowWithPool copies rows [offset, offset+length), deletes included,
// into vectors lent by pool.
func (bat *BatchWithDeletes) CloneWindowWithPool(offset, length int, pool *vector.VectorPool) *BatchWithDeletes {
	return bat.cloneWindow(offset, length, pool.GetMPool(), func(vec *vector.Vector) (*vector.Vector, error) {
		return pool.CloneWindow(vec, offset, length)
	})
}

// CloneWindow copies rows [offset, offset+length), deletes included, into mp.
func (bat *BatchWithDeletes) CloneWindow(offset, length int, mp *mpool.MPool) *BatchWithDeletes {
	return bat.cloneWindow(offset, length, mp, func(vec *vector.Vector) (*vector.Vector, error) {
		return vec.CloneWindow(offset, offset+length, mp)
	})
}

func (bat *BatchWithDeletes) cloneWindow(
	offset, length int, mp *mpool.MPool, clone func(*vector.Vector) (*vector.Vector, error),
) *BatchWithDeletes {
	cloned := new(BatchWithDeletes)
	cloned.Deletes = bat.cloneWindowDeletes(offset, length, mp)
	cloned.Vecs = make([]*vector.Vector, len(bat.Vecs))
	for i, src := range bat.Vecs {
		vec, err := clone(src)
		if err != nil {
			panic(err)
		}
		cloned.Vecs[i] = vec
	}
	return cloned
}

// Close releases the deletes, the memory behind a zero-copy load, and every
// vector: to the VectorPool that lent it, or to its own pool.
func (bat *BatchWithDeletes) Close() {
	bat.ReleaseDeletes()
	if bat.release != nil {
		bat.release()
		bat.release = nil
	}
	for i, vec := range bat.Vecs {
		if vec != nil {
			vector.ReleaseVector(vec)
			bat.Vecs[i] = nil
		}
	}
}

func (bat *BatchWithDeletes) CleanOnlyData() {
	bat.ReleaseDeletes()
	for i := range bat.Vecs {
		bat.Vecs[i].CleanOnlyData()
	}
}

func (bat *BatchWithDeletes) Equals(o *BatchWithDeletes) bool {
	if bat.Length() != o.Length() {
		return false
	}
	if bat.DeleteCnt() != o.DeleteCnt() {
		return false
	}
	if !equalDeletes(bat.Deletes, o.Deletes) {
		return false
	}
	for i := range bat.Vecs {
		if !bat.Vecs[i].Equal(o.Vecs[i]) {
			return false
		}
	}
	return true
}

func (bat *BatchWithDeletes) Split(cnt int) []*BatchWithDeletes {
	if cnt == 1 {
		return []*BatchWithDeletes{bat}
	}
	length := bat.Length()
	rows := length / cnt
	if length%cnt == 0 {
		bats := make([]*BatchWithDeletes, 0, cnt)
		for i := 0; i < cnt; i++ {
			newBat := bat.Window(i*rows, rows)
			bats = append(bats, newBat)
		}
		return bats
	}
	rowArray := make([]int, 0)
	if length/cnt == 0 {
		for i := 0; i < length; i++ {
			rowArray = append(rowArray, 1)
		}
	} else {
		left := length
		for i := 0; i < cnt; i++ {
			if left >= rows && i < cnt-1 {
				rowArray = append(rowArray, rows)
			} else {
				rowArray = append(rowArray, left)
			}
			left -= rows
		}
	}
	start := 0
	bats := make([]*BatchWithDeletes, 0, cnt)
	for _, row := range rowArray {
		newBat := bat.Window(start, row)
		start += row
		bats = append(bats, newBat)
	}
	return bats
}

// Append appends the rows of src, which has the same columns.
func (bat *BatchWithDeletes) Append(src *BatchWithDeletes) (err error) {
	for i, vec := range bat.Vecs {
		if err = extendVector(vec, src.Vecs[i]); err != nil {
			return
		}
	}
	return
}

// Extend appends the rows of src, which has the same columns, and closes src.
func (bat *BatchWithDeletes) Extend(src *BatchWithDeletes) {
	if len(src.Vecs) != len(bat.Vecs) {
		panic(moerr.NewInternalErrorNoCtxf("extend %d columns with %d", len(bat.Vecs), len(src.Vecs)))
	}
	if err := bat.Append(src); err != nil {
		panic(err)
	}
	src.Close()
}

// extendVector appends every row of src to dst.
func extendVector(dst, src *vector.Vector) error {
	if src.Length() == 0 {
		return nil
	}
	return dst.UnionBatch(src, 0, src.Length(), nil, dst.MPool())
}

func equalDeletes(a, b *nulls.Nulls) bool {
	if a == nil || b == nil {
		return a == b
	}
	return slices.Equal(a.ToArray(), b.ToArray())
}
