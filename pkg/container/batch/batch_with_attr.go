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
	"maps"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
)

// BatchWithAttr is a Batch that carries its column names and a delete bitmap
// over its physical rows. TAE uses it.
//
// Its users append to the vectors directly, so the row count is the vectors'
// length (Length, RowCount), not the count the embedded Batch stores. Pass the
// vectors to code that takes a *Batch in a batch with its own row count, not
// as &bat.Batch. Methods here that share a name with Batch's replace them:
// Window, CloneWindow and Split take (offset, length).
type BatchWithAttr struct {
	Batch
	// Attrs are the column names, one per vector; "" names a placeholder.
	// Give columns new names with AddVector or SetAttrs only.
	Attrs []string
	// Seqnums, when set, are the columns' sequence numbers, one per vector.
	Seqnums []uint16
	// Deletes are the deleted rows; nil is none. The batch owns it: replace
	// it with SetDeletes.
	Deletes *nulls.Nulls

	// release, when set, gives back memory the vectors reference (the
	// FileService reads behind a zero-copy load). Close calls it.
	release func()

	// attrIndex finds columns by name in a batch too wide to scan Attrs. It has
	// every name; ColumnIndex checks the position against Attrs, from which
	// callers may remove columns.
	attrIndex map[string]int
}

// maxScanAttrs is the number of columns up to which scanning Attrs is as fast
// as the map lookup, and needs no map.
const maxScanAttrs = 8

// emptyVector is the shared placeholder of AppendPlaceholder. It is read-only
// and never written to.
var emptyVector = vector.NewVec(types.T_int8.ToType(), nil)

// IsPlaceholder reports whether vec is AppendPlaceholder's.
func IsPlaceholder(vec *vector.Vector) bool {
	return vec == emptyVector
}

// NewBatchWithAttr returns a batch without columns, with room for capacity.
func NewBatchWithAttr(capacity int) *BatchWithAttr {
	return &BatchWithAttr{
		Batch: Batch{Vecs: make([]*vector.Vector, 0, capacity)},
		Attrs: make([]string, 0, capacity),
	}
}

// AddVector appends the column attr, whose name must be new.
func (bat *BatchWithAttr) AddVector(attr string, vec *vector.Vector) {
	if bat.ColumnIndex(attr) >= 0 {
		panic(moerr.NewInternalErrorNoCtxf("duplicate vector %s", attr))
	}
	bat.Attrs = append(bat.Attrs, attr)
	bat.Vecs = append(bat.Vecs, vec)
	if bat.attrIndex != nil {
		bat.attrIndex[attr] = len(bat.Attrs) - 1
	} else {
		bat.indexAttrs()
	}
}

// SetAttrs names the columns.
func (bat *BatchWithAttr) SetAttrs(attrs []string) {
	bat.Attrs = attrs
	bat.attrIndex = nil
	bat.indexAttrs()
}

func (bat *BatchWithAttr) indexAttrs() {
	if len(bat.Attrs) <= maxScanAttrs {
		return
	}
	bat.attrIndex = make(map[string]int, cap(bat.Attrs))
	for i, attr := range bat.Attrs {
		bat.attrIndex[attr] = i
	}
}

// AppendPlaceholder appends an unnamed empty column, for a batch sent to a CN.
// Its vectors are sorted by seqnum, and a dropped seqnum gets a placeholder.
func (bat *BatchWithAttr) AppendPlaceholder() {
	bat.Attrs = append(bat.Attrs, "")
	bat.Vecs = append(bat.Vecs, emptyVector)
}

// ColumnIndex returns the position of the column attr, or -1.
func (bat *BatchWithAttr) ColumnIndex(attr string) int {
	if attr == "" {
		return -1
	}
	if bat.attrIndex != nil {
		pos, ok := bat.attrIndex[attr]
		if !ok {
			return -1
		}
		if pos < len(bat.Attrs) && bat.Attrs[pos] == attr {
			return pos
		}
		// columns were removed or reordered since it was indexed
	}
	return slices.Index(bat.Attrs, attr)
}

// GetVectorByName returns the column attr; it panics if there is none.
func (bat *BatchWithAttr) GetVectorByName(attr string) *vector.Vector {
	pos := bat.ColumnIndex(attr)
	if pos < 0 {
		panic("vector " + attr + " not found")
	}
	return bat.Vecs[pos]
}

// SetRelease makes Close call release, after which the vectors' referenced
// memory is gone.
func (bat *BatchWithAttr) SetRelease(release func()) {
	bat.release = release
}

// RowCount is Length.
func (bat *BatchWithAttr) RowCount() int {
	return bat.Length()
}

// ReleaseDeletes frees bat's delete bitmap (a view only drops its reference)
// and clears it. A batch owns its Deletes: every replacement of Deletes must
// release the old one first.
func (bat *BatchWithAttr) ReleaseDeletes() {
	if bat.Deletes != nil {
		bat.Deletes.Free()
		bat.Deletes = nil
	}
}

// SetDeletes makes deletes bat's delete bitmap, releasing the old one. bat
// takes ownership of deletes.
func (bat *BatchWithAttr) SetDeletes(deletes *nulls.Nulls) {
	if bat.Deletes != deletes {
		bat.ReleaseDeletes()
	}
	bat.Deletes = deletes
}

func (bat *BatchWithAttr) ensureDeletes(size int, mp *mpool.MPool) {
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
func (bat *BatchWithAttr) RangeDelete(start, end int, mp *mpool.MPool) {
	bat.ensureDeletes(end, mp)
	bat.Deletes.AddRange(uint64(start), uint64(end))
}

// Delete deletes row i. The bitmap, if bat has none yet, is allocated from mp.
func (bat *BatchWithAttr) Delete(i int, mp *mpool.MPool) {
	bat.ensureDeletes(i, mp)
	bat.Deletes.Add(uint64(i))
}

func (bat *BatchWithAttr) HasDelete() bool {
	return !bat.Deletes.IsEmpty()
}

func (bat *BatchWithAttr) IsDeleted(i int) bool {
	return bat.Deletes.Contains(uint64(i))
}

func (bat *BatchWithAttr) DeleteCnt() int {
	if !bat.HasDelete() {
		return 0
	}
	return int(bat.Deletes.Count())
}

func (bat *BatchWithAttr) Compact() {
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

func (bat *BatchWithAttr) Length() int {
	return bat.Vecs[0].Length()
}

// ApproxSize is the data size of the vectors that are not read-only.
func (bat *BatchWithAttr) ApproxSize() int {
	size := 0
	for _, vec := range bat.Vecs {
		if !vec.IsReadOnly() {
			size += vec.Size()
		}
	}
	return size
}

// Allocated is the memory of the vectors that are not read-only.
func (bat *BatchWithAttr) Allocated() int {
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
func (bat *BatchWithAttr) WindowDeletes(offset, length int) *nulls.Nulls {
	if !bat.checkWindow(offset, length) {
		return nil
	}
	ret := new(nulls.Nulls)
	ret.InitView(bat.Deletes, offset, offset+length)
	return ret
}

// cloneWindowDeletes is WindowDeletes as a copy from mp.
func (bat *BatchWithAttr) cloneWindowDeletes(offset, length int, mp *mpool.MPool) *nulls.Nulls {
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
func (bat *BatchWithAttr) checkWindow(offset, length int) bool {
	if bat.Deletes.IsEmpty() || length <= 0 {
		return false
	}
	if offset+length > bat.Length() {
		panic(moerr.NewInternalErrorNoCtxf("out of range: %d, %d", offset, length))
	}
	return true
}

// Window returns a read-only view of rows [offset, offset+length), deletes
// included. It shares Attrs.
func (bat *BatchWithAttr) Window(offset, length int) *BatchWithAttr {
	win := new(BatchWithAttr)
	win.Attrs = bat.Attrs
	win.attrIndex = bat.attrIndex
	win.Seqnums = bat.Seqnums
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
func (bat *BatchWithAttr) CloneWindowWithPool(offset, length int, pool *vector.VectorPool) *BatchWithAttr {
	return bat.cloneWindow(offset, length, pool.GetMPool(), func(vec *vector.Vector) (*vector.Vector, error) {
		return pool.CloneWindow(vec, offset, length)
	})
}

// CloneWindow copies rows [offset, offset+length), deletes included, into mp.
func (bat *BatchWithAttr) CloneWindow(offset, length int, mp *mpool.MPool) *BatchWithAttr {
	return bat.cloneWindow(offset, length, mp, func(vec *vector.Vector) (*vector.Vector, error) {
		return vec.CloneWindow(offset, offset+length, mp)
	})
}

func (bat *BatchWithAttr) cloneWindow(
	offset, length int, mp *mpool.MPool, clone func(*vector.Vector) (*vector.Vector, error),
) *BatchWithAttr {
	cloned := new(BatchWithAttr)
	cloned.Attrs = slices.Clone(bat.Attrs)
	cloned.attrIndex = maps.Clone(bat.attrIndex)
	cloned.Seqnums = bat.Seqnums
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
func (bat *BatchWithAttr) Close() {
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

func (bat *BatchWithAttr) CleanOnlyData() {
	bat.ReleaseDeletes()
	for i := range bat.Vecs {
		bat.Vecs[i].CleanOnlyData()
	}
}

func (bat *BatchWithAttr) Equals(o *BatchWithAttr) bool {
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
		if bat.Attrs[i] != o.Attrs[i] {
			return false
		}
		if !bat.Vecs[i].Equal(o.Vecs[i]) {
			return false
		}
	}
	return true
}

func (bat *BatchWithAttr) Split(cnt int) []*BatchWithAttr {
	if cnt == 1 {
		return []*BatchWithAttr{bat}
	}
	length := bat.Length()
	rows := length / cnt
	if length%cnt == 0 {
		bats := make([]*BatchWithAttr, 0, cnt)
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
	bats := make([]*BatchWithAttr, 0, cnt)
	for _, row := range rowArray {
		newBat := bat.Window(start, row)
		start += row
		bats = append(bats, newBat)
	}
	return bats
}

// Append appends the columns of src by position.
func (bat *BatchWithAttr) Append(src *BatchWithAttr) (err error) {
	for i, vec := range bat.Vecs {
		if err = extendVector(vec, src.Vecs[i]); err != nil {
			return
		}
	}
	return
}

// Extend appends the columns of src to those of the same name, and closes src.
func (bat *BatchWithAttr) Extend(src *BatchWithAttr) {
	for i, vec := range bat.Vecs {
		idx := i
		if i >= len(src.Attrs) || src.Attrs[i] != bat.Attrs[i] || bat.Attrs[i] == "" {
			idx = src.ColumnIndex(bat.Attrs[i])
		}
		if idx >= 0 {
			if err := extendVector(vec, src.Vecs[idx]); err != nil {
				panic(err)
			}
		}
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
