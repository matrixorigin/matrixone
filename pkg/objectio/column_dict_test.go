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

package objectio

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/stretchr/testify/require"
)

const dictTestRows = 8192

func newDictTestPool(t *testing.T) *mpool.MPool {
	mp := mpool.MustNewZero()
	t.Cleanup(func() { defer mpool.DeleteMPool(mp); require.Zero(t, mp.CurrNB()) })
	return mp
}

// newDictTestColumn returns a column of rows rows with ndv distinct values,
// every 13th row NULL. ndv 0 makes every row distinct.
func newDictTestColumn(t *testing.T, mp *mpool.MPool, oid types.T, ndv int) *vector.Vector {
	vec := vector.NewVec(oid.ToType(), mp)
	t.Cleanup(func() { vec.Free(mp) })
	for i := 0; i < dictTestRows; i++ {
		k := i
		if ndv > 0 {
			k = i % ndv
		}
		isNull := i%13 == 0
		switch oid {
		case types.T_int64:
			require.NoError(t, vector.AppendFixed(vec, int64(k*7-50), isNull, mp))
		default:
			value := fmt.Sprintf("DELIVER IN PERSON %02d", k)
			if k%3 == 0 {
				value = fmt.Sprintf("NONE %d", k)
			}
			require.NoError(t, vector.AppendBytes(vec, []byte(value), isNull, mp))
		}
	}
	return vec
}

// dictCacheData runs the DICT constructor over src as it is stored with algo.
func dictCacheData(t *testing.T, src *vector.Vector, algo uint8) fscache.Data {
	encoded := encodeTestColumn(t, src)
	input := encoded
	if algo == compress.Lz4 {
		input = compressTestColumn(t, encoded)
	}
	size := int64(len(encoded))
	fallback := columnCacheConstructorFactory(size, algo)
	construct := dictColumnConstructor(fallback, size, algo)
	require.NotEqual(t, fallback.Format, construct.Format)
	require.NotNil(t, construct.Validate)
	data, err := construct.Decode(t.Context(), nil, input, fileservice.DefaultCacheDataAllocator())
	require.NoError(t, err)
	t.Cleanup(data.Release)
	return data
}

func requireSameDictColumn(t *testing.T, want, got *vector.Vector) {
	t.Helper()
	require.Equal(t, want.Length(), got.Length())
	for i := 0; i < want.Length(); i++ {
		require.Equal(t, want.IsNull(uint64(i)), got.IsNull(uint64(i)), "row %d", i)
		if want.IsNull(uint64(i)) {
			continue
		}
		require.Equal(t, want.GetRawBytesAt(i), got.GetRawBytesAt(i), "row %d", i)
	}
}

func TestDictColumnConstructor(t *testing.T) {
	mp := newDictTestPool(t)
	for _, oid := range []types.T{types.T_char, types.T_int64} {
		for _, algo := range []uint8{compress.None, compress.Lz4} {
			t.Run(fmt.Sprintf("%s/%d", oid, algo), func(t *testing.T) {
				src := newDictTestColumn(t, mp, oid, 7)
				data := dictCacheData(t, src, algo)
				require.True(t, isValidatedVectorCacheData(data))
				// The constructor trusts its own encoding; a full validation
				// of the same bytes must agree.
				plain := fileservice.NewBytes(data.Bytes())
				defer plain.Release()
				_, err := validateVectorCacheData(plain)
				require.NoError(t, err)
				require.Less(t, data.Size(), int64(len(encodeTestColumn(t, src)))/4)

				var bound vector.Vector
				require.NoError(t, bindCachedVectorForScope(&bound, data))
				defer bound.Free(nil)
				require.True(t, bound.IsDict())
				require.Equal(t, 7, bound.DictLen())
				requireSameDictColumn(t, src, &bound)
			})
		}
	}

	// Too many distinct values: the fallback constructor's FLAT column.
	src := newDictTestColumn(t, mp, types.T_char, 0)
	data := dictCacheData(t, src, compress.Lz4)
	var bound vector.Vector
	require.NoError(t, bindCachedVectorForScope(&bound, data))
	defer bound.Free(nil)
	require.False(t, bound.IsDict())
	requireSameDictColumn(t, src, &bound)
}

func TestDictColumnBindersChargeTheirPool(t *testing.T) {
	mp := newDictTestPool(t)
	src := newDictTestColumn(t, mp, types.T_int64, 11)
	data := dictCacheData(t, src, compress.Lz4)
	inUse := mp.CurrNB()

	// Without a pool a DICT column cannot be bound for raw reads.
	_, err := DecodeCached(data, nil)
	require.Error(t, err)
	var noPool vector.Vector
	require.Error(t, MustVectorToCached(&noPool, data, nil))
	noPool.Free(nil)

	obj, err := DecodeCached(data, mp)
	require.NoError(t, err)
	vec := obj.(*vector.Vector)
	require.True(t, vec.IsDict())
	require.True(t, vec.IsReadOnly())
	require.Equal(t, inUse, mp.CurrNB())
	requireSameDictColumn(t, src, vec)
	// A raw read flattens, charged to mp.
	values := vector.MustFixedColNoTypeCheck[int64](vec)
	require.Len(t, values, dictTestRows)
	require.False(t, vec.IsDict())
	require.False(t, vec.IsReadOnly())
	require.Greater(t, mp.CurrNB(), inUse)
	requireSameDictColumn(t, src, vec)
	vec.Free(mp)
	require.Equal(t, inUse, mp.CurrNB())

	// Unflattened, Free only drops the cache references.
	var bound vector.Vector
	require.NoError(t, MustVectorToCached(&bound, data, mp))
	require.True(t, bound.IsDict())
	bound.Free(mp)
	require.Equal(t, inUse, mp.CurrNB())
}

// The readonly copy for consumers of DICT vectors keeps a coded entry coded,
// owned by the destination's pool and reusing its buffers, and copies any
// other entry as the plain readonly copy does.
func TestDictColumnReadonlyCopyKeepsCodes(t *testing.T) {
	mp := newDictTestPool(t)
	for _, oid := range []types.T{types.T_char, types.T_int64} {
		t.Run(oid.String(), func(t *testing.T) {
			src := newDictTestColumn(t, mp, oid, 9)
			data := dictCacheData(t, src, compress.Lz4)
			dst := vector.NewVec(*src.GetType(), mp)
			defer dst.Free(mp)
			for range 2 { // the second copy reuses the first one's buffers
				dst.CleanOnlyData()
				require.NoError(t, CopyCachedVectorAllReadonlyDict(dst, data, mp))
				require.True(t, dst.IsDict())
				require.False(t, dst.IsReadOnly())
				require.Equal(t, 9, dst.DictLen())
				requireSameDictColumn(t, src, dst)
			}
			require.Error(t, CopyCachedVectorAllReadonlyDict(dst, data, mp), "the destination holds rows")

			// The copy is the destination's own: flattening it leaves the
			// cache entry coded.
			require.NoError(t, dst.Flatten())
			requireSameDictColumn(t, src, dst)
			var bound vector.Vector
			require.NoError(t, bindCachedVectorForScope(&bound, data))
			defer bound.Free(nil)
			require.True(t, bound.IsDict())
		})
	}
	// An entry with too many values is FLAT and copied flat.
	src := newDictTestColumn(t, mp, types.T_char, 0)
	data := dictCacheData(t, src, compress.None)
	dst := vector.NewVec(*src.GetType(), mp)
	defer dst.Free(mp)
	require.NoError(t, CopyCachedVectorAllReadonlyDict(dst, data, mp))
	require.False(t, dst.IsDict())
	requireSameDictColumn(t, src, dst)
}

func TestDictColumnCopiesExpand(t *testing.T) {
	mp := newDictTestPool(t)
	src := newDictTestColumn(t, mp, types.T_char, 5)
	data := dictCacheData(t, src, compress.None)

	dst := vector.NewVec(*src.GetType(), mp)
	defer dst.Free(mp)
	require.NoError(t, CopyCachedVectorAll(dst, data, mp))
	require.False(t, dst.IsDict())
	requireSameDictColumn(t, src, dst)

	sels := []int64{0, 1, 13, 4000, dictTestRows - 1}
	dst.CleanOnlyData()
	require.NoError(t, CopyCachedVectorRows(dst, data, sels, mp))
	want, err := src.CloneWindow(0, 0, mp)
	require.NoError(t, err)
	defer want.Free(mp)
	require.NoError(t, want.Union(src, sels, mp))
	requireSameDictColumn(t, want, dst)

	dst.CleanOnlyData()
	require.NoError(t, CopyCachedVectorMask(dst, data, rowsMask(t, sels), mp))
	requireSameDictColumn(t, want, dst)

	window, err := MaterializeCachedVectorWindow(data, 100, 300, mp)
	require.NoError(t, err)
	defer window.Free(mp)
	require.False(t, window.IsDict())
	wantWindow, err := src.CloneWindow(100, 400, mp)
	require.NoError(t, err)
	defer wantWindow.Free(mp)
	requireSameDictColumn(t, wantWindow, window)
}

func TestDictColumnBorrowIsChargedToTheBorrower(t *testing.T) {
	mp := newDictTestPool(t)
	src := newDictTestColumn(t, mp, types.T_char, 9)
	data := dictCacheData(t, src, compress.Lz4)

	var pins CachePins
	defer pins.Release()
	inUse := mp.CurrNB()
	dst := vector.NewVec(*src.GetType(), mp)
	borrowed, err := TryBorrowCachedVector(dst, data, mp, &pins)
	require.NoError(t, err)
	require.True(t, borrowed)
	require.Equal(t, 1, pins.Len())
	require.True(t, dst.IsDict())
	require.True(t, dst.IsReadOnly())
	requireSameDictColumn(t, src, dst)

	// The borrower's flatten is its own, in mp; the cache entry is untouched.
	before := data.Bytes()
	_, _ = vector.MustVarlenaRawData(dst)
	require.False(t, dst.IsDict())
	require.Same(t, mp, dst.MPool())
	requireSameDictColumn(t, src, dst)
	require.Equal(t, before, data.Bytes())
	dst.Free(mp)
	require.Equal(t, inUse, mp.CurrNB())
}

func TestDictColumnScopeAndExactScan(t *testing.T) {
	mp := newDictTestPool(t)
	typ := types.T_int64.ToType()
	src := newDictTestColumn(t, mp, types.T_int64, 50)
	data := dictCacheData(t, src, compress.Lz4)
	entries := []fileservice.IOEntry{{CachedData: data}}

	var scope CachedColumnScope
	output := vector.NewVec(typ, mp)
	defer output.Free(mp)
	inUse := mp.CurrNB()
	require.NoError(t, scope.With(entries, []*vector.Vector{output}, mp, func(inputs []*vector.Vector, marked []bool) error {
		require.True(t, marked[0])
		require.True(t, inputs[0].IsDict())
		// A raw read inside the scope is charged to mp and freed by the scope.
		require.Len(t, vector.MustFixedColNoTypeCheck[int64](inputs[0]), dictTestRows)
		return nil
	}))
	require.Equal(t, inUse, mp.CurrNB())

	flatEntry := exactEntry(t, src)
	for _, op := range []ExactScanOp{ExactScanEQ, ExactScanNE, ExactScanLT, ExactScanLE, ExactScanGT, ExactScanGE} {
		for _, bound := range []int64{-60, -50, 13, 99, 500} {
			predicates := []ExactScanPredicate{{Column: 0, Type: typ, Op: op, Value: uint64(bound)}}
			run := func(entry fileservice.IOEntry) *vector.Vector {
				state := NewExactScanState(NewExactScanFilter(predicates))
				defer state.Close()
				dst := vector.NewVec(typ, mp)
				stats, err := MaterializeExactScan(t.Context(), []fileservice.IOEntry{entry}, []types.Type{typ}, []*vector.Vector{dst}, rowsMask(t, []int64{0, 1, 2, 26, 27, 5000, dictTestRows - 1}), state, nil, mp)
				require.NoError(t, err)
				require.True(t, stats.Applied)
				return dst
			}
			want, got := run(flatEntry), run(entries[0])
			require.Equal(t, vector.MustFixedColNoTypeCheck[int64](want), vector.MustFixedColNoTypeCheck[int64](got), "op %d bound %d", op, bound)
			want.Free(mp)
			got.Free(mp)
		}
	}
}

// writeDictTestObject writes cols as one block of a data object, or of a
// checkpoint object when special, and returns its name and data meta.
func writeDictTestObject(t *testing.T, fs fileservice.FileService, mp *mpool.MPool, special bool, cols ...*vector.Vector) (string, ObjectDataMeta, ObjectStats) {
	ctx := context.Background()
	bat := batch.NewWithSize(len(cols))
	copy(bat.Vecs, cols)
	bat.SetRowCount(cols[0].Length())
	var w *objectWriterV1
	var err error
	if special {
		w, err = NewObjectWriterSpecial(WriterCheckpoint, "dict-test-ckp.blk", fs)
	} else {
		if w, err = NewObjectWriter(BuildObjectName(NewSegmentid(), 0), fs, 0, []uint16{0, 1, 2}, nil); err == nil {
			w.SetDictColumns()
		}
	}
	require.NoError(t, err)
	_, err = w.Write(bat)
	require.NoError(t, err)
	if !special {
		// A second block and object-level column metas, as BlockWriter
		// writes them, so the object-level sizes sum over blocks.
		_, err = w.Write(bat)
		require.NoError(t, err)
		metas := make([]ColumnMeta, len(cols))
		for i := range metas {
			metas[i] = BuildObjectColumnMeta()
		}
		w.WriteObjectMeta(ctx, uint32(2*cols[0].Length()), metas)
	}
	_, err = w.WriteEnd(ctx)
	require.NoError(t, err)
	stats := w.GetObjectStats()
	reader, err := NewObjectReaderWithStr(w.fileName, fs)
	require.NoError(t, err)
	ext := stats.Extent()
	reader.CacheMetaExtent(&ext)
	meta, err := reader.ReadMeta(ctx, mp)
	require.NoError(t, err)
	data, ok := meta.DataMeta()
	require.True(t, ok)
	return w.fileName, data, stats
}

func plainColumnSize(t *testing.T, vec *vector.Vector) uint32 {
	n, err := vec.MarshalBinarySize()
	require.NoError(t, err)
	return uint32(IOEntryHeaderSize + n)
}

// Data objects store a column whose values allow it dictionary-coded, and
// every reader gets its values back: cache binders as DICT charged to their
// pool, pool-less decoders in plain form. Checkpoint objects and columns with
// many values stay plain, and the object's original sizes, of the object and
// of each column, stay the plain ones.
func TestDictColumnWrittenToDisk(t *testing.T) {
	ctx := context.Background()
	mp := newDictTestPool(t)
	fs, err := fileservice.NewMemoryFS(defines.LocalFileServiceName, fileservice.DisabledCacheConfig, nil)
	require.NoError(t, err)
	cols := []*vector.Vector{
		newDictTestColumn(t, mp, types.T_int64, 7),
		newDictTestColumn(t, mp, types.T_char, 11),
		newDictTestColumn(t, mp, types.T_int64, 0),
	}
	wantDict := []bool{true, true, false}
	typs := []types.Type{*cols[0].GetType(), *cols[1].GetType(), *cols[2].GetType()}
	seqnums := []uint16{0, 1, 2}

	name, meta, stats := writeDictTestObject(t, fs, mp, false, cols...)
	block := meta.GetBlockMeta(0)
	var plainTotal, writtenTotal uint32
	for i, col := range cols {
		plain := plainColumnSize(t, col)
		written := block.ColumnMeta(uint16(i)).Location().OriginSize()
		plainTotal += plain
		writtenTotal += written
		require.Equal(t, wantDict[i], written < plain, "column %d", i)
		require.Equal(t, wantDict[i], writtenAsDict(block.ColumnMeta(uint16(i)), typs[i], col.Length()), "column %d", i)
		// The object-level size, which statistics and the planner read, is
		// the plain size whatever the stored form.
		require.Equal(t, 2*plain, meta.MustGetColumn(uint16(i)).Location().OriginSize(), "column %d", i)
	}
	require.Less(t, writtenTotal, plainTotal)
	require.GreaterOrEqual(t, stats.OriginSize(), 2*plainTotal)

	// Cache binders.
	ioVec, err := ReadOneBlock(ctx, &meta, name, 0, seqnums, typs, mp, fs, fileservice.Policy(0))
	require.NoError(t, err)
	for i, col := range cols {
		obj, err := DecodeCached(ioVec.Entries[i].CachedData, mp)
		require.NoError(t, err)
		vec := obj.(*vector.Vector)
		require.Equal(t, wantDict[i], vec.IsDict(), "column %d", i)
		require.Equal(t, int64(len(ioVec.Entries[i].CachedData.Bytes())), ioVec.Entries[i].CachedDataSize)
		requireSameDictColumn(t, col, vec)
		vec.Free(mp)
	}
	ReleaseIOVector(&ioVec)

	// Pool-less decoders.
	bat, err := ReadOneBlockAllColumns(ctx, &meta, name, 0, seqnums, fileservice.SkipAllCache, fs)
	require.NoError(t, err)
	for i, col := range cols {
		require.False(t, bat.Vecs[i].IsDict())
		require.Nil(t, bat.Vecs[i].MPool())
		requireSameDictColumn(t, col, bat.Vecs[i])
	}

	// A window whose budget is smaller than a column: the streaming reader,
	// which needs a spill and reads only plain columns, is not used for DICT
	// columns.
	win, err := ReadOneBlockAllColumnsWindow(ctx, &meta, name, 0, seqnums[:2], 100, 50,
		fileservice.SkipAllCache, fs, mp, 1, nil)
	require.NoError(t, err)
	for i, col := range cols[:2] {
		want, err := col.Window(100, 150)
		require.NoError(t, err)
		requireSameDictColumn(t, want, win.Vecs[i])
	}
	win.Clean(mp)

	// Checkpoint objects stay plain.
	_, ckpMeta, _ := writeDictTestObject(t, fs, mp, true, cols...)
	for i, col := range cols {
		require.Equal(t, plainColumnSize(t, col), ckpMeta.GetBlockMeta(0).ColumnMeta(uint16(i)).Location().OriginSize())
	}
}

// Long strings can make a dictionary larger than the plain column; such a
// column is written plain, so that readers can tell the forms apart by size.
func TestDictColumnLargerThanPlainIsWrittenPlain(t *testing.T) {
	mp := newDictTestPool(t)
	vec := vector.NewVec(types.T_varchar.ToType(), mp)
	t.Cleanup(func() { vec.Free(mp) })
	// 300 rows, 5 values of 4 KB: the dictionary holds 20 KB, the plain
	// column 300 descriptors plus the same 20 KB.
	for i := 0; i < 300; i++ {
		require.NoError(t, vector.AppendBytes(vec, bytes.Repeat([]byte{byte('a' + i%5)}, 4096), false, mp))
	}
	dict, err := encodeDictForWrite(vec)
	require.NoError(t, err)
	if dict != nil {
		n, err := dict.MarshalBinarySize()
		require.NoError(t, err)
		require.Less(t, IOEntryHeaderSize+n, vec.Length()*vec.GetType().TypeSize())
		dict.Free(dictEncodeMP)
	}
	// 60 rows of 2 distinct 4 KB values: plain is 60 * 24 bytes of
	// descriptors over an area the dictionary must also hold.
	short := vector.NewVec(types.T_varchar.ToType(), mp)
	t.Cleanup(func() { short.Free(mp) })
	for i := 0; i < 60; i++ {
		require.NoError(t, vector.AppendBytes(short, bytes.Repeat([]byte{byte('a' + i%2)}, 4096), false, mp))
	}
	dict, err = encodeDictForWrite(short)
	require.NoError(t, err)
	require.Nil(t, dict)
}

func TestCloneCachedVectorDict(t *testing.T) {
	mp := newDictTestPool(t)
	pool := vector.NewVectorPool(t.Name(), 4, vector.WithMPool(mp))
	defer pool.Close()
	for _, oid := range []types.T{types.T_int64, types.T_varchar} {
		src := newDictTestColumn(t, mp, oid, 7)
		data := dictCacheData(t, src, compress.Lz4)
		var view vector.Vector
		require.NoError(t, bindCachedVectorForScope(&view, data))
		require.True(t, view.IsDict())
		cloned, err := CloneCachedVector(data, pool)
		require.NoError(t, err)
		require.False(t, cloned.IsDict())
		requireSameDictColumn(t, src, cloned)
		cloned.GetNulls().Del(0)
		require.True(t, view.IsNull(0))
		vector.ReleaseVector(cloned)
		view.Free(nil)
	}
}
