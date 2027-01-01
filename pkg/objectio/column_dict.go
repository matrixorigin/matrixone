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

package objectio

import (
	"context"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

// A column block whose object says it has few distinct values is kept in the
// memory cache dictionary-coded (vector class DICT): one byte per row plus the
// distinct values, instead of the decoded column. See docs/sql/dict-vector.md.
//
// DICT-capable constructors have their own cache identity: they may
// produce DICT or fall back to the ordinary column encoding. Readers of a
// DICT-capable entry must accept either form. Readers that bind cache data
// without copying it charge a flatten to a pool of theirs (ChargeFlattenTo)
// and free what they bound with that pool.

// dictEncodeMP holds the encoder's codes and dictionary until they are
// written into a cache entry or an object, and pays for expanding DICT
// columns for readers that have no pool of their own (DictPool).
var dictEncodeMP = mpool.MustNew("objectio-dict-encode")

// DictPool is the pool to bind cached DICT columns against for a reader that
// has none of its own: what it flattens is charged here until it frees the
// vector with this pool.
func DictPool() *mpool.MPool { return dictEncodeMP }

// dictColumnCandidate reports whether the column at seqnum of a block of
// object meta should be tried in DICT form. The object's NDV is an estimate
// for the whole object; a block has at most as many distinct values, and the
// encoder still checks the block's own values.
func dictColumnCandidate(meta *ObjectDataMeta, block BlockObject, seqnum uint16, col ColumnMeta) bool {
	if meta == nil || seqnum >= SEQNUM_UPPER {
		return false
	}
	ndv := meta.MustGetColumn(seqnum).Ndv()
	if ndv == 0 || int64(ndv) > int64(vector.DictEntryLimit(int(block.GetRows()))) {
		return false
	}
	return dictStorageEligible(types.T(col.DataType()).ToType())
}

// writtenAsDict reports whether the column of a block of rows rows was
// written dictionary-coded: its encoding is smaller than any plain encoding of
// that many values of typ.
func writtenAsDict(col ColumnMeta, typ types.Type, rows int) bool {
	return dictStorageEligible(typ) &&
		int64(col.Location().OriginSize()) < int64(rows)*int64(typ.TypeSize())
}

// dictStorageEligible reports whether columns of typ may be stored, on disk
// or in the memory cache, dictionary-coded.
func dictStorageEligible(typ types.Type) bool {
	switch typ.Oid {
	case types.T_TS, types.T_Rowid, types.T_Blockid, types.T_json:
		// System columns, whose readers take raw slices, and JSON, which is
		// never borrowed from the cache.
		return false
	default:
		if typ.Oid.IsArrayRelate() {
			return false
		}
		return vector.DictTypeEligible(typ)
	}
}

// encodeDictForWrite returns vec dictionary-coded, in dictEncodeMP, when its
// values allow it, and nil otherwise. The caller frees it with dictEncodeMP.
// The written column must be smaller than any plain encoding of its rows,
// which is how readers tell the two apart (writtenAsDict); long strings can
// make a dictionary larger than that, and such a column is written plain.
func encodeDictForWrite(vec *vector.Vector) (*vector.Vector, error) {
	typ := *vec.GetType()
	if vec.IsConst() || vec.IsDict() || !dictStorageEligible(typ) {
		return nil, nil
	}
	dict := vector.NewVec(typ, dictEncodeMP)
	ok, err := vector.EncodeDict(dict, vec, dictEncodeMP)
	if err == nil && ok {
		var n int
		if n, err = dict.MarshalBinarySize(); err == nil &&
			int64(IOEntryHeaderSize+n) < int64(vec.Length())*int64(typ.TypeSize()) {
			return dict, nil
		}
	}
	dict.Free(dictEncodeMP)
	return nil, err
}

// decodeFlat decodes an object column into a vector over buf, with no pool,
// as Decode does, and expands a DICT column into its plain form: a reader
// without a pool reads the result as raw slices.
func decodeFlat(buf []byte) (any, error) {
	obj, err := decode(buf, false)
	if err != nil {
		return nil, err
	}
	vec, ok := obj.(*vector.Vector)
	if !ok || !vec.IsDict() {
		return obj, nil
	}
	// Dup expands the dictionary; the plain copy is marshaled into Go memory
	// so that the result, like any decoded vector here, has no pool.
	expanded, err := vec.Dup(dictEncodeMP)
	if err != nil {
		return nil, err
	}
	flat, err := expanded.MarshalBinary()
	expanded.Free(dictEncodeMP)
	if err != nil {
		return nil, err
	}
	out := vector.NewVec(types.Type{}, nil)
	if err = out.UnmarshalBinary(flat); err != nil {
		return nil, err
	}
	return out, nil
}

// dictCachedDataSize is what the cache should expect a DICT entry for the
// column of block to take, given the object's NDV: admission and fill
// decisions read IOEntry.CachedDataSize before the entry exists, and the
// decoded FLAT size would overstate a DICT entry many times. The entry itself
// is charged at its real size when it is cached.
func dictCachedDataSize(meta *ObjectDataMeta, block BlockObject, seqnum uint16, col ColumnMeta) int64 {
	typ := types.T(col.DataType()).ToType()
	rows := int(block.GetRows())
	if writtenAsDict(col, typ, rows) {
		// Cached at exactly its written size.
		return int64(col.Location().OriginSize())
	}
	ndv := int(meta.MustGetColumn(seqnum).Ndv())
	return int64(IOEntryHeaderSize + vector.DictMarshalSizeEstimate(typ, rows, ndv, col.NullCnt() > 0))
}

// dictColumnConstructor builds a DICT cache entry for a column block when the
// block's values allow it, and otherwise what fallback builds.
func dictColumnConstructor(fallback CacheConstructor, size int64, algo uint8) CacheConstructor {
	if algo != compress.None && algo != compress.Lz4 {
		return fallback
	}
	// Dictionary encoding can change the bytes of a decoded column. Keep
	// its identity distinct from the fallback, and preserve its validator
	// for remote cache reads. An unnamed fallback stays uncacheable.
	format := fallback.Format
	if format != "" {
		format += "/dict"
	}
	return CacheConstructor{Format: format, Validate: fallback.Validate, Decode: func(
		ctx context.Context,
		reader io.Reader,
		data []byte,
		allocator fileservice.CacheDataAllocator,
	) (fscache.Data, error) {
		if len(data) == 0 {
			var err error
			if data, err = io.ReadAll(reader); err != nil {
				return nil, err
			}
		}
		cacheData, err := constructDictCacheData(ctx, data, allocator, size, algo)
		if err != nil || cacheData != nil {
			return cacheData, err
		}
		return fallback.Decode(ctx, nil, data, allocator)
	}}
}

// constructDictCacheData returns nil, nil when the column is not encoded.
func constructDictCacheData(
	ctx context.Context,
	data []byte,
	allocator fileservice.CacheDataAllocator,
	size int64,
	algo uint8,
) (fscache.Data, error) {
	raw := data
	if algo == compress.Lz4 {
		scratch, err := getSplitColumnScratch(int(size))
		if err != nil {
			return nil, err
		}
		defer putSplitColumnScratch(scratch)
		if raw, err = compress.Decompress(data, scratch.buf, compress.Lz4); err != nil {
			return nil, err
		}
	}
	if len(raw) < IOEntryHeaderSize {
		return nil, nil
	}
	header := DecodeIOEntryHeader(raw)
	if header.Type != IOET_ColData || header.Version != IOET_ColumnData_V2 {
		return nil, nil
	}
	var src vector.Vector
	if err := src.UnmarshalBinary(raw[IOEntryHeaderSize:]); err != nil {
		return nil, err
	}
	if src.IsDict() {
		// Written dictionary-coded: cached as it is, without encoding.
		cacheData := allocator.AllocateCacheDataWithHint(ctx, len(raw), malloc.NoClear)
		copy(cacheData.Bytes(), raw)
		return &validatedVectorCacheData{data: cacheData}, nil
	}
	dst := vector.NewVec(*src.GetType(), dictEncodeMP)
	defer dst.Free(dictEncodeMP)
	if ok, err := vector.EncodeDict(dst, &src, dictEncodeMP); err != nil || !ok {
		return nil, err
	}
	n, err := dst.MarshalBinarySize()
	if err != nil {
		return nil, err
	}
	cacheData := allocator.AllocateCacheDataWithHint(ctx, IOEntryHeaderSize+n, malloc.NoClear)
	buf := cacheData.Bytes()
	copy(buf, raw[:IOEntryHeaderSize])
	w := fixedWriter{buf: buf[IOEntryHeaderSize:]}
	if err = dst.MarshalBinaryTo(&w); err == nil && w.n != n {
		err = moerr.NewInternalErrorNoCtxf("DICT column marshaled %d bytes, expected %d", w.n, n)
	}
	if err != nil {
		cacheData.Release()
		return nil, err
	}
	// src passed full validation above and the DICT bytes are the encoder's
	// own, so the entry is marked validated without decoding it again.
	return &validatedVectorCacheData{data: cacheData}, nil
}

// fixedWriter writes into a buffer of known size.
type fixedWriter struct {
	buf []byte
	n   int
}

func (w *fixedWriter) Write(p []byte) (int, error) {
	if len(p) > len(w.buf)-w.n {
		return 0, io.ErrShortWrite
	}
	w.n += copy(w.buf[w.n:], p)
	return len(p), nil
}

// chargeCachedDict makes a DICT vector bound to cache data without a pool a
// borrowed one charged to mp; see vector.ChargeFlattenTo. Without mp a DICT
// vector cannot be read as raw slices, so it is refused.
func chargeCachedDict(vec *vector.Vector, mp *mpool.MPool) error {
	if !vec.IsDict() || !vec.IsReadOnly() || vec.MPool() != nil {
		return nil
	}
	if mp == nil {
		return moerr.NewInternalErrorNoCtx("dictionary-coded cache column needs a pool to bind")
	}
	vec.ChargeFlattenTo(mp)
	return nil
}
