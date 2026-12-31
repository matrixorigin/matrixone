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

package objectio

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/compress"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

var eventVectorDestinationNotEmpty = logutil.Event{
	Name:    "objectio.vector.destination-not-empty",
	Message: "ObjectIO destination vector must be readonly or empty",
}

type CacheConstructor = fileservice.CacheDataConstructor
type CacheConstructorFactory = func(size int64, algo uint8) CacheConstructor

// NewColumnReadEntry prepares a physical column read with ObjectIO's cache validator.
func NewColumnReadEntry(ext Extent) fileservice.IOEntry {
	return newColumnIOEntry(ext, columnCacheConstructorFactory)
}

func newColumnIOEntry(ext Extent, factory CacheConstructorFactory) fileservice.IOEntry {
	return fileservice.IOEntry{
		Offset:         int64(ext.Offset()),
		Size:           int64(ext.Length()),
		CachedDataSize: int64(ext.OriginSize()),
		ToCacheData:    factory(int64(ext.OriginSize()), ext.Alg()),
	}
}

// validatedVectorCacheData owns bytes that passed the full V2 vector validator
// after decompression. The backing Data is deliberately not embedded or
// exposed: every consumer receives an independent snapshot, so a decoded
// Vector cannot mutate the sealed representation retained by the cache.
type validatedVectorCacheData struct {
	data fscache.Data
}

var _ fscache.Data = (*validatedVectorCacheData)(nil)
var _ fscache.DataOwnership = (*validatedVectorCacheData)(nil)
var _ fscache.DataCacheReservation = (*validatedVectorCacheData)(nil)
var _ fscache.DataCacheAdmission = (*validatedVectorCacheData)(nil)

func (d *validatedVectorCacheData) Bytes() []byte {
	return d.validatedVectorSnapshot()
}

func (d *validatedVectorCacheData) Size() int64 {
	return int64(len(d.data.Bytes()))
}

func (d *validatedVectorCacheData) Capacity() int64 {
	return d.data.Capacity()
}

func (d *validatedVectorCacheData) Slice(length int) fscache.Data {
	buf := d.data.Bytes()
	if length == len(buf) {
		return d
	}
	// A changed range gets independent storage and no validation capability.
	// In particular, do not call Data.Slice: fileservice.Bytes slices in place,
	// which would mutate this sealed owner and every existing alias.
	return fileservice.NewBytes(bytes.Clone(buf[:length]))
}

func (d *validatedVectorCacheData) Retain() {
	d.data.Retain()
}

func (d *validatedVectorCacheData) Release() {
	d.data.Release()
}

func (d *validatedVectorCacheData) CacheReservationBytes() int64 {
	if reserved, ok := d.data.(fscache.DataCacheReservation); ok {
		return reserved.CacheReservationBytes()
	}
	return 0
}

func (d *validatedVectorCacheData) ClaimCacheReservation() int64 {
	if reserved, ok := d.data.(fscache.DataCacheReservation); ok {
		return reserved.ClaimCacheReservation()
	}
	return 0
}

func (d *validatedVectorCacheData) CacheAdmissionAllowed(owner *fscache.DataOwner) bool {
	if admission, ok := d.data.(fscache.DataCacheAdmission); ok {
		return admission.CacheAdmissionAllowed(owner)
	}
	return true
}

func (d *validatedVectorCacheData) CacheDataOwner() *fscache.DataOwner {
	if owned, ok := d.data.(fscache.DataOwnership); ok {
		return owned.CacheDataOwner()
	}
	return nil
}

func (d *validatedVectorCacheData) RehomeCacheData(copyData func([]byte) fscache.Data) fscache.Data {
	return &validatedVectorCacheData{data: copyData(d.data.Bytes())}
}

func (d *validatedVectorCacheData) validatedVectorSnapshot() []byte {
	return bytes.Clone(d.data.Bytes())
}

// validatedVectorBackingForScope may only be consumed synchronously by an
// ObjectIO operation that returns owned data or scalar/row-offset results. The
// returned slice, and any plain Vector bound to it, must never escape. The
// retained read-only API below may publish leased headers only after
// acquiring the cache owner and admitting its full physical pin.
func (d *validatedVectorCacheData) validatedVectorBackingForScope() []byte {
	return d.data.Bytes()
}

type validatedVectorCacheDataMarker interface {
	validatedVectorSnapshot() []byte
	validatedVectorBackingForScope() []byte
}

func isValidatedVectorCacheData(data fscache.Data) bool {
	if _, _, _, validated, ok := splitColumn(data); ok {
		return validated
	}
	_, ok := data.(validatedVectorCacheDataMarker)
	return ok
}

func vectorCacheDataBytes(data fscache.Data) (buf []byte, trusted bool) {
	if _, _, _, validated, ok := splitColumn(data); ok {
		// A copy: a validated varlen consumer gets an independent snapshot.
		return data.Bytes(), validated
	}
	if marked, ok := data.(validatedVectorCacheDataMarker); ok {
		return marked.validatedVectorSnapshot(), true
	}
	return data.Bytes(), false
}

// use this to replace all other constructors
func constructorFactory(size int64, algo uint8) CacheConstructor {
	format := "objectio/lz4"
	if algo == compress.None {
		// The logical bytes stay raw, but native split-column backing
		// must still be constructed when it saves cache capacity.
		format = fileservice.CacheOriginalData.Format
	}
	if algo == compress.Lz4Chunked {
		format = "objectio/lz4-chunked"
	}
	return CacheConstructor{Format: format, Decode: func(ctx context.Context, reader io.Reader, data []byte, allocator fileservice.CacheDataAllocator) (fscache.Data, error) {
		return constructCacheData(ctx, reader, data, allocator, size, algo)
	}}
}

func constructCacheData(ctx context.Context, reader io.Reader, data []byte, allocator fileservice.CacheDataAllocator, size int64, algo uint8) (cacheData fscache.Data, err error) {
	if len(data) == 0 {
		data, err = io.ReadAll(reader)
		if err != nil {
			return
		}
	}
	if algo == compress.Lz4Chunked {
		return decodeChunkedColumn(ctx, data, allocator)
	}

	// no compress
	if algo == compress.None {
		return toColumnCacheData(ctx, data, allocator), nil
	}

	// lz4 compress
	if splitColumnWorthTrying(int(size), allocator) {
		scratch, err := getSplitColumnScratch(int(size))
		if err != nil {
			return nil, err
		}
		defer putSplitColumnScratch(scratch)
		bs, err := compress.Decompress(data, scratch.buf, compress.Lz4)
		if err != nil {
			return nil, err
		}
		return toColumnCacheData(ctx, bs, allocator), nil
	}
	decompressedData := allocator.AllocateCacheDataWithHint(ctx, int(size), malloc.NoClear)
	bs, err := compress.Decompress(data, decompressedData.Bytes(), compress.Lz4)
	if err != nil {
		decompressedData.Release()
		return
	}
	decompressedData = decompressedData.Slice(len(bs))
	return decompressedData, nil
}

// DecompressColumnExtent materializes one serialized object column from its
// physical extent encoding. Raw object consumers must use this entry point so
// Lz4Chunked columns are not mistaken for legacy single-frame LZ4 data.
func DecompressColumnExtent(
	ctx context.Context,
	data []byte,
	ext Extent,
	allocator fileservice.CacheDataAllocator,
) (fscache.Data, error) {
	if uint64(len(data)) != uint64(ext.Length()) {
		return nil, moerr.NewInvalidInputNoCtxf(
			"object column extent length %d does not match data length %d",
			ext.Length(), len(data),
		)
	}
	switch ext.Alg() {
	case compress.None, compress.Lz4, compress.Lz4Chunked:
	default:
		return nil, moerr.NewInvalidInputNoCtxf(
			"unsupported object column compression algorithm %d", ext.Alg(),
		)
	}
	return constructorFactory(int64(ext.OriginSize()), ext.Alg()).Decode(ctx, nil, data, allocator)
}

// columnCacheConstructorFactory validates V2 column data once, after
// decompression and before it can enter the memory cache. Varlen cache hits can
// then bind an isolated snapshot without repeating linear value scans. Fixed
// vectors stay unmarked because they do not perform the per-value scan, and
// copying their payload would make the common empty-bitmap path O(bytes).
func columnCacheFormat(algo uint8) string {
	if algo == compress.None {
		return "objectio/column"
	}
	if algo == compress.Lz4Chunked {
		return "objectio/column-lz4-chunked"
	}
	return "objectio/column-lz4"
}

func columnCacheConstructorFactory(size int64, algo uint8) CacheConstructor {
	format := columnCacheFormat(algo)
	return CacheConstructor{Format: format, Validate: validateVectorCacheData, Decode: func(
		ctx context.Context,
		reader io.Reader,
		data []byte,
		allocator fileservice.CacheDataAllocator,
	) (fscache.Data, error) {
		cacheData, err := constructCacheData(ctx, reader, data, allocator, size, algo)
		if err != nil {
			return nil, err
		}
		validated, err := validateVectorCacheData(cacheData)
		if err != nil {
			if cacheData != nil {
				cacheData.Release()
			}
			return nil, err
		}
		return validated, nil
	}}
}

func validateVectorCacheData(data fscache.Data) (fscache.Data, error) {
	if data == nil {
		return nil, moerr.NewInvalidInputNoCtx("nil object column cache data")
	}
	if isValidatedVectorCacheData(data) {
		return data, nil
	}
	if isSplitColumn(data) {
		return validateSplitColumn(data)
	}
	buf := data.Bytes()
	if len(buf) < IOEntryHeaderSize {
		return nil, io.ErrUnexpectedEOF
	}
	header := DecodeIOEntryHeader(buf)
	if header.Type != IOET_ColData {
		return nil, moerr.NewInvalidInputNoCtx("invalid object column data type")
	}
	if header.Version == IOET_ColumnData_V1 {
		// V1 null bitmaps compute their count while decoding, so V1 cannot
		// provide the constant-time trusted contract. Keep it on the legacy
		// path without granting the marker.
		return data, nil
	}
	if header.Version != IOET_ColumnData_V2 {
		return nil, moerr.NewInvalidInputNoCtx("invalid object column data version")
	}
	var vec vector.Vector
	if err := vec.UnmarshalBinary(buf[IOEntryHeaderSize:]); err != nil {
		return nil, err
	}
	// A DICT column is small: its snapshot copies are cheap, and the marker
	// lets a scan borrow it whatever its type.
	if !vec.GetType().IsVarlen() && !vec.IsDict() {
		return data, nil
	}
	return &validatedVectorCacheData{data: data}, nil
}

// Decode decodes buf into a vector over buf, without a pool. A column written
// dictionary-coded comes back in plain form, in memory of its own.
func Decode(buf []byte) (any, error) {
	return decodeFlat(buf)
}

// DecodeCached uses the trusted V2 bind only for FileService cache data that
// objectio itself validated before cache admission. The trusted decoder binds
// an independent snapshot, not the sealed cache backing. Unmarked data uses
// the normal versioned decoder; V2 therefore keeps its full validation.
//
// A DICT column is returned as a vector borrowed against mp (see
// vector.ChargeFlattenTo): the caller frees the returned vector with mp when
// done with it. Without mp a DICT column is an error.
func DecodeCached(data fscache.Data, mp *mpool.MPool) (any, error) {
	if data == nil {
		return nil, moerr.NewInvalidInputNoCtx("nil object cache data")
	}
	if _, _, _, validated, ok := splitColumn(data); ok && !validated {
		vec := vector.NewVec(types.Type{}, nil)
		if err := bindSplitColumn(vec, data); err != nil {
			return nil, err
		}
		return vec, nil
	}
	buf, trusted := vectorCacheDataBytes(data)
	obj, err := decode(buf, trusted)
	if err != nil {
		return nil, err
	}
	if vec, ok := obj.(*vector.Vector); ok {
		if err = chargeCachedDict(vec, mp); err != nil {
			return nil, err
		}
	}
	return obj, nil
}

func decode(buf []byte, trusted bool) (any, error) {
	if len(buf) < IOEntryHeaderSize {
		return nil, io.ErrUnexpectedEOF
	}
	header := DecodeIOEntryHeader(buf)
	codec := GetIOEntryCodec(*header)
	if codec.NoUnmarshal() {
		return buf[IOEntryHeaderSize:], nil
	}
	if trusted && header.Type == IOET_ColData && header.Version == IOET_ColumnData_V2 {
		vec := vector.NewVec(types.Type{}, nil)
		if err := vec.UnmarshalBinaryTrusted(buf[IOEntryHeaderSize:]); err != nil {
			return nil, err
		}
		return vec, nil
	}
	v, err := codec.Decode(buf[IOEntryHeaderSize:])
	if err != nil {
		return nil, err
	}
	return v, nil
}

// MustVectorToCached binds cache-backed column data to toVec. Only data with
// objectio's private validation marker uses the trusted path. A DICT column
// is bound as a vector borrowed against mp, as in DecodeCached; the caller
// frees toVec with mp.
func MustVectorToCached(toVec *vector.Vector, data fscache.Data, mp *mpool.MPool) error {
	if data == nil {
		return moerr.NewInvalidInputNoCtx("nil object cache data")
	}
	if _, _, _, validated, ok := splitColumn(data); ok && !validated {
		warnVectorDestinationNotEmpty(toVec, int(data.Size()))
		return bindSplitColumn(toVec, data)
	}
	buf, trusted := vectorCacheDataBytes(data)
	if err := mustVectorTo(toVec, buf, trusted); err != nil {
		return err
	}
	return chargeCachedDict(toVec, mp)
}

// MustVectorToCachedWithMpool is the owned hot-path variant of
// MustVectorToCached. A validated varlen Vector is duplicated into mp before it
// is exposed; fixed and unmarked data keep the checked zero-copy path.
func MustVectorToCachedWithMpool(toVec *vector.Vector, data fscache.Data, mp *mpool.MPool) error {
	if data == nil {
		return moerr.NewInvalidInputNoCtx("nil object cache data")
	}
	if _, _, _, validated, ok := splitColumn(data); ok && validated && mp != nil {
		warnVectorDestinationNotEmpty(toVec, int(data.Size()))
		var borrowed vector.Vector
		if err := bindSplitColumn(&borrowed, data); err != nil {
			return err
		}
		owned, err := borrowed.Dup(mp)
		if err != nil {
			return err
		}
		*toVec = *owned
		return nil
	}
	marked, ok := data.(validatedVectorCacheDataMarker)
	if !ok || mp == nil {
		return MustVectorToCached(toVec, data, mp)
	}
	buf := marked.validatedVectorBackingForScope()
	warnVectorDestinationNotEmpty(toVec, len(buf))
	var borrowed vector.Vector
	if err := mustVectorTo(&borrowed, buf, true); err != nil {
		return err
	}
	owned, err := borrowed.Dup(mp)
	if err != nil {
		return err
	}
	*toVec = *owned
	return nil
}

// CloneCachedVector copies a scoped view directly into the destination
// pool. CloneWindowTo reads dictionary codes without flattening the source.
func CloneCachedVector(data fscache.Data, pool *vector.VectorPool) (*vector.Vector, error) {
	if pool == nil {
		return nil, moerr.NewInvalidInputNoCtx("nil vector pool for object column clone")
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return nil, err
	}
	defer source.Free(nil)
	return pool.Clone(&source)
}

// CopyCachedVectorRows materializes selected cache-backed rows into toVec
// without exposing a writable alias to the cached representation. The source
// is bound only for the duration of this call, while its FileService cache
// lease is held by the caller.
func CopyCachedVectorRows(toVec *vector.Vector, data fscache.Data, sels []int64, mp *mpool.MPool) error {
	return copyCachedVector(toVec, data, sels, nil, false, false, mp)
}

// CopyCachedVectorMask materializes the cache-backed rows set in mask, in
// row order, into toVec. It is the row-selection form of CopyCachedVectorRows:
// storage search results are bitmaps.
func CopyCachedVectorMask(toVec *vector.Vector, data fscache.Data, mask *bitmap.Bitmap, mp *mpool.MPool) error {
	if mask == nil {
		return moerr.NewInvalidInputNoCtx("nil object column row mask")
	}
	return copyCachedVector(toVec, data, nil, mask, false, false, mp)
}

// CopyCachedVectorAll materializes a complete cache-backed Vector into toVec
// without exposing a writable alias to the cached representation.
func CopyCachedVectorAll(toVec *vector.Vector, data fscache.Data, mp *mpool.MPool) error {
	return copyCachedVector(toVec, data, nil, nil, true, false, mp)
}

// CopyCachedVectorAllReadonly materializes into an empty destination while the
// cache entry is pinned. A non-empty varlen area is a private allocation with a
// retained read-only owner, never an alias to the sealed cache representation.
func CopyCachedVectorAllReadonly(toVec *vector.Vector, data fscache.Data, mp *mpool.MPool) error {
	return copyCachedVector(toVec, data, nil, nil, true, true, mp)
}

// CopyCachedVectorAllReadonlyDict is CopyCachedVectorAllReadonly that keeps a
// dictionary-coded entry coded: the empty destination becomes an owned DICT
// copy of its codes and dictionary (vector.CopyDict). Any other entry is
// copied as CopyCachedVectorAllReadonly copies it.
func CopyCachedVectorAllReadonlyDict(toVec *vector.Vector, data fscache.Data, mp *mpool.MPool) error {
	if toVec == nil || mp == nil || toVec.Length() != 0 {
		return CopyCachedVectorAllReadonly(toVec, data, mp)
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return err
	}
	defer source.Free(nil)
	if !source.IsDict() || source.GetType().Oid != toVec.GetType().Oid {
		return CopyCachedVectorAllReadonly(toVec, data, mp)
	}
	// Width and scale may differ across schema versions; the destination's
	// logical type is the one the reader asked for.
	source.SetType(*toVec.GetType())
	_, err := vector.CopyDict(toVec, &source, mp)
	return err
}

// MaterializeCachedVectorWindow copies one row window from a cache-backed
// object column without cloning or exposing the complete decoded Vector.
func MaterializeCachedVectorWindow(
	data fscache.Data,
	offset, length int,
	mp *mpool.MPool,
) (*vector.Vector, error) {
	if mp == nil {
		return nil, moerr.NewInvalidInputNoCtx("nil mpool for object column materialization")
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return nil, err
	}
	defer source.Free(nil)
	if offset < 0 || length < 0 || offset > source.Length()-length {
		return nil, moerr.NewInvalidInputNoCtxf(
			"object column window [%d, %d) out of range [0, %d)",
			offset, offset+length, source.Length(),
		)
	}
	// A checked persisted vector may legally contain overlapping varlena
	// descriptors (broadcast/shrink representations). Union would copy every
	// logical value and can turn one compact area into rows*area bytes. Preserve
	// the bounded physical representation for that shape instead.
	if cachedVarlenaAreaOverlaps(&source) {
		window, err := source.Window(offset, offset+length)
		if err != nil {
			return nil, err
		}
		defer window.Free(nil)
		return window.Dup(mp)
	}
	dst := vector.NewVec(*source.GetType(), mp)
	sels := make([]int64, length)
	for i := range sels {
		sels[i] = int64(offset + i)
	}
	if err := dst.Union(&source, sels, mp); err != nil {
		dst.Free(mp)
		return nil, err
	}
	return dst, nil
}

func cachedVarlenaAreaOverlaps(source *vector.Vector) bool {
	if source == nil || !source.GetType().IsVarlen() || source.IsConst() || source.IsDict() {
		// A DICT vector's dictionary is bounded by itself; Union expands it.
		return false
	}
	values := vector.MustFixedColNoTypeCheck[types.Varlena](source)
	var previousEnd uint64
	seen := false
	for row, value := range values {
		if source.IsNull(uint64(row)) || value.IsSmall() {
			continue
		}
		offset, length := value.OffsetLen()
		if length == 0 {
			continue
		}
		start := uint64(offset)
		if seen && start < previousEnd {
			// This includes exact aliases and conservatively treats reordered
			// disjoint ranges as potentially shared. The latter only retains the
			// already-bounded source area; it never changes values.
			return true
		}
		previousEnd = start + uint64(length)
		seen = true
	}
	return false
}

func copyCachedVector(
	toVec *vector.Vector,
	data fscache.Data,
	sels []int64,
	mask *bitmap.Bitmap,
	allRows bool,
	readonlyArea bool,
	mp *mpool.MPool,
) error {
	if toVec == nil {
		return moerr.NewInvalidInputNoCtx("nil object column destination")
	}
	if mp == nil {
		return moerr.NewInvalidInputNoCtx("nil mpool for object column materialization")
	}
	if readonlyArea && toVec.Length() != 0 {
		return moerr.NewInvalidInputNoCtx("readonly object column destination is not empty")
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return err
	}
	defer source.Free(nil)

	// Width, scale, and other logical metadata may legitimately differ across
	// schema versions while the physical Vector representation remains the same.
	// The OID is the compatibility boundary used by the existing Union paths.
	if toVec.GetType().Oid != source.GetType().Oid {
		return moerr.NewInvalidInputNoCtxf(
			"object column type %s does not match destination type %s",
			source.GetType().String(),
			toVec.GetType().String(),
		)
	}
	if allRows {
		if readonlyArea && source.GetType().IsVarlen() && len(source.GetArea()) > 0 {
			// The destination is empty and the source is independently pinned
			// cache storage. Retire scratch from its old owned generation before
			// admitting a fresh, exactly-sized private copy; unused capacity must
			// not consume the next block's budget. Inline-only and fixed columns
			// keep reuse.
			toVec.Free(mp)
		}
		return toVec.UnionBatch(&source, 0, source.Length(), nil, mp)
	}
	if mask != nil {
		if last := mask.Len(); last > int64(source.Length()) &&
			mask.CountRange(uint64(source.Length()), uint64(last)) > 0 {
			return moerr.NewInvalidInputNoCtxf(
				"object column row mask selects rows past [0, %d)", source.Length(),
			)
		}
		return toVec.UnionByMask(&source, mask, mp)
	}
	for _, sel := range sels {
		if sel < 0 || sel >= int64(source.Length()) {
			return moerr.NewInvalidInputNoCtxf(
				"object column row %d out of range [0, %d)",
				sel,
				source.Length(),
			)
		}
	}
	return toVec.Union(&source, sels, mp)
}

// SearchCachedVector executes a fixed supported varlen search while the cache
// entry is pinned and sets the matching rows in out. The borrowed Vector never
// crosses the ObjectIO boundary. out is the caller's: it is re-initialized to
// the column's row count with out's own pool, or mp when out has none.
func SearchCachedVector(
	entry fileservice.IOEntry,
	search *ReadFilterSearch,
	sorted bool,
	out *bitmap.Bitmap,
	mp *mpool.MPool,
) error {
	if search == nil {
		return moerr.NewInvalidInputNoCtx("nil object column search")
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, entry.CachedData); err != nil {
		return err
	}
	// The search reads raw slices: a DICT column flattens into mp.
	if err := chargeCachedDict(&source, mp); err != nil {
		source.Free(nil)
		return err
	}
	defer source.Free(mp)
	if err := initSearchResult(out, source.Length(), mp); err != nil {
		return err
	}
	search.search(&source, sorted, out)
	return nil
}

// initSearchResult sizes out to rows cleared rows. An owned out keeps its pool
// and words; an empty or read-only out takes mp's base pool: a search result
// is private scratch, never charged to an output allocation view.
func initSearchResult(out *bitmap.Bitmap, rows int, mp *mpool.MPool) error {
	if out == nil {
		return moerr.NewInvalidInputNoCtx("nil object column search result")
	}
	if pool := out.MPool(); pool != nil {
		mp = pool
	}
	return out.InitWithSize(int64(rows), mp)
}

// search sets in out, which covers source, the rows that match any term.
func (s *ReadFilterSearch) search(source *vector.Vector, sorted bool, out *bitmap.Bitmap) {
	if source.GetType().Oid != s.oid {
		out.AddRange(0, uint64(source.Length()))
		return
	}
	if source.Length() == 0 || len(s.terms) == 0 {
		return
	}
	if source.IsConstNull() || source.GetNulls().Any() {
		// Primary-key columns are non-null. Treat a malformed/unavailable null
		// column as unknown and fail open; persisted tombstone checks must never
		// turn it into a false negative.
		out.AddRange(0, uint64(source.Length()))
		return
	}
	// The terms are OR-ed: each sets its rows in the same bitmap.
	for i := range s.terms {
		s.terms[i].search(source, sorted, out)
	}
}

func (t *readFilterSearchTerm) search(source *vector.Vector, sorted bool, out *bitmap.Bitmap) {
	if source.IsConst() {
		if t.matches(source.GetBytesAt(0), sorted) {
			out.AddRange(0, uint64(source.Length()))
		}
		return
	}
	switch t.kind {
	case readFilterSearchExact:
		if len(t.values) == 0 {
			return
		}
		if sorted {
			vector.VarlenBinarySearchOffsetByValFactory(t.values)(source, out)
			return
		}
		if len(t.values) <= readFilterLinearKeys {
			vector.VarlenLinearSearchOffsetByValFactory(t.values)(source, out)
			return
		}
		// Only the needles are sorted. In particular, tombstone PK columns
		// follow rowid order and cannot be binary-searched. Reuse the already
		// owned needles instead of doing rows*keys comparisons or allocating
		// another lookup structure for every block. Keep a short
		// linear prefix so frequently matching early keys retain the old
		// constant-time best case instead of paying log(keys) for every row.
		tail := t.values[readFilterLinearKeys:]
		if t.exactTail != nil {
			tail = t.exactTail.values
		}
		minLen, maxLen := len(tail[0]), len(tail[len(tail)-1])
		var members map[string]struct{}
		if t.exactTail != nil {
			members = t.exactTail.members
		}
		col, area := vector.MustVarlenaRawData(source)
		for row := 0; row < source.Length(); row++ {
			value := col[row].GetByteSlice(area)
			found := false
			for _, needle := range t.values[:readFilterLinearKeys] {
				if bytes.Equal(needle, value) {
					found = true
					break
				}
			}
			if !found && len(value) >= minLen && len(value) <= maxLen {
				// Equality can reject unequal lengths without reading payloads.
				// Preserve that property for long common prefixes, including
				// absent lengths inside the min/max range of mixed-length keys.
				found = readFilterExactContains(tail, members, value)
			}
			if found {
				out.Add(uint64(row))
			}
		}
	case readFilterSearchPrefix:
		if len(t.values) == 0 {
			return
		}
		if len(t.values) == 1 {
			if sorted {
				vector.CollectOffsetsByPrefixEqFactory(t.values[0])(source, out)
			} else {
				vector.LinearCollectOffsetsByPrefixEqFactory(t.values[0])(source, out)
			}
			return
		}
		if sorted {
			searchSortedReadFilterPrefixes(source, t.values, out)
			return
		}
		col, area := vector.MustVarlenaRawData(source)
		for row := 0; row < source.Length(); row++ {
			value := col[row].GetByteSlice(area)
			for i := range t.values {
				if bytes.HasPrefix(value, t.values[i]) {
					out.Add(uint64(row))
					break
				}
			}
		}
	case readFilterSearchLess:
		vector.VarlenSearchOffsetByLess(t.ub, t.closed, sorted)(source, out)
	case readFilterSearchGreater:
		vector.VarlenSearchOffsetByGreat(t.lb, t.closed, sorted)(source, out)
	case readFilterSearchBetween:
		if sorted {
			vector.CollectOffsetsByBetweenString(string(t.lb), string(t.ub), t.hint)(source, out)
		} else {
			vector.LinearCollectOffsetsByBetweenString(string(t.lb), string(t.ub), t.hint)(source, out)
		}
	case readFilterSearchPrefixBetween:
		switch {
		case t.hint == 0 && sorted:
			vector.CollectOffsetsByPrefixBetweenFactory(t.lb, t.ub)(source, out)
		case t.hint == 0:
			vector.LinearCollectOffsetsByPrefixBetweenFactory(t.lb, t.ub)(source, out)
		case sorted:
			vector.CollectOffsetsByPrefixInRangeFactory(t.lb, t.ub, t.hint)(source, out)
		default:
			vector.LinearCollectOffsetsByPrefixInRangeFactory(t.lb, t.ub, t.hint)(source, out)
		}
	}
}

// values is a nonempty length-ordered tail. Reject missing lengths before
// hashing payloads; a small same-length group is cheaper to compare directly.
func readFilterExactContains(values [][]byte, members map[string]struct{}, value []byte) bool {
	if len(values[0]) != len(values[len(values)-1]) {
		low := sort.Search(len(values), func(i int) bool { return len(values[i]) >= len(value) })
		if low == len(values) || len(values[low]) != len(value) {
			return false
		}
		high := low + sort.Search(len(values)-low, func(i int) bool { return len(values[low+i]) > len(value) })
		values = values[low:high]
	}
	if len(values) <= readFilterLinearKeys {
		for _, needle := range values {
			if bytes.Equal(needle, value) {
				return true
			}
		}
		return false
	}
	if len(value) <= types.VarlenaInlineSize {
		_, found := slices.BinarySearchFunc(values, value, bytes.Compare)
		return found
	}
	// A transient []byte-to-string map lookup does not copy or retain value.
	_, found := members[string(value)]
	return found
}

func searchSortedReadFilterPrefixes(source *vector.Vector, values [][]byte, out *bitmap.Bitmap) {
	col, area := vector.MustVarlenaRawData(source)
	valuePos := 0
	value := values[0]
	row := 0
	for row < source.Length() {
		rowValue := col[row].GetByteSlice(area)
		cmp := types.PrefixCompare(rowValue, value)
		if cmp > 0 {
			valuePos++
			if valuePos == len(values) {
				break
			}
			value = values[valuePos]
			continue
		}
		if cmp == 0 {
			out.Add(uint64(row))
			row++
			continue
		}
		row = gallopReadFilterPrefixGE(col, area, value, row+1, source.Length())
	}
}

func gallopReadFilterPrefixGE(
	col []types.Varlena,
	area, value []byte,
	low, high int,
) int {
	previous, current, step := low, low, 1
	for current < high &&
		types.PrefixCompare(col[current].GetByteSlice(area), value) < 0 {
		previous = current + 1
		current += step
		step <<= 1
	}
	if current > high {
		current = high
	}
	for previous < current {
		middle := int(uint(previous+current) >> 1)
		if types.PrefixCompare(col[middle].GetByteSlice(area), value) < 0 {
			previous = middle + 1
		} else {
			current = middle
		}
	}
	return previous
}

func (t *readFilterSearchTerm) matches(value []byte, sorted bool) bool {
	switch t.kind {
	case readFilterSearchExact:
		for i := range t.values {
			if bytes.Equal(value, t.values[i]) {
				return true
			}
		}
		return false
	case readFilterSearchPrefix:
		for i := range t.values {
			if bytes.HasPrefix(value, t.values[i]) {
				return true
			}
		}
		return false
	case readFilterSearchLess:
		cmp := bytes.Compare(value, t.ub)
		return cmp < 0 || t.closed && cmp == 0
	case readFilterSearchGreater:
		cmp := bytes.Compare(value, t.lb)
		return cmp > 0 || t.closed && cmp == 0
	case readFilterSearchBetween:
		return readFilterRangeMatches(
			bytes.Compare(value, t.lb),
			bytes.Compare(value, t.ub),
			t.hint,
		)
	case readFilterSearchPrefixBetween:
		leftCmp := types.PrefixCompare(value, t.lb)
		if sorted && t.hint == 0 {
			// Preserve CollectOffsetsByPrefixBetweenFactory's sorted lower
			// bound semantics, which use the full byte comparison.
			leftCmp = bytes.Compare(value, t.lb)
		}
		return readFilterRangeMatches(
			leftCmp,
			types.PrefixCompare(value, t.ub),
			t.hint,
		)
	default:
		return false
	}
}

func readFilterRangeMatches(leftCmp, rightCmp int, hint uint8) bool {
	switch hint {
	case 0:
		return leftCmp >= 0 && rightCmp <= 0
	case 1:
		return leftCmp > 0 && rightCmp <= 0
	case 2:
		return leftCmp >= 0 && rightCmp < 0
	case 3:
		return leftCmp > 0 && rightCmp < 0
	default:
		return false
	}
}

// FilterCachedRowsByCommitTS removes from rows the rows newer than snapshot
// while the cache entry is pinned. It never exposes the commit-ts Vector.
func FilterCachedRowsByCommitTS(
	data fscache.Data,
	rows *bitmap.Bitmap,
	snapshot types.TS,
) error {
	return FilterCachedRowsByCommitTSAndAbort(data, nil, rows, snapshot)
}

// cachedCommitColumns binds the commit-ts column and, when the object has
// one, the abort column. hasAborts is false for a nil or const-null abort
// vector, the legacy object format. usable is false when the columns cannot
// give row-level visibility.
// constStep is the index stride of a vector's rows: 0 for a constant vector,
// which stores one value, else 1.
func constStep(v *vector.Vector) uint64 {
	if v.IsConst() {
		return 0
	}
	return 1
}

func cachedCommitColumns(
	data, abortData fscache.Data, commits, aborts *vector.Vector,
) (hasAborts, usable bool, err error) {
	if err = bindCachedVectorForScope(commits, data); err != nil {
		return
	}
	if commits.GetType().Oid != types.T_TS || commits.IsConstNull() {
		return false, false, nil
	}
	if abortData == nil {
		return false, true, nil
	}
	if err = bindCachedVectorForScope(aborts, abortData); err != nil {
		return
	}
	if aborts.IsConstNull() {
		return false, true, nil
	}
	if aborts.GetType().Oid != types.T_bool || aborts.Length() != commits.Length() {
		return false, false, nil
	}
	return true, true, nil
}

// FilterCachedRowsByCommitTSAndAbort removes from rows the rows newer than
// snapshot and the rows marked aborted. A nil or const-null abort vector is
// the legacy object format.
func FilterCachedRowsByCommitTSAndAbort(
	data fscache.Data,
	abortData fscache.Data,
	rows *bitmap.Bitmap,
	snapshot types.TS,
) error {
	var commits, aborts vector.Vector
	defer commits.Free(nil)
	defer aborts.Free(nil)
	hasAborts, usable, err := cachedCommitColumns(data, abortData, &commits, &aborts)
	if err != nil {
		return err
	}
	if !usable {
		if commits.GetType().Oid != types.T_TS || commits.IsConstNull() {
			return moerr.NewInvalidInputNoCtx("object commit-ts column is unavailable")
		}
		return moerr.NewInvalidInputNoCtx("object abort column is unavailable")
	}
	if rows.IsEmpty() {
		return nil
	}
	if last := rows.Len(); last > int64(commits.Length()) && rows.CountRange(uint64(commits.Length()), uint64(last)) > 0 {
		return moerr.NewInvalidInputNoCtxf(
			"object commit-ts rows out of range [0, %d)", commits.Length(),
		)
	}
	// A constant column stores one value for every row.
	tss := vector.MustFixedColNoTypeCheck[types.TS](&commits)
	tsStep := constStep(&commits)
	var aborted []bool
	abortStep := uint64(1)
	if hasAborts {
		aborted = vector.MustFixedColNoTypeCheck[bool](&aborts)
		abortStep = constStep(&aborts)
	}
	itr := rows.IteratorValue()
	for itr.HasNext() {
		sel := itr.Next()
		if commits.IsNull(sel) {
			return moerr.NewInvalidInputNoCtxf("object commit-ts row %d is null", sel)
		}
		if hasAborts {
			if aborts.IsNull(sel) {
				return moerr.NewInvalidInputNoCtxf("object abort row %d is null", sel)
			}
			if aborted[sel*abortStep] {
				rows.Remove(sel)
				continue
			}
		}
		if tss[sel*tsStep].GT(&snapshot) {
			rows.Remove(sel)
		}
	}
	return nil
}

// AnyCachedTSInRange checks the commit timestamps of rows without returning
// a borrowed Vector. usable is false when the column cannot provide row-level
// commit timestamps, preserving the caller's conservative fallback.
func AnyCachedTSInRange(
	data fscache.Data,
	rows *bitmap.Bitmap,
	from, to types.TS,
) (matched bool, usable bool, err error) {
	return AnyCachedTSInRangeWithAbort(data, nil, rows, from, to)
}

// AnyCachedTSInRangeWithAbort checks the commit timestamps of rows while
// ignoring rows marked aborted. A nil or const-null abort vector represents
// the legacy commitTS-only object format.
func AnyCachedTSInRangeWithAbort(
	data fscache.Data,
	abortData fscache.Data,
	rows *bitmap.Bitmap,
	from, to types.TS,
) (matched bool, usable bool, err error) {
	var commits, aborts vector.Vector
	defer commits.Free(nil)
	defer aborts.Free(nil)
	hasAborts, usable, err := cachedCommitColumns(data, abortData, &commits, &aborts)
	if err != nil || !usable {
		return false, false, err
	}
	if last := rows.Len(); last > int64(commits.Length()) && rows.CountRange(uint64(commits.Length()), uint64(last)) > 0 {
		return false, false, nil
	}
	// A constant column stores one value for every row.
	tss := vector.MustFixedColNoTypeCheck[types.TS](&commits)
	tsStep := constStep(&commits)
	var aborted []bool
	abortStep := uint64(1)
	if hasAborts {
		aborted = vector.MustFixedColNoTypeCheck[bool](&aborts)
		abortStep = constStep(&aborts)
	}
	itr := rows.IteratorValue()
	for itr.HasNext() {
		sel := itr.Next()
		if commits.IsNull(sel) {
			return false, false, nil
		}
		if hasAborts {
			if aborts.IsNull(sel) {
				return false, false, nil
			}
			if aborted[sel*abortStep] {
				continue
			}
		}
		if tss[sel*tsStep].GT(&from) && tss[sel*tsStep].LE(&to) {
			return true, true, nil
		}
	}
	return false, true, nil
}

func bindCachedVectorForScope(toVec *vector.Vector, data fscache.Data) error {
	if toVec == nil {
		return moerr.NewInvalidInputNoCtx("nil object vector destination")
	}
	if data == nil {
		return moerr.NewInvalidInputNoCtx("nil object cache data")
	}
	// A zero vector has no pool: decoding makes it a read-only reference to
	// the cache bytes.
	var bound vector.Vector
	var err error
	if isSplitColumn(data) {
		err = bindSplitColumn(&bound, data)
	} else if marked, ok := data.(validatedVectorCacheDataMarker); ok {
		err = mustVectorTo(&bound, marked.validatedVectorBackingForScope(), true)
	} else {
		err = mustVectorTo(&bound, data.Bytes(), false)
	}
	if err != nil {
		return err
	}
	*toVec = bound
	return nil
}

func mustVectorTo(toVec *vector.Vector, buf []byte, trusted bool) (err error) {
	warnVectorDestinationNotEmpty(toVec, len(buf))
	if len(buf) < IOEntryHeaderSize {
		return io.ErrUnexpectedEOF
	}
	header := DecodeIOEntryHeader(buf)
	if header.Type != IOET_ColData {
		return moerr.NewInternalError(context.Background(), fmt.Sprintf("invalid object meta: %s", header.String()))
	}
	if header.Version == IOET_ColumnData_V2 {
		if trusted {
			err = toVec.UnmarshalBinaryTrusted(buf[IOEntryHeaderSize:])
		} else {
			err = toVec.UnmarshalBinary(buf[IOEntryHeaderSize:])
		}
		return
	} else if header.Version == IOET_ColumnData_V1 {
		err = toVec.UnmarshalBinaryV1(buf[IOEntryHeaderSize:])
		return
	}
	return moerr.NewInvalidInputNoCtx("invalid object column data version")
}

func warnVectorDestinationNotEmpty(toVec *vector.Vector, inputBytes int) {
	if !toVec.IsReadOnly() && toVec.Allocated() > 0 {
		eventVectorDestinationNotEmpty.WarnLazy(func() []zap.Field {
			return []zap.Field{
				zap.Bool("need-dup", toVec.IsReadOnly()),
				zap.Int("allocated-bytes", toVec.Allocated()),
				zap.Int("input-bytes", inputBytes),
			}
		})
	}
}

func MustObjectMeta(buffer []byte) ObjectMeta {
	header := DecodeIOEntryHeader(buffer)
	if header.Type != IOET_ObjMeta {
		panic(fmt.Sprintf("invalid object meta: %s", header.String()))
	}
	return ObjectMeta(buffer)
}

// TryBorrowCachedVector turns the empty dst into a read-only reference vector
// (nil pool) over a privately validated cache column. pins, the lender's
// (for a scan, its reader request's), takes the cache pin and, through an
// accounted view mp, a reservation of the full pinned capacity, until the
// lender drops or reuses dst. dst must never be mutated; a consumer that
// needs to write copies it first. A DICT column is borrowed coded, with its
// flatten charged to mp (vector.ChargeFlattenTo): once flattened, dst is an
// owned vector of mp.
func TryBorrowCachedVector(dst *vector.Vector, data fscache.Data, mp *mpool.MPool, pins *CachePins) (bool, error) {
	if !isValidatedVectorCacheData(data) || pins == nil || mp == nil || dst == nil || dst.Length() != 0 || dst.Allocated() != 0 || dst.GetType().Oid == types.T_json {
		return false, nil
	}
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return false, err
	}
	defer source.Free(nil)
	if source.GetType().Oid != dst.GetType().Oid {
		return false, moerr.NewInvalidInputNoCtx("cached column type mismatch")
	}
	source.SetType(*dst.GetType())

	// mp is the destination's allocation view: an accounted view charges the
	// cache pin to the destination's account.
	var pin *mpool.CapacityLease
	if mp.IsView() {
		// A transient policy cannot promote an account-only cache pin.
		// Decline so the loader copies through its admitted owned path.
		if mp.IsAdmissionView() {
			return false, nil
		}
		size := data.Capacity()
		if size < 0 {
			return false, moerr.NewInvalidInputNoCtx("invalid cache pin size")
		}
		var err error
		pin, err = mp.ReservePinnedCapacity(uint64(size))
		if errors.Is(err, mpool.ErrAllocationAccountCapacity) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
	data.Retain()
	pins.add(data, pin)
	view, err := source.Window(0, source.Length())
	if err != nil {
		// pins keeps the pin until the lender's next release; dst holds nothing.
		return false, err
	}
	*dst = *view
	// A DICT column stays coded; a flatten is the borrower's, charged to mp.
	dst.ChargeFlattenTo(mp)
	return true, nil
}
