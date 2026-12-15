// Copyright 2025 Matrix Origin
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

package databranchutils

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/hashtable"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/panjf2000/ants/v2"
)

// BranchHashmap exposes the operations supported by the adaptive hashmap.
type BranchHashmap interface {
	// PutByVectors stores the provided vectors. Each row across the vectors is
	// treated as a single record and the columns referenced by keyCols build the key.
	PutByVectors(vecs []*vector.Vector, keyCols []int) error
	PutByVectorsWithContext(ctx context.Context, vecs []*vector.Vector, keyCols []int) error
	// GetByVectors probes the map using the supplied key vectors and returns one
	// GetResult per probed row, preserving the order of the original vectors. The
	// returned rows reference the internal storage and must be treated as read-only.
	GetByVectors(keyVecs []*vector.Vector) ([]GetResult, error)
	// GetByVectorsWithContext also stops probing spilled rows on cancellation.
	GetByVectorsWithContext(ctx context.Context, keyVecs []*vector.Vector) ([]GetResult, error)
	// GetByEncodedKey retrieves rows using a pre-encoded key such as one obtained
	// from ForEachShardParallel. Returned rows reference internal storage and must
	// be treated as read-only.
	GetByEncodedKey(ctx context.Context, encodedKey []byte) (GetResult, error)
	// RemoveEncodedKeysMatching removes matching rows for a batch of distinct
	// encoded keys and reports the number removed for each key. The predicate
	// runs under the shard lock and must not retain the encoded row.
	RemoveEncodedKeysMatching(ctx context.Context, keys [][]byte, match func(int, []byte) (bool, error)) ([]int, error)
	// PopByVectors behaves like GetByVectors but removes matching rows from the
	// hashmap. When removeAll is true, all rows associated with a key are removed.
	// When removeAll is false, only a single row is removed. Returned rows are
	// detached copies because the underlying entries have been removed.
	PopByVectors(keyVecs []*vector.Vector, removeAll bool) ([]GetResult, error)
	// PopByVectorsStream removes rows like PopByVectors but streams each matched
	// row to the callback. The callback receives the original key row index plus
	// the encoded key/value; the slices are detached copies and safe to keep.
	// The returned integer counts rows already removed, including on cancellation.
	PopByVectorsStream(ctx context.Context, keyVecs []*vector.Vector, removeAll bool, fn func(idx int, key []byte, row []byte) error) (int, error)
	// PopByEncodedKey removes rows using a pre-encoded key such as one obtained
	// from ForEachShardParallel. It mirrors PopByVectors semantics.
	PopByEncodedKey(ctx context.Context, encodedKey []byte, removeAll bool) (GetResult, error)
	// PopByEncodedKeysStream removes rows matching pre-encoded keys. When
	// removeAll is false each probe removes at most one row. The callback
	// receives the probe index and borrows the row only for the callback.
	PopByEncodedKeysStream(ctx context.Context, keys [][]byte, removeAll bool, fn func(int, []byte) error) error
	// PopByEncodedKeyValue removes rows matching both the encoded key and encoded
	// value. When removeAll is true it removes all matching rows, otherwise it
	// removes a single row. It returns the number of rows removed.
	PopByEncodedKeyValue(ctx context.Context, encodedKey []byte, encodedValue []byte, removeAll bool) (int, error)
	// PopByEncodedFullValue PopByEncodedFullValues removes rows by reconstructing the key from a full
	// encoded row payload. The full row must match the value encoding used by
	// PutByVectors. It mirrors PopByEncodedKey semantics.
	PopByEncodedFullValue(ctx context.Context, encodedValue []byte, removeAll bool) (GetResult, error)
	// PopByEncodedFullValueExact removes rows by matching the full encoded row
	// payload, including the value bytes. It mirrors PopByEncodedKeyValue semantics.
	PopByEncodedFullValueExact(ctx context.Context, encodedValue []byte, removeAll bool) (int, error)
	// ForEachShardParallel provides exclusive access to each shard. The callback
	// receives a cursor offering read-only iteration plus mutation helpers that
	// avoid blocking other shards. parallelism <= 0 selects the default value:
	// min(runtime.NumCPU(), shardCount), clamped to [1, shardCount].
	ForEachShardParallel(fn func(cursor ShardCursor) error, parallelism int) error
	// Project rebuilds a new hashmap using the provided keyCols from the current
	// rows. parallelism controls shard-level fan-out; see ForEachShardParallel
	// for the clamping rules. The returned hashmap owns its own storage and is
	// independent from the source.
	Project(keyCols []int, parallelism int) (BranchHashmap, error)
	// Migrate rebuilds a new hashmap using the provided keyCols while freeing
	// rows from the current map during the process. This reduces peak memory
	// when Project would duplicate data. parallelism follows ForEachShardParallel
	// semantics. Cancellation can leave the source partially consumed.
	Migrate(ctx context.Context, keyCols []int, parallelism int) (BranchHashmap, error)
	// ItemCount reports the number of rows currently stored in the hashmap.
	ItemCount() int64
	// CanProbeInMemory reports whether lookups can avoid reading spill files
	// while the map is held read-only.
	CanProbeInMemory() bool
	// ShardCount reports the number of shards in the hashmap.
	ShardCount() int
	// DecodeRow turns the encoded row emitted by Put/Get/Pop/ForEach back into a
	// tuple of column values in the same order that was originally supplied.
	DecodeRow(data []byte) (types.Tuple, []types.Type, error)
	Close() error
}

// ShardCursor exposes shard-scoped helpers when iterating via ForEachShardParallel.
type ShardCursor interface {
	// ShardID returns the zero-based shard identifier.
	ShardID() int
	// ForEach visits every encoded key stored inside the shard, including rows
	// that have spilled to disk. The callback is invoked per entry with a single
	// payload row. The provided slices reference internal buffers (or scratch
	// copies for spilled data) and are only valid inside the callback.
	ForEach(ctx context.Context, fn func(key []byte, row []byte) error) error
	// ForEachBySpillBucket visits the memory and disk rows of each spill bucket
	// together. Rows for the same key keep their ForEach order.
	ForEachBySpillBucket(ctx context.Context, fn func(key []byte, row []byte) error) error
	// VisitEncodedRows visits rows matching distinct keys in this shard. For
	// each key the order is memory before spill, then storage order. The
	// callback must not retain the row or mutate the shard.
	VisitEncodedRows(ctx context.Context, keys [][]byte, visit func(int, []byte) error) error
	// RemoveEncodedKeysMatching visits rows in the same per-key order as
	// VisitEncodedRows and removes matching rows while the cursor owns the shard.
	RemoveEncodedKeysMatching(ctx context.Context, keys [][]byte, match func(int, []byte) (bool, error)) ([]int, error)
	// GetByEncodedKey retrieves rows using a pre-encoded key while the caller
	// still owns the iteration lock.
	GetByEncodedKey(ctx context.Context, encodedKey []byte) (GetResult, error)
	// PopByEncodedKey removes entries from the shard while the caller still owns
	// the iteration lock, ensuring In-shard mutations stay non-blocking.
	PopByEncodedKey(ctx context.Context, encodedKey []byte, removeAll bool) (GetResult, error)
	// PopByEncodedKeyValue removes entries matching both key and value while the
	// caller still owns the iteration lock.
	PopByEncodedKeyValue(ctx context.Context, encodedKey []byte, encodedValue []byte, removeAll bool) (int, error)
}

// GetResult bundles the original rows associated with a probed key.
type GetResult struct {
	// Exists reports whether at least one row matched the probed key.
	Exists bool
	// Rows contains the encoded payloads for every row that matched the key.
	// When obtained via GetByVectors the slices alias the internal storage and
	// must be treated as read-only views. Results returned by Pop* are copies.
	Rows [][]byte
}

type keyProbe struct {
	idx  int
	key  []byte
	hash uint64
	plan *removalPlan
}

const (
	branchHashSeed             = 0x9e3779b97f4a7c15
	minShardCount              = 4
	maxShardCount              = 128
	putBatchSize               = 8192
	projectBatchBytes          = 32 * mpool.MB
	defaultMemIndexSize        = 1024
	defaultSpillBucketCount    = 1024
	defaultSpillSegmentMaxSize = 128 * mpool.MB
	spillPointReadBufferSize   = 4 * mpool.KB
	spillBatchReadBufferSize   = 64 * mpool.KB
	spillBatchWriteBufferSize  = 64 * mpool.KB
	spillEntryHeaderSize       = 16
)

// branchHashmap is an adaptive hash map that accepts vector columns and
// automatically spills to disk when the provided allocator cannot satisfy
// further allocations. Internally the dataset is sharded to guarantee that all
// exported APIs are safe for concurrent use.
type branchHashmap struct {
	allocator      malloc.Allocator
	metadataBudget BranchHashmapMetadataBudget
	// strictCapacity rejects an entry that cannot fit after spilling instead of
	// placing that entry on the unaccounted Go heap. It is used by recovery
	// stores whose capacity contract must fail closed.
	strictCapacity bool
	rawEncodedKeys bool

	valueTypes []types.Type
	keyTypes   []types.Type
	keyCols    []int

	spillRoot string
	// spillBucketCount must be a power of two.
	spillBucketCount uint32
	// spillSegmentMaxBytes controls the maximum size of a spill file segment.
	spillSegmentMaxBytes uint64

	packerPool     sync.Pool
	entryBatchPool sync.Pool
	shardCount     int
	shards         []*hashShard

	metaMu sync.RWMutex
	closed bool
}

// BranchHashmapOption configures a branchHashmap instance.
type BranchHashmapOption func(*branchHashmap)

// BranchHashmapMetadataBudget accounts for resident indexes, staging and spill reads.
type BranchHashmapMetadataBudget interface {
	Acquire(int64) (int64, bool)
	Release(int64) int64
}

// WithBranchHashmapMetadataBudget charges index growth and temporary row copies to
// the supplied budget. Rows that cannot be admitted are written to spill.
func WithBranchHashmapMetadataBudget(budget BranchHashmapMetadataBudget) BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.metadataBudget = budget
	}
}

// WithBranchHashmapAllocator overrides the allocator used by branchHashmap.
func WithBranchHashmapAllocator(allocator malloc.Allocator) BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.allocator = allocator
	}
}

// WithBranchHashmapStrictCapacity rejects a row that does not fit within the
// allocator even after spilling.
func WithBranchHashmapStrictCapacity() BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.strictCapacity = true
	}
}

func withBranchHashmapRawEncodedKeys() BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.rawEncodedKeys = true
	}
}

// WithBranchHashmapSpillRoot sets the root directory where spill files will be created.
func WithBranchHashmapSpillRoot(root string) BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.spillRoot = root
	}
}

// WithBranchHashmapSpillBucketCount sets the number of spill buckets per shard.
// The value is rounded up to the next power of two.
func WithBranchHashmapSpillBucketCount(bucketCount int) BranchHashmapOption {
	return func(bh *branchHashmap) {
		if bucketCount > 0 {
			bh.spillBucketCount = uint32(bucketCount)
		}
	}
}

// WithBranchHashmapSpillSegmentMaxBytes caps the size of each spill file segment.
func WithBranchHashmapSpillSegmentMaxBytes(maxBytes uint64) BranchHashmapOption {
	return func(bh *branchHashmap) {
		if maxBytes > 0 {
			bh.spillSegmentMaxBytes = maxBytes
		}
	}
}

// WithBranchHashmapShardCount sets the shard count. Values outside [4, 64] are clamped.
func WithBranchHashmapShardCount(shards int) BranchHashmapOption {
	return func(bh *branchHashmap) {
		bh.shardCount = shards
	}
}

// NewBranchHashmap constructs a new branchHashmap.
func NewBranchHashmap(opts ...BranchHashmapOption) (BranchHashmap, error) {
	bh := &branchHashmap{
		allocator:            malloc.GetDefault(nil),
		spillBucketCount:     defaultSpillBucketCount,
		spillSegmentMaxBytes: defaultSpillSegmentMaxSize,
	}
	for _, opt := range opts {
		opt(bh)
	}
	if bh.spillBucketCount == 0 {
		bh.spillBucketCount = defaultSpillBucketCount
	}
	bh.spillBucketCount = normalizeBucketCount(bh.spillBucketCount)
	if bh.spillSegmentMaxBytes == 0 {
		bh.spillSegmentMaxBytes = defaultSpillSegmentMaxSize
	}
	if bh.allocator == nil {
		return nil, moerr.NewInternalErrorNoCtx("branchHashmap requires a non-nil allocator")
	}
	if bh.shardCount <= 0 {
		cpu := runtime.NumCPU() / 2
		bh.shardCount = cpu
	}
	if bh.shardCount < minShardCount {
		bh.shardCount = minShardCount
	}
	if bh.shardCount > maxShardCount {
		bh.shardCount = maxShardCount
	}
	bh.shards = make([]*hashShard, bh.shardCount)
	for i := range bh.shards {
		bh.shards[i] = newHashShard(i, bh.spillRoot, bh.spillBucketCount, bh.spillSegmentMaxBytes)
		bh.shards[i].mem.budget = bh.metadataBudget
	}
	return bh, nil
}
func (bh *branchHashmap) ensurePutTypes(vecs []*vector.Vector, keyCols []int) error {
	bh.metaMu.Lock()
	defer bh.metaMu.Unlock()
	if bh.closed {
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	if len(bh.valueTypes) == 0 {
		bh.valueTypes = cloneTypes(vecs)
		bh.keyTypes = make([]types.Type, len(keyCols))
		bh.keyCols = cloneInts(keyCols)
		seen := make(map[int]struct{}, len(keyCols))
		for i, idx := range keyCols {
			if idx < 0 || idx >= len(vecs) {
				return moerr.NewInvalidInputNoCtxf("key column index %d out of range", idx)
			}
			if _, ok := seen[idx]; ok {
				return moerr.NewInvalidInputNoCtx("duplicate key column index")
			}
			seen[idx] = struct{}{}
			bh.keyTypes[i] = *vecs[idx].GetType()
		}
		return nil
	}
	return bh.validatePutTypesLocked(vecs, keyCols)
}
func (bh *branchHashmap) PutByVectors(vecs []*vector.Vector, keyCols []int) error {
	return bh.PutByVectorsWithContext(context.Background(), vecs, keyCols)
}

func (bh *branchHashmap) PutByVectorsWithContext(ctx context.Context, vecs []*vector.Vector, keyCols []int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(vecs) == 0 {
		return nil
	}
	if len(keyCols) == 0 {
		return moerr.NewInvalidInputNoCtx("branchHashmap requires at least one key column")
	}
	if err := bh.ensurePutTypes(vecs, keyCols); err != nil {
		return err
	}

	rowCount := vecs[0].Length()
	for i := 1; i < len(vecs); i++ {
		if vecs[i].Length() != rowCount {
			return moerr.NewInvalidInputNoCtxf("vector length mismatch at column %d", i)
		}
	}
	if rowCount == 0 {
		return nil
	}

	valueCols := make([]int, len(vecs))
	for i := range vecs {
		valueCols[i] = i
	}

	keyPacker := bh.getPacker()
	valuePacker := bh.getPacker()
	defer bh.putPacker(keyPacker)
	defer bh.putPacker(valuePacker)

	staged := preparedRows{hashmap: bh, shardEntries: make([][]int, bh.shardCount)}
	if bh.metadataBudget == nil {
		staged.rows = bh.getPreparedEntryBatch(min(putBatchSize, rowCount))
	}
	defer staged.reset()
	appendRow := func(idx int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		keyPacker.Reset()
		if err := encodeRow(keyPacker, vecs, keyCols, idx); err != nil {
			return err
		}
		valuePacker.Reset()
		if err := encodeRow(valuePacker, vecs, valueCols, idx); err != nil {
			return err
		}
		return staged.add(ctx, keyPacker.GetBuf(), valuePacker.GetBuf(), true)
	}
	for start := 0; start < rowCount; start += putBatchSize {
		end := min(start+putBatchSize, rowCount)
		for idx := start; idx < end; idx++ {
			if err := appendRow(idx); err != nil {
				return err
			}
			if staged.spilling {
				if err := bh.appendSpillVectorBatch(ctx, vecs, keyCols, keyPacker, idx+1, end, appendRow); err != nil {
					return err
				}
				break
			}
		}
		if err := staged.flush(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// appendSpillVectorBatch groups one vector batch by its on-disk destinations.
// The input vectors remain available throughout the write, so grouping keeps
// only row indices and the encoder can reuse the bounded spill payload buffer.
func (bh *branchHashmap) appendSpillVectorBatch(
	ctx context.Context,
	vecs []*vector.Vector,
	keyCols []int,
	keyPacker *types.Packer,
	start, end int,
	appendRow func(int) error,
) error {
	type destination struct {
		shard  uint64
		bucket uint32
	}
	positions := make(map[destination][]int)
	for idx := start; idx < end; idx++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		keyPacker.Reset()
		if err := encodeRow(keyPacker, vecs, keyCols, idx); err != nil {
			return err
		}
		hash := hashKey(keyPacker.GetBuf())
		dst := destination{
			shard:  hash % uint64(bh.shardCount),
			bucket: uint32(hash) & (bh.spillBucketCount - 1),
		}
		positions[dst] = append(positions[dst], idx)
	}
	// Indices within each destination retain input order, including duplicates.
	for _, group := range positions {
		for _, idx := range group {
			if err := appendRow(idx); err != nil {
				return err
			}
		}
	}
	return nil
}

type preparedRows struct {
	hashmap       *branchHashmap
	shardEntries  [][]int
	rows          []preparedEntry
	payloadBytes  int
	usedBytes     int64
	reservedBytes int64
	spilling      bool
	spillBuffer   []byte
	spillRows     []preparedEntry
}

var preparedEntryBytes = int64(reflect.TypeFor[preparedEntry]().Size())

func (p *preparedRows) add(ctx context.Context, key, value []byte, copyValue bool) error {
	if p.spilling {
		return p.addSpilledRow(ctx, key, value)
	}
	copyBytes := len(key)
	if copyValue {
		copyBytes += len(value)
	}
	if p.hashmap.metadataBudget != nil {
		reserved := p.reserve(copyBytes)
		if !reserved && len(p.rows) != 0 {
			if err := p.flush(ctx); err != nil {
				return err
			}
			reserved = p.reserve(copyBytes)
		}
		if !reserved {
			p.spilling = true
			return p.addSpilledRow(ctx, key, value)
		}
	} else if p.rows == nil {
		p.rows = p.hashmap.getPreparedEntryBatch(0)
	}

	copied := make([]byte, copyBytes)
	copy(copied, key)
	if copyValue {
		copy(copied[len(key):], value)
		value = copied[len(key):]
	}
	p.rows = append(p.rows, preparedEntry{key: copied[:len(key):len(key)], value: value})
	p.payloadBytes += len(key) + len(value)
	return nil
}

func (p *preparedRows) addSpilledRow(ctx context.Context, key, value []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rowBytes := len(key) + len(value)
	if len(p.spillRows) == putBatchSize || len(p.spillBuffer)+rowBytes > spillBatchWriteBufferSize {
		if err := p.flushSpilledRows(ctx); err != nil {
			return err
		}
	}
	if rowBytes > spillBatchWriteBufferSize {
		// Large rows go directly from the encoder to the spill writer.
		if err := p.hashmap.spillPreparedEntries(ctx, []preparedEntry{{key: key, value: value}}); err != nil {
			return err
		}
	} else {
		// Hold at most one writer buffer of payload and one vector batch of
		// row descriptors, even when the shared row budget is exhausted.
		if p.spillBuffer == nil {
			p.spillBuffer = make([]byte, 0, spillBatchWriteBufferSize)
		}
		start := len(p.spillBuffer)
		p.spillBuffer = p.spillBuffer[:start+rowBytes]
		row := p.spillBuffer[start:]
		copy(row, key)
		copy(row[len(key):], value)
		p.spillRows = append(p.spillRows, preparedEntry{key: row[:len(key):len(key)], value: row[len(key):]})
	}
	p.payloadBytes += rowBytes
	return nil
}

func (p *preparedRows) flushSpilledRows(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(p.spillRows) == 0 {
		return nil
	}
	if err := p.hashmap.spillPreparedEntries(ctx, p.spillRows); err != nil {
		return err
	}
	clear(p.spillRows)
	p.spillRows = p.spillRows[:0]
	p.spillBuffer = p.spillBuffer[:0]
	return nil
}

func (p *preparedRows) reserve(copyBytes int) bool {
	budget := p.hashmap.metadataBudget
	required := p.usedBytes + int64(copyBytes)
	newCapacity := cap(p.rows)
	if len(p.rows) == cap(p.rows) {
		newCapacity = max(1, 2*cap(p.rows))
		// The old and new descriptor arrays coexist while growing.
		required += int64(newCapacity) * preparedEntryBytes
	}
	if missing := required - p.reservedBytes; missing > 0 {
		// Reserve in chunks to avoid contending on the budget for each small key.
		grant := max(missing, 64*mpool.KB)
		if _, ok := budget.Acquire(grant); !ok {
			if grant == missing {
				return false
			}
			grant = missing
			if _, ok := budget.Acquire(grant); !ok {
				return false
			}
		}
		p.reservedBytes += grant
	}
	if newCapacity > cap(p.rows) {
		rows := make([]preparedEntry, len(p.rows), newCapacity)
		copy(rows, p.rows)
		required -= int64(cap(p.rows)) * preparedEntryBytes
		p.rows = rows
	}
	p.usedBytes = required
	return true
}

func (p *preparedRows) flush(ctx context.Context) error {
	defer p.reset()
	if p.spilling {
		return p.flushSpilledRows(ctx)
	}
	if len(p.rows) == 0 {
		return ctx.Err()
	}
	if unused := p.reservedBytes - p.usedBytes; unused > 0 {
		p.hashmap.metadataBudget.Release(unused)
		p.reservedBytes -= unused
	}
	return p.hashmap.flushPreparedEntries(ctx, p.shardEntries, p.rows)
}

func (p *preparedRows) reset() {
	if p.hashmap.metadataBudget == nil && p.rows != nil {
		p.hashmap.putPreparedEntryBatch(p.rows)
	}
	p.rows = nil
	p.spillRows, p.spillBuffer, p.spilling = nil, nil, false
	if p.reservedBytes > 0 {
		p.hashmap.metadataBudget.Release(p.reservedBytes)
	}
	p.payloadBytes, p.usedBytes, p.reservedBytes = 0, 0, 0
}

func (bh *branchHashmap) flushPreparedEntries(ctx context.Context, shardEntries [][]int, chunk []preparedEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(chunk) == 0 {
		return nil
	}

	totalBytes := 0
	for i := range chunk {
		totalBytes += len(chunk[i].key) + len(chunk[i].value)
	}

	var (
		buf         []byte
		deallocator malloc.Deallocator
		err         error
	)
	if totalBytes > 0 {
		buf, deallocator, err = bh.allocateBuffer(ctx, uint64(totalBytes))
		if err != nil {
			if !moerr.IsMoErrCode(err, moerr.ErrMPoolCapacity) {
				return err
			}
			if bh.metadataBudget != nil {
				return bh.spillPreparedEntries(ctx, chunk)
			}
			if len(chunk) <= 1 {
				if bh.strictCapacity {
					return err
				}
				// Fallback to Go heap for single entry when allocator is exhausted.
				buf = make([]byte, totalBytes)
			} else {
				// Current batch does not fit into the allocator even after spilling.
				// Split the chunk so smaller batches can still make progress.
				mid := len(chunk) / 2
				if mid == 0 {
					mid = 1
				}
				if err := bh.flushPreparedEntries(ctx, shardEntries, chunk[:mid]); err != nil {
					return err
				}
				return bh.flushPreparedEntries(ctx, shardEntries, chunk[mid:])
			}
		}
	}

	return bh.storePackedRows(ctx, shardEntries, &entryBlock{buf: buf, deallocator: deallocator},
		len(chunk), func(i int, dst []byte) (int, int, error) {
			row := &chunk[i]
			copy(dst, row.key)
			copy(dst[len(row.key):], row.value)
			return len(row.key), len(row.value), nil
		})
}

func (bh *branchHashmap) storePackedRows(
	ctx context.Context, shardEntries [][]int, block *entryBlock, rowCount int,
	pack func(int, []byte) (keySize, valueSize int, err error),
) error {
	block.remaining.Store(int32(rowCount))
	processed := 0
	defer func() {
		for range rowCount - processed {
			block.release()
		}
	}()
	offset := 0
	entries := make([]memEntry, rowCount)
	for i := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		dst := block.buf[offset:]
		keySize, valueSize, err := pack(i, dst)
		if err != nil {
			return err
		}
		hash := hashKey(dst[:keySize])
		entries[i] = memEntry{
			hash:    hash,
			keyOff:  uint32(offset),
			keyLen:  uint32(keySize),
			valOff:  uint32(offset + keySize),
			valLen:  uint32(valueSize),
			block:   block,
			slot:    -1,
			lruPrev: -1,
			lruNext: -1,
		}
		offset += keySize + valueSize
		shardIdx := int(hash % uint64(bh.shardCount))
		shardEntries[shardIdx] = append(shardEntries[shardIdx], i)
	}

	bh.metaMu.RLock()
	defer bh.metaMu.RUnlock()
	if bh.closed {
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}

	for idx, entryIdxs := range shardEntries {
		if len(entryIdxs) == 0 {
			continue
		}
		shard := bh.shards[idx]
		shard.lock()
		if err := ctx.Err(); err != nil {
			shard.unlock()
			return err
		}
		err := shard.storeEntriesLocked(ctx, entries, entryIdxs)
		shard.unlock()
		processed += len(entryIdxs)
		if err != nil {
			return err
		}
		shardEntries[idx] = entryIdxs[:0]
	}
	return nil
}

func (bh *branchHashmap) spillPreparedEntries(ctx context.Context, chunk []preparedEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	rowsByShard := make([][]spillEntry, bh.shardCount)
	for _, row := range chunk {
		hash := hashKey(row.key)
		idx := int(hash % uint64(bh.shardCount))
		rowsByShard[idx] = append(rowsByShard[idx], spillEntry{hash: hash, key: row.key, value: row.value})
	}
	bh.metaMu.RLock()
	defer bh.metaMu.RUnlock()
	if bh.closed {
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	for i, rows := range rowsByShard {
		if len(rows) == 0 {
			continue
		}
		shard := bh.shards[i]
		shard.lock()
		err := shard.appendSpilledEntriesLocked(ctx, rows)
		shard.unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

func (bh *branchHashmap) GetByVectors(keyVecs []*vector.Vector) ([]GetResult, error) {
	return bh.GetByVectorsWithContext(context.Background(), keyVecs)
}

func (bh *branchHashmap) GetByEncodedKey(ctx context.Context, encodedKey []byte) (GetResult, error) {
	var result GetResult

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return result, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	if len(bh.keyTypes) == 0 && !bh.rawEncodedKeys {
		bh.metaMu.RUnlock()
		return result, nil
	}
	shardCount := bh.shardCount
	bh.metaMu.RUnlock()

	if shardCount == 0 {
		return result, nil
	}

	hash := hashKey(encodedKey)
	shard := bh.shards[int(hash%uint64(shardCount))]
	rows, err := shard.getRows(ctx, hash, encodedKey)
	if err != nil {
		return result, err
	}
	result.Rows = rows
	result.Exists = len(rows) > 0
	return result, nil
}

func (bh *branchHashmap) RemoveEncodedKeysMatching(
	ctx context.Context, keys [][]byte, match func(int, []byte) (bool, error),
) ([]int, error) {
	return removeMatchingEncodedRows(ctx, keys, match, func(ctx context.Context, probes []keyProbe) error {
		probesByShard, err := bh.groupEncodedProbes(probes)
		if err != nil {
			return err
		}
		_, err = bh.popProbesStream(ctx, probesByShard, nil)
		return err
	})
}

func removeMatchingEncodedRows(
	ctx context.Context, keys [][]byte, match func(int, []byte) (bool, error),
	remove func(context.Context, []keyProbe) error,
) ([]int, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var matchErr error
	probes := newEncodedProbes(keys)
	for i := range probes {
		plan := newRemovalPlan(true)
		plan.matchRow = func(row []byte) bool {
			if ctx.Err() != nil {
				return false
			}
			matches, err := match(i, row)
			if err != nil {
				matchErr = err
				cancel()
				return false
			}
			return matches
		}
		probes[i].plan = plan
	}
	err := remove(ctx, probes)
	if matchErr != nil {
		return nil, matchErr
	}
	if err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	removed := make([]int, len(keys))
	for i := range probes {
		removed[i] = probes[i].plan.removed
	}
	return removed, nil
}

// Hash keys and values encode text bytes independently of the SQL charset declaration.
func sameStorageType(left, right types.Type) bool {
	left.Scale = types.TextStorageScale(left.Oid, left.Scale)
	right.Scale = types.TextStorageScale(right.Oid, right.Scale)
	return left == right
}

func (bh *branchHashmap) PopByVectors(keyVecs []*vector.Vector, removeAll bool) ([]GetResult, error) {
	if len(keyVecs) == 0 {
		return nil, nil
	}
	results := make([]GetResult, keyVecs[0].Length())
	_, err := bh.PopByVectorsStream(context.Background(), keyVecs, removeAll, func(idx int, _, row []byte) error {
		results[idx].Exists = true
		results[idx].Rows = append(results[idx].Rows, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return results, nil
}

func (bh *branchHashmap) PopByVectorsStream(ctx context.Context, keyVecs []*vector.Vector, removeAll bool, fn func(idx int, key []byte, row []byte) error) (int, error) {
	probesByShard, err := bh.vectorProbes(ctx, keyVecs, &removeAll)
	if err != nil {
		return 0, err
	}
	if fn == nil {
		return bh.popProbesStream(ctx, probesByShard, nil)
	}
	return bh.popProbesStream(ctx, probesByShard, func(index int, key, row []byte) error {
		return fn(index, key, bytes.Clone(row))
	})
}

func (bh *branchHashmap) vectorProbes(ctx context.Context, keyVecs []*vector.Vector, removeAll *bool) (map[*hashShard][]*keyProbe, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(keyVecs) == 0 {
		return nil, nil
	}

	rowCount := keyVecs[0].Length()

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return nil, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	keyTypes := bh.keyTypes
	shardCount := bh.shardCount
	bh.metaMu.RUnlock()

	if len(keyTypes) == 0 {
		return nil, nil
	}
	if len(keyVecs) != len(keyTypes) {
		return nil, moerr.NewInvalidInputNoCtxf("expected %d key vectors, got %d", len(keyTypes), len(keyVecs))
	}
	for i := 1; i < len(keyVecs); i++ {
		if keyVecs[i].Length() != rowCount {
			return nil, moerr.NewInvalidInputNoCtxf("key vector length mismatch at column %d", i)
		}
	}
	for i, vec := range keyVecs {
		if !sameStorageType(*vec.GetType(), keyTypes[i]) {
			return nil, moerr.NewInvalidInputNoCtxf("key vector type mismatch at column %d", i)
		}
	}

	keyIndexes := make([]int, len(keyVecs))
	for i := range keyVecs {
		keyIndexes[i] = i
	}

	packer := bh.getPacker()
	defer bh.putPacker(packer)
	probesByShard := make(map[*hashShard][]*keyProbe, shardCount)
	for idx := 0; idx < rowCount; idx++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		packer.Reset()
		if err := encodeRow(packer, keyVecs, keyIndexes, idx); err != nil {
			return nil, err
		}
		keyCopy := packer.Bytes()
		hash := hashKey(keyCopy)
		shard := bh.shards[int(hash%uint64(shardCount))]
		probe := &keyProbe{
			idx:  idx,
			key:  keyCopy,
			hash: hash,
		}
		if removeAll != nil {
			probe.plan = newRemovalPlan(*removeAll)
		}
		probesByShard[shard] = append(probesByShard[shard], probe)
	}
	return probesByShard, nil
}

func newEncodedProbes(keys [][]byte) []keyProbe {
	probes := make([]keyProbe, len(keys))
	for i, key := range keys {
		probes[i] = keyProbe{idx: i, key: key, hash: hashKey(key)}
	}
	return probes
}

// A batch owns one probe, removal plan and sortable reference per key.
// Sorting the references in place avoids shard and spill grouping maps.
var encodedPopSlotBytes = int64(reflect.TypeFor[keyProbe]().Size() +
	reflect.TypeFor[removalPlan]().Size() + reflect.TypeFor[*keyProbe]().Size())

func (bh *branchHashmap) PopByEncodedKeysStream(
	ctx context.Context, keys [][]byte, removeAll bool, fn func(int, []byte) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	shards := bh.shards
	bh.metaMu.RUnlock()
	if len(keys) == 0 {
		return nil
	}

	size := len(keys)
	if budget := bh.metadataBudget; budget != nil {
		// Shrink without waiting on the caller's live window. If nothing
		// fits, one borrowed key still makes progress with fixed scratch.
		for size > 0 {
			charge := int64(size) * encodedPopSlotBytes
			left, ok := budget.Acquire(charge)
			if ok {
				defer budget.Release(charge)
				break
			}
			size = min(size/2, int(left/encodedPopSlotBytes))
		}
		size = max(1, size)
	}
	probes := make([]keyProbe, size)
	plans := make([]removalPlan, size)
	refs := make([]*keyProbe, size)
	remaining := 1
	if removeAll {
		remaining = -1
	}
	var visit func(int, []byte, []byte) error
	if fn != nil {
		visit = func(idx int, _, row []byte) error { return fn(idx, row) }
	}
	shardID := func(p *keyProbe) uint64 { return p.hash % uint64(len(shards)) }
	for start := 0; start < len(keys); start += size {
		if err := ctx.Err(); err != nil {
			return err
		}
		batch := refs[:min(size, len(keys)-start)]
		for i := range batch {
			key := keys[start+i]
			plans[i] = removalPlan{remaining: remaining}
			probes[i] = keyProbe{idx: start + i, key: key, hash: hashKey(key), plan: &plans[i]}
			batch[i] = &probes[i]
		}
		slices.SortStableFunc(batch, func(a, b *keyProbe) int {
			return cmp.Compare(shardID(a), shardID(b))
		})
		for len(batch) > 0 {
			id := shardID(batch[0])
			n := 1
			for n < len(batch) && shardID(batch[n]) == id {
				n++
			}
			shard := shards[id]
			shard.lock()
			_, err := shard.popProbesStreamLocked(ctx, batch[:n], visit)
			shard.unlock()
			if err != nil {
				return err
			}
			batch = batch[n:]
		}
	}
	return ctx.Err()
}

func (bh *branchHashmap) groupEncodedProbes(probes []keyProbe) (map[*hashShard][]*keyProbe, error) {
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return nil, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	shards := bh.shards
	bh.metaMu.RUnlock()

	probesByShard := make(map[*hashShard][]*keyProbe, len(shards))
	for i := range probes {
		probe := &probes[i]
		shard := shards[int(probe.hash%uint64(len(shards)))]
		probesByShard[shard] = append(probesByShard[shard], probe)
	}
	return probesByShard, nil
}

func (bh *branchHashmap) popProbesStream(
	ctx context.Context, probesByShard map[*hashShard][]*keyProbe,
	fn func(idx int, key []byte, row []byte) error,
) (int, error) {
	var totalRemoved int
	for shard, probes := range probesByShard {
		if err := ctx.Err(); err != nil {
			return totalRemoved, err
		}
		if shard == nil {
			continue
		}
		shard.lock()
		removed, err := shard.popProbesStreamLocked(ctx, probes, fn)
		shard.unlock()
		totalRemoved += removed
		if err != nil {
			return totalRemoved, err
		}
	}
	return totalRemoved, ctx.Err()
}

func (hs *hashShard) popProbesStreamLocked(
	ctx context.Context, probes []*keyProbe,
	fn func(idx int, key []byte, row []byte) error,
) (int, error) {
	collectValues := fn != nil
	var removedTotal int64
	defer func() {
		if removedTotal > 0 {
			atomic.AddInt64(&hs.items, -removedTotal)
		}
	}()
	for _, probe := range probes {
		if err := ctx.Err(); err != nil {
			return int(removedTotal), err
		}
		var (
			removedBytes uint64
			removedCount int
			err          error
		)
		if collectValues {
			removedBytes, removedCount, err = hs.mem.collectStream(probe.hash, probe.key, probe.plan, func(row []byte) error {
				return fn(probe.idx, probe.key, row)
			})
		} else {
			_, removedBytes, removedCount = hs.mem.collect(probe.hash, probe.key, probe.plan, true, false)
		}
		hs.memInUse -= removedBytes
		removedTotal += int64(removedCount)
		if err != nil {
			return int(removedTotal), err
		}
	}
	if hs.spill != nil {
		if err := collectSpillPopStream(ctx, hs.spill, probes, fn, &removedTotal); err != nil {
			return int(removedTotal), err
		}
	}
	return int(removedTotal), nil
}

func (bh *branchHashmap) GetByVectorsWithContext(ctx context.Context, keyVecs []*vector.Vector) ([]GetResult, error) {
	probesByShard, err := bh.vectorProbes(ctx, keyVecs, nil)
	if err != nil || len(keyVecs) == 0 {
		return nil, err
	}
	results := make([]GetResult, keyVecs[0].Length())
	for shard, probes := range probesByShard {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if shard == nil {
			continue
		}
		shard.lock()
		for _, probe := range probes {
			rows, _, _ := shard.mem.collect(probe.hash, probe.key, nil, false, true)
			results[probe.idx].Rows = rows
		}
		if shard.spill != nil {
			if err := collectSpillGet(ctx, shard, probes, results); err != nil {
				shard.unlock()
				return nil, err
			}
		}
		shard.unlock()
	}

	for i := range results {
		results[i].Exists = len(results[i].Rows) > 0
	}
	return results, nil
}
func (bh *branchHashmap) PopByEncodedKey(ctx context.Context, encodedKey []byte, removeAll bool) (GetResult, error) {
	var result GetResult

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return result, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	if len(bh.keyTypes) == 0 && !bh.rawEncodedKeys {
		bh.metaMu.RUnlock()
		return result, nil
	}
	shardCount := bh.shardCount
	bh.metaMu.RUnlock()

	if shardCount == 0 {
		return result, nil
	}

	hash := hashKey(encodedKey)
	shard := bh.shards[int(hash%uint64(shardCount))]
	rows, err := shard.popRows(ctx, hash, encodedKey, removeAll)
	if err != nil {
		return result, err
	}
	result.Rows = rows
	result.Exists = len(rows) > 0
	return result, nil
}

func (bh *branchHashmap) PopByEncodedKeyValue(ctx context.Context, encodedKey []byte, encodedValue []byte, removeAll bool) (int, error) {
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return 0, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	if len(bh.keyTypes) == 0 && !bh.rawEncodedKeys {
		bh.metaMu.RUnlock()
		return 0, nil
	}
	shardCount := bh.shardCount
	bh.metaMu.RUnlock()

	if shardCount == 0 {
		return 0, nil
	}

	hash := hashKey(encodedKey)
	shard := bh.shards[int(hash%uint64(shardCount))]
	return shard.popRowsByValue(ctx, hash, encodedKey, encodedValue, removeAll)
}

func (bh *branchHashmap) PopByEncodedFullValue(ctx context.Context, encodedValue []byte, removeAll bool) (GetResult, error) {
	var result GetResult

	if bh.ItemCount() == 0 {
		return result, nil
	}

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return result, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	valueTypes := cloneTypesFromSlice(bh.valueTypes)
	keyTypes := cloneTypesFromSlice(bh.keyTypes)
	keyCols := cloneInts(bh.keyCols)
	bh.metaMu.RUnlock()

	if len(valueTypes) == 0 || len(keyTypes) == 0 || len(keyCols) == 0 {
		return result, moerr.NewInvalidInputNoCtx("branchHashmap PopByEncodedFullValue requires initialized key and value types")
	}
	if len(keyCols) != len(keyTypes) {
		return result, moerr.NewInvalidInputNoCtx("branchHashmap key columns/types mismatch")
	}

	tuple, err := types.Unpack(encodedValue)
	if err != nil {
		return result, err
	}
	if len(tuple) != len(valueTypes) {
		return result, moerr.NewInvalidInputNoCtxf("unexpected row width %d, want %d", len(tuple), len(valueTypes))
	}

	packer := bh.getPacker()
	defer bh.putPacker(packer)

	for i, colIdx := range keyCols {
		if valueTypes[colIdx] != keyTypes[i] {
			return result, moerr.NewInvalidInputNoCtx("key column type mismatch")
		}
		if err := encodeDecodedValue(packer, valueTypes[colIdx], tuple[colIdx]); err != nil {
			return result, err
		}
	}
	encodedKey := packer.Bytes()
	return bh.PopByEncodedKey(ctx, encodedKey, removeAll)
}

func (bh *branchHashmap) PopByEncodedFullValueExact(ctx context.Context, encodedValue []byte, removeAll bool) (int, error) {
	if bh.ItemCount() == 0 {
		return 0, nil
	}

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return 0, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	valueTypes := cloneTypesFromSlice(bh.valueTypes)
	keyTypes := cloneTypesFromSlice(bh.keyTypes)
	keyCols := cloneInts(bh.keyCols)
	bh.metaMu.RUnlock()

	if len(valueTypes) == 0 || len(keyTypes) == 0 || len(keyCols) == 0 {
		return 0, moerr.NewInvalidInputNoCtx("branchHashmap PopByEncodedFullValueExact requires initialized key and value types")
	}
	if len(keyCols) != len(keyTypes) {
		return 0, moerr.NewInvalidInputNoCtx("branchHashmap key columns/types mismatch")
	}

	tuple, err := types.Unpack(encodedValue)
	if err != nil {
		return 0, err
	}
	if len(tuple) != len(valueTypes) {
		return 0, moerr.NewInvalidInputNoCtxf("unexpected row width %d, want %d", len(tuple), len(valueTypes))
	}

	packer := bh.getPacker()
	defer bh.putPacker(packer)

	for i, colIdx := range keyCols {
		if valueTypes[colIdx] != keyTypes[i] {
			return 0, moerr.NewInvalidInputNoCtx("key column type mismatch")
		}
		if err := encodeDecodedValue(packer, valueTypes[colIdx], tuple[colIdx]); err != nil {
			return 0, err
		}
	}
	encodedKey := packer.Bytes()
	return bh.PopByEncodedKeyValue(ctx, encodedKey, encodedValue, removeAll)
}
func (bh *branchHashmap) ForEachShardParallel(fn func(cursor ShardCursor) error, parallelism int) error {
	if fn == nil {
		return nil
	}
	return bh.forEachShardParallel(func(shard *hashShard) error {
		return fn(&shardCursor{shard: shard})
	}, parallelism)
}

func (bh *branchHashmap) forEachShardParallel(fn func(*hashShard) error, parallelism int) error {
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	bh.metaMu.RUnlock()

	shardCount := len(bh.shards)
	if shardCount == 0 {
		return nil
	}

	if parallelism <= 0 {
		parallelism = runtime.NumCPU()
	}
	if parallelism <= 0 {
		parallelism = 1
	}
	if parallelism > shardCount {
		parallelism = shardCount
	}

	pool, err := ants.NewPool(parallelism)
	if err != nil {
		return err
	}
	defer pool.Release()

	var (
		wg      sync.WaitGroup
		firstMu sync.Mutex
		first   error
	)

	setError := func(err error) {
		if err == nil {
			return
		}
		firstMu.Lock()
		if first == nil {
			first = err
		}
		firstMu.Unlock()
	}

	for _, shard := range bh.shards {
		if shard == nil {
			continue
		}
		hs := shard
		wg.Add(1)
		if err := pool.Submit(func() {
			defer wg.Done()
			hs.beginIteration()
			defer hs.endIteration()
			if err := fn(hs); err != nil {
				setError(err)
			}
		}); err != nil {
			wg.Done()
			setError(err)
			break
		}
	}

	wg.Wait()
	return first
}

func (bh *branchHashmap) Project(keyCols []int, parallelism int) (BranchHashmap, error) {
	return bh.projectInternal(context.Background(), keyCols, parallelism, false)
}

func (bh *branchHashmap) Migrate(ctx context.Context, keyCols []int, parallelism int) (BranchHashmap, error) {
	return bh.projectInternal(ctx, keyCols, parallelism, true)
}

func (bh *branchHashmap) projectInternal(ctx context.Context, keyCols []int, parallelism int, consume bool) (BranchHashmap, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if bh.ItemCount() == 0 {
		return NewBranchHashmap()
	}

	if len(keyCols) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("branchHashmap requires at least one key column for Project")
	}

	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return nil, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
	}
	valueTypes := cloneTypesFromSlice(bh.valueTypes)
	shardCount := bh.shardCount
	allocator := bh.allocator
	spillRoot := bh.spillRoot
	spillBucketCount := bh.spillBucketCount
	spillSegmentMaxBytes := bh.spillSegmentMaxBytes
	bh.metaMu.RUnlock()

	if len(valueTypes) == 0 {
		return nil, moerr.NewInvalidInputNoCtx("branchHashmap Project requires existing value types")
	}
	newKeyTypes := make([]types.Type, len(keyCols))
	seen := make(map[int]struct{}, len(keyCols))
	for i, idx := range keyCols {
		if idx < 0 || idx >= len(valueTypes) {
			return nil, moerr.NewInvalidInputNoCtxf("key column index %d out of range", idx)
		}
		if _, ok := seen[idx]; ok {
			return nil, moerr.NewInvalidInputNoCtx("duplicate key column index in Project")
		}
		seen[idx] = struct{}{}
		newKeyTypes[i] = valueTypes[idx]
	}

	targetIface, err := NewBranchHashmap(
		WithBranchHashmapAllocator(allocator),
		WithBranchHashmapMetadataBudget(bh.metadataBudget),
		WithBranchHashmapSpillRoot(spillRoot),
		WithBranchHashmapSpillBucketCount(int(spillBucketCount)),
		WithBranchHashmapSpillSegmentMaxBytes(spillSegmentMaxBytes),
		WithBranchHashmapShardCount(shardCount),
	)
	if err != nil {
		return nil, err
	}
	target, ok := targetIface.(*branchHashmap)
	if !ok {
		return nil, moerr.NewInternalErrorNoCtx("unexpected BranchHashmap implementation")
	}
	target.metaMu.Lock()
	target.valueTypes = cloneTypesFromSlice(valueTypes)
	target.keyTypes = cloneTypesFromSlice(newKeyTypes)
	target.keyCols = cloneInts(keyCols)
	target.metaMu.Unlock()

	batchBytes := projectBatchBytes / max(1, shardCount)
	err = bh.forEachShardParallel(func(shard *hashShard) error {
		staged := preparedRows{hashmap: target, shardEntries: make([][]int, target.shardCount)}
		defer staged.reset()
		keyPacker := target.getPacker()
		defer target.putPacker(keyPacker)

		copyRow := consume || shard.spill != nil
		err := shard.iterateUnsafe(ctx, func(_, row []byte) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			tuple, err := types.Unpack(row)
			if err != nil {
				return err
			}
			if len(tuple) != len(valueTypes) {
				return moerr.NewInvalidInputNoCtxf("unexpected row width %d, want %d", len(tuple), len(valueTypes))
			}
			keyPacker.Reset()
			for _, colIdx := range keyCols {
				if err := encodeDecodedValue(keyPacker, valueTypes[colIdx], tuple[colIdx]); err != nil {
					return err
				}
			}
			key := keyPacker.GetBuf()
			rowBytes := len(key) + len(row)
			if len(staged.rows) >= putBatchSize || staged.payloadBytes > 0 && staged.payloadBytes+rowBytes > batchBytes {
				if err := staged.flush(ctx); err != nil {
					return err
				}
			}
			return staged.add(ctx, key, row, copyRow)
		}, consume)
		if err != nil {
			return err
		}
		return staged.flush(ctx)
	}, parallelism)
	if err != nil {
		_ = target.Close()
		return nil, err
	}
	return target, nil
}

func (bh *branchHashmap) ItemCount() int64 {
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return 0
	}
	shards := bh.shards
	bh.metaMu.RUnlock()

	var total int64
	for _, shard := range shards {
		if shard == nil {
			continue
		}
		total += shard.itemCount()
	}
	return total
}

func (bh *branchHashmap) CanProbeInMemory() bool {
	bh.metaMu.RLock()
	if bh.closed {
		bh.metaMu.RUnlock()
		return false
	}
	shards := bh.shards
	bh.metaMu.RUnlock()

	for _, shard := range shards {
		shard.lock()
		spilled := shard.spill != nil
		shard.unlock()
		if spilled {
			return false
		}
	}
	return true
}

func (bh *branchHashmap) ShardCount() int {
	bh.metaMu.RLock()
	defer bh.metaMu.RUnlock()
	if bh.closed {
		return 0
	}
	return len(bh.shards)
}

type shardCursor struct {
	shard *hashShard
}

func (sc *shardCursor) ShardID() int {
	if sc == nil || sc.shard == nil {
		return -1
	}
	return sc.shard.id
}

func (sc *shardCursor) ForEach(ctx context.Context, fn func(key []byte, row []byte) error) error {
	if fn == nil || sc == nil || sc.shard == nil {
		return nil
	}
	return sc.shard.iterateUnsafe(ctx, fn, false)
}

func (sc *shardCursor) ForEachBySpillBucket(ctx context.Context, fn func(key []byte, row []byte) error) error {
	if fn == nil || sc == nil || sc.shard == nil {
		return nil
	}
	shard := sc.shard
	if !shard.iterating {
		return moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	if shard.spill == nil || shard.mem.count == 0 {
		return shard.iterateUnsafe(ctx, fn, false)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// Keep small probe batches local to a spill bucket even when the
	// in-memory rows arrived in a different order.
	memoryByBucket := make([][]int32, shard.spill.bucketCount)
	for idx := range shard.mem.entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry := &shard.mem.entries[idx]
		if entry.inUse {
			bucket := shard.spill.bucketID(entry.hash)
			memoryByBucket[bucket] = append(memoryByBucket[bucket], int32(idx))
		}
	}
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	defer scan.close()
	for bucket, entries := range memoryByBucket {
		for _, idx := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry := &shard.mem.entries[idx]
			if entry.inUse {
				if err := fn(entry.keyBytes(), entry.valueBytes()); err != nil {
					return err
				}
			}
		}
		if err := shard.spill.forEachEntry(ctx, uint32(bucket), &scan, fn); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (sc *shardCursor) VisitEncodedRows(
	ctx context.Context, keys [][]byte, visit func(int, []byte) error,
) error {
	if sc == nil || sc.shard == nil || !sc.shard.iterating {
		return moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	shard := sc.shard
	probes := newEncodedProbes(keys)
	refs := make([]*keyProbe, len(probes))
	for i := range probes {
		if err := ctx.Err(); err != nil {
			return err
		}
		probe := &probes[i]
		refs[i] = probe
		rows, _, _ := shard.mem.collect(probe.hash, probe.key, nil, false, true)
		for _, row := range rows {
			if err := visit(i, row); err != nil {
				return err
			}
		}
	}
	if shard.spill == nil {
		return nil
	}
	return visitSpilledRows(ctx, shard, refs, func(indices []int, row []byte) error {
		for _, idx := range indices {
			if err := visit(idx, row); err != nil {
				return err
			}
		}
		return nil
	})
}

func (sc *shardCursor) RemoveEncodedKeysMatching(
	ctx context.Context, keys [][]byte, match func(int, []byte) (bool, error),
) ([]int, error) {
	if sc == nil || sc.shard == nil || !sc.shard.iterating {
		return nil, moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	return removeMatchingEncodedRows(ctx, keys, match, func(ctx context.Context, probes []keyProbe) error {
		refs := make([]*keyProbe, len(probes))
		for i := range probes {
			refs[i] = &probes[i]
		}
		_, err := sc.shard.popProbesStreamLocked(ctx, refs, nil)
		return err
	})
}

func (sc *shardCursor) GetByEncodedKey(ctx context.Context, encodedKey []byte) (GetResult, error) {
	var result GetResult
	if sc == nil || sc.shard == nil {
		return result, nil
	}
	rows, err := sc.shard.getRowsDuringIteration(ctx, hashKey(encodedKey), encodedKey)
	if err != nil {
		return result, err
	}
	result.Rows = rows
	result.Exists = len(rows) > 0
	return result, nil
}

func (sc *shardCursor) PopByEncodedKey(ctx context.Context, encodedKey []byte, removeAll bool) (GetResult, error) {
	var result GetResult
	if sc == nil || sc.shard == nil {
		return result, nil
	}
	rows, err := sc.shard.popRowsDuringIteration(ctx, hashKey(encodedKey), encodedKey, removeAll)
	if err != nil {
		return result, err
	}
	result.Rows = rows
	result.Exists = len(rows) > 0
	return result, nil
}

func (sc *shardCursor) PopByEncodedKeyValue(ctx context.Context, encodedKey []byte, encodedValue []byte, removeAll bool) (int, error) {
	if sc == nil || sc.shard == nil {
		return 0, nil
	}
	return sc.shard.popRowsByValueDuringIteration(ctx, hashKey(encodedKey), encodedKey, encodedValue, removeAll)
}
func (bh *branchHashmap) DecodeRow(data []byte) (types.Tuple, []types.Type, error) {
	t, err := types.Unpack(data)
	//bh.metaMu.RLock()
	//valueTypes := bh.valueTypes
	//bh.metaMu.RUnlock()
	return t, nil, err
}
func (bh *branchHashmap) Close() error {
	bh.metaMu.Lock()
	if bh.closed {
		bh.metaMu.Unlock()
		return nil
	}
	bh.closed = true
	bh.metaMu.Unlock()

	var firstErr error
	var agg spillSnapshot
	var hadStats bool
	for _, shard := range bh.shards {
		if shard == nil {
			continue
		}
		if snapshot := shard.snapshotSpillStats(); snapshot.hasData() {
			agg.merge(snapshot)
			hadStats = true
		}
		if err := shard.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if hadStats {
		logutil.Infof("%s", agg.summary("branchHashmap"))
	}

	return firstErr
}

// hashShard owns shard-local state and serialization.
type hashShard struct {
	id        int
	spillRoot string

	mem      *memStore
	memInUse uint64

	spill                *spillStore
	spillDir             string
	spillBucketCount     uint32
	spillSegmentMaxBytes uint64

	items int64

	mu        sync.Mutex
	cond      *sync.Cond
	iterating bool
}

func newHashShard(id int, spillRoot string, spillBucketCount uint32, spillSegmentMaxBytes uint64) *hashShard {
	hs := &hashShard{
		id:                   id,
		spillRoot:            spillRoot,
		mem:                  newMemStore(),
		spillBucketCount:     spillBucketCount,
		spillSegmentMaxBytes: spillSegmentMaxBytes,
	}
	if hs.spillBucketCount == 0 {
		hs.spillBucketCount = 1
	}
	hs.spillBucketCount = normalizeBucketCount(hs.spillBucketCount)
	hs.cond = sync.NewCond(&hs.mu)
	return hs
}

func (hs *hashShard) lock() {
	hs.mu.Lock()
	for hs.iterating {
		hs.cond.Wait()
	}
}

func (hs *hashShard) unlock() {
	hs.mu.Unlock()
}

func (hs *hashShard) beginIteration() {
	hs.mu.Lock()
	for hs.iterating {
		hs.cond.Wait()
	}
	hs.iterating = true
	hs.mu.Unlock()
}

func (hs *hashShard) endIteration() {
	hs.mu.Lock()
	hs.iterating = false
	hs.mu.Unlock()
	hs.cond.Broadcast()
}

func (hs *hashShard) storeEntriesLocked(ctx context.Context, entries []memEntry, indices []int) error {
	if hs.mem.budget != nil && !hs.mem.ensureCapacity(len(indices)) {
		rows := make([]spillEntry, 0, len(indices))
		for _, i := range indices {
			entry := &entries[i]
			rows = append(rows, spillEntry{hash: entry.hash, key: entry.keyBytes(), value: entry.valueBytes()})
		}
		err := hs.appendSpilledEntriesLocked(ctx, rows)
		for _, i := range indices {
			entries[i].block.release()
		}
		return err
	}
	for _, i := range indices {
		entry := entries[i]
		hs.mem.insert(entry)
		hs.memInUse += entry.size()
	}
	atomic.AddInt64(&hs.items, int64(len(indices)))
	return nil
}

func (hs *hashShard) appendSpilledEntriesLocked(ctx context.Context, rows []spillEntry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	store, err := hs.ensureSpillStore()
	if err != nil {
		return err
	}
	grouped := make(map[uint32][]spillEntry, min(len(rows), int(store.bucketCount)))
	for _, row := range rows {
		bucket := store.bucketID(row.hash)
		grouped[bucket] = append(grouped[bucket], row)
	}
	for bucket, entries := range grouped {
		if err := ctx.Err(); err != nil {
			return err
		}
		written, err := store.appendEntries(ctx, bucket, entries)
		atomic.AddInt64(&hs.items, int64(written))
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}
func (hs *hashShard) getRows(ctx context.Context, hash uint64, key []byte) ([][]byte, error) {
	hs.lock()
	defer hs.unlock()
	return hs.getRowsUnsafe(ctx, hash, key)
}

func (hs *hashShard) getRowsDuringIteration(ctx context.Context, hash uint64, key []byte) ([][]byte, error) {
	if !hs.iterating {
		return nil, moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	return hs.getRowsUnsafe(ctx, hash, key)
}

func (hs *hashShard) getRowsUnsafe(ctx context.Context, hash uint64, key []byte) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows, _, _ := hs.mem.collect(hash, key, nil, false, true)
	if hs.spill != nil {
		if err := hs.spill.collect(ctx, hs.spill.bucketID(hash), hash, key, &rows, nil, true, scanReasonGet); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func (hs *hashShard) popRows(ctx context.Context, hash uint64, key []byte, removeAll bool) ([][]byte, error) {
	hs.lock()
	defer hs.unlock()
	return hs.popRowsUnsafe(ctx, hash, key, removeAll)
}

func (hs *hashShard) popRowsByValue(ctx context.Context, hash uint64, key []byte, value []byte, removeAll bool) (int, error) {
	hs.lock()
	defer hs.unlock()
	return hs.popRowsByValueUnsafe(ctx, hash, key, value, removeAll)
}

func (hs *hashShard) popRowsDuringIteration(ctx context.Context, hash uint64, key []byte, removeAll bool) ([][]byte, error) {
	if !hs.iterating {
		return nil, moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	return hs.popRowsUnsafe(ctx, hash, key, removeAll)
}

func (hs *hashShard) popRowsByValueDuringIteration(ctx context.Context, hash uint64, key []byte, value []byte, removeAll bool) (int, error) {
	if !hs.iterating {
		return 0, moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	return hs.popRowsByValueUnsafe(ctx, hash, key, value, removeAll)
}

func (hs *hashShard) popRowsUnsafe(ctx context.Context, hash uint64, key []byte, removeAll bool) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan := newRemovalPlan(removeAll)
	rows, removedBytes, _ := hs.mem.collect(hash, key, plan, true, true)
	hs.memInUse -= removedBytes
	var err error
	if hs.spill != nil && plan.hasRemaining() {
		err = hs.spill.collect(ctx, hs.spill.bucketID(hash), hash, key, &rows, plan, true, scanReasonPop)
	}
	if plan.removed > 0 {
		atomic.AddInt64(&hs.items, -int64(plan.removed))
	}
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (hs *hashShard) popRowsByValueUnsafe(ctx context.Context, hash uint64, key []byte, value []byte, removeAll bool) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	matchValue := value
	if removeAll && len(value) > 0 {
		matchValue = make([]byte, len(value))
		copy(matchValue, value)
	}
	plan := newValueRemovalPlan(removeAll, matchValue)
	_, removedBytes, _ := hs.mem.collect(hash, key, plan, false, false)
	hs.memInUse -= removedBytes
	var err error
	if hs.spill != nil && plan.hasRemaining() {
		var unused [][]byte
		err = hs.spill.collect(ctx, hs.spill.bucketID(hash), hash, key, &unused, plan, false, scanReasonPopValue)
	}
	if plan.removed > 0 {
		atomic.AddInt64(&hs.items, -int64(plan.removed))
	}
	if err != nil {
		return 0, err
	}
	return plan.removed, nil
}

func (hs *hashShard) spillLocked(ctx context.Context, required uint64) (evicted, reclaimed uint64, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	if required == 0 || hs.mem.count == 0 {
		return
	}
	var (
		minRequired = max(mpool.MB, required)
	)
	store, err := hs.ensureSpillStore()
	if err != nil {
		return 0, 0, err
	}
	entries, _ := hs.mem.pickEvictionEntries(minRequired)
	if len(entries) == 0 {
		return 0, 0, nil
	}
	type eviction struct {
		rows    []spillEntry
		indices []int32
	}
	grouped := make(map[uint32]*eviction, min(len(entries), int(store.bucketCount)))
	for _, idx := range entries {
		entry := &hs.mem.entries[idx]
		bucketID := store.bucketID(entry.hash)
		group := grouped[bucketID]
		if group == nil {
			group = &eviction{}
			grouped[bucketID] = group
		}
		group.rows = append(group.rows, spillEntry{
			hash:  entry.hash,
			key:   entry.keyBytes(),
			value: entry.valueBytes(),
		})
		group.indices = append(group.indices, idx)
	}
	for bucketID, group := range grouped {
		written, writeErr := store.appendEntries(ctx, bucketID, group.rows)
		// Commit the rows written before cancellation. Leaving a copy in memory
		// would cause a later pop to find the same row twice.
		for _, idx := range group.indices[:written] {
			entryBytes, bufferBytes := hs.mem.removeEntry(idx)
			hs.memInUse -= entryBytes
			evicted += entryBytes
			reclaimed += bufferBytes
		}
		if writeErr != nil {
			return evicted, reclaimed, writeErr
		}
	}
	return
}

func (hs *hashShard) ensureSpillStore() (*spillStore, error) {
	if hs.spill != nil {
		return hs.spill, nil
	}
	if err := hs.ensureSpillDir(); err != nil {
		return nil, err
	}
	store, err := newSpillStore(hs.spillDir, hs.spillBucketCount, hs.spillSegmentMaxBytes)
	if err != nil {
		return nil, err
	}
	store.budget = hs.mem.budget
	hs.spill = store
	return store, nil
}

func (hs *hashShard) ensureSpillDir() error {
	if hs.spillDir != "" {
		return nil
	}
	if hs.spillRoot != "" {
		if err := os.MkdirAll(hs.spillRoot, 0o755); err != nil {
			return err
		}
	}
	root := hs.spillRoot
	if root == "" {
		root = os.TempDir()
	}
	dir, err := os.MkdirTemp(root, fmt.Sprintf("branch-hashmap-shard-%d-*", hs.id))
	if err != nil {
		return err
	}
	hs.spillDir = dir
	return nil
}
func (hs *hashShard) close() error {
	hs.lock()
	defer hs.unlock()

	var firstErr error
	if hs.mem != nil {
		for idx := range hs.mem.entries {
			entry := &hs.mem.entries[idx]
			if !entry.inUse {
				continue
			}
			hs.memInUse -= entry.size()
			if entry.block != nil {
				entry.block.release()
			}
		}
		if hs.mem.budget != nil {
			hs.mem.budget.Release(memMetadataBytes(len(hs.mem.index), cap(hs.mem.entries)))
		}
		hs.mem = newMemStore()
	}
	hs.memInUse = 0

	if hs.spill != nil {
		if err := hs.spill.close(); err != nil {
			firstErr = err
		}
		hs.spill = nil
	}

	if hs.spillDir != "" {
		if err := os.RemoveAll(hs.spillDir); err != nil && firstErr == nil {
			firstErr = err
		}
		hs.spillDir = ""
	}
	atomic.StoreInt64(&hs.items, 0)
	return firstErr
}

func (hs *hashShard) snapshotSpillStats() spillSnapshot {
	if hs == nil || hs.spill == nil {
		return spillSnapshot{}
	}
	ss := hs.spill.stats
	snap := spillSnapshot{
		spilledEntries:      ss.spilledEntries,
		spilledPayloadBytes: ss.spilledPayloadBytes,
		spilledBytes:        ss.spilledBytes,
		bucketScans:         ss.bucketScans,
		bucketScanBytes:     ss.bucketScanBytes,
		bucketScanEntries:   ss.bucketScanEntries,
		matchedEntries:      ss.matchedEntries,
		matchedBytes:        ss.matchedBytes,
		removedEntries:      ss.removedEntries,
		removedBytes:        ss.removedBytes,
		getProbeKeys:        ss.getProbeKeys,
		getBucketScans:      ss.getBucketScans,
		popProbeKeys:        ss.popProbeKeys,
		popBucketScans:      ss.popBucketScans,
		popValueProbeKeys:   ss.popValueProbeKeys,
		popValueBucketScans: ss.popValueBucketScans,
		forEachBucketScans:  ss.forEachBucketScans,
		bucketCount:         hs.spill.bucketCount,
	}
	var (
		maxSegments uint64
		segments    uint64
		bucketsUsed uint64
	)
	for _, bucket := range hs.spill.buckets {
		segCount := bucket.segmentCount
		segments += segCount
		if segCount > maxSegments {
			maxSegments = segCount
		}
		if bucket.rowCount > 0 {
			bucketsUsed++
		}
	}
	snap.segmentsTotal = segments
	snap.maxSegmentsPerBucket = maxSegments
	snap.bucketsUsed = bucketsUsed

	for _, scanCount := range ss.scanPerBucket {
		if scanCount == 0 {
			continue
		}
		snap.bucketsScanned++
		if scanCount > 1 {
			snap.repeatedBucketScans += scanCount - 1
		}
	}
	return snap
}
func (bh *branchHashmap) allocateBuffer(ctx context.Context, size uint64) ([]byte, malloc.Deallocator, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	buf, deallocator, err := bh.allocator.Allocate(size, malloc.NoClear)
	if err != nil {
		return nil, nil, err
	}
	if buf == nil {
		bh.metaMu.RLock()
		if bh.closed {
			bh.metaMu.RUnlock()
			return nil, nil, moerr.NewInternalErrorNoCtx("branchHashmap is closed")
		}
		err = bh.spill(ctx, size)
		bh.metaMu.RUnlock()
		if err != nil {
			return nil, nil, err
		}
		buf, deallocator, err = bh.allocator.Allocate(size, malloc.NoClear)
		if err != nil {
			return nil, nil, err
		}
		if buf == nil {
			return nil, nil, moerr.NewMPoolCapacityNoCtxf(
				"branchHashmap failed to allocate %d bytes after spilling", size,
			)
		}
	}
	return buf, deallocator, nil
}

func (bh *branchHashmap) spill(ctx context.Context, required uint64) error {
	if required == 0 {
		return nil
	}
	var freed uint64
	for freed < required {
		progressed := false
		for _, shard := range bh.shards {
			if shard == nil {
				continue
			}
			shard.lock()
			evicted, released, err := shard.spillLocked(ctx, required-freed)
			shard.unlock()
			if err != nil {
				return err
			}
			freed += released
			if evicted > 0 {
				progressed = true
			}
			if freed >= required {
				break
			}
		}
		if !progressed {
			break
		}
	}
	// The allocator may already have some free space. Retry allocation after
	// exhausting eligible entries even when they freed less than required.
	return ctx.Err()
}
func (bh *branchHashmap) validatePutTypesLocked(vecs []*vector.Vector, keyCols []int) error {
	if len(vecs) != len(bh.valueTypes) {
		return moerr.NewInvalidInputNoCtx("vector count changed between PutByVectors calls")
	}
	for i, vec := range vecs {
		if !sameStorageType(*vec.GetType(), bh.valueTypes[i]) {
			return moerr.NewInvalidInputNoCtxf("vector type mismatch at column %d", i)
		}
	}
	if len(keyCols) != len(bh.keyTypes) {
		return moerr.NewInvalidInputNoCtx("key column count changed between PutByVectors calls")
	}
	for i, idx := range keyCols {
		if idx < 0 || idx >= len(vecs) {
			return moerr.NewInvalidInputNoCtxf("key column index %d out of range", idx)
		}
		if !sameStorageType(*vecs[idx].GetType(), bh.keyTypes[i]) {
			return moerr.NewInvalidInputNoCtxf("key column type mismatch at index %d", i)
		}
		if bh.keyCols[i] != idx {
			return moerr.NewInvalidInputNoCtx("key column indexes changed between PutByVectors calls")
		}
	}
	return nil
}

func (bh *branchHashmap) getPacker() *types.Packer {
	if v := bh.packerPool.Get(); v != nil {
		p := v.(*types.Packer)
		p.Reset()
		return p
	}
	return types.NewPacker()
}

func (bh *branchHashmap) putPacker(p *types.Packer) {
	p.Reset()
	bh.packerPool.Put(p)
}

func (bh *branchHashmap) getPreparedEntryBatch(capacity int) []preparedEntry {
	if capacity <= 0 {
		capacity = 1
	}
	if v := bh.entryBatchPool.Get(); v != nil {
		batchPtr := v.(*[]preparedEntry)
		batch := *batchPtr
		if cap(batch) < capacity {
			return make([]preparedEntry, 0, capacity)
		}
		return batch[:0]
	}
	return make([]preparedEntry, 0, capacity)
}

func (bh *branchHashmap) putPreparedEntryBatch(batch []preparedEntry) {
	for i := range batch {
		batch[i].key = nil
		batch[i].value = nil
	}
	batch = batch[:0]
	bh.entryBatchPool.Put(&batch)
}

func hashKey(key []byte) uint64 {
	if len(key) == 0 {
		// The batch hasher requires a non-empty input. Empty raw keys still
		// participate in the same exact key comparisons as all other keys.
		return branchHashSeed
	}
	rows := [][]byte{key}
	states := [][3]uint64{{}}
	hashtable.BytesBatchGenHashStatesWithSeed(&rows[0], &states[0], 1, branchHashSeed)
	return states[0][0]
}

func normalizeBucketCount(n uint32) uint32 {
	if n <= 1 {
		return 1
	}
	n--
	n |= n >> 1
	n |= n >> 2
	n |= n >> 4
	n |= n >> 8
	n |= n >> 16
	n++
	return n
}

func cloneTypes(vecs []*vector.Vector) []types.Type {
	ret := make([]types.Type, len(vecs))
	for i, vec := range vecs {
		ret[i] = *vec.GetType()
	}
	return ret
}

func cloneTypesFromSlice(typesIn []types.Type) []types.Type {
	if len(typesIn) == 0 {
		return nil
	}
	out := make([]types.Type, len(typesIn))
	copy(out, typesIn)
	return out
}

func cloneInts(in []int) []int {
	if len(in) == 0 {
		return nil
	}
	out := make([]int, len(in))
	copy(out, in)
	return out
}

func encodeRow(p *types.Packer, vecs []*vector.Vector, cols []int, row int) error {
	for _, col := range cols {
		vec := vecs[col]
		if vec.IsNull(uint64(row)) {
			p.EncodeNull()
			continue
		}
		if err := encodeValue(p, vec, row); err != nil {
			return err
		}
	}
	return nil
}

// SelectRowsByEncodedPrimaryKey probes encoded keys using the same key
// encoding as PutByVectors. contains must not retain its input.
func SelectRowsByEncodedPrimaryKey(pk *vector.Vector, contains func([]byte) bool) ([]int64, error) {
	packer := types.NewPacker()
	defer packer.Close()
	vecs := []*vector.Vector{pk}
	columns := []int{0}
	var selected []int64
	for row := range pk.Length() {
		packer.Reset()
		if err := encodeRow(packer, vecs, columns, row); err != nil {
			return nil, err
		}
		if contains(packer.GetBuf()) {
			selected = append(selected, int64(row))
		}
	}
	return selected, nil
}

func encodeDecodedValue(p *types.Packer, typ types.Type, v any) error {
	if v == nil {
		p.EncodeNull()
		return nil
	}
	switch typ.Oid {
	case types.T_bool:
		val, ok := v.(bool)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected bool value")
		}
		p.EncodeBool(val)
	case types.T_int8:
		val, ok := v.(int8)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected int8 value")
		}
		p.EncodeInt8(val)
	case types.T_int16:
		val, ok := v.(int16)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected int16 value")
		}
		p.EncodeInt16(val)
	case types.T_int32:
		val, ok := v.(int32)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected int32 value")
		}
		p.EncodeInt32(val)
	case types.T_int64:
		val, ok := v.(int64)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected int64 value")
		}
		p.EncodeInt64(val)
	case types.T_uint8:
		val, ok := v.(uint8)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected uint8 value")
		}
		p.EncodeUint8(val)
	case types.T_uint16:
		val, ok := v.(uint16)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected uint16 value")
		}
		p.EncodeUint16(val)
	case types.T_uint32:
		val, ok := v.(uint32)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected uint32 value")
		}
		p.EncodeUint32(val)
	case types.T_uint64:
		val, ok := v.(uint64)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected uint64 value")
		}
		p.EncodeUint64(val)
	case types.T_float32:
		val, ok := v.(float32)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected float32 value")
		}
		p.EncodeFloat32(val)
	case types.T_float64:
		val, ok := v.(float64)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected float64 value")
		}
		p.EncodeFloat64(val)
	case types.T_date:
		val, ok := v.(types.Date)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected date value")
		}
		p.EncodeDate(val)
	case types.T_time:
		val, ok := v.(types.Time)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected time value")
		}
		p.EncodeTime(val)
	case types.T_datetime:
		val, ok := v.(types.Datetime)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected datetime value")
		}
		p.EncodeDatetime(val)
	case types.T_timestamp:
		val, ok := v.(types.Timestamp)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected timestamp value")
		}
		p.EncodeTimestamp(val)
	case types.T_year:
		val, ok := v.(types.MoYear)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected year value")
		}
		p.EncodeMoYear(val)
	case types.T_decimal64:
		val, ok := v.(types.Decimal64)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected decimal64 value")
		}
		p.EncodeDecimal64(val)
	case types.T_decimal128:
		val, ok := v.(types.Decimal128)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected decimal128 value")
		}
		p.EncodeDecimal128(val)
	case types.T_decimal256:
		return encodeDecodedDecimal256(p, v)
	case types.T_uuid:
		val, ok := v.(types.Uuid)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected uuid value")
		}
		p.EncodeUuid(val)
	case types.T_bit:
		val, ok := v.(uint64)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected bit value")
		}
		p.EncodeBit(val)
	case types.T_enum:
		switch val := v.(type) {
		case types.Enum:
			p.EncodeEnum(val)
		case uint16:
			p.EncodeEnum(types.Enum(val))
		default:
			return moerr.NewInvalidInputNoCtx("expected enum value")
		}
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_json,
		types.T_binary, types.T_varbinary, types.T_datalink,
		types.T_array_float32, types.T_array_float64, types.T_TS:
		bytesVal, ok := v.([]byte)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected byte slice value")
		}
		p.EncodeStringType(bytesVal)
	default:
		bytesVal, ok := v.([]byte)
		if !ok {
			return moerr.NewInvalidInputNoCtx("expected byte slice value")
		}
		p.EncodeStringType(bytesVal)
	}
	return nil
}

func encodeDecodedDecimal256(p *types.Packer, v any) error {
	switch val := v.(type) {
	case types.Decimal256:
		p.EncodeStringType(types.EncodeDecimal256(&val))
	case []byte:
		if len(val) != types.Decimal256Size {
			return moerr.NewInvalidInputNoCtxf("expected decimal256 raw bytes length %d, got %d", types.Decimal256Size, len(val))
		}
		p.EncodeStringType(val)
	default:
		return moerr.NewInvalidInputNoCtx("expected decimal256 value")
	}
	return nil
}

func encodeValue(p *types.Packer, vec *vector.Vector, row int) error {
	switch vec.GetType().Oid {
	case types.T_bool:
		v := vector.GetFixedAtNoTypeCheck[bool](vec, row)
		p.EncodeBool(v)
	case types.T_int8:
		v := vector.GetFixedAtNoTypeCheck[int8](vec, row)
		p.EncodeInt8(v)
	case types.T_int16:
		v := vector.GetFixedAtNoTypeCheck[int16](vec, row)
		p.EncodeInt16(v)
	case types.T_int32:
		v := vector.GetFixedAtNoTypeCheck[int32](vec, row)
		p.EncodeInt32(v)
	case types.T_int64:
		v := vector.GetFixedAtNoTypeCheck[int64](vec, row)
		p.EncodeInt64(v)
	case types.T_uint8:
		v := vector.GetFixedAtNoTypeCheck[uint8](vec, row)
		p.EncodeUint8(v)
	case types.T_uint16:
		v := vector.GetFixedAtNoTypeCheck[uint16](vec, row)
		p.EncodeUint16(v)
	case types.T_uint32:
		v := vector.GetFixedAtNoTypeCheck[uint32](vec, row)
		p.EncodeUint32(v)
	case types.T_uint64:
		v := vector.GetFixedAtNoTypeCheck[uint64](vec, row)
		p.EncodeUint64(v)
	case types.T_float32:
		v := vector.GetFixedAtNoTypeCheck[float32](vec, row)
		p.EncodeFloat32(v)
	case types.T_float64:
		v := vector.GetFixedAtNoTypeCheck[float64](vec, row)
		p.EncodeFloat64(v)
	case types.T_date:
		v := vector.GetFixedAtNoTypeCheck[types.Date](vec, row)
		p.EncodeDate(v)
	case types.T_time:
		v := vector.GetFixedAtNoTypeCheck[types.Time](vec, row)
		p.EncodeTime(v)
	case types.T_datetime:
		v := vector.GetFixedAtNoTypeCheck[types.Datetime](vec, row)
		p.EncodeDatetime(v)
	case types.T_timestamp:
		v := vector.GetFixedAtNoTypeCheck[types.Timestamp](vec, row)
		p.EncodeTimestamp(v)
	case types.T_year:
		v := vector.GetFixedAtNoTypeCheck[types.MoYear](vec, row)
		p.EncodeMoYear(v)
	case types.T_decimal64:
		v := vector.GetFixedAtNoTypeCheck[types.Decimal64](vec, row)
		p.EncodeDecimal64(v)
	case types.T_decimal128:
		v := vector.GetFixedAtNoTypeCheck[types.Decimal128](vec, row)
		p.EncodeDecimal128(v)
	case types.T_decimal256:
		raw := vec.GetRawBytesAt(row)
		tmp := make([]byte, len(raw))
		copy(tmp, raw)
		p.EncodeStringType(tmp)
	case types.T_uuid:
		v := vector.GetFixedAtNoTypeCheck[types.Uuid](vec, row)
		p.EncodeUuid(v)
	case types.T_bit:
		v := vector.GetFixedAtNoTypeCheck[uint64](vec, row)
		p.EncodeBit(v)
	case types.T_enum:
		v := vector.GetFixedAtNoTypeCheck[types.Enum](vec, row)
		p.EncodeEnum(v)
	case types.T_char, types.T_varchar, types.T_blob, types.T_text, types.T_json,
		types.T_binary, types.T_varbinary, types.T_datalink,
		types.T_array_float32, types.T_array_float64:
		p.EncodeStringType(vec.GetBytesAt(row))
	case types.T_TS:
		v := vector.GetFixedAtNoTypeCheck[types.TS](vec, row)
		p.EncodeStringType(v[:])
	default:
		raw := vec.GetRawBytesAt(row)
		tmp := make([]byte, len(raw))
		copy(tmp, raw)
		p.EncodeStringType(tmp)
	}
	return nil
}

type preparedEntry struct {
	key   []byte
	value []byte
}

type entryBlock struct {
	buf         []byte
	deallocator malloc.Deallocator
	remaining   atomic.Int32
}

// release reports bytes returned to the allocator, which may require
// releasing references in several different shards.
func (eb *entryBlock) release() uint64 {
	if eb == nil {
		return 0
	}
	for {
		cur := eb.remaining.Load()
		if cur <= 0 {
			return 0
		}
		if eb.remaining.CompareAndSwap(cur, cur-1) {
			if cur-1 == 0 && eb.deallocator != nil {
				size := uint64(len(eb.buf))
				eb.deallocator.Deallocate()
				eb.deallocator = nil
				eb.buf = nil
				return size
			}
			return 0
		}
	}
}

const (
	memSlotEmpty     int32 = -1
	memSlotTombstone int32 = -2
)

type memEntry struct {
	hash    uint64
	keyOff  uint32
	keyLen  uint32
	valOff  uint32
	valLen  uint32
	block   *entryBlock
	slot    int32
	lruPrev int32
	lruNext int32
	inUse   bool
}

func (e *memEntry) keyBytes() []byte {
	if e == nil || e.keyLen == 0 || e.block == nil {
		return nil
	}
	start := int(e.keyOff)
	end := start + int(e.keyLen)
	return e.block.buf[start:end]
}

func (e *memEntry) valueBytes() []byte {
	if e == nil || e.valLen == 0 || e.block == nil {
		return nil
	}
	start := int(e.valOff)
	end := start + int(e.valLen)
	return e.block.buf[start:end]
}

func (e *memEntry) size() uint64 {
	return uint64(e.keyLen + e.valLen)
}

type memStore struct {
	budget     BranchHashmapMetadataBudget
	index      []int32
	entries    []memEntry
	freeList   []int32
	count      int
	tombstones int
	lruHead    int32
	lruTail    int32
}

func newMemStore() *memStore {
	return &memStore{
		lruHead: -1,
		lruTail: -1,
	}
}

var (
	memIndexSlotBytes = int64(reflect.TypeFor[int32]().Size())
	// A resident entry can retain its own block and one freelist slot.
	memMetadataEntryBytes = int64(reflect.TypeFor[memEntry]().Size()+reflect.TypeFor[entryBlock]().Size()) + memIndexSlotBytes
)

func memMetadataBytes(slots, entries int) int64 {
	return int64(slots)*memIndexSlotBytes + int64(entries)*memMetadataEntryBytes
}

func (ms *memStore) ensureCapacity(additional int) bool {
	needed := ms.count + additional
	slots := len(ms.index)
	// Give compaction headroom above the live-row growth threshold. Otherwise
	// eviction and insertion near that threshold rebuild the index for each tombstone.
	compact := needed+ms.tombstones > slots*8/10
	if needed <= slots*7/10 && !compact && (ms.budget == nil || needed <= cap(ms.entries)) {
		return true
	}
	newSlots := max(slots, defaultMemIndexSize)
	for needed > newSlots*7/10 {
		newSlots *= 2
	}
	var released int64
	if ms.budget != nil {
		reserveSlots, oldSlots := 0, 0
		if newSlots > slots {
			reserveSlots, oldSlots = newSlots, slots
		}
		reserveEntries, oldEntries := 0, 0
		if capacity := cap(ms.entries); needed > capacity {
			reserveEntries, oldEntries = max(needed, capacity+capacity/2), capacity
		}
		if bytes := memMetadataBytes(reserveSlots, reserveEntries); bytes != 0 {
			if _, ok := ms.budget.Acquire(bytes); !ok {
				return false
			}
		}
		if reserveEntries != 0 {
			entries := make([]memEntry, len(ms.entries), reserveEntries)
			copy(entries, ms.entries)
			ms.entries = entries
			freeList := make([]int32, len(ms.freeList), reserveEntries)
			copy(freeList, ms.freeList)
			ms.freeList = freeList
		}
		released = memMetadataBytes(oldSlots, oldEntries)
	}
	if newSlots != slots || compact {
		ms.rehash(newSlots)
	}
	if released != 0 {
		ms.budget.Release(released)
	}
	return true
}

func (ms *memStore) rehash(capacity int) {
	if capacity != len(ms.index) {
		ms.index = make([]int32, capacity)
	}
	newIndex := ms.index
	for i := range newIndex {
		newIndex[i] = memSlotEmpty
	}
	mask := uint64(capacity - 1)
	for idx := range ms.entries {
		entry := &ms.entries[idx]
		if !entry.inUse {
			continue
		}
		slot := int(entry.hash & mask)
		for {
			if newIndex[slot] == memSlotEmpty {
				newIndex[slot] = int32(idx)
				entry.slot = int32(slot)
				break
			}
			slot = (slot + 1) & (capacity - 1)
		}
	}
	ms.tombstones = 0
}

func (ms *memStore) allocateEntryIndex() int32 {
	if n := len(ms.freeList); n > 0 {
		idx := ms.freeList[n-1]
		ms.freeList = ms.freeList[:n-1]
		return idx
	}
	ms.entries = append(ms.entries, memEntry{})
	return int32(len(ms.entries) - 1)
}

func (ms *memStore) insert(entry memEntry) int32 {
	if ms.budget == nil {
		ms.ensureCapacity(1)
	}
	slot, usedTombstone := ms.findSlot(entry.hash)
	idx := ms.allocateEntryIndex()
	entry.slot = int32(slot)
	entry.inUse = true
	entry.lruPrev = -1
	entry.lruNext = -1
	ms.entries[idx] = entry
	ms.index[slot] = idx
	if usedTombstone {
		ms.tombstones--
	}
	ms.count++
	ms.lruAppend(idx)
	return idx
}

func (ms *memStore) findSlot(hash uint64) (int, bool) {
	mask := len(ms.index) - 1
	slot := int(hash & uint64(mask))
	firstTombstone := -1
	for {
		cur := ms.index[slot]
		switch cur {
		case memSlotEmpty:
			if firstTombstone >= 0 {
				return firstTombstone, true
			}
			return slot, false
		case memSlotTombstone:
			if firstTombstone < 0 {
				firstTombstone = slot
			}
		default:
		}
		slot = (slot + 1) & mask
	}
}

func (ms *memStore) lruAppend(idx int32) {
	if idx < 0 {
		return
	}
	if ms.lruTail < 0 {
		ms.lruHead = idx
		ms.lruTail = idx
		return
	}
	tail := ms.lruTail
	ms.entries[idx].lruPrev = tail
	ms.entries[idx].lruNext = -1
	ms.entries[tail].lruNext = idx
	ms.lruTail = idx
}

func (ms *memStore) lruRemove(idx int32) {
	if idx < 0 {
		return
	}
	entry := &ms.entries[idx]
	prev := entry.lruPrev
	next := entry.lruNext
	if prev >= 0 {
		ms.entries[prev].lruNext = next
	} else {
		ms.lruHead = next
	}
	if next >= 0 {
		ms.entries[next].lruPrev = prev
	} else {
		ms.lruTail = prev
	}
	entry.lruPrev = -1
	entry.lruNext = -1
}

func (ms *memStore) lruTouch(idx int32) {
	if idx < 0 || ms.lruTail == idx {
		return
	}
	ms.lruRemove(idx)
	ms.lruAppend(idx)
}

func (ms *memStore) removeEntry(idx int32) (entryBytes, bufferBytes uint64) {
	if idx < 0 {
		return 0, 0
	}
	entry := &ms.entries[idx]
	if !entry.inUse {
		return 0, 0
	}
	if entry.slot >= 0 && entry.slot < int32(len(ms.index)) {
		if ms.index[entry.slot] == idx {
			ms.index[entry.slot] = memSlotTombstone
			ms.tombstones++
		}
	}
	ms.count--
	ms.lruRemove(idx)
	entry.inUse = false
	entryBytes = entry.size()
	bufferBytes = entry.block.release()
	*entry = memEntry{}
	ms.freeList = append(ms.freeList, idx)
	return
}

func (ms *memStore) collect(hash uint64, key []byte, plan *removalPlan, copyValues bool, collectValues bool) ([][]byte, uint64, int) {
	if len(ms.index) == 0 || ms.count == 0 {
		return nil, 0, 0
	}
	var (
		rows         [][]byte
		removedCount int
		removedBytes uint64
	)
	mask := len(ms.index) - 1
	slot := int(hash & uint64(mask))
	for {
		cur := ms.index[slot]
		if cur == memSlotEmpty {
			break
		}
		if cur >= 0 {
			entry := &ms.entries[cur]
			if entry.inUse && entry.hash == hash && bytes.Equal(entry.keyBytes(), key) {
				if plan == nil {
					if collectValues {
						value := entry.valueBytes()
						if copyValues {
							payload := make([]byte, len(value))
							copy(payload, value)
							rows = append(rows, payload)
						} else {
							rows = append(rows, value)
						}
					}
					ms.lruTouch(cur)
				} else if plan.matchesValue(entry.valueBytes()) && plan.take() {
					if collectValues {
						value := entry.valueBytes()
						payload := make([]byte, len(value))
						copy(payload, value)
						rows = append(rows, payload)
					}
					removedCount++
					ms.lruTouch(cur)
					entryBytes, _ := ms.removeEntry(cur)
					removedBytes += entryBytes
				}
			}
		}
		slot = (slot + 1) & mask
	}
	return rows, removedBytes, removedCount
}

func (ms *memStore) collectStream(hash uint64, key []byte, plan *removalPlan, fn func(row []byte) error) (uint64, int, error) {
	if len(ms.index) == 0 || ms.count == 0 {
		return 0, 0, nil
	}
	var (
		removedCount int
		removedBytes uint64
	)
	mask := len(ms.index) - 1
	slot := int(hash & uint64(mask))
	for {
		cur := ms.index[slot]
		if cur == memSlotEmpty {
			break
		}
		if cur >= 0 {
			entry := &ms.entries[cur]
			if entry.inUse && entry.hash == hash && bytes.Equal(entry.keyBytes(), key) &&
				plan.matchesValue(entry.valueBytes()) && plan.take() {
				err := fn(entry.valueBytes())
				removedCount++
				entryBytes, _ := ms.removeEntry(cur)
				removedBytes += entryBytes
				if err != nil {
					return removedBytes, removedCount, err
				}
			}
		}
		slot = (slot + 1) & mask
	}
	return removedBytes, removedCount, nil
}

func (ms *memStore) pickEvictionEntries(required uint64) ([]int32, uint64) {
	var (
		selected []int32
		freed    uint64
	)
	cur := ms.lruHead
	for cur >= 0 && freed < required && len(selected) < putBatchSize {
		entry := &ms.entries[cur]
		if entry.inUse {
			selected = append(selected, cur)
			freed += entry.size()
		}
		cur = entry.lruNext
	}
	return selected, freed
}

type spillStore struct {
	budget          BranchHashmapMetadataBudget
	file            *os.File
	writer          *bufio.Writer
	writerBorrowed  bool
	writeErr        error
	nextOffset      int64
	bucketCount     uint32
	bucketMask      uint64
	maxSegmentBytes uint64
	buckets         []spillBucket
	tombstones      spillTombstonePage
	stats           spillStats
}

type spillEntry struct {
	hash  uint64
	key   []byte
	value []byte
}

type spillBucket struct {
	// Sealed segments link to their successor on disk. Only the append
	// position and the scan cursor stay resident, regardless of spill size.
	tail         spillSegment
	segmentCount uint64
	rowCount     uint64
	tombstoneEnd int64
	// Keep the position of the first row not yet known to be removed.
	// The offset can be at the end of the last segment, where the next append starts.
	firstLive spillPosition
}

type spillPosition struct {
	segment int64
	offset  int64
	row     uint64
}

type spillSegment struct {
	// The bucket owns this range in the shard's sparse spill file. Reads
	// cover only the written bytes, including when another bucket follows it.
	offset          int64
	size            int64
	tombstoneOffset int64
	next            int64
	firstRow        uint64
}

// Marks for out-of-order removals occupy sparse space after each segment.
// A shard reads and writes these marks one page at a time.
const (
	spillTombstonePageBytes = 1024
	spillTombstonePageRows  = 8 * spillTombstonePageBytes
)

type spillTombstonePage struct {
	offset int64
	data   [spillTombstonePageBytes]byte
	dirty  bool
}

func (ss *spillStore) tombstoneBits(bucket *spillBucket, seg *spillSegment, row uint64) (*byte, byte, error) {
	localRow := row - seg.firstRow
	pageIndex := localRow / spillTombstonePageRows
	page := &ss.tombstones
	offset := seg.tombstoneOffset + int64(pageIndex)*spillTombstonePageBytes
	if page.offset != offset {
		if err := ss.flushTombstones(); err != nil {
			return nil, 0, err
		}
		page.offset = 0
		clear(page.data[:])
		// Before the highest marked page, unwritten sparse pages read as zero.
		if offset < bucket.tombstoneEnd {
			if _, err := ss.file.ReadAt(page.data[:], offset); err != nil {
				return nil, 0, err
			}
		}
		page.offset = offset
	}
	return &page.data[(localRow%spillTombstonePageRows)/8], byte(1 << (localRow % 8)), nil
}

func (ss *spillStore) flushTombstones() error {
	if ss.writeErr != nil {
		return ss.writeErr
	}
	page := &ss.tombstones
	if !page.dirty {
		return nil
	}
	if _, err := ss.file.WriteAt(page.data[:], page.offset); err != nil {
		ss.writeErr = err
		return err
	}
	page.dirty = false
	return nil
}

type scanReason uint8

const (
	scanReasonUnknown scanReason = iota
	scanReasonForEach
	scanReasonGet
	scanReasonPop
	scanReasonPopValue
)

type spillStats struct {
	spilledEntries      uint64
	spilledPayloadBytes uint64
	spilledBytes        uint64
	segmentsCreated     uint64

	bucketScans       uint64
	bucketScanBytes   uint64
	bucketScanEntries uint64

	matchedEntries uint64
	matchedBytes   uint64
	removedEntries uint64
	removedBytes   uint64

	getProbeKeys        uint64
	getBucketScans      uint64
	popProbeKeys        uint64
	popBucketScans      uint64
	popValueProbeKeys   uint64
	popValueBucketScans uint64
	forEachBucketScans  uint64

	scanPerBucket []uint64
}

type spillSnapshot struct {
	spilledEntries       uint64
	spilledPayloadBytes  uint64
	spilledBytes         uint64
	segmentsTotal        uint64
	maxSegmentsPerBucket uint64
	bucketsUsed          uint64
	bucketCount          uint32

	bucketScans         uint64
	bucketScanBytes     uint64
	bucketScanEntries   uint64
	bucketsScanned      uint64
	repeatedBucketScans uint64

	matchedEntries uint64
	matchedBytes   uint64
	removedEntries uint64
	removedBytes   uint64

	getProbeKeys        uint64
	getBucketScans      uint64
	popProbeKeys        uint64
	popBucketScans      uint64
	popValueProbeKeys   uint64
	popValueBucketScans uint64
	forEachBucketScans  uint64
}

func (ss *spillStats) recordProbe(reason scanReason, keys int, buckets int) {
	if keys <= 0 || buckets <= 0 {
		return
	}
	switch reason {
	case scanReasonGet:
		ss.getProbeKeys += uint64(keys)
	case scanReasonPop:
		ss.popProbeKeys += uint64(keys)
	case scanReasonPopValue:
		ss.popValueProbeKeys += uint64(keys)
	}
}

func (ss *spillStats) recordMatch(valueLen int, removed bool) {
	if valueLen < 0 {
		valueLen = 0
	}
	ss.matchedEntries++
	ss.matchedBytes += uint64(valueLen)
	if removed {
		ss.removedEntries++
		ss.removedBytes += uint64(valueLen)
	}
}

func (ss *spillStats) recordScan(reason scanReason, bucketID uint32, entries uint64, bytes uint64) {
	if entries == 0 && bytes == 0 {
		return
	}
	ss.bucketScans++
	ss.bucketScanEntries += entries
	ss.bucketScanBytes += bytes
	if int(bucketID) < len(ss.scanPerBucket) {
		ss.scanPerBucket[bucketID]++
	}
	switch reason {
	case scanReasonForEach:
		ss.forEachBucketScans++
	case scanReasonGet:
		ss.getBucketScans++
	case scanReasonPop:
		ss.popBucketScans++
	case scanReasonPopValue:
		ss.popValueBucketScans++
	}
}

func (sn *spillSnapshot) merge(other spillSnapshot) {
	sn.spilledEntries += other.spilledEntries
	sn.spilledPayloadBytes += other.spilledPayloadBytes
	sn.spilledBytes += other.spilledBytes
	sn.segmentsTotal += other.segmentsTotal
	if other.maxSegmentsPerBucket > sn.maxSegmentsPerBucket {
		sn.maxSegmentsPerBucket = other.maxSegmentsPerBucket
	}
	sn.bucketsUsed += other.bucketsUsed
	if sn.bucketCount == 0 {
		sn.bucketCount = other.bucketCount
	}
	sn.bucketScans += other.bucketScans
	sn.bucketScanBytes += other.bucketScanBytes
	sn.bucketScanEntries += other.bucketScanEntries
	sn.bucketsScanned += other.bucketsScanned
	sn.repeatedBucketScans += other.repeatedBucketScans
	sn.matchedEntries += other.matchedEntries
	sn.matchedBytes += other.matchedBytes
	sn.removedEntries += other.removedEntries
	sn.removedBytes += other.removedBytes
	sn.getProbeKeys += other.getProbeKeys
	sn.getBucketScans += other.getBucketScans
	sn.popProbeKeys += other.popProbeKeys
	sn.popBucketScans += other.popBucketScans
	sn.popValueProbeKeys += other.popValueProbeKeys
	sn.popValueBucketScans += other.popValueBucketScans
	sn.forEachBucketScans += other.forEachBucketScans
}

func (sn spillSnapshot) hasData() bool {
	return sn.spilledEntries > 0 || sn.bucketScans > 0 || sn.matchedEntries > 0
}

func (sn spillSnapshot) summary(prefix string) string {
	avgEntry := uint64(0)
	if sn.spilledEntries > 0 {
		avgEntry = sn.spilledPayloadBytes / sn.spilledEntries
	}
	scanAmp := 0.0
	if sn.matchedEntries > 0 {
		scanAmp = float64(sn.bucketScanEntries) / float64(sn.matchedEntries)
	}
	avgKeysPerGetScan := 0.0
	if sn.getBucketScans > 0 {
		avgKeysPerGetScan = float64(sn.getProbeKeys) / float64(sn.getBucketScans)
	}
	avgKeysPerPopScan := 0.0
	if sn.popBucketScans > 0 {
		avgKeysPerPopScan = float64(sn.popProbeKeys) / float64(sn.popBucketScans)
	}
	hints := make([]string, 0, 3)
	if sn.matchedEntries > 0 && scanAmp > 50 {
		hints = append(hints, "high scan amplification")
	}
	if sn.getBucketScans > 0 && avgKeysPerGetScan < 2 {
		hints = append(hints, "low key batching on get")
	}
	if sn.popBucketScans > 0 && avgKeysPerPopScan < 2 {
		hints = append(hints, "low key batching on pop")
	}
	if sn.repeatedBucketScans > sn.bucketScans/2 {
		hints = append(hints, "many repeated bucket scans")
	}
	hintText := "ok"
	if len(hints) > 0 {
		hintText = strings.Join(hints, "; ")
	}
	return fmt.Sprintf(
		"%s spill summary: spilled_entries=%d spilled_payload_bytes=%d spilled_bytes=%d avg_entry_bytes=%d segments=%d max_segments_per_bucket=%d buckets_used=%d bucket_scans=%d scan_entries=%d scan_bytes=%d matched_entries=%d removed_entries=%d scan_amp=%.2f get_keys=%d get_bucket_scans=%d pop_keys=%d pop_bucket_scans=%d foreach_bucket_scans=%d repeated_bucket_scans=%d hints=%s",
		prefix,
		sn.spilledEntries,
		sn.spilledPayloadBytes,
		sn.spilledBytes,
		avgEntry,
		sn.segmentsTotal,
		sn.maxSegmentsPerBucket,
		sn.bucketsUsed,
		sn.bucketScans,
		sn.bucketScanEntries,
		sn.bucketScanBytes,
		sn.matchedEntries,
		sn.removedEntries,
		scanAmp,
		sn.getProbeKeys,
		sn.getBucketScans,
		sn.popProbeKeys,
		sn.popBucketScans,
		sn.forEachBucketScans,
		sn.repeatedBucketScans,
		hintText,
	)
}
func newSpillStore(dir string, bucketCount uint32, maxSegmentBytes uint64) (*spillStore, error) {
	if bucketCount == 0 {
		bucketCount = 1
	}
	bucketCount = normalizeBucketCount(bucketCount)
	if maxSegmentBytes == 0 {
		maxSegmentBytes = defaultSpillSegmentMaxSize
	}
	file, err := os.CreateTemp(dir, "spill-*.bin")
	if err != nil {
		return nil, err
	}
	store := &spillStore{
		file:            file,
		writer:          bufio.NewWriterSize(nil, spillBatchWriteBufferSize),
		bucketCount:     bucketCount,
		bucketMask:      uint64(bucketCount - 1),
		maxSegmentBytes: maxSegmentBytes,
		buckets:         make([]spillBucket, bucketCount),
	}
	store.stats.scanPerBucket = make([]uint64, bucketCount)
	return store, nil
}

func (ss *spillStore) bucketID(hash uint64) uint32 {
	return uint32(hash & ss.bucketMask)
}

func (ss *spillStore) appendEntries(ctx context.Context, bucketID uint32, entries []spillEntry) (int, error) {
	return ss.appendRows(ctx, bucketID, len(entries), func(i int) (uint64, []byte, int) {
		entry := &entries[i]
		return entry.hash, entry.key, len(entry.value)
	}, func(i int, dst io.Writer) error {
		_, err := dst.Write(entries[i].value)
		return err
	})
}

// Reserve a header before each extent, but only write it on rollover.
// Single-segment buckets need no metadata I/O.
const spillSegmentHeaderSize = 24

func (ss *spillStore) startSegment(bucket *spillBucket, entryBytes int) error {
	capacity := max(ss.maxSegmentBytes, uint64(entryBytes))
	maxRows := capacity / spillEntryHeaderSize
	markBytes := ((maxRows + spillTombstonePageRows - 1) / spillTombstonePageRows) * spillTombstonePageBytes
	free := uint64(math.MaxInt64 - ss.nextOffset)
	if capacity > free || markBytes+spillSegmentHeaderSize > free-capacity {
		return moerr.NewInternalErrorNoCtx("branch hashmap spill file exceeds the supported size")
	}
	offset := ss.nextOffset + spillSegmentHeaderSize
	if bucket.segmentCount == 0 {
		bucket.firstLive.segment = offset
	} else {
		seg := &bucket.tail
		var header [spillSegmentHeaderSize]byte
		binary.LittleEndian.PutUint64(header[:8], uint64(seg.size))
		binary.LittleEndian.PutUint64(header[8:16], seg.firstRow)
		binary.LittleEndian.PutUint64(header[16:], uint64(offset))
		if _, err := ss.file.WriteAt(header[:], seg.offset-spillSegmentHeaderSize); err != nil {
			return err
		}
	}
	bucket.tail = spillSegment{offset: offset, firstRow: bucket.rowCount, tombstoneOffset: offset + int64(capacity)}
	ss.nextOffset = bucket.tail.tombstoneOffset + int64(markBytes)
	bucket.segmentCount++
	ss.stats.segmentsCreated++
	return nil
}

func (ss *spillStore) readSegment(bucket *spillBucket, offset int64, row uint64) (spillSegment, error) {
	if offset == bucket.tail.offset {
		return bucket.tail, nil
	}
	var header [spillSegmentHeaderSize]byte
	if _, err := ss.file.ReadAt(header[:], offset-spillSegmentHeaderSize); err != nil {
		return spillSegment{}, err
	}
	seg := spillSegment{
		offset:   offset,
		size:     int64(binary.LittleEndian.Uint64(header[:8])),
		firstRow: binary.LittleEndian.Uint64(header[8:16]),
		next:     int64(binary.LittleEndian.Uint64(header[16:])),
	}
	if seg.size < spillEntryHeaderSize || seg.firstRow > row || seg.next <= offset ||
		seg.next > bucket.tail.offset || seg.next-offset < max(int64(ss.maxSegmentBytes), seg.size)+spillSegmentHeaderSize {
		return spillSegment{}, moerr.NewInternalErrorNoCtx("invalid branch hashmap spill segment")
	}
	seg.tombstoneOffset = offset + max(int64(ss.maxSegmentBytes), seg.size)
	return seg, nil
}

func (ss *spillStore) appendRows(
	ctx context.Context, bucketID uint32, count int,
	rowAt func(int) (hash uint64, key []byte, valueSize int),
	writeValue func(int, io.Writer) error,
) (written int, err error) {
	if ss.writeErr != nil {
		return 0, ss.writeErr
	}
	flushed := false
	defer func() {
		if err != nil && !flushed {
			ss.writeErr = err
			written = 0
		}
	}()
	bucket := &ss.buckets[bucketID]
	seg := &bucket.tail
	var writing bool
	for i := range count {
		if ctx.Err() != nil {
			break
		}
		hash, key, valueSize := rowAt(i)
		entryBytes := spillEntryHeaderSize + len(key) + valueSize
		if bucket.segmentCount == 0 || uint64(seg.size)+uint64(entryBytes) > ss.maxSegmentBytes {
			if writing {
				if err := ss.writer.Flush(); err != nil {
					return written, err
				}
				writing = false
			}
			if err := ss.startSegment(bucket, entryBytes); err != nil {
				return written, err
			}
		}
		if !writing {
			ss.writer.Reset(io.NewOffsetWriter(ss.file, seg.offset+seg.size))
			writing = true
		}
		var header [spillEntryHeaderSize]byte
		binary.LittleEndian.PutUint64(header[0:8], hash)
		binary.LittleEndian.PutUint32(header[8:12], uint32(len(key)))
		binary.LittleEndian.PutUint32(header[12:16], uint32(valueSize))
		if _, err := ss.writer.Write(header[:]); err != nil {
			return written, err
		}
		if _, err := ss.writer.Write(key); err != nil {
			return written, err
		}
		if err := writeValue(i, ss.writer); err != nil {
			return written, err
		}
		seg.size += int64(entryBytes)
		bucket.rowCount++
		ss.stats.spilledEntries++
		ss.stats.spilledPayloadBytes += uint64(len(key) + valueSize)
		ss.stats.spilledBytes += uint64(entryBytes)
		written++
	}
	if writing {
		if err := ss.writer.Flush(); err != nil {
			return written, err
		}
	}
	flushed = true
	return written, ctx.Err()
}

// A scan owns its buffers even when a callback performs another spill lookup.
type spillScanBuffer struct {
	reader       *bufio.Reader
	bufferSize   int
	record       []byte
	budget       BranchHashmapMetadataBudget
	readerCharge int64
}

func (scan *spillScanBuffer) reset(section io.Reader, budget BranchHashmapMetadataBudget) {
	if scan.reader != nil {
		scan.reader.Reset(section)
		return
	}
	scan.budget = budget
	size := max(spillPointReadBufferSize, scan.bufferSize)
	if budget != nil {
		_, ok := budget.Acquire(int64(size))
		if !ok && size > spillPointReadBufferSize {
			size = spillPointReadBufferSize
			_, ok = budget.Acquire(int64(size))
		}
		// If even 4 KiB is denied, allow this fixed buffer for progress.
		if ok {
			scan.readerCharge = int64(size)
		}
	}
	scan.reader = bufio.NewReaderSize(section, size)
}

func (scan *spillScanBuffer) close() {
	if charge := scan.readerCharge + int64(cap(scan.record)); scan.budget != nil && charge != 0 {
		scan.budget.Release(charge)
	}
	*scan = spillScanBuffer{}
}

// The result is borrowed until the next read. Most rows fit directly in
// the reader. Retain larger scratch only while covered by the shared budget.
func (scan *spillScanBuffer) readRecord(size int, scratch []byte) ([]byte, error) {
	if size <= scan.reader.Size() {
		buf, err := scan.reader.Peek(size)
		if err != nil {
			return nil, err
		}
		_, err = scan.reader.Discard(size)
		return buf, err
	}
	buf := scratch
	if size > cap(buf) {
		buf = scan.recordBuffer(size)
	}
	_, err := io.ReadFull(scan.reader, buf[:size])
	return buf[:size], err
}

func (scan *spillScanBuffer) recordBuffer(size int) []byte {
	if cap(scan.record) >= size {
		return scan.record
	}
	if scan.budget != nil {
		if scan.record != nil {
			scan.budget.Release(int64(cap(scan.record)))
			scan.record = nil
		}
		if _, ok := scan.budget.Acquire(int64(size)); !ok {
			// Pass one oversized row directly through the callback. Never
			// keep this exception for subsequent records or buckets.
			return make([]byte, size)
		}
	}
	scan.record = make([]byte, size)
	return scan.record
}

type spillScanRow struct {
	hash   uint64
	key    []byte
	value  []byte
	remove bool
}

func (ss *spillStore) forEachEntry(ctx context.Context, bucketID uint32, scan *spillScanBuffer, fn func(key []byte, value []byte) error) error {
	return ss.scanBucket(ctx, bucketID, scanReasonForEach, scan, nil, func(row *spillScanRow) (bool, error) {
		return false, fn(row.key, row.value)
	})
}

func (ss *spillStore) collect(ctx context.Context, bucketID uint32, hash uint64, key []byte, dst *[][]byte, plan *removalPlan, collectValues bool, reason scanReason) error {
	bucket := &ss.buckets[bucketID]
	if bucket.rowCount == 0 {
		return nil
	}
	ss.stats.recordProbe(reason, 1, 1)
	var scan spillScanBuffer
	defer scan.close()
	want := func(h uint64) bool { return h == hash }
	return ss.scanBucket(ctx, bucketID, reason, &scan, want, func(row *spillScanRow) (bool, error) {
		entryKey, entryValue := row.key, row.value
		if !bytes.Equal(entryKey, key) {
			return false, nil
		}
		if plan == nil {
			if collectValues {
				payload := make([]byte, len(entryValue))
				copy(payload, entryValue)
				*dst = append(*dst, payload)
			}
			ss.stats.recordMatch(len(entryValue), false)
			return false, nil
		}
		if plan.matchesValue(entryValue) && plan.take() {
			if collectValues {
				payload := make([]byte, len(entryValue))
				copy(payload, entryValue)
				*dst = append(*dst, payload)
			}
			row.remove = true
			ss.stats.recordMatch(len(entryValue), true)
		}
		if !plan.hasRemaining() {
			return true, nil
		}
		return false, nil
	})
}

func (ss *spillStore) scanBucket(
	ctx context.Context, bucketID uint32, reason scanReason, scan *spillScanBuffer,
	wantHash func(uint64) bool, fn func(*spillScanRow) (stop bool, err error),
) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if ss.writeErr != nil {
		return ss.writeErr
	}
	bucket := &ss.buckets[bucketID]
	start := bucket.firstLive
	if start.row == bucket.rowCount {
		return nil
	}
	// Writes are flushed before scanning and excluded by the shard lock.
	// A nested cursor scan must not overwrite its caller's borrowed record.
	var scratch []byte
	if !ss.writerBorrowed {
		ss.writerBorrowed = true
		scratch = ss.writer.AvailableBuffer()
	}
	defer func() {
		if scratch != nil {
			ss.writerBorrowed = false
		}
		if flushErr := ss.flushTombstones(); flushErr != nil && err != flushErr {
			if err == nil {
				err = flushErr
			} else {
				err = errors.Join(err, flushErr)
			}
		}
	}()
	var header [spillEntryHeaderSize]byte
	var row spillScanRow
	rid := start.row
	var scannedEntries uint64
	var scannedBytes uint64
	for segment := start.segment; segment != 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		seg, err := ss.readSegment(bucket, segment, rid)
		if err != nil {
			return err
		}
		segment = seg.next
		var offset int64
		if seg.offset == start.segment {
			offset = start.offset
			if offset == seg.size {
				continue
			}
		}
		section := io.NewSectionReader(ss.file, seg.offset+offset, seg.size-offset)
		scan.reset(section, ss.budget)
		reader := scan.reader
		for offset < seg.size {
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, err := io.ReadFull(reader, header[:]); err != nil {
				return err
			}
			entryHash := binary.LittleEndian.Uint64(header[0:8])
			keyLen := binary.LittleEndian.Uint32(header[8:12])
			valLen := binary.LittleEndian.Uint32(header[12:16])
			total := int(keyLen) + int(valLen)
			if int64(total) > seg.size-offset-spillEntryHeaderSize {
				return io.ErrUnexpectedEOF
			}
			scannedEntries++
			scannedBytes += uint64(spillEntryHeaderSize) + uint64(total)
			offset += int64(spillEntryHeaderSize + total)
			removed := rid < bucket.firstLive.row
			if !removed && seg.tombstoneOffset < bucket.tombstoneEnd {
				bits, mask, err := ss.tombstoneBits(bucket, &seg, rid)
				if err != nil {
					return err
				}
				removed = *bits&mask != 0
			}
			var stop bool
			var visitErr error
			if removed || (wantHash != nil && !wantHash(entryHash)) {
				if _, err := reader.Discard(total); err != nil {
					return err
				}
			} else {
				buf, err := scan.readRecord(total, scratch)
				if err != nil {
					return err
				}
				row = spillScanRow{hash: entryHash, key: buf[:keyLen:keyLen], value: buf[keyLen:total:total]}
				stop, visitErr = fn(&row)
				removed = row.remove
				row = spillScanRow{}
				if removed && rid > bucket.firstLive.row {
					bits, mask, err := ss.tombstoneBits(bucket, &seg, rid)
					if err != nil {
						return err
					}
					*bits |= mask
					ss.tombstones.dirty = true
					bucket.tombstoneEnd = max(bucket.tombstoneEnd, ss.tombstones.offset+spillTombstonePageBytes)
				}
			}
			if removed && rid == bucket.firstLive.row {
				bucket.firstLive = spillPosition{segment: seg.offset, offset: offset, row: rid + 1}
			}
			if visitErr != nil {
				return visitErr
			}
			rid++
			if stop {
				return nil
			}
		}
	}
	ss.stats.recordScan(reason, bucketID, scannedEntries, scannedBytes)
	return nil
}

func (ss *spillStore) close() error {
	closeErr := ss.file.Close()
	removeErr := os.Remove(ss.file.Name())
	if closeErr != nil {
		return closeErr
	}
	if removeErr != nil && !os.IsNotExist(removeErr) {
		return removeErr
	}
	return nil
}

func collectSpillGet(ctx context.Context, shard *hashShard, probes []*keyProbe, results []GetResult) error {
	return visitSpilledRows(ctx, shard, probes, func(indices []int, row []byte) error {
		payload := bytes.Clone(row)
		for _, idx := range indices {
			results[idx].Rows = append(results[idx].Rows, payload)
		}
		return nil
	})
}

func visitSpilledRows(
	ctx context.Context, shard *hashShard, probes []*keyProbe, visit func([]int, []byte) error,
) error {
	buckets := make(map[uint32][]*keyProbe, min(len(probes), int(shard.spill.bucketCount)))
	for _, probe := range probes {
		bucketID := shard.spill.bucketID(probe.hash)
		buckets[bucketID] = append(buckets[bucketID], probe)
	}
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	defer scan.close()
	for bucketID, bucketProbes := range buckets {
		if err := ctx.Err(); err != nil {
			return err
		}
		shard.spill.stats.recordProbe(scanReasonGet, len(bucketProbes), 1)
		groupsByHash := make(map[uint64]map[string][]int, len(bucketProbes))
		for _, probe := range bucketProbes {
			groups := groupsByHash[probe.hash]
			if groups == nil {
				groups = make(map[string][]int, 1)
				groupsByHash[probe.hash] = groups
			}
			key := string(probe.key)
			groups[key] = append(groups[key], probe.idx)
		}

		want := func(h uint64) bool { return groupsByHash[h] != nil }
		err := shard.spill.scanBucket(ctx, bucketID, scanReasonGet, &scan, want, func(row *spillScanRow) (bool, error) {
			entryValue := row.value
			indices := groupsByHash[row.hash][string(row.key)]
			if len(indices) == 0 {
				return false, nil
			}
			shard.spill.stats.recordMatch(len(entryValue), false)
			return false, visit(indices, entryValue)
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func collectSpillPopStream(
	ctx context.Context, store *spillStore, probes []*keyProbe,
	fn func(idx int, key, row []byte) error, removedTotal *int64,
) error {
	// The caller owns the reference slice. Reuse it for both bucket and
	// exact-key lookup, preserving input order for repeated keys.
	probes = slices.DeleteFunc(probes, func(p *keyProbe) bool { return !p.plan.hasRemaining() })
	slices.SortFunc(probes, func(a, b *keyProbe) int {
		if c := cmp.Compare(store.bucketID(a.hash), store.bucketID(b.hash)); c != 0 {
			return c
		}
		if c := cmp.Compare(a.hash, b.hash); c != 0 {
			return c
		}
		if c := bytes.Compare(a.key, b.key); c != 0 {
			return c
		}
		return cmp.Compare(a.idx, b.idx)
	})
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	defer scan.close()
	for len(probes) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := store.bucketID(probes[0].hash)
		n := 1
		for n < len(probes) && store.bucketID(probes[n].hash) == id {
			n++
		}
		batch := probes[:n]
		probes = probes[n:]
		store.stats.recordProbe(scanReasonPop, n, 1)
		remaining := n
		want := func(h uint64) bool {
			_, ok := slices.BinarySearchFunc(batch, h, func(p *keyProbe, hash uint64) int {
				return cmp.Compare(p.hash, hash)
			})
			return ok
		}
		err := store.scanBucket(ctx, id, scanReasonPop, &scan, want, func(row *spillScanRow) (bool, error) {
			// Exhausted probes always form a prefix within each equal key.
			i, ok := slices.BinarySearchFunc(batch, row, func(p *keyProbe, r *spillScanRow) int {
				if c := cmp.Compare(p.hash, r.hash); c != 0 {
					return c
				}
				if c := bytes.Compare(p.key, r.key); c != 0 {
					return c
				}
				if !p.plan.hasRemaining() {
					return -1
				}
				return 0
			})
			if !ok {
				return false, nil
			}
			probe := batch[i]
			if !probe.plan.matchesValue(row.value) || !probe.plan.take() {
				return false, nil
			}
			row.remove = true
			store.stats.recordMatch(len(row.value), true)
			(*removedTotal)++
			if fn != nil {
				if err := fn(probe.idx, probe.key, row.value); err != nil {
					return true, err
				}
			}
			if !probe.plan.hasRemaining() {
				remaining--
			}
			return remaining == 0, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func newRemovalPlan(removeAll bool) *removalPlan {
	if removeAll {
		return &removalPlan{remaining: -1}
	}
	return &removalPlan{remaining: 1}
}

func newValueRemovalPlan(removeAll bool, value []byte) *removalPlan {
	plan := newRemovalPlan(removeAll)
	plan.matchValue = value
	plan.matchValueSet = true
	return plan
}

type removalPlan struct {
	remaining     int
	removed       int
	matchValue    []byte
	matchValueSet bool
	matchRow      func([]byte) bool
}

func (rp *removalPlan) take() bool {
	if rp == nil {
		return false
	}
	if rp.remaining < 0 {
		rp.removed++
		return true
	}
	if rp.remaining == 0 {
		return false
	}
	rp.remaining--
	rp.removed++
	return true
}

func (rp *removalPlan) hasRemaining() bool {
	if rp == nil {
		return false
	}
	if rp.remaining < 0 {
		return true
	}
	return rp.remaining > 0
}

func (rp *removalPlan) matchesValue(value []byte) bool {
	if rp == nil {
		return true
	}
	if rp.matchRow != nil {
		return rp.matchRow(value)
	}
	return !rp.matchValueSet || bytes.Equal(value, rp.matchValue)
}

func (hs *hashShard) iterateUnsafe(ctx context.Context, fn func(key []byte, row []byte) error, consume bool) error {
	if fn == nil {
		return nil
	}
	if !hs.iterating {
		return moerr.NewInternalErrorNoCtx("shard iteration context required")
	}
	if hs.mem != nil {
		for idx := range hs.mem.entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			entry := &hs.mem.entries[idx]
			if !entry.inUse {
				continue
			}
			if err := fn(entry.keyBytes(), entry.valueBytes()); err != nil {
				return err
			}
			if consume {
				n, _ := hs.mem.removeEntry(int32(idx))
				hs.memInUse -= n
				atomic.AddInt64(&hs.items, -1)
			}
		}
	}
	if hs.spill == nil {
		return ctx.Err()
	}
	scan := spillScanBuffer{bufferSize: spillBatchReadBufferSize}
	defer scan.close()
	for bucketID := uint32(0); bucketID < hs.spill.bucketCount; bucketID++ {
		err := hs.spill.scanBucket(ctx, bucketID, scanReasonForEach, &scan, nil, func(row *spillScanRow) (bool, error) {
			if err := fn(row.key, row.value); err != nil {
				return false, err
			}
			if consume {
				row.remove = true
				hs.spill.stats.recordMatch(len(row.value), true)
				atomic.AddInt64(&hs.items, -1)
			}
			return false, nil
		})
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (hs *hashShard) itemCount() int64 {
	return atomic.LoadInt64(&hs.items)
}
