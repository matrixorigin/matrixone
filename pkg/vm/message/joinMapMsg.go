// Copyright 2022 Matrix Origin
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

package message

import (
	"bytes"
	"context"
	"errors"
	"github.com/matrixorigin/matrixone/pkg/common/docfilter"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/hashmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/logutil"
)

var _ Message = new(JoinMapMsg)

type GroupSels struct {
	// Normally offsets[k]:offsets[k+1] selects the group's rows in vals.
	// With inline singletons, offsets[k] is a row ID or the complement of
	// the position of a length-prefixed list in vals.
	vals    []int32
	offsets []int32

	// tmp holds (groupID, rowID) pairs during the build phase, before Finalize.
	tmp []int32

	account *mpool.AllocationAccount
	owner   mpool.AllocationOwner
	site    mpool.AllocationSite
	inline  bool
}

func freeSlice[T any](mp *mpool.MPool, s []T) {
	mpool.FreeSlice(mp, s[:cap(s)])
}

// InitWithAllocation makes the complete temporary/final row-index owner use
// one immutable allocation generation. GroupSels is copied into JoinMap at
// publication, so its physical slices retain this provenance until the last
// consumer frees the map.
func (sels *GroupSels) InitWithAllocation(
	n int,
	mp *mpool.MPool,
	account *mpool.AllocationAccount,
	owner mpool.AllocationOwner,
	site mpool.AllocationSite,
) error {
	if n < 0 || n > math.MaxInt/2 {
		return mpool.ErrAllocationAccountInvalid
	}
	if sels.tmp != nil || sels.vals != nil || sels.offsets != nil {
		return mpool.ErrAllocationAccountInvariant
	}
	if account == nil || account.Handle() == 0 ||
		owner < mpool.AllocationOwnerMin || owner > mpool.AllocationOwnerCatalogMax ||
		site < mpool.AllocationSiteMin {
		return mpool.ErrAllocationAccountInvalid
	}
	var err error
	sels.tmp, err = mpool.MakeSliceAccounted[int32](
		n*2,
		mp,
		account,
		owner,
		site,
	)
	if err != nil {
		return err
	}
	sels.account = account
	sels.owner = owner
	sels.site = site
	sels.tmp = sels.tmp[:0]
	return nil
}

func (sels *GroupSels) makeSlice(n int, mp *mpool.MPool) ([]int32, error) {
	if sels.account == nil {
		return nil, mpool.ErrAllocationAccountInvalid
	}
	return mpool.MakeSliceAccounted[int32](
		n,
		mp,
		sels.account,
		sels.owner,
		sels.site,
	)
}

func (sels *GroupSels) Free(mp *mpool.MPool) {
	if mp != nil {
		freeSlice(mp, sels.vals)
		freeSlice(mp, sels.offsets)
		freeSlice(mp, sels.tmp)
	}
	sels.vals = nil
	sels.offsets = nil
	sels.tmp = nil
	sels.inline = false
	sels.account = nil
	sels.owner = 0
	sels.site = 0
}

func (sels *GroupSels) Size() int64 {
	const int32Size = int64(4)
	return (int64(cap(sels.vals)) + int64(cap(sels.offsets)) + int64(cap(sels.tmp))) * int32Size
}

func (sels *GroupSels) Insert(k, v int32) {
	sels.tmp = append(sels.tmp, k, v)
}

func (sels *GroupSels) Finalize(groupCount int, inputRowCount int, mp *mpool.MPool) error {
	if sels.tmp == nil {
		return nil
	}
	n := len(sels.tmp) / 2
	// if every input row got its own group (no nulls, no duplicates), no sels needed
	if n == 0 || groupCount == inputRowCount {
		sels.vals = nil
		sels.offsets = nil
		freeSlice(mp, sels.tmp)
		sels.tmp = nil
		return nil
	}
	if groupCount < inputRowCount {
		allUnique := n == groupCount
		if allUnique {
			for i := 0; i < len(sels.tmp); i += 2 {
				if sels.tmp[i] != sels.tmp[i+1]+1 {
					allUnique = false
					break
				}
			}
		}
		if allUnique {
			sels.vals = nil
			sels.offsets = nil
			freeSlice(mp, sels.tmp)
			sels.tmp = nil
			return nil
		}
	}
	// groupCount+2: +1 for sentinel, +1 for 1-based callers (dedup UPDATE uses keys 1..groupCount)
	offsets, err := sels.makeSlice(groupCount+2, mp)
	if err != nil {
		return err
	}

	// count occurrences per group
	for i := 0; i < len(sels.tmp); i += 2 {
		k := sels.tmp[i]
		offsets[k+1]++
	}
	// Mixed maps with many singletons can both avoid a dependent load
	// per singleton and shrink vals. Skip the sizing pass on dense maps.
	slots := n
	if groupCount > n/2 && inputRowCount <= math.MaxInt32 {
		slots = 1 // all empty groups share the zero count in vals[0]
		for _, count := range offsets[1:] {
			if count > 1 {
				slots += 1 + int(count)
			}
		}
	}
	vals, err := sels.makeSlice(min(n, slots), mp)
	if err != nil {
		freeSlice(mp, offsets)
		return err
	}
	if slots < n {
		sels.scatterInline(offsets, vals)
		sels.inline = true
	} else {
		// Prefix sum, then scatter using offsets as write cursors.
		for i := 1; i < len(offsets); i++ {
			offsets[i] += offsets[i-1]
		}
		for i := 0; i < len(sels.tmp); i += 2 {
			k := sels.tmp[i]
			vals[offsets[k]] = sels.tmp[i+1]
			offsets[k]++
		}
		copy(offsets[1:], offsets[:len(offsets)-1])
		offsets[0] = 0
	}
	sels.vals = vals
	sels.offsets = offsets
	freeSlice(mp, sels.tmp)
	sels.tmp = nil
	return nil
}

func (sels *GroupSels) scatterInline(offsets, vals []int32) {
	next := int32(1)
	for k, count := range offsets[1:] {
		switch count {
		case 0:
			offsets[k] = ^int32(0)
		case 1:
			offsets[k] = 0 // replaced by the row ID below
		default:
			offsets[k] = ^next
			next += count + 1
		}
	}
	// The list length doubles as a cursor, preserving insertion order.
	for i := 0; i < len(sels.tmp); i += 2 {
		k, row := sels.tmp[i], sels.tmp[i+1]
		if entry := offsets[k]; entry >= 0 {
			offsets[k] = row
		} else {
			start := ^entry
			vals[start]++
			vals[start+vals[start]] = row
		}
	}
}

// Get returns the group's borrowed row IDs, valid until Free.
func (sels *GroupSels) Get(k int32) []int32 {
	if k < 0 || int(k) >= len(sels.offsets)-1 {
		return nil
	}
	entry := sels.offsets[k]
	if !sels.inline {
		return sels.vals[entry:sels.offsets[k+1]]
	}
	if entry >= 0 {
		return sels.offsets[k : k+1 : k+1]
	}
	start := -entry
	return sels.vals[start : start+sels.vals[start-1]]
}

// JoinMap is used for join
type JoinMap struct {
	runtimeFilter_In bool
	valid            bool
	hasNullKey       bool
	nullKeyRows      *bitmap.Bitmap // owned: the build rows with a NULL key (RecordNullKeyRows)
	rowCnt           int64          // for debug purpose
	refCnt           refs.Count
	// loan is read-locked while TryLend has lent the map.
	loan  sync.RWMutex
	mpool *mpool.MPool
	// batchesMP is the pool the retained batches were created with; nil means
	// mpool.
	batchesMP *mpool.MPool
	// ownedPool is the build operator's own pool, handed over with the
	// batches; FreeMemory deletes it once the batches are freed.
	ownedPool *mpool.MPool
	shm       *hashmap.StrHashMap
	ihm       *hashmap.IntHashMap
	// membership is the exact set of the build keys a key-only probe tests instead
	// of a hash map.
	membership        docfilter.MembershipFilter
	sels              GroupSels
	delRows           *bitmap.Bitmap
	batches           []*batch.Batch
	batchRowEnds      []int64
	memoryRelease     func()
	memoryReleaseOnce sync.Once

	// Size checks are shared by consumers of these immutable retained batches.
	payloadCheckMu      sync.Mutex
	payloadCheckLimit   int64
	payloadColumnChecks []uint8

	// columnSources[c] is column c of batches prepared for gathers, once for
	// all consumers; see ColumnSources.
	columnSourcesOnce sync.Once
	columnSources     []columnSources

	// A resident JoinMap may be broadcast to multiple consumers, but a spill
	// payload is move-only. Keep the complete payload behind one lock so files
	// and the producer budget generation cannot be claimed by different
	// consumers.
	spillMu           sync.Mutex
	spilled           atomic.Bool
	spillPayload      SpillBuildPayload
	spillPayloadSet   bool
	spillPayloadTaken bool
}

var (
	ErrSpillBuildPayloadEmpty = moerr.NewInternalErrorNoCtx("spill build payload is empty")
	ErrSpillBuildBudgetRef    = moerr.NewInternalErrorNoCtx("accounted spill build payload is missing its budget reference")
	ErrSpillBuildPayloadSet   = moerr.NewInternalErrorNoCtx("spill build payload is already set")
	ErrSpillBuildPayloadTaken = moerr.NewInternalErrorNoCtx("spill build payload is already taken")
	ErrSpillBuildShared       = moerr.NewInternalErrorNoCtx("spill build payload requires exactly one consumer")
)

// SpillKeyFilter is a local, move-only summary of every key written by a
// spilling build. It shares the spill hash, not the partition bits. A match
// only allows a row through to the regular exact join.
type SpillKeyFilter struct {
	mp    *mpool.MPool
	words []uint64
}

// NewSpillKeyFilter takes at most 1/16 of the spilling lane's last grant.
// Optional memory never borrows recovery capacity.
func NewSpillKeyFilter(mp *mpool.MPool, account *mpool.AllocationAccount, site mpool.AllocationSite, limit uint64) *SpillKeyFilter {
	n := 2 << 20
	for uint64(n) > limit/16 {
		n /= 2
	}
	if n < 4096 {
		return nil
	}
	words, err := mpool.MakeSliceAccounted[uint64](n/8, mp, account, mpool.AllocationOwnerHashBuild, site)
	if err != nil {
		return nil
	}
	clear(words)
	return &SpillKeyFilter{mp: mp, words: words}
}

func (f *SpillKeyFilter) Free() {
	if f != nil && f.words != nil {
		mpool.FreeSlice(f.mp, f.words)
		f.words = nil
	}
}

// Both bits share a word, so a probe incurs one random load. Neither bit
// nor the word address uses the low bits used for the spill buckets.
func spillKeyMask(h uint64) uint64 {
	return uint64(1)<<(h>>58) | uint64(1)<<((h>>52)&63)
}

func (f *SpillKeyFilter) Add(hashes []uint64) {
	mask := uint64(len(f.words) - 1)
	for _, h := range hashes {
		f.words[(h>>16)&mask] |= spillKeyMask(h)
	}
}

func (f *SpillKeyFilter) MayContain(h uint64) bool {
	bits := spillKeyMask(h)
	return f.words[(h>>16)&uint64(len(f.words)-1)]&bits == bits
}

// SpillBuildPayload is the complete move-only build-side spill dependency.
// BudgetRef is deliberately opaque because message cannot import process; the
// receiving join type-checks this borrowed generation reference before
// transferring the files to SpillEngine.
type SpillBuildPayload struct {
	KeyFilter *SpillKeyFilter
	Files     []*SpillFile
	BudgetRef any
}

// Close releases payload ownership that has not been transferred to a
// SpillEngine. It is safe on a partially populated payload and retains only
// files whose removal still needs to be retried.
func (p *SpillBuildPayload) Close() error {
	if p == nil {
		return nil
	}
	p.KeyFilter.Free()
	p.KeyFilter = nil
	var firstErr error
	pending := false
	for i, file := range p.Files {
		retry, err := file.CloseAndReportPending()
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if retry {
			pending = true
		} else {
			p.Files[i] = nil
		}
	}
	if !pending {
		p.Files = nil
	}
	p.BudgetRef = nil
	return firstErr
}

// SpillFile binds one spill payload to the accounting ownership that made the
// file admissible. Ownership is transferred by moving the SpillFile pointer;
// Close retires the descriptor once and can retry a failed unlink.
//
// Queued partitions retain a local path and disk ownership but no descriptor.
// Open acquires the descriptor only when the
// partition becomes the active reader. Keeping callbacks SQL-agnostic avoids a
// message -> process import cycle while still keeping physical cleanup with the
// move-only payload.
type SpillFile struct {
	mu       sync.Mutex
	fd       *os.File
	open     func(context.Context) (*os.File, error)
	remove   func() error
	rows     int64
	bytes    uint64
	release  func()
	closeMu  sync.Mutex
	closeErr error
}

// NewReopenableSpillFile creates a dormant spill payload. open must return the
// complete file from offset zero. remove owns the stable name and must be safe
// to invoke after a failed open or an already-removed path.
func NewReopenableSpillFile(
	open func(context.Context) (*os.File, error),
	remove func() error,
	rows int64,
	bytes uint64,
	release func(),
) *SpillFile {
	return &SpillFile{
		open: open, remove: remove, rows: rows, bytes: bytes, release: release,
	}
}

// NeedsOpen reports whether this payload is dormant. The caller uses this to
// admit one FD before Open performs the physical open side effect.
func (f *SpillFile) NeedsOpen() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fd == nil && f.open != nil
}

// Open makes a dormant spill payload readable. A payload has one move-only
// owner, so a successful descriptor remains attached until Close.
func (f *SpillFile) Open(ctx context.Context) (*os.File, error) {
	if f == nil {
		return nil, moerr.NewInternalErrorNoCtx("nil spill file")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fd != nil {
		return f.fd, nil
	}
	if f.open == nil {
		return nil, moerr.NewInternalErrorNoCtx("closed spill file")
	}
	fd, err := f.open(ctx)
	if err != nil {
		return nil, err
	}
	if err = validateSpillFileDescriptor(fd, f.rows, f.bytes); err != nil {
		_ = fd.Close()
		return nil, err
	}
	f.fd = fd
	return fd, nil
}

func (f *SpillFile) Rows() int64 {
	if f == nil {
		return 0
	}
	return f.rows
}

func (f *SpillFile) Bytes() uint64 {
	if f == nil {
		return 0
	}
	return f.bytes
}

// Validate proves that the move-only descriptor still names the complete
// physical file recorded by its producer. Writers publish Rows and Bytes only
// after complete-record writes, so a non-empty spill file must have positive
// metadata and an exact physical size before any record is decoded.
func (f *SpillFile) Validate() error {
	if f == nil {
		return moerr.NewInternalErrorNoCtx("nil spill file")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fd == nil && f.open != nil {
		if f.rows <= 0 {
			return moerr.NewInternalErrorNoCtx("corrupted spill file row count metadata")
		}
		if f.bytes == 0 {
			return moerr.NewInternalErrorNoCtx("corrupted spill file size metadata")
		}
		return nil
	}
	if f.fd == nil {
		return moerr.NewInternalErrorNoCtx("invalid spill file metadata")
	}
	return validateSpillFileDescriptor(f.fd, f.rows, f.bytes)
}

func validateSpillFileDescriptor(fd *os.File, rows int64, bytes uint64) error {
	if fd == nil {
		return moerr.NewInternalErrorNoCtx("invalid spill file metadata")
	}
	if rows <= 0 {
		return moerr.NewInternalErrorNoCtx("corrupted spill file row count metadata")
	}
	if bytes == 0 {
		return moerr.NewInternalErrorNoCtx("corrupted spill file size metadata")
	}
	info, err := fd.Stat()
	if err != nil {
		return err
	}
	if info.Size() < 0 || uint64(info.Size()) != bytes {
		return moerr.NewInternalErrorf(
			context.Background(),
			"corrupted spill file size: expected=%d actual=%d",
			bytes,
			info.Size(),
		)
	}
	return nil
}

// RemoveSpillFile retries a failed unlink once. Callers retain
// the name and disk reservation on failure so a later teardown can retry.
func RemoveSpillFile(remove func() error) error {
	var err error
	for range 2 {
		err = remove()
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return nil
		}
	}
	return err
}

func (f *SpillFile) Close() error {
	_, err := f.CloseAndReportPending()
	return err
}

// CloseAndReportPending closes the descriptor and attempts removal. The caller
// must keep the file if removal remains pending; no read state survives Close.
func (f *SpillFile) CloseAndReportPending() (bool, error) {
	if f == nil {
		return false, nil
	}
	f.closeMu.Lock()
	defer f.closeMu.Unlock()
	f.mu.Lock()
	fd := f.fd
	f.fd = nil
	f.open = nil
	f.mu.Unlock()
	if fd != nil {
		f.closeErr = fd.Close()
	}
	if f.remove != nil {
		if err := RemoveSpillFile(f.remove); err != nil {
			logutil.Errorf("remove handed-off spill file: %v; retaining disk charge", err)
			return true, errors.Join(f.closeErr, err)
		}
		f.remove = nil
	}
	if f.release != nil {
		f.release()
		f.release = nil
	}
	return false, f.closeErr
}

func NewJoinMap(sels GroupSels, ihm *hashmap.IntHashMap, shm *hashmap.StrHashMap, delRows *bitmap.Bitmap, batches []*batch.Batch, m *mpool.MPool) *JoinMap {
	return &JoinMap{
		valid:   true,
		mpool:   m,
		shm:     shm,
		ihm:     ihm,
		sels:    sels,
		delRows: delRows,
		batches: batches,
	}
}

// SetBatchesPool records the pool the retained batches were created with, so
// FreeMemory frees them with it.
func (jm *JoinMap) SetBatchesPool(mp *mpool.MPool) {
	jm.batchesMP = mp
}

// TakeOwnedPool hands the build operator's own pool to the JoinMap, which
// deletes it in FreeMemory after freeing the batches allocated from it.
func (jm *JoinMap) TakeOwnedPool(mp *mpool.MPool) {
	jm.ownedPool = mp
}

func (jm *JoinMap) GetBatches() []*batch.Batch {
	if jm == nil {
		return nil
	}
	return jm.batches
}

// BuildPayloadExceeds checks one retained column and shares the result with
// other consumers. A caller must hold its JoinMap reference throughout.
func (jm *JoinMap) BuildPayloadExceeds(column int, limit int64) bool {
	if column < 0 || len(jm.batches) == 0 {
		return false
	}
	scan := func() bool {
		for _, bat := range jm.batches {
			if column < len(bat.Vecs) && vector.VarlenaPayloadExceeds(bat.Vecs[column], limit) {
				return true
			}
		}
		return false
	}

	jm.payloadCheckMu.Lock()
	defer jm.payloadCheckMu.Unlock()
	columns := len(jm.batches[0].Vecs)
	if column >= columns || (jm.payloadColumnChecks != nil && jm.payloadCheckLimit != limit) {
		return scan()
	}
	if jm.payloadColumnChecks == nil {
		jm.payloadColumnChecks = make([]uint8, columns)
		jm.payloadCheckLimit = limit
	}
	const (
		fits    = 1
		exceeds = 2
	)
	if jm.payloadColumnChecks[column] == 0 {
		result := uint8(fits)
		if scan() {
			result = exceeds
		}
		jm.payloadColumnChecks[column] = result
	}
	return jm.payloadColumnChecks[column] == exceeds
}

type columnSources struct {
	once    sync.Once
	sources *vector.RowSources
}

// ColumnSources returns one column of the retained batches prepared for
// gathers, or nil when a gather from it needs the general path (see
// vector.RowSources.Add). The first consumer that asks prepares the column and
// the others share it: it takes a few words per batch, and the batches do not
// change once the map is published. A caller must hold its JoinMap reference
// while it uses the result.
func (jm *JoinMap) ColumnSources(column int) *vector.RowSources {
	if jm == nil || column < 0 {
		return nil
	}
	jm.columnSourcesOnce.Do(func() {
		if len(jm.batches) != 0 {
			jm.columnSources = make([]columnSources, len(jm.batches[0].Vecs))
		}
	})
	if column >= len(jm.columnSources) {
		return nil
	}
	c := &jm.columnSources[column]
	c.once.Do(func() {
		vecs := make([]*vector.Vector, len(jm.batches))
		for i, bat := range jm.batches {
			if column >= len(bat.Vecs) {
				return
			}
			vecs[i] = bat.Vecs[column]
		}
		c.sources, _ = vector.NewRowSources(vecs)
	})
	return c.sources
}

// SetBatchRowEnds transfers the allocation-accounted directory to the map
// before broadcast. It is immutable after publication.
func (jm *JoinMap) SetBatchRowEnds(ends []int64) {
	jm.batchRowEnds = ends
}

func (jm *JoinMap) HasBatchRowEnds() bool {
	return jm != nil && len(jm.batchRowEnds) != 0
}

// LocateBatchRow resolves a retained ordinal when the map has a directory.
func (jm *JoinMap) LocateBatchRow(ordinal int64) (int64, int64) {
	index := sort.Search(len(jm.batchRowEnds), func(i int) bool { return jm.batchRowEnds[i] > ordinal })
	if index > 0 {
		ordinal -= jm.batchRowEnds[index-1]
	}
	return int64(index), ordinal
}

func (jm *JoinMap) SetRowCount(cnt int64) {
	jm.rowCnt = cnt
}

func (jm *JoinMap) GetRefCount() int64 {
	if jm == nil {
		return 0
	}
	return int64(jm.refCnt.Load())
}

func (jm *JoinMap) GetRowCount() int64 {
	if jm == nil {
		return 0
	}
	return jm.rowCnt
}

// SetMembership hands the join map the key set a key-only probe tests: exact, or a
// bloom filter whose false positives the join's consumer removes. The join map frees it.
func (jm *JoinMap) SetMembership(f docfilter.MembershipFilter) {
	jm.membership = f
}

// Membership returns the key set of a join map built without a hash map.
func (jm *JoinMap) Membership() docfilter.MembershipFilter {
	if jm == nil {
		return nil
	}
	return jm.membership
}

// SetHasNullKey records whether at least one build row had NULL in any hash
// key column. Hash tables intentionally exclude NULL keys, but null-aware MARK
// joins still need this global fact to distinguish FALSE from UNKNOWN.
func (jm *JoinMap) SetHasNullKey(hasNull bool) {
	if jm != nil {
		jm.hasNullKey = hasNull
	}
}

func (jm *JoinMap) HasNullKey() bool {
	return jm != nil && jm.hasNullKey
}

// SetNullKeyRows hands over the bitmap of the build rows whose key is NULL,
// for a null-aware RIGHT ANTI join; FreeMemory frees it.
func (jm *JoinMap) SetNullKeyRows(rows *bitmap.Bitmap) {
	if jm != nil {
		jm.nullKeyRows = rows
	}
}

// NullKeyRows returns the build rows whose key is NULL, or nil.
func (jm *JoinMap) NullKeyRows() *bitmap.Bitmap {
	if jm == nil {
		return nil
	}
	return jm.nullKeyRows
}

func (jm *JoinMap) GetGroupCount() uint64 {
	if jm.ihm != nil {
		return jm.ihm.GroupCount()
	}
	return jm.shm.GroupCount()
}

func (jm *JoinMap) SetPushedRuntimeFilterIn(b bool) {
	jm.runtimeFilter_In = b
}

func (jm *JoinMap) PushedRuntimeFilterIn() bool {
	return jm.runtimeFilter_In
}

func (jm *JoinMap) HashOnUnique() bool {
	return jm.sels.offsets == nil
}

func (jm *JoinMap) GetSels(k uint64) []int32 {
	return jm.sels.Get(int32(k))
}

//func (jm *JoinMap) GetIgnoreRows() *bitmap.Bitmap {
//	return jm.ignoreRows
//}

//func (jm *JoinMap) SetIgnoreRows(ignoreRows *bitmap.Bitmap) {
//	jm.ignoreRows = ignoreRows
//}

func (jm *JoinMap) NewIterator() hashmap.Iterator {
	if jm.shm != nil {
		return jm.shm.NewIterator()
	} else {
		return jm.ihm.NewIterator()
	}
}

func (jm *JoinMap) IncRef(cnt int32) {
	jm.refCnt.Add(cnt)
}

func (jm *JoinMap) IsValid() bool {
	return jm.valid
}

func (jm *JoinMap) IsSpilled() bool {
	if jm == nil {
		return false
	}
	return jm.spilled.Load()
}

// SetMemoryRelease attaches accounting ownership to the JoinMap. The callback
// runs exactly once when the map's physical memory is released.
func (jm *JoinMap) SetMemoryRelease(release func()) {
	jm.memoryRelease = release
}

// SetSpillBuildPayload atomically installs the complete spill dependency.
// The producer must finish the JoinMap reference count first: a spill payload
// is intentionally rejected for a broadcast map because its execution
// protocol has only one physical file/budget owner.
//
// On error, ownership remains with the caller.
func (jm *JoinMap) SetSpillBuildPayload(payload SpillBuildPayload) error {
	if jm == nil || len(payload.Files) == 0 {
		return ErrSpillBuildPayloadEmpty
	}
	if payload.BudgetRef == nil {
		return ErrSpillBuildBudgetRef
	}
	jm.spillMu.Lock()
	defer jm.spillMu.Unlock()
	if jm.spillPayloadTaken {
		return ErrSpillBuildPayloadTaken
	}
	if jm.spillPayloadSet {
		return ErrSpillBuildPayloadSet
	}
	consumers := jm.GetRefCount()
	if consumers != 1 {
		return ErrSpillBuildShared
	}
	jm.spilled.Store(true)
	jm.spillPayload = payload
	jm.spillPayloadSet = true
	return nil
}

// TakeSpillBuildPayload atomically transfers files and the producer budget
// generation to the sole spill consumer.
func (jm *JoinMap) TakeSpillBuildPayload() (SpillBuildPayload, error) {
	if jm == nil {
		return SpillBuildPayload{}, ErrSpillBuildPayloadEmpty
	}
	jm.spillMu.Lock()
	defer jm.spillMu.Unlock()
	if !jm.spillPayloadSet {
		return SpillBuildPayload{}, ErrSpillBuildPayloadEmpty
	}
	if jm.spillPayloadTaken {
		return SpillBuildPayload{}, ErrSpillBuildPayloadTaken
	}
	payload := jm.spillPayload
	jm.spillPayload = SpillBuildPayload{}
	jm.spillPayloadTaken = true
	return payload, nil
}

func (jm *JoinMap) IsDeleted(row uint64) bool {
	return jm.delRows != nil && jm.delRows.Contains(uint64(row))
}

func (jm *JoinMap) FreeMemory() {
	jm.freeMemoryWithPending()
}

// Return only failed removals so a draining board need not retain the map.
func (jm *JoinMap) freeMemoryWithPending() []*SpillFile {
	defer jm.memoryReleaseOnce.Do(func() {
		if jm.memoryRelease != nil {
			jm.memoryRelease()
			jm.memoryRelease = nil
		}
	})
	jm.spillMu.Lock()
	payload := jm.spillPayload
	jm.spillPayload = SpillBuildPayload{}
	jm.spillPayloadTaken = true
	jm.spillMu.Unlock()
	_ = payload.Close()
	jm.sels.Free(jm.mpool)
	// The join map owns delRows, which the hash builder handed over.
	jm.delRows.Free()
	jm.delRows = nil
	jm.nullKeyRows.Free()
	jm.nullKeyRows = nil
	if jm.ihm != nil {
		jm.ihm.Free()
		jm.ihm = nil
	} else if jm.shm != nil {
		jm.shm.Free()
		jm.shm = nil
	}
	if jm.membership != nil {
		jm.membership.Free()
		jm.membership = nil
	}
	batchesMP := jm.batchesMP
	if batchesMP == nil {
		batchesMP = jm.mpool
	}
	for i := range jm.batches {
		jm.batches[i].Clean(batchesMP)
	}
	jm.batches = nil
	if jm.ownedPool != nil {
		mpool.DeleteMPool(jm.ownedPool)
		jm.ownedPool = nil
	}
	jm.payloadColumnChecks = nil
	jm.columnSources = nil
	mpool.FreeSlice(jm.mpool, jm.batchRowEnds)
	jm.batchRowEnds = nil
	jm.valid = false
	return payload.Files
}

// TryLend lets a caller that holds no reference read the published map's
// batches until it calls Return. It reports false once the map's last reference
// is gone. While the map is lent, Free waits: the memory is freed no later than
// its last owner returns from Free, as without a loan. So a borrower must be
// quick, must not wait for an owner of the map, and must not call Free.
//
// FreeMemory does not wait. Its callers free a map that was never published, or
// run after every reader has stopped.
func (jm *JoinMap) TryLend() bool {
	jm.loan.RLock()
	if jm.refCnt.Load() > 0 {
		return true
	}
	jm.loan.RUnlock()
	return false
}

// Return ends a loan of TryLend.
func (jm *JoinMap) Return() {
	jm.loan.RUnlock()
}

func (jm *JoinMap) Free() {
	jm.loan.Lock()
	last := jm.refCnt.TryRelease()
	jm.loan.Unlock()
	if last {
		jm.FreeMemory()
	}
}

func (jm *JoinMap) Size() int64 {
	// TODO: add the size of the other JoinMap parts
	if jm.ihm == nil && jm.shm == nil {
		return 0
	}
	if jm.ihm != nil {
		return jm.ihm.Size()
	} else {
		return jm.shm.Size()
	}
}

func (jm *JoinMap) PreAlloc(n uint64) error {
	if jm.ihm != nil {
		return jm.ihm.PreAlloc(n)
	}
	return jm.shm.PreAlloc(n)
}

type JoinMapMsg struct {
	IsShuffle  bool
	ShuffleIdx int32
	Tag        int32
	Result     JoinMapResult
}

func (t JoinMapMsg) Serialize() []byte {
	panic("top value message only broadcasts on current CN, don't need to serialize")
}

func (t JoinMapMsg) Deserialize([]byte) Message {
	panic("top value message only broadcasts on current CN, don't need to deserialize")
}

func (t JoinMapMsg) NeedBlock() bool {
	return true
}

func (t JoinMapMsg) Destroy() {
	t.destroyWithPending()
}

func (t JoinMapMsg) destroyWithPending() []*SpillFile {
	if jm := t.Result.JoinMap(); jm != nil {
		return jm.freeMemoryWithPending()
	}
	return nil
}

func (t JoinMapMsg) GetMsgTag() int32 {
	return t.Tag
}

func (t JoinMapMsg) DebugString() string {
	buf := bytes.NewBuffer(make([]byte, 0, 400))
	buf.WriteString("joinmap message, tag:" + strconv.Itoa(int(t.Tag)) + "\n")
	if t.IsShuffle {
		buf.WriteString("shuffle index " + strconv.Itoa(int(t.ShuffleIdx)) + "\n")
	}
	if jm := t.Result.JoinMap(); jm != nil {
		buf.WriteString("joinmap rowcnt " + strconv.Itoa(int(jm.rowCnt)) + "\n")
		buf.WriteString("joinmap refcnt " + strconv.Itoa(int(jm.GetRefCount())) + "\n")
	} else if t.Result.IsBuildError() {
		buf.WriteString("joinmap build error " + t.Result.BuildError().Error() + "\n")
	} else {
		buf.WriteString("joinmap is nil \n")
	}
	return buf.String()
}

func (t JoinMapMsg) GetReceiverAddr() MessageAddress {
	return AddrBroadCastOnCurrentCN()
}

func ReceiveJoinMap(tag int32, isShuffle bool, shuffleIdx int32, mb *MessageBoard, ctx context.Context) (*JoinMap, error) {
	result, err := ReceiveJoinMapResult(tag, isShuffle, shuffleIdx, mb, ctx)
	if err != nil {
		return nil, err
	}
	if buildErr := result.BuildError(); buildErr != nil {
		return nil, buildErr.AsError()
	}
	return result.JoinMap(), nil
}

// ReceiveJoinMapResult waits for the immutable terminal dependency result.
// Every receiver has its own MessageReceiver offset, but receives the same
// JoinMapResult and (for failures) the same JoinMapBuildError pointer.
func ReceiveJoinMapResult(tag int32, isShuffle bool, shuffleIdx int32, mb *MessageBoard, ctx context.Context) (JoinMapResult, error) {
	msgReceiver := NewMessageReceiver([]int32{tag}, AddrBroadCastOnCurrentCN(), mb)
	for {
		msgs, ctxDone, err := msgReceiver.ReceiveMessage(true, ctx)
		if err != nil {
			return JoinMapResult{}, err
		}
		if ctxDone {
			return JoinMapResult{}, resolveJoinMapCancellation(ctx, ctx.Err(), false)
		}
		for i := range msgs {
			msg, ok := msgs[i].(JoinMapMsg)
			if !ok {
				panic("expect join map message, receive unknown message!")
			}
			if isShuffle || msg.IsShuffle {
				if shuffleIdx != msg.ShuffleIdx {
					continue
				}
			}
			result := msg.Result
			if !result.Finalized() {
				// A malformed/zero result must not be interpreted as empty.  Keep
				// waiting for the producer's terminal publication.
				continue
			}
			jm := result.JoinMap()
			if result.IsBuildError() {
				buildErr := result.BuildError()
				if errors.Is(buildErr, context.Canceled) ||
					errors.Is(buildErr, context.DeadlineExceeded) {
					if err := resolveJoinMapCancellation(
						ctx, result.Err(), errors.Is(buildErr, context.DeadlineExceeded),
					); err != result.Err() {
						return JoinMapResult{}, err
					}
				}
				return result, nil
			}
			if jm == nil {
				return result, nil
			}
			if !jm.IsValid() {
				panic("join receive a joinmap which has been freed!")
			}
			return result, nil
		}
	}
}

// resolveJoinMapCancellation applies the same precedence regardless of
// whether cancellation is observed before or after the producer's terminal
// message. Query deadlines remain classifiable as DeadlineExceeded; a
// pipeline-local cancellation may instead carry the sibling's substantive
// cause.
func resolveJoinMapCancellation(ctx context.Context, err error, preserveDeadline bool) error {
	if preserveDeadline {
		return context.DeadlineExceeded
	}
	if ctx == nil || ctx.Err() == nil {
		return err
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if cause := firstSubstantiveMoErr(context.Cause(ctx)); cause != nil {
		return cause
	}
	return err
}

// SendJoinMapResult publishes one terminal dependency value without waiting
// for consumer acknowledgement. True means the MessageBoard accepted the
// value's ownership. A closed board rejects the message and leaves
// ownership with the caller.
func SendJoinMapResult(result JoinMapResult, tag int32, isShuffle bool, shuffleIdx int32, mb *MessageBoard) bool {
	if !result.Finalized() || mb == nil || mb.rwMutex == nil {
		return false
	}
	msg := JoinMapMsg{
		IsShuffle:  isShuffle,
		ShuffleIdx: shuffleIdx,
		Tag:        tag,
		Result:     result,
	}
	return trySendMessage(msg, mb)
}

// FinalizeJoinMapBuildError publishes a typed BuildError terminal value.
func FinalizeJoinMapBuildError(mb *MessageBoard, tag int32, isShuffle bool, shuffleIdx int32, err error) bool {
	return SendJoinMapResult(NewJoinMapBuildErrorResult(err), tag, isShuffle, shuffleIdx, mb)
}
