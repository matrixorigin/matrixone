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

package fileservice

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// DecodeSharing opts a scoped reader into sharing immutable conversion results.
// Codec and Parameters must identify all conversion/validation semantics. The
// caller must consume every borrowed decoded view before releasing the complete
// IOVector; only owned results may escape that scope.
// A zero descriptor is ignored. Only write-once, non-reused paths are eligible.
type DecodeSharing struct {
	Codec      string
	Parameters [2]uint64
	// InFlightOnly limits sharing to overlapping conversions. The decoded
	// result has an independent reference per reader and no read-scope lease.
	InFlightOnly bool
}

const (
	sharedDecodeMaxBytes            = 64 << 20
	sharedDecodeMaxEntries          = 64
	sharedDecodeMaxParticipants     = 128
	sharedDecodeWait                = 200 * time.Millisecond
	sharedDecodeFillMaxGenerations  = 64
	sharedDecodeFillMaxParticipants = 128
	sharedDecodeFillWait            = time.Second
)

type decodedReadKey struct {
	path                  string
	offset, size, decoded int64
	policy                Policy
	transient             bool
	codec                 DecodeSharing
	format                string
	source                *cacheRead
}

type decodedRead struct {
	key          decodedReadKey
	done         chan struct{}
	finished     bool
	err          error
	data         fscache.Data // one registry reference, never a wrapper/copy
	participants refs.LockedCount
	bytes        int64
}

type decodedFill struct {
	key          decodedReadKey
	done         chan struct{}
	finished     bool
	participants refs.LockedCount
}

type decodedReadRegistry struct {
	mu        sync.Mutex
	entries   map[decodedReadKey]*decodedRead
	fills     map[decodedReadKey]*decodedFill
	limit     int64
	bytes     int64
	count     int // includes detached generations awaiting final release
	fillCount int // includes completed generations awaiting final release
	reads     int // guarded S3FS reads, not Top-K consumers
	closed    bool
	retire    func()
}

type decodedReadLease struct {
	registry *decodedReadRegistry
	entry    *decodedRead
	released atomic.Bool
}

type decodedFillTicket struct {
	registry   *decodedReadRegistry
	generation *decodedFill
	leader     bool
	released   atomic.Bool
}

func newDecodedReadRegistry(limit int64) *decodedReadRegistry {
	return &decodedReadRegistry{
		entries: make(map[decodedReadKey]*decodedRead),
		fills:   make(map[decodedReadKey]*decodedFill),
		limit:   max(0, min(limit, sharedDecodeMaxBytes)),
	}
}

func sharedDecodeClosed() error {
	return moerr.NewInvalidStateNoCtx("file service closed during shared decompression")
}

func (r *decodedReadRegistry) beginRead() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return false
	}
	r.reads++
	return true
}

func (r *decodedReadRegistry) endRead() {
	r.mu.Lock()
	r.reads--
	var retire func()
	if r.closed && r.reads == 0 {
		retire, r.retire = r.retire, nil
	}
	r.mu.Unlock()
	if retire != nil {
		retire()
	}
}

// acquireFill admits a read-scope notification generation. It deliberately
// carries no decoded data or byte reservation; the memory cache remains the
// only publication and ownership boundary.
func (r *decodedReadRegistry) acquireFill(key decodedReadKey, mayStart bool) (*decodedFillTicket, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, sharedDecodeClosed()
	}
	if generation := r.fills[key]; generation != nil {
		if generation.participants >= sharedDecodeFillMaxParticipants {
			return nil, nil
		}
		generation.participants.Retain()
		return &decodedFillTicket{registry: r, generation: generation}, nil
	}
	if !mayStart || r.fillCount >= sharedDecodeFillMaxGenerations {
		return nil, nil
	}
	generation := &decodedFill{
		key:          key,
		done:         make(chan struct{}),
		participants: 1,
	}
	r.fills[key] = generation
	r.fillCount++
	return &decodedFillTicket{registry: r, generation: generation, leader: true}, nil
}

func (r *decodedReadRegistry) completeFill(generation *decodedFill) {
	if generation == nil {
		return
	}
	r.mu.Lock()
	if !generation.finished {
		generation.finished = true
		if r.fills[generation.key] == generation {
			delete(r.fills, generation.key)
		}
		close(generation.done)
	}
	r.mu.Unlock()
}

func (ticket *decodedFillTicket) wait(ctx context.Context, timeout time.Duration) error {
	if ticket == nil || ticket.leader {
		return nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	wait := ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	select {
	case <-ctx.Done():
		wait.Stop(start)
		return ctx.Err()
	case <-ticket.generation.done:
	case <-timer.C:
	}
	wait.Stop(start)
	return ticket.waitResult(ctx)
}

func (ticket *decodedFillTicket) waitResult(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ticket.registry.mu.Lock()
	closed := ticket.registry.closed
	ticket.registry.mu.Unlock()
	if closed {
		return sharedDecodeClosed()
	}
	return nil
}

func (ticket *decodedFillTicket) finish() {
	if ticket == nil {
		return
	}
	if ticket.leader {
		ticket.registry.completeFill(ticket.generation)
	}
	ticket.release()
}

func (ticket *decodedFillTicket) release() {
	if ticket == nil || !ticket.released.CompareAndSwap(false, true) {
		return
	}
	r, generation := ticket.registry, ticket.generation
	r.mu.Lock()
	if generation.participants.TryRelease() {
		if !generation.finished && r.fills[generation.key] == generation {
			delete(r.fills, generation.key)
		}
		r.fillCount--
	}
	r.mu.Unlock()
}

func (r *decodedReadRegistry) close(retire func()) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	for key, entry := range r.entries {
		delete(r.entries, key)
		if !entry.finished {
			entry.finished, entry.err = true, sharedDecodeClosed()
			close(entry.done)
		}
	}
	for key, generation := range r.fills {
		delete(r.fills, key)
		if !generation.finished {
			generation.finished = true
			close(generation.done)
		}
	}
	if r.reads != 0 {
		r.retire = retire
		retire = nil
	}
	r.mu.Unlock()
	if retire != nil {
		retire()
	}
}

// acquire returns no lease when sharing cannot be admitted. No allocator or
// blocking cache operation runs under the registry mutex.
func (r *decodedReadRegistry) acquire(key decodedReadKey, bytes int64) (lease *decodedReadLease, leader bool, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, false, sharedDecodeClosed()
	}
	if entry := r.entries[key]; entry != nil {
		if entry.participants >= sharedDecodeMaxParticipants {
			return nil, false, nil
		}
		entry.participants.Retain()
		return &decodedReadLease{registry: r, entry: entry}, false, nil
	}
	limit := r.limit
	if key.codec.InFlightOnly {
		// These conversions never pin data for a later read. Even a column
		// too large to cache can share its in-flight allocation.
		limit = sharedDecodeMaxBytes
	}
	if bytes <= 0 || bytes > limit-r.bytes || r.count >= sharedDecodeMaxEntries {
		return nil, false, nil
	}
	key.source.retain()
	entry := &decodedRead{key: key, done: make(chan struct{}), participants: 1, bytes: bytes}
	r.entries[key] = entry
	r.bytes += bytes
	r.count++
	metric.SharedDecodeActive.Inc()
	metric.SharedDecodeReserved.Add(float64(bytes))
	return &decodedReadLease{registry: r, entry: entry}, true, nil
}

// finish seals one generation. A nil data/nil error result means bypass; it
// also retires an abandoned conversion while unwinding a panic, without recover.
func (r *decodedReadRegistry) finish(entry *decodedRead, data fscache.Data, err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if entry.finished {
		return false
	}
	entry.finished, entry.err = true, err
	if data != nil {
		data.Retain()
		entry.data = data
	}
	if (data == nil || entry.key.codec.InFlightOnly) && r.entries[entry.key] == entry {
		delete(r.entries, entry.key)
	}
	close(entry.done)
	return true
}

func (lease *decodedReadLease) release() {
	if lease == nil || !lease.released.CompareAndSwap(false, true) {
		return
	}
	r, entry := lease.registry, lease.entry
	r.mu.Lock()
	if !entry.participants.TryRelease() {
		r.mu.Unlock()
		return
	}
	if r.entries[entry.key] == entry {
		delete(r.entries, entry.key)
	}
	data := entry.data
	entry.data = nil
	r.mu.Unlock()
	entry.key.source.release()
	// Keep quota charged until the retained reference has actually been released.
	if data != nil {
		data.Release()
	}
	r.mu.Lock()
	r.bytes -= entry.bytes
	r.count--
	metric.SharedDecodeReserved.Sub(float64(entry.bytes))
	metric.SharedDecodeActive.Dec()
	r.mu.Unlock()
}

func (r *decodedReadRegistry) decode(ctx context.Context, key decodedReadKey, bytes int64, convert func() (fscache.Data, error)) (data fscache.Data, lease *decodedReadLease, err error) {
	if err = ctx.Err(); err != nil {
		return
	}
	run := func() (fscache.Data, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.mu.Lock()
		closed := r.closed
		r.mu.Unlock()
		if closed {
			return nil, sharedDecodeClosed()
		}
		metric.SharedDecodeConversions.Inc()
		return convert()
	}
	lease, leader, err := r.acquire(key, bytes)
	if err != nil {
		metric.SharedDecodeClosed.Inc()
		return
	}
	if lease == nil {
		metric.SharedDecodeAdmission.Inc()
		data, err = run()
		return
	}
	owned := true
	defer func() {
		if owned {
			lease.release()
			lease = nil
		}
	}()
	entry := lease.entry
	if leader {
		metric.SharedDecodeLeaders.Inc()
		defer r.finish(entry, nil, nil)
		data, err = run()
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			if data != nil {
				data.Release()
				data = nil
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				r.finish(entry, nil, nil)
			} else {
				r.finish(entry, nil, err)
			}
			return
		}
		if data == nil || data.Capacity() > bytes {
			metric.SharedDecodeAdmission.Inc()
			r.finish(entry, nil, nil)
			return
		}
		if !r.finish(entry, data, nil) {
			data.Release()
			data = nil
			err = sharedDecodeClosed()
			return
		}
		owned = false
		return
	}
	timer := time.NewTimer(sharedDecodeWait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		err = ctx.Err()
		return
	case <-timer.C:
		lease.release()
		lease = nil
		owned = false
		metric.SharedDecodeTimeout.Inc()
		data, err = run()
		return
	case <-entry.done:
	}
	r.mu.Lock()
	if r.closed {
		err = sharedDecodeClosed()
	} else if ctx.Err() != nil {
		err = ctx.Err()
	} else {
		err = entry.err
		if err == nil && entry.data != nil {
			data = entry.data
			data.Retain()
		}
	}
	r.mu.Unlock()
	if err != nil {
		return
	}
	if data != nil {
		owned = false
		metric.SharedDecodeReuses.Inc()
		return
	}
	lease.release()
	lease = nil
	owned = false
	metric.SharedDecodeAbandoned.Inc()
	data, err = run()
	return
}

// This is only an admission hint. Used cache data may be evicted, but pending
// reservations cannot make room for a new fill. Existing fills still accept joins.
func sharedDecodeFillMayStart(m *MemCache, decodedSize int64) bool {
	capacity := m.cache.Capacity()
	available := capacity - m.reservedBytes.Load()
	if decodedSize > available || int64(m.BackingSize(int(decodedSize))) > available {
		return false
	}
	_, pressureActive := memoryCachePressureTarget(capacity)
	return !pressureActive
}

func sharedDecodeDiskFillAvailable(d *DiskCache, path string, vector *IOVector) bool {
	if d == nil || d.cache == nil {
		return false
	}
	if len(vector.Entries) == 1 && d.cache.Contains(d.pathForIOEntry(path, vector.Entries[0])) {
		return true
	}
	key := d.objectKey(path)
	for _, e := range vector.Entries {
		if e.Size <= 0 {
			return false
		}
		if _, ok := d.ranges.containing(key, e.Offset, e.Size, nil); !ok {
			return false
		}
	}
	return len(vector.Entries) > 0
}

// sharedDecodeIndexFillAvailable reports whether the index-file cache holds the object of
// an index-object read, which then fills the memory cache as a read of the disk cache does.
func (s *S3FS) sharedDecodeIndexFillAvailable(vector *IOVector) bool {
	if !s.indexObjectReadable(vector.Policy) {
		return false
	}
	_, ok := s.indexObjectCached(vector.FilePath)
	return ok
}

// prepareSharedDecode is called only after a memory-cache miss. The wrapper
// shares conversion, not I/O or cache-update outcomes. Its finalizer runs after
// the enclosing read's deferred cache updates and transfers the ticket to the
// final entry (which helper reads may have replaced).
func (s *S3FS) prepareSharedDecode(vector *IOVector) (func(), error) {
	return s.prepareSharedDecodeInternal(vector, nil)
}

// readDecodeFill belongs to one S3FS read. Only the selected entry can
// start a fill, once on the first disk pass. The ticket outlives disk I/O
// until publication to the memory cache or fallback to another source.
type readDecodeFill struct {
	service *S3FS
	entry   *IOEntry
	key     decodedReadKey
	ticket  *decodedFillTicket
}

func (f *readDecodeFill) finish() {
	f.entry = nil
	f.ticket.finish()
	f.ticket = nil
}

func (f *readDecodeFill) join(ctx context.Context, v *IOVector) error {
	f.entry = nil
	s := f.service
	mayStart := sharedDecodeFillMayStart(s.memCache, f.key.decoded)
	var err error
	f.ticket, err = s.decodedReads.acquireFill(f.key, mayStart)
	if err != nil || !mayStart && f.ticket == nil {
		return err
	}
	if f.ticket != nil && !f.ticket.leader {
		defer f.finish()
		if err := f.ticket.wait(ctx, sharedDecodeFillWait); err != nil {
			return err
		}
	}
	// A prior generation may have published even if we became leader.
	return readFileCache(ctx, s.memCache, v)
}

// A cold range can become readable during the disk pass. Wait for its
// bytes before spending the fill timeout. Never retry a timed-out fill.
func (f *readDecodeFill) beforeRead(ctx context.Context, v *IOVector, entry *IOEntry) (bool, error) {
	if f == nil || entry != f.entry {
		return false, nil
	}
	// Publication is vector-wide. A missing sibling would wake followers
	// before publication on fallback, or tie their wait to unrelated I/O.
	for i := range v.Entries {
		if other := &v.Entries[i]; other != entry && !other.done {
			return false, nil
		}
	}
	if err := f.join(ctx, v); err != nil {
		return false, &failingReadError{err: err}
	}
	return entry.done, nil
}

func (s *S3FS) prepareSharedDecodeInternal(vector *IOVector, fill *readDecodeFill) (func(), error) {
	if s.decodedReads == nil || len(vector.Caches) != 0 || vector.Policy.Any(SkipMemoryCache) {
		return nil, nil
	}
	index := -1
	for i := range vector.Entries {
		if vector.Entries[i].DecodeSharing.Codec == "" {
			continue
		}
		// One selected entry per request. Do not grow per-entry wrapper state
		// or silently choose a winner when a caller marks multiple columns.
		if index >= 0 {
			return nil, nil
		}
		index = i
	}
	if index < 0 {
		return nil, nil
	}
	entry := &vector.Entries[index]
	if entry.cacheAllocationMode == cacheAllocationTransient && !entry.DecodeSharing.InFlightOnly {
		return nil, nil
	}
	sharing := entry.DecodeSharing
	if !cacheableFormat(entry.ToCacheData.Format) || len(sharing.Codec) > 64 || len(vector.FilePath) > 4096 ||
		entry.Offset < 0 || entry.Size <= 0 || entry.CachedDataSize <= 0 || entry.CachedDataSize > int64(^uint(0)>>1) ||
		entry.ToCacheData.Decode == nil || entry.WriterForRead != nil || entry.ReadCloserForRead != nil || entry.ReaderForWrite != nil ||
		entry.done || entry.Data != nil || entry.CachedData != nil || entry.decodeLease != nil {
		return nil, nil
	}
	path, err := parseFilePathAtService(vector.FilePath, s.name)
	if err != nil {
		return nil, err
	}
	if !s.decodedReads.beginRead() {
		return nil, sharedDecodeClosed()
	}
	key := decodedReadKey{path: cleanObjectPath(path.File), offset: entry.Offset, size: entry.Size, decoded: entry.CachedDataSize, policy: vector.Policy, codec: sharing, format: entry.ToCacheData.Format, source: vector.sourceRead}
	if fill != nil && !sharing.InFlightOnly {
		*fill = readDecodeFill{service: s, entry: entry, key: key}
	}
	original := entry.ToCacheData.Decode
	var lease *decodedReadLease
	entry.ToCacheData.Decode = func(ctx context.Context, reader io.Reader, data []byte, allocator CacheDataAllocator) (fscache.Data, error) {
		if int64(len(data)) != key.size {
			return original(ctx, reader, data, allocator)
		}
		bytes := int64(max(s.memCache.BackingSize(int(key.decoded)), s.memCache.uncachedAllocator.BackingSize(int(key.decoded))))
		conversionKey := key
		if sharing.InFlightOnly {
			_, conversionKey.transient = allocator.(*transientDecodeAllocator)
		}
		result, ticket, err := s.decodedReads.decode(ctx, conversionKey, bytes, func() (fscache.Data, error) { return original(ctx, reader, data, allocator) })
		if sharing.InFlightOnly {
			ticket.release()
		} else {
			lease = ticket
		}
		return result, err
	}
	return func() {
		entry := &vector.Entries[index]
		entry.ToCacheData.Decode = original
		if entry.CachedData != nil {
			entry.decodeLease = lease
		} else {
			lease.release()
		}
		s.decodedReads.endRead()
	}, nil
}
