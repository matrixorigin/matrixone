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

package cache

import (
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"os"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/vectorindex"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

// Register the freshness-interval override hook so the query-service handler (mo_ctl
// SetVectorIndexFreshnessInterval) can drive the global cache without importing this package --
// that edge would close a test import cycle through catalog/fileservice.
func init() {
	moruntime.RegisterVectorIndexStaleCheckIntervalSetter(func(d time.Duration) {
		Cache.SetStaleCheckInterval(d)
	})
	moruntime.RegisterVectorIndexCacheKeyCounter(func(key string) int64 {
		return Cache.CountKey(key)
	})
	moruntime.RegisterVectorIndexCacheEvictor(func(ctx context.Context, key string) int64 {
		return Cache.EvictKey(ctx, key)
	})
	moruntime.RegisterVectorIndexCacheKeyLister(func() []string {
		return Cache.Keys()
	})
}

// stalenessCheckEveryNTicks runs the IsStale freshness sweep every Nth HouseKeeping tick.
// The ticker is VectorIndexCacheTTL/2 (2.5m), so N=4 ≈ a 10-minute cross-CN freshness
// cadence — the bound on how long a remote CN can serve a stale index before it ages out.
const stalenessCheckEveryNTicks = 4

// MinStaleCheckInterval is the safety floor for a positive freshness-sweep override
// (SetStaleCheckInterval). A sub-second base ticker would run HouseKeeping every tick and the
// IsStale scan every few ticks fast enough to peg a CN; 1s is small enough for tests to converge
// in seconds yet far from a busy loop. 0 (restore default) is unaffected.
const MinStaleCheckInterval = time.Second

const (
	// refreshLoadRatio limits how often searches replace an outdated entry: it must have
	// served for this many times as long as it took to load. An index with constant writes
	// then spends at most about 1/11 of the time on loads, which searches have to wait for.
	refreshLoadRatio = 10
	// refreshRetryInterval is the time between two attempts to replace an entry, if one
	// failed or the new generation does not fit beside the old one.
	refreshRetryInterval = time.Second
	// appendBuckets is the size of VectorIndexCache.appendedAt.
	appendBuckets = 1 << 12
)

/*
   VectorIndexCache is the generalized cache structure for various algorithm types that share the VectorIndexSearchIf interface.
   Implement the VectorIndexSearchIf such as HnswSearch to able to use VectorIndexCache.

   VectorIndexCache allows to search the vector index concurrently.  Usually vector index model is huge in size and it is not possible
   to load the whole model to memory for each user.  We need a cache that can run concurrently and able to refresh automatically.

   1. When the index is loaded into memory, index can be shared with RWMutex.Rlock() (Read-Only)
   2. With RWMutex.Lock (Write),  index can be loaded from database without race.
   3. HouseKeeping. Index will have time-to-live interval (see VectorIndexCacheTTL).
      3.1 When the index is expired (ExpireAt > 0 && ExpiredAt < Now), index will be deleted from the cache. Ticker go routine will manage the house keeping.
      3.2 ExpiredAt == 0 means index is loading from database so cannot be deleted from housekeeping
      3.3 Every time index is visited by Search/LoadFromDatabase, ExpireAt will be extended to time.Now() + VectorIndexCacheTTL.
*/

const (
	STATUS_NOT_INIT  = 0
	STATUS_LOADED    = 1
	STATUS_DESTROYED = 2
	STATUS_ERROR     = 3
)

var (
	VectorIndexCacheTTL time.Duration     = 5 * time.Minute
	Cache               *VectorIndexCache = NewVectorIndexCache()
)

type retryableLoadError struct {
	cause error
}

func (e retryableLoadError) Error() string {
	return e.cause.Error()
}

func (e retryableLoadError) Unwrap() error {
	return e.cause
}

// errIndexDestroyed is the CACHE's own "this entry is gone, retry" signal, and the only thing
// the search retry loop reacts to. It is compared by IDENTITY, never by error code.
//
// The distinction is load-bearing. moerr.ErrInvalidState is a public code an ALGORITHM may
// raise for its own reasons -- a paused txn client, a failed remote run -- and those are
// permanent for this attempt. Retrying on the code meant a resident entry whose backend kept
// failing was re-invoked forever: `loaded` stays true, the entry stays STATUS_LOADED and in the
// map, so nothing ever changes and the loop spins. Gating on this sentinel keeps the retry to
// the case it exists for -- the cache itself tore the entry down underneath the caller -- and
// lets every backend error propagate on the first attempt.
var errIndexDestroyed = moerr.NewInvalidStateNoCtx("Index destroyed")

// errEmptyGeneration reports that a refresh loaded a generation without data, which the cache
// does not keep (see retireEmptyGeneration).
var errEmptyGeneration = moerr.NewInternalErrorNoCtx("the new generation is empty")

// NewRetryableLoadError marks a cache-internal load outcome that can be retried
// after the exact failed entry is destroyed. Ordinary algorithm load errors,
// including moerr.ErrInvalidState, must not use this marker.
func NewRetryableLoadError(err error) error {
	if err == nil {
		return nil
	}
	return retryableLoadError{cause: err}
}

func IsRetryableLoadError(err error) bool {
	var marker retryableLoadError
	return errors.As(err, &marker)
}

var lifecycleHooks struct {
	sync.RWMutex
	hooks []func(shutdown bool)
}

// RegisterLifecycleHook lets an algorithm-owned pool attach cleanup to the
// cache's housekeeping and process-shutdown lifecycle. Hooks are invoked
// outside the cache map operations, including when the map is empty.
func RegisterLifecycleHook(hook func(shutdown bool)) {
	if hook == nil {
		return
	}
	lifecycleHooks.Lock()
	lifecycleHooks.hooks = append(lifecycleHooks.hooks, hook)
	lifecycleHooks.Unlock()
}

func runLifecycleHooks(shutdown bool) {
	lifecycleHooks.RLock()
	hooks := append([]func(bool){}, lifecycleHooks.hooks...)
	lifecycleHooks.RUnlock()
	for _, hook := range hooks {
		func() {
			defer func() {
				if r := recover(); r != nil {
					logutil.Errorf("[veccache] lifecycle hook panicked (shutdown=%v): %v", shutdown, r)
				}
			}()
			hook(shutdown)
		}()
	}
}

// Various vector index algorithm wants to share with VectorIndexCache need to implement VectorIndexSearchIf interface (see HnswSearch)
type VectorIndexSearchIf interface {
	Search(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error)
	// SearchFloat32 writes results into caller-provided slices to avoid heap allocation.
	// outKeys and outDists must be pre-allocated to nQueries*rt.Limit elements.
	// GPU implementations write float32 distances directly; CPU implementations convert on write.
	SearchFloat32(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, outKeys []int64, outDists []float32) error
	// SearchInto is the box-free, alloc-free-after-warmup twin of Search: instead of
	// returning keys as []any (a heap box per key), it fills a CALLER-OWNED SearchResult —
	// pk column, scores, and covered-INCLUDE columns, all as reusable ColumnBuffers/slices
	// the caller pools and Resets across queries, so a warm query allocates nothing for its
	// results. It is the arbitrary-pk generalization of SearchFloat32 (whose outKeys []int64
	// cannot hold varchar/uuid/decimal pks). The callee Resets out before filling; on return
	// out.Keys.N is the result count, len(out.Dists) == out.Keys.N, and out.Include (when
	// rt.RequestedIncludeColumns is set) holds one buffer per FULL index INCLUDE column.
	// Implemented by fulltext2; the vector algos stub it "not supported" until each migrates
	// (mirrors how fulltext2 stubs SearchFloat32).
	SearchInto(proc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error
	// Preload does the measurable, non-resident half of a load: read the metadata, fetch the
	// artifacts, and work out what the index will cost -- everything up to, but not
	// including, materializing it in host or device memory. After it returns, GetIndexSize
	// reports the size the following Load will claim.
	//
	// The split exists so the cache can reclaim room for THIS index before it is loaded,
	// rather than discovering the cost afterwards. It is what makes peak residency track the
	// budget instead of exceeding it by one whole index, and it lets the reclaim happen while
	// no entry lock is held -- the cache calls Preload and Load as separate locked sections
	// and does its bookkeeping in the gap between them.
	//
	// Two obligations. It must leave nothing resident that Destroy would not release, because
	// a load can be abandoned between Preload and Load. And it must be safe to call AGAIN on
	// the same object after a completed Destroy: Search/SearchInto re-wrap the caller's algo on
	// every retry attempt, so an entry that was evicted mid-load comes back here. The retry
	// paths wait on awaitDestroyed first, so an implementation may assume the previous
	// teardown finished -- but not that it never ran.
	Preload(*sqlexec.SqlProcess) error
	Load(*sqlexec.SqlProcess) error
	// GetIndexSize reports the bytes this index holds resident after a successful Load, for
	// the max_index_cache_size governor, split by arena: hostBytes is RAM, deviceBytes is
	// VRAM. They are NOT interchangeable and must never be summed into one figure -- a CN has
	// far more of one than the other, so a conflated total bounds neither. An implementation
	// reports 0 for an arena it does not occupy: the CPU algos report host only, the cuVS
	// algos report the device-resident quantity their load gate already measures.
	//
	// The cache calls it once, right after Load, and caches the result on the entry, so it
	// need not be cheap and is never called on the search path.
	GetIndexSize() (hostBytes, deviceBytes int64)
	// BuildTS reports the greatest source-table commit this loaded generation reflects,
	// for the async-index freshness gate. fulltext2 returns MAX(metadata.build_ts); the
	// vector algos, whose freshness is handled elsewhere, return 0. 0 = unknown.
	BuildTS() int64
	Destroy()
}

// ReasonGenerationChanged is the eviction reason of an index a newer generation replaced.
const ReasonGenerationChanged = "generation_changed"

// cacheInvalidationAware is an optional lifecycle hook. It is intentionally
// not part of VectorIndexSearchIf so existing vector algorithms keep their
// contract unchanged; FULLTEXT2 uses it to classify the next load miss.
type cacheInvalidationAware interface {
	OnCacheInvalidated(reason string)
}

// devicePlacement is implemented by an algorithm whose device bytes land on SPECIFIC GPUs. The
// governor needs it because placement, not the sum, is what a load has to fit into: a SINGLE_GPU
// index occupies devices[0] alone, so an aggregate budget spanning every card can be satisfied
// while the one card the arrival needs is full.
//
// An algorithm that does not implement it is charged as before, against the aggregate.
type devicePlacement interface {
	DeviceResidency() map[int]int64
}

// reservationAware is implemented by an algorithm whose own load-time memory gate must account
// for loads already in flight. The governor knows what the arrivals ahead of this one promised;
// a gate that samples free memory alone cannot, and two concurrent loads then spend it twice.
type reservationAware interface {
	SetReservedAhead(int64)
}

type loadWaiterAware interface {
	SetLoadWaiters(int64)
}

type loadObservationFinisher interface {
	FinishLoadObservation()
}

// StaleChecker is an OPTIONAL capability an algo's search impl may implement (currently
// fulltext2). It reports whether the loaded index has fallen behind the persisted index —
// e.g. a CDC append / REBUILD applied on ANOTHER CN, which the local process-scoped Remove
// never sees. HouseKeeping calls it periodically and force-expires stale entries so the next
// search reloads; this is how cross-CN cache coherence is maintained by PULL (each CN checks
// its own entries) with no invalidation broadcast. Impls MUST run their own short background
// txn (the check fires on the housekeeping goroutine, not the search path) and MUST return an
// error rather than "stale" on a transient failure, so a meta-read blip can't trigger a
// reload storm. An impl that cannot determine freshness returns (false, nil).
//
// DESIGN DECISION — EVENTUAL consistency, not immediate (won't-fix, by design): Search serves a
// warmed entry directly and does NOT validate freshness on the query path (that would put a meta
// read on every search — the perf floor this cache exists to avoid). Coherence is the periodic
// PULL sweep only: it runs every stalenessCheckEveryNTicks ticks of the TTL/2 ticker and evicts a
// stale entry on the NEXT housekeeping pass, so after a writer commits on another CN a warm remote
// entry can keep answering the pre-CDC/MERGE/REBUILD snapshot for up to ~10–12.5 minutes before it
// is reloaded. This is intentional: the contract is that a stale entry is EVENTUALLY removed, not
// that reads are correct the instant the writer commits. Do NOT "fix" it by validating on the
// search path or by broadcasting invalidations; if a caller ever needs read-your-writes across CNs,
// that is a separate, opt-in requirement (or disable this cache for that index in multi-CN).
// An append on THIS CN does not wait for the sweep: see RemoveIdle.
type StaleChecker interface {
	IsStale() (bool, error)
}

// base VectorIndex Search structure for VectorIndexSearchIf (see HnswSearch)
type VectorIndexSearch struct {
	// Immutable from the moment this entry is published in IndexMap.
	// Warm reads need no lookup in the cache-wide commit map.
	commitFloor *timestamp.Timestamp
	// snapshot is the read timestamp of the loader, empty if it is unknown (see
	// refreshesAfterAppend), and created is when the wrapper was made. Immutable once the entry is in IndexMap.
	snapshot timestamp.Timestamp
	created  time.Time
	// loadTime is how long the load took, in nanoseconds. Set before STATUS_LOADED.
	loadTime atomic.Int64
	// outdatedBy is the oldest snapshot that may see an append which this entry does not
	// have, or nil. See refreshOutdated.
	outdatedBy  atomic.Pointer[timestamp.Timestamp]
	refreshing  atomic.Bool  // one search replaces the entry
	refreshAt   atomic.Int64 // not before this time, in microseconds
	Mutex       sync.RWMutex
	ExpireAt    atomic.Int64
	LastUpdate  atomic.Int64
	Status      atomic.Int32 // 0 - NOT INIT, 1 - LOADED, 2 - marked as outdated,  3 - DESTROYED,  4 or above ERRCODE
	Algo        VectorIndexSearchIf
	Cond        *sync.Cond // NOTE: this is RWCond. Wait() will use mutex.RLock() and mutex.RUnlock()
	loadWaiters atomic.Int64
	ttlMu       sync.Mutex  // serializes sliding TTL renewal with eviction claims
	stale       atomic.Bool // set by the IsStale freshness check; reclaimed next sweep. Separate from
	// ExpireAt so a concurrent Search's extend() (sliding TTL) can't un-mark a stale entry.
	evicting atomic.Bool
	// ready is closed once initial loading reaches any terminal state (LOADED, ERROR,
	// DESTROYED). nil on legacy struct-literal test entries built without newVectorIndexSearch.
	ready        chan struct{}
	readyOnce    sync.Once
	evictingCh   chan struct{}
	evictingOnce sync.Once
	loadErr      atomic.Pointer[error]
	// destroyed is closed once this wrapper's Algo teardown has finished, so a caller about to
	// REUSE that Algo in a fresh wrapper can wait for the old one to let go of it. See
	// awaitDestroyed.
	destroyed   chan struct{}
	destroyOnce sync.Once
	// accountID is the tenant that loaded this entry, taken from the loading request. An
	// index table name is globally unique, so a key belongs to one tenant for its whole life.
	accountID atomic.Uint32
	// hostBytes/deviceBytes are Algo.GetIndexSize() published by captureSize under this
	// entry's lock -- an estimate after Preload, the real figure after Load -- and are the
	// ONLY size the governor reads. Kept apart because RAM and VRAM are separate budgets.
	// Both 0 until Preload runs; usage sums ignore them until Status is STATUS_LOADED, so the
	// estimate never counts toward anyone's budget.
	hostBytes   atomic.Int64
	deviceBytes atomic.Int64
	// buildTS is Algo.BuildTS() published by captureSize under this entry's lock, so the
	// freshness gate (GetBuildTS) reads it from the atomic and never touches the algo, which
	// a concurrent eviction may be tearing down. 0 until Load runs.
	buildTS atomic.Int64
	// devicePerCard is deviceBytes broken down by GPU, published by captureSize when the
	// algorithm knows its placement. nil means "aggregate only".
	devicePerCard    atomic.Value // map[int]int64
	invalidationOnce sync.Once
}

// newVectorIndexSearch wraps algo for the cache. Both retry loops build every attempt through
// here, so each attempt's wrapper has its own teardown signal.
func newVectorIndexSearch(algo VectorIndexSearchIf) *VectorIndexSearch {
	s := &VectorIndexSearch{
		Algo:       algo,
		created:    time.Now(),
		ready:      make(chan struct{}),
		evictingCh: make(chan struct{}),
		destroyed:  make(chan struct{}),
	}
	// Keep Cond initialized on RLocker for external tests and legacy struct-literal callers.
	s.Cond = sync.NewCond(s.Mutex.RLocker())
	return s
}

func (s *VectorIndexSearch) broadcastCond() {
	if s.Cond != nil {
		s.Cond.Broadcast()
	}
}

func (s *VectorIndexSearch) markReady() {
	if s.ready != nil {
		s.readyOnce.Do(func() { close(s.ready) })
	}
}

func (s *VectorIndexSearch) markEvicting() {
	if s.evictingCh != nil {
		s.evictingOnce.Do(func() { close(s.evictingCh) })
	}
}

func (s *VectorIndexSearch) storeLoadErr(err error) {
	if err == nil {
		return
	}
	errCopy := err
	s.loadErr.Store(&errCopy)
}

func (s *VectorIndexSearch) terminalLoadError() error {
	if p := s.loadErr.Load(); p != nil && *p != nil {
		return *p
	}
	return moerr.NewInternalErrorNoCtx("Load index error")
}

func cancelErr(ctx context.Context, done <-chan struct{}) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if done != nil {
		select {
		case <-done:
			return context.Canceled
		default:
		}
	}
	return nil
}

// awaitReady waits without holding s.Mutex or s.ttlMu until initial loading publishes a
// terminal state, the entry begins eviction, or the caller is cancelled (via ctx or done).
func (s *VectorIndexSearch) awaitReady(ctx context.Context, done <-chan struct{}) error {
	if err := cancelErr(ctx, done); err != nil {
		return err
	}
	if s.Status.Load() != STATUS_NOT_INIT || s.ready == nil {
		return nil
	}
	select {
	case <-s.ready:
		return cancelErr(ctx, done)
	default:
	}
	if s.evicting.Load() {
		return errIndexDestroyed
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	s.loadWaiters.Add(1)
	defer s.loadWaiters.Add(-1)
	select {
	case <-s.ready:
		return cancelErr(ctx, done)
	case <-s.evictingCh:
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		return errIndexDestroyed
	case <-ctxDone:
		return ctx.Err()
	case <-done:
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		return context.Canceled
	}
}

// markDestroyed publishes that Algo teardown is complete. Idempotent, and a no-op on a wrapper
// built without the constructor (tests), whose awaitDestroyed then returns immediately.
func (s *VectorIndexSearch) markDestroyed() {
	if s.destroyed == nil {
		return
	}
	s.destroyOnce.Do(func() { close(s.destroyed) })
}

// awaitDestroyed blocks until this wrapper has finished tearing its Algo down.
//
// The retry loops in Search/SearchInto re-wrap the SAME caller-supplied algo on every attempt,
// so without this a retry can call Preload/Load on an algo that an evicting goroutine is still
// inside Destroy on: two wrappers, two different mutexes, one object -- a data race, and a load
// that reuses state another goroutine is tearing down.
//
// It cannot hang. An entry only becomes unreachable through a CompareAndDelete that is
// immediately followed by Destroy or destroyFailedLoad (evictEntry, discardFailedLoad, and both
// load error paths), so whoever takes the entry away always completes the teardown and closes
// this channel. The wait is bounded by whatever that Destroy waits on -- at worst an in-flight
// search holding the read lock.
// searchCtx is the caller's context, or Background when there is none to honour. A nil
// SqlProcess (and one carrying neither a Proc nor a SqlCtx) is legal on the internal load paths
// and in tests; cancellation simply does not apply to those callers.
func searchCtx(sqlproc *sqlexec.SqlProcess) context.Context {
	if sqlproc == nil || (sqlproc.Proc == nil && sqlproc.SqlCtx == nil) {
		return context.Background()
	}
	if ctx := sqlproc.GetContext(); ctx != nil {
		return ctx
	}
	return context.Background()
}

// awaitDestroyed blocks until this wrapper has finished tearing its Algo down, or until ctx is
// done -- whichever comes first.
//
// ONLY THE LOADER MAY CALL THIS. The retry loops re-wrap the SAME caller-supplied algo on every
// attempt, so a retry can otherwise call Preload/Load on an algo an evicting goroutine is still
// inside Destroy on. That hazard exists only when this wrapper wraps the caller's OWN algo: a
// caller that merely found someone else's resident entry shares nothing with it, since the
// search path reads the cached Algo and never touches the passed newalgo.
//
// Cancellation matters because the wait is bounded only by the teardown, and Destroy takes the
// write lock -- so without a context a caller can be parked behind an unrelated goroutine's
// in-flight native search, unable to honour its own deadline, for an entry it shares nothing
// with. It returns ctx.Err() in that case; the caller is being abandoned anyway.
func (s *VectorIndexSearch) awaitDestroyed(ctx context.Context) error {
	return s.awaitDestroyedWithDone(ctx, nil)
}

func (s *VectorIndexSearch) awaitDestroyedWithDone(ctx context.Context, done <-chan struct{}) error {
	if s.destroyed == nil {
		return nil
	}
	if err := cancelErr(ctx, done); err != nil {
		return err
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	if ctxDone == nil && done == nil {
		<-s.destroyed
		return nil
	}
	select {
	case <-s.destroyed:
		return nil
	case <-ctxDone:
		return ctx.Err()
	case <-done:
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		return context.Canceled
	}
}

// tryClaimIdle takes the entry's search lock IF no search is in flight, and KEEPS it. The
// caller owns the entry from here until it calls destroyClaimed or releaseClaim -- no search
// can start in between, so the decision "this one is idle" is still true when the destroy runs.
//
// The governor needs a victim it can destroy without waiting: destroy takes the same lock, so
// taking a busy entry parks the CACHE MISS that triggered the eviction behind somebody else's
// search. It used to ask with a TryLock/Unlock pair and then destroy later, which answered a
// question about the past: a search starting in that window turned the "free" victim into
// exactly the blocking destroy the check existed to avoid, and with no busy fallback left the
// pass had already committed to this victim. Claiming and holding closes that window.
//
// Returns false when a search holds the lock; the caller moves on to the next candidate.
func (s *VectorIndexSearch) tryClaimIdle() bool {
	return s.Mutex.TryLock()
}

// releaseClaim drops a claim taken by tryClaimIdle without destroying the entry, for when a
// later check (the map CAS, the eviction flag) rules the victim out.
func (s *VectorIndexSearch) releaseClaim() {
	s.Mutex.Unlock()
}

func (s *VectorIndexSearch) Destroy() {
	s.DestroyWithReason("")
}

// notifyCacheInvalidated passes reason to the algorithm's optional hook, at most once per
// wrapper. Every teardown calls it before Algo.Destroy, with "" when it has no reason, so a
// notification from a losing eviction claimant either completes before that Destroy or is
// skipped.
func (s *VectorIndexSearch) notifyCacheInvalidated(reason string) {
	s.invalidationOnce.Do(func() {
		if reason == "" {
			return
		}
		if aware, ok := s.Algo.(cacheInvalidationAware); ok {
			aware.OnCacheInvalidated(reason)
		}
	})
}

func (s *VectorIndexSearch) beginEviction(recheckTTL bool) bool {
	s.ttlMu.Lock()
	defer s.ttlMu.Unlock()
	if recheckTTL {
		// Search renews ExpireAt under the same gate. The final TTL check and
		// claim are therefore atomic with respect to a sliding renewal.
		if !s.stale.Load() && !s.Expired() {
			return false
		}
	}
	if !s.evicting.CompareAndSwap(false, true) {
		return false
	}
	s.markEvicting()
	return true
}

func (s *VectorIndexSearch) destroyLocked(reason string) {
	defer func() {
		s.Status.Store(STATUS_DESTROYED)
		s.Mutex.Unlock()
		s.markDestroyed()
		s.markReady()
		s.broadcastCond()
	}()
	// A failing invalidation hook must not skip releasing the native handle.
	defer s.Algo.Destroy()
	s.notifyCacheInvalidated(reason)
}

// destroyClaimed destroys an entry whose search lock the caller ALREADY holds via
// tryClaimIdle, and releases it. Same work as DestroyWithReason, minus the acquire it would
// deadlock on.
func (s *VectorIndexSearch) destroyClaimed(reason string) {
	s.destroyLocked(reason)
}

func (s *VectorIndexSearch) DestroyWithReason(reason string) {
	s.Mutex.Lock()
	s.destroyLocked(reason)
}

// destroyFailedLoad releases an entry whose load failed after the caller has
// removed that exact entry from the map. It deliberately skips the optional
// invalidation hook: FULLTEXT2 clears reusable state in Load's error defer, and
// invoking a key-wide hook after a replacement load starts could clear the new
// generation. It still consumes the hook's once, so a concurrent eviction
// claimant's notification cannot reach the algorithm after this Destroy. The
// lock still serializes destruction with waiters/searchers.
func (s *VectorIndexSearch) destroyFailedLoad() {
	s.Mutex.Lock()
	s.destroyLocked("")
}

// acquireLoadLock acquires s.Mutex.Lock() for Preload/Load while remaining responsive
// to concurrent eviction (returning errIndexDestroyed) and caller cancellation (via ctx
// or done). Without this, an eviction that wins s.Mutex.Lock() in the gap between Preload
// and Load (or before Preload) would block the loader on s.Mutex.Lock() for the entire
// duration of Destroy, bypassing awaitDestroyedWithDone's cancellation checks.
func (s *VectorIndexSearch) acquireLoadLock(ctx context.Context, done <-chan struct{}) error {
	if s.evicting.Load() || s.Status.Load() != STATUS_NOT_INIT {
		return errIndexDestroyed
	}
	if err := cancelErr(ctx, done); err != nil {
		return err
	}
	if s.Mutex.TryLock() {
		if s.evicting.Load() || s.Status.Load() != STATUS_NOT_INIT {
			s.Mutex.Unlock()
			return errIndexDestroyed
		}
		return nil
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	for attempt := 0; ; attempt++ {
		if s.evicting.Load() || s.Status.Load() != STATUS_NOT_INIT {
			return errIndexDestroyed
		}
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		if s.Mutex.TryLock() {
			if s.evicting.Load() || s.Status.Load() != STATUS_NOT_INIT {
				s.Mutex.Unlock()
				return errIndexDestroyed
			}
			return nil
		}
		if attempt == 0 {
			runtime.Gosched()
			continue
		}
		delay := time.Millisecond
		if attempt > 4 {
			delay = 5 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		stopTimer := func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		select {
		case <-s.evictingCh:
			stopTimer()
			return errIndexDestroyed
		case <-s.destroyed:
			stopTimer()
			return errIndexDestroyed
		case <-ctxDone:
			stopTimer()
			return ctx.Err()
		case <-done:
			stopTimer()
			if err := cancelErr(ctx, done); err != nil {
				return err
			}
			return context.Canceled
		case <-timer.C:
		}
	}
}

// Preload runs the algorithm's measuring half under the same lock discipline as Load. It is a
// SEPARATE locked section on purpose: the caller reclaims cache room between Preload and Load,
// and must not do that while holding this entry's write lock (it would block on a victim's lock,
// and would run the governor's catalog read under a lock held across a whole index load).
//
// Releasing the lock in the gap is safe. Only the LoadOrStore winner ever reaches here, so no
// second loader can interleave; searchers wait on ready/evictingCh without holding locks; and
// an eviction claimed in the gap is caught by Load's evicting check, which sends the caller
// around the retry loop.
func (s *VectorIndexSearch) Preload(sqlproc *sqlexec.SqlProcess) error {
	return s.preload(sqlproc, nil)
}

func (s *VectorIndexSearch) preload(sqlproc *sqlexec.SqlProcess, done <-chan struct{}) error {
	if err := s.acquireLoadLock(searchCtx(sqlproc), done); err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished && s.Status.Load() == STATUS_NOT_INIT {
			s.Status.Store(STATUS_ERROR)
		}
		s.Mutex.Unlock()
		if s.Status.Load() != STATUS_NOT_INIT {
			s.markReady()
			s.broadcastCond()
		}
	}()
	if err := s.Algo.Preload(sqlproc); err != nil {
		finished = true
		return err
	}
	s.captureSize()
	finished = true
	return nil
}

// captureSize reads Algo.GetIndexSize into the entry's atomics. MUST be called under the entry
// lock: GetIndexSize walks algorithm state (s.Indexes and friends) that Destroy nils out, so
// reading it from outside -- as the governor would, between Preload and Load -- races a
// concurrent eviction. Publishing to atomics here means the governor never touches the algo.
func (s *VectorIndexSearch) captureSize() {
	host, device := s.Algo.GetIndexSize()
	s.hostBytes.Store(host)
	s.deviceBytes.Store(device)
	s.buildTS.Store(s.Algo.BuildTS())
	if placed, ok := s.Algo.(devicePlacement); ok {
		if perCard := placed.DeviceResidency(); len(perCard) > 0 {
			s.devicePerCard.Store(perCard)
		}
	}
}

// deviceResidency returns this entry's bytes per GPU, or nil when the algorithm does not know
// its placement. Read from the atomic, never from the algorithm, which a concurrent eviction
// may be tearing down.
func (s *VectorIndexSearch) deviceResidency() map[int]int64 {
	perCard, _ := s.devicePerCard.Load().(map[int]int64)
	return perCard
}

func (s *VectorIndexSearch) Load(sqlproc *sqlexec.SqlProcess) error {
	return s.load(sqlproc, nil, nil)
}

func (s *VectorIndexSearch) load(sqlproc *sqlexec.SqlProcess, done <-chan struct{}, emptyGen *bool) error {
	if err := s.acquireLoadLock(searchCtx(sqlproc), done); err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished && s.Status.Load() == STATUS_NOT_INIT {
			s.Status.Store(STATUS_ERROR)
		}
		s.Mutex.Unlock()
		if s.Status.Load() != STATUS_NOT_INIT {
			s.markReady()
		}
		s.broadcastCond()
	}()

	err := s.Algo.Load(sqlproc)
	if aware, ok := s.Algo.(loadWaiterAware); ok {
		aware.SetLoadWaiters(s.loadWaiters.Load())
	}
	if finisher, ok := s.Algo.(loadObservationFinisher); ok {
		finisher.FinishLoadObservation()
	}
	if err != nil {
		// Superseded loads are retryable for both the initiating caller and
		// waiters already blocked on this entry. Publish the destroyed state
		// before markReady/Broadcast so every waiter takes the retry path. Other load
		// errors, including ordinary ErrInvalidState, remain terminal.
		if IsRetryableLoadError(err) {
			s.Status.Store(STATUS_DESTROYED)
		} else {
			s.storeLoadErr(err)
			s.Status.Store(STATUS_ERROR)
		}
		finished = true
		return err
	}
	// Replace Preload's estimate with what the load actually claimed, still under this lock.
	s.captureSize()
	// Cancellation can prevent the loader from ever acquiring the read lock.
	// Snapshot emptiness under the load lock so it can still retire this generation.
	if emptyGen != nil {
		*emptyGen = algoEmptyGeneration(s)
	}
	s.loadTime.Store(int64(time.Since(s.created)))
	// Publish ExpireAt/LastUpdate before STATUS_LOADED so lock-free Status readers
	// (e.g. governor snapshotResidentsByDevice) never observe a zero ExpireAt.
	s.extend(true)
	// Loaded
	s.Status.Store(STATUS_LOADED)
	finished = true
	return nil
}

func (s *VectorIndexSearch) Expired() bool {
	//s.Mutex.RLock()
	//defer s.Mutex.RUnlock()

	ts := s.ExpireAt.Load()
	now := time.Now().UnixMicro()
	return (ts > 0 && ts < now)
}

// markStale flags this entry for reclamation by the NEXT HouseKeeping sweep. Used by the
// IsStale freshness check to schedule eviction of a stale index without evicting inline (the
// removal always goes through the single expired/stale-sweep path, keeping Search pure-read).
// A dedicated flag (not ExpireAt) so a concurrent Search's extend() sliding TTL cannot
// un-mark a hot stale entry.
func (s *VectorIndexSearch) markStale() {
	s.stale.Store(true)
}

func (s *VectorIndexSearch) extend(update bool) {
	s.ttlMu.Lock()
	defer s.ttlMu.Unlock()
	s.extendLocked(update)
}

func (s *VectorIndexSearch) extendLocked(update bool) {
	now := time.Now()
	if update {
		s.LastUpdate.Store(now.UnixMicro())
	}
	ts := time.Now().Add(VectorIndexCacheTTL).UnixMicro()
	s.ExpireAt.Store(ts)
}

func (s *VectorIndexSearch) extendForSearch() bool {
	s.ttlMu.Lock()
	defer s.ttlMu.Unlock()
	if s.evicting.Load() {
		return false
	}
	s.extendLocked(false)
	return true
}

// acquireReadLock waits cancellably for initial load completion, acquires s.Mutex.RLock,
// checks terminal status, and renews the sliding TTL under s.ttlMu.
//
// Lock order is strictly Mutex -> ttlMu (matching evictIdleEntry and Load), avoiding the
// AB-BA deadlock that acquiring ttlMu before Mutex.RLock would cause. On a nil-ready entry
// (struct-literal unit tests), it falls back to Cond.Wait for compatibility.
// When it returns nil, the caller owns s.Mutex.RLock and MUST call s.Mutex.RUnlock.
func (s *VectorIndexSearch) acquireReadLock(ctx context.Context, done <-chan struct{}) error {
	if s.ready == nil {
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		preloadWaiter := s.Status.Load() == STATUS_NOT_INIT
		if preloadWaiter {
			s.loadWaiters.Add(1)
		}
		s.Mutex.RLock()
		if preloadWaiter {
			s.loadWaiters.Add(-1)
		}
		if s.evicting.Load() {
			s.Mutex.RUnlock()
			return errIndexDestroyed
		}
		for s.Status.Load() == STATUS_NOT_INIT {
			if s.Cond == nil {
				s.Mutex.RUnlock()
				return s.terminalLoadError()
			}
			s.loadWaiters.Add(1)
			s.Cond.Wait()
			s.loadWaiters.Add(-1)
		}
		status := s.Status.Load()
		if status >= STATUS_DESTROYED {
			s.Mutex.RUnlock()
			if status == STATUS_DESTROYED {
				return errIndexDestroyed
			}
			return s.terminalLoadError()
		}
		if !s.extendForSearch() {
			s.Mutex.RUnlock()
			return errIndexDestroyed
		}
		return nil
	}

	if err := s.awaitReady(ctx, done); err != nil {
		return err
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	for attempt := 0; ; attempt++ {
		if err := cancelErr(ctx, done); err != nil {
			return err
		}
		if s.evicting.Load() {
			return errIndexDestroyed
		}
		if status := s.Status.Load(); status >= STATUS_DESTROYED {
			if status == STATUS_DESTROYED {
				return errIndexDestroyed
			}
			return s.terminalLoadError()
		}
		if s.Mutex.TryRLock() {
			if s.evicting.Load() {
				s.Mutex.RUnlock()
				return errIndexDestroyed
			}
			status := s.Status.Load()
			if status >= STATUS_DESTROYED {
				s.Mutex.RUnlock()
				if status == STATUS_DESTROYED {
					return errIndexDestroyed
				}
				return s.terminalLoadError()
			}
			if status == STATUS_NOT_INIT {
				s.Mutex.RUnlock()
				if err := s.awaitReady(ctx, done); err != nil {
					return err
				}
				continue
			}
			if !s.extendForSearch() {
				s.Mutex.RUnlock()
				return errIndexDestroyed
			}
			return nil
		}
		if s.evicting.Load() {
			return errIndexDestroyed
		}
		if status := s.Status.Load(); status >= STATUS_DESTROYED {
			if status == STATUS_DESTROYED {
				return errIndexDestroyed
			}
			return s.terminalLoadError()
		}
		if attempt == 0 {
			runtime.Gosched()
			continue
		}
		delay := time.Millisecond
		if attempt > 4 {
			delay = 5 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		stopTimer := func() {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
		select {
		case <-s.evictingCh:
			stopTimer()
			if err := cancelErr(ctx, done); err != nil {
				return err
			}
			return errIndexDestroyed
		case <-s.destroyed:
			stopTimer()
			if err := cancelErr(ctx, done); err != nil {
				return err
			}
			return errIndexDestroyed
		case <-ctxDone:
			stopTimer()
			return ctx.Err()
		case <-done:
			stopTimer()
			if err := cancelErr(ctx, done); err != nil {
				return err
			}
			return context.Canceled
		case <-timer.C:
		}
	}
}

func (s *VectorIndexSearch) Search(sqlproc *sqlexec.SqlProcess, newalgo VectorIndexSearchIf, query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	return s.read(searchCtx(sqlproc), rt, func(algo VectorIndexSearchIf) (any, []float64, error) {
		return algo.Search(sqlproc, query, rt)
	})
}

func clearSearchOutput(out *vectorindex.SearchOutput) {
	if out == nil {
		return
	}
	if out.Keys != nil {
		out.Keys.Reset()
	}
	out.Dists = out.Dists[:0]
	for _, col := range out.Include {
		if col != nil {
			col.Reset()
		}
	}
	out.Include = out.Include[:0]
}

func (s *VectorIndexSearch) read(ctx context.Context, rt vectorindex.RuntimeConfig, read func(VectorIndexSearchIf) (any, []float64, error)) (keys any, distances []float64, err error) {
	if err = s.acquireReadLock(ctx, rt.EmitDone); err != nil {
		return nil, nil, err
	}
	defer s.Mutex.RUnlock()

	// The cached index's configuration is immutable for its lifetime (a config change
	// evicts the entry via Cache.Remove), so there is nothing to refresh from newalgo
	// here. Search is therefore pure-read under the shared read lock — no mutation of the
	// cached algo, so concurrent searches on one entry cannot race on its config.
	//
	// Publish the generation being searched to the caller UNDER this lock, atomic with the search,
	// so a follow-up bounded to it (the fulltext2 json-probe tail) cannot bind a newer generation a
	// concurrent evict+reload publishes after this returns. See RuntimeConfig.SearchedBuildTS.
	if rt.SearchedBuildTS != nil {
		*rt.SearchedBuildTS = s.buildTS.Load()
	}
	keys, distances, err = read(s.Algo)
	if rt.EmptyGeneration != nil {
		*rt.EmptyGeneration = algoEmptyGeneration(s)
	}
	if err != nil {
		return nil, nil, err
	}
	return keys, distances, nil
}

// SearchInto mirrors Search but routes to the box-free SearchInto (caller-owned out
// SearchResult). Same shared-read-lock / status discipline.
func (s *VectorIndexSearch) SearchInto(sqlproc *sqlexec.SqlProcess, query any, rt vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error {
	succeeded := false
	defer func() {
		if !succeeded {
			clearSearchOutput(out)
		}
	}()
	if err := s.acquireReadLock(searchCtx(sqlproc), rt.EmitDone); err != nil {
		return err
	}
	defer s.Mutex.RUnlock()

	// See Search: publish the searched generation under this lock for a bounded follow-up.
	if rt.SearchedBuildTS != nil {
		*rt.SearchedBuildTS = s.buildTS.Load()
	}
	err := s.Algo.SearchInto(sqlproc, query, rt, out)
	if rt.EmptyGeneration != nil {
		*rt.EmptyGeneration = algoEmptyGeneration(s)
	}
	if err != nil {
		return err
	}
	succeeded = true
	return nil
}

// implementation of VectorIndexCache
type VectorIndexCache struct {
	IndexMap    sync.Map
	committedMu sync.RWMutex
	committedAt map[uint16]commitSlot
	// appendedAt has, for each hash of a key, the newest commit given to RemoveIdle. It
	// detects a loader with an older snapshot that comes after the commit. The commit can be
	// one of another key in the bucket, see markOutdatedLoader.
	appendedAt     [appendBuckets]atomic.Pointer[timestamp.Timestamp]
	TickerInterval time.Duration
	ticker         *time.Ticker
	done           chan bool
	sigc           chan os.Signal
	started        atomic.Bool
	exited         atomic.Bool
	once           sync.Once
	hkTicks        int         // HouseKeeping tick counter, gates the IsStale sweep cadence
	staleChecking  atomic.Bool // single-flight guard for the async freshness sweep
	capRefreshing  atomic.Bool // single-flight guard for the async cap refresh + enforcement

	// staleCheckIntervalNs overrides the cross-CN freshness (IsStale) sweep's BASE ticker, in
	// nanoseconds. 0 (the default) keeps the built-in ~10-minute cadence (VectorIndexCacheTTL/2
	// ticker × stalenessCheckEveryNTicks). >0 shortens the ticker; the sweep still runs every
	// stalenessCheckEveryNTicks ticks, so the effective freshness period is that × the override
	// (e.g. 2s → ~8s). Refresh remains entirely the periodic sweep's job -- this only changes its
	// cadence. Sys-admin-only test/ops knob (mo_ctl SetVectorIndexFreshnessInterval), never persisted.
	staleCheckIntervalNs atomic.Int64

	// effectiveTickerNs records, in nanoseconds, the interval the LIVE sweep ticker was last
	// created with (serve) or Reset to (SetStaleCheckInterval). It exists so a test can
	// deterministically confirm an override that races serve() actually reached the running
	// ticker -- not merely the stored staleCheckIntervalNs, which the ticker could lag.
	effectiveTickerNs atomic.Int64

	// serveMu serializes serve()'s ticker creation + started publication with
	// SetStaleCheckInterval's started-check + Reset. Without it an override that lands during the
	// first lazy serve() (after serve reads the default interval but before it publishes started)
	// would be stored yet never applied, leaving this CN on the default cadence indefinitely.
	serveMu sync.Mutex

	// evictInFlight tracks evictions between the moment an entry is removed from IndexMap and the
	// moment its teardown (Destroy) finishes. It is keyed by the per-eviction done channel (unique per
	// make) with the cache key as the value: doneCh -> cacheKey, closed on completion. A concurrent
	// evictor that finds the entry already gone waits on every in-flight channel for that cache key
	// instead of reporting a premature success while an old search / native handle is still alive.
	// Keying by the channel (not the cache key) is deliberate: several generations of the SAME cache
	// key can be tearing down at once (one removed-but-still-destroying while a reload was evicted
	// under the same key), and a cacheKey->chan map would overwrite the older generation's completion
	// signal, letting EvictKey return before it finished (#28985 EvictKey race).
	evictInFlight sync.Map

	// retiring has the loaded entries (*VectorIndexSearch) that left IndexMap, until they are
	// destroyed. Searches can still run on them, so their memory is in use. See
	// VectorIndexGovernor.awaitRetiring.
	retiring sync.Map

	// The residency budget and everything that decides it. Held by value so a zero
	// VectorIndexCache is usable; gov() attaches the back-reference on first use.
	governor     VectorIndexGovernor
	governorOnce sync.Once
}

// gov returns this cache's governor, attaching the back-reference the first time. The governor
// needs the cache to see what is resident and to evict; the cache needs the governor to decide
// what may become resident. Keeping the wiring in one accessor means a VectorIndexCache built as
// a zero value -- as tests and embedded users do -- still has a working governor.
func (c *VectorIndexCache) gov() *VectorIndexGovernor {
	c.governorOnce.Do(func() { c.governor.cache = c })
	return &c.governor
}

func NewVectorIndexCache() *VectorIndexCache {
	c := &VectorIndexCache{}
	c.TickerInterval = VectorIndexCacheTTL / 2
	return c
}

// staleTickerInterval is the base ticker cadence in effect: the override when set (>0), else the
// default TickerInterval. HouseKeeping (TTL eviction) and the every-Nth-tick IsStale sweep both run
// off this ticker, so a short override speeds up both. The IsStale sweep still runs every
// stalenessCheckEveryNTicks ticks (never every tick), so the effective ongoing freshness period is
// stalenessCheckEveryNTicks × this -- the same 4x relationship as the default. An immediate
// one-shot sweep (see SetStaleCheckInterval) covers the "evict now" case so the ongoing cadence
// does not need to be hammered every tick.
func (c *VectorIndexCache) staleTickerInterval() time.Duration {
	if ns := c.staleCheckIntervalNs.Load(); ns > 0 {
		return time.Duration(ns)
	}
	return c.TickerInterval
}

// SetStaleCheckInterval overrides the cross-CN freshness sweep cadence live. d<=0 restores the
// default. It re-arms the running ticker immediately (via Reset), so the shortened cadence takes
// effect within one new interval rather than waiting out the remainder of the old (possibly
// ~10-min) cycle. Safe before serve() starts: the value is stored and serve() arms the ticker
// from it.
//
// It deliberately does NOT evict anything itself -- refresh is left entirely to the periodic
// IsStale sweep now running at the shortened cadence. That is the whole point: this is a knob on
// the eventual-consistency mechanism, not a manual "evict now" command, so a test that lowers it
// and then observes a stale cross-CN entry refresh is proving the periodic sweep works.
func (c *VectorIndexCache) SetStaleCheckInterval(d time.Duration) {
	if d < 0 {
		d = 0
	} else if d > 0 && d < MinStaleCheckInterval {
		// Floor a positive override: a sub-second ticker turns the per-tick HouseKeeping (and the
		// every-Nth-tick stale scan) into a near busy-loop on every CN. 0 still restores the default.
		d = MinStaleCheckInterval
	}
	c.staleCheckIntervalNs.Store(int64(d))
	reset := false
	// serveMu makes this check+Reset atomic w.r.t. serve()'s ticker-create + started publication:
	// the store above happens-before the lock, so if serve() has not published started yet, serve()
	// will read the new value when it creates the ticker; otherwise we Reset the live ticker here.
	// Only re-arm a live ticker: after Destroy() the serve goroutine is gone (exited=true) but
	// started stays true, so without the exited guard this would Reset a stopped ticker whose
	// consumer no longer exists. The stored value above still governs if serve() runs again.
	c.serveMu.Lock()
	if c.started.Load() && !c.exited.Load() && c.ticker != nil {
		iv := c.staleTickerInterval()
		c.ticker.Reset(iv)
		c.effectiveTickerNs.Store(int64(iv))
		reset = true
	}
	c.serveMu.Unlock()
	// Debug-logged (not hot-path: only the sys-admin mo_ctl reaches here) so an operator/test can
	// confirm the override actually applied on THIS CN -- the mo_ctl Result only echoes the request.
	logutil.Debugf("[veccache] stale-check interval override set to %v; effective sweep ticker=%v (every %d ticks), ticker_reset=%v",
		d, c.staleTickerInterval(), stalenessCheckEveryNTicks, reset)
}

// CountKey returns how many cached entries this cache holds under the EXACT cache key (0 or 1 on
// one CN); key=="" counts every entry. The key is the exact cache key, which is algorithm-specific:
// fulltext2 and hnsw key by the bare hidden index-table name, while the ivf family keys by
// "<index-table>:<version>" (optionally "tenant=<id>:" prefixed and ":<part>/<parts>" suffixed).
// Distinct versions and named-snapshot generations are separate keys and are counted only when
// passed exactly -- matching EvictKey, so what GetVectorIndexCacheInfo reports is exactly what
// EvictVectorIndexCache would remove. Read-only: it does not touch or warm any entry.
func (c *VectorIndexCache) CountKey(key string) int64 {
	var n int64
	c.IndexMap.Range(func(k, _ any) bool {
		ks, ok := k.(string)
		if !ok {
			return true
		}
		if key == "" || ks == key {
			n++
		}
		return true
	})
	return n
}

// EvictKey drops the cache entry under the EXACT cache key (see CountKey for the per-algorithm key
// form), returning how many it removed (0 or 1 on one CN). Synchronous force-evict (waits out any
// in-flight search), so the next query reloads a current generation. It deliberately evicts only
// the exact key -- not other versions or named-snapshot generations -- so the caller controls
// precisely what is dropped. Backs the EvictVectorIndexCache mo_ctl. key=="" is a no-op returning 0
// (refuse to flush the whole cache by accident).
func (c *VectorIndexCache) EvictKey(ctx context.Context, key string) int64 {
	if key == "" {
		return 0
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Capture the current occupant first: if we lose the claim to a concurrent evictor we can wait
	// on THAT entry's teardown rather than returning before it finishes.
	occupant, hadOccupant := c.IndexMap.Load(key)
	// Report what THIS call actually removed, not a pre-read occupancy count. evictEntry claims the
	// entry (beginEviction + CompareAndDelete) and synchronously destroys it, returning true only for
	// the caller that won the claim. A pre-count instead let two concurrent callers both see 1 and
	// both report evicted=1 while only one owned the removal, and let a losing caller report success
	// though it removed nothing. The winner's Destroy waits out any in-flight search before returning.
	var removed int64
	if c.evictEntry(key, nil, "ctl") {
		removed = 1
	}
	// The count above is what THIS call removed; it is independent of the completion barrier below.
	// Before returning -- on BOTH the success and the failure path -- wait until every OTHER in-flight
	// teardown of this key has fully completed (its in-flight search drained and native handle freed),
	// so a caller polling for "gone" cannot observe a still-alive resource for the key (#28985). This
	// matters even when we just removed the current generation: a PRIOR generation can be
	// removed-but-still-destroying under the same key (its evictor parked in Destroy) while the reload
	// we evicted occupied the map. Returning removed==1 immediately would report completion while that
	// prior generation is still alive. Both waits are bounded: whoever removes an entry always follows
	// with Destroy, which closes both signals; our own eviction, if any, already cleared its channel
	// via finishEviction before evictEntry returned, so this never self-waits.
	//
	// ctx bounds these FOLLOWER waits only. The teardown this call may own already ran to
	// completion inside evictEntry above (which never takes a context), so cancelling here never
	// interrupts our own cleanup: if we owned the occupant's teardown its `destroyed` is already
	// closed and awaitDestroyed returns immediately regardless of ctx; if a concurrent evictor owns
	// it, ctx cancellation lets us abandon the wait while that owner's cleanup completes on its own.
	// The removed count is fixed before any cancellable wait, so an early return still reports what
	// THIS call actually removed.
	if hadOccupant {
		if algo, ok := occupant.(*VectorIndexSearch); ok {
			if err := algo.awaitDestroyed(ctx); err != nil {
				return removed
			}
		}
	}
	// Wait on EVERY in-flight eviction of this cache key, not just one: several generations of the
	// same key can be tearing down concurrently (a removed-but-still-destroying generation while a
	// reload was evicted under the same key), and each has its own completion channel. Snapshot the
	// matching channels first, then wait outside Range (blocking inside Range would stall it).
	var pending []chan struct{}
	c.evictInFlight.Range(func(k, v any) bool {
		if ks, ok := v.(string); ok && ks == key {
			if ch, ok := k.(chan struct{}); ok {
				pending = append(pending, ch)
			}
		}
		return true
	})
	for _, ch := range pending {
		select {
		case <-ch:
		case <-ctx.Done():
			return removed
		}
	}
	return removed
}

// Keys returns the exact cache keys this cache currently holds, sorted. Read-only introspection
// backing the GetVectorIndexCacheKeys mo_ctl: an operator lists the keys here to learn the exact
// key (e.g. an ivf "<index-table>:<version>") to pass to GetVectorIndexCacheInfo / EvictKey.
func (c *VectorIndexCache) Keys() []string {
	var keys []string
	c.IndexMap.Range(func(k, _ any) bool {
		if ks, ok := k.(string); ok {
			keys = append(keys, ks)
		}
		return true
	})
	sort.Strings(keys)
	return keys
}

func (c *VectorIndexCache) serve() {
	if c.started.Load() {
		return
	}

	// try clean up the temp directory. set tempdir to /tmp/hnsw
	// serveMu makes ticker creation + started publication atomic w.r.t. SetStaleCheckInterval, so a
	// freshness-interval override that lands during startup is either read here or Reset afterwards.
	c.serveMu.Lock()
	serveIv := c.staleTickerInterval()
	if serveStartBarrier != nil {
		serveStartBarrier()
	}
	c.ticker = time.NewTicker(serveIv)
	c.effectiveTickerNs.Store(int64(serveIv))
	c.done = make(chan bool)
	c.sigc = make(chan os.Signal, 3)
	signal.Notify(c.sigc, syscall.SIGTERM, syscall.SIGINT, os.Interrupt)

	// channel initizalized.  set started to true
	c.started.Store(true)
	c.serveMu.Unlock()

	go func() {
		defer c.ticker.Stop()
		for {
			select {
			case <-c.done:
				c.exited.Store(true)
				return
			case <-c.sigc:
				// sig can be syscall.SIGTERM or syscall.SIGINT
				c.exited.Store(true)
				c.Destroy()
				return
			case <-c.ticker.C:
				// delete expired index (fast, no SQL) — always runs synchronously so TTL
				// reclamation and shutdown never wait on a freshness read.
				c.HouseKeeping()
				c.hkTicks++
				if c.hkTicks%stalenessCheckEveryNTicks == 0 && c.staleChecking.CompareAndSwap(false, true) {
					go func() {
						defer c.staleChecking.Store(false)
						c.checkStale()
					}()
				}
			}
		}
	}()
}

// initialize the Cache and only call once
func (c *VectorIndexCache) Once() {
	c.once.Do(func() { c.serve() })
}

func (c *VectorIndexCache) evictEntry(key string, expected *VectorIndexSearch, reason string) bool {
	return c.evict(key, expected, reason, false)
}

// afterIdleClaim runs, when set, in the instant between deciding a victim is idle and
// destroying it -- the window a check-then-destroy leaves open. Nil in production; a test sets
// it to land a search there.
var afterIdleClaim func(key string)

// serveStartBarrier runs, when set, inside serve() AFTER it has read the sweep interval but BEFORE
// it creates/publishes the live ticker (still holding serveMu). Nil in production; a test sets it to
// force the startup race -- land a SetStaleCheckInterval override in exactly that window and prove
// the override still reaches the live ticker.
var serveStartBarrier func()

// evictIdleEntry evicts key ONLY if no search is in flight on it, and holds that claim through
// removal and destroy so the entry cannot become busy in between. Returns false if a search
// holds it, or if it lost the same races evictEntry can lose.
func (c *VectorIndexCache) evictIdleEntry(key string, expected *VectorIndexSearch, reason string) bool {
	return c.evict(key, expected, reason, true)
}

// evict publishes invalidation while the old generation still occupies the key.
// Only the winner of CompareAndDelete owns its teardown, including on panic.
func (c *VectorIndexCache) evict(key string, expected *VectorIndexSearch, reason string, idle bool) (removed bool) {
	if idle {
		if expected == nil || !expected.tryClaimIdle() {
			return false
		}
		defer func() {
			if !removed {
				expected.releaseClaim()
			}
		}()
		if afterIdleClaim != nil {
			afterIdleClaim(key)
		}
	}
	value, loaded := c.IndexMap.Load(key)
	if !loaded {
		return false
	}
	algo, ok := value.(*VectorIndexSearch)
	if !ok || (expected != nil && algo != expected) || !algo.beginEviction(reason == "ttl_expired") {
		return false
	}
	// Publish this eviction as in-flight BEFORE removing the entry from the map, so a concurrent
	// evictor that later finds the entry already gone can wait on `done` rather than reporting a
	// premature completion. Keyed by the unique `done` channel (value = cache key) so a second
	// generation evicting under the same cache key cannot overwrite this generation's completion
	// signal. The winning caller closes+clears it via finishEviction after Destroy.
	done := make(chan struct{})
	c.evictInFlight.Store(done, key)
	defer c.finishEviction(done)
	// Before the removal, so the governor finds the entry in one of the two maps.
	c.retiring.Store(algo, struct{}{})
	defer c.retiring.Delete(algo)
	value, loaded = c.IndexMap.Load(key)
	if !loaded || value != algo {
		return false
	}
	// The hook runs before removal so a replacement cannot see a late
	// invalidation. If it panics, still drain readers and destroy the entry
	// before either completion signal can let a loader reuse the algorithm.
	defer func() {
		removed = c.IndexMap.CompareAndDelete(key, algo)
		if !removed {
			return
		}
		if idle {
			algo.destroyClaimed(reason)
		} else {
			algo.Destroy()
		}
	}()
	algo.notifyCacheInvalidated(reason)
	return
}

// finishEviction publishes that this in-flight eviction is complete: it drops its own registry entry
// (keyed by the done channel, so other generations' in-flight evictions of the same cache key are
// left intact) and wakes any evictor waiting on it.
func (c *VectorIndexCache) finishEviction(done chan struct{}) {
	c.evictInFlight.Delete(done)
	close(done)
}

func (c *VectorIndexCache) discardFailedLoad(key string, algo *VectorIndexSearch) {
	// Publish this teardown as in-flight BEFORE removing the entry, so a concurrent EvictKey that
	// finds neither an occupant (already CompareAndDelete'd) nor an in-flight eviction still waits
	// on `done` rather than reporting a premature completion while destroyFailedLoad is still
	// releasing the native handle (#28985). Keyed by the unique `done` channel so it never
	// overwrites another generation's signal; cleared after destruction. destroyFailedLoad (not
	// Destroy) preserves the failed-load path's deliberate skip of the key-wide invalidation hook.
	done := make(chan struct{})
	c.evictInFlight.Store(done, key)
	defer c.finishEviction(done)
	if c.IndexMap.CompareAndDelete(key, algo) {
		algo.destroyFailedLoad()
	}
}

// algoEmptyGeneration reports a freshly loaded generation the cache should NOT retain: one
// that holds no searchable vectors. Each algorithm defines that for its own layout --
// fulltext2: no tag=0 base and no tag=1 cdc_tail (the transient copy-alter init window before
// the REINDEX builds the base, or an empty table); ivfflat: the NULL-vector centroid
// placeholder only; hnsw: no populated model; ivfpq/cagra: no sub-index and no CDC overflow.
// An algorithm that does not implement the optional interface is cached as before. Callers
// must hold the entry's read or write lock: it reads algo.Algo state that DestroyWithReason mutates
// under the write lock.
func algoEmptyGeneration(algo *VectorIndexSearch) bool {
	e, ok := algo.Algo.(interface{ EmptyGeneration() bool })
	return ok && e.EmptyGeneration()
}

// retireEmptyGeneration drops a just-loaded generation that reports no searchable vectors, so the
// next query reloads and picks up the vectors once the build writes them under the same
// generation. Only the LOADER retires it: a caller that found the entry already resident is
// looking at another caller's generation, and a concurrent reader already completed on it.
//
// Called on BOTH the success and the post-load error path. An error after Load must retire it
// too: the loader is the only one who ever would, a later query finds the entry resident and
// skips this, and ivfflat has no IsStale -- so one failed entries scan during the async-build
// window would pin bucket-1 routing for as long as traffic keeps refreshing the TTL (#29011).
func (c *VectorIndexCache) retireEmptyGeneration(key string, algo *VectorIndexSearch, loaded, emptyGen bool) {
	if loaded || !emptyGen {
		return
	}
	c.evictEntry(key, algo, "empty-generation")
}

// house keeping to check expired keys and delete from cache
func (c *VectorIndexCache) HouseKeeping() {

	type expiredEntry struct {
		key  string
		algo *VectorIndexSearch
	}
	expiredkeys := make([]expiredEntry, 0, 16)

	c.IndexMap.Range(func(key, value any) bool {
		algo := value.(*VectorIndexSearch)
		if algo.Expired() || algo.stale.Load() {
			expiredkeys = append(expiredkeys, expiredEntry{key: key.(string), algo: algo})
		}
		return true
	})

	for _, entry := range expiredkeys {
		if !entry.algo.Expired() && !entry.algo.stale.Load() {
			continue
		}
		reason := "ttl_expired"
		if entry.algo.stale.Load() {
			reason = ReasonGenerationChanged
		}
		if c.evictEntry(entry.key, entry.algo, reason) {
			logutil.Debugf("[veccache] evicted index %s from cache (reason=%s)", entry.key, reason)
		}
	}
	c.refreshAndEnforceCaps()
	runLifecycleHooks(false)
}

// refreshAndEnforceCaps runs the cap refresh and its enforcement OFF the lifecycle goroutine,
// single-flighted like the freshness sweep above.
//
// enforceMemoizedCaps reads the catalog, and catalog reads are unbounded in the way that
// matters here: a slow or unreachable catalog turns each one into a timeout. Running that
// inline made the ticker goroutine wait for it, and everything that goroutine owns waits too --
// TTL eviction, lifecycle hooks, and the Stop/SIGTERM path it also serves. Shutdown must not
// queue behind a catalog.
//
// Dropping a tick when one is still running is the right behaviour, not a compromise: the pass
// is idempotent, and a second one would read exactly what the first is already reading.
func (c *VectorIndexCache) refreshAndEnforceCaps() {
	if !c.capRefreshing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.capRefreshing.Store(false)
		c.gov().enforceMemoizedCaps()
	}()
}

// checkStale asks every loaded StaleChecker entry whether it is stale and marks the stale ones
// (the next HouseKeeping sweep reclaims them; Search stays pure-read). Runs on its own
// goroutine off the ticker (see serve), single-flighted, because each IsStale opens a short
// background txn — so a slow/stalled executor delays only the next freshness sweep, never TTL
// eviction or shutdown. The IsStale calls are collected out of the IndexMap.Range callback so a
// slow meta read never holds up the map iteration, and the loop bails on shutdown.
func (c *VectorIndexCache) checkStale() {
	type staleEntry struct {
		s   *VectorIndexSearch
		sc  StaleChecker
		key any
	}
	entries := make([]staleEntry, 0, 16)
	c.IndexMap.Range(func(key, value any) bool {
		algo := value.(*VectorIndexSearch)
		if algo.Status.Load() != STATUS_LOADED {
			return true // skip loading/errored/destroyed entries
		}
		// Snapshot generations are immutable; IsStale compares against the current
		// generation, which does not apply to them.
		if k, ok := key.(string); ok && IsSnapshotKey(k) {
			return true
		}
		if sc, ok := algo.Algo.(StaleChecker); ok {
			entries = append(entries, staleEntry{algo, sc, key})
		}
		return true
	})
	// Debug-logged every sweep so an operator/test can see the freshness sweep actually running at
	// the configured cadence (interval override via SetVectorIndexFreshnessInterval); the per-entry
	// "marking"/"evicted" lines below show what it found and dropped.
	logutil.Debugf("[veccache] freshness sweep: checking %d loaded stale-checkable entries (ticker=%v)",
		len(entries), c.staleTickerInterval())
	for _, e := range entries {
		// Bail promptly on shutdown so a K-entry sweep of ≤1-min SQL reads can't keep this
		// goroutine (and any resources it pins) alive long after Destroy.
		if c.exited.Load() {
			return
		}
		stale, err := e.sc.IsStale()
		if err != nil {
			if stale {
				logutil.Warnf("[veccache] IsStale for index %v reported missing relation (marking stale): %v", e.key, err)
			} else {
				logutil.Warnf("[veccache] IsStale for index %v hit transient error (keeping cached entry): %v", e.key, err)
			}
		}
		if stale {
			logutil.Infof("[veccache] index %v is stale — marking for eviction on next sweep", e.key)
			e.s.markStale()
		}
	}
}

// destroy the cache
func (c *VectorIndexCache) Destroy() {
	c.committedMu.Lock()
	clear(c.committedAt)
	c.committedMu.Unlock()
	if c.started.Load() {
		//c.ticker.Stop()
		if !c.exited.Load() {
			c.done <- true
		}
	}
	// remove all keys
	c.IndexMap.Range(func(key, value any) bool {
		if k, ok := key.(string); ok {
			c.evictEntry(k, value.(*VectorIndexSearch), "process_shutdown")
		}
		return true
	})
	runLifecycleHooks(true)
}

// Get index from cache and return VectorIndexSearchIf interface
func (c *VectorIndexCache) Search(sqlproc *sqlexec.SqlProcess, key string, newalgo VectorIndexSearchIf,
	query any, rt vectorindex.RuntimeConfig) (keys any, distances []float64, err error) {
	return c.use(sqlproc, key, newalgo, rt, func(entry *VectorIndexSearch, rt vectorindex.RuntimeConfig) (any, []float64, error) {
		return entry.Search(sqlproc, newalgo, query, rt)
	})
}

// Read borrows a governed generation for a read-only operation. The callback
// must return owned results and may not retain references into the index.
func (c *VectorIndexCache) Read(sqlproc *sqlexec.SqlProcess, key string, newalgo VectorIndexSearchIf, read func(VectorIndexSearchIf) error) error {
	_, _, err := c.use(sqlproc, key, newalgo, vectorindex.RuntimeConfig{}, func(entry *VectorIndexSearch, rt vectorindex.RuntimeConfig) (any, []float64, error) {
		return entry.read(searchCtx(sqlproc), rt, func(algo VectorIndexSearchIf) (any, []float64, error) { return nil, nil, read(algo) })
	})
	return err
}

// ReadIfLoaded borrows an already loaded generation without loading on a miss.
// Its lifetime and eviction protection are the same as Read and Search.
func (c *VectorIndexCache) ReadIfLoaded(key string, read func(VectorIndexSearchIf) error) (bool, error) {
	value, ok := c.IndexMap.Load(key)
	if !ok {
		return false, nil
	}
	entry := value.(*VectorIndexSearch)
	if entry.Status.Load() != STATUS_LOADED {
		return false, nil
	}
	_, _, err := entry.read(context.Background(), vectorindex.RuntimeConfig{}, func(algo VectorIndexSearchIf) (any, []float64, error) { return nil, nil, read(algo) })
	if errors.Is(err, errIndexDestroyed) {
		return false, nil
	}
	return true, err
}

// loadNewEntry runs the Preload -> makeRoom -> Load -> chargeAndEnforce lifecycle for an
// entry this caller just published into IndexMap. Because it is a standalone function rather
// than inline inside the caller's retry loop, its defer executes on this attempt's exit and
// guarantees the entry is never left stranded at STATUS_NOT_INIT if any step panics.
func (c *VectorIndexCache) loadNewEntry(sqlproc *sqlexec.SqlProcess, key string, algo *VectorIndexSearch, done <-chan struct{}, emptyGen *bool) (retry bool, err error) {
	settled := false
	defer func() {
		if !settled {
			c.discardFailedLoad(key, algo)
		}
	}()

	// Measure first, reclaim room for what it will cost, then load. The reclaim
	// runs in the gap between the two locked sections -- see Preload.
	if perr := algo.preload(sqlproc, done); perr != nil {
		if algo.evicting.Load() {
			// Another goroutine is tearing this wrapper down, and the next
			// attempt re-wraps the SAME algo -- wait for it to let go first.
			settled = true
			if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), done); werr != nil {
				return false, werr
			}
			return true, nil
		}
		if IsRetryableLoadError(perr) {
			// discardFailedLoad only tears down when its CompareAndDelete
			// wins; if another goroutine took the entry first it is mid
			// teardown of the algo this loop reuses. Already-closed when we
			// did the destroying ourselves, so this is free in that case.
			c.discardFailedLoad(key, algo)
			settled = true
			if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), done); werr != nil {
				return false, werr
			}
			return true, nil
		}
		c.discardFailedLoad(key, algo)
		settled = true
		return false, perr
	}

	// Overload: nothing idle left to reclaim, and live queries are not preempted
	// for an arrival. Refuse before Load allocates anything, tearing this entry
	// down exactly as a failed load would.
	release, rerr := c.gov().makeRoom(sqlproc, key, algo, done)
	if rerr != nil {
		c.discardFailedLoad(key, algo)
		settled = true
		return false, rerr
	}
	// Remove only this exact failed entry, then destroy it without a
	// key-wide invalidation hook; the loader owns reusable-state rollback.
	// The admission reservation is released on EVERY exit from Load --
	// success, any failure branch below, or a panic -- because one left
	// behind holds budget for a load that is not coming.
	lerr := func() error {
		defer release()
		return algo.load(sqlproc, done, emptyGen)
	}()
	if lerr != nil {
		if algo.evicting.Load() {
			// Another goroutine is tearing this wrapper down, and the next
			// attempt re-wraps the SAME algo -- wait for it to let go first.
			settled = true
			if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), done); werr != nil {
				return false, werr
			}
			return true, nil
		}
		if IsRetryableLoadError(lerr) {
			c.discardFailedLoad(key, algo)
			settled = true
			if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), done); werr != nil {
				return false, werr
			}
			return true, nil
		}
		c.discardFailedLoad(key, algo)
		settled = true
		return false, lerr
	}
	settled = true
	c.gov().chargeAndEnforce(sqlproc, key, algo)
	return false, nil
}

func (c *VectorIndexCache) use(sqlproc *sqlexec.SqlProcess, key string, newalgo VectorIndexSearchIf, rt vectorindex.RuntimeConfig,
	use func(*VectorIndexSearch, vectorindex.RuntimeConfig) (any, []float64, error)) (keys any, distances []float64, err error) {
	var emptyGen bool
	rt.EmptyGeneration = &emptyGen
	for {
		if cerr := cancelErr(searchCtx(sqlproc), rt.EmitDone); cerr != nil {
			return nil, nil, cerr
		}
		// A retry must not inherit the previous generation's load or search snapshot.
		emptyGen = false
		value, loaded := c.IndexMap.Load(key)
		var floor *timestamp.Timestamp
		if loaded {
			floor = value.(*VectorIndexSearch).commitFloor
		} else {
			c.committedMu.RLock()
			floor = c.commitFloor(key, newalgo)
			c.committedMu.RUnlock()
		}
		if floor != nil {
			if snapshot, ok := sqlproc.ReadSnapshotTS(); ok && snapshot.Less(*floor) {
				return c.useUncached(sqlproc, key, newalgo, rt, use)
			}
		}
		if !loaded {
			// Snapshot lookup can block. Revalidate the immutable floor before
			// publishing so an intervening commit cannot miss this loader.
			entry := newVectorIndexSearch(newalgo)
			entry.commitFloor = floor
			entry.setLoaderSnapshot(sqlproc)
			c.committedMu.RLock()
			if c.commitFloor(key, newalgo) != floor {
				c.committedMu.RUnlock()
				continue
			}
			value, loaded = c.IndexMap.LoadOrStore(key, entry)
			c.committedMu.RUnlock()
			if loaded {
				// The winner may have a different floor.
				continue
			}
			c.markOutdatedLoader(key, entry)
		}
		algo := value.(*VectorIndexSearch)
		if loaded {
			if fresh := c.refreshOutdated(sqlproc, key, algo, newalgo, rt.EmitDone); fresh != nil {
				algo, loaded = fresh, false // this caller loaded it
			}
		} else {
			retry, lerr := c.loadNewEntry(sqlproc, key, algo, rt.EmitDone, &emptyGen)
			if retry {
				continue
			}
			if lerr != nil {
				return nil, nil, lerr
			}
		}
		keys, distances, err = use(algo, rt)
		if err != nil {
			if errors.Is(err, errIndexDestroyed) {
				// The CACHE tore this entry down underneath us -- retry. Gated on the private
				// sentinel, never on moerr.ErrInvalidState: that code is also raised by an
				// ALGORITHM for its own reasons, and retrying those spun forever because the
				// resident entry stayed STATUS_LOADED and in the map, so the next attempt
				// re-invoked the same failing backend with nothing changed.
				// Only the LOADER waits: `loaded` means the entry was already resident and
				// wraps another caller's algo, whose teardown touches nothing of ours, so
				// waiting would park this query behind a stranger's in-flight search.
				// evictEntry removes the key from the map BEFORE the blocking Destroy, so the
				// retry finds it gone and loads afresh.
				if !loaded && algo.evicting.Load() {
					if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), rt.EmitDone); werr != nil {
						return nil, nil, werr
					}
				} else if cerr := cancelErr(searchCtx(sqlproc), rt.EmitDone); cerr != nil {
					return nil, nil, cerr
				} else if loaded {
					runtime.Gosched()
				}
				continue
			}
			// The generation stays behind on a non-retryable error, so retire it here as well
			// as on the success path -- see retireEmptyGeneration. The error returns no keys,
			// so nothing aliases the index memory the teardown frees.
			c.retireEmptyGeneration(key, algo, loaded, emptyGen)
			return nil, nil, err
		}

		// Do not retain a generation with no searchable vectors (the transient copy-alter init
		// window, the ASYNC-build window before the first vectors are committed, or an empty
		// table): serve its empty result, but evict so the next query reloads and picks up the
		// vectors once the build writes them under the same generation. The CDC-flush
		// RemoveIdle still refreshes a NON-empty stale generation. The evicted result is empty,
		// so its keys alias no index memory the teardown frees.
		c.retireEmptyGeneration(key, algo, loaded, emptyGen)
		return keys, distances, nil
	}
}

// useUncached serves a pre-commit snapshot without making its model visible to
// another query. Keep the governor's load reservation until the private model is
// destroyed, since it is never counted as a resident in IndexMap.
func (c *VectorIndexCache) useUncached(sqlproc *sqlexec.SqlProcess, key string, newalgo VectorIndexSearchIf,
	rt vectorindex.RuntimeConfig, use func(*VectorIndexSearch, vectorindex.RuntimeConfig) (any, []float64, error)) (any, []float64, error) {
	var release func()
	defer func() {
		if release != nil {
			release()
		}
	}()
	entry := newVectorIndexSearch(newalgo)
	defer entry.Destroy()
	if err := entry.Preload(sqlproc); err != nil {
		return nil, nil, err
	}
	privateKey := fmt.Sprintf("%s@uncached-%p", key, entry)
	var err error
	release, err = c.gov().makeRoom(sqlproc, privateKey, entry, rt.EmitDone)
	if err != nil {
		return nil, nil, err
	}
	if err := entry.Load(sqlproc); err != nil {
		return nil, nil, err
	}
	return use(entry, rt)
}

// SearchInto is the box-free twin of Search: it fills the caller-owned out SearchResult
// (pk/scores/includes as reusable ColumnBuffers) instead of returning boxed []any keys.
// Same LoadOrStore / retryable-load discipline as Search.
func (c *VectorIndexCache) SearchInto(sqlproc *sqlexec.SqlProcess, key string, newalgo VectorIndexSearchIf,
	query any, rt vectorindex.RuntimeConfig, out *vectorindex.SearchOutput) error {
	succeeded := false
	defer func() {
		if !succeeded {
			clearSearchOutput(out)
		}
	}()
	var emptyGen bool
	rt.EmptyGeneration = &emptyGen
	for {
		if cerr := cancelErr(searchCtx(sqlproc), rt.EmitDone); cerr != nil {
			return cerr
		}
		// A retry must not inherit the previous generation's load or search snapshot.
		emptyGen = false
		value, loaded := c.IndexMap.Load(key)
		if !loaded {
			entry := newVectorIndexSearch(newalgo)
			entry.setLoaderSnapshot(sqlproc)
			if value, loaded = c.IndexMap.LoadOrStore(key, entry); !loaded {
				c.markOutdatedLoader(key, entry)
			}
		}
		algo := value.(*VectorIndexSearch)
		if loaded {
			if fresh := c.refreshOutdated(sqlproc, key, algo, newalgo, rt.EmitDone); fresh != nil {
				algo, loaded = fresh, false // this caller loaded it
			}
		} else {
			retry, lerr := c.loadNewEntry(sqlproc, key, algo, rt.EmitDone, &emptyGen)
			if retry {
				continue
			}
			if lerr != nil {
				return lerr
			}
		}
		err := algo.SearchInto(sqlproc, query, rt, out)
		if err != nil {
			if errors.Is(err, errIndexDestroyed) {
				// See Search: the private sentinel only. An ErrInvalidState from
				// Algo.SearchInto itself is the algorithm's own error and is terminal.
				// See Search: only the loader waits.
				if !loaded && algo.evicting.Load() {
					if werr := algo.awaitDestroyedWithDone(searchCtx(sqlproc), rt.EmitDone); werr != nil {
						return werr
					}
				} else if cerr := cancelErr(searchCtx(sqlproc), rt.EmitDone); cerr != nil {
					return cerr
				} else if loaded {
					runtime.Gosched()
				}
				continue
			}
			// Retire an empty generation on the error path too -- see Search.
			c.retireEmptyGeneration(key, algo, loaded, emptyGen)
			return err
		}
		// Do not retain a vector-less generation; see Search. out already holds the (empty)
		// result and is caller-owned, so the teardown frees nothing it references.
		c.retireEmptyGeneration(key, algo, loaded, emptyGen)
		succeeded = true
		return nil
	}
}

// remove key from cache
// GetBuildTS returns the source-table coverage (MAX(metadata.build_ts), base + cdc_tail)
// of the LOADED index generation currently cached under key -- i.e. what a probe issued
// now would actually search. found is false when no loaded generation is cached (a search
// would load a fresh one), which the async-index freshness gate treats as "no cached copy
// to under-serve, proceed". Using the cached generation's own build_ts, rather than the
// durable metadata, is what keeps a stale warm entry from over-reporting coverage.
func (c *VectorIndexCache) GetBuildTS(key string) (ts int64, found bool) {
	v, ok := c.IndexMap.Load(key)
	if !ok {
		return 0, false
	}
	s, ok := v.(*VectorIndexSearch)
	if !ok || s.Status.Load() != STATUS_LOADED {
		return 0, false
	}
	// Read the entry's published atomic, never s.Algo: a concurrent eviction may be tearing
	// the algorithm down. captureSize published buildTS under the entry lock before the
	// STATUS_LOADED store this read observed.
	return s.buildTS.Load(), true
}

// Remove drops a cached index by key so the next Search reloads it. Callers use
// it after a mutation (CDC append, CREATE/REBUILD/MERGE) makes the cached copy
// stale. It is LOCAL to this process — a prompt local optimization only; cross-CN
// coherence is handled by the pull-based freshness check (StaleChecker/IsStale via
// HouseKeeping), which evicts a remote CN's warm-but-stale entry on its own.
func (c *VectorIndexCache) Remove(key string) {
	c.RemoveWithReason(key, "")
}

// RemoveWithReason is the internal reason-aware variant used by FULLTEXT2.
// The empty reason preserves the historical behavior for all other algorithms.
func (c *VectorIndexCache) RemoveWithReason(key, reason string) {
	c.evictEntry(key, nil, reason)
}

// Each slot retains one exact key and a conservative high-water mark for
// displaced keys. Even if DROP runs on another CN, metadata is bounded by
// 2^16 slots. Expiring a floor by time alone would let a long transaction
// refill the live cache with an old model.
type commitSlot struct {
	key                string
	current, displaced *timestamp.Timestamp
}

var commitSeed = maphash.MakeSeed()

func commitBucket(key string) uint16 { return uint16(maphash.String(commitSeed, key)) }

// Only algorithms that publish commit floors need the collision fallback.
// A collision can force a private load, never an unsafe shared load.
func (c *VectorIndexCache) commitFloor(key string, algo VectorIndexSearchIf) *timestamp.Timestamp {
	slot := c.committedAt[commitBucket(key)]
	if slot.key == key {
		return slot.current
	}
	if slot.displaced != nil && !IsSnapshotKey(key) {
		if _, ok := algo.(interface{ UsesCommitFloor() }); ok {
			return slot.displaced
		}
	}
	return nil
}

// InvalidateCommitted records the newest locally committed generation before
// evicting the old one. A load under an earlier transaction snapshot may still
// serve that snapshot, but cannot install its old model as the live cache entry.
func (c *VectorIndexCache) InvalidateCommitted(key string, commitTS timestamp.Timestamp) {
	if !commitTS.IsEmpty() {
		c.committedMu.Lock()
		if c.committedAt == nil {
			c.committedAt = make(map[uint16]commitSlot)
		}
		id := commitBucket(key)
		slot := c.committedAt[id]
		if slot.key != key {
			if slot.current != nil && (slot.displaced == nil || slot.displaced.Less(*slot.current)) {
				slot.displaced = slot.current
			}
			// This key may have been displaced before, and callbacks can arrive out of order.
			slot.key, slot.current = key, slot.displaced
		}
		if slot.current == nil || slot.current.Less(commitTS) {
			slot.current = &commitTS
		}
		c.committedAt[id] = slot
		c.committedMu.Unlock()
	}
	c.RemoveWithReason(key, ReasonGenerationChanged)
}

// ForgetDroppedIndex retires the local commit floor only after DROP commits.
// A delayed callback must not forget a newer generation of the same key.
func (c *VectorIndexCache) ForgetDroppedIndex(key string, dropTS timestamp.Timestamp) {
	c.committedMu.Lock()
	defer c.committedMu.Unlock()
	id := commitBucket(key)
	slot := c.committedAt[id]
	if slot.key == key && slot.current != nil && !dropTS.Less(*slot.current) {
		if slot.displaced == nil {
			delete(c.committedAt, id)
		} else {
			c.committedAt[id] = commitSlot{displaced: slot.displaced}
		}
	}
}

// RemoveIdle refreshes the cached entry for key after an append that committed at commitTS.
// An idle entry is dropped, so the next search loads the new generation, and the result is
// true. A busy entry stays for the searches that run on it, and is marked as outdated: a
// later search replaces it, see refreshOutdated. An entry that already has the commit stays.
//
// An append does not change a snapshot generation, so these stay too (see
// RemoveAllGenerations). Without a commitTS a busy entry cannot be marked and waits for the
// IsStale sweep.
func (c *VectorIndexCache) RemoveIdle(key string, commitTS timestamp.Timestamp, reason string) bool {
	if !commitTS.IsEmpty() {
		// Before the lookup: a loader publishes its entry first and then reads this, so
		// one of the two sides sees the other.
		raiseTS(&c.appendedAt[appendBucket(key)], commitTS)
	}
	value, loaded := c.IndexMap.Load(key)
	if !loaded {
		return false
	}
	algo, ok := value.(*VectorIndexSearch)
	if !ok {
		return false
	}
	if !commitTS.IsEmpty() && !algo.markOutdated(commitTS) {
		return false
	}
	return c.evictIdleEntry(key, algo, reason)
}

func appendBucket(key string) uint64 { return maphash.String(commitSeed, key) % appendBuckets }

// raiseTS sets p to ts unless it is already newer.
func raiseTS(p *atomic.Pointer[timestamp.Timestamp], ts timestamp.Timestamp) {
	for {
		old := p.Load()
		if old != nil && !old.Less(ts) {
			return
		}
		if p.CompareAndSwap(old, &ts) {
			return
		}
	}
}

// markOutdated records that the entry may not have the commit. It returns false if the
// loader could already see it. The oldest such commit counts: a search that sees it, but not
// the later ones, needs a new generation too.
func (s *VectorIndexSearch) markOutdated(commitTS timestamp.Timestamp) bool {
	if !s.snapshot.Less(commitTS) {
		return false
	}
	s.refreshFrom(commitTS)
	return true
}

// refreshFrom lets searches with this snapshot or a newer one replace the entry.
func (s *VectorIndexSearch) refreshFrom(ts timestamp.Timestamp) {
	for {
		old := s.outdatedBy.Load()
		if old != nil && !ts.Less(*old) {
			return
		}
		if s.outdatedBy.CompareAndSwap(old, &ts) {
			return
		}
	}
}

// refreshesAfterAppend is implemented by an algorithm whose appends call RemoveIdle. The
// loaders of other algorithms do not read their snapshot.
type refreshesAfterAppend interface {
	RefreshesAfterAppend()
}

// setLoaderSnapshot must be called before the entry is in IndexMap.
func (s *VectorIndexSearch) setLoaderSnapshot(sqlproc *sqlexec.SqlProcess) {
	if _, ok := s.Algo.(refreshesAfterAppend); ok {
		s.snapshot, _ = sqlproc.ReadSnapshotTS()
	}
}

// markOutdatedLoader marks an entry that this caller just published, if an append committed
// after the snapshot of the caller. Without it, an old transaction could put the previous
// generation back after RemoveIdle.
//
// The bucket has only its newest commit. This key can have an older one, or none. So every
// search with a newer snapshot than the loader may replace the entry: it can see more. Such
// a reload can be one that was not needed, and refreshLoadRatio limits them. They end with
// the first loader that sees the newest commit of the bucket.
func (c *VectorIndexCache) markOutdatedLoader(key string, entry *VectorIndexSearch) {
	if _, ok := entry.Algo.(refreshesAfterAppend); !ok || IsSnapshotKey(key) {
		return
	}
	if ts := c.appendedAt[appendBucket(key)].Load(); ts != nil && entry.snapshot.Less(*ts) {
		entry.refreshFrom(entry.snapshot.Next())
	}
}

// refreshOutdated replaces a resident entry that lacks a local append which this search can
// see. It loads the new generation first and returns it. Until then the old one serves all
// other searches, and the ones that still run on it finish on it. It returns nil if the entry
// was not replaced: this search can use the old entry then, if that is still resident.
//
// A search with an older snapshot leaves the entry alone, since it would load the same old
// generation again. refreshLoadRatio limits the cost of frequent appends.
//
// If the refresh fails, the old entry stays and a later search tries again. There are two
// exceptions, in which a load beside the old entry cannot help: the new generation does not
// fit into the memory limit beside it, or is empty. Then the old entry is evicted, but only
// at a moment without searches, and the next search loads the index as if it was not cached.
func (c *VectorIndexCache) refreshOutdated(
	sqlproc *sqlexec.SqlProcess, key string, old *VectorIndexSearch, newalgo VectorIndexSearchIf, done <-chan struct{},
) (fresh *VectorIndexSearch) {
	commitTS := old.outdatedBy.Load()
	if commitTS == nil || old.Status.Load() != STATUS_LOADED || old.evicting.Load() {
		return nil
	}
	now := time.Now()
	if now.Sub(time.UnixMicro(old.LastUpdate.Load())) < refreshLoadRatio*time.Duration(old.loadTime.Load()) ||
		now.UnixMicro() < old.refreshAt.Load() {
		return nil
	}
	if snapshot, ok := sqlproc.ReadSnapshotTS(); !ok || snapshot.Less(*commitTS) {
		return nil
	}
	if !old.refreshing.CompareAndSwap(false, true) {
		return nil
	}
	defer func() {
		if fresh == nil {
			old.refreshAt.Store(time.Now().Add(refreshRetryInterval).UnixMicro())
			old.refreshing.Store(false)
		}
	}()
	fresh, err := c.loadBeside(sqlproc, key, old, newalgo, done)
	if err != nil {
		logutil.Debugf("[veccache] index %s keeps its old generation: %v", key, err)
		if errors.Is(err, errNoRoomBeside) || errors.Is(err, errEmptyGeneration) {
			c.evictIdleEntry(key, old, ReasonGenerationChanged)
		}
	}
	return fresh
}

// loadBeside loads a new generation while old still serves, and puts it in the place of old.
// If it fails, old is unchanged and newalgo is destroyed, so the caller can load it again.
func (c *VectorIndexCache) loadBeside(
	sqlproc *sqlexec.SqlProcess, key string, old *VectorIndexSearch, newalgo VectorIndexSearchIf, done <-chan struct{},
) (*VectorIndexSearch, error) {
	fresh := newVectorIndexSearch(newalgo)
	fresh.commitFloor = old.commitFloor
	fresh.setLoaderSnapshot(sqlproc)
	published, release := false, func() {}
	defer func() {
		// The reservation counts the memory of fresh until it is resident or destroyed.
		defer release()
		if !published {
			fresh.Destroy()
		}
	}()
	if err := fresh.preload(sqlproc, done); err != nil {
		return nil, err
	}
	reserved, err := c.gov().makeRoomBeside(sqlproc, key, old, fresh)
	if err != nil {
		return nil, err
	}
	release = reserved
	var empty bool
	if err := fresh.load(sqlproc, done, &empty); err != nil {
		return nil, err
	}
	if empty {
		return nil, errEmptyGeneration
	}
	if !c.replace(key, old, fresh) {
		return nil, moerr.NewInternalErrorNoCtx("the old generation was evicted")
	}
	published = true
	c.markOutdatedLoader(key, fresh)
	c.gov().chargeAndEnforce(sqlproc, key, fresh)
	return fresh, nil
}

// replace puts fresh in the place of old and retires old. It returns false if another
// goroutine evicts old, or if a newer commit floor excludes the snapshot of fresh.
func (c *VectorIndexCache) replace(key string, old, fresh *VectorIndexSearch) bool {
	c.committedMu.RLock()
	defer c.committedMu.RUnlock()
	// Only the goroutine that begins the eviction may take old out of IndexMap.
	if c.commitFloor(key, fresh.Algo) != fresh.commitFloor || !old.beginEviction(false) {
		return false
	}
	// As in evict: both records exist before old leaves IndexMap, and until it is destroyed.
	done := make(chan struct{})
	c.evictInFlight.Store(done, key)
	c.retiring.Store(old, struct{}{})
	swapped := c.IndexMap.CompareAndSwap(key, old, fresh)
	go func() { // it waits for the searches on old
		defer c.finishEviction(done)
		defer c.retiring.Delete(old)
		old.DestroyWithReason(ReasonGenerationChanged)
	}()
	return swapped
}

// RemoveAllGenerations drops the index's CURRENT entry and every named-snapshot generation of
// it. For DDL only -- CREATE, DROP INDEX, DROP TABLE, DROP DATABASE -- where the index table
// itself is going away or being rebuilt, so its history is no longer readable.
//
// Snapshot generations are keyed "<index table>@<physical>-<logical>", which no exact-key evict
// matches, and the staleness sweep deliberately skips them (a snapshot generation is immutable,
// so it is never "stale"). Without this a drop leaves every historical generation resident until
// its TTL expires -- pinning VRAM for the cuVS algorithms, and charging bytes to
// max_index_cache_size for an index that no longer exists.
//
// It is deliberately NOT what Remove does. Remove is called on every ordinary CDC/ISCP append
// (see each algorithm's sync.go), and an append does not invalidate a snapshot: the generation
// is a read AT A PAST TIMESTAMP, whose contents the new rows cannot change. Clearing history
// from the append path threw away every snapshot generation on every flush, so a workload that
// both writes and reads snapshots reloaded them continuously.
func (c *VectorIndexCache) RemoveAllGenerations(key, reason string) {
	// Eviction can precede DDL rollback. Only a committed drop retires the floor.
	c.RemoveWithReason(key, reason)
	if !IsSnapshotKey(key) {
		c.removeSnapshotGenerations(key, reason)
	}
}

// removeSnapshotGenerations evicts every named-snapshot generation of one index table.
func (c *VectorIndexCache) removeSnapshotGenerations(indexTable, reason string) {
	prefix := indexTable + snapshotKeySep
	var keys []string
	c.IndexMap.Range(func(key, _ any) bool {
		if k, ok := key.(string); ok && strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
		return true
	})
	for _, k := range keys {
		c.evictEntry(k, nil, reason)
	}
}

// RemovePrefix removes every cached index whose key starts with prefix.
//
// Algorithms that qualify their cache key with mutable state cannot name the
// live key from the DDL path: IVF-FLAT caches under "<indexTable>:<version>"
// (plus "/<cnIdx>/<cnCnt>" when the read is split across CNs), and the version
// comes from the meta table at search time, so a DROP that guessed ":0" evicted
// nothing once the index had been rebuilt. Such callers pass "<indexTable>:"
// and drop every generation at once.
func (c *VectorIndexCache) RemovePrefix(prefix string) {
	keys := make([]string, 0, 4)
	c.IndexMap.Range(func(key, value any) bool {
		if k, ok := key.(string); ok && strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
		return true
	})
	for _, k := range keys {
		c.Remove(k)
	}
}
