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

package cache

// The max_index_cache_size governor.
//
// Two BYTE budgets on resident index bytes -- max_index_cache_size for HOST memory and
// max_gpu_index_cache_size for DEVICE memory -- each read per account:
//
//   - its value on the SYS account (id 0) caps every tenant's indexes on this CN together
//   - its value on a tenant caps that tenant alone
//
// All four apply; whichever binds first evicts. 0 means "not set by an operator", not
// "unbounded": when no cap is set anywhere the governor substitutes the arena ceiling
// derived from the machine, so the accounting always runs and
// every entry stays evictable. The ceilings sit above any real machine, so an unconfigured
// deployment is not constrained by them -- what they remove is the state where the governor
// short-circuits and residency has no bound at all.
//
// The arenas get their OWN variables rather than sharing one number, because a CN has far more
// RAM than VRAM: a single figure large enough to be a sane host budget would never bind on the
// device, and one small enough to bound VRAM would cripple the host cache. They are likewise
// never summed when charged -- evicting a host-only index to relieve device pressure would
// free no VRAM at all.
//
// The bound is enforced by EVICTION whenever an idle victim exists. If only busy entries (or
// earlier reservations) remain, admission refuses the new load rather than preempting a live
// query. Every resident index is charged and every idle resident is evictable. Eviction reuses
// the existing claim path (beginEviction / evictEntry), which Search already retries around.
//
// The just-loaded entry is never the one evicted: its caller is about to search it.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
)

const (
	// maxIndexCacheSizeVar and maxGpuIndexCacheSizeVar are the host and device byte budgets,
	// both declared in pkg/frontend/variables.go with Scope ScopeGlobal, defaulting to the
	// arena ceilings mirrored below.
	maxIndexCacheSizeVar    = "max_index_cache_size"
	maxGpuIndexCacheSizeVar = "max_gpu_index_cache_size"

	// maxRepresentableBudget keeps a derived budget inside int64. It is NOT policy and not a
	// hardware figure -- the budget comes from the machine (defaults.go).
	//
	// It exists because the arithmetic is unsigned and the result is signed. A bogus capacity
	// reading (a device reporting nonsense, a corrupt cgroup value) yields
	// total/100*percent above math.MaxInt64, and int64() of that WRAPS NEGATIVE -- and a
	// negative cap reads as "unset" everywhere in the governor, i.e. unbounded. Clamping is
	// what stops an absurd input from silently switching the cache off.
	//
	// An earlier revision put 64 TiB / 1440 GiB here and used them as the DEFAULT budget, which
	// meant the cap never bound and the admission path was unreachable. Do not reintroduce a
	// hardware-shaped number: this is a representability bound, nothing more.
	maxRepresentableBudget int64 = math.MaxInt64
)

// sysLimitSQL reads both of the SYS account's caps straight from the catalog, in one query.
// The session resolver cannot answer this: it resolves for the CALLING tenant, and the CN-wide
// caps live on account 0.
var sysLimitSQL = accountLimitSQL(catalog.System_Account)

// accountLimitSQL reads one account's two caps straight from the catalog. The session
// resolver cannot answer for another account: it resolves for the CALLING tenant, which is
// the wrong one both for the CN-wide caps (account 0) and for a cross-account snapshot read,
// where the bytes belong to the snapshot's owning tenant rather than to the caller.
func accountLimitSQL(accountID uint32) string {
	return fmt.Sprintf(
		"select variable_name, variable_value from mo_catalog.mo_mysql_compatibility_mode "+
			"where account_id = %d and system_variables = true and variable_name in ('%s', '%s')",
		accountID, maxIndexCacheSizeVar, maxGpuIndexCacheSizeVar)
}

// runSysSql is indirected so the governor's catalog read is testable without a CN.
var runSysSql = sqlexec.RunSqlAutoCommit

// sysLimitCache memoizes the SYS account's cap for sysLimitTTL. A failed read keeps the last
// known good value rather than falling open to "no limit", so a transient catalog error cannot
// silently unbound the cache.
type sysLimitCache struct {
	mu sync.Mutex
	// value is the last answer, good or fallback; fetched stamps the last ATTEMPT, success or
	// failure. Rate-limiting failures matters as much as successes: without it a catalog that
	// is down makes every cache miss re-attempt a 10s-timeout query, twice per miss and
	// serialized on mu, turning an outage into a per-miss stall.
	value   caps
	fetched time.Time
	// service is the CN UUID used for the last read. HouseKeeping has no
	// session to supply one, so retain it for the refresh that makes a warm
	// cache observe a later SET GLOBAL.
	service string
}

// caps is one budget pair: the bytes allowed in each arena, 0 meaning unlimited.
type caps struct {
	host   int64
	device int64
}

func (c caps) of(a arena) int64 {
	if a == arenaHost {
		return c.host
	}
	return c.device
}

func (c caps) unset() bool { return c.host <= 0 && c.device <= 0 }

// less returns the caps with incoming subtracted from each set arena. An unset (0) arena stays
// unset: unlimited minus anything is still unlimited.
//
// A set arena floors at 1, NOT at 0, because 0 is the unset sentinel everywhere else in the
// governor -- enforce skips an arena whose cap is <= 0. Flooring at 0 would therefore turn
// "this index alone fills the budget" into "this arena is unlimited" and reclaim nothing, which
// is the one case the pre-load pass exists for. A floor of 1 keeps the arena bound, so an index
// at or over the whole budget empties what it can and then loads anyway -- refusing it would
// fail a query on an accounting rule, and its own memory gate is what decides whether it
// physically fits.
func (c caps) less(incoming caps) caps {
	out := c
	if out.host > 0 {
		out.host = max(out.host-incoming.host, 1)
	}
	if out.device > 0 {
		out.device = max(out.device-incoming.device, 1)
	}
	return out
}

// incomingOf picks one arena's bytes out of a not-yet-built caps pair.
func incomingOf(host, device int64, a arena) int64 {
	if a == arenaHost {
		return host
	}
	return device
}

// sizingErrs carries a sizing failure PER ARENA, so admission can ignore one for an arena this
// arrival does not use. A GPU that cannot be queried must not refuse an hnsw load on a CN whose
// RAM is perfectly well known -- and with the GPU cap unset, eagerly returning the device error
// did exactly that: a failing CUDA probe took the whole CN out of service for host-only indexes.
type sizingErrs struct {
	host   error
	device error
}

// of returns the sizing failure for one arena, or nil.
func (e sizingErrs) of(a arena) error {
	if a == arenaHost {
		return e.host
	}
	return e.device
}

// VectorIndexGovernor decides what may become resident in a VectorIndexCache and what has to
// leave: the per-arena budgets, where they come from, who is charged for them, which arrivals
// are admitted, and which entries are reclaimed.
//
// It is a separate type from the cache on purpose. The cache is a map of loaded indexes with a
// TTL; the governor is a policy with its own state -- memoized catalog reads, derived machine
// capacity, in-flight admissions, eviction counters -- and mixing the two put a dozen policy
// fields on the cache struct where a reader of the cache had to skip past them.
//
// The two still need each other, and only in two places: the governor reads the cache's map to
// see what is resident, and calls back into it to evict. Everything else here is its own.
type VectorIndexGovernor struct {
	// Set only by tests, before the first load: retiringWait replaces the constant, and
	// onRetiringWait runs after a load found that it has to wait.
	retiringWait   time.Duration
	onRetiringWait func()

	// cache is the residency this governor bounds. Set by VectorIndexCache.gov().
	cache *VectorIndexCache

	sysLimit     sysLimitCache
	acctLimits   sync.Map     // accountID -> acctLimitEntry, for warm tenant-cap refreshes
	evictions    atomic.Int64 // evictions since start, for EvictionStats
	evictedBytes atomic.Int64

	// Wall-clock of the last eviction summary line, per arena; see logReclaim.
	lastEvictLog [2]atomic.Int64

	// Loads that have passed admission but are not resident yet. See arrival.
	//
	// arrivalMu makes taking a sequence number and publishing the arrival one step, so an
	// arrival can never be in line without the arrivals behind it seeing it. See reserve.
	inflight   sync.Map // key -> *arrival
	arrivalSeq atomic.Uint64
	arrivalMu  sync.Mutex

	// The automatic per-arena budget. Host capacity is refreshed on every sizing pass so a live
	// cgroup downsize is enforced without restarting the CN. Device probing remains lazy because
	// GPU capacity is stable for the lifetime of a process; see defaults.go.
	defaultLimitMu          sync.Mutex
	defaultLimit            caps
	defaultLimitHostErr     error
	defaultLimitDeviceErr   error
	defaultLimitDeviceReady bool
	// defaultLimitPerCard is the derived budget for EACH GPU, keyed by device. Placement is
	// per card, so the bound has to be too; see enforceDevicePlacement.
	defaultLimitPerCard map[int]int64
}

// arena names the two budgets, kept apart because RAM and VRAM are not interchangeable.
type arena int

const (
	arenaHost arena = iota
	arenaDevice
)

func (a arena) String() string {
	if a == arenaHost {
		return "host"
	}
	return "device"
}

// usage is one account's resident bytes, or the CN's when summed over all accounts.
type usage struct {
	host   int64
	device int64
}

func (u usage) of(a arena) int64 {
	if a == arenaHost {
		return u.host
	}
	return u.device
}

// arrival is a load that has PASSED admission but is not resident yet: its entry is in the map
// with a size published by Preload, but Status is not STATUS_LOADED, so snapshotResidents does
// not see it. Without this record concurrent cold misses are invisible to each other -- every
// one of N simultaneous arrivals reads an empty arena, takes the sole-occupant bypass meant for
// a genuinely lone index, and admits. N indexes then land on a budget sized for one.
//
// seq orders them. An arrival counts only the arrivals AHEAD of it, which is what makes the
// outcome first-come-first-served rather than mutual refusal: if two arrivals each counted the
// other, two loads that fit one at a time would refuse each other and neither would run. The
// earliest gets the room; the ones behind it get the overload error and can retry.
type arrival struct {
	seq     uint64
	account uint32
	size    caps
	// perCard is size.device by GPU, so an arrival ahead in line is counted on the card it
	// will actually occupy rather than against every card at once.
	perCard map[int]int64
}

// reserve records an arrival and returns the release to call once it is resident or has failed.
// Release is idempotent.
//
// Taking the number and publishing it must be ONE step. pendingAhead counts only arrivals with a
// LOWER seq, so an arrival that has taken its number but not yet published is invisible to
// everyone -- including the arrivals behind it, which is exactly who must see it. Split in two,
// this schedule seats both of two loads that fit one at a time:
//
//	A takes seq=1 and stalls before publishing
//	B takes seq=2, publishes, sees nothing ahead, is admitted
//	A publishes, ignores B for being behind it, is admitted too
//
// Under the lock, taking a LATER number proves every EARLIER one is already published, so the
// arrival behind always sees the arrival in front. The lock covers two map operations and never
// spans reclaim, Preload/Load, a Destroy or a search.
func (g *VectorIndexGovernor) reserve(key string, account uint32, size caps, perCard map[int]int64) (*arrival, func()) {
	g.arrivalMu.Lock()
	defer g.arrivalMu.Unlock()
	a := &arrival{seq: g.arrivalSeq.Add(1), account: account, size: size, perCard: perCard}
	g.inflight.Store(key, a)
	return a, func() {
		g.inflight.CompareAndDelete(key, a)
	}
}

// pendingAhead sums the arrivals that reserved BEFORE this one, per account and in total.
func (g *VectorIndexGovernor) pendingAhead(self *arrival) (perAccount map[uint32]usage, total usage) {
	perAccount = make(map[uint32]usage)
	g.inflight.Range(func(_, value any) bool {
		other, ok := value.(*arrival)
		if !ok || other == self || other.seq >= self.seq {
			return true
		}
		acc := perAccount[other.account]
		acc.host += other.size.host
		acc.device += other.size.device
		perAccount[other.account] = acc
		total.host += other.size.host
		total.device += other.size.device
		return true
	})
	return perAccount, total
}

// resident is one evictable entry, carrying what the governor needs to choose a victim
// without holding anything: its key, its cost, and its coldness.
type resident struct {
	key      string
	entry    *VectorIndexSearch
	account  uint32
	expireAt int64
	size     usage
	// perCard is size.device broken down by GPU, when the algorithm knows its placement.
	// nil means the entry is only accounted in aggregate.
	perCard map[int]int64
}

// deviceBytesOn reports what this resident holds on one GPU. An entry with no placement is
// counted in full: not knowing where its bytes are is not a reason to assume they are elsewhere.
func (r resident) deviceBytesOn(device int) int64 {
	if r.perCard == nil {
		return r.size.device
	}
	return r.perCard[device]
}

// makeRoom reclaims for an index that is measured but NOT yet resident, between its Preload and
// its Load. It evicts until the incoming size fits under every cap, so peak residency tracks the
// budget rather than exceeding it by one whole index -- the best a post-load charge alone can do
// is notice the overshoot after paying for it.
//
// It also runs BEFORE the algorithm's own per-load memory gate. Those gates sample FREE memory
// (memory.HostRowsFitting reads MemoryAvailableIncludingCache; DeviceAggregateFitsFree re-samples
// free VRAM), so entries this governor is about to reclaim would otherwise read as memory that is
// gone, and could veto a load that in fact fits.
//
// Called with NO entry lock held -- see VectorIndexSearch.Preload for why that matters.
//
// done is the caller's second cancellation signal, or nil.
func (g *VectorIndexGovernor) makeRoom(sqlproc *sqlexec.SqlProcess, key string, entry *VectorIndexSearch, done <-chan struct{}) (func(), error) {
	return g.admit(sqlproc, key, entry, nil, done)
}

// errNoRoomBeside reports that a new generation does not fit beside the old one.
var errNoRoomBeside = moerr.NewInternalErrorNoCtx("no room beside the old generation")

// makeRoomBeside is makeRoom for a new generation that is loaded while old, the resident
// entry of key, still serves. It does not wait, and it evicts nothing if the entries in use
// leave too little room. Every refusal for lack of room is an errNoRoomBeside. Other errors,
// such as an unknown memory size, say nothing about the room.
func (g *VectorIndexGovernor) makeRoomBeside(sqlproc *sqlexec.SqlProcess, key string, old, entry *VectorIndexSearch) (func(), error) {
	return g.admit(sqlproc, key, entry, old, nil)
}

func (g *VectorIndexGovernor) admit(
	sqlproc *sqlexec.SqlProcess, key string, entry, old *VectorIndexSearch, done <-chan struct{},
) (func(), error) {
	// Preload published its estimate to these atomics under the entry lock; never call
	// GetIndexSize from here, where no lock is held and Destroy may be nilling algo state.
	host, device := entry.hostBytes.Load(), entry.deviceBytes.Load()
	if host <= 0 && device <= 0 {
		return func() {}, nil
	}
	// The account that OWNS the bytes, not the one that asked: a cross-account snapshot read
	// executes as the snapshot's tenant, so the resident entry belongs to that tenant's budget.
	account := uint32(catalog.System_Account)
	if hasSession(sqlproc) {
		if a, err := sqlproc.EffectiveAccountID(); err == nil {
			account = a
		}
	}
	// Publish the owner HERE, not after the load. Preload already wrote this entry's byte
	// totals (captureSize), so from this point snapshotResidents counts it -- and an entry whose
	// accountID is still the zero value is counted against account 0 rather than its owner. A
	// second arrival from the real owner then reads that tenant's usage as empty, takes the
	// sole-occupant bypass in overBudget, and is admitted past a cap it should have hit.
	// chargeAndEnforce re-stores the same value after Load; this only moves it earlier.
	entry.accountID.Store(account)
	tenant, sys, sizeErrs := g.limits(sqlproc)
	// A sizing failure only blocks an arena this arrival OCCUPIES. A host-only index does not
	// care that the GPU could not be counted, and refusing it for that reason takes a CN with
	// perfectly good RAM sizing out of service for hnsw and fulltext2.
	for _, a := range []arena{arenaHost, arenaDevice} {
		if incomingOf(host, device, a) > 0 {
			if serr := sizeErrs.of(a); serr != nil {
				return nil, serr
			}
		}
	}
	if tenant.unset() && sys.unset() {
		return func() {}, nil
	}
	// Reclaim against caps reduced by what is about to arrive, so the room freed is room the
	// incoming index can actually occupy.
	incoming := caps{host: host, device: device}
	// Claim a place in line BEFORE reclaiming, so a load that starts while this one is still
	// evicting cannot read the arena as empty and slip past the sole-occupant bypass.
	reserveKey := key
	if old != nil {
		// If old is evicted meanwhile, another load can reserve under key.
		reserveKey = fmt.Sprintf("%s@refresh-%p", key, entry)
	}
	self, release := g.reserve(reserveKey, account, incoming, entry.deviceResidency())
	handedOff := false
	defer func() {
		if !handedOff {
			release()
		}
	}()
	// Tell the algorithm what is already promised, so its own load-time memory gate does not
	// hand the same free bytes to two loads at once. Done here, between Preload and Load,
	// because that is where the arrival's place in line is known.
	if aware, ok := entry.Algo.(reservationAware); ok {
		_, ahead := g.pendingAhead(self)
		aware.SetReservedAhead(ahead.host)
	}
	noRoom := func(err error) error {
		if old != nil {
			return errors.Join(errNoRoomBeside, err)
		}
		return err
	}
	if old != nil && !g.fitsInUse(account, tenant, sys, incoming, old, self) {
		return nil, errNoRoomBeside
	}
	g.enforce(account, tenant.less(incoming), sys.less(incoming), key)

	// ADMISSION CONTROL. The reclaim above took every IDLE entry it could; if the arrival still
	// does not fit, the only way to seat it would be to destroy entries with searches running on
	// them. An overloaded server refuses the new request rather than killing the ones already in
	// flight, so this load is rejected here -- before it allocates anything, and without having
	// disturbed a single live query.
	//
	// The check is deliberately AFTER the reclaim: a cache merely full of cold entries admits
	// the newcomer normally. Only genuine overload -- nothing idle left to give -- refuses.
	if over := g.overBudget(account, tenant, sys, key, incoming, self, false); over != nil {
		return nil, noRoom(over)
	}
	// And the same question per GPU. The arena check above is an aggregate across every card,
	// which a SINGLE_GPU index pinned to devices[0] can satisfy while that one card is full.
	if over := g.enforceDevicePlacement(entry.deviceResidency(), key, self); over != nil {
		return nil, noRoom(over)
	}
	// The arrival fits beside the resident entries. Evicted ones that searches still use
	// have memory too.
	over := func() error {
		if over := g.overBudget(account, tenant, sys, key, incoming, self, true); over != nil {
			return over
		}
		return g.overCardWithRetiring(entry.deviceResidency(), key, self)
	}
	var err error
	if old != nil {
		if err = over(); err != nil {
			err = noRoom(err)
		}
	} else {
		err = g.awaitRetiring(searchCtx(sqlproc), done, entry, over)
	}
	if err != nil {
		return nil, err
	}
	handedOff = true
	return release, nil
}

// retiringWait limits how long a load waits for the last searches on evicted entries. It
// must end: such a search can belong to the same query as the load and wait for it.
const retiringWait = 5 * time.Second

// awaitRetiring waits until over reports that the arrival fits, counting the evicted entries
// that searches still use. No new search starts on such an entry, so its memory comes back
// soon, and no resident entry has to go for it. After retiringWait the load is refused, like
// any other that does not fit.
func (g *VectorIndexGovernor) awaitRetiring(
	ctx context.Context, done <-chan struct{}, entry *VectorIndexSearch, over func() error,
) error {
	err := over()
	if err == nil {
		return nil
	}
	if g.onRetiringWait != nil {
		g.onRetiringWait()
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	timeout := time.NewTimer(cmp.Or(g.retiringWait, retiringWait))
	defer timeout.Stop()
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for err != nil {
		select {
		case <-poll.C:
			err = over()
		case <-entry.evictingCh:
			return nil // the load finds out and retries
		case <-ctxDone:
			return ctx.Err()
		case <-done:
			if cerr := cancelErr(ctx, done); cerr != nil {
				return cerr
			}
			return context.Canceled
		case <-timeout.C:
			return err
		}
	}
	return nil
}

// fitsInUse reports whether an arrival fits beside old and everything else that cannot be
// evicted now: the loads ahead of it, and the entries that searches use.
func (g *VectorIndexGovernor) fitsInUse(
	account uint32, tenant, sys, incoming caps, old *VectorIndexSearch, self *arrival,
) bool {
	perAccount, total := g.pendingAhead(self)
	add := func(e *VectorIndexSearch) {
		acct, host, device := e.accountID.Load(), e.hostBytes.Load(), e.deviceBytes.Load()
		cur := perAccount[acct]
		cur.host += host
		cur.device += device
		perAccount[acct] = cur
		total.host += host
		total.device += device
	}
	g.cache.IndexMap.Range(func(_, v any) bool {
		e, ok := v.(*VectorIndexSearch)
		if !ok || e.evicting.Load() || e.Status.Load() != STATUS_LOADED {
			return true
		}
		if e != old && e.tryClaimIdle() {
			e.releaseClaim()
			return true
		}
		add(e)
		return true
	})
	for e := range g.retiringEntries() {
		add(e)
	}
	for _, a := range []arena{arenaHost, arenaDevice} {
		want := incoming.of(a)
		if want <= 0 {
			continue
		}
		if limit := tenant.of(a); limit > 0 && perAccount[account].of(a)+want > limit {
			return false
		}
		if limit := sys.of(a); limit > 0 && total.of(a)+want > limit {
			return false
		}
	}
	return true
}

// retiringEntries returns the loaded entries that are evicted but not destroyed.
func (g *VectorIndexGovernor) retiringEntries() map[*VectorIndexSearch]struct{} {
	entries := make(map[*VectorIndexSearch]struct{})
	add := func(v any) {
		if entry, ok := v.(*VectorIndexSearch); ok && entry.evicting.Load() && entry.Status.Load() == STATUS_LOADED {
			entries[entry] = struct{}{}
		}
	}
	// IndexMap first: an eviction adds the entry to retiring before it leaves IndexMap.
	g.cache.IndexMap.Range(func(_, v any) bool { add(v); return true })
	g.cache.retiring.Range(func(k, _ any) bool { add(k); return true })
	return entries
}

// overCardWithRetiring reports why an arrival does not fit on a GPU, counting the evicted
// entries that searches still use. enforceDevicePlacement has checked the resident ones.
func (g *VectorIndexGovernor) overCardWithRetiring(incoming map[int]int64, key string, self *arrival) error {
	if len(incoming) == 0 {
		return nil
	}
	limits := g.devicePerCardCaps()
	for device, want := range incoming {
		limit := limits[device]
		if want <= 0 || limit <= 0 {
			continue
		}
		used := g.pendingAheadOnDevice(self, device)
		_, _, _, perDevice := g.snapshotResidentsByDevice(key)
		used += perDevice[device]
		var retiring int64
		for entry := range g.retiringEntries() {
			retiring += entry.deviceResidency()[device]
		}
		if retiring > 0 && used+retiring+want > limit {
			return moerr.NewInternalErrorNoCtxf(
				"index cache is full: loading %q needs %d more bytes on GPU %d, but evicted indexes that "+
					"searches still use hold %d of its %d byte capacity -- retry", key, want, device, retiring, limit)
		}
	}
	return nil
}

// overBudget reports why an arrival cannot be seated, or nil when it can.
//
// It re-snapshots rather than trusting the pre-reclaim numbers: the reclaim pass may have freed
// exactly enough, and a concurrent load may have taken some of it back.
//
// A refusal only ever protects SOMEBODY ELSE. That is the whole content of the rule: an
// overloaded server refuses a new request to protect the requests it is already serving, not
// because the new one is large. So an arrival that would be the arena's ONLY occupant is always
// admitted, however big -- there is nobody to protect, no eviction could have made room, and
// refusing would simply fail a query that a cache with no policy at all would have served.
//
// This is what keeps the budget from changing which workloads are possible. A single index
// larger than the budget still loads, exactly as before; what the budget bounds is how many
// indexes stay resident TOGETHER. Without this an operator's index would become unloadable the
// moment it outgrew a number derived from the machine, which is a capacity limit dressed up as
// a cache policy.
//
// With retiring, evicted entries that searches still use count as well.
func (g *VectorIndexGovernor) overBudget(
	account uint32, tenant, sys caps, key string, incoming caps, self *arrival, retiring bool,
) error {
	// PENDING IS READ FIRST, and the order is load-bearing. A finishing load becomes resident
	// and only then drops its reservation (Load publishes STATUS_LOADED before the deferred
	// release runs). Reading residents first would let a load that completes between the two
	// reads be missed by both -- absent from the residents that were snapshotted before it
	// finished, and absent from the reservations that were read after it let go -- so its bytes
	// would be free for the taking twice. Reading pending first turns that same interleaving
	// into counting it TWICE, which only ever refuses too early.
	pendingAcct, pendingTotal := g.pendingAhead(self)
	_, perAccount, total := g.snapshotResidents(key)
	if retiring {
		// After the residents: an entry that is evicted in between counts twice, which only
		// makes the caller look again.
		for entry := range g.retiringEntries() {
			acct, host, device := entry.accountID.Load(), entry.hostBytes.Load(), entry.deviceBytes.Load()
			cur := perAccount[acct]
			cur.host += host
			cur.device += device
			perAccount[acct] = cur
			total.host += host
			total.device += device
		}
	}
	// Arrivals ahead in line hold room that is spoken for but not yet occupied; counting them
	// is what stops N concurrent cold misses from each admitting against an empty arena.
	if self != nil {
		for acct, u := range pendingAcct {
			cur := perAccount[acct]
			cur.host += u.host
			cur.device += u.device
			perAccount[acct] = cur
		}
		total.host += pendingTotal.host
		total.device += pendingTotal.device
	}
	for _, a := range []arena{arenaHost, arenaDevice} {
		want := incoming.of(a)
		if want <= 0 {
			continue
		}
		// Sole occupant of this arena: nothing to protect, so nothing to refuse for. Applied at
		// the scope of the cap being enforced -- the CN-wide check below asks whether the CN
		// holds anything, and the tenant check just below asks whether THIS TENANT does.
		//
		// Using the CN-wide total for both was wrong in a way that only shows with neighbours:
		// a tenant holding nothing, whose first index exceeds its own cap, was refused because
		// some OTHER account had something warm -- and the refusal protected nobody, since
		// enforce() only reclaims that tenant's own entries and it has none. It cleared only
		// when the neighbour's entry aged out. enforceDevicePlacement already scopes the same
		// rule per card; this brings the tenant branch in line.
		if total.of(a) == 0 {
			continue
		}
		// perAccount already includes the arrivals ahead of this one (see above), so a burst
		// from the SAME tenant still cannot each claim to be its sole occupant.
		if limit := tenant.of(a); limit > 0 && perAccount[account].of(a) > 0 &&
			perAccount[account].of(a)+want > limit {
			return moerr.NewInternalErrorNoCtxf(
				"index cache is full: loading %q needs %d more %s bytes, but account %d already holds "+
					"%d of its %d byte budget and nothing idle is left to reclaim -- retry, or raise the "+
					"per-account cache budget",
				key, want, a, account, perAccount[account].of(a), limit)
		}
		if limit := sys.of(a); limit > 0 && total.of(a)+want > limit {
			return moerr.NewInternalErrorNoCtxf(
				"index cache is full: loading %q needs %d more %s bytes, but this CN already holds %d of "+
					"its %d byte budget and nothing idle is left to reclaim -- retry, or raise the "+
					"CN-wide cache budget",
				key, want, a, total.of(a), limit)
		}
	}
	return nil
}

// enforceDevicePlacement makes room on the GPUs an arrival will actually occupy, and reports
// whether it still does not fit.
//
// The aggregate device budget cannot do this job. With two 8 GiB cards the derived aggregate is
// 14.4 GiB, so an idle 5 GiB entry on GPU0 plus a 5 GiB arrival for GPU0 is comfortably under it
// and the governor evicts nothing -- and then the algorithm's own free-VRAM gate refuses the
// load, because GPU0 does not have 5 GiB and GPU1's idle capacity is no help to a SINGLE_GPU
// index pinned to devices[0]. Evicting the idle GPU0 entry would have admitted it.
//
// So residency, victims and the refusal are all per card here. Entries whose algorithm does not
// publish a placement are counted in full on every card they might be on, which is the
// conservative reading.
func (g *VectorIndexGovernor) enforceDevicePlacement(incoming map[int]int64, protect string, self *arrival) error {
	if len(incoming) == 0 {
		return nil
	}
	caps := g.devicePerCardCaps()
	if len(caps) == 0 {
		return nil // no derived per-card capacity (no GPU, or an unqueryable one)
	}

	for device, want := range incoming {
		if want <= 0 {
			continue
		}
		limit, known := caps[device]
		if !known || limit <= 0 {
			continue
		}
		// PENDING FIRST, then residents -- the same order, and for the same reason, as the
		// arena check. A finishing load becomes resident and only then drops its reservation,
		// so reading residents first lets a load that completes between the two reads be
		// missed by BOTH: absent from the residents snapshotted before it finished, absent
		// from the reservations read after it let go. Its bytes are then free for the taking
		// on a card that is actually holding them, and the per-card bound this function exists
		// to enforce is not enforced. Reading pending first counts such a load twice, which
		// only ever refuses too early.
		//
		// Arrivals ahead in line have promised bytes on this card that are not resident yet.
		// Counting only STATUS_LOADED residents lets N concurrent loads each admit against the
		// same apparently-empty card -- the arena check folds pendingAhead in for exactly this
		// reason, and the per-card check has to as well.
		ahead := g.pendingAheadOnDevice(self, device)
		list, _, _, perDevice := g.snapshotResidentsByDevice(protect)
		used := perDevice[device] + ahead
		if used+want <= limit {
			continue
		}

		// Coldest first, and only entries that actually hold bytes on THIS card: evicting an
		// index resident on another GPU frees nothing here.
		sort.Slice(list, func(i, j int) bool { return list[i].expireAt < list[j].expireAt })
		// Reclaim against the limit REDUCED by what is about to arrive, so the room freed is
		// room the arrival can actually occupy -- the same shape as the arena pass, which
		// enforces against tenant.less(incoming).
		used -= g.reclaimDevice(list, device, limit-want, used)

		if used+want <= limit {
			continue
		}
		// Sole occupant of this card: nothing to protect, so nothing to refuse for -- the same
		// rule the arena-wide check applies.
		if used == 0 {
			continue
		}
		// The budget named here is the CARD's own capacity, derived from the hardware. Unlike
		// the arena-wide refusal, no session variable can raise it -- max_gpu_index_cache_size
		// bounds how much of the GPU arena this CN will use in total, and cannot create VRAM on
		// one card -- so pointing the operator at it would send them somewhere that cannot help.
		return moerr.NewInternalErrorNoCtxf(
			"index cache is full: loading %q needs %d more bytes on GPU %d, which already holds "+
				"%d of its %d byte capacity and has nothing idle left to reclaim -- retry once a "+
				"resident index on that card goes idle, or spread the indexes across cards; this "+
				"is the card's own capacity and %s cannot raise it",
			protect, want, device, used, limit, maxGpuIndexCacheSizeVar)
	}
	return nil
}

// reclaimDevice evicts idle entries holding bytes on one card until it is under its limit.
func (g *VectorIndexGovernor) reclaimDevice(list []resident, device int, limit, used int64) int64 {
	var freed int64
	for _, r := range list {
		if used <= limit {
			return freed
		}
		held := r.deviceBytesOn(device)
		if held <= 0 {
			continue
		}
		if !g.cache.evictIdleEntry(r.key, r.entry, fmt.Sprintf("gpu%d_cache_size_limit", device)) {
			continue
		}
		used -= held
		freed += held
		g.evictions.Add(1)
		g.evictedBytes.Add(held)
		logutil.Debugf("index cache governor: evicted %q to free %d bytes on GPU %d (limit %d)",
			r.key, held, device, limit)
	}
	return freed
}

// pendingAheadOnDevice sums what arrivals ahead of this one have promised on one card.
func (g *VectorIndexGovernor) pendingAheadOnDevice(self *arrival, device int) int64 {
	if self == nil {
		return 0
	}
	var total int64
	g.inflight.Range(func(_, value any) bool {
		other, ok := value.(*arrival)
		if !ok || other == self || other.seq >= self.seq {
			return true
		}
		total += other.perCard[device]
		return true
	})
	return total
}

// chargeAndEnforce records what a freshly loaded entry costs, then brings the cache back under
// the caps. Called once per successful load, from the miss path only.
func (g *VectorIndexGovernor) chargeAndEnforce(sqlproc *sqlexec.SqlProcess, key string, entry *VectorIndexSearch) {
	// The size was captured under the entry lock by Load (see captureSize); read the atomics
	// rather than the algorithm, which a concurrent eviction may be tearing down.
	if hasSession(sqlproc) {
		if account, err := sqlproc.EffectiveAccountID(); err == nil {
			entry.accountID.Store(account)
		}
	}
	// A load with no tenant in context is charged to the SYS account, the same bucket
	// idxcron's background work already reports (idxcron/cmd.go builds its SqlContext with
	// catalog.System_Account). Leaving it unattributed would exempt it from every cap.

	tenant, sys, sizeErrs := g.limits(sqlproc)
	if sizeErrs.host != nil || sizeErrs.device != nil {
		// The load already happened; failing here would not un-spend it. Enforcement of an
		// unsized arena is simply not possible until the operator sets a budget.
		logutil.Warnf("[veccache] cannot enforce the cache budget (host=%v device=%v)",
			sizeErrs.host, sizeErrs.device)
	}
	if tenant.unset() && sys.unset() {
		return
	}
	g.enforce(entry.accountID.Load(), tenant, sys, key)
}

// limits returns the calling tenant's caps and the CN-wide SYS caps, host and device. A 0 from
// either source means "not set by an operator", and when NEITHER is set the SYS pair resolves to
// the arena ceilings below rather than to unlimited -- so an unreadable variable still yields a
// governed cache. Unreadable never FAILS the load: the governor is a memory policy, not a
// correctness gate, and must not fail a query because a variable could not be read.
func (g *VectorIndexGovernor) limits(sqlproc *sqlexec.SqlProcess) (caps, caps, sizingErrs) {
	tenant, sys := g.tenantCacheLimits(sqlproc), g.sysCacheLimit(sqlproc)

	// Resolved PER ARENA, not per pair. enforce() skips an arena whose tenant and sys caps are
	// both <= 0, so each arena has to reach a positive number on its own; a pair-wide test
	// leaves `set global max_index_cache_size = 0` unbounded whenever the OTHER arena happens
	// to be set, and since max_gpu_index_cache_size now defaults to a non-zero ceiling that is
	// the ordinary case rather than a corner one.
	//
	// This covers the cases that all have to end up bounded:
	//   * a sessionless load (idxcron, an internal rebuild), which has no resolver;
	//   * an explicit `set global max_index_cache_size = 0`, on either arena, at either scope;
	//   * an UPGRADED cluster, which is the case the variable default alone cannot reach --
	//     the value is persisted in mo_mysql_compatibility_mode at bootstrap, so a cluster
	//     created before the default changed keeps its stored 0 forever and would otherwise
	//     stay unbounded no matter what the code default says.
	//
	// So 0 means "no limit I chose", not "no limit at all": the accounting always runs and every
	// entry stays evictable. What an unconfigured arena resolves TO is a share of what this
	// machine actually has (see automaticCachePercent) rather than a fixed ceiling -- a constant
	// large enough to never refuse a real deployment is also a constant that never binds, which
	// would leave the admission check below unreachable.
	// Per ARENA, and on the SYS value ALONE. Gating this on the tenant too would let a tenant
	// setting any value at all leave the CN-wide budget at 0 for that arena -- i.e. bypass the
	// CN limit by naming a bigger one of its own. The tenant cap is an ADDITIONAL bound that
	// enforce applies alongside this one, never a replacement for it.
	// Derive ONLY the arenas the operator has not already set, and surface a sizing error only
	// for an arena that actually needed deriving.
	//
	// Both halves matter. Returning the error unconditionally would refuse every load even when
	// both variables are configured -- so the remedy the error names ("set max_index_cache_size")
	// would not work. Keeping the two arenas' errors apart matters just as much: a GPU
	// that cannot be queried says nothing about host memory, and joining them would refuse every
	// hnsw and fulltext2 load on a CN whose RAM is perfectly well known.
	if sys.host > 0 && sys.device > 0 {
		return tenant, sys, sizingErrs{}
	}
	auto, hostErr, deviceErr := g.defaultLimits()
	var errs sizingErrs
	if sys.host <= 0 {
		if hostErr != nil {
			errs.host = hostErr
		} else {
			sys.host = auto.host
		}
	}
	if sys.device <= 0 {
		if deviceErr != nil {
			errs.device = deviceErr
		} else {
			sys.device = auto.device
		}
	}
	return tenant, sys, errs
}

// accountCacheLimit reads ONE account's caps from the catalog, memoized per account for
// sysLimitTTL. It is used for a cross-account snapshot read, where the resident bytes belong to
// the snapshot's owning tenant and the session resolver -- which answers for the caller --
// cannot produce that tenant's cap. The same memo is refreshed by housekeeping for warm entries
// loaded through the normal resolver path.
//
// A concurrent duplicate query is cheaper than holding a cache-wide lock across a catalog query;
// the last known value is retained if the refresh fails.
func (g *VectorIndexGovernor) accountCacheLimit(sqlproc *sqlexec.SqlProcess, accountID uint32) caps {
	return g.accountCacheLimitForService(sqlproc.GetService(), accountID)
}

func (g *VectorIndexGovernor) accountCacheLimitForService(cnUUID string, accountID uint32) caps {
	return g.accountCacheLimitWithin(context.Background(), catalogReadTimeout, cnUUID, accountID)
}

// accountCacheLimitWithin is accountCacheLimitForService under a caller's deadline. The
// housekeeping refresh passes one budget for the WHOLE pass, so a slow catalog costs that pass a
// bounded amount of time however many tenants it has to visit.
func (g *VectorIndexGovernor) accountCacheLimitWithin(
	parent context.Context, timeout time.Duration, cnUUID string, accountID uint32,
) caps {
	if cnUUID == "" {
		return caps{}
	}

	var last caps
	if v, ok := g.acctLimits.Load(accountID); ok {
		e := v.(acctLimitEntry)
		if time.Since(e.fetched) < sysLimitTTL && (e.service == "" || e.service == cnUUID) {
			return e.value
		}
		last = e.value
	}

	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	res, err := runSysSql(ctx, cnUUID, accountID, "", accountLimitSQL(accountID))
	if err != nil {
		logutil.Warnf("index cache governor: reading account %d cache caps failed: %v", accountID, err)
		// KEEP the last known good value, like the SYS read does: returning caps{} here would
		// let a transient catalog error silently unbound a tenant that HAS a cap, for as long
		// as the catalog stays unreachable (every window would re-stamp the zero). Only the
		// attempt time is refreshed, so an unreachable catalog is retried at the TTL cadence
		// rather than on every miss.
		g.acctLimits.Store(accountID, acctLimitEntry{value: last, fetched: time.Now(), service: cnUUID})
		return last
	}
	defer res.Close()

	value := capsFromVarRows(res)
	g.acctLimits.Store(accountID, acctLimitEntry{value: value, fetched: time.Now(), service: cnUUID})
	return value
}

// acctLimitEntry is one account's memoized caps plus the time of the last ATTEMPT.
type acctLimitEntry struct {
	value   caps
	fetched time.Time
	service string
}

// hasSession reports whether sqlproc can be asked anything at all. SqlProcess delegates to
// whichever of Proc / SqlCtx is set and dereferences it unguarded, so a zero SqlProcess -- which
// the cache is legitimately called with, e.g. an internal load with no session -- would panic in
// GetService and GetAccountID.
func hasSession(sqlproc *sqlexec.SqlProcess) bool {
	return sqlproc != nil && (sqlproc.Proc != nil || sqlproc.SqlCtx != nil)
}

// tenantCacheLimits reads both caps for the CALLING account through the request's own
// resolver, at global scope so SET GLOBAL takes effect without a reconnect.
func (g *VectorIndexGovernor) tenantCacheLimits(sqlproc *sqlexec.SqlProcess) caps {
	if !hasSession(sqlproc) {
		return caps{}
	}
	// A cross-account snapshot read executes as the snapshot's tenant, so its cap is that
	// tenant's -- and the session resolver cannot produce it, because it answers for the
	// caller. Read that account's row from the catalog instead, memoized like the SYS read.
	if effective, err := sqlproc.EffectiveAccountID(); err == nil {
		if caller, cerr := sqlproc.GetAccountID(); cerr == nil && caller != effective {
			return g.accountCacheLimit(sqlproc, effective)
		}
	}
	resolve := sqlproc.GetResolveVariableFunc()
	if resolve == nil {
		return caps{}
	}
	host, hostOK := resolveByteVar(resolve, maxIndexCacheSizeVar)
	device, deviceOK := resolveByteVar(resolve, maxGpuIndexCacheSizeVar)
	value := caps{host: host, device: device}
	// Remember the account and CN for the housekeeping refresh. The resolver
	// path is what makes SET GLOBAL visible immediately on a miss; retaining
	// the same account here lets a later housekeeping pass apply a changed
	// tenant cap even while the cache remains warm. A catalog refresh failure
	// keeps this last known value, so it never falls open.
	if account, err := sqlproc.EffectiveAccountID(); err == nil {
		if service := sqlproc.GetService(); service != "" {
			// A resolver failure is not permission to forget a previously
			// enforced tenant cap. Preserve only the arena that failed; a
			// legitimate SET GLOBAL ... = 0 still replaces it with zero.
			if previous, ok := g.acctLimits.Load(account); ok {
				old := previous.(acctLimitEntry)
				if !hostOK {
					value.host = old.value.host
				}
				if !deviceOK {
					value.device = old.value.device
				}
			}
			g.acctLimits.Store(account, acctLimitEntry{value: value, fetched: time.Now(), service: service})
		}
	}
	return value
}

// resolveByteVar reads one global-scope byte budget. The boolean distinguishes a legitimate
// zero (SET GLOBAL ... = 0) from an unreadable or malformed value, so warm-cache memoization does
// not erase a previously enforced cap on a transient resolver failure.
func resolveByteVar(resolve func(string, bool, bool) (interface{}, error), name string) (int64, bool) {
	val, err := resolve(name, true, true)
	if err != nil || val == nil {
		return 0, false
	}
	n, ok := val.(int64)
	if !ok || n < 0 {
		return 0, false
	}
	return n, true
}

// sysCacheLimit reads the SYS account's cap, memoized for sysLimitTTL.
//
// The read runs as the SYS account on a FRESH context: sqlexec.RunSqlAutoCommit rebinds
// defines.TenantIDKey to the account it is given, so the caller's tenant-bound context is never
// reused to read another account's catalog row.
func (g *VectorIndexGovernor) sysCacheLimit(sqlproc *sqlexec.SqlProcess) caps {
	if !hasSession(sqlproc) {
		return caps{}
	}
	cnUUID := sqlproc.GetService()
	if cnUUID == "" {
		return caps{}
	}
	return g.refreshSysLimit(cnUUID)
}

// snapshotResidents lists every charged, live entry with its account and coldness. Entries
// mid-load or already claimed for eviction are skipped: they hold no charged bytes yet, or
// their bytes are already on their way back (awaitRetiring counts these until they are back).
func (g *VectorIndexGovernor) snapshotResidents(protect string) (list []resident, perAccount map[uint32]usage, total usage) {
	list, perAccount, total, _ = g.snapshotResidentsByDevice(protect)
	return list, perAccount, total
}

// snapshotResidentsByDevice is snapshotResidents plus what each GPU is holding.
//
// Placement is what a device load must fit into, not the sum: a SINGLE_GPU index occupies
// devices[0] alone, so an aggregate spanning every card can be under budget while the one card
// the arrival needs is full -- and the governor would then evict nothing while the algorithm's
// own free-VRAM gate refuses the load.
func (g *VectorIndexGovernor) snapshotResidentsByDevice(protect string) (
	list []resident, perAccount map[uint32]usage, total usage, perDevice map[int]int64,
) {
	perAccount = make(map[uint32]usage)
	perDevice = make(map[int]int64)
	g.cache.IndexMap.Range(func(key, value any) bool {
		k, ok := key.(string)
		if !ok {
			return true
		}
		entry, ok := value.(*VectorIndexSearch)
		if !ok || entry.evicting.Load() || entry.Status.Load() != STATUS_LOADED {
			return true
		}
		size := usage{host: entry.hostBytes.Load(), device: entry.deviceBytes.Load()}
		if size.host == 0 && size.device == 0 {
			return true
		}
		perCard := entry.deviceResidency()
		for device, n := range perCard {
			perDevice[device] += n
		}
		account := entry.accountID.Load()
		acc := perAccount[account]
		acc.host += size.host
		acc.device += size.device
		perAccount[account] = acc
		total.host += size.host
		total.device += size.device
		if k != protect {
			list = append(list, resident{key: k, entry: entry, account: account,
				expireAt: entry.ExpireAt.Load(), size: size, perCard: perCard})
		}
		return true
	})
	return list, perAccount, total, perDevice
}

// enforce evicts coldest-first until the charging account is under its own cap and the CN is
// under the SYS cap, in both arenas. protect is the key just loaded, never a victim.
// catalogReadTimeout bounds ONE catalog read of a cap row.
const catalogReadTimeout = 10 * time.Second

// capRefreshPassBudget bounds a whole housekeeping cap-refresh pass, however many tenants it
// visits. Without an aggregate bound the pass is N x catalogReadTimeout on a slow catalog.
const capRefreshPassBudget = 10 * time.Second

// sysLimitTTL bounds how stale a MEMOIZED cap may be: the SYS account's, and another tenant's
// read on its behalf. It is derived from the housekeeping tick rather than set independently,
// because the tick is what consumes it -- a memo shorter than the tick is re-read on a cadence
// nothing acts on, and one longer than the tick makes a pass find its own value still fresh and
// skip the refresh it exists to perform. A quarter of the TTL sits comfortably under the
// half-TTL tick, so every pass refreshes without the two racing at the boundary.
//
// A tenant reading its OWN cap does not come through here at all: that is the session resolver
// (see tenantCacheLimits), which is always current, so `SET GLOBAL` on a tenant takes effect at
// that tenant's very next miss regardless of this value.
var sysLimitTTL = VectorIndexCacheTTL / 4

// noAskingAccount is the account id enforce() is given when no load triggered the pass, so its
// "the account asking for room pays first" sub-pass matches no resident and coldest-first
// ordering applies to the whole cache. Real account ids are small and dense; this one cannot
// collide with one.
const noAskingAccount = ^uint32(0)

func (g *VectorIndexGovernor) enforce(account uint32, tenant, sys caps, protect string) {
	for _, a := range []arena{arenaHost, arenaDevice} {
		if tenant.of(a) <= 0 && sys.of(a) <= 0 {
			continue
		}
		// Re-snapshot per arena rather than reusing one pre-pass. An entry evicted by the
		// PREVIOUS arena is gone, but it still carries bytes in this one, and reclaim gives
		// it no credit here: evictEntry returns false for an entry already claimed, so the
		// loop skips it without decrementing. A shared snapshot therefore over-states this
		// arena's usage by exactly the bytes the other arena just freed, and evicts a warm
		// index to make room that is already free.
		list, perAccount, total := g.snapshotResidents(protect)
		if len(list) == 0 {
			return
		}
		// Coldest first. ExpireAt slides forward on every search, so it is the cache's
		// least-recently-used ordering already.
		sort.Slice(list, func(i, j int) bool { return list[i].expireAt < list[j].expireAt })

		var freed int64
		if tenantLimit := tenant.of(a); tenantLimit > 0 {
			freed = g.reclaim(list, a, tenantLimit, perAccount[account].of(a), func(r resident) bool {
				return r.account == account
			})
		}
		if sysLimit := sys.of(a); sysLimit > 0 {
			// The tenant pass already gave bytes back to the CN total; charging them twice
			// would evict a second, innocent tenant's entries for room that is already free.
			used := total.of(a) - freed
			// The account asking for room pays for it first. Coldest-first alone lets a
			// tenant that floods the CN evict a quiet neighbour's older entry before its own
			// -- the CN-wide cap still held, but the cost of holding it landed on the wrong
			// tenant. Only once this account has nothing left to give does the pass widen.
			used -= g.reclaim(list, a, sysLimit, used, func(r resident) bool {
				return r.account == account
			})
			g.reclaim(list, a, sysLimit, used, func(resident) bool { return true })
		}
	}
}

// parseByteLimit reads the catalog's text representation of a byte budget. A value that does
// not parse is treated as unset by the caller rather than guessed at.
func parseByteLimit(raw string) (int64, error) {
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return 0, moerr.NewInternalErrorNoCtx("negative index cache byte budget")
	}
	return n, nil
}

// reclaim evicts entries matching eligible, coldest first, until used drops to limit in arena
// a. Only entries that actually hold bytes in that arena are taken -- evicting a host-only
// index to relieve VRAM pressure would free nothing and lose a warm index for it.
// It returns the bytes it freed in that arena.
func (g *VectorIndexGovernor) reclaim(list []resident, a arena, limit, used int64, eligible func(resident) bool) int64 {
	// IDLE VICTIMS ONLY. A busy entry is a live request, and it wins.
	//
	// This is an overloaded HTTP server, not a scheduler: when the cache cannot make room, the
	// NEW caller is refused (see makeRoom) and the in-flight ones are left alone. Reclaiming an
	// idle entry is the cache doing its job; taking one with a search in flight is preempting
	// work that is already running to serve work that has not started -- and it costs the
	// newcomer the wait anyway, because evictEntry destroys synchronously and Destroy takes the
	// victim's write lock, so the miss queues behind the very search it interrupted.
	//
	// The old second pass did exactly that: if every idle candidate was exhausted it went back
	// and took busy ones. That kept the cache under its limit at the cost of killing live
	// queries for an arrival, which is the wrong trade for a server.
	before := g.evictions.Load()
	freed := g.reclaimPass(list, a, limit, used, eligible)
	if n := g.evictions.Load() - before; n > 0 {
		g.logReclaim(a, freed, n, limit)
	}
	return freed
}

// evictionLogInterval bounds how often an eviction reaches the INFO log.
const evictionLogInterval = 10 * time.Second

// logReclaim reports a pass that freed something. Every pass goes to DEBUG; INFO gets at most
// one line per arena per evictionLogInterval, carrying the totals since start rather than this
// pass alone.
//
// A cap that binds evicts on EVERY miss -- two indexes alternating under a tight budget do it
// forever -- so a line per pass turns an ordinary steady state into a log storm that buries
// whatever else is being diagnosed. The rate-limited line keeps the condition visible; the
// numbers to alert on are the EvictionStats counters, which lose nothing to sampling.
func (g *VectorIndexGovernor) logReclaim(a arena, freed, entries, limit int64) {
	logutil.Debugf("index cache governor: reclaimed %d bytes from %d idle %s entries to stay under %d bytes",
		freed, entries, a, limit)

	now := time.Now().UnixNano()
	last := g.lastEvictLog[a].Load()
	if now-last < int64(evictionLogInterval) || !g.lastEvictLog[a].CompareAndSwap(last, now) {
		return
	}
	total, bytes := g.evictions.Load(), g.evictedBytes.Load()
	logutil.Infof("index cache governor: reclaiming %s to stay under %d bytes (%d bytes from %d entries this pass; "+
		"%d entries / %d bytes since start; at most one line per %s)",
		a, limit, freed, entries, total, bytes, evictionLogInterval)
}

func (g *VectorIndexGovernor) reclaimPass(
	list []resident, a arena, limit, used int64, eligible func(resident) bool,
) int64 {
	var freed int64
	for i := range list {
		if used <= limit {
			return freed
		}
		r := list[i]
		if r.size.of(a) == 0 || !eligible(r) {
			continue
		}
		reason := fmt.Sprintf("%s_cache_size_limit", a)
		limitVar := maxIndexCacheSizeVar
		if a == arenaDevice {
			limitVar = maxGpuIndexCacheSizeVar
		}
		// A false return means the entry was busy, or someone else already claimed it --
		// housekeeping, a stale sweep, or the other arena's pass. Either way its bytes are
		// not ours to count.
		if !g.cache.evictIdleEntry(r.key, r.entry, reason) {
			continue
		}
		used -= r.size.of(a)
		freed += r.size.of(a)
		g.evictions.Add(1)
		g.evictedBytes.Add(r.size.of(a))
		// Per-victim detail is DEBUG: two indexes alternating under a tight cap evict on
		// every miss, and one INFO line per victim turns a steady state into a log storm.
		// The pass logs one aggregated line instead, and the counters below are the thing
		// to alert on.
		logutil.Debugf("index cache governor: evicted %q (account %d, %s %d bytes) to stay under %s of %d bytes",
			r.key, r.account, a, r.size.of(a), limitVar, limit)
	}
	return freed
}

// capsFromVarRows decodes (variable_name, variable_value) rows into caps. A name the account
// never SET has no row and stays 0.
func capsFromVarRows(res executor.Result) caps {
	var value caps
	for _, bat := range res.Batches {
		if bat == nil {
			continue
		}
		for i := 0; i < bat.RowCount(); i++ {
			n, perr := parseByteLimit(bat.Vecs[1].GetStringAt(i))
			if perr != nil {
				continue
			}
			switch strings.TrimSpace(bat.Vecs[0].GetStringAt(i)) {
			case maxIndexCacheSizeVar:
				value.host = n
			case maxGpuIndexCacheSizeVar:
				value.device = n
			}
		}
	}
	return value
}

// EvictionStats reports how much the governor has reclaimed since start: entries evicted and
// bytes freed, across both arenas. Per-victim detail is logged at DEBUG, so these counters are
// what an operator watches to see whether a cap is binding and how hard.
func (c *VectorIndexCache) EvictionStats() (entries int64, bytes int64) {
	return c.gov().evictions.Load(), c.gov().evictedBytes.Load()
}

// enforceMemoizedCaps refreshes and applies the memoized CN-wide and tenant caps from the
// housekeeping ticker, so a lowered SET GLOBAL takes effect on a cache that is merely warm.
//
// Without it the caps are consulted only on a miss, and a hot working set renews its TTL
// indefinitely: an operator lowering max_index_cache_size on a busy CN would see nothing shrink
// until traffic happened to miss. The 15s memo TTL does not help -- it bounds how stale the
// VALUE is, not when it is next applied.
//
// The last successful miss records the CN service and account, allowing housekeeping to refresh
// the catalog rows without borrowing a tenant-bound session. A cache that has never been asked
// for a limit still gets the automatic machine/cgroup ceiling, so a live cgroup downsize is
// enforced even before the next miss. Tenant rows are refreshed only for accounts that have
// already used this cache; an account's first miss remains the normal application path.
func (g *VectorIndexGovernor) enforceMemoizedCaps() {
	// The residency snapshot decides which tenants are worth a catalog read, and the same
	// answer says which memos are dead. Taken once, before any I/O.
	_, residents, _ := g.snapshotResidents("")

	g.refreshMemoizedSysLimit()
	g.refreshMemoizedAccountLimits(residents)

	g.sysLimit.mu.Lock()
	sysOverride := g.sysLimit.value
	g.sysLimit.mu.Unlock()

	// Resolve each arena independently, exactly as limits() does on a miss. An
	// explicit SYS value wins; an unset arena falls back to the current host/GPU
	// automatic budget. This is the path that makes cgroup reductions effective
	// for a warm cache.
	auto, hostErr, deviceErr := g.defaultLimits()
	var sys caps
	if sysOverride.host > 0 {
		sys.host = sysOverride.host
	} else if hostErr == nil {
		sys.host = auto.host
	}
	if sysOverride.device > 0 {
		sys.device = sysOverride.device
	} else if deviceErr == nil {
		sys.device = auto.device
	}
	if !sys.unset() {
		// NOBODY is asking for room on a housekeeping pass, so no account should pay first.
		// enforce()'s pay-first sub-pass filters residents on this id; passing System_Account made
		// account-0 entries (a sys session's, and every sessionless idxcron load, which is charged
		// there) the only ones a binding CN-wide cap ever reclaimed, however warm, while a colder
		// tenant's entries survived. A sentinel no resident can carry makes that sub-pass a no-op
		// and leaves the widened pass to reclaim strictly coldest-first.
		g.enforce(noAskingAccount, caps{}, sys, "")
	}

	// Apply refreshed tenant caps separately. The SYS pass above already handled the CN-wide
	// bound; using an account-only pass avoids making one tenant's cap look like a second
	// CN-wide limit. Only RESIDENT accounts are visited -- an account holding nothing has
	// nothing for enforce() to reclaim, and its memo has just been pruned.
	for account := range residents {
		if account == noAskingAccount {
			continue
		}
		v, ok := g.acctLimits.Load(account)
		if !ok {
			continue
		}
		entry, ok := v.(acctLimitEntry)
		if !ok || entry.value.unset() {
			continue
		}
		g.enforce(account, entry.value, caps{}, "")
	}
}

// refreshMemoizedSysLimit refreshes the SYS catalog row when its TTL has expired. The service
// was captured by the last session-bound read, so this path does not need (and must not invent)
// a tenant session on the housekeeping goroutine.
func (g *VectorIndexGovernor) refreshMemoizedSysLimit() {
	g.sysLimit.mu.Lock()
	service := g.sysLimit.service
	fetched := g.sysLimit.fetched
	g.sysLimit.mu.Unlock()
	if service == "" || fetched.IsZero() || time.Since(fetched) < sysLimitTTL {
		return
	}
	g.refreshSysLimit(service)
}

// refreshSysLimit is the session-free implementation shared by housekeeping and the regular
// miss path. It preserves the last known value while a refresh is in flight or fails.
func (g *VectorIndexGovernor) refreshSysLimit(cnUUID string) caps {
	g.sysLimit.mu.Lock()
	knownService := g.sysLimit.service
	if cnUUID != "" {
		g.sysLimit.service = cnUUID
	}
	if !g.sysLimit.fetched.IsZero() && time.Since(g.sysLimit.fetched) < sysLimitTTL &&
		(knownService == "" || cnUUID == "" || knownService == cnUUID) {
		value := g.sysLimit.value
		g.sysLimit.mu.Unlock()
		return value
	}
	firstFetch := g.sysLimit.fetched.IsZero()
	g.sysLimit.fetched = time.Now()
	last := g.sysLimit.value
	if !firstFetch {
		g.sysLimit.mu.Unlock()
	} else {
		// The FIRST fetch holds the lock across the query on purpose: it is the single-flight.
		// There is no previous value to serve, so the alternatives are to let every concurrent
		// miss issue its own catalog query (a storm exactly when the CN is coldest), or to hand
		// them an unset cap and admit past a budget nobody has read yet. Waiters block for at
		// most the query timeout below and then read the real value. Every later refresh has a
		// last-known value to serve, which is why that path unlocks first.
		defer g.sysLimit.mu.Unlock()
	}
	if cnUUID == "" {
		return last
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := runSysSql(ctx, cnUUID, catalog.System_Account, "", sysLimitSQL)
	if err != nil {
		logutil.Warnf("index cache governor: reading the sys index cache caps failed: %v", err)
		return last
	}
	defer res.Close()

	value := capsFromVarRows(res)
	if firstFetch {
		g.sysLimit.value = value
	} else {
		g.sysLimit.mu.Lock()
		g.sysLimit.value = value
		g.sysLimit.mu.Unlock()
	}
	return value
}

// refreshMemoizedAccountLimits refreshes the tenant caps that can actually change what is
// resident, and prunes the rest.
//
// The refresh set is derived from RESIDENCY, not from history. acctLimits accumulates an entry
// for every account that has ever loaded an index on this CN and nothing removed them, so
// walking the map refreshed dead tenants forever: on a CN that has served many tenants, with a
// slow catalog after the memo TTL, that is one 10-second call per account, serially, for
// accounts with nothing to enforce. An account holding no bytes has nothing this pass could
// evict, and its memo costs nothing to rebuild at its next miss -- so it is dropped instead.
//
// The whole pass shares ONE deadline. Per-call timeouts bound each read but not their sum, and
// the sum is what a caller waits for.
func (g *VectorIndexGovernor) refreshMemoizedAccountLimits(residents map[uint32]usage) {
	ctx, cancel := context.WithTimeout(context.Background(), capRefreshPassBudget)
	defer cancel()

	// Key AND the value observed with it. The prune below runs after catalog I/O that can take
	// seconds, and an account can cold-load in that window: tenantCacheLimits writes it a fresh
	// memo, which a delete-by-key would then throw away. The account is resident from then on
	// but absent from acctLimits, so no later pass refreshes or applies its cap and a cap
	// reduction waits for its next miss -- indefinitely, if it stays warm.
	type observed struct {
		account uint32
		entry   acctLimitEntry
	}
	var stale []observed
	g.acctLimits.Range(func(key, value any) bool {
		account, ok := key.(uint32)
		if !ok {
			return true
		}
		if _, resident := residents[account]; !resident {
			// Not resident is not the same as gone. An account cold-loading right now has
			// written its memo but has no STATUS_LOADED entry yet, so residency cannot see
			// it -- and neither can a residency snapshot taken before this pass's catalog
			// I/O. A memo written within the TTL means the account is in use, whatever
			// residency says, so only an ALSO-stale memo is prunable.
			if e, ok := value.(acctLimitEntry); ok && !e.fetched.IsZero() &&
				time.Since(e.fetched) >= sysLimitTTL {
				stale = append(stale, observed{account, e})
			}
			return true
		}
		entry, ok := value.(acctLimitEntry)
		if !ok || entry.service == "" || entry.fetched.IsZero() || time.Since(entry.fetched) < sysLimitTTL {
			return true
		}
		if ctx.Err() != nil {
			// Out of budget for this pass. The remaining accounts keep their last known cap
			// and are refreshed on the next tick, which is the same guarantee a failed read
			// already gives them.
			return false
		}
		g.accountCacheLimitWithin(ctx, capRefreshPassBudget, entry.service, account)
		return true
	})
	for _, dead := range stale {
		// Compare-and-delete: a value written since the walk means the account came back, and
		// the memo it wrote is the current one.
		g.acctLimits.CompareAndDelete(dead.account, dead.entry)
	}
}
