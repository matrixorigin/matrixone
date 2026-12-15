// Copyright 2021 - 2024 Matrix Origin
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

package proxy

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/query"
	"github.com/matrixorigin/matrixone/pkg/queryservice/client"
)

const (
	defaultMaxNumTotal       = 1024
	defaultMaxNumPerTenant   = 128
	defaultConnTimeout       = time.Hour * 12
	defaultCacheResetTimeout = 3 * time.Second
	cacheMaintenanceInterval = time.Minute
	minColdReturnHistory     = 64
	// At balanced capacity, remember a cold return through five maintenance
	// ticks (normally five minutes) so spaced reconnects can earn a slot.
	// The bounded history may evict a key sooner under distinct-key churn.
	coldReturnWindow = 5
	// The SQL used to reset connection ID of the reused connection.
	// TODO(volgariver6): how to make this SQL could only be
	// executed by internal request, but not external user?
	setConnectionIDSQL = "/* cloud_nonuser */ SET CONNECTION ID TO %d"
)

// cacheIdentity is the login principal and client address that authenticated a
// cached backend. Tenant/labels still determine the shared capacity bucket.
type cacheIdentity struct {
	tenant   Tenant
	username string
	role     string
	originIP string
}

func cacheIdentityFromClient(client clientInfo) (cacheIdentity, bool) {
	origin := client.originKey()
	if origin == "" {
		return cacheIdentity{}, false
	}
	return cacheIdentity{
		tenant:   client.Tenant,
		username: client.username,
		role:     client.role,
		originIP: origin,
	}, true
}

// serverConnAuth wraps the ServerConn and the identity that authenticated it.
type serverConnAuth struct {
	ServerConn
	closeOnce sync.Once
	queuedAt  uint64
}

// newServerConnAuth creates a new server connection entry.
func newServerConnAuth(sc ServerConn) *serverConnAuth {
	return &serverConnAuth{ServerConn: sc}
}

func (s *serverConnAuth) close() error {
	var err error
	s.closeOnce.Do(func() {
		err = s.ServerConn.Close()
	})
	return err
}

// cacheStore holds the idle FIFO queues for a single tenant and label hash.
type cacheStore struct {
	queues map[cacheProfile][]*serverConnAuth
	size   int
}

func (s *cacheStore) count() int {
	if s == nil {
		return 0
	}
	return s.size
}

func (s *cacheStore) push(profile cacheProfile, sc *serverConnAuth) {
	s.queues[profile] = append(s.queues[profile], sc)
	s.size++
}

func (s *cacheStore) pop(profile cacheProfile) *serverConnAuth {
	queue := s.queues[profile]
	sc := queue[0]
	queue[0] = nil
	if len(queue) == 1 {
		delete(s.queues, profile)
	} else {
		s.queues[profile] = queue[1:]
	}
	s.size--
	return sc
}

// checkout preserves FIFO across negotiated and unprofiled connections while
// considering only queues belonging to the incoming login identity.
func (s *cacheStore) checkout(profile cacheProfile, identity cacheIdentity) *serverConnAuth {
	if s == nil {
		return nil
	}
	profile.identity = identity
	unprofiled := cacheProfile{identity: identity}
	queue, fallback := s.queues[profile], s.queues[unprofiled]
	if len(fallback) > 0 && (len(queue) == 0 || fallback[0].queuedAt < queue[0].queuedAt) {
		return s.pop(unprofiled)
	}
	if len(queue) > 0 {
		return s.pop(profile)
	}
	return nil
}

// cacheDonor identifies the queue to evict from.
type cacheDonor struct {
	key     cacheKey
	profile cacheProfile
	queue   []*serverConnAuth
}

// consider selects the largest eligible profile queue within a bucket.
func (d *cacheDonor) consider(key cacheKey, store *cacheStore, incoming int, singleSlot bool) {
	for other, queue := range store.queues {
		// A move that only swaps the larger queue would be reversed by the
		// next return. A cache (or bucket) with one slot must be able to switch.
		if !other.negotiated || len(queue) <= incoming ||
			(len(queue) == incoming+1 && !singleSlot) {
			continue
		}
		if len(queue) > len(d.queue) ||
			(len(queue) == len(d.queue) && queue[0].queuedAt < d.queue[0].queuedAt) {
			*d = cacheDonor{key: key, profile: other, queue: queue}
		}
	}
}

func (d *cacheDonor) considerOldest(key cacheKey, store *cacheStore) {
	for profile, queue := range store.queues {
		if d.queue == nil || queue[0].queuedAt < d.queue[0].queuedAt {
			*d = cacheDonor{key: key, profile: profile, queue: queue}
		}
	}
}

func (d *cacheDonor) considerOldestExcluding(key cacheKey, store *cacheStore, exclude cacheProfile) {
	for profile, queue := range store.queues {
		if profile == exclude {
			continue
		}
		if d.queue == nil || queue[0].queuedAt < d.queue[0].queuedAt {
			*d = cacheDonor{key: key, profile: profile, queue: queue}
		}
	}
}

// cacheKey is the key used to distinguish connections. Connections with
// same cacheKey is stored in the same bucket.
type cacheKey = LabelHash

type cacheDemandKey struct {
	key     cacheKey
	profile cacheProfile
}

type coldReturn struct {
	epoch  uint8
	recent *list.Element
}

// ConnCache is the interface which managed the server connections.
type ConnCache interface {
	// Push resets and caches a server connection for the authenticated login.
	// Returns if the connection is pushed into the cache.
	Push(ctx context.Context, key cacheKey, sc ServerConn, silentPending bool, client clientInfo) bool
	// Pop returns a cached connection whose identity matches client after
	// revalidating authentication against the current catalog.
	Pop(context.Context, cacheKey, uint32, []byte, []byte, clientInfo) ServerConn
	// Count returns the total number of cached connections. It is
	// mainly for testing.
	Count() int
	// Close closes connection cache instance.
	Close() error
}

// the main cache struct.
type connCache struct {
	ctx    context.Context
	logger *log.MOLogger

	// maxNum is the max number in the cache totally.
	maxNumTotal int
	// maxNum is the max number in the cache for per tenant.
	maxNumPerTenant int

	// the cache store.
	mu struct {
		sync.Mutex
		cache             map[cacheKey]*cacheStore
		allConns          map[ServerConn]*serverConnAuth
		sequence          uint64
		coldReturns       map[cacheDemandKey]coldReturn
		coldReturnEpoch   uint8
		recentColdReturns list.List
		closed            bool
	}
	// Register retirements under mu when detaching entries from allConns.
	// Close seals admission under mu before waiting for them.
	retiringWG sync.WaitGroup
	closeDone  chan struct{}
	// resetSessionFunc is the function used to reset session.
	resetSessionFunc func(context.Context, ServerConn) error
	// connTimeout is the timeout for all connections in cache.
	connTimeout time.Duration
	// moCluster is the cluster service instance.
	moCluster clusterservice.MOCluster
	// queryClient is the client which could send RPC request to
	// query service in cn node.
	queryClient client.QueryClient
	// refreshSessionAuthFunc is a test seam for the production catalog auth
	// freshness check. A non-nil queryClient always uses the CN RPC path.
	refreshSessionAuthFunc func(context.Context, ServerConn, clientInfo, []byte, []byte) ([]byte, error)
	// canReuseCN decides whether a cached connection to the CN may be reused
	// for a fresh client login. If it returns false, the cached connection is
	// discarded before any SET CONNECTION ID or auth work is attempted.
	canReuseCN func(*CNServer, clientInfo) bool
}

// connCacheOption is the option for connCache.
type connCacheOption func(c *connCache)

// withConnTimeout is the option to set connection timeout of connCache.
func withConnTimeout(t time.Duration) connCacheOption {
	return func(c *connCache) {
		c.connTimeout = t
	}
}

// withRefreshSessionAuthFunc exercises the authentication freshness boundary
// in focused cache tests without requiring a full CN query service.
func withRefreshSessionAuthFunc(
	f func(context.Context, ServerConn, clientInfo, []byte, []byte) ([]byte, error),
) connCacheOption {
	return func(c *connCache) {
		c.refreshSessionAuthFunc = f
	}
}

// withResetSessionFunc is the option to set resetSessionFunc of connCache.
func withResetSessionFunc(f func(context.Context, ServerConn) error) connCacheOption {
	return func(c *connCache) {
		c.resetSessionFunc = f
	}
}

// withMaxNumTotal is the option to set maxNumTotal of connCache.
func withMaxNumTotal(n int) connCacheOption {
	return func(c *connCache) {
		c.maxNumTotal = n
	}
}

// withMaxNumPerTenant is the option to set maxNumPerTenant of connCache.
func withMaxNumPerTenant(n int) connCacheOption {
	return func(c *connCache) {
		c.maxNumPerTenant = n
	}
}

// withQueryClient is the option to set query client of connCache.
func withQueryClient(qc client.QueryClient) connCacheOption {
	return func(c *connCache) {
		c.queryClient = qc
	}
}

func withCanReuseCN(f func(*CNServer, clientInfo) bool) connCacheOption {
	return func(c *connCache) {
		c.canReuseCN = f
	}
}

func newConnCache(
	ctx context.Context, sid string, logger *log.MOLogger, opts ...connCacheOption,
) *connCache {
	var mc clusterservice.MOCluster
	v, ok := runtime.ServiceRuntime(sid).GetGlobalVariables(runtime.ClusterService)
	if ok {
		mc = v.(clusterservice.MOCluster)
	}
	cc := &connCache{
		ctx:             ctx,
		logger:          logger,
		maxNumTotal:     defaultMaxNumTotal,
		maxNumPerTenant: defaultMaxNumPerTenant,
		connTimeout:     defaultConnTimeout,
		moCluster:       mc,
		closeDone:       make(chan struct{}),
	}
	// Set the default resetSession function.
	cc.resetSessionFunc = cc.resetSession
	cc.mu.cache = make(map[cacheKey]*cacheStore)
	cc.mu.allConns = make(map[ServerConn]*serverConnAuth)
	cc.mu.coldReturns = make(map[cacheDemandKey]coldReturn)
	for _, opt := range opts {
		opt(cc)
	}
	return cc
}

func (c *connCache) resetSession(ctx context.Context, sc ServerConn) error {
	// Clear the session in frontend.
	req := c.queryClient.NewRequest(query.CmdMethod_ResetSession)
	req.ResetSessionRequest = &query.ResetSessionRequest{
		ConnID: sc.ConnID(),
	}
	addr := getQueryAddress(c.moCluster, sc.RawConn().RemoteAddr().String())
	if addr == "" {
		return moerr.NewInternalErrorf(ctx,
			"failed to get query service address, conn ID: %d", sc.ConnID())
	}
	resp, err := c.queryClient.SendMessage(ctx, addr, req)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		c.logger.Error("failed to send clear session request",
			zap.Uint32("conn ID", sc.ConnID()), zap.Error(err))
		return err
	}
	if resp != nil {
		defer c.queryClient.Release(resp)
	}
	if resp == nil || resp.ResetSessionResponse == nil || !resp.ResetSessionResponse.Success {
		return moerr.NewInternalErrorf(ctx,
			"failed to clear session, conn ID: %d", sc.ConnID())
	}
	return nil
}

type cacheAuthRejectedError struct {
	cause error
}

func (e *cacheAuthRejectedError) Error() string {
	return e.cause.Error()
}

func (e *cacheAuthRejectedError) Unwrap() error {
	return e.cause
}

func isCacheAuthRejected(err error) bool {
	var rejected *cacheAuthRejectedError
	return errors.As(err, &rejected)
}

type cacheRequestRejectedError struct {
	cause error
}

func (e *cacheRequestRejectedError) Error() string {
	return e.cause.Error()
}

func (e *cacheRequestRejectedError) Unwrap() error {
	return e.cause
}

func isCacheRequestRejected(err error) bool {
	var rejected *cacheRequestRejectedError
	return errors.As(err, &rejected)
}

// refreshSessionAuth revalidates a cached backend against the current CN
// catalog. A failed refresh makes this generation unusable and lets the caller
// establish a fresh authenticated backend.
func (c *connCache) refreshSessionAuth(
	ctx context.Context,
	sc ServerConn,
	client clientInfo,
	salt, authResp []byte,
) error {
	if c.refreshSessionAuthFunc != nil {
		_, err := c.refreshSessionAuthFunc(ctx, sc, client, salt, authResp)
		return err
	}
	if c.queryClient == nil {
		return moerr.NewInternalError(ctx, "cached session authentication is unavailable")
	}
	addr := getQueryAddress(c.moCluster, sc.RawConn().RemoteAddr().String())
	if addr == "" {
		return moerr.NewInternalErrorf(ctx,
			"failed to get query service address for cached auth, conn ID: %d", sc.ConnID())
	}
	req := c.queryClient.NewRequest(query.CmdMethod_RefreshSessionAuth)
	req.RefreshSessionAuthRequest = &query.RefreshSessionAuthRequest{
		ConnID:        sc.ConnID(),
		UserInput:     client.authUserInput(),
		Database:      client.database,
		AuthResponse:  append([]byte(nil), authResp...),
		Salt:          append([]byte(nil), salt...),
		ClientAddress: client.clientAddress(),
		Interactive:   client.capability&frontend.CLIENT_INTERACTIVE != 0,
	}
	resp, err := c.queryClient.SendMessage(ctx, addr, req)
	if resp != nil {
		defer c.queryClient.Release(resp)
	}
	if resp != nil && resp.RefreshSessionAuthResponse != nil {
		rejected := resp.RefreshSessionAuthResponse.AuthenticationFailed ||
			resp.RefreshSessionAuthResponse.RequestRejected
		if rejected {
			cause := err
			if cause == nil {
				cause = moerr.NewInternalErrorf(ctx,
					"cached session authentication failed, conn ID: %d", sc.ConnID())
			}
			if resp.RefreshSessionAuthResponse.AuthenticationFailed {
				return &cacheAuthRejectedError{cause: cause}
			}
			return &cacheRequestRejectedError{cause: cause}
		}
	}
	if err != nil {
		return err
	}
	if resp == nil || resp.RefreshSessionAuthResponse == nil || !resp.RefreshSessionAuthResponse.Success {
		return moerr.NewInternalErrorf(ctx,
			"cached session authentication failed, conn ID: %d", sc.ConnID())
	}
	return nil
}

func (c *connCache) canPushLocked(sc ServerConn) bool {
	_, present := c.mu.allConns[sc]
	return !c.mu.closed && !present
}

func (c *connCache) fullLocked(key cacheKey) bool {
	return len(c.mu.allConns) >= c.maxNumTotal || c.mu.cache[key].count() >= c.maxNumPerTenant
}

func (c *connCache) donorLocked(key cacheKey, profile cacheProfile) cacheDonor {
	var donor cacheDonor
	if !profile.negotiated || c.maxNumTotal <= 0 || c.maxNumPerTenant <= 0 {
		return donor
	}
	store := c.mu.cache[key]
	if store != nil {
		donor.consider(key, store, len(store.queues[profile]), c.maxNumPerTenant == 1 || c.maxNumTotal == 1)
		if donor.queue != nil || store.count() >= c.maxNumPerTenant {
			return donor
		}
	}

	// At the global limit, compare bucket totals across all profiles. A
	// transfer must reduce the imbalance unless the cache only has one slot.
	incoming := store.count()
	largest := 0
	for otherKey, otherStore := range c.mu.cache {
		size := otherStore.count()
		if otherKey == key || size < largest || size <= incoming ||
			(size == incoming+1 && c.maxNumTotal != 1) {
			continue
		}
		for otherProfile, queue := range otherStore.queues {
			if size > largest || queue[0].queuedAt < donor.queue[0].queuedAt {
				donor = cacheDonor{key: otherKey, profile: otherProfile, queue: queue}
				largest = size
			}
		}
	}
	return donor
}

func (c *connCache) turnoverDonorLocked(demand cacheDemandKey) cacheDonor {
	var donor cacheDonor
	if !demand.profile.negotiated || c.maxNumTotal <= 0 || c.maxNumPerTenant <= 0 {
		return donor
	}
	store := c.mu.cache[demand.key]
	if _, seen := c.mu.coldReturns[demand]; !seen {
		c.rememberColdReturnLocked(demand)
		return donor
	}
	if store.count() >= c.maxNumPerTenant {
		// Prefer evicting another identity so sustained demand from an
		// identity that already has slots can replace an idle peer. Replacing
		// our own queue head would only reset and churn a FIFO entry.
		donor.considerOldestExcluding(demand.key, store, demand.profile)
		return donor
	}
	// At the global limit, another profile or bucket can donate, but this
	// profile's own entries are not useful victims.
	for key, store := range c.mu.cache {
		if key == demand.key {
			donor.considerOldestExcluding(key, store, demand.profile)
		} else {
			donor.considerOldest(key, store)
		}
	}
	return donor
}

func (c *connCache) rememberColdReturnLocked(demand cacheDemandKey) {
	// Keep the full recent window for newcomers. Hold up to half that many
	// older keys until maintenance so a burst of first returns cannot
	// immediately erase earlier demand. Neither queue owns connections.
	limit := max(minColdReturnHistory, c.maxNumTotal)
	recent := &c.mu.recentColdReturns
	if recent.Len() == limit {
		oldest := recent.Front()
		key := oldest.Value.(cacheDemandKey)
		if len(c.mu.coldReturns)-recent.Len() < limit/2 {
			entry := c.mu.coldReturns[key]
			entry.recent = nil
			c.mu.coldReturns[key] = entry
			recent.Remove(oldest)
		} else {
			c.forgetColdReturnLocked(key)
		}
	}
	c.mu.coldReturns[demand] = coldReturn{
		epoch:  c.mu.coldReturnEpoch,
		recent: recent.PushBack(demand),
	}
}

func (c *connCache) forgetColdReturnLocked(demand cacheDemandKey) {
	if element := c.mu.coldReturns[demand].recent; element != nil {
		c.mu.recentColdReturns.Remove(element)
	}
	delete(c.mu.coldReturns, demand)
}

// admit checks capacity before session reset and rechecks when publishing entry.
func (c *connCache) admit(key cacheKey, profile cacheProfile, sc ServerConn, entry *serverConnAuth) bool {
	c.mu.Lock()
	if !c.canPushLocked(sc) {
		c.mu.Unlock()
		return false
	}
	var working map[string]bool
	cutoff := c.mu.sequence
	if c.fullLocked(key) && c.moCluster != nil && len(c.mu.cache) > 0 {
		c.mu.Unlock()
		working = c.workingCNs(c.ctx)
		c.mu.Lock()
		if !c.canPushLocked(sc) {
			c.mu.Unlock()
			return false
		}
	}

	var retiring []*serverConnAuth
	defer func() { c.unlockAndRetire(retiring) }()
	if c.fullLocked(key) {
		retiring = c.reclaimLocked(key, len(c.mu.allConns) >= c.maxNumTotal, working, cutoff)
	}
	if c.fullLocked(key) {
		donor := c.donorLocked(key, profile)
		if donor.queue == nil {
			donor = c.turnoverDonorLocked(cacheDemandKey{key: key, profile: profile})
		}
		if donor.queue == nil {
			return false
		}
		if entry != nil {
			store := c.mu.cache[donor.key]
			victim := store.pop(donor.profile)
			if store.count() == 0 {
				delete(c.mu.cache, donor.key)
			}
			delete(c.mu.allConns, victim.ServerConn)
			retiring = append(retiring, victim)
		}
	}
	if entry != nil {
		c.enqueueLocked(key, profile, entry)
		c.mu.allConns[sc] = entry
	}
	return true
}

// unlockAndRetire registers the detached entries before releasing mu.
// Closing the backends and releasing the retirement require no cache lock.
func (c *connCache) unlockAndRetire(entries []*serverConnAuth) {
	if len(entries) == 0 {
		c.mu.Unlock()
		return
	}
	c.retiringWG.Add(1)
	c.mu.Unlock()
	defer c.retiringWG.Done()
	for _, entry := range entries {
		c.closeBackend(entry)
	}
}

func (c *connCache) enqueueLocked(key cacheKey, profile cacheProfile, sc *serverConnAuth) {
	store := c.mu.cache[key]
	if store == nil {
		store = &cacheStore{queues: make(map[cacheProfile][]*serverConnAuth)}
		c.mu.cache[key] = store
	}
	c.mu.sequence++
	sc.queuedAt = c.mu.sequence
	store.push(profile, sc)
	c.forgetColdReturnLocked(cacheDemandKey{key: key, profile: profile})
}

func (c *connCache) unusable(sc *serverConnAuth) bool {
	return time.Since(sc.CreateTime()) >= c.connTimeout || serverConnCacheClosed(sc.ServerConn)
}

// Push resets and caches a backend for the authenticated login.
func (c *connCache) Push(
	ctx context.Context, key cacheKey, sc ServerConn, silentPending bool, client clientInfo,
) bool {
	identity, ok := cacheIdentityFromClient(client)
	if !ok {
		return false
	}
	profile := serverConnCacheProfile(sc)
	profile.identity = identity
	if !c.admit(key, profile, sc, nil) {
		return false
	}

	// ResetSession uses a separate RPC and can overtake a silent command.
	// Order it on the original stream and share one return budget with the RPC.
	ctx, cancel := context.WithTimeoutCause(ctx, defaultCacheResetTimeout, moerr.CauseResetSession)
	defer cancel()
	if silentPending {
		ok, err := execStmtWithContext(ctx, sc, internalStmt{cmdType: MySQLCmd(frontend.COM_PING)}, nil)
		if err != nil || !ok || clearServerConnReadDeadline(sc) != nil {
			return false
		}
	}
	if operationContextCause(ctx) != nil {
		return false
	}
	if c.resetSessionFunc != nil {
		if err := c.resetSessionFunc(ctx, sc); err != nil || operationContextCause(ctx) != nil {
			return false
		}
	}

	entry := newServerConnAuth(sc)
	return c.admit(key, profile, sc, entry)
}

// closeCachedConnection terminates a connection without protocol I/O. The
// wrapper's closeOnce lets this race safely with Close, which also owns every
// connection that has been removed from a store but not handed to a caller.
func (c *connCache) closeCachedConnection(sc *serverConnAuth) {
	c.closeBackend(sc)
	c.mu.Lock()
	delete(c.mu.allConns, sc.ServerConn)
	c.mu.Unlock()
}

func (c *connCache) closeBackend(sc *serverConnAuth) {
	if err := sc.close(); err != nil {
		c.logger.Error("failed to close cached server connection",
			zap.Uint32("conn ID", sc.ConnID()),
			zap.Error(err),
		)
	}
}

func (c *connCache) workingCNs(ctx context.Context) map[string]bool {
	if c.moCluster == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, defaultTransferTimeout)
	defer cancel()
	working := make(map[string]bool)
	err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(
		ctx, c.moCluster, clusterservice.NewSelector(), func(cn metadata.CNService) bool {
			working[cn.ServiceID] = canRouteToCN(cn)
			return true
		})
	if err != nil {
		return nil
	}
	return working
}

func (c *connCache) reclaimLocked(key cacheKey, all bool, working map[string]bool, cutoff uint64) []*serverConnAuth {
	if !all {
		return c.reclaimStoreLocked(key, c.mu.cache[key], working, cutoff, nil)
	}
	var stale []*serverConnAuth
	for key, store := range c.mu.cache {
		stale = c.reclaimStoreLocked(key, store, working, cutoff, stale)
	}
	return stale
}

func (c *connCache) reclaimStoreLocked(
	key cacheKey, store *cacheStore, working map[string]bool, cutoff uint64, stale []*serverConnAuth,
) []*serverConnAuth {
	if store == nil {
		return stale
	}
	for profile, queue := range store.queues {
		kept := queue[:0]
		for _, sc := range queue {
			unavailable := false
			// A connection published after discovery started may have used a
			// newer view. Check its local state and leave discovery to a later pass.
			if working != nil && sc.queuedAt <= cutoff {
				cn := sc.GetCNServer()
				unavailable = cn != nil && !working[cn.uuid]
			}
			if c.unusable(sc) || unavailable {
				delete(c.mu.allConns, sc.ServerConn)
				stale = append(stale, sc)
				store.size--
				continue
			}
			kept = append(kept, sc)
		}
		clear(queue[len(kept):])
		if len(kept) == 0 {
			delete(store.queues, profile)
		} else {
			store.queues[profile] = kept
		}
	}
	if store.count() == 0 {
		delete(c.mu.cache, key)
	}
	return stale
}

func (c *connCache) runMaintenance(ctx context.Context) {
	ticker := time.NewTicker(cacheMaintenanceInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.closeDone:
			return
		case <-ticker.C:
			c.reclaimExpired(ctx)
		}
	}
}

func (c *connCache) reclaimExpired(ctx context.Context) {
	c.mu.Lock()
	for demand, entry := range c.mu.coldReturns {
		if c.mu.coldReturnEpoch-entry.epoch >= coldReturnWindow {
			c.forgetColdReturnLocked(demand)
		}
	}
	// Age after the sweep so a return just before a tick gets the full
	// window. Unsigned subtraction above also works across counter wrap.
	c.mu.coldReturnEpoch++
	idle := len(c.mu.cache) > 0
	cutoff := c.mu.sequence
	c.mu.Unlock()
	if !idle {
		return
	}
	working := c.workingCNs(ctx)
	c.mu.Lock()
	if c.mu.closed {
		c.mu.Unlock()
		return
	}
	c.unlockAndRetire(c.reclaimLocked("", true, working, cutoff))
}

// unavailableCN checks just the dequeued backend before waiting for its origin.
func (c *connCache) unavailableCN(ctx context.Context, cn *CNServer) bool {
	if c.moCluster == nil || cn == nil {
		return false
	}
	working := false
	err := clusterservice.GetCNServiceWithoutWorkingStateWithContext(
		ctx, c.moCluster, clusterservice.NewServiceIDSelector(cn.uuid), func(service metadata.CNService) bool {
			working = canRouteToCN(service)
			return false
		})
	return err == nil && !working
}

// Pop returns a cached connection for client after revalidating the login
// against the current CN catalog. Failure closes the unusable candidate and
// falls through to a normal login.
func (c *connCache) Pop(
	ctx context.Context,
	key cacheKey,
	connID uint32,
	salt []byte,
	authResp []byte,
	client clientInfo,
) ServerConn {
	if ctx == nil {
		ctx = context.Background()
	}
	identity, ok := cacheIdentityFromClient(client)
	if !ok {
		return nil
	}
	profile := cacheProfile{shape: cacheProtocolShape(client.capability), negotiated: true}
	if operationContextCause(ctx) != nil {
		return nil
	}
	for {
		if operationContextCause(ctx) != nil {
			return nil
		}
		c.mu.Lock()
		store := c.mu.cache[key]
		sc := store.checkout(profile, identity)
		if store.count() == 0 {
			delete(c.mu.cache, key)
		}
		c.mu.Unlock()
		if sc == nil {
			return nil
		}
		if c.unusable(sc) || c.unavailableCN(ctx, sc.GetCNServer()) {
			c.closeCachedConnection(sc)
			continue
		}
		if err := waitServerConnCacheReuseReady(ctx, sc.ServerConn); err != nil {
			c.closeCachedConnection(sc)
			continue
		}

		// Recheck current routing eligibility before issuing SET CONNECTION ID.
		if c.canReuseCN != nil && !c.canReuseCN(sc.GetCNServer(), client) {
			cnUUID := ""
			if cn := sc.GetCNServer(); cn != nil {
				cnUUID = cn.uuid
			}
			c.logger.Warn("skip cached connection on ineligible cn",
				zap.Uint32("conn ID", sc.ConnID()),
				zap.String("cn", cnUUID),
			)
			c.closeCachedConnection(sc)
			continue
		}

		// The entry could have expired while waiting for its origin to release it.
		if time.Since(sc.CreateTime()) >= c.connTimeout {
			c.closeCachedConnection(sc)
			continue
		}
		if c.refreshSessionAuthFunc == nil && c.queryClient == nil {
			c.closeCachedConnection(sc)
			continue
		}
		// Reauthenticate against the current catalog before mutating the
		// connection ID or handing the backend to the new client.
		if err := c.refreshSessionAuth(ctx, sc.ServerConn, client, salt, authResp); err != nil {
			c.closeCachedConnection(sc)
			if isCacheAuthRejected(err) || isCacheRequestRejected(err) {
				// The credentials or request were rejected against the current
				// catalog. Trying another cached backend cannot succeed and would
				// amplify catalog load while draining the tenant's cache.
				return nil
			}
			continue
		}
		payload, err := checkoutCachedConnection(ctx, sc.ServerConn, connID)
		if err != nil {
			if operationContextCause(ctx) != nil {
				c.logger.Debug("set conn id canceled",
					zap.Uint32("conn ID", sc.ConnID()),
					zap.Error(err),
				)
			} else {
				c.logger.Error("failed to set conn id",
					zap.Uint32("conn ID", sc.ConnID()),
					zap.Error(err),
				)
			}
			c.closeCachedConnection(sc)
			continue
		}
		if payload == nil {
			c.closeCachedConnection(sc)
			continue
		}
		// SET CONNECTION ID is the final protocol read before this cached
		// backend is handed to a new tunnel. IOSession re-arms SessionTimeout
		// for that read, so do not return a connection with a stale absolute
		// deadline that can terminate active traffic later.
		if err := clearServerConnReadDeadline(sc); err != nil {
			c.logger.Error("failed to clear cached backend read deadline",
				zap.Uint32("conn ID", sc.ConnID()),
				zap.Error(err),
			)
			c.closeCachedConnection(sc)
			continue
		}

		// Transfer ownership to the caller. If Close linearized first, it
		// already owns and closes this in-flight connection, so do not return it.
		c.mu.Lock()
		if c.mu.closed {
			c.mu.Unlock()
			return nil
		}
		delete(c.mu.allConns, sc.ServerConn)
		c.mu.Unlock()
		sc.SetConnResponse(payload)
		return sc.ServerConn
	}
}

// Count implements the ConnCache interface.
func (c *connCache) Count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.mu.closed {
		return 0
	}
	return len(c.mu.allConns)
}

// Close implements the ConnCache interface.
func (c *connCache) Close() error {
	c.mu.Lock()
	if c.mu.closed {
		c.mu.Unlock()
		<-c.closeDone
		return nil
	}
	c.mu.closed = true
	conns := c.mu.allConns
	c.mu.cache = nil
	c.mu.allConns = nil
	c.mu.coldReturns = nil
	c.mu.recentColdReturns.Init()
	c.mu.Unlock()
	for _, conn := range conns {
		_ = conn.close()
	}
	c.retiringWG.Wait()
	close(c.closeDone)
	return nil
}
