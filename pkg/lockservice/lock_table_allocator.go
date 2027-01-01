// Copyright 2023-2026 Matrix Origin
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

package lockservice

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	moruntime "github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/txn/clock"
	"go.uber.org/zap"
)

// keepBindGraceFactor tolerates one missed keep-bind interval before reclaiming
// stale binds. This avoids premature invalidation during GC pauses or transient
// network jitter while still bounding how long dead services retain lock tables.
const keepBindGraceFactor = 2

const (
	// Only rebinds blocked by a commit consume a slot, never ordinary GetBind requests.
	maxPendingRebinds       = 256
	getActiveTxnMaxAttempts = 3
	getActiveTxnRetryDelay  = 100 * time.Millisecond
)

// Local cleaner observation, never sent on the wire. An absent owner has no
// endpoint to probe/reset until the periodically refreshed membership view
// contains it. Absence is not, by itself, proof that a newly admitted owner
// has retired; the allocator's bind lifecycle supplies that evidence.
var errActiveTxnOwnerAbsent = moerr.NewInternalErrorNoCtx("active txn owner absent from cluster inventory")

type lockTableAllocator struct {
	service         string
	logger          *log.MOLogger
	stopper         *stopper.Stopper
	rebindSlots     chan struct{}
	keepBindTimeout time.Duration
	clock           clock.Clock
	address         string
	server          Server
	client          Client
	inactiveService sync.Map // lock service id -> inactive time
	// ownerAbsentSince records a cleanup-only absence observation. It never
	// participates in admission; unlike inactiveService, it cannot reject a
	// commit. A positive bind/heartbeat or a resumed owner clears the marker.
	ownerAbsentSince sync.Map // lock service id -> first observed absence time
	inactiveMu       sync.RWMutex
	ctl              sync.Map // lock service id -> *commitCtl
	ctlMu            sync.RWMutex
	allocatorID      string
	closeOnce        sync.Once
	closeErr         error
	// version is the allocator process epoch. It is set once when the
	// allocator is constructed; production code must not mutate it at runtime.
	version uint64
	mu      struct {
		sync.RWMutex
		services   map[string]*serviceBinds
		lockTables map[uint32]map[uint64]pb.LockTable
		// See releaseLockTables.
		nextVersion        uint64
		forgottenDefChange timestamp.Timestamp
		recentRoutes       recentRoutes
		deferredReleases   map[routeKey]pb.LockTable
	}
	// retiredServices is a fail-closed tombstone for service identities whose
	// bind object was removed. A missing bind alone is not evidence that a CN
	// drained safely: it may also mean that keepalive validation lost contact
	// with a live service. Entries belong to exact service instances, never
	// to a UUID shared by successive process incarnations.
	retiredServices map[string]bool
	// A safe tombstone is usable by the instance-bound protocol only for the
	// exact drain attempt that was accepted before the bind was removed.
	retiredDrainAttempts map[string]string
	// Retirements are needed only across a short lost-response retry window.
	// Expiry discards proof; it never turns an unknown instance into a safe one.
	retiredAt map[string]time.Time

	// for test
	options struct {
		getActiveTxnFunc         func(context.Context, string) (bool, [][]byte, error)
		removeDisconnectDuration time.Duration
		// Installed before serving requests; nil outside deterministic tests.
		afterGetBindAdmission func()
	}
}

type AllocatorOption func(*lockTableAllocator)

// NewLockTableAllocator create a memory based lock table allocator.
func NewLockTableAllocator(
	service string,
	address string,
	keepBindTimeout time.Duration,
	cfg morpc.Config,
	publish func(LockTableAllocator),
	opts ...AllocatorOption,
) LockTableAllocator {
	if keepBindTimeout == 0 {
		panic("invalid lock table bind timeout")
	}

	if publish == nil {
		panic("lock table allocator requires an owner")
	}
	rt := moruntime.ServiceRuntime(service)
	if rt == nil {
		rt = moruntime.DefaultRuntime()
	}

	logger := getLogger(service)
	tag := "lockservice.allocator"
	la := &lockTableAllocator{
		service: service,
		address: address,
		logger:  logger.Named(tag),
		stopper: stopper.NewStopper(tag,
			stopper.WithLogger(logger.RawLogger().Named(tag))),
		keepBindTimeout: keepBindTimeout,
		rebindSlots:     make(chan struct{}, maxPendingRebinds),
		clock:           rt.Clock(),
		allocatorID:     uuid.New().String(),
		version:         uint64(time.Now().UnixNano()),
	}
	constructed := false
	defer func() {
		if !constructed {
			_ = la.Close()
		}
	}()
	publish(la)
	rpcClient, err := NewClient(service, cfg)
	if err != nil {
		panic(err)
	}
	la.client = rpcClient
	la.mu.lockTables = make(map[uint32]map[uint64]pb.LockTable)
	la.mu.services = make(map[string]*serviceBinds)
	la.retiredServices = make(map[string]bool)
	la.retiredDrainAttempts = make(map[string]string)
	la.retiredAt = make(map[string]time.Time)

	for _, opt := range opts {
		opt(la)
	}

	if err := la.stopper.RunTask(la.checkInvalidBinds); err != nil {
		panic(err)
	}
	if err := la.stopper.RunTask(la.cleanCommitState); err != nil {
		panic(err)
	}

	la.initServer(cfg)
	logLockAllocatorStartSucc(la.logger, la.version)

	constructed = true
	return la
}

func (l *lockTableAllocator) Get(
	serviceID string,
	group uint32,
	tableID uint64,
	originTableID uint64,
	sharding pb.Sharding) pb.LockTable {
	req := pb.GetBindRequest{ServiceID: serviceID, Group: group, Table: tableID, OriginTable: originTableID, Sharding: sharding}
	binds := l.bindRequester(serviceID)
	for {
		bind, pending := l.registerBind(binds, req)
		if pending == nil {
			return bind
		}
		<-pending
	}
}

func (l *lockTableAllocator) bindRequester(serviceID string) *serviceBinds {
	binds := l.getServiceBinds(serviceID)
	if binds == nil {
		binds = l.registerService(serviceID)
	}
	if binds != nil {
		l.markServicePresent(serviceID)
	}
	return binds
}

func (l *lockTableAllocator) KeepLockTableBind(serviceID string) bool {
	_, active := l.keepLockTableBind(serviceID)
	return active
}

func (l *lockTableAllocator) keepLockTableBind(serviceID string) (*serviceBinds, bool) {
	l.mu.RLock()
	b := l.mu.services[serviceID]
	if b == nil {
		l.mu.RUnlock()
		return nil, false
	}
	active := b.active()
	l.mu.RUnlock()
	if active {
		l.markServicePresent(serviceID)
	}
	return b, active
}

func (l *lockTableAllocator) AddCannotCommit(values []pb.OrphanTxn) [][]byte {
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	return l.addCannotCommitLocked(values)
}

func (l *lockTableAllocator) addCannotCommitLocked(values []pb.OrphanTxn) [][]byte {
	var committing [][]byte
	var clockOffset int64
	if l.clock != nil {
		if offset := l.clock.MaxOffset(); offset > 0 {
			clockOffset = int64(offset)
		}
	}
	for _, v := range values {
		c := l.getCtl(v.Service)
		expiresAt := v.ExpireAtUnixNano
		// TN admits a Commit while now < DeadlineUnixNano + TN.MaxOffset.
		// Extending the CN-supplied persistent fence expiry by TN's own
		// clock offset guarantees the allocator fence strictly outlives TN
		// commit admission even when CN and TN configure different MaxOffset
		// values.
		if v.Persist && expiresAt > 0 && clockOffset > 0 {
			if expiresAt <= math.MaxInt64-clockOffset {
				expiresAt += clockOffset
			} else {
				expiresAt = math.MaxInt64
			}
		}
		for _, txn := range v.Txn {
			state := c.tryCannotCommit(
				util.UnsafeBytesToString(txn),
				commitFence{
					persist:        v.Persist,
					expiresAt:      expiresAt,
					commitSequence: v.CommitSequence,
				},
			)
			if state == committingState {
				committing = append(committing, txn)
			}
		}
	}
	return committing
}

func (l *lockTableAllocator) FinishCommit(serviceID string, txnID []byte, binds []pb.LockTable) {
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()

	value, ok := l.ctl.Load(serviceID)
	if ok {
		c := value.(*commitCtl)
		if !c.finishCommit(util.UnsafeBytesToString(txnID), binds) {
			l.logger.Warn("finish unregistered commit",
				zap.String("serviceID", serviceID),
				zap.Binary("txn", txnID))
		}
	} else {
		l.logger.Warn("finish commit without control state",
			zap.String("serviceID", serviceID),
			zap.Binary("txn", txnID))
	}
}

func (l *lockTableAllocator) AddInvalidService(serviceID string) {
	l.markServiceInactive(serviceID, nil, 0, false)
}

func (l *lockTableAllocator) HasInvalidService(serviceID string) bool {
	_, ok := l.inactiveService.Load(serviceID)
	return ok
}

func (l *lockTableAllocator) markServiceInactive(
	serviceID string,
	ctl *commitCtl,
	expectedEpoch uint64,
	conditional bool,
) bool {
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	if conditional {
		current, ok := l.ctl.Load(serviceID)
		if !ok || current != ctl || expectedEpoch == math.MaxUint64 ||
			ctl.currentRecoveryEpoch() != expectedEpoch {
			return false
		}
	}
	// Repeated failures belong to the same disconnect epoch. Refreshing this
	// timestamp would prevent its retained cannot-commit state from expiring.
	l.inactiveService.LoadOrStore(serviceID, time.Now())
	return true
}

// markServiceInactiveAtGenerationLocked records a retirement fence while the
// allocator mutex is held by the caller. The lock order is l.mu -> ctlMu ->
// inactiveMu, matching Valid's admission path. The controller identity and
// recovery epoch are validation-time evidence: a timeout result captured before
// Resume, controller replacement, or recovery-epoch rollover must not fence the
// resumed incarnation. Keeping the check and fence in the same critical
// section as bind removal prevents a commit from entering after retirement but
// before the inactive marker is visible.
func (l *lockTableAllocator) markServiceInactiveAtGenerationLocked(
	serviceID string,
	expectedCtl *commitCtl,
	expectedRecoveryEpoch uint64,
) bool {
	l.ctlMu.Lock()
	defer l.ctlMu.Unlock()
	current, exists := l.ctl.Load(serviceID)
	if expectedCtl == nil {
		// No controller existed when the timeout was sampled. A controller
		// created while the validation RPC was in flight is newer positive
		// lifecycle evidence; leave the bind for the next timeout sweep.
		if exists {
			return false
		}
	} else if !exists || current != expectedCtl ||
		expectedRecoveryEpoch == math.MaxUint64 ||
		expectedCtl.currentRecoveryEpoch() != expectedRecoveryEpoch {
		return false
	}
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	l.inactiveService.LoadOrStore(serviceID, time.Now())
	return true
}

func (l *lockTableAllocator) markServiceAbsent(serviceID string) {
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	if _, inactive := l.inactiveService.Load(serviceID); inactive {
		return
	}
	l.ownerAbsentSince.LoadOrStore(serviceID, time.Now())
}

func (l *lockTableAllocator) markServicePresent(serviceID string) {
	// Valid is on the commit-admission hot path. Avoid taking the mutex for the
	// common case where no cleanup-only absence marker exists.
	if _, ok := l.ownerAbsentSince.Load(serviceID); !ok {
		return
	}
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	l.ownerAbsentSince.Delete(serviceID)
}

func (l *lockTableAllocator) resumeService(serviceID string) {
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	ctl := l.getCtl(serviceID)
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	ctl.advanceRecoveryEpoch()
	l.inactiveService.Delete(serviceID)
	l.ownerAbsentSince.Delete(serviceID)
}

func (l *lockTableAllocator) Valid(
	serviceID string,
	txnID []byte,
	binds []pb.LockTable,
	commitMetas ...CommitRequestMeta,
) ([]uint64, error) {
	var invalid []uint64
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, b := range binds {
		if !b.Valid {
			panic("BUG")
		}

		current, ok := l.mu.lockTables[b.Group][b.Table]
		if !ok ||
			current.Changed(b) {
			l.logger.Info("table and service bind changed",
				zap.String("current", current.DebugString()),
				zap.String("received", b.DebugString()))
			invalid = append(invalid, b.Table)
		}
	}

	if len(invalid) > 0 {
		return invalid, nil
	}
	// A successful admission is positive lifecycle evidence even when this CN
	// has not sent its first keepalive yet. Clear only the cleanup-only absence
	// marker; an explicit/validated inactive fence remains authoritative below.
	l.markServicePresent(serviceID)

	// Admission and commit registration must be atomic with respect to fencing.
	// Otherwise cleanup can mark the service inactive after this check but
	// before beginCommit, allowing one commit to start after the fence.
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	l.inactiveMu.RLock()
	defer l.inactiveMu.RUnlock()
	if _, ok := l.inactiveService.Load(serviceID); ok {
		l.logger.Info("inactive service",
			zap.String("serviceID", serviceID),
		)
		return nil, moerr.NewCannotCommitOnInvalidCNNoCtx()
	}

	var commitMeta CommitRequestMeta
	if len(commitMetas) > 0 {
		commitMeta = commitMetas[0]
	}
	c := l.getCtl(serviceID)
	state := c.beginCommitWithBinds(util.UnsafeBytesToString(txnID), commitMeta, binds)
	if state == expiredCommitState {
		return nil, moerr.NewTxnNotActiveNoCtx("commit request expired")
	}
	if state == cannotCommitState {
		return nil, moerr.NewCannotCommitOrphanNoCtx()
	}
	return nil, nil
}

func (l *lockTableAllocator) Close() error {
	l.closeOnce.Do(func() {
		l.stopper.Stop()
		var serverErr error
		if l.server != nil {
			serverErr = l.server.Close()
		}
		l.logger.Debug("lock service allocator server closed",
			zap.Error(serverErr))
		var clientErr error
		if l.client != nil {
			clientErr = l.client.Close()
		}
		l.logger.Debug("lock service allocator client closed",
			zap.Error(clientErr))
		l.closeErr = errors.Join(serverErr, clientErr)
	})
	return l.closeErr
}

func (l *lockTableAllocator) GetLatest(groupID uint32, tableID uint64) pb.LockTable {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.mu.lockTables[groupID][tableID]
}

func (l *lockTableAllocator) GetVersion() uint64 {
	return l.version
}

func (l *lockTableAllocator) setRestartService(serviceID string) bool {
	b := l.getServiceBindsWithoutPrefix(serviceID)
	if b == nil {
		l.logger.Error("not found restart lock service",
			zap.String("serviceID", serviceID))
		return false
	}
	logServiceStatus(
		l.logger,
		"set restart lock service",
		serviceID,
		b.getStatus(),
	)
	b.requestRestart()
	return true
}

// beginDrain does not resolve UUID aliases. A successful response proves that
// this allocator observed the exact CN incarnation and recorded this attempt.
func (l *lockTableAllocator) beginDrain(req pb.BeginDrainRequest) pb.BeginDrainResponse {
	resp := pb.BeginDrainResponse{
		ServiceID: req.ServiceID, AttemptID: req.AttemptID,
		AllocatorID: l.allocatorID, AllocatorVersion: l.version,
	}
	if !isExactDrainServiceID(req.ServiceID) || req.AttemptID == "" {
		return resp
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.mu.services[req.ServiceID]
	if b == nil {
		// The first BeginDrain response may have been lost. A completed,
		// exact retirement remains idempotent for its accepted attempt;
		// negative or unknown retirement still requires the pending handshake.
		if l.retiredServices[req.ServiceID] {
			resp.OK = l.retiredDrainAttempts[req.ServiceID] == req.AttemptID
			return resp
		}
		// Negative retirement cannot authorize completion, but must not block
		// the live incarnation from re-handshaking in non-admitting Waiting.
		// Discard only obsolete drain proof, not inactive/commit fences.
		delete(l.retiredServices, req.ServiceID)
		delete(l.retiredDrainAttempts, req.ServiceID)
		delete(l.retiredAt, req.ServiceID)
		// A CN that has never requested GetBind has no allocator bind yet.
		// Create a pending, non-admitting bind, but do not accept the drain
		// until this exact instance acknowledges this allocator epoch in a
		// heartbeat. It may already be draining against a lost allocator.
		b = newServiceBinds(req.ServiceID,
			l.logger.With(zap.String("lockservice", req.ServiceID)), l.logger)
		b.drainAttemptID = req.AttemptID
		b.drainAwaitingHeartbeat = true
		b.status = pb.Status_ServiceLockWaiting
		l.mu.services[req.ServiceID] = b
		return resp
	}
	b.Lock()
	defer b.Unlock()
	if b.drainAttemptID != "" {
		// The normal drain disables new binds before publishing completion.
		// It must not revoke the already accepted attempt on an RPC retry.
		resp.OK = !b.drainAwaitingHeartbeat && b.drainAttemptID == req.AttemptID
		return resp
	}
	if b.disabled {
		return resp
	}
	// A legacy drain already in progress has no attempt proof. It cannot
	// be adopted by the v2 protocol after the fact.
	if b.status != pb.Status_ServiceLockEnable {
		return resp
	}
	b.drainAttemptID = req.AttemptID
	logStatusChange(b.skipLogger, b.status, pb.Status_ServiceLockWaiting)
	b.status = pb.Status_ServiceLockWaiting
	resp.OK = true
	return resp
}

func (l *lockTableAllocator) queryDrain(req pb.QueryDrainRequest) pb.QueryDrainResponse {
	resp := pb.QueryDrainResponse{
		ServiceID: req.ServiceID, AttemptID: req.AttemptID,
		AllocatorID: l.allocatorID, AllocatorVersion: l.version,
	}
	if !isExactDrainServiceID(req.ServiceID) || req.AttemptID == "" ||
		req.AllocatorID != l.allocatorID || req.AllocatorVersion != l.version {
		return resp
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if b := l.mu.services[req.ServiceID]; b != nil {
		b.RLock()
		// A normal ServiceUnLockSucc heartbeat disables the bind before it
		// advances to CanRestart. The terminal phase and accepted attempt,
		// not the disabled flag, are the safety proof for this live bind.
		resp.Safe = !b.drainAwaitingHeartbeat && b.drainAttemptID == req.AttemptID &&
			b.status == pb.Status_ServiceCanRestart
		b.RUnlock()
		return resp
	}
	resp.Safe = l.retiredServices[req.ServiceID] &&
		l.retiredDrainAttempts[req.ServiceID] == req.AttemptID
	return resp
}

func isExactDrainServiceID(id string) bool {
	if len(id) <= 19 {
		return false
	}
	version, err := strconv.ParseInt(id[:19], 10, 64)
	return err == nil && version > 0
}

func (l *lockTableAllocator) remainTxnInService(serviceID string) int32 {
	b := l.getServiceBindsWithoutPrefix(serviceID)
	if b == nil {
		l.logger.Error("not found restart lock service",
			zap.String("serviceID", serviceID))
		return 0
	}
	txnIDs := b.getTxnIds()
	l.logger.Error("remain txn in restart service",
		bytesArrayField("txnIDs", txnIDs),
		zap.String("serviceID", serviceID),
		zap.String("status", b.getStatus().String()))

	c := len(txnIDs)
	if c == 0 {
		b := l.getServiceBindsWithoutPrefix(serviceID)
		if b == nil ||
			!b.isStatus(pb.Status_ServiceCanRestart) {
			// -1 means can not get right remain txn in restart lock service
			c = -1
			l.logger.Error("can not get right remain txn in restart lock service",
				zap.String("serviceID", serviceID),
				zap.String("status", b.getStatus().String()))
		}

	}
	return int32(c)
}

func (l *lockTableAllocator) validLockTable(group uint32, table uint64) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	t, ok := l.mu.lockTables[group][table]
	if !ok {
		return false
	}
	return t.Valid
}

func (l *lockTableAllocator) canRestartService(serviceID string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	b := l.findRestartServiceLocked(serviceID)
	if b == nil {
		for id := range l.mu.services {
			if serviceID == getUUIDFromServiceIdentifier(id) {
				// An ambiguous live alias is never resolved by a historical
				// tombstone, including one from a legacy unprefixed instance.
				return false
			}
		}
		// Retirement evidence belongs to the exact service instance only.
		// A UUID alias must never inherit another incarnation's evidence.
		safe, known := l.retiredServices[serviceID]
		if !known {
			// A missing bind does not prove that the allocator never had a
			// dependency; it can also mean that state observation was lost.  The
			// caller must obtain an explicit safe-retirement record instead of
			// treating one lookup miss as permission to restart.
			l.logger.Warn("restart lock service state is unknown",
				zap.String("serviceID", serviceID))
			return false
		}
		return safe
	}
	logServiceStatus(
		l.logger,
		"can restart lock service",
		serviceID,
		b.getStatus(),
	)
	return b.isStatus(pb.Status_ServiceCanRestart)
}

func (l *lockTableAllocator) disableTableBinds(b *serviceBinds) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b.Lock()
	defer b.Unlock()
	l.disableTableBindsLocked(b, b.status == pb.Status_ServiceCanRestart)
}

func (l *lockTableAllocator) disableTableBindsLocked(
	b *serviceBinds,
	safeRetirement bool,
) {
	if l.mu.services[b.serviceID] != b {
		return
	}
	serviceID := b.serviceID
	if l.retiredServices == nil {
		l.retiredServices = make(map[string]bool)
	}
	if l.retiredDrainAttempts == nil {
		l.retiredDrainAttempts = make(map[string]string)
	}
	if l.retiredAt == nil {
		l.retiredAt = make(map[string]time.Time)
	}
	// An unsafe retirement must dominate an older positive tombstone.  A
	// missing bind after a failed/ambiguous validation is never proof of safe
	// restart, even if a previous incarnation drained successfully.
	if previous, ok := l.retiredServices[serviceID]; !ok || previous {
		l.retiredServices[serviceID] = safeRetirement
	}
	if safeRetirement && l.retiredServices[serviceID] && b.drainAttemptID != "" {
		l.retiredDrainAttempts[serviceID] = b.drainAttemptID
	} else {
		delete(l.retiredDrainAttempts, serviceID)
	}
	l.retiredAt[serviceID] = time.Now()
	// we can't just delete the LockTable's effectiveness binding directly, we
	// need to keep the binding version.
	for g, tables := range b.groupTables {
		for table := range tables {
			if old, ok := l.mu.lockTables[g][table]; ok &&
				old.ServiceID == b.serviceID {
				old.Valid = false
				l.mu.lockTables[g][table] = old
			}
		}
	}

	// service need deleted, because this service may never restart
	delete(l.mu.services, b.serviceID)
	l.logger.Info("service removed",
		zap.String("service", b.serviceID))
}

// disableTableBindsAtGeneration commits validation evidence only if it still
// describes the serviceBinds object, keepalive generation, and controller
// recovery incarnation sampled by getTimeoutBinds. A successful keepalive,
// Resume, or controller replacement after that snapshot is newer positive
// evidence and must win over the stale validation result.
func (l *lockTableAllocator) disableTableBindsAtGeneration(
	b *serviceBinds,
	keepaliveGeneration uint64,
	expectedCtl *commitCtl,
	expectedRecoveryEpoch uint64,
) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.mu.services[b.serviceID] != b {
		return false
	}
	b.Lock()
	defer b.Unlock()
	if b.keepaliveGeneration != keepaliveGeneration {
		return false
	}
	// Validation has now confirmed that this exact allocator bind retired.
	// Establish the service-level fence before deleting the bind, including for
	// generation zero: a bind can be handed out before its first keepalive and
	// its owner may already have admitted a transaction without a table list.
	if !l.markServiceInactiveAtGenerationLocked(
		b.serviceID,
		expectedCtl,
		expectedRecoveryEpoch,
	) {
		return false
	}
	b.disableLocked()
	l.disableTableBindsLocked(b, b.status == pb.Status_ServiceCanRestart)
	return true
}

func (l *lockTableAllocator) disableTableBindsWithoutDelete(b *serviceBinds) {
	l.mu.Lock()
	defer l.mu.Unlock()
	// we can't just delete the LockTable's effectiveness binding directly, we
	// need to keep the binding version.
	for g, tables := range b.groupTables {
		for table := range tables {
			if old, ok := l.mu.lockTables[g][table]; ok &&
				old.ServiceID == b.serviceID {
				old.Valid = false
				l.mu.lockTables[g][table] = old
			}
		}
	}
}

func (l *lockTableAllocator) disableGroupTables(groupTables []pb.LockTable, b *serviceBinds) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b.Lock()
	defer b.Unlock()
	for _, t := range groupTables {
		if old, ok := l.mu.lockTables[t.Group][t.Table]; ok &&
			old.ServiceID == b.serviceID {
			old.Valid = false
			l.mu.lockTables[t.Group][t.Table] = old
			deleteFromGroup(b.groupTables, t)
		}
	}
	if len(groupTables) > 0 {
		logBindsMove(l.logger, groupTables)
	}
}

func (l *lockTableAllocator) getServiceBinds(serviceID string) *serviceBinds {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.mu.services[serviceID]
}

func (l *lockTableAllocator) getServiceBindsWithoutPrefix(serviceID string) *serviceBinds {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.findRestartServiceLocked(serviceID)
}

func (l *lockTableAllocator) findRestartServiceLocked(serviceID string) *serviceBinds {
	if exact := l.mu.services[serviceID]; exact != nil {
		return exact
	}
	var match *serviceBinds
	for k, v := range l.mu.services {
		id := getUUIDFromServiceIdentifier(k)
		if serviceID == id {
			if match != nil {
				return nil
			}
			match = v
		}
	}
	return match
}

type timedOutServiceBinds struct {
	binds               *serviceBinds
	keepaliveGeneration uint64
	ctl                 *commitCtl
	recoveryEpoch       uint64
}

func (l *lockTableAllocator) getTimeoutBinds(now time.Time) []timedOutServiceBinds {
	l.mu.RLock()
	defer l.mu.RUnlock()
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()

	var values []timedOutServiceBinds
	for _, b := range l.mu.services {
		if generation, ok := b.timeoutSnapshot(
			now,
			l.keepBindTimeout*keepBindGraceFactor,
		); ok {
			var ctl *commitCtl
			var recoveryEpoch uint64
			if value, exists := l.ctl.Load(b.serviceID); exists {
				ctl = value.(*commitCtl)
				recoveryEpoch = ctl.currentRecoveryEpoch()
			}
			values = append(values, timedOutServiceBinds{
				binds:               b,
				keepaliveGeneration: generation,
				ctl:                 ctl,
				recoveryEpoch:       recoveryEpoch,
			})
		}
	}
	return values
}

func (l *lockTableAllocator) registerService(
	serviceID string,
) *serviceBinds {
	l.mu.Lock()
	defer l.mu.Unlock()
	// A completed drain is an irreversible promise to the caller. A late
	// GetBind for that same incarnation must not resurrect it after QueryDrain
	// has returned safe. Unsafe timeout retirement can still recover normally.
	if l.retiredServices[serviceID] {
		return nil
	}

	b, ok := l.mu.services[serviceID]
	if ok {
		delete(l.retiredServices, serviceID)
		delete(l.retiredDrainAttempts, serviceID)
		delete(l.retiredAt, serviceID)
		return b
	}
	delete(l.retiredServices, serviceID)
	delete(l.retiredDrainAttempts, serviceID)
	delete(l.retiredAt, serviceID)
	b = newServiceBinds(
		serviceID,
		l.logger.With(zap.String("lockservice", serviceID)),
		l.logger,
	)
	l.mu.services[serviceID] = b
	return b
}

// registerBind returns a completion signal only when reassignment must wait.
// Retry with the original requester so that retirement during the wait wins.
func (l *lockTableAllocator) registerBind(binds *serviceBinds, req pb.GetBindRequest) (pb.LockTable, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if binds == nil || l.mu.services[binds.serviceID] != binds ||
		!binds.isStatus(pb.Status_ServiceLockEnable) {
		return pb.LockTable{}, nil
	}
	if old, ok := l.mu.lockTables[req.Group][req.Table]; ok {
		bind, pending := l.tryRebindLocked(binds, req.Group, old, req.Table)
		if pending == nil && bind.Valid {
			if bind.ServiceID == binds.serviceID {
				// The owner uses the table again.
				delete(l.mu.deferredReleases, routeKey{bind.Group, bind.Table})
			} else {
				l.mu.recentRoutes.add(bind, time.Now())
			}
		}
		return bind, pending
	}
	return l.createBindLocked(binds, req.Group, req.Table, req.OriginTable, req.Sharding), nil
}

// The committing CN may differ from the owner. Valid holds l.mu through
// registration, so no admission can slip between this scan and publication.
func (l *lockTableAllocator) waitForBindCommit(bind pb.LockTable) <-chan struct{} {
	var pending <-chan struct{}
	l.ctl.Range(func(_, value any) bool {
		pending = value.(*commitCtl).waitForBind(bind)
		return pending == nil
	})
	return pending
}

// parseServiceID parses a serviceID into timestamp and uuid parts
// serviceID format: timestamp(19 digits) + uuid
func parseServiceID(serviceID string) (int64, string) {
	if len(serviceID) <= 19 { // timestamp is 19 digits
		return 0, ""
	}
	timestamp, _ := strconv.ParseInt(serviceID[:19], 10, 64)
	return timestamp, serviceID[19:]
}

func (l *lockTableAllocator) tryRebindLocked(
	binds *serviceBinds,
	group uint32,
	old pb.LockTable,
	tableID uint64) (pb.LockTable, <-chan struct{}) {
	if old.Valid {
		oldTimestamp, oldUUID := parseServiceID(old.ServiceID)
		newTimestamp, newUUID := parseServiceID(binds.serviceID)
		if oldUUID != newUUID || newTimestamp <= oldTimestamp {
			return old, nil
		}
	}
	if pending := l.waitForBindCommit(old); pending != nil {
		return pb.LockTable{}, pending
	}
	if !binds.bind(group, tableID) {
		old.Valid = false
		return old, nil
	}

	old.ServiceID = binds.serviceID
	if old.AllocatorID == "" {
		old.AllocatorID = l.allocatorID
	}
	old.Version++
	old.Valid = true
	l.getLockTablesLocked(group)[tableID] = old

	l.logger.Info("bind changed",
		zap.Uint64("table", tableID),
		zap.Uint64("version", old.Version),
		zap.String("service", binds.serviceID))
	return old, nil
}

func (l *lockTableAllocator) createBindLocked(
	binds *serviceBinds,
	group uint32,
	tableID uint64,
	originTableID uint64,
	sharding pb.Sharding) pb.LockTable {
	// current service is invalid
	if !binds.bind(group, tableID) {
		return pb.LockTable{}
	}

	if originTableID == 0 {
		if sharding == pb.Sharding_ByRow {
			panic("invalid sharding origin table id")
		}
		originTableID = tableID
	}

	// create new table and service bind
	b := pb.LockTable{
		Table:       tableID,
		OriginTable: originTableID,
		ServiceID:   binds.serviceID,
		Version:     max(l.version, l.mu.nextVersion),
		Valid:       true,
		Sharding:    sharding,
		Group:       group,
		AllocatorID: l.allocatorID,
	}
	l.getLockTablesLocked(group)[tableID] = b
	l.logger.Info("bind created",
		zap.Uint64("table", tableID),
		zap.String("service", binds.serviceID))
	return b
}

func (l *lockTableAllocator) checkInvalidBinds(ctx context.Context) {
	timer := time.NewTimer(l.keepBindTimeout)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			l.logger.Debug("check lock service invalid task stopped")
			return
		case <-timer.C:
			l.releaseDeferred(time.Now())
			timeoutBinds := l.getTimeoutBinds(time.Now())
			if len(timeoutBinds) > 0 {
				l.logger.Info("get timeout services",
					zap.Duration("timeout", l.keepBindTimeout),
					zap.Int("count", len(timeoutBinds)))
			}
			if !l.validateTimeoutBinds(ctx, timeoutBinds) {
				return
			}
			timer.Reset(l.keepBindTimeout)
		}
	}
}

func (l *lockTableAllocator) validateTimeoutBinds(
	ctx context.Context,
	timeoutBinds []timedOutServiceBinds,
) bool {
	for _, timeoutBind := range timeoutBinds {
		if ctx.Err() != nil {
			return false
		}
		b := timeoutBind.binds
		valid, err := validateServiceWithContext(
			ctx,
			l.keepBindTimeout,
			b.getServiceID(),
			l.client,
			l.logger,
		)
		// Re-check immediately after the RPC because cancellation can race a
		// stale negative response. Once shutdown is observable here, stop the
		// batch without mutating this or any later bind.
		if ctx.Err() != nil {
			return false
		}
		if err != nil && isRetryError(err) {
			continue
		}
		if !valid {
			l.disableTableBindsAtGeneration(
				b,
				timeoutBind.keepaliveGeneration,
				timeoutBind.ctl,
				timeoutBind.recoveryEpoch,
			)
		}
	}
	return true
}

func (l *lockTableAllocator) getActiveTxn(parent context.Context, sid string) (bool, [][]byte, error) {
	ctx, cancel := context.WithTimeoutCause(parent, defaultRPCTimeout, moerr.CauseCleanCommitState)
	defer cancel()
	if checker, ok := l.client.(interface {
		activeTxnOwnerPresent(context.Context, string) (bool, error)
	}); ok {
		present, err := checker.activeTxnOwnerPresent(ctx, sid)
		if err != nil {
			return false, nil, err
		}
		if !present {
			return false, nil, errActiveTxnOwnerAbsent
		}
	}
	req := acquireRequest()
	defer releaseRequest(req)
	req.Method = pb.Method_GetActiveTxn
	req.GetActiveTxn.ServiceID = sid
	resp, err := l.client.Send(ctx, req)
	if err != nil {
		return false, nil, moerr.AttachCause(ctx, err)
	}
	defer releaseResponse(resp)
	if !resp.GetActiveTxn.Valid {
		return false, nil, nil
	}
	return true, resp.GetActiveTxn.Txn, nil
}

func (l *lockTableAllocator) cleanCommitState(ctx context.Context) {
	defer l.logger.InfoAction("clean cannot commit task")()

	timer := time.NewTimer(l.keepBindTimeout * 2)
	defer timer.Stop()

	getActiveTxnFunc := l.options.getActiveTxnFunc
	if getActiveTxnFunc == nil {
		getActiveTxnFunc = l.getActiveTxn
	}

	removeDisconnectDuration := l.options.removeDisconnectDuration
	if removeDisconnectDuration == 0 {
		removeDisconnectDuration = time.Hour * 24
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			l.logger.Info("clean commit state")
			l.cleanCommitStateOnce(ctx, getActiveTxnFunc, removeDisconnectDuration)

			timer.Reset(l.keepBindTimeout * 2)
		}
	}
}

func (l *lockTableAllocator) cleanCommitStateOnce(
	ctx context.Context,
	getActiveTxnFunc func(context.Context, string) (bool, [][]byte, error),
	removeDisconnectDuration time.Duration,
) {
	if ctx.Err() != nil {
		return
	}
	l.cleanRetiredServices(time.Now(), removeDisconnectDuration)
	snapshots := make(map[string]commitCleanupSnapshot)
	activeTxnMap := make(map[string]map[string]struct{})

	l.ctlMu.RLock()
	l.inactiveMu.RLock()
	l.ctl.Range(func(key, value any) bool {
		ctl := value.(*commitCtl)
		ctl.mu.Lock()
		snapshots[key.(string)] = commitCleanupSnapshot{
			ctl: ctl, generation: ctl.generation, recoveryEpoch: ctl.recoveryEpoch,
			hasRejected: len(ctl.rejected) > 0,
		}
		ctl.mu.Unlock()
		return true
	})
	l.inactiveService.Range(func(key, value any) bool {
		sid := key.(string)
		snapshot := snapshots[sid]
		snapshot.inactiveAt = value.(time.Time)
		snapshots[sid] = snapshot
		return true
	})
	l.ownerAbsentSince.Range(func(key, value any) bool {
		sid := key.(string)
		snapshot := snapshots[sid]
		snapshot.ownerAbsentAt = value.(time.Time)
		snapshots[sid] = snapshot
		return true
	})
	l.inactiveMu.RUnlock()
	l.ctlMu.RUnlock()

	for sid, snapshot := range snapshots {
		if ctx.Err() != nil {
			return
		}
		if snapshot.hasRejected {
			// Probe only controllers that have orphan tombstones. Controllers
			// without rejected state still reach applyCommitCleanup below.
			resetSucceeded := false
			resetUnsupported := false
			for attempt := 1; attempt <= getActiveTxnMaxAttempts; attempt++ {
				valid, actives, err := getActiveTxnFunc(ctx, sid)
				if err == nil {
					if !valid {
						// A recovery endpoint can have been reassigned to another CN
						// after a later hot recreate. That CN legitimately replies
						// Valid=false for this incarnation, but the response came from
						// the wrong process. Only treat a negative response as
						// authoritative after an authoritative endpoint refresh has
						// actually succeeded in this sweep.
						if !resetSucceeded {
							if !resetUnsupported && attempt < getActiveTxnMaxAttempts {
								switch l.resetActiveTxnBackend(ctx, sid) {
								case backendResetSucceeded:
									resetSucceeded = true
									continue
								case backendResetUnsupported:
									resetUnsupported = true
								}
							}
							// Reset failure, unsupported reset, or an unconfirmed final
							// negative response leaves the observation tied to a
							// potentially stale endpoint. Preserve unknown state instead
							// of deleting cannot-commit tombstones.
							break
						}
						activeTxnMap[sid] = nil
						l.markServicePresent(sid)
					} else {
						m := make(map[string]struct{}, len(actives))
						for _, txn := range actives {
							m[util.UnsafeBytesToString(txn)] = struct{}{}
						}
						activeTxnMap[sid] = m
						l.markServicePresent(sid)
					}
					break
				}

				// The parent was cancelled while the RPC was in flight. Shutdown must
				// not reset connections or change admission state based on an
				// incomplete observation.
				if ctx.Err() != nil {
					return
				}
				if errors.Is(err, errActiveTxnOwnerAbsent) {
					// Membership absence is an unknown observation. It may be the
					// startup gap between allocator admission and HAKeeper's first
					// inventory publication, so it must not create an inactive fence.
					l.markServiceAbsent(sid)
					// A confirmed bind retirement records the fence atomically in
					// disableTableBindsAtGeneration; existing markers remain intact.
					// Membership is checked again next sweep. Do not retry/reset an
					// endpoint that does not exist, or emit the same error each sweep.
					break
				}

				if !morpc.IsConnectionError(err) {
					// The service state is unknown. Leave both the admission state and
					// cannot-commit tombstones unchanged and retry on the next cycle.
					l.logger.Error("check active txn state failed",
						zap.String("serviceID", sid),
						zap.String("errorType", lockserviceRemoteRPCErrorType(err)),
						zap.Error(err))
					break
				}
				// Classify and reset after getActiveTxnFunc returns. The production
				// getter attaches its context cause, and some MORPC failures are only
				// recognizable through that wrapped error. Resetting inside the getter
				// can therefore miss exactly the BackendClosed path we are recovering.
				if !resetSucceeded && !resetUnsupported {
					switch l.resetActiveTxnBackend(ctx, sid) {
					case backendResetSucceeded:
						resetSucceeded = true
					case backendResetUnsupported:
						resetUnsupported = true
					}
				}

				l.logger.Error("get active txn failed",
					zap.String("serviceID", sid),
					zap.Int("attempt", attempt),
					zap.String("errorType", lockserviceRemoteRPCErrorType(err)),
					zap.Error(err))
				if attempt == getActiveTxnMaxAttempts {
					l.markServiceAbsent(sid)
					continue
				}

				timer := time.NewTimer(getActiveTxnRetryDelay)
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						<-timer.C
					}
					return
				case <-timer.C:
				}
			}
		}
	}

	if ctx.Err() != nil {
		return
	}
	l.ctlMu.Lock()
	for sid, snapshot := range snapshots {
		activeTxns, known := activeTxnMap[sid]
		l.applyCommitCleanup(sid, snapshot, activeTxns, known, removeDisconnectDuration)
	}
	l.ctlMu.Unlock()
}

func (l *lockTableAllocator) cleanRetiredServices(now time.Time, retention time.Duration) {
	if retention <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for serviceID, retiredAt := range l.retiredAt {
		if now.Sub(retiredAt) < retention {
			continue
		}
		delete(l.retiredAt, serviceID)
		delete(l.retiredServices, serviceID)
		delete(l.retiredDrainAttempts, serviceID)
	}
}

type commitCleanupSnapshot struct {
	ctl           *commitCtl
	generation    uint64
	recoveryEpoch uint64
	hasRejected   bool
	inactiveAt    time.Time
	ownerAbsentAt time.Time
}

// applyCommitCleanup requires ctlMu exclusively. Expiry and state cleanup are
// one transition with respect to Resume and fresh disconnects; a service-level
// "expired" flag carried across an RPC cannot authorize deleting a new epoch.
func (l *lockTableAllocator) applyCommitCleanup(
	sid string,
	snapshot commitCleanupSnapshot,
	activeTxns map[string]struct{},
	known bool,
	retention time.Duration,
) {
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	current, exists := l.ctl.Load(sid)
	if (exists && current != snapshot.ctl) || (!exists && snapshot.ctl != nil) {
		return
	}
	c := snapshot.ctl
	if c != nil && (snapshot.recoveryEpoch == math.MaxUint64 ||
		c.currentRecoveryEpoch() != snapshot.recoveryEpoch) {
		return
	}
	inactive, isInactive := l.inactiveService.Load(sid)
	// An inactive marker created after the snapshot is a new fence. Even a
	// successful old RPC must not remove its cannot-commit tombstones.
	if isInactive && inactive.(time.Time) != snapshot.inactiveAt {
		return
	}
	ownerAbsent, isOwnerAbsent := l.ownerAbsentSince.Load(sid)
	// An absent-observation marker created after the snapshot is a newer
	// lifecycle observation. Do not let an older RPC result reap its state.
	if isOwnerAbsent && ownerAbsent.(time.Time) != snapshot.ownerAbsentAt {
		return
	}
	// A disconnect fence and a cleanup-only absence marker each retain state for
	// their own lifetime. Expiry is safe only after every marker currently
	// protecting this controller has expired.
	inactiveExpired := !isInactive || time.Since(snapshot.inactiveAt) > retention
	ownerAbsentExpired := !isOwnerAbsent || time.Since(snapshot.ownerAbsentAt) > retention
	expired := (isInactive || isOwnerAbsent) && inactiveExpired && ownerAbsentExpired
	if c != nil {
		// In-flight commits and persistent unknown-commit fences retain their
		// independent lifetime protections in clean, even after disconnect expiry.
		c.clean(activeTxns, !known && !expired, snapshot.generation, l.logger)
		if c.empty() {
			l.ctl.CompareAndDelete(sid, c)
		}
	}
	if expired {
		l.inactiveService.Delete(sid)
		l.ownerAbsentSince.Delete(sid)
		l.logger.Info("remove inactive service", zap.String("serviceID", sid))
	}
}

type backendResetResult uint8

const (
	backendResetUnsupported backendResetResult = iota
	backendResetSucceeded
	backendResetFailed
)

func (l *lockTableAllocator) resetActiveTxnBackend(
	ctx context.Context,
	serviceID string,
) backendResetResult {
	resetter, ok := l.client.(interface {
		ResetBackend(context.Context, string) error
	})
	if !ok {
		return backendResetUnsupported
	}
	if err := resetter.ResetBackend(ctx, serviceID); err != nil {
		l.logger.Error("reset active-txn backend failed",
			zap.String("serviceID", serviceID),
			zap.Error(err))
		return backendResetFailed
	}
	return backendResetSucceeded
}

// serviceBinds an instance of serviceBinds, recording the bindings of a lockservice
// and the locktable it manages
type serviceBinds struct {
	sync.RWMutex
	logger            *log.MOLogger
	skipLogger        *log.MOLogger
	serviceID         string
	groupTables       map[uint32]map[uint64]struct{}
	lastKeepaliveTime time.Time
	// keepaliveGeneration orders positive liveness evidence against an
	// asynchronous validation that may later try to disable this service.
	keepaliveGeneration    uint64
	disabled               bool
	status                 pb.Status
	drainAttemptID         string
	drainAwaitingHeartbeat bool
	txnIDs                 [][]byte
}

func newServiceBinds(
	serviceID string,
	logger *log.MOLogger,
	skipLogger *log.MOLogger,
) *serviceBinds {
	return &serviceBinds{
		serviceID:         serviceID,
		logger:            logger,
		skipLogger:        skipLogger,
		groupTables:       make(map[uint32]map[uint64]struct{}),
		lastKeepaliveTime: time.Now(),
	}
}

func (b *serviceBinds) getTxnIds() [][]byte {
	b.RLock()
	defer b.RUnlock()
	return b.txnIDs
}

func (b *serviceBinds) setTxnIds(txnIDs [][]byte) {
	b.Lock()
	defer b.Unlock()
	b.txnIDs = txnIDs
}

func (b *serviceBinds) isStatus(status pb.Status) bool {
	b.RLock()
	defer b.RUnlock()
	return b.status == status
}

func (b *serviceBinds) getStatus() pb.Status {
	b.RLock()
	defer b.RUnlock()
	return b.status
}

func (b *serviceBinds) setStatus(status pb.Status) {
	b.Lock()
	defer b.Unlock()
	// Drain phases are monotonic for this bind object. A delayed heartbeat
	// from the same instance cannot undo an already observed completion.
	if status < b.status || status > pb.Status_ServiceCanRestart {
		return
	}
	logStatusChange(b.skipLogger, b.status, status)
	b.status = status
}

// requestRestart is idempotent. A duplicate drain request must not move a
// service that has already proved safe back to Waiting and thereby create a
// state regression during a reconcile retry.
func (b *serviceBinds) requestRestart() {
	b.Lock()
	defer b.Unlock()
	if b.status != pb.Status_ServiceLockEnable {
		return
	}
	logStatusChange(b.skipLogger, b.status, pb.Status_ServiceLockWaiting)
	b.status = pb.Status_ServiceLockWaiting
}

func (b *serviceBinds) active() bool {
	b.Lock()
	defer b.Unlock()
	if b.disabled {
		return false
	}
	b.lastKeepaliveTime = time.Now()
	b.keepaliveGeneration++
	b.logger.Debug("lock service binds active")
	return true
}

func (b *serviceBinds) confirmPendingDrainHeartbeat(
	req pb.KeepLockTableBindRequest,
	allocatorID string,
	allocatorVersion uint64,
) bool {
	b.Lock()
	defer b.Unlock()
	if !b.drainAwaitingHeartbeat {
		return true
	}
	// A heartbeat sent before the CN observed this allocator may carry an
	// old terminal drain phase. Require the live CN to echo this epoch;
	// unlike an Enable-only handshake, this also lets a CN already in
	// Waiting or a later phase finish without reopening lock admission.
	if allocatorID == "" || allocatorVersion == 0 ||
		req.ObservedAllocatorID != allocatorID ||
		req.ObservedAllocatorVersion != allocatorVersion ||
		req.Status < pb.Status_ServiceLockEnable ||
		req.Status > pb.Status_ServiceCanRestart {
		return false
	}
	b.drainAwaitingHeartbeat = false
	return true
}

func (b *serviceBinds) bind(
	group uint32,
	tableID uint64) bool {
	b.Lock()
	defer b.Unlock()
	if b.disabled || b.status != pb.Status_ServiceLockEnable {
		return false
	}
	b.getTablesLocked(group)[tableID] = struct{}{}
	return true
}

func (b *serviceBinds) getServiceID() string {
	b.RLock()
	defer b.RUnlock()
	return b.serviceID
}

func (b *serviceBinds) timeoutSnapshot(
	now time.Time,
	timeout time.Duration,
) (uint64, bool) {
	b.RLock()
	defer b.RUnlock()
	v := now.Sub(b.lastKeepaliveTime)
	return b.keepaliveGeneration, v >= timeout
}

func (b *serviceBinds) disable() {
	b.Lock()
	defer b.Unlock()
	b.disableLocked()
}

func (b *serviceBinds) disableLocked() {
	b.disabled = true
	b.logger.Info("bind disabled",
		zap.String("service", b.serviceID))
}

func (b *serviceBinds) getTablesLocked(group uint32) map[uint64]struct{} {
	m, ok := b.groupTables[group]
	if ok {
		return m
	}
	m = make(map[uint64]struct{})
	b.groupTables[group] = m
	return m
}

// deleteFromGroup removes the map of a group with its last table. A group is an
// account, so there can be many.
func deleteFromGroup[V any](groups map[uint32]map[uint64]V, table pb.LockTable) {
	tables := groups[table.Group]
	delete(tables, table.Table)
	if len(tables) == 0 {
		delete(groups, table.Group)
	}
}

func (l *lockTableAllocator) initServer(cfg morpc.Config) {
	s, err := NewServer(l.service, l.address, cfg)
	if err != nil {
		panic(err)
	}
	l.server = s
	l.initHandler()

	if err := l.server.Start(); err != nil {
		panic(err)
	}
}

func (l *lockTableAllocator) initHandler() {
	l.server.RegisterMethodHandler(
		pb.Method_GetBind,
		l.handleGetBind,
	)

	l.server.RegisterMethodHandler(
		pb.Method_KeepLockTableBind,
		l.handleKeepLockTableBind,
	)

	l.server.RegisterMethodHandler(
		pb.Method_CanRestartService,
		l.handleCanRestartService,
	)

	l.server.RegisterMethodHandler(
		pb.Method_SetRestartService,
		l.handleSetRestartService,
	)
	l.server.RegisterMethodHandler(pb.Method_BeginDrain, l.handleBeginDrain)
	l.server.RegisterMethodHandler(pb.Method_QueryDrain, l.handleQueryDrain)

	l.server.RegisterMethodHandler(
		pb.Method_RemainTxnInService,
		l.handleRemainTxnInService,
	)

	l.server.RegisterMethodHandler(
		pb.Method_CannotCommit,
		l.handleCannotCommit,
	)

	l.server.RegisterMethodHandler(
		pb.Method_CheckOrphan,
		l.handleCheckOrphan,
	)

	l.server.RegisterMethodHandler(
		pb.Method_ResumeInvalidCN,
		l.handleResumeInvalidCN,
	)
}

func (l *lockTableAllocator) handleGetBind(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.GetBind.AllocatorID = l.allocatorID
	resp.GetBind.AllocatorVersion = l.version
	if req.GetBind.LookupOnly {
		resp.GetBind.LookupOnly = true
		resp.GetBind.LockTable = l.lookupBind(req.GetBind)
		writeResponse(l.logger, cancel, resp, nil, cs)
		return
	}
	if !l.canGetBind(req.GetBind.ServiceID) {
		writeResponse(l.logger, cancel, resp, moerr.NewNewTxnInCNRollingRestart(), cs)
		return
	}
	if l.options.afterGetBindAdmission != nil {
		l.options.afterGetBindAdmission()
	}
	if err := ctx.Err(); err != nil {
		writeResponse(l.logger, cancel, resp, err, cs)
		return
	}
	// The RPC worker releases req on return. Keep only the bind parameters.
	params := req.GetBind
	binds := l.bindRequester(params.ServiceID)
	bind, pending := l.registerBind(binds, params)
	if pending == nil {
		l.writeBindResponse(cancel, resp, cs, bind)
		return
	}

	// A slow commit must not consume the workers serving heartbeats and
	// unrelated binds. Bound the number of outstanding deferred responses.
	select {
	case l.rebindSlots <- struct{}{}:
	default:
		writeResponse(l.logger, cancel, resp, moerr.NewServiceUnavailable(ctx, "too many pending lock table rebinds"), cs)
		return
	}
	err := l.stopper.RunTask(func(stop context.Context) {
		defer func() { <-l.rebindSlots }()
		session := cs.SessionCtx()
		if session == nil {
			session = context.Background()
		}
		wait := pending
		for {
			select {
			case <-ctx.Done():
			case <-stop.Done():
			case <-session.Done():
			case <-wait:
			}
			if err := ctx.Err(); err != nil {
				writeResponse(l.logger, cancel, resp, err, cs)
				return
			}
			if stop.Err() != nil || session.Err() != nil {
				writeResponse(l.logger, cancel, resp, context.Canceled, cs)
				return
			}
			var next pb.LockTable
			next, wait = l.registerBind(binds, params)
			if wait == nil {
				l.writeBindResponse(cancel, resp, cs, next)
				return
			}
		}
	})
	if err != nil {
		<-l.rebindSlots
		writeResponse(l.logger, cancel, resp, err, cs)
	}
}

func (l *lockTableAllocator) writeBindResponse(cancel context.CancelFunc, resp *pb.Response, cs morpc.ClientSession, bind pb.LockTable) {
	if !bind.Valid || bind.ServiceID == "" {
		writeResponse(l.logger, cancel, resp, ErrLockTableBindChanged, cs)
		return
	}
	resp.GetBind.LockTable = bind
	resp.GetBind.TableDefChangedAt = l.getForgottenDefChange()
	writeResponse(l.logger, cancel, resp, nil, cs)
}

// lookupBind deliberately bypasses service registration, admission and
// keepalive. Cleanup must not assign a new owner after the old one retired.
func (l *lockTableAllocator) lookupBind(req pb.GetBindRequest) pb.LockTable {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if bind := l.mu.lockTables[req.Group][req.Table]; bind.Valid {
		return bind
	}
	// Do not return the retired owner's identity/version: Changed compares
	// those fields, rather than Valid, when deciding old-generation cleanup.
	return pb.LockTable{
		Group: req.Group, Table: req.Table, OriginTable: req.OriginTable,
		Sharding: req.Sharding, AllocatorID: l.allocatorID,
	}
}

func (l *lockTableAllocator) handleKeepLockTableBind(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.KeepLockTableBind.AllocatorID = l.allocatorID
	resp.KeepLockTableBind.AllocatorVersion = l.version
	resp.KeepLockTableBind.CanRelease = true
	b, active := l.keepLockTableBind(req.KeepLockTableBind.ServiceID)
	resp.KeepLockTableBind.OK = active
	if !resp.KeepLockTableBind.OK {
		// resp.KeepLockTableBind.Status = pb.Status_ServiceCanRestart
		writeResponse(l.logger, cancel, resp, nil, cs)
		return
	}
	if (req.KeepLockTableBind.Status >= pb.Status_ServiceUnLockSucc &&
		len(req.KeepLockTableBind.TxnIDs) != 0) ||
		req.KeepLockTableBind.Status < pb.Status_ServiceLockEnable ||
		req.KeepLockTableBind.Status > pb.Status_ServiceCanRestart {
		resp.KeepLockTableBind.OK = false
		writeResponse(l.logger, cancel, resp, nil, cs)
		return
	}
	if b == nil || !b.confirmPendingDrainHeartbeat(req.KeepLockTableBind,
		l.allocatorID, l.version) {
		// The CN has not yet echoed this allocator's identity and epoch.
		resp.KeepLockTableBind.OK = false
		writeResponse(l.logger, cancel, resp, nil, cs)
		return
	}
	if req.KeepLockTableBind.Status == pb.Status_ServiceLockEnable &&
		len(req.KeepLockTableBind.LockTables) > 0 {
		resp.KeepLockTableBind.Status = b.getStatus()
		l.releaseLockTables(b, req.KeepLockTableBind.LockTables, req.KeepLockTableBind.TableDefChangedAt)
		writeResponse(l.logger, cancel, resp, nil, cs)
		return
	}
	if b.isStatus(pb.Status_ServiceLockEnable) {
		if req.KeepLockTableBind.Status != pb.Status_ServiceLockEnable {
			l.logger.Error("tn has abnormal lock service status",
				zap.String("serviceID", b.serviceID),
				zap.String("status", req.KeepLockTableBind.Status.String()))
		} else {
			writeResponse(l.logger, cancel, resp, nil, cs)
			return
		}
	}
	b.setTxnIds(req.KeepLockTableBind.TxnIDs)
	switch req.KeepLockTableBind.Status {
	case pb.Status_ServiceLockEnable:
		resp.KeepLockTableBind.Status = b.getStatus()
	case pb.Status_ServiceUnLockSucc:
		b.disable()
		l.disableTableBindsWithoutDelete(b)
		b.setStatus(pb.Status_ServiceCanRestart)
		resp.KeepLockTableBind.Status = pb.Status_ServiceCanRestart
	case pb.Status_ServiceCanRestart:
		b.disable()
		l.disableTableBindsWithoutDelete(b)
		b.setStatus(pb.Status_ServiceCanRestart)
		resp.KeepLockTableBind.Status = pb.Status_ServiceCanRestart
	default:
		b.setStatus(req.KeepLockTableBind.Status)
		resp.KeepLockTableBind.Status = b.getStatus()
	}
	l.disableGroupTables(req.KeepLockTableBind.LockTables, b)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleSetRestartService(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	// A missing bind is an unknown retirement state, not a successful drain
	// request.  Keep the existing response field and fail closed so the
	// Operator cannot advance to CanRestart on a stale positive observation.
	resp.SetRestartService.OK = l.setRestartService(req.SetRestartService.ServiceID)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleCanRestartService(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.CanRestartService.OK = l.canRestartService(req.CanRestartService.ServiceID)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleBeginDrain(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.BeginDrain = l.beginDrain(req.BeginDrain)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleQueryDrain(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.QueryDrain = l.queryDrain(req.QueryDrain)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleRemainTxnInService(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	resp.RemainTxnInService.RemainTxn = l.remainTxnInService(req.RemainTxnInService.ServiceID)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) getLockTablesLocked(group uint32) map[uint64]pb.LockTable {
	m, ok := l.mu.lockTables[group]
	if ok {
		return m
	}
	m = make(map[uint64]pb.LockTable)
	l.mu.lockTables[group] = m
	return m
}

func (l *lockTableAllocator) handleCannotCommit(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	l.ctlMu.RLock()
	committingTxn := l.addCannotCommitLocked(req.CannotCommit.OrphanTxnList)
	fenceTS := l.newFenceTS()
	l.ctlMu.RUnlock()
	resp.CannotCommit.CommittingTxn = committingTxn
	resp.CannotCommit.FenceTS = fenceTS
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) newFenceTS() timestamp.Timestamp {
	if l.clock == nil {
		return timestamp.Timestamp{}
	}
	_, upper := l.clock.Now()
	if upper.PhysicalTime < 0 || upper.PhysicalTime == math.MaxInt64 {
		return timestamp.Timestamp{}
	}
	// Move to the next physical tick so the fence dominates every logical
	// timestamp at the clock's current upper-bound physical time.
	upper.PhysicalTime++
	upper.LogicalTime = 0
	return upper
}

func (l *lockTableAllocator) handleCheckOrphan(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession) {
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	c := l.getCtl(req.CheckOrphan.ServiceID)
	state, ok := c.getCtlState(util.UnsafeBytesToString(req.CheckOrphan.Txn))
	resp.CheckOrphan.Orphan = ok && state == cannotCommitState
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) handleResumeInvalidCN(
	ctx context.Context,
	cancel context.CancelFunc,
	req *pb.Request,
	resp *pb.Response,
	cs morpc.ClientSession,
) {
	l.resumeService(req.ResumeInvalidCN.ServiceID)
	writeResponse(l.logger, cancel, resp, nil, cs)
}

func (l *lockTableAllocator) getCtl(serviceID string) *commitCtl {
	if v, ok := l.ctl.Load(serviceID); ok {
		return v.(*commitCtl)
	}

	v := &commitCtl{}
	old, loaded := l.ctl.LoadOrStore(serviceID, v)
	if loaded {
		return old.(*commitCtl)
	}
	return v
}

func validateService(
	timeout time.Duration,
	serviceID string,
	client Client,
	logger *log.MOLogger,
) (bool, error) {
	return validateServiceWithContext(
		context.Background(),
		timeout,
		serviceID,
		client,
		logger,
	)
}

func validateServiceWithContext(
	parent context.Context,
	timeout time.Duration,
	serviceID string,
	client Client,
	logger *log.MOLogger,
) (bool, error) {
	// Enforce minimum timeout to avoid immediate failures from misconfiguration
	const minTimeout = 100 * time.Millisecond
	if timeout < minTimeout {
		timeout = minTimeout
	}
	ctx, cancel := context.WithTimeoutCause(parent, timeout, moerr.CauseValidateService)
	defer cancel()

	for attempt := 0; attempt < 2; attempt++ {
		req := acquireRequest()
		req.Method = pb.Method_ValidateService
		req.ValidateService.ServiceID = serviceID

		resp, err := client.Send(ctx, req)
		releaseRequest(req)
		if err != nil {
			if parentErr := parent.Err(); parentErr != nil {
				return false, parentErr
			}
			err = moerr.AttachCause(ctx, err)
			logPingFailed(logger, serviceID, err)
			return false, err
		}
		valid := resp.ValidateService.OK
		releaseResponse(resp)
		if valid || attempt == 1 {
			return valid, nil
		}

		// A negative response can come from a live but stale endpoint after a
		// hostname/IP or service-incarnation reassignment. It is not sufficient
		// evidence to disable allocator binds until a fresh validation transport
		// and authoritative discovery refresh confirm it.
		resetter, ok := client.(interface {
			ResetValidationBackend(context.Context, string) error
		})
		if !ok {
			if parentErr := parent.Err(); parentErr != nil {
				return false, parentErr
			}
			err := moerr.NewInternalErrorNoCtx(
				"cannot confirm negative lockservice identity without validation backend reset",
			)
			logPingFailed(logger, serviceID, err)
			return false, err
		}
		if err := resetter.ResetValidationBackend(ctx, serviceID); err != nil {
			if parentErr := parent.Err(); parentErr != nil {
				return false, parentErr
			}
			err = moerr.AttachCause(ctx, err)
			logPingFailed(logger, serviceID, err)
			return false, err
		}
	}
	panic("unreachable")
}

type ctlState int

var (
	committingState    = ctlState(0)
	cannotCommitState  = ctlState(1)
	expiredCommitState = ctlState(2)
)

// A frontier entry is retained only until its Commit admission deadline. A
// response-loss storm can use deliberately different deadlines, so retain at
// most this many exact entries before collapsing them into one conservative
// per-source fence. The collapse permits unknown cleanup to finish instead of
// transferring unbounded pending state and locked transactions back to CN.
const maxPersistentFenceFrontierEntries = 1024

type commitCtl struct {
	mu               sync.Mutex
	generation       uint64
	recoveryEpoch    uint64
	persistentFences []persistentCommitFence
	// Disjoint under mu. Rebinding only visits live requests. Cleanup only
	// visits cannot-commit tombstones, ordered by their observation generation.
	committing map[string]commitAttempt
	rejected   map[string]uint64
}

// The first attempt lives inline. Only overlapping requests for the same
// transaction need another entry. Each request owns its binds until FinishCommit.
type commitAttempt struct {
	binds []pb.LockTable
	done  chan struct{}
	next  *commitAttempt
}

type commitFence struct {
	persist        bool
	expiresAt      int64
	commitSequence uint64
}

// persistentCommitFence is a source-CN admission fence installed after an
// unknown Commit. A fence rejects the Commit request carrying this sequence or
// an older one until its own expiry. Keeping the sequence paired with its
// expiry prevents a short-lived newer fence from extending the rejection
// window of unrelated older requests.
type persistentCommitFence struct {
	expiresAt      int64
	commitSequence uint64
}

func (c *commitCtl) beginCommitWithBinds(
	txnID string,
	commitMeta CommitRequestMeta,
	binds []pb.LockTable,
) ctlState {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	// Re-check the absolute commit deadline inside the admission critical
	// section using the same clock-offset semantics as TN pre-checks. A Commit
	// can pass TN's outer expiry check and pause before acquiring allocator
	// locks while CN's unknown-commit fence expires and Resume runs.
	if commitMeta.DeadlineUnixNano > 0 &&
		!now.Before(time.Unix(0, commitMeta.DeadlineUnixNano).Add(commitMeta.ClockOffset)) {
		return expiredCommitState
	}

	if c.hasPersistentFenceLocked(now.UnixNano(), commitMeta.Sequence) {
		return cannotCommitState
	}

	if _, rejected := c.rejected[txnID]; rejected {
		c.rejectLocked(txnID)
		return cannotCommitState
	}
	if c.committing == nil {
		c.committing = make(map[string]commitAttempt)
	}
	attempt, ok := c.committing[txnID]
	if ok {
		attempt.next = &commitAttempt{binds: binds, next: attempt.next}
	} else {
		attempt.binds = binds
	}
	c.committing[txnID] = attempt
	return committingState
}

func (c *commitCtl) finishCommit(txnID string, binds []pb.LockTable) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	head, ok := c.committing[txnID]
	if !ok {
		return false
	}
	// A retry may finish out of order. Remove exactly its borrowed slice,
	// even if another request supplied identical bindings.
	var prev *commitAttempt
	attempt := &head
	for len(attempt.binds) != len(binds) || (len(binds) > 0 && &attempt.binds[0] != &binds[0]) {
		prev, attempt = attempt, attempt.next
		if attempt == nil {
			return false
		}
	}
	if attempt.done != nil {
		close(attempt.done)
	}
	if head.next == nil {
		delete(c.committing, txnID)
		return true
	}
	if prev == nil {
		head = *attempt.next
	} else {
		prev.next = attempt.next
	}
	// The finishing request can recycle its txn ID before the last retry ends.
	c.committing[strings.Clone(txnID)] = head
	return true
}

// Only replacement needs a reverse lookup. Compare against the actual
// admitted bindings, including Changed's optional allocator ID semantics.
func (c *commitCtl) waitForBind(old pb.LockTable) <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, head := range c.committing {
		for attempt := &head; attempt != nil; attempt = attempt.next {
			for i := range attempt.binds {
				b := &attempt.binds[i]
				if b.Table != old.Table || b.Group != old.Group || old.Changed(*b) {
					continue
				}
				if attempt.done == nil {
					attempt.done = make(chan struct{})
					c.committing[id] = head
				}
				return attempt.done
			}
		}
	}
	return nil
}

func (c *commitCtl) tryCannotCommit(txnID string, fences ...commitFence) ctlState {
	var fence commitFence
	if len(fences) > 0 {
		fence = fences[0]
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	// Always record a persistent sequence fence even when txnID is currently
	// in c.committing so any delayed or retried Commit at or below this
	// sequence remains blocked after the in-flight commit settles.
	if fence.persist {
		c.addPersistentFenceLocked(time.Now().UnixNano(), fence)
	}
	if _, ok := c.committing[txnID]; ok {
		return committingState
	}
	if fence.persist {
		return cannotCommitState
	}
	c.rejectLocked(txnID)
	return cannotCommitState
}

// The ID aliases RPC storage. A map assignment can replace the stored key
// even on refresh, and a tombstone must outlive both kinds of request.
func (c *commitCtl) rejectLocked(txnID string) {
	if c.rejected == nil {
		c.rejected = make(map[string]uint64)
	}
	c.rejected[strings.Clone(txnID)] = c.nextGenerationLocked()
}

func (c *commitCtl) getCtlState(txnID string) (ctlState, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.committing[txnID]; ok {
		return committingState, true
	}
	if _, ok := c.rejected[txnID]; ok {
		return cannotCommitState, true
	}
	return 0, false
}

func (c *commitCtl) clean(
	activeTxns map[string]struct{},
	preserveCannotCommit bool,
	maxGeneration uint64,
	logger *log.MOLogger,
) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now().UnixNano()
	c.removeExpiredPersistentFencesLocked(now)
	if preserveCannotCommit {
		return
	}
	for txnID, generation := range c.rejected {
		// A newer tombstone was created or refreshed while GetActiveTxn was in flight.
		if generation == math.MaxUint64 || generation > maxGeneration {
			continue
		}
		if _, active := activeTxns[txnID]; active {
			continue
		}
		logCleanCannotCommitTxn(logger, txnID, int(cannotCommitState))
		delete(c.rejected, txnID)
	}
}

func (c *commitCtl) empty() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeExpiredPersistentFencesLocked(time.Now().UnixNano())
	return len(c.committing)+len(c.rejected) == 0 && len(c.persistentFences) == 0
}

func (c *commitCtl) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.committing) + len(c.rejected)
}

func (c *commitCtl) hasPersistentFenceLocked(now int64, commitSequence uint64) bool {
	c.removeExpiredPersistentFencesLocked(now)
	// A legacy caller has no source sequence, so it cannot prove that it was
	// created after the unknown Commit. Fail closed until the admission
	// deadline, while allowing all newer source-CN Commit requests.
	for _, fence := range c.persistentFences {
		if commitSequence == 0 || commitSequence <= fence.commitSequence {
			return true
		}
	}
	return false
}

func (c *commitCtl) persistentFenceExpiry() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeExpiredPersistentFencesLocked(time.Now().UnixNano())
	var latest int64
	for _, fence := range c.persistentFences {
		if fence.expiresAt > latest {
			latest = fence.expiresAt
		}
	}
	return latest
}

func (c *commitCtl) persistentFenceCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeExpiredPersistentFencesLocked(time.Now().UnixNano())
	return len(c.persistentFences)
}

func (c *commitCtl) addPersistentFenceLocked(now int64, fence commitFence) {
	c.removeExpiredPersistentFencesLocked(now)
	if fence.expiresAt <= now {
		return
	}

	sequence := fence.commitSequence
	if sequence == 0 {
		// Missing sequence is a legacy or malformed request. It cannot prove
		// it was created after any unknown Commit, so fail closed until expiry.
		sequence = math.MaxUint64
	}

	// A fence dominates another only when it blocks at least the same request
	// sequences for at least the same duration. Retain the non-dominated
	// frontier so expiry and sequence remain coupled.
	for _, current := range c.persistentFences {
		if current.commitSequence >= sequence && current.expiresAt >= fence.expiresAt {
			return
		}
	}

	values := c.persistentFences[:0]
	for _, current := range c.persistentFences {
		if sequence >= current.commitSequence && fence.expiresAt >= current.expiresAt {
			continue
		}
		values = append(values, current)
	}
	if len(values) >= maxPersistentFenceFrontierEntries {
		collapsed := persistentCommitFence{
			expiresAt:      fence.expiresAt,
			commitSequence: sequence,
		}
		for _, current := range values {
			if current.expiresAt > collapsed.expiresAt {
				collapsed.expiresAt = current.expiresAt
			}
			if current.commitSequence > collapsed.commitSequence {
				collapsed.commitSequence = current.commitSequence
			}
		}
		c.persistentFences = append(c.persistentFences[:0], collapsed)
		return
	}
	c.persistentFences = append(values, persistentCommitFence{
		expiresAt:      fence.expiresAt,
		commitSequence: sequence,
	})
}

func (c *commitCtl) removeExpiredPersistentFencesLocked(now int64) {
	values := c.persistentFences[:0]
	for _, fence := range c.persistentFences {
		if fence.expiresAt > now {
			values = append(values, fence)
		}
	}
	c.persistentFences = values
}

func (c *commitCtl) nextGenerationLocked() uint64 {
	if c.generation < math.MaxUint64 {
		c.generation++
	}
	return c.generation
}

func (c *commitCtl) currentGeneration() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.generation
}

func (c *commitCtl) currentRecoveryEpoch() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recoveryEpoch
}

func (c *commitCtl) advanceRecoveryEpoch() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.recoveryEpoch < math.MaxUint64 {
		c.recoveryEpoch++
	}
}

func (l *lockTableAllocator) getCtlGeneration(serviceID string) (uint64, bool) {
	l.ctlMu.RLock()
	defer l.ctlMu.RUnlock()
	value, ok := l.ctl.Load(serviceID)
	if !ok {
		return 0, false
	}
	return value.(*commitCtl).currentGeneration(), true
}

func (l *lockTableAllocator) cleanCtlLocked(
	serviceID string,
	activeTxns map[string]struct{},
	preserveCannotCommit bool,
	maxGeneration uint64,
) {
	value, ok := l.ctl.Load(serviceID)
	if !ok {
		return
	}
	c := value.(*commitCtl)
	c.clean(activeTxns, preserveCannotCommit, maxGeneration, l.logger)
	// Serialize removal with Resume and conditional inactive marking. This
	// prevents an old cleanup from passing an identity check while its ctl is
	// concurrently replaced (ABA).
	l.inactiveMu.Lock()
	defer l.inactiveMu.Unlock()
	if c.empty() {
		l.ctl.CompareAndDelete(serviceID, c)
	}
}

func (l *lockTableAllocator) canGetBind(serviceID string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.retiredServices[serviceID] {
		return false
	}

	b := l.mu.services[serviceID]
	if b != nil &&
		!b.isStatus(pb.Status_ServiceLockEnable) {
		return false
	}

	return true
}
