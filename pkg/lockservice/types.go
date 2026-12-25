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

package lockservice

import (
	"context"
	"errors"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
)

var (
	// ErrDeadlockDetectorClosed deadlock detector is closed
	ErrDeadlockDetectorClosed = moerr.NewInvalidStateNoCtx("deadlock detector is closed")
	// ErrTxnClosed txn not found
	ErrTxnNotFound = moerr.NewInvalidStateNoCtx("txn not found")
	// ErrMergeRangeLockNotSupport merge range lock not support with shared lock
	ErrMergeRangeLockNotSupport = moerr.NewNotSupportedNoCtx("merge range lock not support with shared lock")
	// ErrDeadLockDetected dead lock detected
	ErrDeadLockDetected = moerr.NewDeadLockDetectedNoCtx()
	// ErrDeadlockCheckBusy dead lock check is busy
	ErrDeadlockCheckBusy = moerr.NewDeadlockCheckBusyNoCtx()
	// ErrLockTableBindChanged lock table and lock service bind changed
	ErrLockTableBindChanged = moerr.NewLockTableBindChangedNoCtx()
	// ErrLockRouteRefreshed is a local retry hint for a first lock that
	// was not granted and whose route changed. Across RPC it degrades to the
	// ordinary bind-changed error and its conservative backoff.
	ErrLockRouteRefreshed = moerr.NewLockTableBindChangedNoCtx()
	// ErrLockTableNotFound lock table not found on remote lock service
	ErrLockTableNotFound = moerr.NewLockTableNotFoundNoCtx()
	// ErrLockConflict lock option conflict
	ErrLockConflict = moerr.NewLockConflictNoCtx()
	// ErrLockTimeout lock table timeout
	ErrLockTimeout = moerr.NewLockWaitTimeoutNoCtx()
	// ErrRemoteLockWaitTimeout remote lock owner-side wait timeout
	ErrRemoteLockWaitTimeout = moerr.NewRemoteLockWaitTimeoutNoCtx()
	// errEmptyLock is returned when a stale lock-table entry has no holder or
	// waiter. Such an entry can be left behind by a failed waiter cleanup, but
	// it must never be treated as a live lock or cause a panic.
	errEmptyLock = moerr.NewInvalidStateNoCtx("empty lock")
	// Strict exact-row requests cannot reuse a covering range already held by the transaction.
	errExactRowsOwnedRange = moerr.NewInvalidStateNoCtx("exact row locking cannot reuse a held range")
)

// Option lockservice option
type Option func(s *service)

// LockStorage the store that holds the locks, a storage instance is corresponding to
// all the locks of a table. The LockStorage no need to be thread-safe.
//
// All locks are stored in an orderly in the LockStorage, so lock conflicts
// can be easily detected.
type LockStorage interface {
	// Add we use kv to store the lock. Key is a locked row or a row range. Value is the
	// TxnID.
	Add(key []byte, value Lock)
	// Get returns the value of the given key
	Get(key []byte) (Lock, bool)
	// Len returns number of the locks in the storage
	Len() int
	// Delete delete lock from the storage
	Delete(key []byte) (Lock, bool)
	// Seek returns the first KV Pair that is >= the given key
	Seek(key []byte) ([]byte, Lock, bool)
	// Prev returns the first KV Pair that is < the given key
	Prev(key []byte) ([]byte, Lock, bool)
	// Range range in [start, end), if end == nil, no upperBounded
	Range(start []byte, end []byte, fn func([]byte, Lock) bool)
	// Iter iter all values
	Iter(func([]byte, Lock) bool)
	// Clear clear the lock
	Clear()
}

// LockService lock service is running at the CN node. The lockservice maintains a set
// of LockStorage internally (one table corresponds to one LockStorage instance).
// All Lock and Unlock operations on each Table are concurrent.
//
// Lock waiting is implemented as fair, internally there is a waiting queue for each
// Lock and when a Lock is released, a new Lock is executed in a FIFO fashion. And the
// element in the wait queue is the transaction ID.
//
// The current lock waiting mechanism will trigger deadlock, so lockservice has implemented
// a deadlock detection mechanism internally. In order to ensure the performance of Lock
// operations, we cannot synchronise deadlock detection with each Lock operation.
// The current implementation is that when a new waiter is added to the wait queue of any
// Lock, a set of background goroutines are notified to start a deadlock detection for all
// transactions in the Lock's wait queue.
type LockService interface {
	// GetServiceID return service id
	GetServiceID() string
	// GetConfig returns the lockservice config
	GetConfig() Config
	// Lock locks rows(row or row range determined by the Granularity in options) a table. Lockservice
	// has no requirement for the format of rows, but requires all rows of a table on a lockservice
	// to be sortable.
	//
	// If a conflict is encountered, the method will block until the conflicting lock is
	// released and held by the current operation, or until it times out.
	//
	// Returns false if conflicts are encountered in FastFail wait policy and ErrDeadLockDetected
	// returns if current operation was aborted by deadlock detection.
	Lock(ctx context.Context, tableID uint64, rows [][]byte, txnID []byte, options pb.LockOptions) (pb.Result, error)
	// Unlock release all locks associated with the transaction. If commitTS is not empty, means
	// the txn was committed.
	Unlock(ctx context.Context, txnID []byte, commitTS timestamp.Timestamp, mutations ...pb.ExtraMutation) error
	// IsOrphanTxn check txn is orphan txn
	IsOrphanTxn(context.Context, []byte) (bool, error)

	// Close close the lock service.
	Close() error

	// Observability methods

	// GetWaitingList get special txnID's waiting list
	GetWaitingList(ctx context.Context, txnID []byte) (bool, []pb.WaitTxn, error)
	// GetLockHolder returns the current holder of a row lock if it exists.
	GetLockHolder(ctx context.Context, tableID uint64, row []byte, options pb.LockOptions) (pb.WaitTxn, bool, error)
	// ForceRefreshLockTableBinds force refresh all lock tables binds
	ForceRefreshLockTableBinds(targets []uint64, matcher func(bind pb.LockTable) bool)
	// GetLockTableBind returns lock table bind
	GetLockTableBind(group uint32, tableID uint64) (pb.LockTable, error)
	// GetLatestLockTableBind returns the latest lock table bind from lock table allocator.
	GetLatestLockTableBind(bind pb.LockTable) (pb.LockTable, error)
	// IterLocks iter all locks on current lock service. len(keys) == 2 if is range lock,
	// len(keys) == 1 if is row lock. And keys only valid in current iter func call.
	IterLocks(func(tableID uint64, keys [][]byte, lock Lock) bool)
	// CloseRemoteLockTable close lock table
	CloseRemoteLockTable(group uint32, tableID, version uint64) (bool, error)
}

// ExternalTxnLivenessRegistry lets a caller register transaction IDs whose
// liveness is owned outside the transaction client. The registration remains
// active until the caller unregisters it after terminal lock cleanup.
//
// The separate optional capability keeps ordinary LockService clients from
// having to implement session-level transaction tracking.
type ExternalTxnLivenessRegistry interface {
	// RegisterExternalTxn must be called before issuing the corresponding Lock.
	// An error leaves the registry unchanged.
	RegisterExternalTxn(txnID []byte) error
	// UnregisterExternalTxn must be called only after the corresponding lock
	// cleanup has completed successfully.
	UnregisterExternalTxn(txnID []byte)
}

// UnknownCommitResolver resolves a Commit whose request may have reached TN but
// whose final response was not received by CN. It must not release the txn's
// locks until the allocator proves that the txn cannot still be committing.
// The optional completion callback is invoked exactly once after terminal
// lock cleanup. The callback may re-enter LockService.Close, but it must not
// perform unbounded blocking work. Lockservice bounds callbacks that have been
// accepted but have not returned; saturation is reported before callback
// ownership transfers to lockservice. A nil return transfers callback
// ownership; on error the caller retains it even when lock cleanup was safely
// scheduled without a callback. Such a scheduled error carries a terminal
// signal retrievable with UnknownCommitResolutionDone, allowing the caller to
// retain its own admission until cleanup finishes. Immediately before
// invocation, execution transfers back to external code; Close does not join
// the callback body.
//
// This is deliberately separate from LockService: callers that only perform
// regular lock operations do not need to implement the exceptional protocol.
type UnknownCommitResolver interface {
	ResolveCommitUnknown(
		txnID []byte,
		commitDeadline time.Time,
		commitSequence uint64,
		onResolved func(),
	) error
}

// UnknownCommitResolutionScheduledError reports that lock cleanup was
// scheduled but the supplied completion callback was not accepted. The caller
// retains callback ownership and can wait for ResolutionDone before invoking
// it itself. This preserves transaction admission until terminal cleanup
// without adding callback work beyond lockservice's bound.
type UnknownCommitResolutionScheduledError interface {
	error
	ResolutionDone() <-chan struct{}
}

// UnknownCommitResolutionDone extracts the terminal cleanup signal carried by
// an UnknownCommitResolutionScheduledError, including through wrapped errors.
func UnknownCommitResolutionDone(err error) (<-chan struct{}, bool) {
	var scheduled UnknownCommitResolutionScheduledError
	if !errors.As(err, &scheduled) {
		return nil, false
	}
	done := scheduled.ResolutionDone()
	return done, done != nil
}

// CommitSequenceProvider allocates a source-CN-local sequence for Commit
// admission. A lockservice incarnation has one allocator, so a newer sequence
// proves that a Commit was created after a fenced unknown Commit on that CN.
type CommitSequenceProvider interface {
	NextCommitSequence() uint64
}

// CommitRequestMeta carries optional wire metadata used only at TN admission.
// A zero value is reserved for legacy/internal callers and is rejected while a
// persistent unknown-commit fence is active.
type CommitRequestMeta struct {
	DeadlineUnixNano int64
	Sequence         uint64
	ClockOffset      time.Duration
}

type ResumeLockService interface {
	LockService

	// Resume resume the current cn.
	Resume() error
}

// lockTable is used to manage all locks of a Table. LockTable can be local or remote, as determined
// by LockTableAllocator.
//
// A LockService instance contains multiple LockTables (either local or remote), and forLockService holder
// does not know which LockTable is local and which is remote, these details are fully implemented inside
// the LockService.
//
// TODO(fagongzi): If a Table has multiple partitions, then these Partitions are inside the LockTable and
// all operations can be parallel.
type lockTable interface {
	// lock attempts to add a lock to some data in a Table, either as a range or as a single lock set. Return
	// nil means that the locking was successful. Transaction need to be abort if any error returned.
	//
	// Possible errors returned:
	// 1. ErrDeadlockDetectorClosed, indicates that the current transaction has triggered a deadlock.
	// 2. ErrLockTableNotMatch, indicates that the LockTable binding relationship has changed.
	// 3. Other known errors.
	lock(ctx context.Context, txn *activeTxn, rows [][]byte, options LockOptions, cb func(pb.Result, error))
	// Unlock release a set of locks, if txn was committed, commitTS is not empty
	unlock(txn *activeTxn, ls *cowSlice, commitTS timestamp.Timestamp, mutations ...pb.ExtraMutation)
	// getLock get a lock
	getLock(ctx context.Context, key []byte, txn pb.WaitTxn, fn func(Lock)) error
	// getLockHolder returns the current holder if the lock is actively held.
	getLockHolder(ctx context.Context, key []byte) (pb.WaitTxn, bool, error)
	// getBind returns lock table binding
	getBind() pb.LockTable
	// close close the locktable
	close(reason closeReason)
}

// LockTableAllocator is used to managing the binding relationship between
// LockTable and LockService, and check the validity of the binding held by
// the transaction when the transaction is committed.
//
// A LockTable will only be bound by a LockService, and once the binding
// relationship between a LockTable and a LockService changes, the binding
// version will also change. Once a LockService goes offline (crash or network
// partition), the LockTable is bound to another LockService.
//
// During the [Txn-Lock, Txn-Commit] time period, if the binding between LockTable
// and LockService changes, we need to be able to detect it and get the transaction
// rolled back, because the Lock acquired by this transaction is not valid and cannot
// resolve W-W conflicts.
type LockTableAllocator interface {
	// Get get the original LockTable data corresponding to a Table. If there is no
	// corresponding binding, then the CN binding of the current request will be used.
	Get(serviceID string, group uint32, tableID, originTableID uint64, sharding pb.Sharding) pb.LockTable
	// KeepLockTableBind once a cn is bound to a Table, a heartbeat needs to be sent
	// periodically to keep the binding in place. If no heartbeat is sent for a long
	// period of time to maintain the binding, the binding will become invalid.
	KeepLockTableBind(serviceID string) bool
	// Valid checks lock-table bindings and registers a successful commit attempt.
	// commitMeta carries the absolute Commit deadline and source-CN sequence
	// when the caller has them. A zero value is accepted for legacy/internal
	// callers unless an unknown-commit fence is active.
	// Every successful call must be paired with exactly one FinishCommit call
	// using the same binds slice. Keep txnID and binds immutable until then.
	Valid(serviceID string, txnID []byte, binds []pb.LockTable, commitMeta ...CommitRequestMeta) ([]uint64, error)
	// FinishCommit ends a successful Valid registration and releases its bind
	// references so allocator rebinds can proceed.
	FinishCommit(serviceID string, txnID []byte, binds []pb.LockTable)
	// AddCannotCommit add cannot commit txn.
	AddCannotCommit(values []pb.OrphanTxn) [][]byte
	// AddInvalidService add invalid service
	AddInvalidService(serviceID string)
	// HasInvalidService has invalid service
	HasInvalidService(serviceID string) bool
	// Close close the lock table allocator
	Close() error

	// GetLatest get latest lock table bind
	GetLatest(groupID uint32, tableID uint64) pb.LockTable

	// GetVersion get latest version
	GetVersion() uint64
}

// LockTableKeeper is used to keep a heartbeat with the LockTableAllocator to keep the
// LockTable bind. And get the changed info of LockTable and LockService bind.
type LockTableKeeper interface {
	// Close close the keeper
	Close() error
}

// Client is used to send lock table operations to other service.
// 1. lock service <-> lock service
// 2. lock service <-> lock table allocator
type Client interface {
	// Send send request to other lock service, and wait for a response synchronously.
	Send(context.Context, *pb.Request) (*pb.Response, error)
	// AsyncSend async send request to other lock service.
	AsyncSend(context.Context, *pb.Request) (*morpc.Future, error)
	// Close close the client
	Close() error
}

// RequestHandleFunc request handle func
type RequestHandleFunc func(context.Context, context.CancelFunc, *pb.Request, *pb.Response, morpc.ClientSession)

// ServerOption server option
type ServerOption func(*server)

// Server receives and processes requests from Client.
type Server interface {
	// Start start the txn server
	Start() error
	// Close the txn server
	Close() error
	// RegisterMethodHandler register txn request handler func
	RegisterMethodHandler(pb.Method, RequestHandleFunc)
}

// LockOptions options for lock
type LockOptions struct {
	pb.LockOptions
	async                      bool
	remoteLockOwnerWaitTimeout time.Duration
	// replaceTxnLocks is set when the request was coarsened from every lock
	// recorded for the same transaction and lock table at planning time. The lock
	// owner merges that replacement into its current bookkeeping at commit time,
	// preserving any out-of-range key acquired while this request was waiting. A
	// remote origin must apply the same merge after the owner accepts the range.
	replaceTxnLocks bool
	// originalRows and originalOptions retain the logical request before a
	// cumulative Exclusive-row request is represented as one range. A waiting
	// owner can fall back to this exact request if concurrent ownership makes the
	// prepared range ineligible before commit. remoteLockTable also sends this
	// logical request to the authoritative owner instead of forwarding an
	// origin-side representation decision.
	originalRows                  [][]byte
	originalOptions               pb.LockOptions
	requireOwnerLocalWaitSnapshot bool
	firstRemoteBind               *service
}

// Lock stores specific lock information. Since there are a large number of lock objects
// in the LockStorage at runtime, this object has been specially designed to save memory
// usage.
//
// WARNING: Lock is a Go value type. Methods with value receivers (e.g., addHolder)
// operate on copies — modifications to the `value` field (which encodes the lock mode)
// will NOT be reflected in the LockStorage. When the lock mode needs to change (e.g.,
// a waiter is promoted to holder with a different mode), use setMode() and write the
// returned Lock back to the store via store.Add(key, updated).
type Lock struct {
	createAt time.Time
	// all lock info will encode into this field to save memory overhead
	value byte
	// all active transactions which hold this lock. Every waiter has a reference to the lock
	// waiters.
	holders *holders
	// all active transactions which wait this lock. Waiters shared by holders. Only holders
	// and waiters are both empty, the txn can get the lock otherwise the txn need to added
	// to waiters.
	waiters waiterQueue
}

type holders struct {
	// all active transactions which hold this lock. Every waiter has a reference to the lock
	// waiters.
	txns map[string]pb.WaitTxn
}

// SetLockServiceByServiceID set lockservice instance into process level runtime.
func SetLockServiceByServiceID(
	serviceID string,
	value LockService,
) {
	runtime.ServiceRuntime(serviceID).SetGlobalVariables(runtime.LockService, value)
}

// GetLockServiceByServiceID get lockservice instance by service id from process level runtime.
func GetLockServiceByServiceID(serviceID string) LockService {
	v, ok := runtime.ServiceRuntime(serviceID).GetGlobalVariables(runtime.LockService)
	if !ok {
		panic("BUG: lock service not found")
	}
	return v.(LockService)
}
