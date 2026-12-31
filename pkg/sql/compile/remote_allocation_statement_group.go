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

package compile

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	moerrpb "github.com/matrixorigin/matrixone/pkg/pb/moerr"
	"github.com/matrixorigin/matrixone/pkg/util/resource"
	"github.com/matrixorigin/matrixone/pkg/vm/message"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

func newRemoteExecutionID() uuid.UUID {
	return uuid.New()
}

func remoteMessageBoardID(
	statementID uuid.UUID,
	remoteExecutionID uuid.UUID,
) uuid.UUID {
	if remoteExecutionID != uuid.Nil {
		return remoteExecutionID
	}
	return statementID
}

func remoteAllocationStatementGroupKey(
	remoteExecutionID uuid.UUID,
	address string,
) string {
	if remoteExecutionID == uuid.Nil || address == "" {
		return ""
	}
	return remoteExecutionID.String() + "@" + address
}

// A missing planned RPC means the coordinator failed before dispatch
// completed. Bound the orphan lifetime by the same five-minute interval used
// by blocking MessageBoard receives. The timer is canceled as soon as every
// expected fragment has registered, so it never limits a fully dispatched
// statement's execution time.
var remoteAllocationStatementRegistrationTimeout = 5 * time.Minute

// A late RPC can carry a new MessageBoard, so keep a bounded record of an
// incomplete execution after its active group has been released. A sender
// without a caller deadline can remain in flight for MaxRpcTime; expiring the
// key earlier would let that same physical generation reopen. The record
// contains no statement resources.
const remoteAllocationStatementTombstoneTimeout = MaxRpcTime

// Reserve tombstone capacity when a remote execution is first admitted. An
// active group can become a tombstone after a partial dispatch, so bounding
// only the tombstone map would admit more generations than can later be
// retained safely. Existing fragments do not consume another reservation.
const remoteAllocationStatementGenerationLimit = 4096

// collectRemoteFragmentCounts computes the number of pipeline RPCs that the
// complete physical scope graph will send to each CN. The execution address
// changes when traversal crosses a Remote scope: nested scopes targeting that
// same address execute inside the received pipeline and do not create another
// RPC, while a different target does.
func collectRemoteFragmentCounts(
	scopes []*Scope,
	rootAddress string,
) map[string]uint32 {
	counts := make(map[string]uint32)
	var visit func(*Scope, string)
	visit = func(scope *Scope, executionAddress string) {
		if scope == nil {
			return
		}
		if scope.Magic == Remote && !scope.ipAddrMatch(executionAddress) {
			target := scope.NodeInfo.Addr
			counts[target]++
			executionAddress = target
		}
		// Lazy branches own independent remote generations assigned at activation.
		// Counting them in the enclosing statement generation leaves ordinary
		// siblings waiting for RPCs that are intentionally never submitted.
		if scope.LazyPreScopes {
			return
		}
		for _, pre := range scope.PreScopes {
			visit(pre, executionAddress)
		}
	}
	for _, scope := range scopes {
		visit(scope, rootAddress)
	}
	return counts
}

func validateRemoteAllocationTopologyCapability(
	scopes []*Scope,
	remoteFragmentCounts map[string]uint32,
) error {
	if len(remoteFragmentCounts) > 0 {
		return nil
	}
	owners, err := collectAllocationAccountOwners(scopes)
	if err != nil {
		return err
	}
	if !hasAllocationAccountActivator(owners) {
		return nil
	}
	return moerr.NewNotSupportedNoCtx(
		"remote allocation-accounted execution requires fragment topology metadata",
	)
}

var remoteAllocationStatementGroups = struct {
	sync.Mutex
	byBoard    map[*message.MessageBoard]*remoteAllocationStatementGroup
	byKey      map[string]*remoteAllocationStatementGroup
	tombstones map[string]*remoteAllocationStatementTombstone
}{
	byBoard:    make(map[*message.MessageBoard]*remoteAllocationStatementGroup),
	byKey:      make(map[string]*remoteAllocationStatementGroup),
	tombstones: make(map[string]*remoteAllocationStatementTombstone),
}

type remoteAllocationStatementTombstone struct {
	timer    *time.Timer
	cause    *moerr.Error
	expected uint32
}

// remoteAllocationStatementGroup is the terminal owner for all pipeline RPCs
// of one statement that execute on one CN. Those RPCs share a MessageBoard, so
// no individual fragment may close it or validate transferred allocations
// while a sibling can still consume them.
type remoteAllocationStatementGroup struct {
	// A separate allocation: detached prefetch may retain the budget but
	// must not retain the group, its processes or its memory pools.
	readStartup  *fileservice.ReadStartup
	key          string
	board        *message.MessageBoard
	expected     uint32
	registered   uint32
	finished     uint32
	attempts     []*statementAllocationAttempt
	pools        []*mpool.MPool
	participants []*remoteAllocationStatementParticipant
	timer        *time.Timer
	expired      bool
	finalized    bool
	err          error
	cause        *moerr.Error
}

type remoteAllocationStatementParticipant struct {
	group     *remoteAllocationStatementGroup
	ownedPool *mpool.MPool
	cancel    func(error)
	finished  bool

	stageOnce  sync.Once
	finishOnce sync.Once
	terminal   remoteAllocationStatementTerminal
	err        error
}

type remoteAllocationStatementTerminal struct {
	allocation []mpool.AllocationAccountTerminalSnapshot
	memory     resource.MemoryTotals
	quality    resource.QualityFlags
	complete   bool
}

// Freeze only the wire error, never the original error graph or statement
// resources. The existing generation capacity also bounds diagnostic retention.
func snapshotRemoteStatementError(cause error) *moerr.Error {
	var native *moerr.Error
	if !errors.As(process.UnwrapPipelineFailure(cause), &native) {
		native = moerr.ConvertGoError(context.Background(), cause).(*moerr.Error)
	}
	message := native.Error()
	const messageLimit = 4096
	if len(message) > messageLimit {
		message = message[:messageLimit]
	}
	wire := moerrpb.Error{Code: native.ErrorCode(), MysqlCode: native.MySQLCode(), SqlState: native.SqlState(), Message: message}
	data, err := wire.Marshal()
	if err != nil {
		panic(err)
	}
	result := new(moerr.Error)
	if err := result.UnmarshalBinary(data); err != nil {
		panic(err)
	}
	return result
}

// Seal against new admission under the existing owner lock. Destruction can
// invoke resource cleanup, so it must happen after releasing that lock.
func sealUnownedRemoteAllocationStatementBoard(board *message.MessageBoard) bool {
	if board == nil {
		return false
	}
	remoteAllocationStatementGroups.Lock()
	if remoteAllocationStatementGroups.byBoard[board] != nil {
		remoteAllocationStatementGroups.Unlock()
		return false
	}
	// Another rejected fragment may already be draining this board. Its
	// destruction holds the board lock; never wait for it with admission locked.
	if !board.IsClosed() {
		board.Close()
	}
	remoteAllocationStatementGroups.Unlock()
	return true
}

func acquireRemoteAllocationStatementParticipant(
	key string,
	board *message.MessageBoard,
	expected uint32,
	cancel func(error),
) (*remoteAllocationStatementParticipant, bool, error) {
	remoteAllocationStatementGroups.Lock()
	defer remoteAllocationStatementGroups.Unlock()
	group := remoteAllocationStatementGroups.byBoard[board]
	owned := group != nil
	if key == "" || board == nil || expected == 0 {
		return nil, owned, mpool.ErrAllocationAccountInvariant
	}
	if tombstone := remoteAllocationStatementGroups.tombstones[key]; tombstone != nil {
		if (group == nil || (group.key == key && group.expected == expected)) &&
			tombstone.expected == expected && tombstone.cause != nil {
			return nil, owned, tombstone.cause
		}
		return nil, owned, errors.Join(mpool.ErrAllocationAccountInvariant,
			moerr.NewInternalErrorNoCtx("invalid aborted remote statement registration"))
	}
	if active := remoteAllocationStatementGroups.byKey[key]; active != nil && active.expired &&
		(group == nil || group == active) && active.expected == expected && active.cause != nil {
		return nil, owned, active.cause
	}
	if group == nil {
		if board.IsClosed() {
			return nil, owned, mpool.ErrAllocationAccountInvariant
		}
		if remoteAllocationStatementGroups.byKey[key] != nil {
			return nil, owned, errors.Join(mpool.ErrAllocationAccountInvariant,
				moerr.NewInternalErrorNoCtx("remote allocation statement group key already registered"))
		}
		if len(remoteAllocationStatementGroups.byKey)+len(remoteAllocationStatementGroups.tombstones) >= remoteAllocationStatementGenerationLimit {
			return nil, owned, errors.Join(mpool.ErrAllocationAccountInvariant,
				moerr.NewInternalErrorNoCtx("remote allocation statement generation capacity reached"))
		}
		group = &remoteAllocationStatementGroup{key: key, board: board, expected: expected, readStartup: new(fileservice.ReadStartup)}
		remoteAllocationStatementGroups.byBoard[board] = group
		remoteAllocationStatementGroups.byKey[key] = group
	}
	if group.key != key || group.expected != expected || group.finalized || group.expired || group.registered >= group.expected {
		return nil, owned, errors.Join(mpool.ErrAllocationAccountInvariant,
			moerr.NewInternalErrorNoCtx("invalid remote allocation statement group registration"))
	}
	participant := &remoteAllocationStatementParticipant{group: group, cancel: cancel}
	group.registered++
	group.participants = append(group.participants, participant)
	if group.registered == group.expected {
		if group.timer != nil {
			group.timer.Stop()
			group.timer = nil
		}
	} else if group.timer == nil {
		group.timer = time.AfterFunc(remoteAllocationStatementRegistrationTimeout,
			func() { expireRemoteAllocationStatementGroup(group) })
	}
	return participant, true, nil
}

// Capture execution failure before fragment cleanup can add diagnostics.
func (p *remoteAllocationStatementParticipant) recordFailure(cause error) {
	if p == nil || p.group == nil || cause == nil {
		return
	}
	remoteAllocationStatementGroups.Lock()
	defer remoteAllocationStatementGroups.Unlock()
	if p.group.cause == nil && !p.group.finalized {
		p.group.cause = snapshotRemoteStatementError(cause)
	}
}

func (p *remoteAllocationStatementParticipant) failureCause() *moerr.Error {
	if p == nil || p.group == nil {
		return nil
	}
	remoteAllocationStatementGroups.Lock()
	defer remoteAllocationStatementGroups.Unlock()
	return p.group.cause
}

// stage clears fragment-local operators while they are still reachable and
// retains the fragment MPool for a statement-boundary snapshot. Account and
// allocator completion are deferred until every expected fragment has
// finished.
func (p *remoteAllocationStatementParticipant) stage(
	attempt *statementAllocationAttempt,
	pool *mpool.MPool,
) {
	if p == nil || p.group == nil {
		return
	}
	p.stageOnce.Do(func() {
		if attempt != nil {
			attempt.exporter = nil
		}

		remoteAllocationStatementGroups.Lock()
		if p.group.finalized {
			p.err = mpool.ErrAllocationAccountInvariant
			remoteAllocationStatementGroups.Unlock()
			return
		}
		if attempt != nil {
			p.group.attempts = append(p.group.attempts, attempt)
		}
		if pool != nil {
			p.group.pools = append(p.group.pools, pool)
		}
		remoteAllocationStatementGroups.Unlock()

		// Transfer terminal ownership before clearing operators. If a cleanup
		// hook panics, the handler defer can still finish this participant and
		// the group retains the account and allocator domain.
		if attempt != nil {
			_ = attempt.prepareTerminal(false)
		}
	})
}

// finish marks one remote fragment quiescent without imposing a cross-RPC
// response barrier. Nested remote paths can re-enter the same CN, so waiting
// for sibling completion here would create a B -> C -> B dependency cycle.
// The fragment that completes the group publishes the aggregate exactly once;
// earlier responses carry no duplicate terminal totals.
func (p *remoteAllocationStatementParticipant) finish(cause error) (
	remoteAllocationStatementTerminal,
	error,
) {
	if p == nil || p.group == nil {
		return remoteAllocationStatementTerminal{}, nil
	}
	p.recordFailure(cause)
	p.stage(nil, nil)
	p.finishOnce.Do(func() {
		remoteAllocationStatementGroups.Lock()
		group := p.group
		if group.finalized ||
			(!group.expired && group.finished >= group.expected) ||
			(group.expired && group.finished >= group.registered) {
			p.err = joinAllocationLifecycleErrors(
				p.err,
				mpool.ErrAllocationAccountInvariant,
			)
			remoteAllocationStatementGroups.Unlock()
			return
		}
		abort := cause != nil && !group.expired
		if cause != nil {
			group.err = joinAllocationLifecycleErrors(group.err, cause)
			group.expired = true
			if group.timer != nil {
				group.timer.Stop()
				group.timer = nil
			}
		}
		group.finished++
		p.finished = true
		var cancels []func(error)
		if abort {
			cancels = activeRemoteAllocationStatementCancelsLocked(group)
		}
		if !group.expired && group.registered < group.expected && group.timer == nil {
			group.timer = time.AfterFunc(
				remoteAllocationStatementRegistrationTimeout,
				func() { expireRemoteAllocationStatementGroup(group) },
			)
		}
		complete := group.expired && group.finished == group.registered ||
			group.registered == group.expected && group.finished == group.expected
		if !complete {
			remoteAllocationStatementGroups.Unlock()
			if abort {
				abortErr := allocationLifecycleCall(func() error {
					group.board.Close()
					return nil
				})
				abortErr = joinAllocationLifecycleErrors(
					abortErr,
					cancelRemoteAllocationStatementParticipants(cancels, cause),
				)
				if abortErr != nil {
					remoteAllocationStatementGroups.Lock()
					group.err = joinAllocationLifecycleErrors(group.err, abortErr)
					remoteAllocationStatementGroups.Unlock()
					p.err = joinAllocationLifecycleErrors(p.err, abortErr)
				}
			}
		} else {
			attempts, pools := takeRemoteAllocationStatementGroupLocked(group)
			terminalErr := group.err
			remoteAllocationStatementGroups.Unlock()
			defer releaseRemoteAllocationStatementGroup(group)
			p.terminal, terminalErr = completeRemoteAllocationStatementGroup(
				group,
				attempts,
				pools,
				terminalErr,
			)
			p.err = joinAllocationLifecycleErrors(p.err, terminalErr)
		}
	})
	return p.terminal, p.err
}

func releaseRemoteAllocationStatementGroup(group *remoteAllocationStatementGroup) {
	remoteAllocationStatementGroups.Lock()
	if remoteAllocationStatementGroups.byBoard[group.board] == group {
		delete(remoteAllocationStatementGroups.byBoard, group.board)
	}
	if remoteAllocationStatementGroups.byKey[group.key] == group {
		delete(remoteAllocationStatementGroups.byKey, group.key)
	}
	remoteAllocationStatementGroups.Unlock()

	// Finalization excludes new participants and all registered RPCs have
	// finished. This also runs when the registration timer closes the group.
	for _, p := range group.participants {
		if p.ownedPool != nil {
			mpool.DeleteMPool(p.ownedPool)
			p.ownedPool = nil
		}
	}
}

func cancelRemoteAllocationStatementParticipants(
	cancels []func(error),
	cause error,
) error {
	var err error
	for _, cancel := range cancels {
		if cancel != nil {
			err = joinAllocationLifecycleErrors(err, allocationLifecycleCall(func() error {
				cancel(cause)
				return nil
			}))
		}
	}
	return err
}

func activeRemoteAllocationStatementCancelsLocked(
	group *remoteAllocationStatementGroup,
) []func(error) {
	cancels := make([]func(error), 0, len(group.participants))
	for _, participant := range group.participants {
		if participant != nil && !participant.finished && participant.cancel != nil {
			cancels = append(cancels, participant.cancel)
		}
	}
	return cancels
}

func takeRemoteAllocationStatementGroupLocked(
	group *remoteAllocationStatementGroup,
) ([]*statementAllocationAttempt, []*mpool.MPool) {
	group.finalized = true
	if group.expired && group.registered < group.expected {
		installRemoteAllocationStatementTombstoneLocked(group.key, group.cause, group.expected)
	}
	if group.timer != nil {
		group.timer.Stop()
		group.timer = nil
	}
	attempts := group.attempts
	group.attempts = nil
	pools := group.pools
	group.pools = nil
	return attempts, pools
}

func installRemoteAllocationStatementTombstoneLocked(key string, cause *moerr.Error, expected uint32) {
	if remoteAllocationStatementGroups.tombstones[key] != nil {
		return
	}
	tombstone := &remoteAllocationStatementTombstone{cause: cause, expected: expected}
	remoteAllocationStatementGroups.tombstones[key] = tombstone
	tombstone.timer = time.AfterFunc(
		remoteAllocationStatementTombstoneTimeout,
		func() {
			remoteAllocationStatementGroups.Lock()
			if remoteAllocationStatementGroups.tombstones[key] == tombstone {
				delete(remoteAllocationStatementGroups.tombstones, key)
			}
			remoteAllocationStatementGroups.Unlock()
		},
	)
}

func completeRemoteAllocationStatementGroup(
	group *remoteAllocationStatementGroup,
	attempts []*statementAllocationAttempt,
	pools []*mpool.MPool,
	terminalErr error,
) (
	remoteAllocationStatementTerminal,
	error,
) {
	terminalErr = joinAllocationLifecycleErrors(
		terminalErr,
		allocationLifecycleCall(func() error {
			group.board.CloseAndDrain()
			return nil
		}),
	)
	terminal := remoteAllocationStatementTerminal{
		complete: true,
		allocation: make(
			[]mpool.AllocationAccountTerminalSnapshot,
			0,
			len(attempts),
		),
	}
	for _, attempt := range attempts {
		snapshot, err := attempt.completeTerminal()
		terminal.allocation = append(terminal.allocation, snapshot)
		terminalErr = joinAllocationLifecycleErrors(terminalErr, err)
	}
	for _, pool := range pools {
		terminalErr = joinAllocationLifecycleErrors(
			terminalErr,
			allocationLifecycleCall(func() error {
				domain, quality := pool.ResourceSnapshot()
				terminal.quality |= quality |
					resource.MergeMemoryDomain(&terminal.memory, domain)
				return nil
			}),
		)
	}
	return terminal, terminalErr
}

func expireRemoteAllocationStatementGroup(
	group *remoteAllocationStatementGroup,
) {
	remoteAllocationStatementGroups.Lock()
	if group.finalized || group.registered == group.expected {
		remoteAllocationStatementGroups.Unlock()
		return
	}
	group.expired = true
	timeoutErr := moerr.NewInternalErrorNoCtx(
		"remote allocation statement group registration timed out",
	)
	if group.cause == nil {
		group.cause = snapshotRemoteStatementError(timeoutErr)
	}
	group.err = joinAllocationLifecycleErrors(group.err, timeoutErr)
	expected, registered, finished := group.expected, group.registered, group.finished
	cancels := activeRemoteAllocationStatementCancelsLocked(group)
	var attempts []*statementAllocationAttempt
	var pools []*mpool.MPool
	complete := group.finished == group.registered
	if complete {
		attempts, pools = takeRemoteAllocationStatementGroupLocked(group)
	}
	terminalErr := group.err
	remoteAllocationStatementGroups.Unlock()

	if complete {
		defer releaseRemoteAllocationStatementGroup(group)
		_, terminalErr = completeRemoteAllocationStatementGroup(
			group,
			attempts,
			pools,
			terminalErr,
		)
	} else {
		terminalErr = joinAllocationLifecycleErrors(
			terminalErr,
			allocationLifecycleCall(func() error {
				group.board.Close()
				return nil
			}),
		)
	}
	cancelErr := cancelRemoteAllocationStatementParticipants(cancels, timeoutErr)
	terminalErr = joinAllocationLifecycleErrors(terminalErr, cancelErr)
	if !complete && cancelErr != nil {
		remoteAllocationStatementGroups.Lock()
		if !group.finalized {
			group.err = joinAllocationLifecycleErrors(group.err, cancelErr)
		}
		remoteAllocationStatementGroups.Unlock()
	}
	fields := []zap.Field{
		zap.Uint32("expected-fragments", expected),
		zap.Uint32("registered-fragments", registered),
		zap.Uint32("finished-fragments", finished),
	}
	if terminalErr != nil {
		fields = append(fields, zap.Error(terminalErr))
	}
	logutil.Warn("expired incomplete remote allocation statement group", fields...)
}
