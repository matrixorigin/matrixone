// Copyright 2021 - 2022 Matrix Origin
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

package logservice

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/hakeeper/bootstrap"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
)

const (
	minIDAllocCapacity             uint64 = 1024
	defaultIDBatchSize             uint64 = 1024 * 10
	checkBootstrapCycles                  = 100
	bootstrapHAKeeperCheckInterval        = 100 * time.Millisecond
)

var (
	hakeeperDefaultTimeout = 2 * time.Second
)

type idAllocator struct {
	mu sync.Mutex

	// [nextID, lastID] is the range of IDs that can be assigned.
	// the next ID to be assigned is nextID
	nextID                uint64
	lastID                uint64
	restoreGenerationSeen uint64
}

var _ hakeeper.IDAllocator = (*idAllocator)(nil)

func newIDAllocator() hakeeper.IDAllocator {
	return &idAllocator{nextID: 1, lastID: 0}
}

func (a *idAllocator) Next() (uint64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.nextID <= a.lastID {
		v := a.nextID
		a.nextID++
		return v, true
	}
	return 0, false
}

func (a *idAllocator) Set(next uint64, last uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	// make sure that this id allocator never emit any id smaller than
	// K8SIDRangeEnd
	if next < hakeeper.K8SIDRangeEnd {
		panic("invalid id allocator range")
	}
	a.nextID = next
	a.lastID = last
}

func (a *idAllocator) Capacity() uint64 {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.nextID <= a.lastID {
		return (a.lastID - a.nextID) + 1
	}
	return 0
}

func (a *idAllocator) discardForRestoreGeneration(generation uint64) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if generation > a.restoreGenerationSeen {
		a.nextID = 1
		a.lastID = 0
		a.restoreGenerationSeen = generation
	}
}

func (l *store) setInitialClusterInfo(
	numOfLogShards uint64,
	numOfTNShards uint64,
	numOfLogReplicas uint64,
	nextID uint64,
	nextIDByKey map[string]uint64,
	nonVotingLocality map[string]string,
) error {
	_, err := l.setInitialClusterInfoWithResult(
		numOfLogShards,
		numOfTNShards,
		numOfLogReplicas,
		nextID,
		nextIDByKey,
		nonVotingLocality,
	)
	return err
}

func (l *store) setInitialClusterInfoWithResult(
	numOfLogShards uint64,
	numOfTNShards uint64,
	numOfLogReplicas uint64,
	nextID uint64,
	nextIDByKey map[string]uint64,
	nonVotingLocality map[string]string,
) (bool, error) {
	return l.setInitialClusterInfoWithRecoveryResult(
		numOfLogShards,
		numOfTNShards,
		numOfLogReplicas,
		nextID,
		nextIDByKey,
		nonVotingLocality,
		false,
	)
}

func (l *store) setInitialClusterInfoWithRecoveryResult(
	numOfLogShards uint64,
	numOfTNShards uint64,
	numOfLogReplicas uint64,
	nextID uint64,
	nextIDByKey map[string]uint64,
	nonVotingLocality map[string]string,
	logServiceRecovery bool,
) (bool, error) {
	cmd := hakeeper.GetInitialClusterRequestCmdWithRecovery(
		numOfLogShards,
		numOfTNShards,
		numOfLogReplicas,
		nextID,
		nextIDByKey,
		nonVotingLocality,
		logServiceRecovery,
	)
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseSetInitialClusterInfo)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		l.runtime.Logger().Error("failed to propose initial cluster info", zap.Error(err))
		return false, err
	}
	if result.Value == uint64(pb.HAKeeperBootstrapFailed) {
		panic("bootstrap failed")
	}
	if result.Value != uint64(pb.HAKeeperCreated) {
		l.runtime.Logger().Error("initial cluster info already set")
		return false, nil
	}
	l.notifyHAKeeperCheck()
	return true, nil
}

func (l *store) restoreIDWatermarks(
	ctx context.Context,
	nextID uint64,
	nextIDByKey map[string]uint64,
	logServiceRecovery bool,
) error {
	cmd := hakeeper.GetRestoreIDWatermarkCmd(nextID, nextIDByKey, logServiceRecovery)
	ctx, cancel := context.WithTimeoutCause(ctx, hakeeperDefaultTimeout, moerr.CauseSetInitialClusterInfo)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	if result.Value == uint64(pb.HAKeeperCreated) {
		return moerr.NewInternalError(ctx,
			"cannot restore HAKeeper ID watermarks before initial cluster state is applied")
	}
	if len(result.Data) > 0 {
		return moerr.NewInternalErrorf(ctx,
			"cannot restore HAKeeper ID watermarks in state %s or without initial recovery intent",
			pb.HAKeeperState(result.Value).String())
	}
	return nil
}

func (l *store) completeLogServiceRecovery(ctx context.Context) error {
	cmd := hakeeper.GetCompleteLogServiceRecoveryCmd()
	ctx, cancel := context.WithTimeoutCause(ctx, hakeeperDefaultTimeout, moerr.CauseSetInitialClusterInfo)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	if result.Value == uint64(pb.HAKeeperCreated) {
		return moerr.NewInternalError(ctx,
			"cannot complete LogService recovery before initial cluster state is applied")
	}
	if len(result.Data) > 0 {
		return moerr.NewInternalError(ctx,
			"cannot complete LogService recovery before ID watermarks are prepared")
	}
	return nil
}

func (l *store) updateIDAlloc(count uint64) error {
	cmd := hakeeper.GetAllocateIDCmd(pb.CNAllocateID{Batch: count})
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseUpdateIDAlloc)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		l.runtime.Logger().Error("propose get id failed", zap.Error(err))
		return err
	}
	if result.Value == 0 {
		return moerr.NewInternalError(ctx, "HAKeeper is not ready for ID allocation")
	}
	// TODO: add a test for this
	l.alloc.Set(result.Value, result.Value+count-1)
	return nil
}

func (l *store) getCheckerStateFromLeader() (*pb.CheckerState, uint64) {
	isLeader, term, err := l.isLeaderHAKeeper()
	if err != nil {
		l.runtime.Logger().Error("failed to get HAKeeper Leader ID", zap.Error(err))
		return nil, term
	}

	if !isLeader {
		l.taskScheduler.StopScheduleCronTask()
		l.taskScheduler.StopScheduleSQLTask()
		return nil, term
	}
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseGetCheckerState)
	defer cancel()
	state, err := l.readCheckerState(ctx, &hakeeper.StateQuery{Scheduling: true})
	if err != nil {
		// TODO: check whether this is temp error
		l.runtime.Logger().Error("failed to get checker state", zap.Error(err))
		return nil, term
	}

	return state, term
}

var debugPrintHAKeeperState atomic.Bool

// Only reset on cadence changes. Resetting after every synchronous check adds
// the check's execution time to the configured interval, delaying health checks
// and repair commands on a busy HAKeeper leader.
func (l *store) updateHAKeeperCheckTicker(
	reset func(time.Duration),
	current time.Duration,
	state *pb.CheckerState,
) time.Duration {
	next := l.nextHAKeeperCheckInterval(state)
	if next != current {
		reset(next)
	}
	return next
}

func (l *store) nextHAKeeperCheckInterval(state *pb.CheckerState) time.Duration {
	interval := l.cfg.HAKeeperCheckInterval.Duration
	if interval <= 0 {
		panic("invalid HAKeeperCheckInterval")
	}
	if state != nil &&
		(state.State == pb.HAKeeperBootstrapping ||
			state.State == pb.HAKeeperBootstrapCommandsReceived) {
		if interval > bootstrapHAKeeperCheckInterval {
			return bootstrapHAKeeperCheckInterval
		}
	}
	return interval
}

func (l *store) bootstrapCheckWindow() time.Duration {
	interval := l.cfg.HAKeeperCheckInterval.Duration
	if interval <= 0 {
		panic("invalid HAKeeperCheckInterval")
	}
	if interval > (time.Duration(1<<63-1) / checkBootstrapCycles) {
		panic("HAKeeperCheckInterval is too large")
	}
	return time.Duration(checkBootstrapCycles) * interval
}

func (l *store) startBootstrapCheckBudget() {
	l.bootstrapCheckDeadline = time.Now().Add(l.bootstrapCheckWindow())
}

func (l *store) bootstrapStatusLogAllowed() bool {
	now := time.Now()
	if !l.lastBootstrapLogTime.IsZero() &&
		now.Sub(l.lastBootstrapLogTime) < time.Second {
		return false
	}
	l.lastBootstrapLogTime = now
	return true
}

func (l *store) hakeeperCheck() *pb.CheckerState {
	state, term := l.getCheckerStateFromLeader()
	if state == nil {
		return nil
	}
	if state.State == pb.HAKeeperCreated {
		l.runtime.Logger().Warn("waiting for initial cluster info to be set, check skipped")
		return state
	}

	// Establish the replicated protocol barrier before this checker pass can
	// schedule a command that admits another HAKeeper member. Once preparing,
	// the RSM retains admission commands until their targets advertise support.
	ctx, cancel := context.WithTimeoutCause(
		context.Background(),
		hakeeperDefaultTimeout,
		moerr.CauseHealthCheck,
	)
	if l.cfg.ConfirmStoppedLegacyCNSessions && state.State == pb.HAKeeperRunning {
		if state.StoppedLegacyCNSessionsConfirmed {
			// This state came from the checker's linearizable Raft read. It
			// can confirm a commit whose proposal response was lost.
			if l.legacyCNSessionsReadbackTerm != term {
				l.legacyCNSessionsReadbackTerm = term
				l.runtime.Logger().Info("stopped legacy CN session confirmation verified",
					zap.Uint64("deployment_id", l.cfg.DeploymentID),
					zap.Uint64("raft_term", term))
			}
		} else {
			session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
			if _, err := l.propose(ctx, session, hakeeper.GetConfirmStoppedLegacyCNSessionsCmd()); err != nil {
				l.runtime.Logger().Warn("stopped legacy CN session confirmation deferred", zap.Error(err))
			}
		}
	}
	if _, err := l.tryEnableCommandDelivery(ctx, state); err != nil {
		err = moerr.AttachCause(ctx, err)
		l.runtime.Logger().Debug("command delivery activation deferred", zap.Error(err))
	}
	if _, err := l.tryEnableViewMetadataAdmission(ctx, state); err != nil {
		err = moerr.AttachCause(ctx, err)
		l.runtime.Logger().Debug("view metadata admission activation deferred", zap.Error(err))
	}
	if l.catalogExecutor.enabled {
		if err := l.reconcileCatalogMembership(ctx, nil); err != nil {
			l.runtime.Logger().Debug("catalog membership reconciliation deferred", zap.Error(err))
		}
	}
	cancel()
	switch state.State {
	case pb.HAKeeperBootstrapping:
		if err := l.bootstrap(term, state); err != nil {
			return nil // Retry failures at the configured cadence, not the fast bootstrap cadence.
		}
	case pb.HAKeeperBootstrapCommandsReceived:
		if term != 0 && term != l.bootstrapCheckTerm {
			l.startBootstrapCheckBudget()
			l.bootstrapCheckTerm = term
			l.bootstrapMgr = nil
		}
		if err := l.checkBootstrap(state); err != nil {
			return nil
		}
	case pb.HAKeeperBootstrapFailed:
		l.handleBootstrapFailure()
	case pb.HAKeeperRunning:
		// Ordinary repair and dynamic bootstrap must agree with committed
		// expiry. Initial cluster bootstrap and permit processing do not
		// depend on this policy.
		cfg := l.cfg.GetHAKeeperConfig()
		cfg.Fill()
		if state.LogStoreTimeoutPolicyTerm == 0 || state.LogStoreTimeoutPolicyTerm > term ||
			state.LogStoreTimeoutPolicyTicks != cfg.LogStoreTimeoutTicks() {
			return state
		}
		if debugPrintHAKeeperState.CompareAndSwap(false, true) {
			l.runtime.Logger().Info("HAKeeper is running",
				zap.Uint64("next id", state.NextId))
		}
		l.healthCheck(term, state)
	default:
		panic("unknown HAKeeper state")
	}
	return state
}

func (l *store) assertHAKeeperState(s pb.HAKeeperState) {
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseGetCheckerState)
	defer cancel()
	state, err := l.readCheckerState(ctx, &hakeeper.StateQuery{StateOnly: true})
	if err != nil {
		// TODO: check whether this is temp error
		l.runtime.Logger().Error("failed to get checker state", zap.Error(err))
		return
	}
	if state.State != s {
		l.runtime.Logger().Panic("unexpected state",
			zap.String("expected", s.String()),
			zap.String("got", state.State.String()))
	}
}

func (l *store) handleBootstrapFailure() {
	panic("failed to bootstrap the cluster")
}

func (l *store) healthCheck(term uint64, state *pb.CheckerState) {
	l.assertHAKeeperState(pb.HAKeeperRunning)
	defer l.assertHAKeeperState(pb.HAKeeperRunning)
	cmds, err := l.getScheduleCommand(true, term, state)
	if err != nil {
		l.runtime.Logger().Error("failed to get check schedule commands", zap.Error(err))
		return
	}
	l.runtime.Logger().Debug(fmt.Sprintf("cluster health check generated %d schedule commands", len(cmds)))
	if len(cmds) > 0 {
		ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseHealthCheck)
		defer cancel()
		for _, cmd := range cmds {
			l.runtime.Logger().Debug("adding schedule command to hakeeper", zap.String("command", cmd.LogString()))
		}
		if err := l.addScheduleCommands(ctx, term, cmds); err != nil {
			err = moerr.AttachCause(ctx, err)
			l.runtime.Logger().Error("failed to add schedule commands", zap.Error(err))
			return
		}
	}
}

func (l *store) taskSchedule(state *pb.CheckerState) {
	l.assertHAKeeperState(pb.HAKeeperRunning)
	defer l.assertHAKeeperState(pb.HAKeeperRunning)

	switch state.TaskSchedulerState {
	case pb.TaskSchedulerCreated:
		l.registerTaskUser()
	case pb.TaskSchedulerRunning:
		l.taskScheduler.StartScheduleCronTask()
		l.taskScheduler.StartScheduleSQLTask()
		l.taskScheduler.Schedule(state.CNState, state.Tick)
	case pb.TaskSchedulerStopped:
		l.taskScheduler.StopScheduleCronTask()
		l.taskScheduler.StopScheduleSQLTask()
	default:
		panic("unknown TaskScheduler state")
	}
}

func (l *store) registerTaskUser() {
	user, ok := getTaskTableUserFromEnv()
	if !ok {
		user = randomUser()
	}

	// TODO: rename TaskTableUser to moadmin
	if err := l.setTaskTableUser(user); err != nil {
		l.runtime.Logger().Error("failed to set task table user", zap.Error(err))
	}
}

func (l *store) bootstrap(term uint64, state *pb.CheckerState) error {
	if state.LogServiceRecoveryPending && !state.LogServiceRecoveryPrepared {
		if l.bootstrapStatusLogAllowed() {
			l.runtime.Logger().Info("waiting for LogService recovery ID watermarks before bootstrap")
		}
		return nil
	}
	cmds, err := l.getScheduleCommand(false, term, state)
	if err != nil {
		if l.bootstrapStatusLogAllowed() {
			l.runtime.Logger().Error("failed to get bootstrap schedule commands", zap.Error(err))
		}
		return err
	}
	if len(cmds) > 0 {
		for _, c := range cmds {
			l.runtime.Logger().Debug("bootstrap cmd", zap.String("cmd", c.LogString()))
		}

		addFn := func() error {
			ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseLogServiceBootstrap)
			defer cancel()
			if err := l.addScheduleCommands(ctx, term, cmds); err != nil {
				err = moerr.AttachCause(ctx, err)
				l.runtime.Logger().Error("failed to add schedule commands", zap.Error(err))
				return err
			}
			return nil
		}

		timeout := time.NewTimer(time.Minute)
		defer timeout.Stop()

	LOOP:
		for {
			select {
			case <-timeout.C:
				panic("failed to add commands in bootstrap")

			default:
				if err := addFn(); err != nil {
					time.Sleep(time.Second)
				} else {
					break LOOP
				}
			}
		}

		// Bootstrap checks run more frequently while the cluster is coming up.
		// Keep the failure window based on elapsed time, rather than on the number
		// of polls. Each check performs synchronous raft and checker work, so a
		// poll-count budget would stretch when that work is slow.
		l.startBootstrapCheckBudget()
		l.bootstrapCheckTerm = term
		l.bootstrapMgr = bootstrap.NewBootstrapManager(state.ClusterInfo)
		l.assertHAKeeperState(pb.HAKeeperBootstrapCommandsReceived)
		if l.bootstrapCommandsAdded != nil {
			l.bootstrapCommandsAdded()
		}
	}
	return nil
}

func (l *store) checkBootstrap(state *pb.CheckerState) error {
	return l.checkBootstrapWithSetter(state, l.setBootstrapState)
}

func (l *store) checkBootstrapWithSetter(
	state *pb.CheckerState,
	setState func(bool) error,
) error {
	return l.checkBootstrapWithSetterAt(time.Now(), state, setState)
}

func (l *store) checkBootstrapWithSetterAt(
	now time.Time,
	state *pb.CheckerState,
	setState func(bool) error,
) error {
	if l.bootstrapCheckDeadline.IsZero() {
		// A leader can change after bootstrap commands are replicated. The new
		// leader has no local start timestamp, so establish a bounded budget when
		// it first observes the state instead of failing immediately.
		l.bootstrapCheckDeadline = now.Add(l.bootstrapCheckWindow())
	}
	if l.bootstrapMgr == nil {
		l.bootstrapMgr = bootstrap.NewBootstrapManager(state.ClusterInfo)
	}
	if !l.bootstrapMgr.CheckBootstrap(state.LogState) {
		if !now.Before(l.bootstrapCheckDeadline) {
			if err := setState(false); err != nil {
				l.logSetBootstrapStateFailure(false, err)
				return err
			}
			l.assertHAKeeperState(pb.HAKeeperBootstrapFailed)
		}
	} else {
		// Recovery status is replicated through LogStore heartbeats. Do not use
		// the leader process's local flag here: the recovery coordinator and the
		// HAKeeper leader are not guaranteed to be the same LogService pod.
		if walRecoveryPending(state) {
			if l.runtime != nil && l.bootstrapStatusLogAllowed() {
				l.runtime.Logger().Info("bootstrap complete but WAL recovery is pending")
			}
			return nil
		}
		if err := setState(true); err != nil {
			l.logSetBootstrapStateFailure(true, err)
			return err
		}
		l.assertHAKeeperState(pb.HAKeeperRunning)
	}
	return nil
}

func (l *store) logSetBootstrapStateFailure(success bool, err error) {
	if l.runtime == nil {
		return
	}
	l.runtime.Logger().Error(
		"failed to set bootstrap state",
		zap.Bool("success", success),
		zap.Error(err),
	)
}

func (l *store) setBootstrapState(success bool) error {
	state := pb.HAKeeperRunning
	if !success {
		state = pb.HAKeeperBootstrapFailed
	}
	cmd := hakeeper.GetSetStateCmd(state)
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseSetBootstrapState)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		return moerr.AttachCause(ctx, err)
	}
	if len(result.Data) >= headerSize {
		current := pb.HAKeeperState(binaryEnc.Uint32(result.Data[:headerSize]))
		if current == state {
			return nil
		}
		return moerr.NewInternalErrorf(ctx,
			"HAKeeper rejected state transition to %s, current state is %s",
			state.String(), current.String())
	}
	return nil
}

func (l *store) getCheckerState() (*pb.CheckerState, error) {
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseGetCheckerState)
	defer cancel()
	return l.getCheckerStateWithContext(ctx)
}

func (l *store) getCheckerStateWithContext(ctx context.Context) (*pb.CheckerState, error) {
	return l.readCheckerState(ctx, &hakeeper.StateQuery{})
}

func (l *store) readCheckerState(ctx context.Context, query *hakeeper.StateQuery) (*pb.CheckerState, error) {
	s, err := l.read(ctx, hakeeper.DefaultHAKeeperShardID, query)
	if err != nil {
		return &pb.CheckerState{}, moerr.AttachCause(ctx, err)
	}
	return s.(*pb.CheckerState), nil
}

func (l *store) getScheduleCommand(check bool,
	term uint64, state *pb.CheckerState) ([]pb.ScheduleCommand, error) {
	if alloc, ok := l.alloc.(*idAllocator); ok {
		alloc.discardForRestoreGeneration(state.IDWatermarkRestoreGeneration)
	}
	if l.alloc.Capacity() < minIDAllocCapacity {
		if err := l.updateIDAlloc(defaultIDBatchSize); err != nil {
			return nil, err
		}
	}

	if check {
		return l.checker.Check(l.alloc, *state, l.cfg.BootstrapConfig.StandbyEnabled), nil
	}
	m := bootstrap.NewBootstrapManager(state.ClusterInfo)
	tnState := state.TNState
	if state.LogServiceRecoveryPending {
		// A rebuilt TN replays the new Log shard only once during startup. Keep
		// TN bootstrap behind the replicated recovery barrier so that it cannot
		// observe the empty shard before restored WAL is durable.
		tnState = pb.TNState{}
	}
	return m.Bootstrap(l.cfg.UUID, l.alloc, tnState, state.LogState)
}

func (l *store) setTaskTableUser(user pb.TaskTableUser) error {
	cmd := hakeeper.GetTaskTableUserCmd(user)
	ctx, cancel := context.WithTimeoutCause(context.Background(), hakeeperDefaultTimeout, moerr.CauseSetTaskTableUser)
	defer cancel()
	session := l.nh.GetNoOPSession(hakeeper.DefaultHAKeeperShardID)
	result, err := l.propose(ctx, session, cmd)
	if err != nil {
		err = moerr.AttachCause(ctx, err)
		l.runtime.Logger().Error("failed to propose task user info", zap.Error(err))
		return err
	}
	if result.Value == uint64(pb.TaskSchedulerStopped) {
		panic("failed to set task user")
	}
	if result.Value != uint64(pb.TaskSchedulerCreated) {
		l.runtime.Logger().Error("task user info already set")
	}
	return nil
}

const (
	moAdminUser     = "mo_admin_user"
	moAdminPassword = "mo_admin_password"
)

func getTaskTableUserFromEnv() (pb.TaskTableUser, bool) {
	username, ok := os.LookupEnv(moAdminUser)
	if !ok {
		return pb.TaskTableUser{}, false
	}
	password, ok := os.LookupEnv(moAdminPassword)
	if !ok {
		return pb.TaskTableUser{}, false
	}
	if username == "" || password == "" {
		return pb.TaskTableUser{}, false
	}
	return pb.TaskTableUser{Username: username, Password: password}, true
}

func randomUser() pb.TaskTableUser {
	return pb.TaskTableUser{
		Username: uuid.NewString(),
		Password: uuid.NewString(),
	}
}
