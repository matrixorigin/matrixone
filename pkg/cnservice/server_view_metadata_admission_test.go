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

package cnservice

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/types"

	"go.uber.org/zap"

	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	mock_frontend "github.com/matrixorigin/matrixone/pkg/frontend/test"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/sysview"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type admissionRevocationMOServer struct {
	stopped      chan struct{}
	startEntered chan struct{}
	releaseStart chan struct{}
	startOnce    sync.Once
	stopOnce     sync.Once
	startCount   atomic.Int32
}

func (s *admissionRevocationMOServer) GetRoutineManager() *frontend.RoutineManager {
	return nil
}

func (s *admissionRevocationMOServer) Start() error {
	s.startCount.Add(1)
	if s.startEntered != nil {
		s.startOnce.Do(func() { close(s.startEntered) })
		<-s.releaseStart
	}
	return nil
}

func (s *admissionRevocationMOServer) Stop() error {
	s.stopOnce.Do(func() { close(s.stopped) })
	return nil
}

type blockedStopTaskRunner struct {
	*testRunner
	stopEntered chan struct{}
	releaseStop chan struct{}
}

func (r *blockedStopTaskRunner) Stop() error {
	close(r.stopEntered)
	<-r.releaseStop
	return r.testRunner.Stop()
}

type admissionCNHAKeeperClient struct {
	logservice.CNHAKeeperClient
	id          uint64
	key         string
	deadline    time.Time
	hasDeadline bool
}

func (c *admissionCNHAKeeperClient) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	c.key = key
	c.deadline, c.hasDeadline = ctx.Deadline()
	return c.id, nil
}

func viewMetadataLifecycleGateTestResult() executor.Result {
	result := executor.NewMemResult(nil, nil)
	result.NewBatchWithRowCount(1)
	return result.GetResult()
}

type admissionRollbackJoiningExecutor struct {
	executor.SQLExecutor
}

func (e *admissionRollbackJoiningExecutor) ExecTxn(
	ctx context.Context,
	execFunc func(executor.TxnExecutor) error,
	opts executor.Options,
) error {
	return errors.Join(e.SQLExecutor.ExecTxn(ctx, execFunc, opts), nil)
}

type admissionStartLockService struct {
	lockservice.LockService
}

func (*admissionStartLockService) Close() error {
	return nil
}

type admissionStartQueryService struct {
	queryservice.QueryService
	started     chan struct{}
	startedOnce sync.Once
	startErr    error
}

func (s *admissionStartQueryService) Start() error {
	if s.started != nil {
		s.startedOnce.Do(func() { close(s.started) })
	}
	return s.startErr
}

func (*admissionStartQueryService) Close() error {
	return nil
}

func newViewMetadataAdmissionStartService(
	t *testing.T,
	boot *testBootService,
	sqlExecutor executor.SQLExecutor,
	discoveryTimeout time.Duration,
) *service {
	t.Helper()
	serviceID := strings.ReplaceAll(t.Name(), "/", "-")
	runtime.SetupServiceBasedRuntime(serviceID, runtime.DefaultRuntime())
	cfg := &Config{UUID: serviceID, AutomaticUpgrade: true}
	cfg.HAKeeper.DiscoveryTimeout.Duration = discoveryTimeout
	s := &service{
		cfg:                             cfg,
		logger:                          zap.NewNop(),
		server:                          closeOnlyRPCServer{},
		mo:                              closeErrorMOServer{},
		cancelMoServerFunc:              func() {},
		lockService:                     &admissionStartLockService{},
		queryService:                    &admissionStartQueryService{},
		sqlExecutor:                     existingSystemViewsExecutor{sqlExecutor},
		bootstrapService:                boot,
		stopper:                         stopper.NewStopper("view-metadata-admission-start"),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Epoch:                5,
		RevalidationRequired: true,
		Generation:           11,
		Admitted:             true,
	})
	return s
}

func TestCNStartsQueryServiceBeforeViewMetadataAdmission(t *testing.T) {
	started := make(chan struct{})
	var fenceBeforeQuery atomic.Bool
	sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		select {
		case <-started:
		default:
			fenceBeforeQuery.Store(true)
		}
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s := newViewMetadataAdmissionStartService(t, &testBootService{}, sqlExecutor, time.Second)
	s.queryService = &admissionStartQueryService{started: started}
	t.Cleanup(func() { _ = s.Close() })

	require.NoError(t, s.Start())
	require.False(t, fenceBeforeQuery.Load(),
		"catalog admission must not run before the internal QueryService is reachable")
}

func TestCNStartPropagatesQueryServiceStartFailure(t *testing.T) {
	startErr := errors.New("query service start failed")
	s := newViewMetadataAdmissionStartService(
		t,
		&testBootService{},
		executor.NewMemExecutor(func(string) (executor.Result, error) {
			return executor.Result{}, nil
		}),
		time.Second,
	)
	s.queryService = &admissionStartQueryService{startErr: startErr}
	t.Cleanup(func() { _ = s.Close() })

	require.ErrorIs(t, s.Start(), startErr)
}

func TestCNViewMetadataAdmissionGenerationLifecycle(t *testing.T) {
	serviceID := "cn-admission-generation-lifecycle"
	runtime.SetupServiceBasedRuntime(serviceID, runtime.DefaultRuntime())
	client := &admissionCNHAKeeperClient{id: 17}
	cfg := &Config{UUID: serviceID}
	cfg.HAKeeper.DiscoveryTimeout.Duration = 5 * time.Second
	s := &service{
		cfg:             cfg,
		_hakeeperClient: client,
	}

	require.NoError(t, s.initViewMetadataAdmission(context.Background()))
	require.Equal(t, viewMetadataAdmissionGenerationKey, client.key)
	require.True(t, client.hasDeadline)
	require.Positive(t, time.Until(client.deadline))
	require.LessOrEqual(t, time.Until(client.deadline), 5*time.Second)
	require.Equal(t, uint64(17), s.viewMetadataAdmissionGeneration)
	value, ok := runtime.ServiceRuntime(serviceID).GetGlobalVariables(
		compile.ViewMetadataEpochFenceRuntimeKey)
	require.True(t, ok)
	require.Same(t, s.viewMetadataEpochFence, value)

	s.closeViewMetadataAdmission()
	_, ok = runtime.ServiceRuntime(serviceID).GetGlobalVariables(
		compile.ViewMetadataEpochFenceRuntimeKey)
	require.False(t, ok)
	_, err := s.viewMetadataEpochFence.Acquire(context.Background())
	require.ErrorIs(t, err, context.Canceled)
}

func TestCNViewMetadataAdmissionFencesCatalogBeforeReady(t *testing.T) {
	var statements atomic.Int64
	s := &service{
		cfg:                             &Config{},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 7,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
		heartbeatWakeup:                 make(chan struct{}, 1),
	}
	s.sqlExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		require.Empty(t, s.heartbeatWakeup, "catalog work must complete before its success notification")
		statements.Add(1)
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s.viewMetadataCatalogFenceReady.Store(true)
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Preparing:            true,
		Epoch:                3,
		RevalidationRequired: true,
		Generation:           7,
		Admitted:             true,
	})

	require.NoError(t, s.waitForViewMetadataAdmission())
	require.False(t, s.viewMetadataIngressReady.Load(),
		"admission alone must not publish CN ingress")
	require.Equal(t, uint64(3), s.viewMetadataEpochFence.Epoch())
	require.Equal(t, uint64(3), s.viewMetadataCatalogFencedEpoch.Load())
	require.Positive(t, statements.Load())
	require.Len(t, s.heartbeatWakeup, 1)
}

func TestCNViewMetadataCatalogFenceShortcuts(t *testing.T) {
	snapshot := &logservicepb.ViewMetadataAdmission{
		Epoch:                3,
		RevalidationRequired: true,
	}

	t.Run("authority already fenced", func(t *testing.T) {
		s := &service{heartbeatWakeup: make(chan struct{}, 1)}
		copy := *snapshot
		copy.CatalogFencedEpoch = copy.Epoch
		require.NoError(t, s.fenceViewMetadataCatalog(context.Background(), &copy))
		require.Equal(t, copy.Epoch, s.viewMetadataCatalogFencedEpoch.Load())
		require.Len(t, s.heartbeatWakeup, 1, "publish the newly observed epoch without waiting for the periodic heartbeat")
		<-s.heartbeatWakeup
		require.NoError(t, s.fenceViewMetadataCatalog(context.Background(), &copy))
		copy.Epoch--
		require.NoError(t, s.fenceViewMetadataCatalog(context.Background(), &copy))
		require.Empty(t, s.heartbeatWakeup, "unchanged or older snapshots must not create a heartbeat loop")
	})

	t.Run("executor not ready", func(t *testing.T) {
		s := &service{heartbeatWakeup: make(chan struct{}, 1)}
		require.NoError(t, s.fenceViewMetadataCatalog(context.Background(), snapshot))
		require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
		require.Empty(t, s.heartbeatWakeup)
	})
}

func TestCNViewMetadataAdmissionRejectsUnknownPersistedExpressionProtocol(t *testing.T) {
	s := &service{
		cfg:                             &Config{UUID: "legacy-cn"},
		viewMetadataAdmissionGeneration: 9,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
	}
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Generation: 9,
		Admitted:   true,
	})

	ok, _, err := s.acceptViewMetadataAdmissionSnapshot(
		&logservicepb.ViewMetadataAdmission{
			Generation: 9,
			Admitted:   true,
			PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCLatestVersion + 1),
		}, false, false, nil, 0)
	require.False(t, ok)
	require.ErrorContains(t, err, "requires persisted expression protocol version")

	ok, _, err = s.acceptViewMetadataAdmissionSnapshot(
		&logservicepb.ViewMetadataAdmission{
			Generation: 9,
			Admitted:   true,
			PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCLatestVersion),
		}, false, false, nil, 0)
	require.True(t, ok)
	require.NoError(t, err)
}

func TestCNApplyViewMetadataAdmissionFutureFloorFailsClosedBeforeAdvance(t *testing.T) {
	serviceID := "cn-future-floor-early-gate"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() {
		if value, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolFloor); ok {
			rt.CompareAndDeleteGlobalVariables(runtime.PersistedExpressionProtocolFloor, value)
		}
	})
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolFloor, int64(0))
	s := &service{
		cfg:                             &Config{UUID: serviceID},
		viewMetadataAdmissionGeneration: 9,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Enabled:    true,
		Epoch:      3,
		Generation: 9,
		Admitted:   true,
		Ready:      true,
	})
	err := s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Enabled:    true,
		Epoch:      4,
		Generation: 9,
		Admitted:   true,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCLatestVersion + 1),
	})
	require.ErrorContains(t, err, "requires persisted expression protocol version")
	require.Zero(t, s.viewMetadataEpochFence.Epoch())
	poisoned := s.viewMetadataAdmission.Load()
	require.NotNil(t, poisoned)
	require.False(t, poisoned.Admitted)
	require.False(t, poisoned.Ready)
}

func TestCNApplyViewMetadataAdmissionPublishesDurableFloorBeforeFence(t *testing.T) {
	serviceID := "cn-future-floor-publish-order"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() {
		if value, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolFloor); ok {
			rt.CompareAndDeleteGlobalVariables(runtime.PersistedExpressionProtocolFloor, value)
		}
	})
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolFloor, int64(0))
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor, int64(0))
	t.Cleanup(func() {
		if value, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor); ok {
			rt.CompareAndDeleteGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor, value)
		}
	})
	s := &service{
		cfg:                             &Config{UUID: serviceID},
		viewMetadataAdmissionGeneration: 9,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
	}
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Enabled:    true,
		Preparing:  true,
		Epoch:      2,
		Generation: 9,
		Admitted:   true,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion72),
	}))
	floor, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolFloor)
	require.True(t, ok)
	require.Equal(t, int64(defines.MORPCVersion72), floor)
	authoringFloor, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Zero(t, authoringFloor,
		"a preparing snapshot publishes the read floor but not the authoring floor")
	require.Equal(t, uint64(2), s.viewMetadataEpochFence.Epoch())
}

func TestCNViewMetadataAdmissionSeparatesReadAndAuthoringFloors(t *testing.T) {
	serviceID := "cn-admission-read-authoring-floor"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() {
		for _, name := range []string{
			runtime.PersistedExpressionProtocolFloor,
			runtime.PersistedExpressionProtocolAuthoringFloor,
		} {
			if value, ok := rt.GetGlobalVariables(name); ok {
				rt.CompareAndDeleteGlobalVariables(name, value)
			}
		}
	})
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolFloor, int64(0))
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor, int64(0))
	s := &service{
		cfg:                             &Config{UUID: serviceID},
		viewMetadataAdmissionGeneration: 9,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}

	// Phase one installs the durable read/revalidation floor while the
	// admission snapshot is still Preparing. Existing marked definitions can
	// therefore be regenerated, but no new definition may be authored.
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Preparing:            true,
		Epoch:                1,
		Generation:           9,
		RevalidationRequired: true,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion72),
	}))
	readFloor, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolFloor)
	require.True(t, ok)
	require.Equal(t, int64(defines.MORPCVersion72), readFloor)
	authoringFloor, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Zero(t, authoringFloor,
		"a Preparing snapshot must not open the local authoring gate")

	// Phase two is the first point at which this CN is enabled, admitted, and
	// catalog-fenced. Only then may it author the new protocol's metadata.
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Ready:                false,
		Admitted:             true,
		Epoch:                1,
		Generation:           9,
		RevalidationRequired: true,
		CatalogFencedEpoch:   1,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion72),
	}))
	authoringFloor, ok = rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Equal(t, int64(defines.MORPCVersion72), authoringFloor)
}

func TestCNViewMetadataAdmissionPendingActivationClosesAuthoringAfterRecovery(t *testing.T) {
	serviceID := "cn-admission-pending-authoring-floor"
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime(serviceID, rt)
	t.Cleanup(func() {
		for _, name := range []string{
			runtime.PersistedExpressionProtocolFloor,
			runtime.PersistedExpressionProtocolAuthoringFloor,
		} {
			if value, ok := rt.GetGlobalVariables(name); ok {
				rt.CompareAndDeleteGlobalVariables(name, value)
			}
		}
	})
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolFloor, int64(0))
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor, int64(0))
	s := &service{
		cfg:                             &Config{UUID: serviceID},
		viewMetadataAdmissionGeneration: 9,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
	}

	// An earlier acknowledged epoch opened the authoring gate.
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Ready:                true,
		Admitted:             true,
		Epoch:                2,
		Generation:           9,
		RevalidationRequired: true,
		CatalogFencedEpoch:   2,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion72),
	}))
	authoringFloor, ok := rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Equal(t, int64(defines.MORPCVersion72), authoringFloor)

	// A rejected floor raise can carry the old enabled/ready/authoring shape
	// plus the new durable floor. The pending bit must close authoring even
	// after the snapshot is serialized and recovered by this CN.
	pending := &logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Ready:                true,
		Admitted:             true,
		Epoch:                2,
		Generation:           9,
		RevalidationRequired: true,
		CatalogFencedEpoch:   2,
		PersistedExpressionRequiredProtocolVersion:   uint64(defines.MORPCVersion72 + 1),
		PersistedExpressionProtocolActivationPending: true,
	}
	encoded, err := pending.Marshal()
	require.NoError(t, err)
	recovered := new(logservicepb.ViewMetadataAdmission)
	require.NoError(t, recovered.Unmarshal(encoded))
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), recovered))
	authoringFloor, ok = rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Zero(t, authoringFloor,
		"pending activation must keep the upgraded CN from authoring new metadata")

	// Only the completed new epoch/catalog fence may reopen authoring.
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Ready:                true,
		Admitted:             true,
		Epoch:                3,
		Generation:           9,
		RevalidationRequired: true,
		CatalogFencedEpoch:   3,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion72 + 1),
	}))
	authoringFloor, ok = rt.GetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor)
	require.True(t, ok)
	require.Equal(t, int64(defines.MORPCVersion72+1), authoringFloor)
}

func TestViewMetadataCatalogFenceRetryable(t *testing.T) {
	refreshCtx, cancel := context.WithTimeoutCause(t.Context(), 0, moerr.CauseRefresh)
	defer cancel()
	refreshDeadline := moerr.AttachCause(refreshCtx, refreshCtx.Err())
	missingTable := moerr.NewNoSuchTableNoCtx("mo_catalog", "t")
	missingDatabase := moerr.NewBadDBNoCtx("mo_catalog")
	txnRetry := moerr.NewTxnNeedRetryNoCtx()
	txnRetryWithDefChanged := moerr.NewTxnNeedRetryWithDefChangedNoCtx()
	rollbackErr := errors.New("rollback failed")
	tests := []struct {
		name               string
		err                error
		upgradeOwnerActive bool
		want               bool
	}{
		{name: "missing table without owner", err: missingTable, want: true},
		{name: "missing database without owner", err: missingDatabase, want: true},
		{name: "rollback joined missing table", err: errors.Join(missingTable, nil), want: true},
		{name: "wrapped rollback join", err: fmt.Errorf("transaction failed: %w", errors.Join(missingDatabase, nil)), want: true},
		{name: "deadline without owner", err: context.DeadlineExceeded, want: false},
		{name: "deadline with owner", err: context.DeadlineExceeded, upgradeOwnerActive: true, want: true},
		{name: "attached refresh deadline", err: refreshDeadline, upgradeOwnerActive: true, want: true},
		{name: "wrapped refresh deadline", err: fmt.Errorf("fence: %w", refreshDeadline), upgradeOwnerActive: true, want: true},
		{name: "repeated attachment", err: moerr.AttachCause(refreshCtx, refreshDeadline), upgradeOwnerActive: true, want: true},
		{name: "wrapped diagnostic", err: errors.Join(context.DeadlineExceeded, fmt.Errorf("refresh: %w", moerr.CauseRefresh)), upgradeOwnerActive: true, want: true},
		{name: "attached deadline without owner", err: refreshDeadline, want: false},
		{name: "diagnostic alone", err: moerr.CauseRefresh, upgradeOwnerActive: true, want: false},
		{name: "wrapped diagnostic alone", err: fmt.Errorf("refresh: %w", moerr.CauseRefresh), upgradeOwnerActive: true, want: false},
		{name: "same text is not a diagnostic", err: errors.Join(context.DeadlineExceeded, moerr.NewInternalErrorNoCtx("cluster refresh")), upgradeOwnerActive: true, want: false},
		{name: "refresh and rollback failure", err: errors.Join(refreshDeadline, rollbackErr), upgradeOwnerActive: true, want: false},
		{name: "refresh and cancellation", err: errors.Join(refreshDeadline, context.Canceled), upgradeOwnerActive: true, want: false},
		{name: "refresh and uncertain commit", err: errors.Join(refreshDeadline, moerr.NewTxnUnknown(t.Context(), "fence")), upgradeOwnerActive: true, want: false},
		{name: "backend unavailable without owner", err: moerr.NewBackendCannotConnectNoCtx("departed lock owner"), want: true},
		{name: "txn retry without owner", err: txnRetry, want: false},
		{name: "txn retry with owner", err: txnRetry, upgradeOwnerActive: true, want: true},
		{
			name:               "txn retry with definition change and owner",
			err:                fmt.Errorf("fence failed: %w", txnRetryWithDefChanged),
			upgradeOwnerActive: true,
			want:               true,
		},
		{name: "unknown commit without owner", err: moerr.NewTxnUnknown(context.Background(), "fence"), want: false},
		{name: "unknown commit with owner", err: moerr.NewTxnUnknown(context.Background(), "fence"), upgradeOwnerActive: true, want: false},
		{name: "owner cancellation", err: context.Canceled, upgradeOwnerActive: true, want: false},
		{name: "other failure", err: errors.New("executor failed"), upgradeOwnerActive: true, want: false},
		{
			name:               "readiness plus rollback failure",
			err:                errors.Join(missingTable, rollbackErr),
			upgradeOwnerActive: true,
			want:               false,
		},
		{
			name:               "txn retry plus rollback failure",
			err:                errors.Join(txnRetry, rollbackErr),
			upgradeOwnerActive: true,
			want:               false,
		},
		{
			name: "backend unavailable plus rollback failure",
			err: errors.Join(
				moerr.NewBackendCannotConnectNoCtx("departed lock owner"),
				rollbackErr,
			),
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			require.Equal(t, test.want,
				viewMetadataCatalogFenceRetryable(test.err, test.upgradeOwnerActive))
		})
	}
}

func TestCNViewMetadataAdmissionDefersCatalogFenceWhileUpgradePending(t *testing.T) {
	tests := []struct {
		name               string
		refreshGatePresent bool
	}{
		{name: "neither table exists"},
		{name: "only dependencies exists"},
		{name: "only refresh exists", refreshGatePresent: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var statements atomic.Int64
			s := &service{
				cfg:                             &Config{},
				logger:                          zap.NewNop(),
				viewMetadataAdmissionGeneration: 7,
				viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
				viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
			}
			s.sqlExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				statements.Add(1)
				if sql == catalog.ViewMetadataLifecycleGateSQL {
					if test.refreshGatePresent {
						return viewMetadataLifecycleGateTestResult(), nil
					}
					return executor.Result{}, nil
				}
				return executor.Result{}, moerr.NewNoSuchTableNoCtx(
					"mo_catalog", "mo_view_dependencies")
			})
			s.viewMetadataCatalogFenceReady.Store(true)

			require.NoError(t, s.applyViewMetadataAdmission(context.Background(),
				&logservicepb.ViewMetadataAdmission{
					Enabled:              true,
					Epoch:                3,
					RevalidationRequired: true,
					Generation:           7,
					Admitted:             true,
				}))
			require.Positive(t, statements.Load())
			require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load(),
				"an incomplete lifecycle catalog must never be acknowledged as fenced")
		})
	}
}

func TestCNViewMetadataAdmissionWaitsForCatalogUpgradeCommit(t *testing.T) {
	const cnCount = 2
	catalogCommitted := &atomic.Bool{}
	releasePendingAttempts := make(chan struct{})
	var releaseOnce sync.Once
	releasePending := func() { releaseOnce.Do(func() { close(releasePendingAttempts) }) }
	t.Cleanup(releasePending)
	attempted := make([]chan struct{}, cnCount)
	services := make([]*service, cnCount)
	done := make(chan error, cnCount)

	for i := range cnCount {
		attempted[i] = make(chan struct{})
		var attemptOnce sync.Once
		s := &service{
			cfg:                             &Config{UUID: fmt.Sprintf("catalog-upgrade-cn-%d", i)},
			logger:                          zap.NewNop(),
			viewMetadataAdmissionGeneration: 11,
			viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
			viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
		}
		s.cfg.HAKeeper.DiscoveryTimeout.Duration = 5 * time.Second
		s.sqlExecutor = &admissionRollbackJoiningExecutor{
			SQLExecutor: executor.NewMemExecutor(func(sql string) (executor.Result, error) {
				if !catalogCommitted.Load() {
					attemptOnce.Do(func() { close(attempted[i]) })
					<-releasePendingAttempts
					return executor.Result{}, nil
				}
				if sql == catalog.ViewMetadataLifecycleGateSQL {
					return viewMetadataLifecycleGateTestResult(), nil
				}
				return executor.Result{}, nil
			}),
		}
		s.viewMetadataCatalogFenceReady.Store(true)
		s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
			Enabled:              true,
			Epoch:                5,
			RevalidationRequired: true,
			Generation:           11,
			Admitted:             true,
		})
		services[i] = s
		go func() { done <- s.waitForViewMetadataAdmission() }()
	}

	for i := range cnCount {
		select {
		case <-attempted[i]:
		case <-time.After(time.Second):
			t.Fatalf("CN %d did not reach the pre-upgrade catalog fence", i)
		}
	}
	select {
	case err := <-done:
		t.Fatalf("CN admission completed before the catalog upgrade committed: %v", err)
	default:
	}

	catalogCommitted.Store(true)
	releasePending()
	for range cnCount {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(3 * time.Second):
			t.Fatal("CN admission did not retry after the catalog upgrade committed")
		}
	}
	for i, s := range services {
		require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load(),
			"CN %d did not durably fence the upgraded catalog", i)
	}
}

func TestCNViewMetadataAdmissionRejectsStaleFencedSnapshot(t *testing.T) {
	oldFenceEntered := make(chan struct{})
	newFenceEntered := make(chan struct{})
	releaseOldFence := make(chan struct{})
	releaseNewFence := make(chan struct{})
	var releaseOldOnce sync.Once
	var releaseNewOnce sync.Once
	releaseOld := func() { releaseOldOnce.Do(func() { close(releaseOldFence) }) }
	releaseNew := func() { releaseNewOnce.Do(func() { close(releaseNewFence) }) }
	t.Cleanup(func() {
		releaseOld()
		releaseNew()
	})

	var gateAttempts atomic.Int64
	s := &service{
		cfg:                             &Config{UUID: "stale-fenced-snapshot"},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.cfg.HAKeeper.DiscoveryTimeout.Duration = 5 * time.Second
	s.sqlExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			switch gateAttempts.Add(1) {
			case 1:
				close(oldFenceEntered)
				<-releaseOldFence
			case 2:
				close(newFenceEntered)
				<-releaseNewFence
			}
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s.viewMetadataCatalogFenceReady.Store(true)
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Epoch:                5,
		RevalidationRequired: true,
		Generation:           11,
		Admitted:             true,
	})

	done := make(chan error, 1)
	go func() { done <- s.waitForViewMetadataAdmission() }()
	select {
	case <-oldFenceEntered:
	case <-time.After(time.Second):
		t.Fatal("startup waiter did not begin fencing the old epoch")
	}

	newSnapshot := &logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Epoch:                6,
		RevalidationRequired: true,
		Generation:           11,
		Admitted:             false,
	}
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), newSnapshot))
	releaseOld()
	select {
	case err := <-done:
		t.Fatalf("startup accepted the stale admitted snapshot: %v", err)
	case <-newFenceEntered:
	}
	require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
	require.Equal(t, uint64(6), s.viewMetadataAdmission.Load().Epoch)
	require.False(t, s.viewMetadataAdmission.Load().Admitted)

	newSnapshot.Admitted = true
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), newSnapshot))
	releaseNew()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("startup did not accept the current fenced and admitted epoch")
	}
	require.Equal(t, uint64(6), s.viewMetadataCatalogFencedEpoch.Load())
}

func TestCNViewMetadataAdmissionLinearizesFinalIngressHandoff(t *testing.T) {
	handoffValidated := make(chan struct{})
	releaseHandoff := make(chan struct{})
	newFenceEntered := make(chan struct{})
	releaseNewFence := make(chan struct{})
	var releaseHandoffOnce sync.Once
	var releaseNewFenceOnce sync.Once
	releaseValidatedHandoff := func() { releaseHandoffOnce.Do(func() { close(releaseHandoff) }) }
	releaseFence := func() { releaseNewFenceOnce.Do(func() { close(releaseNewFence) }) }
	t.Cleanup(func() {
		releaseValidatedHandoff()
		releaseFence()
	})

	s := &service{
		cfg:                             &Config{UUID: "linearized-admission-handoff"},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.cfg.HAKeeper.DiscoveryTimeout.Duration = 5 * time.Second
	s.sqlExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			close(newFenceEntered)
			<-releaseNewFence
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s.viewMetadataCatalogFenceReady.Store(true)
	require.NoError(t, s.viewMetadataEpochFence.Advance(context.Background(), 5))
	s.viewMetadataCatalogFencedEpoch.Store(5)
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Epoch:                5,
		RevalidationRequired: true,
		Generation:           11,
		Admitted:             true,
	})
	var handoffOnce sync.Once
	s.beforeViewMetadataAdmissionHandoff = func() {
		handoffOnce.Do(func() { close(handoffValidated) })
		<-releaseHandoff
	}

	waitDone := make(chan error, 1)
	go func() { waitDone <- s.waitForViewMetadataIngressAdmission() }()
	select {
	case <-handoffValidated:
	case <-time.After(time.Second):
		t.Fatal("startup did not reach final admission handoff")
	}

	applyDone := make(chan error, 1)
	go func() {
		applyDone <- s.applyViewMetadataAdmission(context.Background(), &logservicepb.ViewMetadataAdmission{
			Enabled:              true,
			Epoch:                6,
			RevalidationRequired: true,
			Generation:           11,
			Admitted:             false,
		})
	}()
	require.Eventually(t, func() bool {
		return s.viewMetadataEpochFence.Epoch() == 6 &&
			s.viewMetadataAdmissionMuWaiters.Load() == 1
	}, time.Second, time.Millisecond, "updater did not block acquiring the snapshot publication mutex")
	select {
	case err := <-applyDone:
		t.Fatalf("new snapshot publication bypassed the final handoff: %v", err)
	default:
	}
	require.Equal(t, uint64(5), s.viewMetadataAdmission.Load().Epoch)

	releaseValidatedHandoff()
	select {
	case err := <-waitDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("final admission handoff did not complete")
	}
	require.True(t, s.viewMetadataIngressReady.Load())
	select {
	case <-newFenceEntered:
	case <-time.After(time.Second):
		t.Fatal("post-handoff snapshot skipped its catalog fence")
	}
	require.Equal(t, uint64(6), s.viewMetadataAdmission.Load().Epoch)
	require.False(t, s.viewMetadataCatalogFenceStartupWaiting.Load())

	releaseFence()
	select {
	case err := <-applyDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("post-handoff snapshot did not finish catalog fencing")
	}
	require.Equal(t, uint64(6), s.viewMetadataCatalogFencedEpoch.Load())
}

func TestViewMetadataCatalogFenceRetryDelayIsBoundedAndJittered(t *testing.T) {
	base := viewMetadataCatalogFenceInitialRetryDelay
	var previous time.Duration
	for attempt := uint32(0); attempt < 20; attempt++ {
		delay := viewMetadataCatalogFenceRetryDelay("cn-a", attempt)
		require.GreaterOrEqual(t, delay, base*4/5)
		require.LessOrEqual(t, delay, base*6/5)
		require.LessOrEqual(t, delay, viewMetadataCatalogFenceMaxRetryDelay)
		if attempt <= 4 {
			require.Greater(t, delay, previous)
		}
		previous = delay
		if base < viewMetadataCatalogFenceMaxRetryDelay/2 {
			base *= 2
		}
	}
	require.NotEqual(t,
		viewMetadataCatalogFenceRetryDelay("cn-a", 0),
		viewMetadataCatalogFenceRetryDelay("cn-b", 0))
}

func TestServiceStartWaitsForCatalogUpgradePastDiscoveryDeadline(t *testing.T) {
	const discoveryTimeout = 20 * time.Millisecond
	var catalogCommitted atomic.Bool
	var catalogAttempts atomic.Int64
	catalogAttempted := make(chan struct{})
	var attemptOnce sync.Once
	boot := &testBootService{}
	sqlExecutor := &admissionRollbackJoiningExecutor{
		SQLExecutor: executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			if sql == catalog.ViewMetadataLifecycleGateSQL {
				// Count fence attempts, not the SQL prefix used to acquire its gates.
				catalogAttempts.Add(1)
				if !catalogCommitted.Load() {
					attemptOnce.Do(func() { close(catalogAttempted) })
					return executor.Result{}, nil
				}
				return viewMetadataLifecycleGateTestResult(), nil
			}
			return executor.Result{}, nil
		}),
	}
	s := newViewMetadataAdmissionStartService(t, boot, sqlExecutor, discoveryTimeout)
	startDone := make(chan error, 1)
	go func() { startDone <- s.Start() }()
	t.Cleanup(func() {
		catalogCommitted.Store(true)
		s.notifyViewMetadataAdmissionUpdated()
		_ = s.Close()
	})

	select {
	case <-catalogAttempted:
	case <-time.After(time.Second):
		t.Fatal("Start did not reach the pre-upgrade catalog fence")
	}
	for range 3 {
		require.NoError(t, s.applyViewMetadataAdmission(context.Background(), s.viewMetadataAdmission.Load()))
	}
	select {
	case err := <-startDone:
		t.Fatalf("Start returned before the upgrade owner deadline: %v", err)
	case <-time.After(2 * discoveryTimeout):
	}
	require.Equal(t, int64(1), catalogAttempts.Load(),
		"heartbeat updates must not bypass the startup catalog backoff")

	catalogCommitted.Store(true)
	select {
	case err := <-startDone:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not converge after the catalog upgrade committed")
	}
	require.True(t, s.viewMetadataIngressReady.Load())
	require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
}

func TestServiceStartRetriesTransientCatalogFenceErrors(t *testing.T) {
	refreshCtx, cancel := context.WithTimeoutCause(t.Context(), 0, moerr.CauseRefresh)
	defer cancel()
	tests := []struct {
		name string
		err  error
	}{
		{name: "deadline", err: context.DeadlineExceeded},
		{name: "attached refresh deadline", err: moerr.AttachCause(refreshCtx, refreshCtx.Err())},
		{name: "backend unavailable", err: moerr.NewBackendCannotConnectNoCtx("departed lock owner")},
		{name: "txn retry", err: moerr.NewTxnNeedRetryNoCtx()},
		{name: "txn retry with definition change", err: moerr.NewTxnNeedRetryWithDefChangedNoCtx()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			const discoveryTimeout = 20 * time.Millisecond
			var catalogReady atomic.Bool
			catalogAttempted := make(chan struct{})
			var attemptOnce sync.Once
			sqlExecutor := &admissionRollbackJoiningExecutor{
				SQLExecutor: executor.NewMemExecutor(func(sql string) (executor.Result, error) {
					if sql == catalog.ViewMetadataLifecycleGateSQL {
						if !catalogReady.Load() {
							attemptOnce.Do(func() { close(catalogAttempted) })
							return executor.Result{}, test.err
						}
						return viewMetadataLifecycleGateTestResult(), nil
					}
					return executor.Result{}, nil
				}),
			}
			s := newViewMetadataAdmissionStartService(t, &testBootService{}, sqlExecutor, discoveryTimeout)
			startDone := make(chan error, 1)
			go func() { startDone <- s.Start() }()
			t.Cleanup(func() {
				catalogReady.Store(true)
				s.notifyViewMetadataAdmissionUpdated()
				_ = s.Close()
			})

			select {
			case <-catalogAttempted:
			case <-time.After(time.Second):
				t.Fatal("Start did not execute the catalog fence")
			}
			select {
			case err := <-startDone:
				t.Fatalf("transient catalog fence error terminated Start: %v", err)
			case <-time.After(2 * discoveryTimeout):
			}

			catalogReady.Store(true)
			select {
			case err := <-startDone:
				require.NoError(t, err)
			case <-time.After(2 * time.Second):
				t.Fatal("Start did not retry the transient catalog fence error")
			}
			require.True(t, s.viewMetadataIngressReady.Load())
			require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
		})
	}
}

func TestServiceStartRejectsMixedCatalogFenceRollbackFailure(t *testing.T) {
	refreshCtx, cancel := context.WithTimeoutCause(t.Context(), 0, moerr.CauseRefresh)
	defer cancel()
	for _, test := range []struct {
		name string
		err  error
	}{
		{"transaction retry", moerr.NewTxnNeedRetryNoCtx()},
		{"attached refresh deadline", moerr.AttachCause(refreshCtx, refreshCtx.Err())},
	} {
		t.Run(test.name, func(t *testing.T) {
			rollbackErr := errors.New("catalog fence rollback failed")
			mixedErr := errors.Join(test.err, rollbackErr)
			catalogAttempted := make(chan struct{})
			var attemptOnce sync.Once
			sqlExecutor := &admissionRollbackJoiningExecutor{
				SQLExecutor: executor.NewMemExecutor(func(string) (executor.Result, error) {
					attemptOnce.Do(func() { close(catalogAttempted) })
					return executor.Result{}, mixedErr
				}),
			}
			s := newViewMetadataAdmissionStartService(t, &testBootService{}, sqlExecutor, time.Second)
			startDone := make(chan error, 1)
			go func() { startDone <- s.Start() }()
			t.Cleanup(func() { _ = s.Close() })

			select {
			case <-catalogAttempted:
			case <-time.After(time.Second):
				t.Fatal("Start did not execute the catalog fence")
			}
			select {
			case err := <-startDone:
				require.ErrorIs(t, err, rollbackErr)
			case <-time.After(time.Second):
				t.Fatal("mixed rollback failure did not fail closed")
			}
			require.False(t, s.viewMetadataIngressReady.Load())
			require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
		})
	}
}

func TestServiceStartPropagatesHeartbeatFenceFailureDuringUpgrade(t *testing.T) {
	terminal := errors.New("terminal catalog fence failure")
	var failure atomic.Int32
	boot := &gatedBootstrapService{
		testBootService: &testBootService{bootstrapUpgradeHook: func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}},
		observed: make(chan struct{}),
	}
	sqlExecutor := executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			switch failure.Load() {
			case 1:
				return executor.Result{}, moerr.NewTxnNeedRetryNoCtx()
			case 2:
				return executor.Result{}, terminal
			}
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s := newViewMetadataAdmissionStartService(t, boot.testBootService, sqlExecutor, time.Second)
	s.bootstrapService = boot
	done := make(chan error, 1)
	go func() { done <- s.Start() }()
	t.Cleanup(func() { _ = s.Close() })
	select {
	case <-boot.observed:
	case <-time.After(time.Second):
		t.Fatal("startup did not reach the upgrade wait")
	}
	require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
	snapshot := &logservicepb.ViewMetadataAdmission{Enabled: true, Epoch: 6, RevalidationRequired: true, Generation: 11, Admitted: true}
	failure.Store(1)
	require.NoError(t, s.applyViewMetadataAdmission(t.Context(), snapshot))
	select {
	case err := <-done:
		t.Fatalf("retryable fence failure stopped startup: %v", err)
	default:
	}
	failure.Store(2)
	require.ErrorIs(t, s.applyViewMetadataAdmission(t.Context(), snapshot), terminal)
	select {
	case err := <-done:
		require.ErrorIs(t, err, terminal)
	case <-time.After(time.Second):
		t.Fatal("terminal heartbeat fence failure did not stop startup")
	}
	require.False(t, s.viewMetadataIngressReady.Load())
	require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
	require.Equal(t, 1, boot.closeCount)
}

func TestHeartbeatFenceFailureFromSupersededEpochDoesNotCancelStartup(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	terminal := errors.New("old epoch fence failure")
	s := newViewMetadataAdmissionStartService(t, &testBootService{}, executor.NewMemExecutor(func(string) (executor.Result, error) {
		close(entered)
		<-release
		return executor.Result{}, terminal
	}), time.Second)
	s.startCtx, s.startCancel = context.WithCancelCause(t.Context())
	s.startInProgress = true
	s.startUpgradeActive = true
	s.viewMetadataCatalogFenceReady.Store(true)
	done := make(chan error, 1)
	go func() {
		done <- s.applyViewMetadataAdmission(t.Context(), &logservicepb.ViewMetadataAdmission{Generation: 11, Epoch: 5, Enabled: true, RevalidationRequired: true})
	}()
	<-entered
	require.NoError(t, s.applyViewMetadataAdmission(t.Context(), &logservicepb.ViewMetadataAdmission{Generation: 11, Epoch: 6, Enabled: true}))
	releaseOnce.Do(func() { close(release) })
	require.ErrorIs(t, <-done, terminal)
	require.NoError(t, s.startCtx.Err())
	s.startCancel(nil)
	require.NoError(t, s.Close())
}

func TestCNViewMetadataCatalogFenceCancellationRetainsClosedIngress(t *testing.T) {
	refreshCtx, cancelRefresh := context.WithTimeoutCause(t.Context(), 0, moerr.CauseRefresh)
	defer cancelRefresh()
	owner, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	s := newAdmissionOwnerTestService(t, owner, make(chan error, 1))
	s.sqlExecutor = executor.NewMemExecutor(func(string) (executor.Result, error) {
		cancelOwner()
		return executor.Result{}, moerr.AttachCause(refreshCtx, refreshCtx.Err())
	})
	err := s.waitForViewMetadataIngressAdmission()
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
	require.False(t, s.viewMetadataIngressReady.Load())
}

func TestServiceStartPropagatesBootstrapUpgradeFailure(t *testing.T) {
	upgradeErr := errors.New("cluster catalog upgrade failed")
	upgradeEntered := make(chan struct{})
	releaseUpgrade := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseUpgrade) }) }
	boot := &testBootService{
		bootstrapUpgradeHook: func(context.Context) error {
			close(upgradeEntered)
			<-releaseUpgrade
			return upgradeErr
		},
	}
	catalogAttempted := make(chan struct{})
	var attemptOnce sync.Once
	sqlExecutor := &admissionRollbackJoiningExecutor{
		SQLExecutor: executor.NewMemExecutor(func(string) (executor.Result, error) {
			attemptOnce.Do(func() { close(catalogAttempted) })
			return executor.Result{}, nil
		}),
	}
	s := newViewMetadataAdmissionStartService(t, boot, sqlExecutor, time.Second)
	startDone := make(chan error, 1)
	go func() { startDone <- s.Start() }()
	t.Cleanup(func() {
		release()
		_ = s.Close()
	})

	select {
	case <-upgradeEntered:
	case <-time.After(time.Second):
		t.Fatal("automatic bootstrap upgrade did not start")
	}
	select {
	case <-catalogAttempted:
	case <-time.After(time.Second):
		t.Fatal("Start did not wait on the incomplete catalog")
	}
	release()

	select {
	case err := <-startDone:
		require.ErrorIs(t, err, upgradeErr)
		require.NotContains(t, err.Error(), "was not admitted before startup deadline")
	case <-time.After(time.Second):
		t.Fatal("Start did not propagate the automatic upgrade failure")
	}
	require.False(t, s.viewMetadataIngressReady.Load())
	require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
}

func TestServiceStartRejectsBufferedBootstrapUpgradeFailure(t *testing.T) {
	upgradeErr := errors.New("cluster upgrade failed after catalog commit")
	upgradeReturned := make(chan struct{})
	boot := &testBootService{
		bootstrapUpgradeHook: func(context.Context) error {
			close(upgradeReturned)
			return upgradeErr
		},
	}
	var s *service
	sqlExecutor := &admissionRollbackJoiningExecutor{
		SQLExecutor: executor.NewMemExecutor(func(sql string) (executor.Result, error) {
			if sql != catalog.ViewMetadataLifecycleGateSQL {
				return executor.Result{}, nil
			}
			<-upgradeReturned
			deadline := time.NewTimer(time.Second)
			defer deadline.Stop()
			for len(s.bootstrapUpgradeResult) == 0 {
				select {
				case <-deadline.C:
					return executor.Result{}, errors.New("upgrade result was not published")
				case <-time.After(time.Millisecond):
				}
			}
			return viewMetadataLifecycleGateTestResult(), nil
		}),
	}
	s = newViewMetadataAdmissionStartService(t, boot, sqlExecutor, time.Second)
	t.Cleanup(func() { _ = s.Close() })

	err := s.Start()
	require.ErrorIs(t, err, upgradeErr)
	require.False(t, s.viewMetadataIngressReady.Load())
}

func TestCNViewMetadataAdmissionWithoutUpgradeOwnerIsBounded(t *testing.T) {
	s := &service{
		cfg:                             &Config{UUID: "catalog-upgrade-timeout"},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.cfg.HAKeeper.DiscoveryTimeout.Duration = 50 * time.Millisecond
	s.sqlExecutor = executor.NewMemExecutor(func(string) (executor.Result, error) {
		return executor.Result{}, moerr.NewNoSuchTableNoCtx(
			"mo_catalog", "mo_view_dependencies")
	})
	s.viewMetadataCatalogFenceReady.Store(true)
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{
		Enabled:              true,
		Epoch:                5,
		RevalidationRequired: true,
		Generation:           11,
		Admitted:             true,
	})

	err := s.waitForViewMetadataAdmission()
	require.ErrorContains(t, err, "was not admitted before startup deadline")
	require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
}

func TestCNViewMetadataAdmissionRejectsSupersededResponse(t *testing.T) {
	s := &service{
		cfg:                             &Config{},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 8,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Ready: true})
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(),
		&logservicepb.ViewMetadataAdmission{
			Enabled:    true,
			Epoch:      4,
			Generation: 7,
			Ready:      true,
		}))
	require.Zero(t, s.viewMetadataEpochFence.Epoch())
	require.False(t, s.viewMetadataAdmission.Load().Enabled)
}

func TestCNViewMetadataAdmissionRevokesIngressForHigherGeneration(t *testing.T) {
	mo := &admissionRevocationMOServer{stopped: make(chan struct{})}
	closeRequested := make(chan struct{})
	s := &service{
		cfg:                             &Config{UUID: "superseded-cn"},
		logger:                          zap.NewNop(),
		mo:                              mo,
		viewMetadataAdmissionGeneration: 8,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
		viewMetadataCloseFn: func() error {
			_ = mo.Stop()
			close(closeRequested)
			return errors.New("expected close error")
		},
	}
	runner := &testRunner{}
	s.viewMetadataIngressReady.Store(true)
	s.task.runnerReady.Store(true)
	s.task.runner = runner
	pipelineCtx, releasePipeline, admitted := s.admitPipelineHandler(context.Background())
	require.True(t, admitted)
	releaseQuery, admitted := s.queryWork.admit()
	require.True(t, admitted)

	require.NoError(t, s.applyViewMetadataAdmission(context.Background(),
		&logservicepb.ViewMetadataAdmission{
			Enabled:    true,
			Epoch:      4,
			Generation: 9,
		}))
	require.Equal(t, uint64(9), s.viewMetadataAdmission.Load().Generation)
	require.False(t, s.viewMetadataIngressReady.Load())
	require.False(t, s.task.runnerReady.Load(),
		"generation revocation must synchronously withdraw task-runner eligibility")
	require.Equal(t, 1, runner.stopped,
		"generation revocation must synchronously stop the running task runner")
	require.Nil(t, s.GetTaskRunner(), "the stopped task runner must be detached")
	select {
	case <-pipelineCtx.Done():
	default:
		t.Fatal("active pipeline was not canceled after generation revocation")
	}
	select {
	case <-closeRequested:
	case <-time.After(time.Second):
		t.Fatal("superseded CN did not request full service closure")
	}
	select {
	case <-mo.stopped:
	default:
		t.Fatal("serialized full closure did not stop SQL frontend")
	}
	_, _, admitted = s.admitPipelineHandler(context.Background())
	require.False(t, admitted)
	_, admitted = s.queryWork.admit()
	require.False(t, admitted)

	releasePipeline()
	releaseQuery()
}

func TestCNGenerationRevocationStopsFrontendBeforeTaskRunnerDrain(t *testing.T) {
	mo := &admissionRevocationMOServer{stopped: make(chan struct{})}
	runner := &blockedStopTaskRunner{
		testRunner:  &testRunner{},
		stopEntered: make(chan struct{}),
		releaseStop: make(chan struct{}),
	}
	s := &service{
		cfg:                             &Config{UUID: "task-runner-blocked-stop"},
		logger:                          zap.NewNop(),
		mo:                              mo,
		viewMetadataAdmissionGeneration: 8,
		viewMetadataCloseFn:             func() error { return nil },
	}
	s.task.runner = runner
	s.task.runnerReady.Store(true)

	revokeDone := make(chan struct{})
	go func() {
		s.revokeViewMetadataGeneration(9)
		close(revokeDone)
	}()
	select {
	case <-runner.stopEntered:
	case <-time.After(time.Second):
		t.Fatal("generation revocation did not start draining the task runner")
	}
	select {
	case <-mo.stopped:
	case <-time.After(time.Second):
		t.Fatal("frontend was not stopped before the task runner drain blocked")
	}
	select {
	case <-revokeDone:
		t.Fatal("generation revocation returned before the task runner stopped")
	default:
	}
	close(runner.releaseStop)
	select {
	case <-revokeDone:
	case <-time.After(time.Second):
		t.Fatal("generation revocation did not finish after the task runner stopped")
	}
	require.Equal(t, 1, runner.stopped)
	require.Nil(t, s.GetTaskRunner())
}

func TestCNGenerationRevocationStopsTaskRunnerStartInFlight(t *testing.T) {
	s := &service{
		cfg:                             &Config{UUID: "task-runner-revoked-during-start"},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 8,
		viewMetadataCloseFn:             func() error { return nil },
	}
	runner := &testRunner{}

	// Model TaskRunner.Start in progress: it owns task.Lock and publishes the
	// runner immediately before releasing the lock. Revocation must wait for
	// that publication, then detach and stop the runner before returning.
	s.task.Lock()
	revokeDone := make(chan struct{})
	go func() {
		s.revokeViewMetadataGeneration(9)
		close(revokeDone)
	}()
	require.Eventually(t, s.viewMetadataGenerationRevoked.Load, time.Second, time.Millisecond)
	s.task.runner = runner
	s.task.runnerReady.Store(true)
	s.task.Unlock()

	select {
	case <-revokeDone:
	case <-time.After(time.Second):
		t.Fatal("generation revocation did not finish stopping the in-flight task runner")
	}
	require.Equal(t, 1, runner.stopped)
	require.False(t, s.task.runnerReady.Load())
	require.Nil(t, s.GetTaskRunner())
}

func TestCNGenerationRevocationCancelsIngressStart(t *testing.T) {
	mo := &admissionRevocationMOServer{
		stopped:      make(chan struct{}),
		startEntered: make(chan struct{}),
		releaseStart: make(chan struct{}),
	}
	closeRequested := make(chan struct{})
	s := &service{
		cfg:                             &Config{UUID: "revoked-during-start"},
		logger:                          zap.NewNop(),
		mo:                              mo,
		cancelMoServerFunc:              func() {},
		viewMetadataAdmissionGeneration: 8,
		viewMetadataCloseFn: func() error {
			close(closeRequested)
			return nil
		},
	}
	startDone := make(chan error, 1)
	go func() { startDone <- s.startFrontendUnlessViewMetadataGenerationRevoked() }()
	<-mo.startEntered
	revokeDone := make(chan struct{})
	go func() {
		s.revokeViewMetadataGeneration(9)
		close(revokeDone)
	}()
	require.Eventually(t, s.viewMetadataGenerationRevoked.Load, time.Second, time.Millisecond)
	require.False(t, s.viewMetadataIngressReady.Load())
	close(mo.releaseStart)

	err := <-startDone
	require.Error(t, err)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrInvalidState))
	<-revokeDone
	require.Equal(t, int32(1), mo.startCount.Load(), "revocation must not restart frontend")
	require.False(t, s.viewMetadataIngressReady.Load())
	require.False(t, s.task.runnerReady.Load())
	err = s.publishTaskRunner()
	require.Error(t, err, "a revoke between startup precheck and task publication must win")
	require.False(t, s.task.runnerReady.Load())
	select {
	case <-mo.stopped:
	default:
		t.Fatal("revocation did not stop frontend after the in-flight Start completed")
	}
	select {
	case <-closeRequested:
	case <-time.After(time.Second):
		t.Fatal("revocation did not request serialized full closure")
	}
}

func TestCNViewMetadataAdmissionWaitsForAuthoritativeResponse(t *testing.T) {
	s := &service{
		cfg:                             &Config{},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
	}
	done := make(chan error, 1)
	go func() {
		done <- s.waitForViewMetadataAdmission()
	}()
	time.Sleep(20 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("CN admission returned before an authoritative response: %v", err)
	default:
	}

	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), nil))
	require.NoError(t, <-done)
}

func TestCNViewMetadataAdmissionDoesNotAckFailedCatalogFence(t *testing.T) {
	rt := runtime.ServiceRuntime("")
	for _, key := range []string{runtime.MOProtocolVersion, runtime.PersistedExpressionProtocolFloor, runtime.PersistedExpressionProtocolAuthoringFloor} {
		old, present := rt.GetGlobalVariables(key)
		t.Cleanup(func() {
			if present {
				rt.SetGlobalVariables(key, old)
			} else if current, ok := rt.GetGlobalVariables(key); ok {
				rt.CompareAndDeleteGlobalVariables(key, current)
			}
		})
	}
	rt.SetGlobalVariables(runtime.MOProtocolVersion, defines.MORPCLatestVersion)
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolFloor, int64(0))
	rt.SetGlobalVariables(runtime.PersistedExpressionProtocolAuthoringFloor, int64(0))
	fenceErr := errors.New("catalog fence failed")
	s := &service{
		cfg:                             &Config{},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 13,
		viewMetadataEpochFence:          compile.NewViewMetadataEpochFence(),
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
		heartbeatWakeup:                 make(chan struct{}, 1),
	}
	t.Cleanup(s.viewMetadataEpochFence.Close)
	var statements int
	s.sqlExecutor = executor.NewMemExecutor(func(sql string) (executor.Result, error) {
		statements++
		if fenceErr != nil {
			return executor.Result{}, fenceErr
		}
		if sql == catalog.ViewMetadataLifecycleGateSQL {
			return viewMetadataLifecycleGateTestResult(), nil
		}
		return executor.Result{}, nil
	})
	s.viewMetadataCatalogFenceReady.Store(true)

	snapshot := &logservicepb.ViewMetadataAdmission{
		Preparing:            true,
		Epoch:                6,
		RevalidationRequired: true,
		Generation:           13,
		PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCLatestVersion),
	}
	err := s.applyViewMetadataAdmission(context.Background(), snapshot)
	require.ErrorIs(t, err, fenceErr)
	require.Equal(t, 1, statements)
	require.Equal(t, uint64(6), s.viewMetadataEpochFence.Epoch())
	require.Zero(t, s.viewMetadataCatalogFencedEpoch.Load())
	require.Empty(t, s.heartbeatWakeup, "failed catalog repair must not request a success heartbeat")
	proc := &process.Process{Base: &process.BaseProcess{}}
	require.NoError(t, plan.RequirePersistedProtocolVersion(nil, proc, defines.MORPCVersion72), "durable read floor is independent of authoring")
	err = plan.RequirePersistedProtocolVersionForAuthoring(nil, proc, defines.MORPCVersion72)
	require.True(t, moerr.IsMoErrCode(err, moerr.ErrNotSupported))
	require.ErrorContains(t, err, fmt.Sprintf("local protocol=%d, authoring floor=0", defines.MORPCLatestVersion))

	// Recover the dependency, without restarting or advancing the epoch. Local
	// catalog repair alone must not bypass the global phase-two barrier.
	fenceErr = nil
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), snapshot))
	require.Greater(t, statements, 1)
	require.Equal(t, uint64(6), s.viewMetadataCatalogFencedEpoch.Load())
	require.Len(t, s.heartbeatWakeup, 1)
	<-s.heartbeatWakeup
	require.True(t, moerr.IsMoErrCode(plan.RequirePersistedProtocolVersionForAuthoring(nil, proc, defines.MORPCVersion72), moerr.ErrNotSupported))

	snapshot.Preparing = false
	snapshot.Enabled = true
	snapshot.Admitted = true
	snapshot.CatalogFencedEpoch = 6
	before := statements
	require.NoError(t, s.applyViewMetadataAdmission(context.Background(), snapshot))
	require.Equal(t, before, statements, "the successful catalog fence is not executed twice")
	require.Empty(t, s.heartbeatWakeup, "the unchanged epoch must not schedule another heartbeat")
	require.False(t, snapshot.Ready, "authoring does not depend on public routing readiness")
	require.NoError(t, plan.RequirePersistedProtocolVersionForAuthoring(nil, proc, defines.MORPCLatestVersion))
	require.Equal(t, uint64(6), s.viewMetadataEpochFence.Epoch())
}

func TestCNCompletesSystemViewsAfterAdmissionBeforeIngress(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			failure := errors.New("derived view creation failed")
			var s *service
			var creates int
			var created []string
			viewName := func(sql string) string {
				i := strings.Index(strings.ToUpper(sql), " VIEW ")
				if i < 0 {
					return sql
				}
				rest := sql[i+len(" VIEW "):]
				if j := strings.Index(strings.ToUpper(rest), " AS "); j >= 0 {
					rest = rest[:j]
				}
				return strings.TrimSpace(rest)
			}
			op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			op.EXPECT().TxnOptions().DoAndReturn(func() txn.TxnOptions {
				return txn.TxnOptions{CN: s.cfg.UUID}
			}).AnyTimes()
			exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
				if sql == catalog.ViewMetadataLifecycleGateSQL {
					return viewMetadataLifecycleGateTestResult(), nil
				}
				if strings.HasPrefix(sql, "CREATE VIEW ") || strings.HasPrefix(sql, "CREATE OR REPLACE VIEW ") {
					require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
					require.False(t, s.viewMetadataIngressReady.Load())
					creates++
					created = append(created, viewName(sql))
					if fail {
						return executor.Result{}, failure
					}
				}
				return executor.Result{}, nil
			}, op)
			s = newViewMetadataAdmissionStartService(t, &testBootService{}, exec, time.Second)
			s.sqlExecutor = exec
			snapshot := *s.viewMetadataAdmission.Load()
			snapshot.Ready = false
			snapshot.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCVersion126)
			snapshot.CatalogFencedEpoch = 5
			s.viewMetadataAdmission.Store(&snapshot)
			t.Cleanup(func() { _ = s.Close() })
			err := s.Start()
			if fail {
				require.ErrorIs(t, err, failure)
				require.Equal(t, serviceClosed, s.lifecycle)
				require.False(t, s.viewMetadataIngressReady.Load())
				require.Equal(t, 1, creates)
				require.Equal(t, []string{"information_schema.TABLES"}, created, "only the TABLES publish fails; the PARTITIONS rail and trace views never run")
			} else {
				require.NoError(t, err)
				require.Equal(t, 7, creates, "TABLES, VIEWS, PARTITIONS, and the four trace views")
				require.Equal(t, "information_schema.TABLES", created[0], "the TABLES consumer publishes before the PARTITIONS refresh rail")
				require.Equal(t, "information_schema.VIEWS", created[1])
				require.Equal(t, "information_schema.`PARTITIONS`", created[2], "PARTITIONS reconciles before the four trace views")
				require.True(t, s.viewMetadataIngressReady.Load())
			}
		})
	}
}

func TestCNReconcilesStalePartitionsBeforeIngress(t *testing.T) {
	for _, mode := range []string{"current", "stale", "read error", "replace error"} {
		t.Run(mode, func(t *testing.T) {
			failure := errors.New("partitions catalog operation failed")
			var s *service
			var current atomic.Bool
			current.Store(mode == "current")
			var creates atomic.Int32
			oldPartitions := strings.Replace(sysview.InformationSchemaPartitionsDDL,
				catalog.NonIndexRelationSQLPredicate("tbl"), "NOT startswith(`tbl`.`relname`, '__mo_index_')", 1)
			require.NotEqual(t, sysview.InformationSchemaPartitionsDDL, oldPartitions)
			stringResult := func(value string) executor.Result {
				result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
				result.NewBatchWithRowCount(1)
				executor.AppendStringRows(result, 0, []string{value})
				return result.GetResult()
			}
			op := mock_frontend.NewMockTxnOperator(gomock.NewController(t))
			op.EXPECT().TxnOptions().DoAndReturn(func() txn.TxnOptions {
				return txn.TxnOptions{CN: s.cfg.UUID}
			}).AnyTimes()
			exec := executor.NewMemExecutor2(func(sql string) (executor.Result, error) {
				if sql == catalog.ViewMetadataLifecycleGateSQL {
					return viewMetadataLifecycleGateTestResult(), nil
				}
				if strings.HasPrefix(sql, "select relkind from mo_catalog.mo_tables") {
					return stringResult(catalog.SystemViewRel), nil
				}
				if strings.HasPrefix(sql, "SELECT tbl.rel_createsql") {
					switch {
					case strings.Contains(sql, "tbl.relname = 'TABLES'"):
						return stringResult(sysview.InformationSchemaTablesCurrentDDL), nil
					case strings.Contains(sql, "tbl.relname = 'VIEWS'"):
						return stringResult(sysview.InformationSchemaViewsDDL), nil
					case strings.Contains(sql, "tbl.relname = 'PARTITIONS'"):
						if mode == "read error" {
							return executor.Result{}, failure
						}
						if current.Load() {
							return stringResult(sysview.InformationSchemaPartitionsDDL), nil
						}
						return stringResult(oldPartitions), nil
					}
				}
				if strings.HasPrefix(sql, "CREATE VIEW ") || strings.HasPrefix(sql, "CREATE OR REPLACE VIEW ") {
					require.Equal(t, uint64(5), s.viewMetadataCatalogFencedEpoch.Load())
					require.False(t, s.viewMetadataIngressReady.Load())
					require.Contains(t, sql, "information_schema.`PARTITIONS`")
					creates.Add(1)
					if mode == "replace error" {
						return executor.Result{}, failure
					}
					current.Store(true)
				}
				return executor.Result{}, nil
			}, op)
			s = newViewMetadataAdmissionStartService(t, &testBootService{}, exec, time.Second)
			s.sqlExecutor = exec
			snapshot := *s.viewMetadataAdmission.Load()
			snapshot.Ready = false
			snapshot.PersistedExpressionRequiredProtocolVersion = uint64(defines.MORPCVersion126)
			snapshot.CatalogFencedEpoch = 5
			s.viewMetadataAdmission.Store(&snapshot)
			t.Cleanup(func() { _ = s.Close() })

			err := s.Start()
			if mode == "read error" || mode == "replace error" {
				require.ErrorIs(t, err, failure)
				require.Equal(t, serviceClosed, s.lifecycle)
				require.False(t, s.viewMetadataIngressReady.Load())
				return
			}
			require.NoError(t, err)
			require.True(t, s.viewMetadataIngressReady.Load())
			wantCreates := int32(0)
			if mode == "stale" {
				wantCreates = 1
			}
			require.Equal(t, wantCreates, creates.Load())
			complete, err := bootstrap.SystemViewsExist(t.Context(), exec)
			require.NoError(t, err)
			require.True(t, complete)
		})
	}
}

func TestDerivedViewRefreshDoesNotGrantAdmission(t *testing.T) {
	for _, embedded := range []bool{false, true} {
		rt := runtime.DefaultRuntime()
		if embedded {
			rt.SetGlobalVariables(runtime.TestingContextKey, &runtime.TestingContext{})
		}
		synctest.Test(t, func(t *testing.T) {
			s := &service{
				cfg: &Config{}, rt: rt,
				viewMetadataAdmissionGeneration: 11,
				heartbeatWakeup:                 make(chan struct{}, 8),
			}
			s.cfg.HAKeeper.DiscoveryTimeout.Duration = 5 * time.Second
			s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Generation: 11})
			err := s.waitForViewMetadataAdmissionHandoff(false, uint64(defines.MORPCVersion126))
			require.ErrorIs(t, err, context.DeadlineExceeded)
			require.False(t, s.viewMetadataIngressReady.Load())
			if embedded {
				require.Len(t, s.heartbeatWakeup, 4)
			} else {
				require.Empty(t, s.heartbeatWakeup)
			}
		})
	}
}

func TestCNDerivedViewsWaitForAuthoringProtocol(t *testing.T) {
	s := newViewMetadataAdmissionStartService(t, &testBootService{}, executor.NewMemExecutor(func(string) (executor.Result, error) { return executor.Result{}, nil }), 20*time.Millisecond)
	t.Cleanup(func() { _ = s.Close() })
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Generation: 11})
	require.NoError(t, s.waitForViewMetadataAdmission())
	require.Error(t, s.waitForViewMetadataAdmissionHandoff(false, uint64(defines.MORPCVersion98)), "disabled admission cannot authorize new derived definitions")
	require.False(t, s.viewMetadataIngressReady.Load())
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Generation: 12})
	require.ErrorContains(t, s.waitForViewMetadataAdmissionHandoff(false, 98), "generation was superseded")
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Generation: 11, PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCLatestVersion + 1)})
	require.ErrorContains(t, s.waitForViewMetadataAdmissionHandoff(false, 98), "newer protocol")
	s.viewMetadataGenerationRevoked.Store(true)
	require.ErrorContains(t, s.waitForViewMetadataAdmissionHandoff(false, 98), "generation revoked")
	s.viewMetadataGenerationRevoked.Store(false)
	require.NoError(t, s.viewMetadataEpochFence.Advance(t.Context(), 5))
	s.viewMetadataCatalogFencedEpoch.Store(5)
	ready := &logservicepb.ViewMetadataAdmission{Generation: 11, Epoch: 5, Enabled: true, Ready: false, Admitted: true, CatalogFencedEpoch: 5, RevalidationRequired: true, PersistedExpressionRequiredProtocolVersion: uint64(defines.MORPCVersion98)}
	for _, tc := range []struct {
		name    string
		floor   uint64
		pending bool
		want    bool
		minimum uint64
	}{
		{"lower floor", 97, false, false, 98}, {"activation pending", 98, true, false, 98}, {"ready", 98, false, true, 98},
		{"C03 main113", 113, false, false, 118}, {"C03 native UNIQUE", 114, false, false, 118},
		{"C03 calendar interval", 115, false, false, 118}, {"C03 division warnings", 116, false, false, 118},
		{"C03 least greatest", 117, false, false, 118},
		{"C03 activation pending", 118, true, false, 118}, {"C03 ready", 118, false, true, 118},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := *ready
			current.PersistedExpressionRequiredProtocolVersion = tc.floor
			current.PersistedExpressionProtocolActivationPending = tc.pending
			s.viewMetadataAdmission.Store(&current)
			accepted, _, err := s.acceptViewMetadataAdmissionSnapshot(ready, false, false, nil, tc.minimum)
			require.NoError(t, err)
			require.Equal(t, tc.want, accepted, "check current authority, not the older fenced snapshot")
			current.Preparing = true
			s.viewMetadataAdmission.Store(&current)
			accepted, _, err = s.acceptViewMetadataAdmissionSnapshot(ready, false, false, nil, tc.minimum)
			require.NoError(t, err)
			require.False(t, accepted, "a preparing epoch cannot authorize writes")
		})
	}
}

func TestCNDisabledAdmissionWaitsForActiveBootstrapOwner(t *testing.T) {
	upgradeErr := errors.New("bootstrap owner failed after discovery deadline")
	upgradeCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upgradeResult := make(chan error, 1)
	s := &service{
		cfg:                             &Config{UUID: "disabled-admission-upgrade-owner"},
		logger:                          zap.NewNop(),
		viewMetadataAdmissionGeneration: 11,
		viewMetadataAdmissionUpdated:    make(chan struct{}, 1),
		bootstrapUpgradeContext:         upgradeCtx,
		bootstrapUpgradeResult:          upgradeResult,
	}
	s.cfg.HAKeeper.DiscoveryTimeout.Duration = 10 * time.Millisecond
	s.viewMetadataAdmission.Store(&logservicepb.ViewMetadataAdmission{Generation: 11})
	done := make(chan error, 1)
	go func() {
		done <- s.waitForViewMetadataAdmissionHandoff(false, uint64(defines.MORPCVersion98))
	}()
	require.Eventually(t, s.viewMetadataCatalogFenceStartupWaiting.Load, time.Second, time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("active bootstrap owner was preempted by discovery: %v", err)
	default:
	}
	upgradeResult <- upgradeErr
	select {
	case err := <-done:
		require.ErrorIs(t, err, upgradeErr)
	case <-time.After(time.Second):
		t.Fatal("disabled admission did not report bootstrap failure")
	}
}

// These startup fixtures model an already bootstrapped catalog. Preserve their
// custom fence/rollback executor while answering the new read-only preflight.
type existingSystemViewsExecutor struct{ executor.SQLExecutor }

func (e existingSystemViewsExecutor) ExecTxn(ctx context.Context, fn func(executor.TxnExecutor) error, opts executor.Options) error {
	return e.SQLExecutor.ExecTxn(ctx, func(txn executor.TxnExecutor) error { return fn(existingSystemViewsTxn{txn}) }, opts)
}

type existingSystemViewsTxn struct{ executor.TxnExecutor }

func (e existingSystemViewsTxn) Exec(sql string, opts executor.StatementOption) (executor.Result, error) {
	if strings.HasPrefix(sql, "select relkind from mo_catalog.mo_tables") {
		result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
		result.NewBatchWithRowCount(1)
		executor.AppendStringRows(result, 0, []string{catalog.SystemViewRel})
		return result.GetResult(), nil
	}
	if strings.HasPrefix(sql, "SELECT tbl.rel_createsql") {
		definition := ""
		switch {
		case strings.Contains(sql, "tbl.relname = 'TABLES'"):
			definition = sysview.InformationSchemaTablesCurrentDDL
		case strings.Contains(sql, "tbl.relname = 'PARTITIONS'"):
			definition = sysview.InformationSchemaPartitionsDDL
		case strings.Contains(sql, "tbl.relname = 'VIEWS'"):
			definition = sysview.InformationSchemaViewsDDL
		}
		if definition != "" {
			result := executor.NewMemResult([]types.Type{types.T_varchar.ToType()}, mpool.MustNewZero())
			result.NewBatchWithRowCount(1)
			executor.AppendStringRows(result, 0, []string{definition})
			return result.GetResult(), nil
		}
	}
	return e.TxnExecutor.Exec(sql, opts)
}
