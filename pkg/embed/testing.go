// Copyright 2021-2024 Matrix Origin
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

package embed

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/util/metric/stats"
)

var (
	basicClusterState    SharedTestCluster
	singleCNClusterState SharedTestCluster
)

// SharedTestCluster serializes tests that reuse an expensive embedded cluster
// and reuses each successfully initialized generation. Initialization callbacks
// must return an error and any incomplete cleanup owner. A failed root retains
// its diagnostic; a later root may start fresh only after cleanup is complete.
type SharedTestCluster struct {
	mu          sync.Mutex
	runCondOnce sync.Once
	runCond     *sync.Cond
	runActive   bool
	runScope    sharedRunScope
	once        sync.Once
	cluster     Cluster
	err         error
	closed      bool
	// terminalClose preserves an explicit Close request while failed-test
	// cleanup is deferred until callback-owned cleanup handlers finish.
	terminalClose        bool
	sealed               bool
	cleanupTried         bool
	generation           uint64
	cleanupSequence      uint64
	cleanupRegistrations map[sharedCleanupRegistration]struct{}
}

type sharedCleanupRegistration struct {
	generation uint64
	owner      uintptr
	sequence   uint64
}

type sharedRunScope struct {
	owner uintptr
	name  string
}

type testReporter interface {
	Helper()
	Fatalf(format string, args ...any)
}

// testLogger is optional so the shared fixture helpers remain usable with the
// small reporters used by unit tests. *testing.T implements it, which lets
// integration-test output explain where fixture setup time was spent without
// coupling the lifecycle code to testing.T.
type testLogger interface {
	Logf(format string, args ...any)
}

// testFailureReporter and testCleanupRegistrar are optional extensions of
// testReporter. Keeping them optional preserves the small reporter contract
// used by the lifecycle unit tests while allowing *testing.T to quarantine a
// failed shared fixture even when FailNow/Goexit prevents Run from returning.
type testFailureReporter interface {
	Failed() bool
}

type testCleanupRegistrar interface {
	Cleanup(func())
}

type testNameReporter interface {
	Name() string
}

type testErrorReporter interface {
	Errorf(format string, args ...any)
}

func logTestSetup(t testReporter, format string, args ...any) {
	t.Helper()
	if logger, ok := t.(testLogger); ok {
		logger.Logf(format, args...)
	}
}

func (c *SharedTestCluster) initializeRunCondition() {
	c.runCondOnce.Do(func() {
		c.runCond = sync.NewCond(&c.mu)
	})
}

func sharedRunScopeFor(t testReporter) sharedRunScope {
	scope := sharedRunScope{owner: testReporterIdentity(t)}
	if named, ok := t.(testNameReporter); ok {
		scope.name = named.Name()
	}
	return scope
}

// isNestedRunScope identifies a same-fixture re-entry from a parent test's
// callback. A nested callback cannot acquire the serialized fixture while the
// parent is waiting for t.Run to finish; treating it as an ordinary waiter
// would deadlock the test. The parent callback already owns the Cluster, so a
// nested test should use that value directly.
func isNestedRunScope(active, next sharedRunScope) bool {
	if active.owner != 0 && active.owner == next.owner {
		return true
	}
	if active.name == "" || next.name == "" || active.name == next.name {
		return false
	}
	return strings.HasPrefix(next.name, active.name+"/")
}

func (c *SharedTestCluster) releaseRunLocked() {
	c.runActive = false
	c.runScope = sharedRunScope{}
	if c.runCond != nil {
		c.runCond.Broadcast()
	}
}

func (c *SharedTestCluster) finishRun(
	t testReporter,
	generation uint64,
	callbackReturned bool,
	failureAware testFailureReporter,
) {
	c.mu.Lock()
	if !callbackReturned || (failureAware != nil && failureAware.Failed()) {
		c.sealFailedGenerationLocked(t, generation)
	}
	c.releaseRunLocked()
	c.mu.Unlock()
}

func (c *SharedTestCluster) Run(
	t testReporter,
	init func() (Cluster, error),
	fn func(Cluster),
) {
	t.Helper()
	c.initializeRunCondition()
	scope := sharedRunScopeFor(t)

	var (
		fixture           Cluster
		fixtureGeneration uint64
		initErr           error
		fatalMessage      string
		activeClaimed     bool
		setupComplete     bool
	)

	// Initialization and state transitions are protected by c.mu, but the user
	// callback is not. Keeping the callback outside c.mu lets a real child
	// testing.T run its own Cleanup handlers while the parent waits in t.Run.
	// Callback admission remains exclusive, so independent tests cannot mutate
	// the shared fixture concurrently.
	func() {
		c.mu.Lock()
		defer func() {
			if activeClaimed && !setupComplete {
				// A panic/Goexit during rollback has not established cleanup
				// completion. Retain the owner for explicit recovery.
				if c.cluster != nil {
					c.closed = true
				}
				c.releaseRunLocked()
			}
			c.mu.Unlock()
		}()

		for c.runActive {
			if isNestedRunScope(c.runScope, scope) {
				fatalMessage = "shared cluster cannot be reacquired from a nested test; use the inherited cluster"
				return
			}
			c.runCond.Wait()
		}
		if c.closed || c.terminalClose {
			fatalMessage = "shared cluster is closed"
			return
		}
		if c.sealed {
			fatalMessage = "shared cluster is quarantined after a test failure"
			return
		}

		c.runActive = true
		c.runScope = scope
		activeClaimed = true

		initialized := false
		initStarted := time.Now()
		c.once.Do(func() {
			initialized = true
			c.generation++
			returned := false
			defer func() {
				if !returned {
					// Panic/Goexit supplies no affirmative cleanup completion.
					c.closed = true
				}
			}()
			c.cluster, c.err = init()
			returned = true
			if c.err == nil && c.cluster == nil {
				c.err = moerr.NewInternalErrorNoCtx("cluster initializer returned nil without an error")
			}
		})
		if initialized {
			status := "ready"
			if c.err != nil {
				status = "error"
			}
			logTestSetup(t,
				"MO_UT_SETUP fixture=shared-cluster phase=initialize-total duration=%s status=%s",
				time.Since(initStarted), status)
		}
		if c.err != nil {
			initErr = c.err
			complete := c.cluster == nil
			if c.cluster != nil {
				cleanupStarted := time.Now()
				cleanupErr := c.cluster.Close()
				complete = closeComplete(c.cluster, cleanupErr)
				cleanupStatus := "ready"
				if cleanupErr != nil || !complete {
					cleanupStatus = "error"
				}
				logTestSetup(t,
					"MO_UT_SETUP fixture=shared-cluster phase=rollback-cleanup duration=%s status=%s complete=%t",
					time.Since(cleanupStarted), cleanupStatus, complete)
				initErr = errors.Join(initErr, cleanupErr)
			}
			if complete {
				c.resetGenerationLocked()
			} else {
				// Retain ownership and prevent implicit retries by later roots.
				// CloseIfActive is the explicit path to complete this cleanup.
				c.closed = true
				c.err = errors.Join(initErr, moerr.NewInvalidStateNoCtx("failed shared cluster initialization cleanup is incomplete"))
				initErr = c.err
			}
			return
		}

		fixture = c.cluster
		fixtureGeneration = c.generation
		c.registerFailureCleanup(t, fixtureGeneration)
		setupComplete = true
	}()

	if fatalMessage != "" {
		t.Fatalf("%s", fatalMessage)
		return
	}
	if initErr != nil {
		t.Fatalf("failed to initialize shared cluster: %v", initErr)
		return
	}

	callbackReturned := false
	var failureAware testFailureReporter
	if reporter, ok := t.(testFailureReporter); ok {
		failureAware = reporter
	}
	defer func() {
		c.finishRun(t, fixtureGeneration, callbackReturned, failureAware)
	}()
	fn(fixture)
	callbackReturned = true
}

// registerFailureCleanup makes failure isolation work for callbacks that do
// not return normally. testing.T runs Cleanup after Run has released callback
// admission, so the cleanup can safely acquire c.mu. A generation guard is
// essential: a later test may already have started a replacement fixture by
// the time an older cleanup callback is invoked.
func (c *SharedTestCluster) registerFailureCleanup(t testReporter, generation uint64) {
	failed, failureAware := t.(testFailureReporter)
	registrar, cleanupAware := t.(testCleanupRegistrar)
	if !failureAware || !cleanupAware {
		return
	}
	owner := testReporterIdentity(t)
	if c.cleanupRegistrations == nil {
		c.cleanupRegistrations = make(map[sharedCleanupRegistration]struct{})
	}
	registration := sharedCleanupRegistration{generation: generation, owner: owner}
	if owner == 0 {
		c.cleanupSequence++
		registration.sequence = c.cleanupSequence
	}
	if _, exists := c.cleanupRegistrations[registration]; exists {
		return
	}
	c.cleanupRegistrations[registration] = struct{}{}
	registrar.Cleanup(func() {
		if err := c.finishFailureCleanup(t, failed, registration); err != nil {
			reportFailureQuarantineError(t, generation, err)
		}
	})
}

// testing.T is a pointer-backed test scope. Use its identity to register one
// finalizer for all Run calls made by the same test and generation; otherwise
// a later Run's finalizer could close the fixture before an earlier callback's
// cleanup. A non-pointer test reporter keeps the conservative legacy behavior.
func testReporterIdentity(t testReporter) uintptr {
	v := reflect.ValueOf(t)
	if v.IsValid() && v.Kind() == reflect.Pointer {
		return v.Pointer()
	}
	return 0
}

func reportFailureQuarantineError(t testReporter, generation uint64, err error) {
	if reporter, ok := t.(testErrorReporter); ok {
		reporter.Errorf("failed to quarantine shared cluster generation %d: %v", generation, err)
		return
	}
	logTestSetup(t,
		"MO_UT_SETUP fixture=shared-cluster phase=failed-test-quarantine generation=%d status=error error=%v",
		generation, err)
}

// sealFailedGenerationLocked is deliberately separate from destruction. The
// callback's own defers and t.Cleanup handlers may still need the cluster for
// database/connection cleanup. Sealing is enough to prevent another callback
// from reusing the generation while those handlers finish.
func (c *SharedTestCluster) sealFailedGenerationLocked(t testReporter, generation uint64) {
	if c.cluster == nil || c.generation != generation || c.sealed {
		return
	}
	c.sealed = true
	logTestSetup(t,
		"MO_UT_SETUP fixture=shared-cluster phase=failed-test-seal generation=%d status=ready",
		generation)
}

// finishFailureCleanup releases one test-scope cleanup registration. The
// generation is destroyed only after every registered scope has finished; this
// preserves callback-owned cleanup when a parent and child both call Run.
// Exactly one automatic close attempt is made after the final registration;
// incomplete cleanup retains ownership until an explicit CloseIfActive retry.
func (c *SharedTestCluster) finishFailureCleanup(
	t testReporter,
	failed testFailureReporter,
	registration sharedCleanupRegistration,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.generation != registration.generation {
		return nil
	}
	if _, exists := c.cleanupRegistrations[registration]; !exists {
		return nil
	}
	delete(c.cleanupRegistrations, registration)
	if c.cluster == nil {
		return nil
	}
	if !failed.Failed() && !c.sealed {
		return nil
	}
	if !c.sealed {
		c.sealFailedGenerationLocked(t, registration.generation)
	}
	for outstanding := range c.cleanupRegistrations {
		if outstanding.generation == registration.generation {
			return nil
		}
	}
	if c.cleanupTried {
		return nil
	}
	c.cleanupTried = true

	started := time.Now()
	fixture := c.cluster
	err := fixture.Close()
	complete := closeComplete(fixture, err)
	status := "ready"
	if !complete || err != nil {
		status = "error"
	}
	logTestSetup(t,
		"MO_UT_SETUP fixture=shared-cluster phase=failed-test-quarantine generation=%d duration=%s status=%s complete=%t",
		registration.generation, time.Since(started), status, complete)

	if !complete {
		c.closed = true
		return errors.Join(err, moerr.NewInvalidStateNoCtx("failed shared cluster cleanup is incomplete"))
	}

	// The old generation has released all resources, including admission and
	// ports. Reset only after CloseComplete; a later Run can safely initialize a
	// new generation without paying this cost on successful tests.
	c.resetGenerationLocked()
	return err
}

// Close releases the shared cluster or retries cleanup retained from a failed
// initialization. Ownership is cleared only after the underlying Close has
// completed locally, independently of any returned diagnostic.
func (c *SharedTestCluster) Close() error {
	c.initializeRunCondition()
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.runActive {
		c.runCond.Wait()
	}
	if c.cluster == nil {
		c.closed = true
		c.terminalClose = true
		return nil
	}
	c.terminalClose = true
	if c.sealed && !c.cleanupTried && len(c.cleanupRegistrations) > 0 {
		c.closed = true
		return nil
	}
	err := c.cluster.Close()
	if !closeComplete(c.cluster, err) {
		c.closed = true
		return errors.Join(err, moerr.NewInvalidStateNoCtx("shared cluster cleanup is incomplete"))
	}
	c.cluster = nil
	c.closed = true
	return err
}

// CloseIfActive releases an initialized shared fixture and resets a successful
// release for a later test invocation. It is useful for a test package that
// combines a short shared-cluster suite with later scenarios that need their
// own topology. Callers must invoke it only after Run has returned; Run holds
// callback admission while the scenario body is executing.
func (c *SharedTestCluster) CloseIfActive() error {
	return c.closeIfActive(true)
}

// A topology switch may release an idle fixture, but must not wait for a
// callback that could be making the switch itself or bypass its cleanup.
func (c *SharedTestCluster) closeIfActive(waitForCallback bool) error {
	return c.closeIfActiveWithDiscard(waitForCallback, false)
}

func (c *SharedTestCluster) closeIfActiveWithDiscard(waitForCallback, discard bool) error {
	c.initializeRunCondition()
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.runActive {
		if !waitForCallback {
			return moerr.NewInvalidStateNoCtx("shared cluster callback is still active")
		}
		c.runCond.Wait()
	}
	if c.cluster == nil {
		return nil
	}
	// A failed callback seals the generation before its callback-owned
	// t.Cleanup handlers run. Defer destruction to the registered failure
	// cleanup so an outer test defer cannot close the fixture first. Once that
	// automatic attempt has happened, this method remains the explicit retry
	// path for incomplete cleanup.
	if c.sealed && !c.cleanupTried && len(c.cleanupRegistrations) > 0 {
		if !waitForCallback || discard {
			return moerr.NewInvalidStateNoCtx("shared cluster callback cleanup is still pending")
		}
		return nil
	}
	err := c.cluster.Close()
	if !closeComplete(c.cluster, err) {
		// A failed close leaves ownership with this state, but prevents a later
		// scenario from observing a partially closed fixture. A subsequent
		// CloseIfActive call can retry the underlying cleanup.
		c.closed = true
		return errors.Join(err, moerr.NewInvalidStateNoCtx("shared cluster cleanup is incomplete"))
	}
	c.resetGenerationLocked()
	if discard && cnservice.IsOnlyViewMetadataWithdrawalTimeout(err) {
		logutil.Warnf("discarded complete test cluster after final admission withdrawal timed out: %v", err)
		return nil
	}
	return err
}

func init() {
	stats.SkipPanicONDuplicate.Store(true)
}

// StartTestCluster constructs and starts an embedded cluster with test mode
// enabled. If startup fails, it closes the partially started cluster before
// returning the original error. If rollback itself fails, the returned cluster
// is non-nil solely so the caller can retain it and retry Close.
func StartTestCluster(opts ...Option) (Cluster, error) {
	opts = append([]Option{WithTesting()}, opts...)
	c, err := NewCluster(opts...)
	if err != nil {
		return cleanupClusterOnError(c, err)
	}
	if err := c.Start(); err != nil {
		return cleanupClusterOnError(c, err)
	}
	return c, nil
}

const (
	// Two CNs cover the multi-CN behavior exercised by the shared test
	// cluster. Tests that specifically validate three-CN topology start their
	// own cluster with an explicit CN count.
	basicClusterCNCount                        = 2
	basicClusterHAKeeperStoreTimeout           = 60 * time.Second
	basicClusterHAKeeperCheckInterval          = time.Second
	basicClusterHAKeeperBootstrapRetryInterval = 500 * time.Millisecond
	basicClusterServiceStartupRetryInterval    = 100 * time.Millisecond
	basicClusterTaskServiceReadyTimeout        = 30 * time.Second
	testLockBindTimeout                        = 5 * time.Second
	testLockBindHeartbeatInterval              = 100 * time.Millisecond
)

func startBasicCluster(
	cnCount int,
	trace func(phase string, duration time.Duration, err error),
) (Cluster, error) {
	started := time.Now()
	c, err := StartTestCluster(
		WithCNCount(cnCount),
		WithPreStart(adjustBasicClusterService),
	)
	if trace != nil {
		trace("cluster-start", time.Since(started), err)
	}
	if err != nil {
		return c, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), basicClusterTaskServiceReadyTimeout)
	defer cancel()
	readyStarted := time.Now()
	if err := waitBasicClusterTaskServices(ctx, c, cnCount); err != nil {
		if trace != nil {
			trace("task-services-ready", time.Since(readyStarted), err)
		}
		return cleanupClusterOnError(c, err)
	}
	if trace != nil {
		trace("task-services-ready", time.Since(readyStarted), nil)
	}
	return c, nil
}

func adjustBasicClusterService(svc ServiceOperator) {
	switch svc.ServiceType() {
	case metadata.ServiceType_CN:
		svc.Adjust(
			func(config *ServiceConfig) {
				config.CN.LockService.MaxFixedSliceSize = 10001
				config.CN.LockService.MaxLockRowCount = 10000
				config.CN.Frontend.SkipCheckUser = false
				// Bounded success-path tests own their spill allowance instead of
				// depending on the production policy's 16 GiB free-disk headroom.
				config.CN.Frontend.ProcessLimitationSpillSize = 64 << 20
				// The shared feature-test fixture is a fully upgraded cluster.
				config.CN.AutoIncrement.EnableAutoIDCache = true
				config.CN.Frontend.Iceberg.Enable = true
				config.CN.Frontend.Iceberg.EnableWrite = true
				config.CN.Frontend.Iceberg.EnableDelete = true
				config.CN.Frontend.Iceberg.EnableDML = true
				config.CN.Frontend.Iceberg.EnableMaintenance = true
			},
		)
	case metadata.ServiceType_LOG:
		svc.Adjust(
			func(config *ServiceConfig) {
				config.LogService.HAKeeperCheckInterval.Duration = basicClusterHAKeeperCheckInterval
				config.LogService.HAKeeperConfig.TNStoreTimeout.Duration =
					basicClusterHAKeeperStoreTimeout
				config.LogService.HAKeeperConfig.CNStoreTimeout.Duration =
					basicClusterHAKeeperStoreTimeout
			},
		)
	}
}

// adjustTestingClusterTiming applies local Raft, readiness, task discovery and
// lock-bind timing before scenario overrides. Lock expiry keeps its grace period
// and authoritative validation; healthy CNs refresh well inside that period.
func adjustTestingClusterTiming(svc ServiceOperator) {
	switch svc.ServiceType() {
	case metadata.ServiceType_LOG:
		svc.Adjust(func(config *ServiceConfig) {
			// A single local LOG needs no production network RTT allowance.
			config.LogService.RTTMillisecond = 20
			config.LogService.HAKeeperBootstrapRetryInterval.Duration =
				basicClusterHAKeeperBootstrapRetryInterval
		})
	case metadata.ServiceType_TN:
		svc.Adjust(func(config *ServiceConfig) {
			config.HAKeeperRunningRetryInterval.Duration = basicClusterServiceStartupRetryInterval
			tn := config.TN_please_use_getTNServiceConfig
			if tn == nil {
				tn = config.TNCompatible
			}
			if tn != nil {
				tn.LockService.KeepBindTimeout.Duration = testLockBindTimeout
				// Small local flushes usually finish well before the default
				// 500ms retry. Check once early without enqueuing more work.
				tn.Ckp.EarlyTableFlushCheck = 50 * time.Millisecond
				// Functional fixtures use small object sets; explicit estimates
				// remain available for capacity and large-data scenarios.
				if tn.GCCfg.GCestimateRows == 0 {
					tn.GCCfg.GCestimateRows = 100_000
				}
			}
		})
	case metadata.ServiceType_CN:
		svc.Adjust(func(config *ServiceConfig) {
			config.TNShardReadyRetryInterval.Duration = basicClusterServiceStartupRetryInterval
			config.CN.LockService.KeepBindDuration.Duration = testLockBindHeartbeatInterval
			// Functional task tests need transitions, not production polling delays.
			config.CN.TaskRunner.FetchInterval.Duration = time.Second
			// Keep real index discovery and durable-watermark transitions on the
			// same cadence as local BVT. Explicit timing scenarios retain their
			// configuration, and WithPreStart can override these defaults.
			if config.CN.ISCP.SyncTaskInterval.Duration == 0 {
				config.CN.ISCP.SyncTaskInterval.Duration = time.Second
			}
			if config.CN.ISCP.IndexFlushWatermarkInterval.Duration == 0 {
				config.CN.ISCP.IndexFlushWatermarkInterval.Duration = time.Second
			}
		})
	}
}

func waitBasicClusterTaskServices(ctx context.Context, c Cluster, cnCount int) error {
	for index := 0; index < cnCount; index++ {
		svc, err := c.GetCNService(index)
		if err != nil {
			return err
		}
		getter, ok := svc.RawService().(testutil.TaskServiceGetter)
		if !ok {
			return moerr.NewInternalErrorNoCtxf(
				"CN %s does not expose its task service", svc.ServiceID())
		}
		if err := testutil.WaitTaskServiceReady(ctx, getter, basicClusterServiceStartupRetryInterval); err != nil {
			return errors.Join(moerr.NewInternalErrorNoCtxf(
				"CN %s task service did not become ready", svc.ServiceID()), err)
		}
	}
	return nil
}

func basicClusterSetupTracer(t testReporter, cnCount int) func(string, time.Duration, error) {
	return func(phase string, duration time.Duration, err error) {
		status := "ready"
		if err != nil {
			status = "error"
		}
		logTestSetup(t,
			"MO_UT_SETUP fixture=shared-cluster phase=%s cn_count=%d duration=%s status=%s",
			phase, cnCount, duration, status)
	}
}

// RunBaseClusterTests starting an integration test for a 1 log, 1tn, 2cn base cluster is very slow
// due to the amount of time it takes to start a cluster (10-20s) when there are a very large number
// of test cases. So for some special cases that don't need to be restarted, a basicCluster can be
// reused to run the test cases. in summary, the basic cluster will only be started once!
func RunBaseClusterTests(
	t testReporter,
	fn func(Cluster),
) {
	t.Helper()
	if err := singleCNClusterState.closeIfActive(false); err != nil {
		t.Fatalf("release single-CN shared fixture: %v", err)
		return
	}
	basicClusterState.Run(t, func() (Cluster, error) {
		return startBasicCluster(basicClusterCNCount, basicClusterSetupTracer(t, basicClusterCNCount))
	}, func(c Cluster) {
		fn(c)
	})
}

// CloseBaseClusterTests releases and resets the process-local shared two-CN
// fixture if it was initialized. Call only after RunBaseClusterTests returns,
// because Run retains callback admission for the duration of its callback.
func CloseBaseClusterTests() error {
	return basicClusterState.CloseIfActive()
}

// RunSingleCNBaseClusterTests reuses the same base-cluster configuration with
// one CN. Switching topology releases the other idle shared fixture first;
// successful tests with the same topology keep reusing their generation.
func RunSingleCNBaseClusterTests(
	t testReporter,
	fn func(Cluster),
) {
	t.Helper()
	if err := basicClusterState.closeIfActive(false); err != nil {
		t.Fatalf("release two-CN shared fixture: %v", err)
		return
	}
	singleCNClusterState.Run(t, func() (Cluster, error) {
		return startBasicCluster(1, basicClusterSetupTracer(t, 1))
	}, func(c Cluster) {
		fn(c)
	})
}

// CloseSingleCNBaseClusterTests releases the process-local one-CN fixture if
// it was initialized. A successful release leaves the fixture reusable for a
// later test invocation, which keeps -count and shuffled test order valid. It
// is a lifecycle boundary for packages that mix the canonical shared one-CN
// suite with specialized clusters; unused fixtures are left reusable so a
// later shared test still initializes normally.
func CloseSingleCNBaseClusterTests() error {
	return singleCNClusterState.CloseIfActive()
}

// discardSingleCNBaseClusterTests destroys the complete shared topology. A
// timed-out remote handoff is diagnostic once its HAKeeper is also gone.
func discardSingleCNBaseClusterTests() error {
	return singleCNClusterState.closeIfActiveWithDiscard(true, true)
}

// Admission is exclusive and all owners of this generation have completed
// cleanup. Keep the generation number monotonic so stale finalizers cannot
// affect a replacement fixture.
func (c *SharedTestCluster) resetGenerationLocked() {
	c.cluster = nil
	c.err = nil
	c.once = sync.Once{}
	c.closed = c.terminalClose
	c.sealed = false
	c.cleanupTried = false
	c.cleanupRegistrations = nil
}
