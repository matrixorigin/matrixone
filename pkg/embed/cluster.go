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
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofrs/flock"
	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/testutil/clusteradmission"
	"github.com/matrixorigin/matrixone/pkg/testutil/portlease"
	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

type state int

const (
	stopped = state(0)
	started = state(1)
)

var (
	clusterPortAllocator = portlease.Allocator{}

	basePortStep  = uint64(20)
	portLeaseSpan = portlease.Span

	clusterID = getInitValue("mo-test.cluster")
)

const (
	clusterInfrastructurePortBaseCount = uint64(3)
	tnPortBaseCount                    = uint64(1)
	cnPortBaseCount                    = uint64(2)

	// ArrowLoadRolloutShutdown is a test-only boundary at the beginning of
	// Cluster.Stop or Cluster.Close. It is inactive unless a test installs the matching fault
	// point, and lets a lifecycle test observe that shutdown has actually
	// entered before it releases an admitted statement.
	ArrowLoadRolloutShutdown = "fj/embed/arrow_load_rollout_shutdown"
)

type clusterPortLease struct {
	base uint64
	next atomic.Uint64
	lock *portlease.Lease
}

type cluster struct {
	sync.RWMutex
	startup startControl

	id       uint64
	state    state
	files    []string
	services []*operator
	startFn  func(*operator) error

	pendingCleanup []*operator
	portLease      *clusterPortLease
	portLeaseBase  uint64
	portLeaseNext  uint64
	testAdmission  *clusteradmission.Lease

	options struct {
		dataPath                    string
		cn                          int
		preStart                    func(ServiceOperator)
		testing                     bool
		testTCPOnly                 bool
		allowConcurrentTestClusters bool
		testAdmissionContext        context.Context
		heartbeatTimeout            time.Duration
		storeTimeout                time.Duration
		// bootstrapTemplate lets this cluster start from, or publish, a
		// bootstrapped template; see ClusterTemplateDirEnv.
		bootstrapTemplate bool
	}
	// ownsDataPath is set when adjust created the data directory.
	ownsDataPath bool
	// everStarted keeps a template from being applied over existing data.
	everStarted bool
	// templateApplied makes the first start wait for fresh store addresses.
	templateApplied bool
	// template holds the template instance ID lock until Close.
	template *clusterTemplate

	ports struct {
		servicePort int
		raftPort    int
		gossipPort  int
	}
}

func NewCluster(
	opts ...Option,
) (Cluster, error) {
	started := time.Now()
	c := &cluster{
		id:    atomic.AddUint64(&clusterID, 1),
		state: stopped,
	}
	for _, opt := range opts {
		opt(c)
	}
	if err := c.adjust(); err != nil {
		c.logTestSetup("cluster-construct", time.Since(started), err)
		return nil, err
	}

	if err := c.initConfigs(); err != nil {
		c.logTestSetup("cluster-construct", time.Since(started), err)
		return cleanupClusterOnError(c, err)
	}

	if err := c.createServiceOperators(0); err != nil {
		c.logTestSetup("cluster-construct", time.Since(started), err)
		return cleanupClusterOnError(c, err)
	}
	c.logTestSetup("cluster-construct", time.Since(started), nil)
	return c, nil
}

// cleanupClusterOnError preserves the cleanup owner when rollback is not yet
// complete. A non-nil cluster returned with an error is not usable, but its
// caller must retain it and retry Close. Returning nil is safe only after Close
// has proved that every service and both cluster leases were released.
func cleanupClusterOnError(c Cluster, cause error) (Cluster, error) {
	if c == nil {
		return nil, cause
	}
	cleanupErr := c.Close()
	if !closeComplete(c, cleanupErr) {
		return c, errors.Join(cause, cleanupErr)
	}
	return nil, errors.Join(cause, cleanupErr)
}

func (c *cluster) ID() uint64 {
	return c.id
}

func (c *cluster) Start() (err error) {
	startCtx, err := c.startup.begin(context.Background())
	if err != nil {
		return err
	}
	defer func() { c.startup.finish(startCtx, err) }()
	c.Lock()
	defer c.Unlock()
	if err = startCtx.Err(); err != nil {
		return err
	}

	if c.state == started {
		return moerr.NewInvalidStateNoCtx("embed mo cluster already started")
	}
	if c.needsCleanupLocked() || c.testAdmission != nil {
		return moerr.NewInvalidStateNoCtx("embedded cluster cleanup is incomplete")
	}
	phaseStarted := time.Now()
	if err = c.ensurePortLeaseLocked(); err != nil {
		c.logTestSetup("port-lease", time.Since(phaseStarted), err)
		return err
	}
	c.logTestSetup("port-lease", time.Since(phaseStarted), nil)

	if c.options.testing {
		useTestProcessMemoryLimit()
		if c.testAdmission != nil {
			return moerr.NewInvalidStateNoCtx(
				"embedded test cluster cleanup is incomplete",
			)
		}
		// The scheduler selects process admission at the lifecycle owner, covering
		// both StartTestCluster and direct NewCluster(WithTesting()) callers.
		mode := clusteradmission.Exclusive
		if concurrentTestClusterProcessesEnabled() {
			mode |= clusteradmission.AllowConcurrentProcesses
		}
		if c.options.allowConcurrentTestClusters {
			mode |= clusteradmission.AllowConcurrent
		}
		admissionStarted := time.Now()
		admissionCtx := startCtx
		if c.options.testAdmissionContext != nil {
			var cancel context.CancelFunc
			admissionCtx, cancel = context.WithCancel(c.options.testAdmissionContext)
			stopCancel := context.AfterFunc(startCtx, cancel)
			defer func() { stopCancel(); cancel() }()
		}
		admission, acquireErr := clusteradmission.Acquire(admissionCtx, mode)
		if acquireErr != nil {
			c.logTestSetup("admission-acquire", time.Since(admissionStarted), acquireErr)
			return acquireErr
		}
		c.testAdmission = admission
		timing := admission.Timing()
		c.logTestSetup("admission-acquire", timing.WaitDuration, nil)
	}

	phaseStarted = time.Now()
	template := c.prepareTemplateLocked()
	c.everStarted = true
	c.template = template
	c.templateApplied = template != nil && template.action == clusterTemplateApplied
	err = c.doStartLocked(0)
	if err == nil && template != nil && template.action == clusterTemplateCreate {
		// Publish the freshly bootstrapped state, then restart from it.
		if err = c.snapshotTemplateLocked(template); err == nil {
			err = c.doStartLocked(0)
		}
	}
	if err == nil && c.templateApplied {
		err = c.waitTemplateAddressesLocked(
			metadata.ServiceType_LOG, metadata.ServiceType_TN, metadata.ServiceType_CN)
	}
	if err != nil {
		c.logTestSetup("service-start", time.Since(phaseStarted), err)
		cleanupErr := c.closeServicesLocked()
		if !c.needsCleanupLocked() {
			cleanupErr = errors.Join(cleanupErr, c.releaseTestAdmissionLocked())
		}
		return errors.Join(err, cleanupErr)
	}
	phase := "service-start"
	if c.templateApplied {
		phase = "service-start-template"
	}
	c.logTestSetup(phase, time.Since(phaseStarted), nil)
	c.templateApplied = false
	c.state = started
	return nil
}

func (c *cluster) doStartLocked(from int) error {
	services := c.services[from:]
	// Each service owns one slot. Join only after every started CN has returned,
	// so rollback cannot race startup and diagnostics retain all failures in
	// configuration order regardless of completion order or concrete error type.
	startErrors := make([]error, len(services))
	var wg sync.WaitGroup
	waitedForStores := false
	for i, s := range services {
		if s.serviceType == metadata.ServiceType_CN && c.templateApplied && from == 0 && !waitedForStores {
			// The template's HAKeeper still lists the source cluster's TN and
			// LogService ports; CNs must not resolve them before they refresh.
			waitedForStores = true
			if err := c.waitTemplateAddressesLocked(
				metadata.ServiceType_LOG, metadata.ServiceType_TN); err != nil {
				startErrors[i] = err
				break
			}
		}
		if s.serviceType != metadata.ServiceType_CN {
			if err := c.startServiceLocked(s); err != nil {
				startErrors[i] = err
				break
			}
			continue
		}

		wg.Add(1)
		go func(i int, s *operator) {
			defer wg.Done()
			startErrors[i] = c.startServiceLocked(s)
		}(i, s)
	}

	wg.Wait()
	return errors.Join(startErrors...)
}

func (c *cluster) startServiceLocked(op *operator) error {
	var err error
	if c.startFn != nil {
		err = c.startFn(op)
	} else {
		err = op.StartContext(c.startup.context())
	}
	if err != nil {
		return errors.Join(
			moerr.NewInternalErrorNoCtxf("embedded cluster %d start %s service %q",
				c.id, op.serviceType, op.sid),
			err,
		)
	}
	return nil
}

// Stop shuts down services and releases test admission while retaining the
// port lease for Start, including configuration changes made while stopped.
// The caller must eventually call Close to release the retained lease.
func (c *cluster) Stop() error {
	return c.shutdown(false)
}

func (c *cluster) Close() error {
	return c.shutdown(true)
}

func (c *cluster) shutdown(releasePorts bool) error {
	// Keep this before the cluster lock and service teardown. A WAIT fault here
	// observes the real shutdown invocation, rather than merely the launch of a
	// goroutine that may not have entered shutdown yet.
	if c.options.testing {
		fault.TriggerFault(ArrowLoadRolloutShutdown)
	}
	c.startup.stop()
	defer c.startup.stopped()

	c.Lock()
	defer c.Unlock()

	started := time.Now()
	err := c.closeServicesLocked()
	c.logTestSetup("service-close", time.Since(started), err)
	if c.needsCleanupLocked() {
		return err
	}
	admissionErr := c.releaseTestAdmissionLocked()
	err = errors.Join(err, admissionErr)
	if admissionErr == nil && releasePorts {
		c.template.release()
		c.template = nil
		started = time.Now()
		portErr := c.releasePortLeaseLocked()
		c.logTestSetup("port-lease-release", time.Since(started), portErr)
		err = errors.Join(err, portErr)
	}
	return err
}

func (c *cluster) closeServicesLocked() error {
	// Detached CNs still depend on the ordinary TN/log services.
	err := c.retryPendingCleanupLocked()
	if len(c.pendingCleanup) == 0 {
		err = errors.Join(err, c.closeServicesFromLocked(0))
	}
	c.state = stopped
	return err
}

func (c *cluster) needsCleanupLocked() bool {
	if len(c.pendingCleanup) != 0 {
		return true
	}
	for _, op := range c.services {
		if op.needsCleanup() {
			return true
		}
	}
	return false
}

// CloseComplete includes lease ownership, but does not suppress Close errors.
func (c *cluster) CloseComplete() bool {
	c.Lock()
	defer c.Unlock()
	return !c.needsCleanupLocked() && c.testAdmission == nil && c.portLease == nil
}

func (c *cluster) closeServicesFromLocked(from int) error {
	var err error
	for i := len(c.services) - 1; i >= from; i-- {
		closeErr := c.services[i].Close()
		err = errors.Join(err, closeErr)
		if c.services[i].needsCleanup() {
			// Keep the remaining dependencies alive.  In particular, a TN
			// drain failure must not close LogService/WAL while accepted
			// handlers are still resolving their terminal state.
			return err
		}
	}
	return err
}

func (c *cluster) GetService(
	sid string,
) (ServiceOperator, error) {
	var v ServiceOperator
	c.ForeachServices(
		func(s ServiceOperator) bool {
			if s.ServiceID() == sid {
				v = s
				return false
			}
			return true
		},
	)

	if v == nil {
		return nil, moerr.NewInvalidStateNoCtx("service not found")
	}

	return v, nil
}

func (c *cluster) ForeachServices(
	fn func(ServiceOperator) bool,
) {
	c.RLock()
	defer c.RUnlock()

	for _, s := range c.services {
		if !fn(s) {
			return
		}
	}
}

func (c *cluster) GetCNService(
	index int,
) (ServiceOperator, error) {
	var v ServiceOperator
	var i int
	c.ForeachServices(
		func(s ServiceOperator) bool {
			if s.ServiceType() == metadata.ServiceType_CN {
				if i == index {
					v = s
					return false
				}
				i++
				return true
			}
			return true
		},
	)

	if v == nil {
		return nil, moerr.NewInvalidStateNoCtx("service not found")
	}

	return v, nil
}

func (c *cluster) StartNewCNService(n int) error {
	ctx := c.startup.context()
	c.Lock()
	defer c.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	if c.state != started {
		panic("cannot start cn services in stopped cluster")
	}
	if err := c.retryPendingCleanupLocked(); err != nil {
		return err
	}
	if err := c.validateAdditionalCNPortCapacityLocked(n); err != nil {
		return err
	}

	serviceFrom := len(c.services)
	cnFrom := c.options.cn
	c.options.cn += n

	if err := c.initCNConfigs(cnFrom); err != nil {
		return errors.Join(err, c.rollbackNewServicesLocked(serviceFrom, cnFrom))
	}
	if err := c.createServiceOperators(serviceFrom); err != nil {
		return errors.Join(err, c.rollbackNewServicesLocked(serviceFrom, cnFrom))
	}

	if err := c.doStartLocked(serviceFrom); err != nil {
		return errors.Join(err, c.rollbackNewServicesLocked(serviceFrom, cnFrom))
	}
	return nil
}

func (c *cluster) rollbackNewServicesLocked(serviceFrom, cnFrom int) error {
	newServices := append([]*operator(nil), c.services[serviceFrom:]...)
	err := c.closeServicesFromLocked(serviceFrom)
	c.services = c.services[:serviceFrom]
	c.files = c.files[:serviceFrom]
	c.options.cn = cnFrom

	for _, op := range newServices {
		if op.needsCleanup() {
			c.pendingCleanup = append(c.pendingCleanup, op)
		}
	}
	return err
}

func (c *cluster) retryPendingCleanupLocked() error {
	pending := c.pendingCleanup
	c.pendingCleanup = nil

	var err error
	for i := len(pending) - 1; i >= 0; i-- {
		op := pending[i]
		closeErr := op.Close()
		err = errors.Join(err, closeErr)
		if op.needsCleanup() {
			// Preserve acquisition order for the next reverse retry.
			clear(pending[i+1:])
			c.pendingCleanup = pending[:i+1]
			break
		}
	}
	return err
}

func (c *cluster) adjust() error {
	if c.options.cn == 0 {
		c.options.cn = 1
	}
	if err := validateInitialCNPortCapacity(c.options.cn); err != nil {
		return err
	}

	createdDataPath := false
	if c.options.dataPath == "" {
		dataPath, err := os.MkdirTemp(os.TempDir(), "mo-cluster-test-")
		if err != nil {
			return err
		}
		c.options.dataPath = dataPath
		createdDataPath = true
		c.ownsDataPath = true
	}
	lease, err := acquireClusterPortLease()
	if err != nil {
		if createdDataPath {
			err = errors.Join(err, os.RemoveAll(c.options.dataPath))
			c.options.dataPath = ""
		}
		return err
	}
	c.portLease = lease
	c.portLeaseBase = lease.base
	c.portLeaseNext = lease.base
	cleanup := func(cause error) error {
		cause = errors.Join(cause, c.releasePortLeaseLocked())
		if createdDataPath {
			cause = errors.Join(cause, os.RemoveAll(c.options.dataPath))
			c.options.dataPath = ""
		}
		return cause
	}
	if c.ports.servicePort, err = c.nextBasePort(); err != nil {
		return cleanup(err)
	}
	if c.ports.raftPort, err = c.nextBasePort(); err != nil {
		return cleanup(err)
	}
	if c.ports.gossipPort, err = c.nextBasePort(); err != nil {
		return cleanup(err)
	}
	return nil
}

func (c *cluster) createServiceOperators(from int) error {
	for i, f := range c.files[from:] {
		s, err := newService(
			f,
			i,
			func(o *operator) {
				if o.serviceType == metadata.ServiceType_LOG {
					o.cfg.LogService.UpdateAddresses(
						"127.0.0.1",
						c.ports.servicePort,
						c.ports.raftPort,
						c.ports.gossipPort,
					)
					o.cfg.LogService.UUID = uuid.NewString()
					o.cfg.LogService.BootstrapConfig.InitHAKeeperMembers = []string{"131072:" + o.cfg.LogService.UUID}
				}
			},
			c.options.testing,
		)
		if err != nil {
			return err
		}
		if c.options.heartbeatTimeout > 0 {
			s.Adjust(func(cfg *ServiceConfig) {
				applyHAKeeperHeartbeatTimeout(cfg, s.serviceType, c.options.heartbeatTimeout)
			})
		}
		if c.options.storeTimeout > 0 && s.serviceType == metadata.ServiceType_LOG {
			s.Adjust(func(cfg *ServiceConfig) {
				cfg.LogService.HAKeeperConfig.TNStoreTimeout.Duration = c.options.storeTimeout
				cfg.LogService.HAKeeperConfig.CNStoreTimeout.Duration = c.options.storeTimeout
			})
		}
		if c.options.testing {
			adjustTestingClusterTiming(s)
			s.Adjust(applyTestingHAKeeperBackendReadTimeout)
			if c.options.testTCPOnly && s.serviceType == metadata.ServiceType_CN {
				s.Adjust(func(cfg *ServiceConfig) {
					cfg.CN.Frontend.UnixSocketAddress = ""
				})
			}
		}

		if c.options.preStart != nil {
			c.options.preStart(s)
		}
		c.services = append(c.services, s)
	}
	return nil
}

func applyTestingHAKeeperBackendReadTimeout(cfg *ServiceConfig) {
	// The race detector can stall the embedded HAKeeper longer than its
	// production transport budget. Do not let that transport deadline preempt
	// the test heartbeat recovery window. Explicit service configuration wins.
	if cfg.HAKeeperClient.BackendReadTimeout.Duration == 0 {
		cfg.HAKeeperClient.BackendReadTimeout.Duration = testHAKeeperBackendReadTimeout
	}
}

func applyHAKeeperHeartbeatTimeout(
	cfg *ServiceConfig,
	serviceType metadata.ServiceType,
	timeout time.Duration,
) {
	switch serviceType {
	case metadata.ServiceType_CN:
		cfg.CN.HAKeeper.HeatbeatTimeout.Duration = timeout
	case metadata.ServiceType_TN:
		// Keep the legacy [dn] alias effective for callers that still use it.
		if cfg.TN_please_use_getTNServiceConfig == nil {
			cfg.TN_please_use_getTNServiceConfig = cfg.TNCompatible
		}
		if cfg.TN_please_use_getTNServiceConfig != nil {
			cfg.TN_please_use_getTNServiceConfig.HAKeeper.HeatbeatTimeout.Duration = timeout
		}
		if cfg.TNCompatible != nil && cfg.TNCompatible != cfg.TN_please_use_getTNServiceConfig {
			cfg.TNCompatible.HAKeeper.HeatbeatTimeout.Duration = timeout
		}
	}
}

func (c *cluster) initConfigs() error {
	if err := c.initLogServiceConfig(); err != nil {
		return err
	}

	if err := c.initTNServiceConfig(); err != nil {
		return err
	}

	return c.initCNConfigs(0)
}

func (c *cluster) initCNConfigs(from int) error {
	for i := from; i < c.options.cn; i++ {
		file := filepath.Join(c.options.dataPath, fmt.Sprintf("cn-%d.toml", i))
		c.files = append(c.files, file)
		text, err := genConfigText(
			cnConfig,
			templateArgs{
				I:            i,
				ID:           c.id,
				DataDir:      c.options.dataPath,
				ServicePort:  c.ports.servicePort,
				NextBasePort: c.nextBasePort,
			},
		)
		if err != nil {
			return err
		}
		err = genConfig(file, text)
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) initLogServiceConfig() error {
	file := filepath.Join(c.options.dataPath, "log.toml")
	c.files = append(c.files, file)
	text, err := genConfigText(
		logConfig,
		templateArgs{
			ID:           c.id,
			DataDir:      c.options.dataPath,
			ServicePort:  c.ports.servicePort,
			NextBasePort: c.nextBasePort,
		},
	)
	if err != nil {
		return err
	}
	return genConfig(file, text)
}

func (c *cluster) initTNServiceConfig() error {
	file := filepath.Join(c.options.dataPath, "tn.toml")
	c.files = append(c.files, file)
	text, err := genConfigText(
		tnConfig,
		templateArgs{
			ID:           c.id,
			DataDir:      c.options.dataPath,
			ServicePort:  c.ports.servicePort,
			NextBasePort: c.nextBasePort,
		},
	)
	if err != nil {
		return err
	}
	return genConfig(file, text)
}

func acquireClusterPortLease() (*clusterPortLease, error) {
	lease, err := clusterPortAllocator.Acquire()
	if err != nil {
		return nil, err
	}
	return wrapClusterPortLease(lease), nil
}

func tryAcquireClusterPortLease(base uint64) (*clusterPortLease, bool, error) {
	lease, locked, err := clusterPortAllocator.TryAcquire(base)
	if err != nil || !locked {
		return nil, locked, err
	}
	return wrapClusterPortLease(lease), true, nil
}

func wrapClusterPortLease(lease *portlease.Lease) *clusterPortLease {
	result := &clusterPortLease{base: lease.Base(), lock: lease}
	result.next.Store(lease.Base())
	return result
}

func portBaseCapacity() (uint64, error) {
	if basePortStep == 0 || portLeaseSpan == 0 {
		return 0, moerr.NewInvalidStateNoCtxf(
			"invalid embedded cluster port lease: step=%d span=%d",
			basePortStep,
			portLeaseSpan,
		)
	}
	return (portLeaseSpan - 1) / basePortStep, nil
}

func validateInitialCNPortCapacity(cn int) error {
	if cn < 0 {
		return moerr.NewInvalidInputNoCtxf("CN count cannot be negative: %d", cn)
	}
	capacity, err := portBaseCapacity()
	if err != nil {
		return err
	}
	fixed := clusterInfrastructurePortBaseCount + tnPortBaseCount
	if capacity < fixed {
		return moerr.NewInvalidStateNoCtxf(
			"embedded cluster port lease has %d slots, fewer than %d required infrastructure slots",
			capacity,
			fixed,
		)
	}
	maxCN := (capacity - fixed) / cnPortBaseCount
	if uint64(cn) > maxCN {
		return moerr.NewInvalidInputNoCtxf(
			"CN count %d exceeds embedded cluster port lease capacity %d",
			cn,
			maxCN,
		)
	}
	return nil
}

func (c *cluster) validateAdditionalCNPortCapacityLocked(n int) error {
	if n < 0 {
		return moerr.NewInvalidInputNoCtxf("additional CN count cannot be negative: %d", n)
	}
	if c.portLease == nil {
		return moerr.NewInvalidStateNoCtx("embedded cluster has no port lease")
	}
	if basePortStep == 0 || portLeaseSpan == 0 {
		return moerr.NewInvalidStateNoCtxf(
			"invalid embedded cluster port lease: step=%d span=%d",
			basePortStep,
			portLeaseSpan,
		)
	}
	current := c.portLease.next.Load()
	base := c.portLease.base
	if current < base || current-base >= portLeaseSpan {
		return moerr.NewInvalidStateNoCtxf(
			"embedded cluster port allocator is outside its lease: base=%d current=%d span=%d",
			base,
			current,
			portLeaseSpan,
		)
	}
	remainingSlots := (portLeaseSpan - 1 - (current - base)) / basePortStep
	maxAdditionalCN := remainingSlots / cnPortBaseCount
	if uint64(n) > maxAdditionalCN {
		return moerr.NewInvalidInputNoCtxf(
			"cannot add %d CN services: embedded cluster port lease has capacity for %d",
			n,
			maxAdditionalCN,
		)
	}
	return nil
}

func (c *cluster) nextBasePort() (int, error) {
	if c.portLease == nil {
		return 0, moerr.NewInvalidStateNoCtx("embedded cluster has no port lease")
	}
	base := c.portLease.base
	for {
		current := c.portLease.next.Load()
		if current < base || basePortStep == 0 || portLeaseSpan == 0 ||
			current-base >= portLeaseSpan ||
			basePortStep >= portLeaseSpan-(current-base) {
			return 0, moerr.NewInvalidStateNoCtxf(
				"embedded cluster %d exhausted port range [%d, %d)",
				c.id,
				base,
				base+portLeaseSpan,
			)
		}
		next := current + basePortStep
		if !c.portLease.next.CompareAndSwap(current, next) {
			continue
		}
		c.portLeaseNext = next
		return int(next), nil
	}
}

func (c *cluster) ensurePortLeaseLocked() error {
	if c.portLease != nil {
		return nil
	}
	lease, locked, err := tryAcquireClusterPortLease(c.portLeaseBase)
	if err != nil {
		return err
	}
	if !locked {
		return moerr.NewInvalidStateNoCtxf(
			"embedded cluster port range [%d, %d) is in use",
			c.portLeaseBase, c.portLeaseBase+portLeaseSpan)
	}
	lease.next.Store(c.portLeaseNext)
	c.portLease = lease
	return nil
}

func (c *cluster) releasePortLeaseLocked() error {
	if c.portLease == nil {
		return nil
	}
	c.portLeaseNext = c.portLease.next.Load()
	err := c.portLease.lock.Close()
	if err == nil {
		c.portLease = nil
	}
	return err
}

func (c *cluster) releaseTestAdmissionLocked() error {
	if c.testAdmission == nil {
		return nil
	}
	admission := c.testAdmission
	started := time.Now()
	if err := admission.Release(); err != nil {
		c.logTestSetup("admission-release", time.Since(started), err)
		return err
	}
	c.logTestSetup("admission-release", time.Since(started), nil)
	c.testAdmission = nil
	return nil
}

func (c *cluster) logTestSetup(phase string, duration time.Duration, err error) {
	if !c.options.testing {
		return
	}
	status := "ready"
	if err != nil {
		status = "error"
	}
	extra := ""
	if c.testAdmission != nil {
		timing := c.testAdmission.Timing()
		extra = fmt.Sprintf(
			" wait=%s hold=%s admission_released=%t",
			timing.WaitDuration,
			timing.HoldDuration,
			!timing.ReleasedAt.IsZero(),
		)
	}
	fmt.Fprintf(os.Stderr,
		"MO_UT_SETUP fixture=embedded-cluster cluster_id=%d pid=%d phase=%s duration=%s status=%s%s\n",
		c.id, os.Getpid(), phase, duration, status, extra)
}

func genConfig(
	file string,
	cfg string,
) error {
	f, err := os.Create(file)
	if err != nil {
		return err
	}
	if _, err := f.WriteString(cfg); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return nil
}

func getInitValue(name string) uint64 {
	if name == "" {
		panic("name cannot be empty")
	}

	fileName := filepath.Join(
		os.TempDir(),
		name,
	)

	fl := flock.New(fmt.Sprintf("%s.lock", fileName))
	if err := fl.Lock(); err != nil {
		panic(err)
	}
	defer func() {
		if err := fl.Unlock(); err != nil {
			panic(err)
		}
	}()

	exists := true
	f, err := os.Open(fileName)
	if err != nil {
		if !os.IsNotExist(err) {
			panic(err)
		}
		exists = false
	} else {
		if err := f.Close(); err != nil {
			panic(err)
		}
	}

	flag := os.O_RDWR
	if !exists {
		flag |= os.O_CREATE
	}
	file, err := os.OpenFile(fileName, flag, 0666)
	if err != nil {
		panic(err)
	}
	defer file.Close()

	data := make([]byte, 8)
	n, err := file.Read(data)
	if err != nil && err != io.EOF {
		panic(err)
	}
	value := portlease.MinPort
	if n > 0 {
		value = binary.BigEndian.Uint64(data)
	}
	if value > portlease.MaxPort {
		value = portlease.MinPort
	}
	binary.BigEndian.PutUint64(data, value+1000)

	if _, err = file.Seek(0, 0); err != nil {
		panic(err)
	}

	_, err = file.Write(data)
	if err != nil {
		panic(err)
	}
	if err := file.Sync(); err != nil {
		panic(err)
	}

	dir, err := os.Open(filepath.Dir(fileName))
	if err != nil {
		panic(err)
	}
	if err := dir.Sync(); err != nil {
		panic(err)
	}

	return uint64(value)
}
