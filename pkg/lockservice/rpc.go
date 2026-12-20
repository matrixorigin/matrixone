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
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/log"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
	"go.uber.org/zap"
)

var (
	defaultRPCTimeout           = time.Second * 10
	defaultRPCWriteTimeout      = time.Second * 3
	defaultRPCEnqueueTimeout    = time.Second * 5
	defaultHandleWorkers        = 12
	defaultHandleGetTxnWorkers  = 4
	defaultOwnerSnapshotWorkers = 4
	// Recovery identity and validation probes must fail fast when a remote lock
	// service is gone. Factory execution and process-local queue admission are
	// different failure domains: the former is peer health, while the latter is
	// transient local congestion and must not trip the peer circuit breaker.
	recoveryBackendCreateWaitTimeout = 500 * time.Millisecond
	backendCreateQueueWaitTimeout    = 5 * time.Second
	// Recovery endpoints are hints: eviction safely falls back to service
	// discovery and the negative-response confirmation path. Keep a hard bound
	// so historical CN UUID churn cannot grow the client for its whole lifetime.
	maxRecoveryBackendEntries = 4096
	// The system resolver may retain a container hostname across endpoint
	// recreation in a long-lived CGO process. Recovery must query DNS again;
	// the pure-Go resolver has no cross-request result cache.
	recoveryResolver = &net.Resolver{PreferGo: true, StrictErrors: true}
)

func acquireRequest() *pb.Request {
	return reuse.Alloc[pb.Request](nil)
}

func releaseRequest(request *pb.Request) {
	reuse.Free(request, nil)
}

func acquireResponse() *pb.Response {
	return reuse.Alloc[pb.Response](nil)
}

func releaseResponse(v morpc.Message) {
	reuse.Free(v.(*pb.Response), nil)
}

type client struct {
	service          string
	logger           *log.MOLogger
	cfg              *morpc.Config
	cluster          clusterservice.MOCluster
	client           morpc.RPCClient
	retryInitialDial bool
	// Control traffic is ping/pong only and uses a separate MORPC client. A
	// data read timeout can therefore verify peer liveness without queueing
	// behind the data TCP, writer, Flush, or reconnect lifecycle it diagnoses.
	controlClient morpc.ControlClient
	// Recovery identity/liveness probes may deliberately reset their transport
	// after detecting a stale CN incarnation. Keep them isolated so recovery
	// cannot interrupt concurrent Lock/Unlock traffic on the normal client.
	activeTxnClient morpc.RPCClient
	// Service validation is evidence for disabling allocator binds. Keep it off
	// the actively reset recovery transport and always route it to the address
	// returned by discovery, rather than a cached recovery endpoint.
	validationClient morpc.RPCClient
	// Periodic remote-lock keepalives use an independent MORPC client so their
	// queue, writer, Flush, read timeout, and reconnect lifecycle cannot be
	// blocked by Lock/Unlock traffic on the normal client.
	keeperClient morpc.RPCClient

	recoveryResetOnce sync.Once
	recoveryResetC    chan struct{} // context-aware serialization of slow reset work
	recoveryMu        sync.RWMutex
	recoveryBackends  map[string]recoveryBackend // CN UUID -> recovery endpoint
	resolveBackend    func(context.Context, string) (string, error)

	closeOnce sync.Once
	closeErr  error
}

type recoveryBackend struct {
	discovered string
	endpoint   string
}

type ClientOption func(c *client)

func withInitialDialRetry(c *client) {
	c.retryInitialDial = true
}

func (c *client) normalClientConfig() morpc.Config {
	cfg := *c.cfg
	if c.retryInitialDial {
		// Leave ~2.8s of the default 5s budget for a second dial after
		// the 200ms backoff. Keep all other transports on their own policy.
		cfg.BackendOptions = append(
			append([]morpc.BackendOption(nil), cfg.BackendOptions...),
			morpc.WithBackendInitialDialTimeout(2*time.Second),
		)
	}
	return cfg
}

func WithMOCluster(cluster clusterservice.MOCluster) ClientOption {
	return func(c *client) {
		c.cluster = cluster
	}
}

func NewClient(
	service string,
	cfg morpc.Config,
	opts ...ClientOption,
) (_ Client, err error) {
	c := &client{
		logger:           getLogger(service),
		service:          service,
		cfg:              &cfg,
		recoveryBackends: make(map[string]recoveryBackend),
	}
	var createdClients []io.Closer
	defer func() {
		if err != nil {
			err = errors.Join(err, closeCreatedClients(createdClients))
		}
	}()
	c.resolveBackend = resolveTCP4Endpoint
	for _, applyFn := range opts {
		applyFn(c)
	}
	if c.cluster == nil {
		c.cluster = clusterservice.GetMOCluster(service)
	}
	c.cfg.Adjust()
	// add read timeout for lockservice client, to avoid remote lock hung and cannot read the lock response
	// due to tcp disconnected.
	c.cfg.BackendOptions = append(c.cfg.BackendOptions,
		morpc.WithBackendReadTimeout(defaultRPCTimeout),
		morpc.WithBackendFreeOrphansResponse(releaseResponse))

	// Bound process-local create-queue congestion for every transport. Normal
	// Lock/Unlock, keepalive, and control traffic must otherwise follow the
	// caller's context: a healthy peer can legitimately take more than 500ms to
	// establish a cold connection when a CN is CPU saturated.
	*c.cfg = withBackendCreateQueueWaitTimeout(*c.cfg)
	controlClient, err := c.cfg.NewControlClient(
		service,
		"lock-control-client",
		func() morpc.Message { return acquireResponse() })
	if err != nil {
		return nil, err
	}
	c.controlClient = controlClient
	createdClients = append(createdClients, controlClient)
	c.cfg.BackendOptions = append(
		c.cfg.BackendOptions,
		morpc.WithBackendLivenessProbe(func(ctx context.Context, remote string) error {
			return controlClient.Ping(ctx, remote)
		}),
	)
	recoveryConfig := withBackendCreateWaitTimeout(*c.cfg)

	client, err := c.normalClientConfig().NewClient(
		service,
		"lock-client",
		func() morpc.Message { return acquireResponse() })
	if err != nil {
		return nil, err
	}
	c.client = client
	createdClients = append(createdClients, client)
	activeTxnClient, err := recoveryConfig.NewClient(
		service,
		"lock-active-txn-client",
		func() morpc.Message { return acquireResponse() })
	if err != nil {
		return nil, err
	}
	c.activeTxnClient = activeTxnClient
	createdClients = append(createdClients, activeTxnClient)
	validationClient, err := recoveryConfig.NewClient(
		service,
		"lock-validation-client",
		func() morpc.Message { return acquireResponse() })
	if err != nil {
		return nil, err
	}
	c.validationClient = validationClient
	createdClients = append(createdClients, validationClient)
	keeperConfig := *c.cfg
	keeperConfig.BackendOptions = append(
		append([]morpc.BackendOption(nil), c.cfg.BackendOptions...),
		morpc.WithBackendRequestRelease(func(message morpc.Message) {
			releaseRequest(message.(*pb.Request))
		}),
	)
	keeperClient, err := keeperConfig.NewClient(
		service,
		"lock-keeper-client",
		func() morpc.Message { return acquireResponse() })
	if err != nil {
		return nil, err
	}
	c.keeperClient = keeperClient
	createdClients = append(createdClients, keeperClient)
	return c, nil
}

func withBackendCreateWaitTimeout(cfg morpc.Config) morpc.Config {
	cfg.ClientOptions = append(
		append([]morpc.ClientOption(nil), cfg.ClientOptions...),
		morpc.WithClientAutoCreateWaitTimeout(
			recoveryBackendCreateWaitTimeout,
		),
	)
	return cfg
}

func withBackendCreateQueueWaitTimeout(cfg morpc.Config) morpc.Config {
	cfg.ClientOptions = append(
		append([]morpc.ClientOption(nil), cfg.ClientOptions...),
		morpc.WithClientAutoCreateQueueWaitTimeout(
			backendCreateQueueWaitTimeout,
		),
	)
	return cfg
}

func closeCreatedClients(clients []io.Closer) error {
	var err error
	for idx := len(clients) - 1; idx >= 0; idx-- {
		err = errors.Join(err, clients[idx].Close())
	}
	return err
}

func (c *client) Send(ctx context.Context, request *pb.Request) (*pb.Response, error) {
	resp, _, err := c.send(ctx, request, nil)
	return resp, err
}

// Only a failure before MORPC accepts the request proves that the owner
// cannot have granted it. The same error code from Future.Get or a peer
// does not carry that guarantee.
func (c *client) send(ctx context.Context, request *pb.Request, first *activeTxn) (resp *pb.Response, submitted bool, err error) {
	method := request.Method
	if err := checkMethodVersion(ctx, c.service, request); err != nil {
		return nil, false, err
	}
	f, err := c.asyncSend(ctx, request, false, first)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	if first != nil {
		first.markBindSubmitted(request.LockTable, c.logger)
	}

	v, err := f.Get()
	if err != nil {
		observeLockserviceRemoteRPCError(method, err)
		return nil, true, err
	}
	resp = v.(*pb.Response)
	if err := resp.UnwrapError(); err != nil {
		observeLockserviceRemoteRPCError(method, err)
		releaseResponse(resp)
		// uuid and ip changed, async refresh cluster
		if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
			c.cluster.ForceRefresh(false)
		}
		return nil, true, err
	}
	return resp, true, nil
}

func checkMethodVersion(
	ctx context.Context,
	service string,
	req *pb.Request,
) error {
	err := runtime.CheckMethodVersion(ctx, service, methodVersions, req)
	if err != nil && req.Method == pb.Method_GetTxnWaitingListOnLockTable {
		// This method has an explicit Lock-response capability handshake. If the
		// process-wide deployment protocol later moves below v28, surface the
		// loss as a terminal capability error instead of an Internal error that
		// remote snapshot retry loops would treat as transport-transient.
		return moerr.NewNotSupportedNoCtx(
			"owner-local lock wait snapshot is unavailable in the current protocol version")
	}
	if err != nil && req.Method == pb.Method_LockWriterFair {
		// This method is deliberately capability-bearing. A local rollout gate
		// below v99 is equivalent to an old remote owner: reject before admission
		// so remoteLockTable can retry the logical request as Exclusive.
		return moerr.NewNotSupportedNoCtx(
			"writer-fair lock admission is unavailable in the current protocol version")
	}
	if err != nil && (req.Method == pb.Method_TryLock || req.Method == pb.Method_ForwardTryLock) {
		// A FastFail conflict is only recoverable when both peers support the
		// typed negative acknowledgement and its cleanup capabilities. Never
		// retry this request as an ordinary waitable Lock against an old peer.
		return moerr.NewNotSupportedNoCtx(
			"nonblocking row lock admission is unavailable in the current protocol version")
	}
	if err != nil && (req.Method == pb.Method_BeginDrain || req.Method == pb.Method_QueryDrain) {
		return moerr.NewNotSupportedNoCtx(
			"instance-bound lock-service drain is unavailable in the current protocol version")
	}
	return err
}

func (c *client) AsyncSend(ctx context.Context, request *pb.Request) (*morpc.Future, error) {
	return c.asyncSend(ctx, request, true, nil)
}

// lookupLockServiceAddress resolves an internal lock protocol endpoint from
// the raw CN inventory. A CN starts and identity-fences its lock RPC server
// before it becomes eligible for new SQL work, so public admission filtering
// must not hide an existing lock-table owner during that startup window.
func (c *client) lookupLockServiceAddress(
	ctx context.Context,
	serviceID string,
) (string, error) {
	var address string
	err := clusterservice.GetCNServiceRawWithContext(
		ctx,
		c.cluster,
		clusterservice.NewServiceIDSelector(serviceID),
		func(s metadata.CNService) bool {
			address = s.LockServiceAddress
			return false
		},
	)
	return address, err
}

// cachedLockServiceOwners reads the existing raw inventory without refreshing
// discovery or sending an RPC. WorkState and public SQL admission must not
// hide a lock owner that still has a live internal listener.
func (c *client) cachedLockServiceOwners(ctx context.Context, scratch []string) ([]string, error) {
	owners := scratch[:0]
	err := clusterservice.GetCNServiceRawWithContext(
		ctx, c.cluster, clusterservice.NewSelectAll(),
		func(cn metadata.CNService) bool {
			owners = append(owners, cn.ServiceID)
			return true
		},
	)
	return owners, err
}

// confirmLockServiceOwner is used only when a cold publisher's keeper
// snapshot lacks the TN-selected owner. Use current raw discovery first,
// refreshing only on a miss, just as sending the first Lock RPC would do.
func (c *client) confirmLockServiceOwner(ctx context.Context, serviceID string) (bool, error) {
	sid := getUUIDFromServiceIdentifier(serviceID)
	address, err := c.lookupLockServiceAddress(ctx, sid)
	if err != nil || address != "" {
		return address != "", err
	}
	if err := c.refreshCluster(ctx); err != nil {
		return false, err
	}
	address, err = c.lookupLockServiceAddress(ctx, sid)
	return address != "", err
}

func (c *client) refreshCluster(ctx context.Context) error {
	if refresher, ok := c.cluster.(interface {
		Refresh(context.Context) error
	}); ok {
		return refresher.Refresh(ctx)
	}
	// External cluster implementations have no cancellable refresh contract.
	c.cluster.ForceRefresh(false)
	return ctx.Err()
}

// activeTxnOwnerPresent consults the local raw membership view, without an RPC,
// a discovery refresh, or a connection reset. Absence is only a reason to defer
// probing: it is not an authoritative negative GetActiveTxn response.
func (c *client) activeTxnOwnerPresent(ctx context.Context, serviceID string) (bool, error) {
	address, err := c.lookupLockServiceAddress(ctx, getUUIDFromServiceIdentifier(serviceID))
	if err == nil && address == "" {
		v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("owner-absent").Inc()
	}
	return address != "", err
}

func (c *client) asyncSend(
	ctx context.Context,
	request *pb.Request,
	useKeeperTransport bool,
	first *activeTxn,
) (*morpc.Future, error) {
	// FIXME(fagongzi): too many mem alloc in trace
	ctx, span := trace.Debug(ctx, "lockservice.client.send")
	defer span.End()

	method := request.Method
	keeperOwnsRequest := useKeeperTransport && method == pb.Method_KeepRemoteLock
	returnError := func(err error) (*morpc.Future, error) {
		err = moerr.AttachCause(ctx, err)
		observeLockserviceRemoteRPCError(method, err)
		if keeperOwnsRequest {
			releaseRequest(request)
		}
		return nil, err
	}
	var sid = ""
	var address string
	for i := 0; i < 2; i++ {
		var lookupErr error
		switch request.Method {
		case pb.Method_ForwardLock,
			pb.Method_ForwardTryLock:
			sid = getUUIDFromServiceIdentifier(request.Lock.Options.ForwardTo)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_Lock,
			pb.Method_TryLock,
			pb.Method_LockWriterFair,
			pb.Method_Unlock,
			pb.Method_BatchUnlock,
			pb.Method_GetTxnLock,
			pb.Method_GetLockHolder,
			pb.Method_KeepRemoteLock:
			sid = getUUIDFromServiceIdentifier(request.LockTable.ServiceID)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_ValidateService:
			sid = getUUIDFromServiceIdentifier(request.ValidateService.ServiceID)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_GetWaitingList,
			pb.Method_GetTxnWaitingListOnLockTable:
			sid = getUUIDFromServiceIdentifier(request.GetWaitingList.Txn.CreatedOn)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_GetActiveTxn:
			sid = getUUIDFromServiceIdentifier(request.GetActiveTxn.ServiceID)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_CheckActiveTxn:
			sid = getUUIDFromServiceIdentifier(request.CheckActiveTxn.ServiceID)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		case pb.Method_AbortRemoteDeadlockTxn:
			sid = getUUIDFromServiceIdentifier(request.AbortRemoteDeadlockTxn.Txn.WaiterAddress)
			address, lookupErr = c.lookupLockServiceAddress(ctx, sid)
		default:
			values := c.cluster.GetAllTNServices()
			if len(values) > 0 {
				address = values[0].LockServiceAddress
			}
		}
		if lookupErr != nil {
			return returnError(lookupErr)
		}
		if address != "" {
			break
		}
		if i == 0 {
			if err := c.refreshCluster(ctx); err != nil {
				return returnError(err)
			}
		}
	}
	if address == "" {
		var cns []string
		if err := clusterservice.GetCNServiceRawWithContext(
			ctx,
			c.cluster,
			clusterservice.NewSelectAll(),
			func(s metadata.CNService) bool {
				cns = append(cns, s.ServiceID)
				return true
			}); err != nil {
			return returnError(err)
		}
		c.logger.Error("cannot find lockservice address",
			zap.String("target", sid),
			zap.Any("cns", cns),
			zap.String("request", request.DebugString()))
		return returnError(moerr.NewBackendCannotConnectNoCtx(
			"lockservice service " + sid + " is absent from cluster inventory"))
	}
	transport := c.client
	if keeperOwnsRequest {
		transport = c.keeperTransport()
	} else if request.Method == pb.Method_ValidateService {
		transport = c.validationTransport()
	} else if isActiveTxnMethod(request.Method) {
		address = c.activeTxnBackend(sid, address)
		transport = c.activeTxnTransport()
	}
	if first != nil && !first.canSendBind(request.LockTable) {
		return nil, ErrLockTableBindChanged
	}
	f, err := transport.Send(ctx, address, request)
	if err != nil {
		return returnError(err)
	}
	return f, err
}

func observeLockserviceRemoteRPCError(method pb.Method, err error) {
	if errorType := lockserviceRemoteRPCErrorType(err); errorType != "" {
		v2.NewLockserviceRemoteRPCErrorCounter(method.String(), errorType).Inc()
	}
}

func lockserviceRemoteRPCErrorType(err error) string {
	if err == nil {
		return ""
	}
	if moerr.IsMoErrCode(err, moerr.ErrRPCTimeout) {
		return "rpc_timeout"
	}
	if moerr.IsMoErrCode(err, moerr.ErrBackendCannotConnect) {
		return "backend_cannot_connect"
	}
	if errors.Is(err, morpc.ErrBackendCreateTimeout) {
		return "backend_create_timeout"
	}
	if moerr.IsMoErrCode(err, moerr.ErrBackendClosed) {
		return "backend_closed"
	}
	if moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "unexpected_eof"
	}
	if errors.Is(err, io.EOF) {
		return "eof"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return ""
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	errText := err.Error()
	switch {
	case strings.Contains(errText, "i/o timeout"),
		strings.Contains(errText, "deadline exceeded"),
		strings.Contains(errText, "timeout"):
		return "timeout"
	case strings.Contains(errText, "unexpected EOF"):
		return "unexpected_eof"
	case strings.Contains(errText, "EOF"):
		return "eof"
	}
	return ""
}

func (c *client) Close() error {
	c.closeOnce.Do(func() {
		clients := make([]io.Closer, 0, 5)
		if c.client != nil {
			clients = append(clients, c.client)
		}
		if c.activeTxnClient != nil && c.activeTxnClient != c.client {
			clients = append(clients, c.activeTxnClient)
		}
		if c.validationClient != nil &&
			c.validationClient != c.client &&
			c.validationClient != c.activeTxnClient {
			clients = append(clients, c.validationClient)
		}
		if c.keeperClient != nil &&
			c.keeperClient != c.client &&
			c.keeperClient != c.activeTxnClient &&
			c.keeperClient != c.validationClient {
			clients = append(clients, c.keeperClient)
		}
		if c.controlClient != nil {
			controlRPCClient, isRPCClient := c.controlClient.(morpc.RPCClient)
			if !isRPCClient ||
				(controlRPCClient != c.client &&
					controlRPCClient != c.activeTxnClient &&
					controlRPCClient != c.validationClient &&
					controlRPCClient != c.keeperClient) {
				clients = append(clients, c.controlClient)
			}
		}
		c.closeErr = closeClientsConcurrently(clients)
	})
	return c.closeErr
}

func closeClientsConcurrently(clients []io.Closer) error {
	errs := make([]error, len(clients))
	var wg sync.WaitGroup
	wg.Add(len(clients))
	for idx, client := range clients {
		go func() {
			defer wg.Done()
			errs[idx] = client.Close()
		}()
	}
	wg.Wait()
	return errors.Join(errs...)
}

func isActiveTxnMethod(method pb.Method) bool {
	return method == pb.Method_GetActiveTxn || method == pb.Method_CheckActiveTxn
}

func (c *client) activeTxnTransport() morpc.RPCClient {
	if c.activeTxnClient != nil {
		return c.activeTxnClient
	}
	// Preserve compatibility for tests and embedders that construct client
	// directly. Production NewClient always installs the isolated transport.
	return c.client
}

func (c *client) validationTransport() morpc.RPCClient {
	if c.validationClient != nil {
		return c.validationClient
	}
	// Preserve compatibility for tests and embedders that construct client
	// directly. Production NewClient always installs the isolated transport.
	return c.client
}

func (c *client) keeperTransport() morpc.RPCClient {
	if c.keeperClient != nil {
		return c.keeperClient
	}
	// Preserve compatibility for tests and embedders that construct client
	// directly. Production NewClient always installs the isolated transport.
	return c.client
}

// ResetBackend detaches the pooled connection for one CN incarnation. The
// address can remain unchanged across a hot recreate, so service discovery
// refresh alone is insufficient to prevent reuse of the stale backend.
func (c *client) ResetBackend(parent context.Context, serviceID string) (err error) {
	sid := getUUIDFromServiceIdentifier(serviceID)
	started := time.Now()
	var staleAddress, address, endpoint string
	defer func() {
		result := "success"
		if err != nil {
			result = "failure"
		}
		v2.TxnLockActiveTxnRecoveryCounter.WithLabelValues("backend-reset-" + result).Inc()
		if c.logger == nil {
			return
		}
		fields := []zap.Field{
			zap.String("service-id", serviceID),
			zap.String("cn-id", sid),
			zap.String("stale-address", staleAddress),
			zap.String("discovered-address", address),
			zap.String("resolved-endpoint", endpoint),
			zap.Duration("duration", time.Since(started)),
		}
		if err != nil {
			c.logger.Warn("active-txn recovery backend reset failed",
				append(fields, zap.Error(err))...)
			return
		}
		c.logger.Info("active-txn recovery backend reset completed", fields...)
	}()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeoutCause(
		parent,
		defaultRPCTimeout,
		moerr.CauseResetLockServiceBackend,
	)
	defer cancel()

	// Discovery refresh, DNS, and backend shutdown can all be slow. Serialize
	// resets separately and context-aware, so one slow recovery cannot make
	// later probes wait past their own deadline.
	if err := c.acquireRecoveryReset(ctx); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	defer c.releaseRecoveryReset()
	resetter, ok := c.activeTxnTransport().(interface {
		CloseBackendFor(string) error
	})
	if !ok {
		return moerr.NewInternalErrorNoCtx("morpc client does not support targeted backend reset")
	}

	// A reset is triggered only after the current active-txn route has become
	// suspect. Remove the pinned override before any discovery operation that
	// can fail, so an early return cannot keep routing later probes to a
	// known-stale endpoint.
	c.recoveryMu.Lock()
	old, hadOld := c.recoveryBackends[sid]
	if hadOld {
		delete(c.recoveryBackends, sid)
	}
	c.recoveryMu.Unlock()

	seen := make(map[string]struct{}, 5)
	var closeErr error
	closeCandidate := func(candidate string) {
		if candidate == "" {
			return
		}
		if _, ok := seen[candidate]; ok {
			return
		}
		seen[candidate] = struct{}{}
		closeErr = errors.Join(closeErr, resetter.CloseBackendFor(candidate))
	}
	if hadOld {
		closeCandidate(old.discovered)
		closeCandidate(old.endpoint)
	}

	lookupAddress := func() (string, error) {
		address, err := c.lookupLockServiceAddress(ctx, sid)
		if err != nil {
			return "", moerr.AttachCause(ctx, err)
		}
		return address, nil
	}

	// A negative response proves that the route used for the first check may be
	// stale even when the cached address is non-empty. Refresh synchronously so
	// the confirming request cannot be sent to an old CN address after a hot
	// recreate or address reassignment.
	staleAddress, err = lookupAddress()
	if err != nil {
		return errors.Join(closeErr, err)
	}
	// Detach the pre-refresh hostname backend before refreshing. Even without a
	// pinned IP, the first negative response proves this connection is suspect.
	closeCandidate(staleAddress)
	refresher, ok := c.cluster.(clusterservice.AuthoritativeRefresher)
	if !ok {
		return errors.Join(
			closeErr,
			moerr.NewInternalErrorNoCtx(
				"cluster service does not support authoritative refresh"),
		)
	}
	refreshErr := refresher.Refresh(ctx)
	closePreRefreshCandidates := func() {
		if hadOld {
			closeCandidate(old.discovered)
			closeCandidate(old.endpoint)
		}
		closeCandidate(staleAddress)
	}
	if refreshErr != nil {
		// Error exits still need a second phase after the refresh attempt:
		// known routes can be recreated while Refresh is blocked.
		seen = make(map[string]struct{}, 3)
		closePreRefreshCandidates()
		return errors.Join(closeErr, refreshErr)
	}
	address, err = lookupAddress()
	if err != nil {
		seen = make(map[string]struct{}, 3)
		closePreRefreshCandidates()
		return errors.Join(closeErr, err)
	}

	var resolveErr error
	if address != "" {
		if c.resolveBackend == nil {
			resolveErr = moerr.NewInternalErrorNoCtx("lockservice recovery resolver is not configured")
		} else {
			endpoint, resolveErr = c.resolveBackend(ctx, address)
		}
	}

	// This is the successful path's true final barrier. Discovery lookup and
	// DNS resolution can both block and permit a route closed in an earlier
	// phase to be recreated, so start a fresh de-duplication set only after both
	// have completed. Detach every old and new name accepted by MORPC before
	// publishing the replacement override.
	seen = make(map[string]struct{}, 5)
	closePreRefreshCandidates()
	closeCandidate(address)
	closeCandidate(endpoint)
	if address == "" {
		return errors.Join(
			closeErr,
			moerr.NewInternalErrorNoCtx("cannot find lockservice address for "+sid),
		)
	}
	if resolveErr != nil || closeErr != nil {
		return errors.Join(resolveErr, closeErr)
	}

	if endpoint == address {
		return nil
	}
	c.recoveryMu.Lock()
	c.storeRecoveryBackendLocked(sid, recoveryBackend{
		discovered: address,
		endpoint:   endpoint,
	})
	c.recoveryMu.Unlock()
	return nil
}

// ResetValidationBackend discards every validation route that could have
// produced a stale negative identity result, refreshes discovery
// authoritatively, and leaves the next ValidateService send to create a fresh
// connection (and therefore perform fresh DNS resolution).
func (c *client) ResetValidationBackend(
	parent context.Context,
	serviceID string,
) error {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeoutCause(
		parent,
		defaultRPCTimeout,
		moerr.CauseResetLockServiceBackend,
	)
	defer cancel()

	if err := c.acquireRecoveryReset(ctx); err != nil {
		return moerr.AttachCause(ctx, err)
	}
	defer c.releaseRecoveryReset()

	resetter, ok := c.validationTransport().(interface {
		CloseBackendFor(string) error
	})
	if !ok {
		return moerr.NewInternalErrorNoCtx(
			"validation morpc client does not support targeted backend reset",
		)
	}
	sid := getUUIDFromServiceIdentifier(serviceID)
	lookupAddress := func() (string, error) {
		address, err := c.lookupLockServiceAddress(ctx, sid)
		if err != nil {
			return "", moerr.AttachCause(ctx, err)
		}
		return address, nil
	}

	seen := make(map[string]struct{}, 2)
	var closeErr error
	closeCandidate := func(address string) {
		if address == "" {
			return
		}
		if _, exists := seen[address]; exists {
			return
		}
		seen[address] = struct{}{}
		closeErr = errors.Join(closeErr, resetter.CloseBackendFor(address))
	}

	// The pre-refresh lookup is best effort. Even if the cluster cache cannot
	// answer it, an authoritative refresh may recover the current address.
	staleAddress, staleLookupErr := lookupAddress()
	if staleLookupErr == nil {
		closeCandidate(staleAddress)
	}

	refresher, ok := c.cluster.(clusterservice.AuthoritativeRefresher)
	if !ok {
		return errors.Join(
			closeErr,
			staleLookupErr,
			moerr.NewInternalErrorNoCtx(
				"cluster service does not support authoritative refresh"),
		)
	}
	if err := refresher.Refresh(ctx); err != nil {
		return errors.Join(closeErr, staleLookupErr, err)
	}

	address, err := lookupAddress()
	if err != nil {
		return errors.Join(closeErr, err)
	}
	// Refresh and discovery can block long enough for another validation to
	// recreate a route closed in the first phase. Start a new de-duplication
	// generation and detach both candidates at the final barrier.
	seen = make(map[string]struct{}, 2)
	closeCandidate(staleAddress)
	closeCandidate(address)
	if address == "" {
		return errors.Join(
			closeErr,
			moerr.NewInternalErrorNoCtx(
				"cannot find validation lockservice address for "+sid),
		)
	}
	return closeErr
}

func (c *client) acquireRecoveryReset(ctx context.Context) error {
	c.recoveryResetOnce.Do(func() {
		c.recoveryResetC = make(chan struct{}, 1)
		c.recoveryResetC <- struct{}{}
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.recoveryResetC:
		return nil
	}
}

func (c *client) releaseRecoveryReset() {
	c.recoveryResetC <- struct{}{}
}

func (c *client) storeRecoveryBackendLocked(serviceID string, backend recoveryBackend) {
	if c.recoveryBackends == nil {
		c.recoveryBackends = make(map[string]recoveryBackend)
	}
	if _, exists := c.recoveryBackends[serviceID]; !exists &&
		len(c.recoveryBackends) >= maxRecoveryBackendEntries {
		// Any victim is safe: this cache is only a recovery hint, and a miss
		// re-enters discovery plus the reset/confirmation path.
		for victim := range c.recoveryBackends {
			delete(c.recoveryBackends, victim)
			break
		}
	}
	c.recoveryBackends[serviceID] = backend
}

func (c *client) activeTxnBackend(serviceID, discovered string) string {
	c.recoveryMu.RLock()
	backend, ok := c.recoveryBackends[serviceID]
	if ok && backend.discovered == discovered {
		endpoint := backend.endpoint
		c.recoveryMu.RUnlock()
		return endpoint
	}
	c.recoveryMu.RUnlock()
	if ok {
		c.recoveryMu.Lock()
		if current, exists := c.recoveryBackends[serviceID]; exists && current == backend {
			delete(c.recoveryBackends, serviceID)
		}
		c.recoveryMu.Unlock()
	}
	return discovered
}

func resolveTCP4Endpoint(ctx context.Context, address string) (string, error) {
	return resolveTCP4EndpointWithLookup(ctx, address, recoveryResolver.LookupIP)
}

func resolveTCP4EndpointWithLookup(
	ctx context.Context,
	address string,
	lookup func(context.Context, string, string) ([]net.IP, error),
) (string, error) {
	if strings.Contains(address, "://") {
		return address, nil
	}
	host, port, err := net.SplitHostPort(address)
	if err != nil || net.ParseIP(host) != nil {
		return address, err
	}
	ips, err := lookup(ctx, "ip4", host)
	if err != nil {
		return address, err
	}
	// Without a concrete service-identity endpoint, a second Valid=false may
	// still come from a stale or different CN behind the same multi-A name.
	// Preserve the caller's unknown state instead of claiming reset success.
	if len(ips) != 1 {
		return address, moerr.NewInternalErrorNoCtxf(
			"lockservice recovery requires one IPv4 endpoint for %s, got %d",
			host,
			len(ips),
		)
	}
	ip := ips[0].To4()
	if ip == nil {
		return address, moerr.NewInternalErrorNoCtxf(
			"lockservice recovery requires a valid IPv4 endpoint for %s",
			host,
		)
	}
	return net.JoinHostPort(ip.String(), port), nil
}

// WithServerMessageFilter set filter func. Requests can be modified or filtered out by the filter
// before they are processed by the handler.
func WithServerMessageFilter(filter func(*pb.Request) bool) ServerOption {
	return func(s *server) {
		s.options.filter = filter
	}
}

type server struct {
	logger   *log.MOLogger
	address  string
	cfg      *morpc.Config
	rpc      morpc.RPCServer
	handlers map[pb.Method]RequestHandleFunc

	lifecycle struct {
		sync.RWMutex
		closing  bool
		closingC chan struct{}
	}
	closeOnce             sync.Once
	closeErr              error
	requests              chan requestCtx
	getActiveTxnRequests  chan requestCtx
	ownerSnapshotRequests chan requestCtx
	requestEnqueueTimeout time.Duration
	stopper               *stopper.Stopper

	options struct {
		filter func(*pb.Request) bool
	}
}

// NewServer create a lockservice server. One LockService corresponds to one Server
func NewServer(
	service string,
	address string,
	cfg morpc.Config,
	opts ...ServerOption,
) (Server, error) {
	logger := getLogger(service)
	s := &server{
		logger:                logger,
		cfg:                   &cfg,
		address:               address,
		handlers:              make(map[pb.Method]RequestHandleFunc),
		requests:              make(chan requestCtx, 10240),
		getActiveTxnRequests:  make(chan requestCtx, 10240),
		ownerSnapshotRequests: make(chan requestCtx, 10240),
		requestEnqueueTimeout: defaultRPCEnqueueTimeout,
		stopper: stopper.NewStopper("lock-service-rpc-server",
			stopper.WithLogger(logger.RawLogger())),
	}
	s.lifecycle.closingC = make(chan struct{})
	s.cfg.Adjust()
	for _, opt := range opts {
		opt(s)
	}

	rpc, err := s.cfg.NewServer(
		service,
		"lock-server",
		address,
		func() morpc.Message { return acquireRequest() },
		releaseResponse,
		morpc.WithServerDisableAutoCancelContext(),
		morpc.WithServerBatchWriteTimeout(defaultRPCWriteTimeout))
	if err != nil {
		return nil, err
	}
	rpc.RegisterRequestHandler(s.onMessage)
	s.rpc = rpc
	return s, nil
}

func (s *server) Start() error {
	s.setupRemoteHandles(defaultHandleWorkers, s.requests)
	s.setupRemoteHandles(defaultHandleGetTxnWorkers, s.getActiveTxnRequests)
	s.setupRemoteHandles(defaultOwnerSnapshotWorkers, s.ownerSnapshotRequests)
	return s.rpc.Start()
}

func (s *server) Close() error {
	s.closeOnce.Do(func() {
		// Publish shutdown before waiting for the admission write lock. Queue
		// waiters select on closingC, release their read locks, and therefore
		// cannot make Close wait for the enqueue timeout.
		if s.lifecycle.closingC != nil {
			close(s.lifecycle.closingC)
		}
		s.lifecycle.Lock()
		s.lifecycle.closing = true
		s.lifecycle.Unlock()

		s.closeErr = s.rpc.Close()
		s.stopper.Stop()
		releaseQueuedRequests(s.requests)
		releaseQueuedRequests(s.getActiveTxnRequests)
		if s.ownerSnapshotRequests != nil {
			releaseQueuedRequests(s.ownerSnapshotRequests)
		}
		close(s.requests)
		close(s.getActiveTxnRequests)
		if s.ownerSnapshotRequests != nil {
			close(s.ownerSnapshotRequests)
		}
	})
	return s.closeErr
}

func (s *server) RegisterMethodHandler(m pb.Method, h RequestHandleFunc) {
	s.handlers[m] = h
}

func (s *server) onMessage(
	ctx context.Context,
	msg morpc.RPCMessage,
	sequence uint64,
	cs morpc.ClientSession) error {
	ctx, span := trace.Debug(ctx, "lockservice.server.handle")
	defer span.End()

	request := msg.Message
	req, ok := request.(*pb.Request)
	if !ok {
		s.logger.Fatal("received invalid message",
			zap.Any("message", request))
	}
	// A callback can outlive a failed listener close. Reject an already sealed
	// server before logging, filtering, or looking up handlers; the admission
	// check below repeats this after those potentially slow operations.
	select {
	case <-s.lifecycle.closingC:
		return rejectRequestForServerClose(msg.Cancel, req)
	default:
	}

	if s.logger.Enabled(zap.DebugLevel) {
		s.logger.Debug("received a request",
			zap.String("request", req.DebugString()))
	}

	if s.options.filter != nil &&
		!s.options.filter(req) {
		if s.logger.Enabled(zap.DebugLevel) {
			s.logger.Debug("skip request by filter",
				zap.String("request", req.DebugString()))
		}
		if msg.Cancel != nil {
			msg.Cancel()
		}
		releaseRequest(req)
		return nil
	}

	handler, ok := s.handlers[req.Method]
	if !ok {
		err := moerr.NewNotSupportedNoCtxf("method [%s], from %s, current %s",
			req.Method.String(),
			cs.RemoteAddress(),
			s.address)
		writeResponse(
			s.logger,
			msg.Cancel,
			getResponse(req),
			err,
			cs,
		)
		releaseRequest(req)
		return nil
	}

	select {
	case <-ctx.Done():
		if s.logger.Enabled(zap.DebugLevel) {
			s.logger.Debug("skip request by timeout",
				zap.String("request", req.DebugString()))
		}
		if msg.Cancel != nil {
			msg.Cancel()
		}
		releaseRequest(req)
		return nil
	default:
	}

	c := s.requests
	if req.Method == pb.Method_GetActiveTxn ||
		req.Method == pb.Method_CheckActiveTxn {
		c = s.getActiveTxnRequests
	} else if req.Method == pb.Method_GetTxnWaitingListOnLockTable {
		c = s.ownerSnapshotRequests
	}
	queuedRequest := requestCtx{
		req:     req,
		handler: handler,
		cs:      cs,
		cancel:  msg.Cancel,
		ctx:     ctx,
	}

	// The lifecycle read lock protects only admission. Close first closes
	// closingC to wake a saturated enqueue, then takes the write lock to join
	// every send that could still target the request channels.
	s.lifecycle.RLock()
	closingC := s.lifecycle.closingC
	if s.lifecycle.closing {
		s.lifecycle.RUnlock()
		return rejectRequestForServerClose(msg.Cancel, req)
	}
	select {
	case <-closingC:
		s.lifecycle.RUnlock()
		return rejectRequestForServerClose(msg.Cancel, req)
	default:
	}
	select {
	case c <- queuedRequest:
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueSizeGauge.Set(float64(s.queuedRequestCount()))
		return nil
	default:
	}

	// Keep the connection read goroutine bounded when all workers and the
	// request queue are saturated. Returning an error from this handler would
	// close the shared MORPC session, so reject only this request with a normal
	// RPC error response instead.
	timer := time.NewTimer(s.requestEnqueueTimeout)
	defer timer.Stop()
	var sessionDone <-chan struct{}
	if sessionCtx := cs.SessionCtx(); sessionCtx != nil {
		sessionDone = sessionCtx.Done()
	}
	select {
	case c <- queuedRequest:
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueSizeGauge.Set(float64(s.queuedRequestCount()))
		return nil
	case <-closingC:
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueRejectCounter.WithLabelValues("server-closing").Inc()
		return rejectRequestForServerClose(msg.Cancel, req)
	case <-ctx.Done():
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueRejectCounter.WithLabelValues("request-canceled").Inc()
		if msg.Cancel != nil {
			msg.Cancel()
		}
		releaseRequest(req)
		return nil
	case <-sessionDone:
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueRejectCounter.WithLabelValues("session-closed").Inc()
		if msg.Cancel != nil {
			msg.Cancel()
		}
		releaseRequest(req)
		return nil
	case <-timer.C:
		s.lifecycle.RUnlock()
		v2.TxnLockRPCQueueRejectCounter.WithLabelValues("queue-timeout").Inc()
		writeResponse(
			s.logger,
			msg.Cancel,
			getResponse(req),
			moerr.NewInternalErrorNoCtx("lock service request queue full"),
			cs,
		)
		releaseRequest(req)
		return nil
	}
}

func (s *server) queuedRequestCount() int {
	return len(s.requests) +
		len(s.getActiveTxnRequests) +
		len(s.ownerSnapshotRequests)
}

func rejectRequestForServerClose(
	cancel context.CancelFunc,
	req *pb.Request,
) error {
	if cancel != nil {
		cancel()
	}
	releaseRequest(req)
	// Returning an error asks MORPC to retire a session that survived an
	// underlying listener-close failure. The request has already been released
	// and cannot reach the closed worker queues.
	return moerr.NewInternalErrorNoCtx("lock service rpc server is closing")
}

func releaseQueuedRequests(requests chan requestCtx) {
	for {
		select {
		case request, ok := <-requests:
			if !ok {
				return
			}
			if request.cancel != nil {
				request.cancel()
			}
			releaseRequest(request.req)
		default:
			return
		}
	}
}

func (s *server) handle(
	ctx context.Context,
	requests chan requestCtx,
) {
	fn := func(ctx requestCtx) {
		start := time.Now()
		defer func() {
			v2.TxnLockWorkerHandleDurationHistogram.Observe(time.Since(start).Seconds())
		}()

		req := ctx.req
		defer releaseRequest(req)
		resp := getResponse(req)
		ctx.handler(ctx.ctx, ctx.cancel, req, resp, ctx.cs)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case ctx := <-requests:
			v2.TxnLockRPCQueueSizeGauge.Set(float64(s.queuedRequestCount()))
			fn(ctx)
		}
	}
}

func getResponse(req *pb.Request) *pb.Response {
	resp := acquireResponse()
	resp.RequestID = req.RequestID
	resp.Method = req.Method
	return resp
}

func writeResponse(
	logger *log.MOLogger,
	cancel context.CancelFunc,
	resp *pb.Response,
	err error,
	cs morpc.ClientSession,
) {
	_ = writeResponseWithDeadline(logger, cancel, resp, err, cs, nil)
}

func writeResponseWithDeadline(
	logger *log.MOLogger,
	cancel context.CancelFunc,
	resp *pb.Response,
	err error,
	cs morpc.ClientSession,
	extraFields func() []zap.Field,
) error {
	if cancel != nil {
		defer cancel()
	}

	if err != nil {
		resp.WrapError(err)
	}
	detail := ""
	if logger.Enabled(zap.DebugLevel) {
		detail = resp.DebugString()
		logger.Debug("handle request completed",
			zap.String("response", detail))
	}
	requestID := resp.RequestID
	method := resp.Method.String()
	remote := cs.RemoteAddress()

	// The transaction may already hold its locks while the response is queued.
	// Give delivery the normal RPC budget. The writer bounds socket I/O separately.
	writeCtx, writeCancel := context.WithTimeout(context.Background(), defaultRPCTimeout)
	defer writeCancel()
	if sessionCtx := cs.SessionCtx(); sessionCtx != nil {
		stop := context.AfterFunc(sessionCtx, writeCancel)
		defer stop()
	}
	if err := cs.Write(writeCtx, resp); err != nil {
		var extra []zap.Field
		if extraFields != nil {
			extra = extraFields()
		}
		fields := make([]zap.Field, 0, 5+len(extra))
		fields = append(fields,
			zap.Error(err),
			zap.Uint64("request-id", requestID),
			zap.String("method", method),
			zap.String("remote", remote),
			zap.String("response", detail),
		)
		fields = append(fields, extra...)
		logger.Error("write response failed", fields...)
		// A dropped response leaves the peer's Future waiting unless the
		// session is closed and the client-side backend fails pending futures.
		if closeErr := cs.Close(); closeErr != nil {
			closeFields := make([]zap.Field, 0, 4+len(extra))
			closeFields = append(closeFields,
				zap.Error(closeErr),
				zap.Uint64("request-id", requestID),
				zap.String("method", method),
				zap.String("remote", remote),
			)
			closeFields = append(closeFields, extra...)
			logger.Error("close client session after write response failed", closeFields...)
		}
		return err
	}
	return nil
}

func (s *server) setupRemoteHandles(
	workers int,
	requests chan requestCtx,
) {
	for i := 0; i < workers; i++ {
		if err := s.stopper.RunTask(
			func(ctx context.Context) {
				s.handle(ctx, requests)
			}); err != nil {
			panic(err)
		}
	}
}

type requestCtx struct {
	req     *pb.Request
	handler RequestHandleFunc
	cs      morpc.ClientSession
	ctx     context.Context
	cancel  context.CancelFunc
}
