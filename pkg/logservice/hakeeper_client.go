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
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"sync"
	"syscall"
	"time"

	"github.com/lni/dragonboat/v4"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/hakeeper"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	pb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util/trace"
)

const (
	defaultBackendReadTimeout = time.Second * 8
)

var hakeeperClientRetryInterval = 10 * time.Millisecond

type basicHAKeeperClient interface {
	// Close closes the hakeeper client.
	Close() error
	// AllocateID allocate a globally unique ID
	AllocateID(ctx context.Context) (uint64, error)
	// AllocateIDByKey allocate a globally unique ID by key.
	AllocateIDByKey(ctx context.Context, key string) (uint64, error)
	// AllocateIDByKey allocate a globally unique ID by key.
	AllocateIDByKeyWithBatch(ctx context.Context, key string, batch uint64) (uint64, error)
	// GetClusterDetails queries the HAKeeper and return CN and TN nodes that are
	// known to the HAKeeper.
	GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error)
	// GetClusterState queries the cluster state
	GetClusterState(ctx context.Context) (pb.CheckerState, error)
	// CheckLogServiceHealth checks if the log-service is healthy or not.
	CheckLogServiceHealth(ctx context.Context) error
}

// ClusterHAKeeperClient used to get cluster detail
type ClusterHAKeeperClient interface {
	basicHAKeeperClient
}

// CNHAKeeperClient is the HAKeeper client used by a CN store.
type CNHAKeeperClient interface {
	basicHAKeeperClient
	BRHAKeeperClient
	// UpdateGCReader waits for a committed process admission or retirement.
	UpdateGCReader(ctx context.Context, update pb.GCReaderUpdate) error
	// SendCNHeartbeat sends the specified heartbeat message to the HAKeeper.
	SendCNHeartbeat(ctx context.Context, hb pb.CNStoreHeartbeat) (pb.CommandBatch, error)
	// UpdateNonVotingReplicaNum updates the non-voting-replica-num which is stores in HAKeeper.
	UpdateNonVotingReplicaNum(ctx context.Context, num uint64) error
	// UpdateNonVotingLocality updates the non-voting-locality which is stores in HAKeeper.
	UpdateNonVotingLocality(ctx context.Context, locality pb.Locality) error
}

// TNHAKeeperClient is the HAKeeper client used by a TN store.
type TNHAKeeperClient interface {
	basicHAKeeperClient
	// UpdateGCReader commits the remote admission cutoff before reclamation.
	UpdateGCReader(ctx context.Context, update pb.GCReaderUpdate) error
	// SendTNHeartbeat sends the specified heartbeat message to the HAKeeper. The
	// returned CommandBatch contains Schedule Commands to be executed by the local
	// TN store.
	SendTNHeartbeat(ctx context.Context, hb pb.TNStoreHeartbeat) (pb.CommandBatch, error)
}

// LogHAKeeperClient is the HAKeeper client used by a Log store.
type LogHAKeeperClient interface {
	basicHAKeeperClient
	// SendLogHeartbeat sends the specified heartbeat message to the HAKeeper. The
	// returned CommandBatch contains Schedule Commands to be executed by the local
	// Log store.
	SendLogHeartbeat(ctx context.Context, hb pb.LogStoreHeartbeat) (pb.CommandBatch, error)
}

// ProxyHAKeeperClient is the HAKeeper client used by proxy service.
type ProxyHAKeeperClient interface {
	basicHAKeeperClient
	// GetCNState gets CN state from HAKeeper.
	GetCNState(ctx context.Context) (pb.CNState, error)
	// UpdateCNLabel updates the labels of CN.
	UpdateCNLabel(ctx context.Context, label pb.CNStoreLabel) error
	// UpdateCNWorkState updates the work state of CN.
	UpdateCNWorkState(ctx context.Context, state pb.CNWorkState) error
	// PatchCNStore updates the work state and labels of CN.
	PatchCNStore(ctx context.Context, stateLabel pb.CNStateLabel) error
	// DeleteCNStore deletes a CN store from HAKeeper.
	DeleteCNStore(ctx context.Context, cnStore pb.DeleteCNStore) error
	// SendProxyHeartbeat sends the heartbeat of proxy to HAKeeper.
	SendProxyHeartbeat(ctx context.Context, hb pb.ProxyHeartbeat) (pb.CommandBatch, error)
}

// BRHAKeeperClient is the HAKeeper client for backup and restore.
type BRHAKeeperClient interface {
	GetBackupData(ctx context.Context) ([]byte, error)
}

// TODO: HAKeeper discovery to be implemented

var _ CNHAKeeperClient = (*managedHAKeeperClient)(nil)
var _ TNHAKeeperClient = (*managedHAKeeperClient)(nil)
var _ LogHAKeeperClient = (*managedHAKeeperClient)(nil)
var _ ProxyHAKeeperClient = (*managedHAKeeperClient)(nil)

var newHAKeeperClientFunc = newHAKeeperClient
var sendCNAllocateIDFunc = (*hakeeperClient).sendCNAllocateID
var sendCNAllocateIDWithRequestIDFunc = (*hakeeperClient).sendCNAllocateIDWithRequestID

// NewClusterHAKeeperClient creates a HAKeeper client to query cluster details.
//
// NB: caller must set a deadline on ctx and could specify options for morpc.Client via ctx.
func NewClusterHAKeeperClient(
	ctx context.Context, sid string, cfg HAKeeperClientConfig,
) (ClusterHAKeeperClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	return newManagedHAKeeperClient(ctx, sid, cfg)
}

// NewCNHAKeeperClient creates a HAKeeper client to be used by a CN node.
//
// NB: caller must set a deadline on ctx and could specify options for morpc.Client via ctx.
func NewCNHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (CNHAKeeperClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	return newManagedHAKeeperClient(ctx, sid, cfg)
}

// NewTNHAKeeperClient creates a HAKeeper client to be used by a TN node.
//
// NB: caller must set a deadline on ctx and could specify options for morpc.Client via ctx.
func NewTNHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (TNHAKeeperClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	return newManagedHAKeeperClient(ctx, sid, cfg)
}

// NewLogHAKeeperClient creates a HAKeeper client to be used by a Log Service node.
//
// NB: caller must set a deadline on ctx and could specify options for morpc.Client via ctx.
func NewLogHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (LogHAKeeperClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	return newManagedHAKeeperClient(ctx, sid, cfg)
}

// NewLogHAKeeperClientWithRetry creates a HAKeeper client with retry.
func NewLogHAKeeperClientWithRetry(
	ctx context.Context, sid string, cfg HAKeeperClientConfig,
) ClusterHAKeeperClient {
	var c ClusterHAKeeperClient
	createFn := func() error {
		ctx, cancel := context.WithTimeoutCause(
			ctx, time.Second*5, moerr.CauseNewLogHAKeeperClientWithRetry,
		)
		defer cancel()
		client, err := NewClusterHAKeeperClient(ctx, sid, cfg)
		if err != nil {
			err = moerr.AttachCause(ctx, err)
			logutil.Errorf("failed to create HAKeeper client: %v", err)
			return err
		}
		c = client
		return nil
	}
	timer := time.NewTimer(time.Minute * 2)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil

		case <-timer.C:
			panic("failed to create HAKeeper client")

		default:
			if err := createFn(); err != nil {
				retryTimer := time.NewTimer(time.Second * 3)
				select {
				case <-ctx.Done():
					retryTimer.Stop()
					return nil
				case <-retryTimer.C:
				}
				continue
			}
			return c
		}
	}
}

// NewProxyHAKeeperClient creates a HAKeeper client to be used by a proxy service.
//
// NB: caller must set a deadline on ctx and could specify options for morpc.Client via ctx.
func NewProxyHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (ProxyHAKeeperClient, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	return newManagedHAKeeperClient(ctx, sid, cfg)
}

func validateHAKeeperClientContext(ctx context.Context) error {
	if ctx == nil {
		return moerr.NewInvalidInputNoCtx("nil context")
	}
	if _, ok := ctx.Deadline(); !ok {
		return moerr.NewInvalidInput(ctx, "HAKeeper client context deadline not set")
	}
	return nil
}

func newManagedHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (*managedHAKeeperClient, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := backendWaitBudgetError(ctx); err != nil {
		return nil, err
	}
	c, err := newHAKeeperClientFunc(ctx, sid, cfg)
	if err != nil || ctx.Err() != nil {
		if c != nil {
			if closeErr := c.close(); closeErr != nil {
				logutil.Error("failed to close unpublished client", zap.Error(closeErr))
			}
		}
		if err != nil {
			return nil, normalizeHAKeeperClientError(ctx, err)
		}
		return nil, ctx.Err()
	}
	if c == nil {
		return nil, moerr.NewNoHAKeeper(ctx)
	}

	mc := &managedHAKeeperClient{
		cfg:            cfg,
		sid:            sid,
		backendOptions: GetBackendOptions(ctx),
		clientOptions:  GetClientOptions(ctx),
	}
	mc.mu.client = c
	return mc, nil
}

// Each ID namespace has at most one outstanding batch reservation.
type allocID struct {
	nextID uint64
	lastID uint64
	refill chan struct{}
}

type managedHAKeeperClient struct {
	sid string
	cfg HAKeeperClientConfig

	// Client replacement must preserve the original MORPC options.
	backendOptions []morpc.BackendOption
	clientOptions  []morpc.ClientOption

	// Never hold the batch lock across discovery, RPC, or retry backoff.
	alloc struct {
		sync.Mutex
		byKey  map[string]*allocID
		shared allocID
	}

	// A published client and an in-flight construction or cleanup are
	// mutually exclusive. Never hold mu across transport I/O.
	mu struct {
		sync.Mutex
		client   *hakeeperClient
		pending  chan struct{}
		closeErr error
	}
	closedOnce sync.Once
	closedCh   chan struct{}
}

func (c *managedHAKeeperClient) done() chan struct{} {
	c.closedOnce.Do(func() { c.closedCh = make(chan struct{}) })
	return c.closedCh
}

func (c *managedHAKeeperClient) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopAdmissionLocked()
	if pending := c.mu.pending; pending != nil {
		// No new work can start. Join the owner of the transport, including
		// cleanup of a client constructed concurrently with Close.
		c.mu.Unlock()
		<-pending
		c.mu.Lock()
	} else if c.mu.client != nil {
		return c.closeClientLocked()
	}
	return c.mu.closeErr
}

func (c *managedHAKeeperClient) stopAdmissionLocked() {
	select {
	case <-c.done():
	default:
		close(c.closedCh)
	}
}

func (c *managedHAKeeperClient) checkAdmission(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-c.done():
		return moerr.NewClientClosedNoCtx()
	default:
		return nil
	}
}

// CheckLogServiceHealth implements the ClusterHAKeeperClient interface.
func (c *managedHAKeeperClient) CheckLogServiceHealth(ctx context.Context) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		details, err := client.getClusterDetails(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
					return err
				}
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		if len(details.TNStores) == 0 {
			// there are no tn stores yet.
			return nil
		}
		var err1 error
		for _, tnStore := range details.TNStores {
			for _, shard := range tnStore.Shards {
				shardClient, err := c.getPreparedClient(ctx)
				if err != nil {
					return firstError(err1, err)
				}
				err1 = firstError(err1, shardClient.checkLogServiceHealth(
					ctx,
					pb.CheckHealth{
						ShardID: shard.ShardID,
					},
				))
			}
		}
		return err1
	}
}

func (c *managedHAKeeperClient) GetClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.ClusterDetails{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.ClusterDetails{}, err
				}
				continue
			}
			return pb.ClusterDetails{}, err
		}
		cd, err := client.getClusterDetails(ctx)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.ClusterDetails{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.ClusterDetails{}, err
			}
			continue
		}
		return cd, err
	}
}

func (c *managedHAKeeperClient) GetClusterState(ctx context.Context) (pb.CheckerState, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CheckerState{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CheckerState{}, err
				}
				continue
			}
			return pb.CheckerState{}, err
		}
		s, err := client.getClusterState(ctx)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CheckerState{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CheckerState{}, err
			}
			continue
		}
		return s, err
	}
}

func (c *managedHAKeeperClient) AllocateID(ctx context.Context) (uint64, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return 0, err
	}
	return c.allocateID(ctx, "", c.cfg.AllocateIDBatch)
}

// AllocateIDByKey implements the basicHAKeeperClient interface.
func (c *managedHAKeeperClient) AllocateIDByKey(ctx context.Context, key string) (uint64, error) {
	if key == "" {
		return c.AllocateID(ctx)
	}
	return c.AllocateIDByKeyWithBatch(ctx, key, c.cfg.AllocateIDBatch)
}

func (c *managedHAKeeperClient) AllocateIDByKeyWithBatch(
	ctx context.Context,
	key string,
	batchSize uint64) (uint64, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return 0, err
	}
	// empty key is used in shared allocated IDs.
	if len(key) == 0 {
		return 0, moerr.NewInternalError(ctx, "key should not be empty")
	}
	return c.allocateID(ctx, key, batchSize)
}

func (c *managedHAKeeperClient) allocateID(ctx context.Context, key string, batchSize uint64) (uint64, error) {
	if batchSize == 0 {
		return 0, moerr.NewInvalidInput(ctx, "batch size must be greater than zero")
	}
	for {
		c.alloc.Lock()
		if err := c.checkAdmission(ctx); err != nil {
			c.alloc.Unlock()
			return 0, err
		}
		ids := &c.alloc.shared
		if key != "" {
			ids = c.alloc.byKey[key]
			if ids == nil {
				if c.alloc.byKey == nil {
					c.alloc.byKey = make(map[string]*allocID)
				}
				ids = &allocID{}
				c.alloc.byKey[key] = ids
			}
		}
		if ids.nextID != 0 && ids.nextID <= ids.lastID {
			id := ids.nextID
			ids.nextID++
			c.alloc.Unlock()
			return id, nil
		}
		if ready := ids.refill; ready != nil {
			c.alloc.Unlock()
			select {
			case <-ctx.Done():
				return 0, ctx.Err()
			case <-c.done():
				return 0, moerr.NewClientClosedNoCtx()
			case <-ready:
				continue
			}
		}
		ids.refill = make(chan struct{})
		c.alloc.Unlock()
		return c.refillIDs(ctx, ids, key, batchSize)
	}
}

func (c *managedHAKeeperClient) refillIDs(
	ctx context.Context, ids *allocID, key string, batchSize uint64,
) (first uint64, err error) {
	// Release waiters even if the caller recovers from a transport panic.
	// A failed reservation belongs only to its owner.
	defer func() {
		c.alloc.Lock()
		if err == nil && first != 0 {
			ids.nextID, ids.lastID = first+1, first+(batchSize-1)
		}
		ready := ids.refill
		ids.refill = nil
		c.alloc.Unlock()
		close(ready)
	}()
	first, err = c.reserveIDs(ctx, key, batchSize, "")
	if err != nil && key == "" {
		logutil.Error("failed to allocate id", zap.Error(err), zap.Uint64("batch", batchSize))
	}
	return first, err
}

// AllocateIDByKeyWithRequestID allocates keyed IDs idempotently for callers
// that retain requestID across retries and restarts. This is intentionally not
// part of basicHAKeeperClient: only bootstrap lock acquisition needs the
// persistent request identity.
func (c *managedHAKeeperClient) AllocateIDByKeyWithRequestID(
	ctx context.Context,
	key string,
	batchSize uint64,
	requestID string,
) (uint64, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return 0, err
	}
	if key == "" {
		return 0, moerr.NewInternalError(ctx, "key should not be empty")
	}
	if batchSize != 1 {
		return 0, moerr.NewInvalidInput(ctx, "idempotent keyed allocation batch size must be one")
	}
	if requestID == "" {
		return 0, moerr.NewInvalidInput(ctx, "request ID should not be empty")
	}

	// Request IDs name persistent reservations and must bypass local batches.
	return c.reserveIDs(ctx, key, batchSize, requestID)
}

func (c *managedHAKeeperClient) reserveIDs(ctx context.Context, key string, batchSize uint64, requestID string) (uint64, error) {
	for {
		client, err := c.getPreparedClient(ctx)
		if err == nil {
			var first uint64
			if requestID == "" {
				first, err = sendCNAllocateIDFunc(client, ctx, key, batchSize)
			} else {
				first, err = sendCNAllocateIDWithRequestIDFunc(client, ctx, key, batchSize, requestID)
			}
			if err == nil {
				if first == 0 || batchSize-1 > math.MaxUint64-first {
					return 0, moerr.NewInternalError(ctx, "HAKeeper returned an invalid ID reservation")
				}
				return first, nil
			}
			if shouldResetHAKeeperClient(err) {
				if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
					return 0, err
				}
			}
		}
		if !c.isRetryableError(err) {
			return 0, err
		}
		if err := c.waitRetry(ctx, err); err != nil {
			return 0, err
		}
	}
}

func (c *managedHAKeeperClient) SendCNHeartbeat(ctx context.Context,
	hb pb.CNStoreHeartbeat) (pb.CommandBatch, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CommandBatch{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CommandBatch{}, err
				}
				continue
			}
			return pb.CommandBatch{}, err
		}
		result, err := client.sendCNHeartbeat(ctx, hb)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CommandBatch{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CommandBatch{}, err
			}
			continue
		}
		return result, err
	}
}

func (c *managedHAKeeperClient) SendTNHeartbeat(ctx context.Context,
	hb pb.TNStoreHeartbeat) (pb.CommandBatch, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CommandBatch{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CommandBatch{}, err
				}
				continue
			}
			return pb.CommandBatch{}, err
		}
		cb, err := client.sendTNHeartbeat(ctx, hb)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CommandBatch{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CommandBatch{}, err
			}
			continue
		}
		return cb, err
	}
}

func (c *managedHAKeeperClient) SendLogHeartbeat(ctx context.Context,
	hb pb.LogStoreHeartbeat) (pb.CommandBatch, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CommandBatch{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CommandBatch{}, err
				}
				continue
			}
			return pb.CommandBatch{}, err
		}
		cb, err := client.sendLogHeartbeat(ctx, hb)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CommandBatch{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CommandBatch{}, err
			}
			continue
		}
		return cb, err
	}
}

// GetCNState implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) GetCNState(ctx context.Context) (pb.CNState, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CNState{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CNState{}, err
				}
				continue
			}
			return pb.CNState{}, err
		}
		s, err := client.getCNState(ctx)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CNState{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CNState{}, err
			}
			continue
		}
		return s, err
	}
}

// UpdateCNLabel implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) UpdateCNLabel(
	ctx context.Context, label pb.CNStoreLabel,
) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		err = client.updateCNLabel(ctx, label)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

// UpdateCNWorkState implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) UpdateCNWorkState(
	ctx context.Context, state pb.CNWorkState,
) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		err = client.updateCNWorkState(ctx, state)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

// PatchCNStore implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) PatchCNStore(
	ctx context.Context, stateLabel pb.CNStateLabel,
) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		err = client.patchCNStore(ctx, stateLabel)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

// ErrGCReaderRegistryChanged requires a fresh authoritative read before admission.
var ErrGCReaderRegistryChanged = moerr.NewInternalErrorNoCtx("GC reader registry revision changed")

func (c *managedHAKeeperClient) UpdateGCReader(ctx context.Context, update pb.GCReaderUpdate) error {
	resp, err := c.sendCNUpdate(ctx, pb.Request{Method: pb.UPDATE_GC_READER, GCReaderUpdate: &update})
	if err != nil {
		return err
	}
	if !resp.GCReaderUpdated {
		if update.Action == pb.RegisterGCReader || update.Action == pb.AdvanceGCRemoteCutoff {
			return ErrGCReaderRegistryChanged
		}
		return moerr.NewInternalError(ctx, "unconfirmed GC reader retirement")
	}
	return nil
}

// DeleteCNStore implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) DeleteCNStore(
	ctx context.Context, cnStore pb.DeleteCNStore,
) error {
	_, err := c.sendCNUpdate(ctx, pb.Request{Method: pb.DELETE_CN_STORE, DeleteCNStore: &cnStore})
	return err
}

func (c *managedHAKeeperClient) sendCNUpdate(ctx context.Context, req pb.Request) (pb.Response, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.Response{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.Response{}, err
				}
				continue
			}
			return pb.Response{}, err
		}
		resp, err := client.request(ctx, req)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.Response{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.Response{}, err
			}
			continue
		}
		return resp, err
	}
}

// SendProxyHeartbeat implements the ProxyHAKeeperClient interface.
func (c *managedHAKeeperClient) SendProxyHeartbeat(
	ctx context.Context, hb pb.ProxyHeartbeat,
) (pb.CommandBatch, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.CommandBatch{}, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return pb.CommandBatch{}, err
				}
				continue
			}
			return pb.CommandBatch{}, err
		}
		cb, err := client.sendProxyHeartbeat(ctx, hb)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return pb.CommandBatch{}, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return pb.CommandBatch{}, err
			}
			continue
		}
		return cb, err
	}
}

// GetBackupData implements the BRHAKeeperClient interface.
func (c *managedHAKeeperClient) GetBackupData(ctx context.Context) ([]byte, error) {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return nil, err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return nil, err
				}
				continue
			}
			return nil, err
		}
		s, err := client.getBackupData(ctx)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return nil, err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return nil, err
			}
			continue
		}
		return s, err
	}
}

// UpdateNonVotingReplicaNum implements the CNHAKeeperClient interface.
func (c *managedHAKeeperClient) UpdateNonVotingReplicaNum(
	ctx context.Context, num uint64,
) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		err = client.updateNonVotingReplicaNum(ctx, num)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

// UpdateNonVotingLocality implements the CNHAKeeperClient interface.
func (c *managedHAKeeperClient) UpdateNonVotingLocality(
	ctx context.Context, locality pb.Locality,
) error {
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return err
	}
	for {
		client, err := c.getPreparedClient(ctx)
		if err != nil {
			if c.isRetryableError(err) {
				if err := c.waitRetry(ctx, err); err != nil {
					return err
				}
				continue
			}
			return err
		}
		err = client.updateNonVotingLocality(ctx, locality)
		if shouldResetHAKeeperClient(err) {
			if resetErr := c.resetClientIfCurrent(client); resetErr != nil {
				return err
			}
		}
		if c.isRetryableError(err) {
			if err := c.waitRetry(ctx, err); err != nil {
				return err
			}
			continue
		}
		return err
	}
}

func (c *managedHAKeeperClient) isRetryableError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, morpc.ErrBackendCreateTimeout) {
		return false
	}
	if isLegacyHAKeeperRetryableError(err) || errors.Is(err, syscall.ECONNRESET) {
		return true
	}
	var moErr *moerr.Error
	if !errors.As(err, &moErr) {
		return false
	}
	switch moErr.ErrorCode() {
	case moerr.ErrNoHAKeeper, moerr.ErrUnexpectedEOF, moerr.ErrBackendClosed,
		moerr.ErrBackendCannotConnect, moerr.ErrConnectionReset:
		return true
	default:
		return false
	}
}

// isLegacyHAKeeperRetryableError retains the retry policy that existed before
// native and typed transport errors were added to the classifier.
func isLegacyHAKeeperRetryableError(err error) bool {
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		logutil.IsExpectedConnectionCloseError(err) ||
		moerr.IsMoErrCode(err, moerr.ErrNoHAKeeper) ||
		moerr.IsMoErrCode(err, moerr.ErrUnexpectedEOF)
}

func shouldResetHAKeeperClient(err error) bool {
	// Caller cancellation and a Raft timeout concern one request. Neither
	// indicates a broken transport, and a timed-out proposal may have committed.
	return err != nil &&
		!errors.Is(err, context.Canceled) &&
		!errors.Is(err, context.DeadlineExceeded) &&
		!errors.Is(err, dragonboat.ErrTimeout)
}

func (c *managedHAKeeperClient) getPreparedClient(ctx context.Context) (*hakeeperClient, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if err := c.checkAdmission(ctx); err != nil {
			return nil, err
		}
		if c.mu.client != nil {
			return c.mu.client, nil
		}
		pending := c.mu.pending
		if pending == nil {
			break
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-c.done():
		case <-pending:
		}
		c.mu.Lock()
	}

	c.mu.pending = make(chan struct{})
	defer c.finishTransitionLocked()
	ctx = SetBackendOptions(ctx, c.backendOptions...)
	ctx = SetClientOptions(ctx, c.clientOptions...)
	var client *hakeeperClient
	var err error
	c.transportIOUnlocked(func() {
		client, err = newHAKeeperClientFunc(ctx, c.sid, c.cfg)
	})
	if err != nil {
		err = normalizeHAKeeperClientError(ctx, err)
	} else {
		err = c.checkAdmission(ctx)
		if err == nil && client == nil {
			err = moerr.NewNoHAKeeper(ctx)
		}
	}
	if err == nil {
		c.mu.client = client
	} else if client != nil {
		c.disposeLocked(client)
	}
	return c.mu.client, err
}

// A late failure can see that its generation is gone even while the next
// generation is being constructed. Only the owner closes the detached client.
func (c *managedHAKeeperClient) resetClientIfCurrent(client *hakeeperClient) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client == nil || c.mu.client != client {
		return nil
	}
	return c.closeClientLocked()
}

func (c *managedHAKeeperClient) closeClientLocked() error {
	client := c.mu.client
	c.mu.client = nil
	c.mu.pending = make(chan struct{})
	defer c.finishTransitionLocked()
	c.disposeLocked(client)
	return c.mu.closeErr
}

func (c *managedHAKeeperClient) finishTransitionLocked() {
	close(c.mu.pending)
	c.mu.pending = nil
}

// Restore the lock even on panic so the owner can release pending waiters.
func (c *managedHAKeeperClient) transportIOUnlocked(fn func()) {
	c.mu.Unlock()
	defer c.mu.Lock()
	fn()
}

// The caller owns pending and holds mu on entry and return.
func (c *managedHAKeeperClient) disposeLocked(client *hakeeperClient) {
	var err error
	c.transportIOUnlocked(func() { err = client.close() })
	if err != nil {
		logutil.Error("failed to close client", zap.Error(err))
		c.mu.closeErr = err
		c.stopAdmissionLocked()
	}
}

func (c *managedHAKeeperClient) waitRetry(ctx context.Context, cause error) error {
	if err := c.checkAdmission(ctx); err != nil {
		return err
	}
	if _, limited := morpc.BackendWaitDeadline(ctx); limited && !isLegacyHAKeeperRetryableError(cause) {
		// The existing synchronous client constructor cannot be interrupted by
		// this deadline. Do not add a new retry for these errors when the caller
		// supplied a backend-wait budget; retain the prior EOF retry policy.
		return cause
	}
	// A failed transport has already been detached. If another caller
	// published a replacement, there is no reconnect to back off.
	c.mu.Lock()
	ready := c.mu.client != nil
	c.mu.Unlock()
	if ready {
		return nil
	}
	timer := time.NewTimer(hakeeperClientRetryInterval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done():
		if err := ctx.Err(); err != nil {
			return err
		}
		return moerr.NewClientClosedNoCtx()
	case <-timer.C:
		return nil
	}
}

func backendWaitBudgetError(ctx context.Context) error {
	if deadline, ok := morpc.BackendWaitDeadline(ctx); ok && !time.Now().Before(deadline) {
		return moerr.NewBackendCannotConnectNoCtx("backend availability retry budget exhausted")
	}
	return nil
}

func normalizeHAKeeperClientError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if _, ok := err.(*moerr.Error); ok {
		return err
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		logutil.IsExpectedConnectionCloseError(err) {
		return moerr.NewUnexpectedEOF(ctx, err.Error())
	}
	return err
}

type hakeeperClient struct {
	cfg      HAKeeperClientConfig
	client   morpc.RPCClient
	addr     string
	pool     *sync.Pool
	respPool *sync.Pool
}

func newHAKeeperClient(
	ctx context.Context,
	sid string,
	cfg HAKeeperClientConfig,
) (*hakeeperClient, error) {
	var err error
	var c *hakeeperClient
	// If the discovery address is configured, we used it first.
	if len(cfg.DiscoveryAddress) > 0 {
		c, err = connectByReverseProxy(ctx, sid, cfg.DiscoveryAddress, cfg)
		if c != nil && err == nil {
			return c, nil
		}
	} else if len(cfg.ServiceAddresses) > 0 {
		c, err = connectToHAKeeper(ctx, sid, cfg.ServiceAddresses, cfg)
		if c != nil && err == nil {
			return c, nil
		}
	}
	if err != nil {
		return nil, err
	}
	return nil, moerr.NewNoHAKeeper(ctx)
}

func connectByReverseProxy(
	ctx context.Context,
	sid string,
	discoveryAddress string,
	cfg HAKeeperClientConfig,
) (*hakeeperClient, error) {
	// Discovery historically uses its own RPC options, not the options for
	// the eventual HAKeeper connection. Preserve that boundary while carrying
	// the caller's cancellation and deadlines.
	discoveryCtx := SetClientOptions(SetBackendOptions(ctx))
	si, ok, err := getShardInfoWithContext(discoveryCtx, sid, discoveryAddress, hakeeper.DefaultHAKeeperShardID)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	addresses := make([]string, 0)
	leaderAddress, ok := si.Replicas[si.ReplicaID]
	if ok {
		addresses = append(addresses, leaderAddress)
	}
	for replicaID, address := range si.Replicas {
		if replicaID != si.ReplicaID {
			addresses = append(addresses, address)
		}
	}
	return connectToHAKeeper(ctx, sid, addresses, cfg)
}

func connectToHAKeeper(
	ctx context.Context,
	sid string,
	targets []string,
	cfg HAKeeperClientConfig,
) (*hakeeperClient, error) {
	if len(targets) == 0 {
		return nil, nil
	}

	pool := &sync.Pool{}
	pool.New = func() interface{} {
		return &RPCRequest{pool: pool}
	}
	respPool := &sync.Pool{}
	respPool.New = func() interface{} {
		return &RPCResponse{pool: respPool}
	}
	c := &hakeeperClient{
		cfg:      cfg,
		pool:     pool,
		respPool: respPool,
	}
	var e error
	addresses := append([]string{}, targets...)
	rand.Shuffle(len(addresses), func(i, j int) {
		addresses[i], addresses[j] = addresses[j], addresses[i]
	})
	for _, addr := range addresses {
		cc, err := getRPCClient(
			ctx,
			sid,
			addr,
			c.respPool,
			defaultMaxMessageSize,
			cfg.EnableCompress,
			cfg.backendReadTimeout(),
			"connectToHAKeeper",
		)
		if err != nil {
			e = err
			continue
		}
		c.addr = addr
		c.client = cc
		isHAKeeper, err := c.checkIsHAKeeper(ctx)
		logutil.Info(fmt.Sprintf("isHAKeeper: %t, err: %v", isHAKeeper, err))
		if err == nil && isHAKeeper {
			return c, nil
		} else if err != nil {
			e = err
		}
		if err := cc.Close(); err != nil {
			logutil.Error("failed to close the client", zap.Error(err))
		}
	}
	if e == nil {
		// didn't encounter any error
		return nil, moerr.NewNoHAKeeper(ctx)
	}
	return nil, e
}

func (c *hakeeperClient) close() error {
	if c == nil {
		panic("!!!")
	}

	if c.client != nil {
		return c.client.Close()
	}
	return nil
}

func (c *hakeeperClient) getClusterDetails(ctx context.Context) (pb.ClusterDetails, error) {
	req := pb.Request{
		Method: pb.GET_CLUSTER_DETAILS,
	}
	resp, err := c.request(ctx, req)
	if err != nil {
		return pb.ClusterDetails{}, err
	}
	return *resp.ClusterDetails, nil
}

func (c *hakeeperClient) getClusterState(ctx context.Context) (pb.CheckerState, error) {
	req := pb.Request{
		Method: pb.GET_CLUSTER_STATE,
	}
	resp, err := c.request(ctx, req)
	if err != nil {
		return pb.CheckerState{}, err
	}
	return *resp.CheckerState, nil
}

func (c *hakeeperClient) checkLogServiceHealth(ctx context.Context, checkHealth pb.CheckHealth) error {
	req := pb.Request{
		Method:      pb.CHECK_HEALTH,
		CheckHealth: &checkHealth,
	}
	resp, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	if resp.ErrorCode != 0 {
		return moerr.NewInternalError(ctx, resp.ErrorMessage)
	}
	return nil
}

func (c *hakeeperClient) sendCNHeartbeat(
	ctx context.Context, hb pb.CNStoreHeartbeat,
) (pb.CommandBatch, error) {
	req := pb.Request{
		Method:      pb.CN_HEARTBEAT,
		CNHeartbeat: &hb,
	}
	return c.sendHeartbeat(ctx, req)
}

func (c *hakeeperClient) sendCNAllocateID(
	ctx context.Context, key string, batch uint64,
) (uint64, error) {
	return c.sendCNAllocateIDWithRequestID(ctx, key, batch, "")
}

func (c *hakeeperClient) sendCNAllocateIDWithRequestID(
	ctx context.Context, key string, batch uint64, requestID string,
) (uint64, error) {
	req := pb.Request{
		Method: pb.CN_ALLOCATE_ID,
		CNAllocateID: &pb.CNAllocateID{
			Key:       key,
			Batch:     batch,
			RequestID: requestID,
		},
	}
	// The allocation owns its request and borrows no mutable caller data.
	// Let the writer release it so cancellation need not wait for a write.
	ctx = morpc.WithRequestRelease(ctx, releaseRPCRequest)
	resp, err := c.request(ctx, req)
	if err != nil {
		return 0, err
	}
	return resp.GetAllocateID().GetFirstID(), nil
}

func (c *hakeeperClient) sendTNHeartbeat(ctx context.Context,
	hb pb.TNStoreHeartbeat) (pb.CommandBatch, error) {
	req := pb.Request{
		Method:      pb.TN_HEARTBEAT,
		TNHeartbeat: &hb,
	}
	return c.sendHeartbeat(ctx, req)
}

func (c *hakeeperClient) sendLogHeartbeat(ctx context.Context,
	hb pb.LogStoreHeartbeat) (pb.CommandBatch, error) {
	req := pb.Request{
		Method:       pb.LOG_HEARTBEAT,
		LogHeartbeat: &hb,
	}
	cb, err := c.sendHeartbeat(ctx, req)
	if err != nil {
		return pb.CommandBatch{}, err
	}
	for _, cmd := range cb.Commands {
		logutil.Info("hakeeper client received cmd", zap.String("cmd", cmd.LogString()))
	}
	return cb, nil
}

func (c *hakeeperClient) sendHeartbeat(ctx context.Context,
	req pb.Request) (pb.CommandBatch, error) {
	resp, err := c.request(ctx, req)
	if err != nil {
		return pb.CommandBatch{}, err
	}
	if resp.CommandBatch == nil {
		return pb.CommandBatch{}, nil
	}
	return *resp.CommandBatch, nil
}

func (c *hakeeperClient) getCNState(ctx context.Context) (pb.CNState, error) {
	s, err := c.getClusterState(ctx)
	if err != nil {
		return pb.CNState{}, err
	}
	return s.CNState, nil
}

func (c *hakeeperClient) updateCNLabel(ctx context.Context, label pb.CNStoreLabel) error {
	req := pb.Request{
		Method:       pb.UPDATE_CN_LABEL,
		CNStoreLabel: &label,
	}
	_, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	return nil
}

func (c *hakeeperClient) updateCNWorkState(ctx context.Context, state pb.CNWorkState) error {
	req := pb.Request{
		Method:      pb.UPDATE_CN_WORK_STATE,
		CNWorkState: &state,
	}
	_, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	return nil
}

func (c *hakeeperClient) patchCNStore(ctx context.Context, stateLabel pb.CNStateLabel) error {
	req := pb.Request{
		Method:       pb.PATCH_CN_STORE,
		CNStateLabel: &stateLabel,
	}
	_, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	return nil
}

func (c *hakeeperClient) sendProxyHeartbeat(
	ctx context.Context, hb pb.ProxyHeartbeat,
) (pb.CommandBatch, error) {
	req := pb.Request{
		Method:         pb.PROXY_HEARTBEAT,
		ProxyHeartbeat: &hb,
	}
	cb, err := c.sendHeartbeat(ctx, req)
	if err != nil {
		return pb.CommandBatch{}, err
	}
	return cb, nil
}

func (c *hakeeperClient) updateNonVotingReplicaNum(ctx context.Context, num uint64) error {
	req := pb.Request{
		Method:              pb.UPDATE_NON_VOTING_REPLICA_NUM,
		NonVotingReplicaNum: num,
	}
	_, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	return nil
}

func (c *hakeeperClient) updateNonVotingLocality(
	ctx context.Context, locality pb.Locality,
) error {
	req := pb.Request{
		Method:            pb.UPDATE_NON_VOTING_LOCALITY,
		NonVotingLocality: &locality,
	}
	_, err := c.request(ctx, req)
	if err != nil {
		return err
	}
	return nil
}

func (c *hakeeperClient) checkIsHAKeeper(ctx context.Context) (bool, error) {
	req := pb.Request{
		Method: pb.CHECK_HAKEEPER,
	}
	resp, err := c.request(ctx, req)
	if err != nil {
		return false, err
	}
	return resp.IsHAKeeper, nil
}

func (c *hakeeperClient) request(ctx context.Context, req pb.Request) (pb.Response, error) {
	if c == nil {
		return pb.Response{}, moerr.NewNoHAKeeper(ctx)
	}
	if err := validateHAKeeperClientContext(ctx); err != nil {
		return pb.Response{}, err
	}
	ctx, span := trace.Debug(ctx, "hakeeperClient.request")
	defer span.End()
	r := c.pool.Get().(*RPCRequest)
	r.Request = req
	future, err := c.client.Send(ctx, c.addr, r)
	if err != nil {
		r.Release()
		// Send rejected the request before enqueue. This MORPC client is a
		// replaceable transport. Managed Close is enforced by retry admission.
		// Never reinterpret an error from a response as a failed send.
		if moerr.IsMoErrCode(err, moerr.ErrClientClosed) {
			return pb.Response{}, moerr.NewBackendClosedNoCtx()
		}
		return pb.Response{}, normalizeHAKeeperClientError(ctx, err)
	}
	defer future.Close()
	msg, err := future.Get()
	if err != nil {
		return pb.Response{}, normalizeHAKeeperClientError(ctx, err)
	}
	response, ok := msg.(*RPCResponse)
	if !ok {
		panic("unexpected response type")
	}
	resp := response.Response
	defer response.Release()
	err = toError(ctx, response.Response)
	if err != nil {
		return pb.Response{}, err
	}
	return resp, nil
}

func (c *hakeeperClient) getBackupData(ctx context.Context) ([]byte, error) {
	req := pb.Request{
		Method: pb.GET_CLUSTER_STATE,
	}
	resp, err := c.request(ctx, req)
	if err != nil {
		return nil, err
	}
	p := pb.BackupData{
		NextID:      resp.CheckerState.NextId,
		NextIDByKey: resp.CheckerState.NextIDByKey,
	}
	bs, err := p.Marshal()
	if err != nil {
		return nil, err
	}
	return bs, nil
}
