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

package remote

import (
	"bytes"
	"context"
	"io"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/udf/udferr"
	"github.com/matrixorigin/matrixone/pkg/util/errutil"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/xcall/remote/protocol"
	"go.uber.org/zap"
)

// resultBudget bounds the result bytes held by the calls of one CN while
// they run. A call that does not fit waits for running calls to release
// theirs, within its own deadline, instead of failing at once.
type resultBudget struct {
	mu      sync.Mutex
	limit   int64
	used    int64
	waiting int
	// freed is closed, and replaced, whenever bytes are released.
	freed chan struct{}
}

func newResultBudget(limit int64) *resultBudget {
	if limit <= 0 {
		limit = DefaultMaxInflightResultBytes
	}
	return &resultBudget{limit: limit, freed: make(chan struct{})}
}

// acquire reserves n bytes, waiting until they fit or ctx ends. A call
// needing more than the whole budget is refused: the per-call limit is never
// above it (Config.withDefaults), so its reservation always fits.
func (b *resultBudget) acquire(ctx context.Context, n int64) (func(), error) {
	if n > b.limit {
		return nil, udferr.Newf("RESOURCE_EXHAUSTED: remote UDF call needs %d result bytes, more than the CN's in-flight result byte budget of %d bytes", n, b.limit)
	}
	b.mu.Lock()
	for b.used+n > b.limit {
		freed := b.freed
		b.waiting++
		b.mu.Unlock()
		select {
		case <-freed:
		case <-ctx.Done():
			b.mu.Lock()
			b.waiting--
			b.mu.Unlock()
			return nil, errutil.Wrapf(ctx.Err(), "remote udf: waiting for the CN's in-flight result byte budget of %d bytes", b.limit)
		}
		b.mu.Lock()
		b.waiting--
	}
	b.used += n
	b.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.used -= n
			close(b.freed)
			b.freed = make(chan struct{})
			b.mu.Unlock()
		})
	}, nil
}

func (b *resultBudget) waitingCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.waiting
}

// resultReservation is the most result bytes a call of rows rows can hold:
// the validity bitmap and fixed-width values of each output, or the whole
// per-call limit when an output has variable width.
func resultReservation(rows int64, resultTypes []types.Type, limit int64) int64 {
	if rows <= 0 {
		return 0
	}
	validity := (rows-1)/8 + 1
	var total int64
	for _, typ := range resultTypes {
		if typ.IsVarlen() {
			return limit
		}
		total += validity + rows*int64(typ.TypeSize())
		if total >= limit {
			return limit
		}
	}
	return total
}

// closeGroupQueue bounds the CloseGroup requests waiting to be sent. A full
// queue drops the request: the server's group lease ends the group anyway.
const closeGroupQueue = 1024

// closeGroupTimeout bounds one CloseGroup RPC.
const closeGroupTimeout = 5 * time.Second

type groupClose struct {
	AccountID  uint64 `json:"account_id"`
	GroupID    string `json:"group_id"`
	LeaseEpoch uint64 `json:"lease_epoch"`
	Version    int    `json:"version"`
}

// CloseGroup tells the server that an execution group has ended, so it can
// end the group's affinity and pins. It never blocks and never fails: the
// request is queued and sent by one goroutine, a full queue drops it, and a
// failed RPC is logged. The server's group lease is the backstop for a
// request that is lost.
func (c *Client) CloseGroup(accountID uint64, groupID string) {
	if groupID == "" {
		return
	}
	c.mu.Lock()
	if c.closed || c.workerLeaseEpoch == 0 {
		// No server instance has seen a call of this client since its last
		// handshake: none holds the group.
		c.mu.Unlock()
		return
	}
	if c.closeGroups == nil {
		c.closeGroups = make(chan groupClose, closeGroupQueue)
		go c.closeGroupLoop(c.closeGroups)
	}
	queue := c.closeGroups
	request := groupClose{AccountID: accountID, GroupID: groupID, LeaseEpoch: c.workerLeaseEpoch, Version: protocol.Version}
	c.mu.Unlock()
	select {
	case queue <- request:
	default:
		logutil.Debug("remote udf: CloseGroup queue is full; the group lease will end the group", zap.String("group", groupID))
	}
}

func (c *Client) closeGroupLoop(queue chan groupClose) {
	for {
		select {
		case <-c.lifecycleCtx.Done():
			return
		case request := <-queue:
			if err := c.sendCloseGroup(request); err != nil {
				logutil.Info("remote udf: CloseGroup failed; the group lease will end the group",
					zap.String("group", request.GroupID), zap.Error(err))
			}
		}
	}
}

func (c *Client) sendCloseGroup(request groupClose) error {
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	client, err := c.flightClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(c.lifecycleCtx, min(closeGroupTimeout, c.cfg.RequestTimeout))
	defer cancel()
	_, err = c.singleResult(ctx, client, "CloseGroup", body)
	return err
}

// PoolStatus is a server's handler pool: children started, calls served by
// a reused child, idle, active and pinned children, their resident memory,
// and children retired by reason.
type PoolStatus struct {
	ChildrenSpawned int64            `json:"children_spawned"`
	ReusedCalls     int64            `json:"reused_calls"`
	IdleChildren    int64            `json:"idle_children"`
	ActiveChildren  int64            `json:"active_children"`
	PinnedChildren  int64            `json:"pinned_children"`
	PinnedGroups    int64            `json:"pinned_groups"`
	ResidentBytes   int64            `json:"resident_bytes"`
	Retirements     map[string]int64 `json:"retirements"`
}

// ServerStatus asks the server for the state of its handler pool. It takes
// no slot and creates no invocation state.
func (c *Client) ServerStatus(ctx context.Context) (PoolStatus, error) {
	ctx, release := c.withLifecycleContext(ctx)
	defer release()
	ctx, cancel := context.WithTimeout(ctx, c.cfg.RequestTimeout)
	defer cancel()
	client, err := c.flightClient()
	if err != nil {
		return PoolStatus{}, err
	}
	body, err := json.Marshal(capabilityRequest{ProtocolVersion: protocol.Version})
	if err != nil {
		return PoolStatus{}, err
	}
	reply, err := c.singleResult(ctx, client, "GetStatus", body)
	if err != nil {
		return PoolStatus{}, err
	}
	var status struct {
		Version int        `json:"version"`
		Kind    string     `json:"kind"`
		Status  string     `json:"status"`
		Pool    PoolStatus `json:"pool"`
	}
	if err := json.Unmarshal(reply, &status); err != nil {
		return PoolStatus{}, errutil.Wrapf(err, "remote udf: decode server status")
	}
	if status.Kind != "Status" || status.Status != "OK" {
		return PoolStatus{}, udferr.Newf("remote udf: invalid server status reply")
	}
	return status.Pool, nil
}

// singleResult runs an action that answers with exactly one result.
func (c *Client) singleResult(ctx context.Context, client flight.FlightServiceClient, kind string, body []byte) ([]byte, error) {
	stream, err := client.DoAction(ctx, &flight.Action{Type: kind, Body: body})
	if err != nil {
		return nil, errutil.Wrapf(err, "remote udf: %s", kind)
	}
	result, err := stream.Recv()
	if err != nil {
		return nil, errutil.Wrapf(err, "remote udf: %s", kind)
	}
	if result == nil || len(result.Body) == 0 {
		return nil, moerr.NewInternalErrorNoCtxf("remote udf: empty %s reply", kind)
	}
	if _, err := stream.Recv(); err != io.EOF {
		if err == nil {
			return nil, udferr.Newf("remote udf: %s returned multiple results", kind)
		}
		return nil, errutil.Wrapf(err, "remote udf: %s stream", kind)
	}
	return bytes.Clone(result.Body), nil
}
