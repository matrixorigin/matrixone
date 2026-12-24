// Copyright 2023 Matrix Origin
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
	"fmt"
	"math"
	"math/rand/v2"
	goruntime "runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLockTableAllocatorCloseJoinsErrorsAndIsIdempotent(t *testing.T) {
	serverErr := errors.New("server close failed")
	clientErr := errors.New("client close failed")
	server := &closeResultServer{err: serverErr}
	client := &closeResultClient{err: clientErr}
	allocator := &lockTableAllocator{
		logger:  getLogger(""),
		stopper: stopper.NewStopper("test-lock-table-allocator-close"),
		server:  server,
		client:  client,
	}

	for range 2 {
		err := allocator.Close()
		require.ErrorIs(t, err, serverErr)
		require.ErrorIs(t, err, clientErr)
	}
	require.Equal(t, 1, server.calls)
	require.Equal(t, 1, client.calls)
	require.ErrorIs(t,
		allocator.stopper.RunTask(func(context.Context) {}),
		stopper.ErrUnavailable,
	)
}

func TestLockTableAllocatorCloseCancelsValidationBatch(t *testing.T) {
	client := &cancelAwareValidationClient{
		started: make(chan struct{}),
	}
	server := &closeResultServer{}
	allocator := &lockTableAllocator{
		logger:          getLogger(""),
		stopper:         stopper.NewStopper("test-lock-table-allocator-validation-close"),
		keepBindTimeout: time.Hour,
		server:          server,
		client:          client,
	}
	binds := []timedOutServiceBinds{
		{binds: newServiceBinds("s1", allocator.logger, allocator.logger)},
		{binds: newServiceBinds("s2", allocator.logger, allocator.logger)},
	}
	require.NoError(t, allocator.stopper.RunTask(func(ctx context.Context) {
		allocator.validateTimeoutBinds(ctx, binds)
	}))

	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("validation did not start")
	}

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- allocator.Close()
	}()
	select {
	case err := <-closeDone:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("allocator close did not cancel validation")
	}
	require.Equal(t, int32(1), client.sendCalls.Load(),
		"shutdown must not start validation for the next timed-out bind")
	require.Equal(t, int32(1), client.closeCalls.Load())
	require.Equal(t, 1, server.calls)
}

type cancelAwareValidationClient struct {
	Client
	started    chan struct{}
	sendCalls  atomic.Int32
	closeCalls atomic.Int32
}

func (c *cancelAwareValidationClient) Send(
	ctx context.Context,
	_ *pb.Request,
) (*pb.Response, error) {
	if c.sendCalls.Add(1) == 1 {
		close(c.started)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *cancelAwareValidationClient) Close() error {
	c.closeCalls.Add(1)
	return nil
}

type keepaliveDuringValidationClient struct {
	Client
	binds        *serviceBinds
	sendCalls    int
	resetCalls   int
	becameActive bool
}

func (c *keepaliveDuringValidationClient) Send(
	_ context.Context,
	_ *pb.Request,
) (*pb.Response, error) {
	c.sendCalls++
	if c.sendCalls == 2 {
		c.becameActive = c.binds.active()
	}
	resp := acquireResponse()
	resp.ValidateService.OK = false
	return resp, nil
}

func (c *keepaliveDuringValidationClient) ResetValidationBackend(
	context.Context,
	string,
) error {
	c.resetCalls++
	return nil
}

func TestValidateTimeoutBindsDoesNotCommitAcrossKeepaliveGeneration(t *testing.T) {
	logger := getLogger("")
	const (
		serviceID = "service-generation"
		groupID   = uint32(1)
		tableID   = uint64(2)
	)
	binds := newServiceBinds(serviceID, logger, logger)
	require.True(t, binds.bind(groupID, tableID))
	binds.Lock()
	binds.lastKeepaliveTime = time.Now().Add(-time.Hour)
	binds.Unlock()

	client := &keepaliveDuringValidationClient{binds: binds}
	allocator := &lockTableAllocator{
		logger:          logger,
		keepBindTimeout: time.Second,
		client:          client,
	}
	allocator.mu.services = map[string]*serviceBinds{serviceID: binds}
	allocator.mu.lockTables = map[uint32]map[uint64]pb.LockTable{
		groupID: {
			tableID: {
				Group:     groupID,
				Table:     tableID,
				ServiceID: serviceID,
				Valid:     true,
			},
		},
	}

	timeoutBinds := allocator.getTimeoutBinds(time.Now())
	require.Len(t, timeoutBinds, 1)
	require.True(t, allocator.validateTimeoutBinds(
		context.Background(),
		timeoutBinds,
	))

	require.Equal(t, 2, client.sendCalls)
	require.Equal(t, 1, client.resetCalls)
	require.True(t, client.becameActive)
	require.Same(t, binds, allocator.getServiceBinds(serviceID))
	require.False(t, binds.disabled)
	require.True(t, allocator.GetLatest(groupID, tableID).Valid)
}

type fenceTestClock struct {
	upper timestamp.Timestamp
}

func (c *fenceTestClock) HasNetworkLatency() bool  { return false }
func (c *fenceTestClock) MaxOffset() time.Duration { return 0 }
func (c *fenceTestClock) Now() (timestamp.Timestamp, timestamp.Timestamp) {
	return timestamp.Timestamp{}, c.upper
}
func (c *fenceTestClock) Update(timestamp.Timestamp) {}
func (c *fenceTestClock) SetNodeID(uint16)           {}

func TestGetBindInRestartService(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.setRestartService("s1")
			l := a.getLockTablesLocked(0)[1]
			assert.False(t, a.getServiceBinds(l.ServiceID).isStatus(pb.Status_ServiceLockEnable))
		})
}

func TestSetRestartService(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			assert.True(t, a.setRestartService("s1"))
			assert.False(t, a.canRestartService("s1"))
		})
}

func TestSetRestartServiceIsIdempotentAfterSafeCompletion(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			binds := a.getServiceBinds("s1")
			binds.setStatus(pb.Status_ServiceCanRestart)
			assert.True(t, a.setRestartService("s1"))
			assert.True(t, binds.isStatus(pb.Status_ServiceCanRestart),
				"duplicate SetRestart must not regress a completed drain")
		})
}

func TestSetRestartServiceMissingFailsClosed(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			assert.False(t, a.setRestartService("missing"),
				"missing lock service must not report a successful drain request")
		})
}

func TestCanRestartService(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.setRestartService("s1")
			assert.False(t, a.canRestartService("s1"))
		})
}

func TestCanRestartServiceAfterUnsafeBindRemovalFailsClosed(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.disableTableBinds(a.getServiceBinds("s1"))
			assert.False(t, a.canRestartService("s1"),
				"removing a bind without a completed drain must fail closed")
		})
}

func TestCanRestartServiceMissingStateFailsClosed(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			assert.False(t, a.canRestartService("never-observed"),
				"a lookup miss is not proof of safe retirement")
		})
}

func TestCanRestartServiceKeepsSafeRetirementEvidenceAfterBindRemoval(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			binds := a.getServiceBinds("s1")
			binds.setStatus(pb.Status_ServiceCanRestart)
			a.disableTableBinds(binds)
			assert.True(t, a.canRestartService("s1"),
				"a completed drain remains positive evidence after bind cleanup")
		})
}

func TestCanRestartServiceDoesNotReuseSafeEvidenceAcrossSameUUIDIncarnation(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			oldID := "1234567890123456789uuid1"
			newID := "1234567890123456790uuid1"
			old := a.registerService(oldID)
			old.setStatus(pb.Status_ServiceCanRestart)
			a.disableTableBinds(old)
			assert.True(t, a.canRestartService(oldID))

			current := a.registerService(newID)
			current.setStatus(pb.Status_ServiceLockEnable)
			a.disableTableBinds(current)
			assert.False(t, a.canRestartService(newID),
				"an unsafe new incarnation must not inherit an older safe tombstone")
		})
}

func TestRemainTxnInService(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.setRestartService("s1")
			assert.Equal(t, int32(-1), a.remainTxnInService("s1"))
		})
}

func TestGetWithNoBind(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			assert.Equal(t,
				pb.LockTable{Valid: true, ServiceID: "s1", Table: 1, OriginTable: 1, Version: a.version, AllocatorID: a.allocatorID},
				a.Get("s1", 0, 1, 0, pb.Sharding_None))
		})
}

func TestGetWithAlreadyBind(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			// register s1 first
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			assert.Equal(t,
				pb.LockTable{Valid: true, ServiceID: "s1", Table: 1, OriginTable: 1, Version: a.version, AllocatorID: a.allocatorID},
				a.Get("s2", 0, 1, 0, pb.Sharding_None))
		})
}

func TestGetWithBindInvalid(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			// register s1 first
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.disableTableBinds(a.getServiceBinds("s1"))
			assert.Equal(t,
				pb.LockTable{Valid: true, ServiceID: "s2", Table: 1, OriginTable: 1, Version: a.version + 1, AllocatorID: a.allocatorID},
				a.Get("s2", 0, 1, 0, pb.Sharding_None))
		})
}

func TestGetWithBindAndServiceBothInvalid(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			// invalid table 1 bind
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			a.disableTableBinds(a.getServiceBinds("s1"))

			// invalid s2
			a.Get("s2", 0, 2, 0, pb.Sharding_None)
			a.getServiceBinds("s2").disable()

			assert.Equal(t,
				pb.LockTable{Valid: false, ServiceID: "s1", Table: 1, OriginTable: 1, Version: a.version, AllocatorID: a.allocatorID},
				a.Get("s2", 0, 1, 0, pb.Sharding_None))
		})
}

func TestCheckTimeoutServiceTask(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Millisecond,
		func(a *lockTableAllocator) {
			// create s1 bind
			a.Get("s2", 0, 1, 0, pb.Sharding_None)

			for {
				bind := a.GetLatest(0, 1)
				if !bind.Valid {
					return
				}
				time.Sleep(time.Millisecond * 10)
			}
		})
}

func TestKeepaliveBind(t *testing.T) {
	interval := time.Millisecond * 100
	runLockTableAllocatorTest(
		t,
		interval,
		func(a *lockTableAllocator) {
			c, err := NewClient("", morpc.Config{})
			require.NoError(t, err)
			defer func() {
				assert.NoError(t, c.Close())
			}()

			bind := a.Get("s1", 0, 1, 0, pb.Sharding_None)
			m := &lockTableHolders{service: "s1", holders: map[uint32]*lockTableHolder{}}
			m.set(
				0,
				1,
				newRemoteLockTable(
					"s1",
					bind,
					c,
					func(lt pb.LockTable) {},
					runtime.DefaultRuntime().Logger(),
				),
			)
			k := NewLockTableKeeper("s1", c, interval/5, interval/5, m, &service{logger: runtime.GetLogger("")})

			binds := a.getServiceBinds("s1")
			assert.NotNil(t, binds)

			time.Sleep(interval * 2)
			binds = a.getServiceBinds("s1")
			assert.NotNil(t, binds)

			assert.NoError(t, k.Close())

			for {
				a.mu.Lock()
				valid := a.getLockTablesLocked(0)[1].Valid
				a.mu.Unlock()
				if valid {
					break
				}
				time.Sleep(time.Millisecond * 20)
			}

			assert.True(t, a.KeepLockTableBind("s1"))
		})
}

func TestGetTimeoutBindsRequiresGracePeriod(t *testing.T) {
	interval := time.Millisecond * 100
	runLockTableAllocatorTest(
		t,
		interval,
		func(a *lockTableAllocator) {
			a.Get("s1", 0, 1, 0, pb.Sharding_None)
			binds := a.getServiceBinds("s1")
			require.NotNil(t, binds)

			now := time.Now()
			binds.Lock()
			binds.lastKeepaliveTime = now.Add(-interval - time.Millisecond)
			binds.Unlock()
			require.Empty(t, a.getTimeoutBinds(now))

			binds.Lock()
			binds.lastKeepaliveTime = now.Add(-2*interval - time.Millisecond)
			binds.Unlock()
			require.Len(t, a.getTimeoutBinds(now), 1)
		})
}

func TestValid(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			b := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			valid, _ := a.Valid("s1", []byte{}, []pb.LockTable{b})
			assert.Empty(t, valid)

			c := a.getCtl("s1")
			state, ok := c.getCtlState(string([]byte{}))
			require.True(t, ok)
			require.Equal(t, committingState, state)
		})
}

func TestRebindWaitsForAdmittedCommit(t *testing.T) {
	for _, tc := range []struct {
		name            string
		oldService      string
		newService      string
		retireOld       bool
		omitAllocatorID bool
	}{
		{name: "retired owner", oldService: "s1", newService: "s2", retireOld: true},
		{name: "restarted owner", oldService: "0000000000000000001-uuid", newService: "0000000000000000002-uuid"},
		{name: "retired owner with legacy bind", oldService: "s1", newService: "s2", retireOld: true, omitAllocatorID: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runLockTableAllocatorTest(
				t,
				time.Hour,
				func(a *lockTableAllocator) {
					oldBind := a.Get(tc.oldService, 0, 4, 0, pb.Sharding_None)
					commitBind := oldBind
					if tc.omitAllocatorID {
						commitBind.AllocatorID = ""
					}
					bindings := []pb.LockTable{commitBind}
					for range 2 {
						invalid, err := a.Valid(tc.oldService, []byte("txn"), bindings)
						require.NoError(t, err)
						require.Empty(t, invalid)
					}

					if tc.retireOld {
						a.disableTableBindsWithoutDelete(a.getServiceBinds(tc.oldService))
					}
					newBind := make(chan pb.LockTable, 1)
					go func() {
						newBind <- a.Get(tc.newService, 0, 4, 0, pb.Sharding_None)
					}()

					require.Eventually(t, func() bool {
						ctl := a.getCtl(oldBind.ServiceID)
						ctl.mu.Lock()
						defer ctl.mu.Unlock()
						return ctl.committing["txn"].done != nil
					}, time.Second, time.Millisecond)
					select {
					case bind := <-newBind:
						t.Fatalf("rebound before admitted commit finished: %+v", bind)
					default:
					}

					a.FinishCommit(tc.oldService, []byte("txn"), bindings)
					require.NotNil(t, a.waitForBindCommit(oldBind))
					select {
					case bind := <-newBind:
						t.Fatalf("rebound before all admitted commits finished: %+v", bind)
					default:
					}
					a.FinishCommit(tc.oldService, []byte("txn"), bindings)
					select {
					case bind := <-newBind:
						require.True(t, bind.Valid)
						require.Equal(t, tc.newService, bind.ServiceID)
						require.True(t, bind.Changed(oldBind))
					case <-time.After(time.Second):
						t.Fatal("rebind did not continue after admitted commit finished")
					}
					invalid, err := a.Valid(tc.oldService, []byte("late"), []pb.LockTable{oldBind})
					require.NoError(t, err)
					require.Equal(t, []uint64{oldBind.Table}, invalid)
				},
			)
		})
	}
}

func TestRebindOverlappingCommitRequests(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		first := a.Get("owner", 1, 4, 4, pb.Sharding_None)
		other := a.Get("owner", 2, 4, 4, pb.Sharding_None)
		attempts := [][]pb.LockTable{{first}, {first}, {other}}
		ids := [][]byte{[]byte("txn"), []byte("txn"), []byte("txn")}
		for i, binds := range attempts {
			invalid, err := a.Valid("source", ids[i], binds)
			require.NoError(t, err)
			require.Empty(t, invalid)
		}
		a.disableTableBinds(a.getServiceBinds("owner"))
		// Finish the middle request first. The transport can reuse its storage
		// immediately, even though another request has identical contents.
		finish := func(i int) {
			a.FinishCommit("source", ids[i], attempts[i])
			clear(attempts[i])
			clear(ids[i])
		}
		finish(1)
		require.NotNil(t, a.waitForBindCommit(first))
		pending := a.waitForBindCommit(other)
		require.NotNil(t, pending)
		finish(0)
		require.Nil(t, a.waitForBindCommit(first))
		require.Equal(t, "new", a.Get("new", 1, 4, 4, pb.Sharding_None).ServiceID)
		require.Equal(t, pending, a.waitForBindCommit(other))
		finish(2)
		require.Nil(t, a.waitForBindCommit(other))
		require.Equal(t, "new", a.Get("new", 2, 4, 4, pb.Sharding_None).ServiceID)
	})
}

func TestDeferredRebindCancellationAndCapacity(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		a.rebindSlots = make(chan struct{}, 1)
		old := a.Get("owner", 0, 4, 0, pb.Sharding_None)
		bindings := []pb.LockTable{old}
		invalid, err := a.Valid("owner", []byte("txn"), bindings)
		require.NoError(t, err)
		require.Empty(t, invalid)
		a.disableTableBindsWithoutDelete(a.getServiceBinds("owner"))
		req := &pb.Request{Method: pb.Method_GetBind, GetBind: pb.GetBindRequest{ServiceID: "s2", Table: 4}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan struct{})
		resp := &pb.Response{}
		a.handleGetBind(ctx, func() { close(done) }, req, resp, &testClientSession{ctx: context.Background()})
		rejected := &pb.Response{}
		a.handleGetBind(ctx, nil, req, rejected, &testClientSession{ctx: context.Background()})
		require.True(t, moerr.IsMoErrCode(rejected.UnwrapError(), moerr.ErrServiceUnavailable))
		cancel()
		select {
		case <-done:
			require.Error(t, resp.UnwrapError())
		case <-time.After(time.Second):
			t.Fatal("canceled GetBind did not return")
		}
		require.Eventually(t, func() bool { return len(a.rebindSlots) == 0 }, time.Second, time.Millisecond)
		// A requester retired during the wait cannot be admitted again on wakeup.
		retry := &pb.Response{}
		returned := make(chan struct{})
		a.handleGetBind(context.Background(), func() { close(returned) }, req, retry, &testClientSession{ctx: context.Background()})
		require.Len(t, a.rebindSlots, 1)
		a.disableTableBinds(a.getServiceBinds("s2"))
		a.FinishCommit("owner", []byte("txn"), bindings)
		select {
		case <-returned:
			require.True(t, moerr.IsMoErrCode(retry.UnwrapError(), moerr.ErrLockTableBindChanged))
		case <-time.After(time.Second):
			t.Fatal("retired requester did not get a response")
		}
		require.False(t, a.GetLatest(0, 4).Valid)
		require.Equal(t, "s3", a.Get("s3", 0, 4, 0, pb.Sharding_None).ServiceID)
	})
}

func TestPendingRebindsLeaveAllocatorRPCsAvailable(t *testing.T) {
	runLockTableAllocatorTest(t, time.Hour, func(a *lockTableAllocator) {
		// Block one request per worker on distinct tables in the same commit.
		binds := make([]pb.LockTable, defaultHandleWorkers)
		for i := range binds {
			binds[i] = a.Get("owner", 0, uint64(i+1), 0, pb.Sharding_None)
		}
		a.Get("healthy", 0, 1000, 0, pb.Sharding_None)
		invalid, err := a.Valid("source", []byte("txn"), binds)
		require.NoError(t, err)
		require.Empty(t, invalid)
		finish := sync.OnceFunc(func() { a.FinishCommit("source", []byte("txn"), binds) })
		defer finish()
		a.disableTableBindsWithoutDelete(a.getServiceBinds("owner"))

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		results := make(chan error, len(binds))
		for _, old := range binds {
			go func() {
				bind, _, err := getLockTableBindWithContext(ctx, a.client, 0, old.Table, old.Table, "replacement", pb.Sharding_None)
				if err == nil && (bind.ServiceID != "replacement" || bind.Version != old.Version+1) {
					err = fmt.Errorf("unexpected replacement: %v", bind)
				}
				results <- err
			}()
		}
		require.Eventually(t, func() bool {
			return len(a.rebindSlots) == len(binds)
		}, 3*time.Second, time.Millisecond)

		probe, stop := context.WithTimeout(ctx, 2*time.Second)
		defer stop()
		resp, err := a.client.Send(probe, &pb.Request{
			Method:            pb.Method_KeepLockTableBind,
			KeepLockTableBind: pb.KeepLockTableBindRequest{ServiceID: "healthy", Status: pb.Status_ServiceLockEnable},
		})
		require.NoError(t, err)
		ok := resp.KeepLockTableBind.OK
		releaseResponse(resp)
		require.True(t, ok)
		other, _, err := getLockTableBindWithContext(probe, a.client, 0, 1001, 1001, "healthy", pb.Sharding_None)
		require.NoError(t, err)
		require.Equal(t, "healthy", other.ServiceID)
		require.Empty(t, results)
		for _, old := range binds {
			require.False(t, a.GetLatest(old.Group, old.Table).Valid)
		}
		finish()
		for range binds {
			require.NoError(t, <-results)
		}
	})
}

func (c *commitCtl) beginCommit(
	txnID string,
	commitMetas ...CommitRequestMeta,
) ctlState {
	var commitMeta CommitRequestMeta
	if len(commitMetas) > 0 {
		commitMeta = commitMetas[0]
	}
	return c.beginCommitWithBinds(txnID, commitMeta, nil)
}

func TestCannotCommitWaitsForAllCommitAttempts(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			txnID := []byte("txn1")
			bind := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			bindings := []pb.LockTable{bind}
			for i := 0; i < 2; i++ {
				invalid, err := a.Valid("s1", txnID, bindings)
				require.NoError(t, err)
				require.Empty(t, invalid)
			}

			orphan := []pb.OrphanTxn{{Service: "s1", Txn: [][]byte{txnID}}}
			require.Equal(t, [][]byte{txnID}, a.AddCannotCommit(orphan))
			a.FinishCommit("s1", txnID, bindings)
			require.Equal(t, [][]byte{txnID}, a.AddCannotCommit(orphan))
			a.FinishCommit("s1", txnID, bindings)
			require.Empty(t, a.AddCannotCommit(orphan))

			_, err := a.Valid("s1", txnID, bindings)
			require.Error(t, err)
		})
}

func TestCleanCommitStateKeepsInflightCommit(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			txnID := []byte("txn1")
			bind := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			_, err := a.Valid("s1", txnID, []pb.LockTable{bind})
			require.NoError(t, err)

			a.ctlMu.Lock()
			a.cleanCtlLocked("s1", nil, false, a.getCtl("s1").currentGeneration())
			a.ctlMu.Unlock()

			state, ok := a.getCtl("s1").getCtlState(string(txnID))
			require.True(t, ok)
			require.Equal(t, committingState, state)
			require.Equal(t, [][]byte{txnID}, a.AddCannotCommit([]pb.OrphanTxn{{
				Service: "s1",
				Txn:     [][]byte{txnID},
			}}))
		})
}

func TestCleanCommitStatePreservesCannotCommitWhenServiceStateUnknown(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			c := a.getCtl("s1")
			require.Equal(t, cannotCommitState, c.tryCannotCommit("txn1"))

			a.ctlMu.Lock()
			a.cleanCtlLocked("s1", nil, true, c.currentGeneration())
			a.ctlMu.Unlock()
			state, ok := c.getCtlState("txn1")
			require.True(t, ok)
			require.Equal(t, cannotCommitState, state)

			a.ctlMu.Lock()
			a.cleanCtlLocked("s1", nil, false, c.currentGeneration())
			a.ctlMu.Unlock()
			_, ok = c.getCtlState("txn1")
			require.False(t, ok)
		})
}

func TestCleanerPreservesCannotCommitOnActiveTxnQueryError(t *testing.T) {
	ready := make(chan struct{})
	firstSweepApplied := make(chan struct{})
	var probeCalls atomic.Int32
	var sweepOnce sync.Once
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			c := a.getCtl("s1")
			require.Equal(t, cannotCommitState, c.tryCannotCommit("cannot"))
			require.Equal(t, committingState, c.beginCommit("inflight"))
			close(ready)

			select {
			case <-firstSweepApplied:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "background cleaner did not finish first probe sweep")
			}

			require.False(t, a.HasInvalidService("s1"))
			state, exists := c.getCtlState("cannot")
			require.True(t, exists)
			require.Equal(t, cannotCommitState, state)
			require.Equal(t, [][]byte{[]byte("inflight")}, a.AddCannotCommit([]pb.OrphanTxn{{
				Service: "s1",
				Txn:     [][]byte{[]byte("inflight")},
			}}))
			a.FinishCommit("s1", []byte("inflight"), nil)
		},
		func(lta *lockTableAllocator) {
			lta.keepBindTimeout = time.Millisecond * 20
			lta.options.getActiveTxnFunc = func(context.Context, string) (bool, [][]byte, error) {
				<-ready
				if probeCalls.Add(1) > getActiveTxnMaxAttempts {
					sweepOnce.Do(func() { close(firstSweepApplied) })
				}
				return false, nil, moerr.NewBackendClosedNoCtx()
			}
		})
}

func TestCannotCommitOutlivesRequestBuffers(t *testing.T) {
	a := &lockTableAllocator{}
	id := []byte("txn")
	require.Empty(t, a.AddCannotCommit([]pb.OrphanTxn{{Service: "source", Txn: [][]byte{id}}}))
	clear(id)
	for range 2 {
		retry := []byte("txn")
		_, err := a.Valid("source", retry, nil)
		require.True(t, moerr.IsMoErrCode(err, moerr.ErrCannotCommitOrphan))
		clear(retry)
	}
}

func TestCannotCommitGenerationRefresh(t *testing.T) {
	c := &commitCtl{}
	require.Equal(t, cannotCommitState, c.tryCannotCommit("refreshed"))
	require.Equal(t, cannotCommitState, c.tryCannotCommit("rejected"))
	watermark := c.currentGeneration()

	require.Equal(t, cannotCommitState, c.tryCannotCommit("refreshed"))
	require.Equal(t, cannotCommitState, c.beginCommit("rejected"))
	c.clean(nil, false, watermark, getLogger(""))

	_, ok := c.getCtlState("refreshed")
	require.True(t, ok)
	_, ok = c.getCtlState("rejected")
	require.True(t, ok)
}

func TestCommitCtlGenerationOverflowFailsClosed(t *testing.T) {
	c := &commitCtl{generation: math.MaxUint64 - 1}
	require.Equal(t, cannotCommitState, c.tryCannotCommit("txn1"))
	require.Equal(t, uint64(math.MaxUint64), c.currentGeneration())

	c.clean(nil, false, math.MaxUint64, getLogger(""))
	_, ok := c.getCtlState("txn1")
	require.True(t, ok)
	require.Equal(t, uint64(math.MaxUint64), c.currentGeneration())
}

func TestGetCtlGenerationWithMissingService(t *testing.T) {
	a := &lockTableAllocator{}
	_, ok := a.getCtlGeneration("missing")
	require.False(t, ok)
}

func TestNewFenceTSDominatesUpperLogicalTimestamp(t *testing.T) {
	upper := timestamp.Timestamp{PhysicalTime: 100, LogicalTime: 7, NodeID: 3}
	a := &lockTableAllocator{clock: &fenceTestClock{upper: upper}}
	fenceTS := a.newFenceTS()
	require.Equal(t, timestamp.Timestamp{PhysicalTime: 101, NodeID: 3}, fenceTS)
	require.True(t, upper.Less(fenceTS))
}

func TestNewFenceTSFailsClosedAtPhysicalLimit(t *testing.T) {
	a := &lockTableAllocator{clock: &fenceTestClock{
		upper: timestamp.Timestamp{PhysicalTime: math.MaxInt64, LogicalTime: 7},
	}}
	require.True(t, a.newFenceTS().IsEmpty())

	a.clock = nil
	require.True(t, a.newFenceTS().IsEmpty())
}

func TestValidWithServiceInvalid(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			b := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			b.ServiceID = "s2"
			valid, _ := a.Valid("", []byte{}, []pb.LockTable{b})
			assert.NotEmpty(t, valid)
		})
}

func TestValidWithVersionChanged(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			b := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			b.Version++
			valid, _ := a.Valid("", []byte{}, []pb.LockTable{b})
			assert.NotEmpty(t, valid)
		})
}

func TestValidWithCannotCommitState(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			txn := []byte{1}

			c := a.getCtl("s1")
			require.Equal(t, cannotCommitState, c.tryCannotCommit(string(txn)))

			b := a.Get("s1", 0, 4, 0, pb.Sharding_None)
			_, err := a.Valid("s1", txn, []pb.LockTable{b})
			assert.Error(t, err)
		})
}

func TestCtlCanRemovedByInvalidService(t *testing.T) {
	ch := make(chan struct{})
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			c := a.getCtl("s1")
			c.beginCommit("t1")
			require.True(t, c.finishCommit("t1", nil))
			close(ch)
			for {
				n := 0
				a.ctl.Range(func(key, value any) bool {
					n++
					return true
				})
				if n == 0 {
					return
				}
			}
		},
		func(lta *lockTableAllocator) {
			lta.keepBindTimeout = time.Millisecond * 100
			lta.options.getActiveTxnFunc = func(context.Context, string) (bool, [][]byte, error) {
				<-ch
				return false, nil, nil
			}
		})
}

func TestCtlCanRemovedByNotActiveTxn(t *testing.T) {
	ch := make(chan struct{})
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			c := a.getCtl("s1")
			c.tryCannotCommit("t1")
			c.tryCannotCommit("t2")
			close(ch)
			for {
				if c.size() == 1 {
					return
				}
			}
		},
		func(lta *lockTableAllocator) {
			lta.keepBindTimeout = time.Millisecond * 100
			lta.options.getActiveTxnFunc = func(context.Context, string) (bool, [][]byte, error) {
				<-ch
				return true, [][]byte{[]byte("t2")}, nil
			}
		})
}

func TestTryRebindLocked(t *testing.T) {
	runLockTableAllocatorTest(
		t,
		time.Hour,
		func(a *lockTableAllocator) {
			// Test case 1: New service has newer timestamp and same UUID
			oldServiceID := "1234567890123456789uuid1"
			newServiceID := "1234567890123456790uuid1" // newer timestamp
			old := pb.LockTable{
				Table:     1,
				ServiceID: oldServiceID,
				Valid:     true,
				Version:   1,
			}
			binds := a.registerService(newServiceID)
			result, _ := a.tryRebindLocked(binds, 0, old, 1)
			assert.True(t, result.Valid)
			assert.Equal(t, newServiceID, result.ServiceID)
			assert.Equal(t, uint64(2), result.Version)

			// Test case 2: Old binding is still valid
			old = pb.LockTable{
				Table:     2,
				ServiceID: "s1",
				Valid:     true,
				Version:   1,
			}
			binds = a.registerService("s2")
			result, _ = a.tryRebindLocked(binds, 0, old, 2)
			assert.True(t, result.Valid)
			assert.Equal(t, "s1", result.ServiceID)
			assert.Equal(t, uint64(1), result.Version)

			// Test case 3: Old binding is invalid and new service can bind
			old = pb.LockTable{
				Table:     3,
				ServiceID: "s3",
				Valid:     false,
				Version:   1,
			}
			binds = a.registerService("s4")
			result, _ = a.tryRebindLocked(binds, 0, old, 3)
			assert.True(t, result.Valid)
			assert.Equal(t, "s4", result.ServiceID)
			assert.Equal(t, uint64(2), result.Version)

			// Test case 4: Old binding is invalid and new service cannot bind
			old = pb.LockTable{
				Table:     4,
				ServiceID: "s5",
				Valid:     false,
				Version:   1,
			}
			binds = a.registerService("s6")
			binds.disable() // Make the new service unable to bind
			result, _ = a.tryRebindLocked(binds, 0, old, 4)
			assert.False(t, result.Valid)
			assert.Equal(t, "s5", result.ServiceID)
			assert.Equal(t, uint64(1), result.Version)
		})
}

// BenchmarkValidCommitLifecycle measures successful admission and its required
// finish, keeping in-flight state bounded during the benchmark.
func BenchmarkValidCommitLifecycle(b *testing.B) {
	for _, tc := range []struct{ tables, width int }{
		{1, 1}, {10, 1}, {100, 1}, {1000, 1}, {10000, 1}, {100000, 1},
		{8, 8}, {64, 64}, {512, 512},
	} {
		b.Run(fmt.Sprintf("tables-%d/binds-%d", tc.tables, tc.width), func(b *testing.B) {
			a := &lockTableAllocator{}
			tables := make(map[uint64]pb.LockTable, tc.tables)
			a.mu.lockTables = map[uint32]map[uint64]pb.LockTable{1: tables}
			binds := make([]pb.LockTable, tc.tables)
			for i := range binds {
				bind := pb.LockTable{Group: 1, Table: uint64(i + 1), ServiceID: "owner", Version: 1, Valid: true}
				binds[i] = bind
				tables[bind.Table] = bind
			}
			var next atomic.Uint64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(p *testing.PB) {
				txnID := []byte(fmt.Sprint(next.Add(1)))
				for p.Next() {
					start := 0
					if tc.tables > tc.width {
						start = rand.IntN(tc.tables)
					}
					request := binds[start : start+tc.width]
					invalid, err := a.Valid("source", txnID, request)
					if err != nil || len(invalid) > 0 {
						b.Fatalf("invalid=%v err=%v", invalid, err)
					}
					a.FinishCommit("source", txnID, request)
				}
			})
		})
	}
}

func runLockTableAllocatorTest(
	t *testing.T,
	timeout time.Duration,
	fn func(*lockTableAllocator),
	opts ...AllocatorOption,
) {
	sid := ""
	runtime.RunTest(
		sid,
		func(rt runtime.Runtime) {
			reuse.RunReuseTests(func() {
				defer leaktest.AfterTest(t)()
				testSocketDir, err := createTestSocketDir()
				require.NoError(t, err)
				defer func() {
					require.NoError(t, removeTestSocketDir(testSocketDir))
				}()
				testSockets := testSocketAddress(testSocketDir, "allocator.sock")
				cluster := clusterservice.NewMOCluster(
					sid,
					nil,
					0,
					clusterservice.WithDisableRefresh(),
					clusterservice.WithServices(
						[]metadata.CNService{
							{
								ServiceID:          "s1",
								LockServiceAddress: testSockets,
							},
						},
						[]metadata.TNService{
							{
								LockServiceAddress: testSockets,
							},
						}))
				runtime.ServiceRuntime(sid).SetGlobalVariables(runtime.ClusterService, cluster)
				defer cluster.Close()

				var a LockTableAllocator
				defer func() {
					if a != nil {
						assert.NoError(t, a.Close())
					}
				}()
				NewLockTableAllocator(sid, testSockets, timeout, morpc.Config{}, func(owner LockTableAllocator) { a = owner }, opts...)
				fn(a.(*lockTableAllocator))
			})
		},
	)

}

// allocatorConstructorClient observes retirement of the real acquired transport.
type allocatorConstructorClient struct {
	Client
	closes int
}

func (c *allocatorConstructorClient) Close() error {
	c.closes++
	return c.Client.Close()
}

func TestAllocatorConstructorUnwind(t *testing.T) {
	sentinel := errors.New("allocator option refused")
	for _, tc := range []struct {
		name    string
		payload any
		goexit  bool
	}{
		{name: "error panic", payload: sentinel},
		{name: "string panic", payload: "allocator option refused"},
		{name: "goexit", goexit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime.RunTest(t.Name(), func(rt runtime.Runtime) {
				cluster := clusterservice.NewMOCluster(t.Name(), nil, 0, clusterservice.WithDisableRefresh())
				rt.SetGlobalVariables(runtime.ClusterService, cluster)
				defer cluster.Close()
				var allocator LockTableAllocator
				defer func() {
					if allocator != nil {
						require.NoError(t, allocator.Close())
					}
				}()
				var client *allocatorConstructorClient
				var recovered any
				var returned, published bool
				done := make(chan struct{})
				go func() {
					defer close(done)
					defer func() { recovered = recover() }()
					NewLockTableAllocator(t.Name(), "127.0.0.1:0", time.Hour, morpc.Config{},
						func(owner LockTableAllocator) { allocator = owner; published = true },
						func(owner *lockTableAllocator) {
							if !published {
								panic("option ran before ownership publication")
							}
							client = &allocatorConstructorClient{Client: owner.client}
							owner.client = client
							if tc.goexit {
								goruntime.Goexit()
							}
							panic(tc.payload)
						})
					returned = true
				}()
				<-done
				require.False(t, returned)
				require.Equal(t, tc.payload, recovered)
				require.NotNil(t, allocator)
				require.NotNil(t, client)
				require.Equal(t, 1, client.closes)
				require.ErrorIs(t, allocator.(*lockTableAllocator).stopper.RunTask(func(context.Context) {}), stopper.ErrUnavailable)
				require.NoError(t, allocator.Close())
				require.Equal(t, 1, client.closes)
			})
		})
	}
}
