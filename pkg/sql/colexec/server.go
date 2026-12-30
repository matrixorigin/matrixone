// Copyright 2021 Matrix Origin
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

package colexec

import (
	"fmt"

	"github.com/google/uuid"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

// NewServer creates and registers a colexec server owned by serviceID.
// Different CN services in the same process must always use different servers.
func NewServer(serviceID string) *Server {
	s := &Server{
		uuidCsChanMap: UuidProcMap{
			mp:      make(map[uuid.UUID]uuidProcMapItem, 1024),
			waiters: make(map[uuid.UUID]*remoteReceiverWaitState, 1024),
		},
		cnSegmentMap: CnSegmentMap{
			mp:   make(map[string]int32, 1024),
			refs: make(map[string]int, 1024),
		},
		receivedRunningPipeline: RunningPipelineMapForRemoteNode{
			fromRpcClientToRelatedPipeline: make(map[rpcClientItem]runningPipelineInfo, 1024),
			sessionCleanupWaiters:          make(map[morpc.ClientSession]struct{}, 128),
		},
	}
	rt := runtime.ServiceRuntime(serviceID)
	if rt == nil {
		panic("service runtime is not initialized for colexec server")
	}
	rt.SetGlobalVariables(runtime.ColexecServer, s)
	return s
}

// GetServer returns the colexec server owned by serviceID.
func GetServer(serviceID string) *Server {
	rt := runtime.ServiceRuntime(serviceID)
	if rt == nil {
		return nil
	}
	v, ok := rt.GetGlobalVariables(runtime.ColexecServer)
	if !ok {
		return nil
	}
	s, _ := v.(*Server)
	return s
}

// MustGetServer returns the colexec server owned by serviceID and panics when
// the CN has not initialized its execution service. Missing this component is
// a programming error and must not silently fall back to another CN.
func MustGetServer(serviceID string) *Server {
	s := GetServer(serviceID)
	if s == nil {
		panic(fmt.Sprintf("colexec server is not initialized for CN %s", serviceID))
	}
	return s
}

// AttachProcByUuidOrWait atomically attaches one notify stream to a ready
// receiver. Missing receivers return a generation-scoped wait handle.
// Attached and closed receivers are terminal states and are not consumed or
// deleted by a duplicate lookup, preserving the original owner's cleanup
// generation.
func (srv *Server) AttachProcByUuidOrWait(
	u uuid.UUID,
) (
	*process.Process,
	process.RemotePipelineInformationChannel,
	RemoteReceiverAttachState,
	*RemoteReceiverWaiter,
	*RemoteReceiverTerminal,
) {
	srv.uuidCsChanMap.Lock()
	defer srv.uuidCsChanMap.Unlock()

	item, ok := srv.uuidCsChanMap.mp[u]
	if !ok {
		waiter := srv.uuidCsChanMap.waiters[u]
		if waiter == nil {
			waiter = &remoteReceiverWaitState{changed: make(chan struct{})}
			srv.uuidCsChanMap.waiters[u] = waiter
		}
		waiter.refs.Retain()
		return nil, nil, RemoteReceiverMissing, &RemoteReceiverWaiter{
			server: srv,
			uid:    u,
			state:  waiter,
		}, nil
	}
	switch item.state {
	case remoteReceiverReady:
		item.leaveReady()
		proc := item.proc
		ch := item.ch
		item.proc = nil
		item.ch = nil
		item.state = remoteReceiverAttached
		srv.uuidCsChanMap.mp[u] = item
		return proc, ch, RemoteReceiverAttachedNow, nil, item.terminal
	case remoteReceiverAttached:
		return nil, nil, RemoteReceiverAlreadyAttached, nil, nil
	case remoteReceiverFinished:
		// Exactly one late consumer may claim the successful/failed result.
		item.state = remoteReceiverClosed
		srv.uuidCsChanMap.mp[u] = item
		if !srv.retainClosedReceiverForWaitersLocked(u, item) {
			delete(srv.uuidCsChanMap.mp, u)
		}
		return nil, nil, RemoteReceiverFinished, nil, item.terminal
	case remoteReceiverClosed:
		if !srv.retainClosedReceiverForWaitersLocked(u, item) {
			delete(srv.uuidCsChanMap.mp, u)
		}
		return nil, nil, RemoteReceiverAlreadyClosed, nil, nil
	default:
		panic("unknown remote receiver registry state")
	}
}

// Done returns the publication signal for this exact receiver wait generation.
func (w *RemoteReceiverWaiter) Done() <-chan struct{} {
	if w == nil || w.state == nil {
		return nil
	}
	return w.state.changed
}

// Close releases this wait reference. Pointer identity prevents a canceled old
// waiter from deleting a later wait generation for the same UUID.
func (w *RemoteReceiverWaiter) Close() {
	if w == nil || w.server == nil || w.state == nil {
		return
	}
	w.once.Do(func() {
		w.server.uuidCsChanMap.Lock()
		defer w.server.uuidCsChanMap.Unlock()
		state := w.server.uuidCsChanMap.waiters[w.uid]
		if state == nil || state != w.state {
			return
		}
		state.refs.TryRelease()
		if state.refs <= 0 {
			delete(w.server.uuidCsChanMap.waiters, w.uid)
			if item, ok := w.server.uuidCsChanMap.mp[w.uid]; ok &&
				(item.state == remoteReceiverClosed || item.state == remoteReceiverFinished) &&
				item.ownerCh == state.ownerCh {
				delete(w.server.uuidCsChanMap.mp, w.uid)
			}
		}
	})
}

// PutProcIntoUuidMapWithTerminal publishes one complete registration generation.
// Its terminal remains the outcome owner after the Process has been recycled.
func (srv *Server) PutProcIntoUuidMapWithTerminal(u uuid.UUID, p *process.Process, ch process.RemotePipelineInformationChannel, terminal *RemoteReceiverTerminal) error {
	srv.uuidCsChanMap.Lock()
	if item, ok := srv.uuidCsChanMap.mp[u]; ok {
		oldState := "ready"
		switch item.state {
		case remoteReceiverAttached:
			oldState = "attached"
		case remoteReceiverClosed:
			oldState = "closed"
		case remoteReceiverFinished:
			oldState = "finished"
		}
		srv.uuidCsChanMap.Unlock()
		return moerr.NewInternalErrorNoCtxf(
			"remote receiver %s already done (existing registry state: %s)", u.String(), oldState)
	}
	if p == nil || ch == nil || terminal == nil {
		srv.uuidCsChanMap.Unlock()
		return moerr.NewInvalidStateNoCtxf(
			"remote receiver %s requires a non-nil process, notification channel, and terminal",
			u.String(),
		)
	}

	startup := fileservice.ReadStartupFromContext(p.Ctx)
	startup.Add()
	srv.uuidCsChanMap.mp[u] = uuidProcMapItem{proc: p, ch: ch, ownerCh: ch, terminal: terminal, startup: startup}
	waiter := srv.uuidCsChanMap.waiters[u]
	if waiter != nil {
		waiter.ownerCh = ch
	}
	srv.uuidCsChanMap.Unlock()
	if waiter != nil {
		close(waiter.changed)
	}
	return nil
}

// CloseRemoteReceivers retains the terminal result only for this owner. A
// delayed Reset must not close a replacement registration using the same UUID.
func (srv *Server) CloseRemoteReceivers(uuids []uuid.UUID, ownerCh process.RemotePipelineInformationChannel) {
	srv.uuidCsChanMap.Lock()
	defer srv.uuidCsChanMap.Unlock()
	for i := range uuids {
		p, ok := srv.uuidCsChanMap.mp[uuids[i]]
		if !ok || p.ownerCh != ownerCh {
			continue
		}
		p.leaveReady()

		if p.state != remoteReceiverReady && p.state != remoteReceiverFinished &&
			!srv.retainClosedReceiverForWaitersLocked(uuids[i], p) {
			delete(srv.uuidCsChanMap.mp, uuids[i])
		} else {
			p.proc = nil
			p.ch = nil
			if p.state == remoteReceiverReady || p.state == remoteReceiverFinished {
				p.state = remoteReceiverFinished
			} else {
				p.state = remoteReceiverClosed
			}
			srv.uuidCsChanMap.mp[uuids[i]] = p
		}
	}
}

// RemoveUuidsOwned performs final cleanup for one exact registration. The
// owner check prevents a delayed rollback from deleting a later registration
// that happens to use the same UUID.
func (srv *Server) RemoveUuidsOwned(
	uuids []uuid.UUID,
	ownerCh process.RemotePipelineInformationChannel,
) {
	srv.uuidCsChanMap.Lock()
	defer srv.uuidCsChanMap.Unlock()
	for i := range uuids {
		item, ok := srv.uuidCsChanMap.mp[uuids[i]]
		if ok && item.ownerCh == ownerCh {
			item.leaveReady()
			if srv.retainClosedReceiverForWaitersLocked(uuids[i], item) {
				item.proc = nil
				item.ch = nil
				if item.state != remoteReceiverFinished {
					item.state = remoteReceiverClosed
				}
				srv.uuidCsChanMap.mp[uuids[i]] = item
			} else {
				delete(srv.uuidCsChanMap.mp, uuids[i])
			}
		}
	}
}

func (srv *Server) retainClosedReceiverForWaitersLocked(
	uid uuid.UUID,
	item uuidProcMapItem,
) bool {
	waiter := srv.uuidCsChanMap.waiters[uid]
	return waiter != nil &&
		waiter.refs > 0 &&
		waiter.ownerCh == item.ownerCh
}

// PutCnSegment registers one workspace segment type for txnID and
// records the exact map key in the REGISTERING workspace's ledger, so
// that workspace's terminal can retire its own claim of the entry
// instead of sweeping the whole CN segment map. Re-registering a key
// the same ledger already claimed adds no second claim (retirement
// stays proportional to distinct registrations), and a key a DIFFERENT
// ledger claimed — the coordinator's re-record of an adopted
// transferred object — keeps the map entry alive until both ledgers
// retire (issue #25590 round-55 review). owned is never nil.
func (srv *Server) PutCnSegment(
	owned *TxnWorkspaceSegments,
	txnID []byte, tableId uint64,
	sid *objectio.Segmentid, segmentType int32,
) {
	srv.cnSegmentMap.Lock()
	defer srv.cnSegmentMap.Unlock()
	key := segmentKey(txnID, tableId, sid)
	srv.cnSegmentMap.mp[key] = segmentType
	if owned.keys == nil {
		owned.keys = make(map[string]struct{})
	}
	if _, ok := owned.keys[key]; !ok {
		owned.keys[key] = struct{}{}
		if srv.cnSegmentMap.refs == nil {
			srv.cnSegmentMap.refs = make(refs.KeyedCount[string])
		}
		srv.cnSegmentMap.refs.Retain(key)
	}
}

// RetireTxnWorkspaceSegments releases exactly the segment-map claims one
// workspace's ledger holds. A map entry leaves the map only when no other
// ledger claims it: the dual-claim shape a coordinator's re-record of an
// adopted transferred object builds on this CN leaves the entry serving
// the recording workspace's reads until that workspace's own terminal
// retires its claim (issue #25590 round-55 review), while a claim no
// other workspace shares — the registrations a remote fragment's mirror
// made on a CN that never re-records them — retires with THIS ledger, so
// no successful fragment leaks its entries forever. A workspace that
// owns no claim — every ordinary read-only remote fragment among them —
// returns without opening the segment mutex, so its settlement keeps no
// coupling to unrelated writers' segment registrations and lookups on
// this CN (issue #25590 review finding P2). Claims registered by other
// workspaces stay theirs, including other fragments of the same
// distributed transaction that share this workspace's txn ID.
func (srv *Server) RetireTxnWorkspaceSegments(owned *TxnWorkspaceSegments) {
	if owned == nil || len(owned.keys) == 0 {
		return
	}
	srv.cnSegmentMap.Lock()
	defer srv.cnSegmentMap.Unlock()
	for key := range owned.keys {
		if srv.cnSegmentMap.refs.Release(key) {
			// The last claim — or a pre-refs entry a zero-value map
			// never counted — owns the entry outright.
			delete(srv.cnSegmentMap.mp, key)
		}
	}
	owned.keys = nil
}

func (srv *Server) GetCnSegmentMap() map[string]int32 {
	srv.cnSegmentMap.Lock()
	defer srv.cnSegmentMap.Unlock()
	new_mp := make(map[string]int32)
	for k, v := range srv.cnSegmentMap.mp {
		new_mp[k] = v
	}
	return new_mp
}

func (srv *Server) GetCnSegmentType(sid *objectio.Segmentid, tableId uint64, txnID []byte) int32 {
	srv.cnSegmentMap.Lock()
	defer srv.cnSegmentMap.Unlock()
	return srv.cnSegmentMap.mp[segmentKey(txnID, tableId, sid)]
}

// GenerateObject used to generate a new object name for CN
func (srv *Server) GenerateObject() objectio.ObjectName {
	segId := objectio.NewSegmentid()
	return objectio.BuildObjectName(segId, 0)
}
