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
	"bytes"
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/util"
	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
)

// A read never follows a remote route on the server. Only the detector can
// spend its remaining budget on another hop.
func (s *service) handleGetWaitEdge(ctx context.Context, cancel context.CancelFunc, req *pb.Request, resp *pb.Response, cs morpc.ClientSession) {
	if req.GetWaitEdge != nil && ctx.Err() == nil {
		edge := s.localWaitEdge(*req.GetWaitEdge)
		resp.GetWaitEdge = &edge
	}
	writeResponse(s.logger, cancel, resp, nil, cs)
}

func (s *service) readWaitEdge(ctx context.Context, q pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse {
	if q.ServiceID == s.serviceID {
		return s.localWaitEdge(q)
	}
	req := acquireRequest()
	defer releaseRequest(req)
	req.Method = pb.Method_GetWaitEdge
	req.GetWaitEdge = &q
	resp, err := s.remote.client.Send(ctx, req)
	if err != nil {
		return pb.GetWaitEdgeResponse{}
	}
	defer releaseResponse(resp)
	if resp.GetWaitEdge == nil {
		return pb.GetWaitEdgeResponse{}
	}
	return *resp.GetWaitEdge
}

// Only the origin can prove that a transaction has no outgoing wait.
// An absent transaction, a reused ID, or an ambiguous route proves nothing.
func (s *service) localWaitEdge(q pb.GetWaitEdgeRequest) (result pb.GetWaitEdgeResponse) {
	id := q.Txn
	if q.ServiceID != s.serviceID || len(id.TxnID) == 0 || id.CreatedOn == "" ||
		(!q.OwnerOnly && (id.CreatedOn != s.serviceID || id.WaitGeneration != 0)) {
		return
	}
	h, ok := s.activeTxnHolder.(*mapBasedTxnHolder)
	if !ok {
		return
	}
	key := util.UnsafeBytesToString(id.TxnID)
	shard := h.getActiveTxnShard(key)
	if !shard.TryRLock() {
		return
	}
	txn := shard.txns[key].txn
	shard.RUnlock()
	if txn == nil || !txn.TryRLock() {
		return
	}
	defer txn.RUnlock()
	if !bytes.Equal(txn.txnID, id.TxnID) || txn.toWaitTxn(s.serviceID, true).CreatedOn != id.CreatedOn ||
		txn.closing.Load() || txn.isFenced() ||
		txn.handoffWaiters != 0 || len(txn.proxyWaits) != 0 || len(txn.remoteCutoffs) != 0 {
		return
	}
	if !q.OwnerOnly && len(txn.blockedWaiters) == 0 && txn.remoteInFlight == 0 {
		result.State = pb.WaitEdgeState_Terminal
		return
	}
	if txn.deadlockFound {
		return
	}
	if len(txn.blockedWaiters) == 0 {
		if !q.OwnerOnly && txn.remoteInFlight == 1 && txn.waitOwner != nil && txn.waitOwner.bind.ServiceID != s.serviceID {
			result.State, result.Owner = pb.WaitEdgeState_Owner, txn.waitOwner.bind.ServiceID
		}
		return
	}
	if len(txn.blockedWaiters) != 1 || txn.remoteInFlight != 0 {
		return
	}
	w := txn.blockedWaiters[0]
	if w.holderOrigin == "" || !w.isTxn(id.TxnID) || w.getStatus() != blocking {
		return
	}
	gen := w.waitGeneration.Load()
	if gen == 0 || (id.WaitGeneration != 0 && gen != id.WaitGeneration) {
		return
	}
	lt, k := w.lt.Load(), w.conflictKey.Load()
	if lt == nil || k == nil {
		return
	}
	holder, ok := s.rowBlocker(lt, *k, k, gen)
	if !ok || bytes.Equal(holder.TxnID, id.TxnID) {
		return
	}
	result.State = pb.WaitEdgeState_Edge
	result.Waiter = pb.WaitTxn{TxnID: bytes.Clone(id.TxnID), CreatedOn: id.CreatedOn, WaiterAddress: s.serviceID, WaitGeneration: gen}
	result.Holder = holder
	return
}

// A bind can be replaced before its old table closes. Consult only an
// installed table, without allocating a group or waiting for a bind lookup.
func (s *service) currentWaitTable(lt *localLockTable) bool {
	groups := s.tableGroups
	if lt.bind.ServiceID != s.serviceID || !groups.TryRLock() {
		return false
	}
	group := groups.holders[lt.bind.Group]
	groups.RUnlock()
	if group == nil || !group.TryRLock() {
		return false
	}
	defer group.RUnlock()
	return group.tables[lt.bind.Table] == lt
}

// Re-read the holder, not the registration-time waitFor list. One queue
// position and one generation identify the exact wait even on same-key retry.
func (s *service) rowBlocker(lt *localLockTable, row []byte, key *[]byte, gen uint64) (pb.WaitTxn, bool) {
	if !lt.mu.TryRLock() {
		return pb.WaitTxn{}, false
	}
	defer lt.mu.RUnlock()
	if lt.mu.closed || !s.currentWaitTable(lt) {
		return pb.WaitTxn{}, false
	}
	l, ok := lt.mu.store.Get(row)
	if !ok || !l.isLockRow() || l.isShared() || l.holders.size() != 1 {
		return pb.WaitTxn{}, false
	}
	q, ok := l.waiters.(*sliceBasedWaiterQueue)
	if !ok || !q.TryRLock() {
		return pb.WaitTxn{}, false
	}
	defer q.RUnlock()
	const maxQueueVisits = 64
	for _, w := range q.waiters[:min(q.getCommittedIdx(), maxQueueVisits)] {
		if w.conflictKey.Load() == key && w.waitGeneration.Load() == gen && w.getStatus() == blocking {
			for _, h := range l.holders.txns {
				if len(h.TxnID) != 0 && h.CreatedOn != "" {
					return pb.WaitTxn{TxnID: bytes.Clone(h.TxnID), CreatedOn: h.CreatedOn}, true
				}
			}
		}
	}
	return pb.WaitTxn{}, false
}
