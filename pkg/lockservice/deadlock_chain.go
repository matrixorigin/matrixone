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
	"time"

	pb "github.com/matrixorigin/matrixone/pkg/pb/lock"
)

// The prompt pass follows active waits. Unsupported or inconclusive reads
// must keep the original full-graph check, on its original context. The
// periodic sweep enters that path directly.
func (d *detector) detect(ctx context.Context, w *waiters, seed deadlockTxn) (*lockNode, bool, *terminalWait) {
	if seed.holderOrigin != "" && d.edgeService != nil {
		cycle, complete := d.checkWaitChain(ctx, seed)
		if complete || !seed.earlyUntil.IsZero() {
			// A complete walk without a cycle ends only at an explicit
			// Terminal response. Inconclusive reads cannot arm a later check.
			if complete && cycle == nil && !seed.earlyUntil.IsZero() && seed.reverseGeneration == 0 {
				return nil, false, newTerminalWait(seed)
			}
			return cycle, false, nil
		}
		if !seed.stillWaiting() {
			return nil, false, nil
		}
	}
	w.reset(seed)
	found, _, err := d.checkDeadlock(ctx, w)
	if found && d.cycleStillWaiting(ctx, seed, w.deadlockNode()) {
		return w.deadlockNode(), false, nil
	}
	return nil, err != nil || found, nil
}

// A -> B may be observed just before B starts waiting for A. Cache only
// the most recent eligible pair, never a waiter or its backing buffers.
// The default transaction ID is 16 bytes. Other IDs can always use the
// normal batch.
type terminalWait struct {
	until                      time.Time
	waiter, holder             [16]byte
	waiterLen, holderLen       uint8
	waiterOrigin, holderOrigin string
	generation                 uint64
}

func newTerminalWait(seed deadlockTxn) *terminalWait {
	a, b := seed.waitTxn.TxnID, seed.holdTxnID
	var v terminalWait
	if len(a) == 0 || len(a) > len(v.waiter) || len(b) == 0 || len(b) > len(v.holder) ||
		seed.waitTxn.CreatedOn == "" || seed.holderOrigin == "" || seed.waitTxn.WaitGeneration == 0 {
		return nil
	}
	v.until = seed.earlyUntil
	v.generation = seed.waitTxn.WaitGeneration
	v.waiterOrigin, v.holderOrigin = seed.waitTxn.CreatedOn, seed.holderOrigin
	v.waiterLen = uint8(copy(v.waiter[:], a))
	v.holderLen = uint8(copy(v.holder[:], b))
	return &v
}

// Matching is only a scheduling hint. Both waits must still be proved on
// this service at their original generations before selecting a victim.
func (d *detector) takeTerminal(waiter pb.WaitTxn, holder []byte, holderOrigin string) *terminalWait {
	v := d.terminal.Load()
	if v == nil {
		return nil
	}
	if !time.Now().Before(v.until) {
		d.terminal.CompareAndSwap(v, nil)
		return nil
	}
	if v.holderOrigin != waiter.CreatedOn || v.waiterOrigin != holderOrigin ||
		!bytes.Equal(v.holder[:v.holderLen], waiter.TxnID) ||
		!bytes.Equal(v.waiter[:v.waiterLen], holder) || !d.terminal.CompareAndSwap(v, nil) {
		return nil
	}
	return v
}

const maxChainEdges = 8

type waitEdgeReader interface {
	GetServiceID() string
	rowBlocker(*localLockTable, []byte, *[]byte, uint64) (pb.WaitTxn, bool)
	readWaitEdge(context.Context, pb.GetWaitEdgeRequest) pb.GetWaitEdgeResponse
}

type waitChain struct {
	service   waitEdgeReader
	seed      deadlockTxn
	remaining int
}

func sameTxn(a, b pb.WaitTxn) bool {
	return a.CreatedOn == b.CreatedOn && bytes.Equal(a.TxnID, b.TxnID)
}

// Check the generation at the original table even when the client has
// already returned. No detector task owns a reference to a pooled waiter.
func (p *waitChain) live(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	seed := &p.seed
	holder, ok := p.service.rowBlocker(seed.table, seed.row, seed.waitKey, seed.waitTxn.WaitGeneration)
	return ok && holder.CreatedOn == seed.holderOrigin && bytes.Equal(holder.TxnID, seed.holdTxnID)
}

func (p *waitChain) read(ctx context.Context, txn pb.WaitTxn, target string, ownerOnly bool) pb.GetWaitEdgeResponse {
	if target == "" || !p.live(ctx) {
		return pb.GetWaitEdgeResponse{}
	}
	if target != p.service.GetServiceID() {
		if p.remaining == 0 {
			return pb.GetWaitEdgeResponse{}
		}
		p.remaining--
	}
	r := p.service.readWaitEdge(ctx, pb.GetWaitEdgeRequest{Txn: txn, ServiceID: target, OwnerOnly: ownerOnly})
	if ctx.Err() != nil {
		return pb.GetWaitEdgeResponse{}
	}
	switch r.State {
	case pb.WaitEdgeState_Terminal:
		if !ownerOnly {
			return r
		}
	case pb.WaitEdgeState_Owner:
		if !ownerOnly && r.Owner != "" && r.Owner != target {
			return r
		}
	case pb.WaitEdgeState_Edge:
		if sameTxn(r.Waiter, txn) && r.Waiter.WaiterAddress == target && r.Waiter.WaitGeneration != 0 &&
			(txn.WaitGeneration == 0 || r.Waiter.WaitGeneration == txn.WaitGeneration) &&
			len(r.Holder.TxnID) != 0 && r.Holder.CreatedOn != "" && !bytes.Equal(r.Holder.TxnID, txn.TxnID) {
			return r
		}
	}
	return pb.GetWaitEdgeResponse{}
}

// A -> B means A waits for B. Every element stores the location and
// generation of its own outgoing wait, including the eventual victim.
func (d *detector) checkWaitChain(parent context.Context, seed deadlockTxn) (*lockNode, bool) {
	p := waitChain{service: d.edgeService, seed: seed, remaining: 16}
	limit := maxChainEdges
	until := seed.earlyUntil
	if until.IsZero() {
		until = time.Now().Add(deadlockCheckBatchDelay)
	} else {
		// One origin, one possible owner, and one owner revalidation.
		limit, p.remaining = 2, 3
	}
	ctx, cancel := context.WithDeadlineCause(parent, until, context.DeadlineExceeded)
	defer cancel()
	var path [maxChainEdges]pb.WaitTxn
	path[0] = seed.waitTxn
	path[0].WaiterAddress = seed.table.bind.ServiceID
	next := pb.WaitTxn{TxnID: seed.holdTxnID, CreatedOn: seed.holderOrigin, WaitGeneration: seed.reverseGeneration}
	if seed.reverseGeneration != 0 {
		limit, p.remaining = 2, 0
	}
	for n := 1; n < limit; n++ {
		target := next.CreatedOn
		if seed.reverseGeneration != 0 {
			target = p.service.GetServiceID()
		}
		r := p.read(ctx, next, target, seed.reverseGeneration != 0)
		if r.State == pb.WaitEdgeState_Terminal {
			return nil, true
		}
		// A previous abort is not proof of rollback. Only the origin may
		// confirm that the victim has no outgoing waits left.
		if _, ignored := d.ignoreTxns.Load(string(next.TxnID)); ignored {
			return nil, false
		}
		if r.State == pb.WaitEdgeState_Owner {
			r = p.read(ctx, next, r.Owner, true)
		}
		if r.State != pb.WaitEdgeState_Edge {
			return nil, false
		}
		path[n], next = r.Waiter, r.Holder
		for start := 0; start < n; start++ {
			if sameTxn(path[start], next) {
				if !p.confirm(ctx, path[:n+1], start) {
					return nil, false
				}
				// Normalize to the reverse graph's holder <= waiter convention.
				cycle := newLockNode(path[start])
				for i := n; i >= start; i-- {
					cycle = cycle.addChild(path[i])
				}
				return cycle, true
			}
		}
	}
	return nil, false
}

// Check the closing edge last. Re-reading only the transaction's current
// location could accidentally validate a requeue against a different row.
func (p *waitChain) confirm(ctx context.Context, path []pb.WaitTxn, start int) bool {
	for i := max(start, 1); i < len(path); i++ {
		want := path[i]
		r := p.read(ctx, want, want.WaiterAddress, true)
		next := i + 1
		if next == len(path) {
			next = start
		}
		if r.State != pb.WaitEdgeState_Edge || !sameTxn(r.Holder, path[next]) {
			return false
		}
	}
	return p.live(ctx)
}
