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

package catalog

import (
	"fmt"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/linkedlist"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

type nodeList[T any] struct {
	linkedlist.SSLLNode
	getter       func(uint64) *linkedlist.GenericDLNode[T]
	visibilityFn func(*linkedlist.GenericDLNode[T], txnif.TxnReader) (bool, bool, string)
	rwlocker     *sync.RWMutex
	name         string
}

func newNodeList[T any](getter func(uint64) *linkedlist.GenericDLNode[T],
	visibilityFn func(*linkedlist.GenericDLNode[T], txnif.TxnReader) (bool, bool, string),
	rwlocker *sync.RWMutex,
	name string) *nodeList[T] {
	return &nodeList[T]{
		SSLLNode:     *linkedlist.NewSSLLNode(),
		getter:       getter,
		visibilityFn: visibilityFn,
		rwlocker:     rwlocker,
		name:         name,
	}
}

func (n *nodeList[T]) CreateNode(id uint64) *nameNode[T] {
	return n.createOrderedNode(id, 0, nil)
}

// Table bindings use a DB-owned admission ticket; database bindings keep zero.
func (n *nodeList[T]) createOrderedNode(id, order uint64, before func(*nameNode[T])) *nameNode[T] {
	nn := newNameNode(id, n.getter)
	nn.order = order
	n.rwlocker.Lock()
	defer n.rwlocker.Unlock()
	if before != nil {
		before(nn)
	}
	n.Insert(nn)
	return nn
}

func (n *nodeList[T]) DeleteNode(id uint64) (deleted *nameNode[T], empty bool) {
	return n.deleteNode(id, nil, nil)
}

func (n *nodeList[T]) deleteNode(id uint64, exact *nameNode[T], before func(*nameNode[T])) (deleted *nameNode[T], empty bool) {
	n.rwlocker.Lock()
	defer n.rwlocker.Unlock()
	var prev linkedlist.ISSLLNode
	prev = n
	curr := n.GetNext()
	depth := 0
	for curr != nil {
		nid := curr.(*nameNode[T]).id
		if id == nid && (exact == nil || exact == curr) {
			if before != nil {
				before(curr.(*nameNode[T]))
			}
			prev.ReleaseNextNode()
			deleted = curr.(*nameNode[T])
			next := curr.GetNext()
			if next == nil && depth == 0 {
				empty = true
			}
			if before != nil || exact != nil {
				deleted.SetNext(nil)
			}
			break
		}
		prev = curr
		curr = curr.GetNext()
		depth++
	}
	return
}

// Restore the original identity behind any newer admission, even if other
// tables detached their bindings and their rollback callbacks run out of order.
func (n *nodeList[T]) restoreNode(nn *nameNode[T]) error {
	n.rwlocker.Lock()
	defer n.rwlocker.Unlock()
	var prev linkedlist.ISSLLNode = n
	for curr := n.GetNext(); curr != nil; curr = curr.GetNext() {
		binding := curr.(*nameNode[T])
		if binding == nn {
			return nil
		}
		if binding.id == nn.id {
			return moerr.NewInternalErrorNoCtx("duplicate table binding during rename undo")
		}
		if binding.order > nn.order {
			prev = curr
		}
	}
	prev.Insert(nn)
	return nil
}

func (n *nodeList[T]) ForEachNodes(fn func(*nameNode[T]) bool) {
	n.rwlocker.RLock()
	defer n.rwlocker.RUnlock()
	n.ForEachNodesLocked(fn)
}

func (n *nodeList[T]) ForEachNodesLocked(fn func(*nameNode[T]) bool) {
	curr := n.GetNext()
	for curr != nil {
		nn := curr.(*nameNode[T])
		if ok := fn(nn); !ok {
			break
		}
		curr = curr.GetNext()
	}
}

func (n *nodeList[T]) LengthLocked() int {
	length := 0
	fn := func(*nameNode[T]) bool {
		length++
		return true
	}
	n.ForEachNodesLocked(fn)
	return length
}

func (n *nodeList[T]) Length() int {
	n.rwlocker.RLock()
	defer n.rwlocker.RUnlock()
	return n.LengthLocked()
}

func (n *nodeList[T]) GetNode() *linkedlist.GenericDLNode[T] {
	n.rwlocker.RLock()
	defer n.rwlocker.RUnlock()
	return n.GetNext().(*nameNode[T]).GetNode()
}

//	Create                  Deleted
//	  |                        |
//
// --+------+-+------------+--+------+-+--+-------+--+----->
//
//	|      | |            |  |      | |  |       |  |
//	|      +-|------Txn2--|--+      | |  +--Txn5-|--+
//	+--Txn1--+            +----Txn3-|-+          |
//	                                +----Txn4----+
//
// 1. Txn1 start and create a table "tb1"
// 2. Txn2 start and cannot find "tb1".
// 3. Txn1 commit
// 4. Txn3 start and drop table "tb1"
// 6. Txn4 start and can find "tb1"
// 7. Txn3 commit
// 8. Txn4 can still find "tb1"
// 9. Txn5 start and cannot find "tb1"
func (n *nodeList[T]) TxnGetNodeLocked(txn txnif.TxnReader, targetName string) (
	tn *linkedlist.GenericDLNode[T], err error) {
	fn := func(nn *nameNode[T]) bool {
		dlNode := nn.GetNode()
		visible, dropped, visibleName := n.visibilityFn(dlNode, txn)
		if !visible {
			// the txn is ancient, it is needed to check older history
			return true
		}
		if dropped {
			return true
		}
		if targetName != visibleName {
			return true
		}
		tn = dlNode
		return false
	}
	n.ForEachNodes(fn)
	if tn == nil {
		err = moerr.GetOkExpectedEOB()
	}
	return
}

func (n *nodeList[T]) PString(level model.PPLevel) string {
	curr := n.GetNext()
	if curr == nil {
		return fmt.Sprintf("TableNode[\"%s\"](Len=0)", n.name)
	}
	node := curr.(*nameNode[T])
	s := fmt.Sprintf("TableNode[\"%s\"](Len=%d)->[%d", n.name, n.Length(), node.id)
	if level == model.PPL0 {
		s = fmt.Sprintf("%s]", s)
		return s
	}

	curr = curr.GetNext()
	for curr != nil {
		node := curr.(*nameNode[T])
		s = fmt.Sprintf("%s->%d", s, node.id)
		curr = curr.GetNext()
	}
	s = fmt.Sprintf("%s]", s)
	return s
}

type nameNode[T any] struct {
	linkedlist.SSLLNode
	getter func(uint64) *linkedlist.GenericDLNode[T]
	id     uint64
	order  uint64 // runtime admission order; never serialized
}

func newNameNode[T any](id uint64,
	getter func(uint64) *linkedlist.GenericDLNode[T]) *nameNode[T] {
	return &nameNode[T]{
		SSLLNode: *linkedlist.NewSSLLNode(),
		getter:   getter,
		id:       id,
	}
}

func (n *nameNode[T]) GetNode() *linkedlist.GenericDLNode[T] {
	if n == nil {
		return nil
	}
	return n.getter(n.id)
}
