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

package linkedlist

// ISSLLNode is a node of a singly linked list. A type joins a list by
// embedding SSLLNode. The list does no locking.
type ISSLLNode interface {
	Insert(ISSLLNode)
	GetNext() ISSLLNode
	SetNext(ISSLLNode)
	ReleaseNextNode() ISSLLNode
}

type SSLLNode struct {
	next ISSLLNode
}

func NewSSLLNode() *SSLLNode {
	return new(SSLLNode)
}

func (n *SSLLNode) Insert(nn ISSLLNode) {
	next := n.next
	n.next = nn
	nn.SetNext(next)
}

func (n *SSLLNode) SetNext(next ISSLLNode) {
	n.next = next
}

func (n *SSLLNode) GetNext() ISSLLNode {
	return n.next
}

func (n *SSLLNode) ReleaseNextNode() ISSLLNode {
	if n.next != nil {
		next := n.next.GetNext()
		r := n.next
		n.next = next
		return r
	}
	return nil
}
