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

import (
	"cmp"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func dlistValues(l *GenericSortedDList[int], reverse bool) (vals []int) {
	l.Loop(func(n *GenericDLNode[int]) bool {
		vals = append(vals, n.GetPayload())
		return true
	}, reverse)
	return
}

func checkDList(t *testing.T, l *GenericSortedDList[int], want ...int) {
	t.Helper()
	require.Equal(t, len(want), l.Depth())
	require.Equal(t, want, dlistValues(l, false))
	var fromTail, fromIt []int
	for _, v := range dlistValues(l, true) {
		fromTail = append([]int{v}, fromTail...)
	}
	require.Equal(t, want, fromTail)
	var mu sync.RWMutex
	for _, locker := range []*sync.RWMutex{nil, &mu} {
		for _, reverse := range []bool{false, true} {
			fromIt = nil
			for it := NewGenericSortedDListIt(locker, l, reverse); it.Valid(); it.Next() {
				fromIt = append(fromIt, it.Get().GetPayload())
			}
			require.Equal(t, dlistValues(l, reverse), fromIt)
		}
	}
}

func TestSortedDList(t *testing.T) {
	l := NewGenericSortedDList(cmp.Compare[int])
	require.Nil(t, l.GetHead())
	nodes := make(map[int]*GenericDLNode[int])
	for _, v := range []int{10, 5, 13, 7, 1} {
		nodes[v] = l.Insert(v)
	}
	// The largest is the head.
	checkDList(t, l, 13, 10, 7, 5, 1)
	require.Equal(t, 13, l.GetHead().GetPayload())

	l.Delete(nodes[7]) // middle
	checkDList(t, l, 13, 10, 5, 1)
	l.Delete(nodes[13]) // head
	checkDList(t, l, 10, 5, 1)
	l.Delete(nodes[1]) // tail
	checkDList(t, l, 10, 5)

	var first []int
	l.Loop(func(n *GenericDLNode[int]) bool {
		first = append(first, n.GetPayload())
		return false
	}, false)
	require.Equal(t, []int{10}, first)

	l.Delete(nodes[10])
	l.Delete(nodes[5]) // the only node
	checkDList(t, l)
	l.Insert(3)
	checkDList(t, l, 3)
}

type slNode struct {
	SSLLNode
	id int
}

func TestSSLL(t *testing.T) {
	head := NewSSLLNode()
	ids := func() (ids []int) {
		for n := head.GetNext(); n != nil; n = n.GetNext() {
			ids = append(ids, n.(*slNode).id)
		}
		return
	}
	require.Nil(t, head.ReleaseNextNode())
	one, two := &slNode{id: 1}, &slNode{id: 2}
	head.Insert(one)
	head.Insert(two)
	one.Insert(&slNode{id: 3})
	require.Equal(t, []int{2, 1, 3}, ids())
	require.Equal(t, ISSLLNode(one), two.ReleaseNextNode())
	require.Equal(t, []int{2, 3}, ids())
	two.SetNext(nil)
	require.Equal(t, []int{2}, ids())
}
