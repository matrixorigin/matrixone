// Copyright 2027 Matrix Origin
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

package logtailreplay

import (
	"github.com/tidwall/btree"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
)

// A partitionIndex belongs to one partition state. Its zero value is empty.
// Only the first insertion allocates a tree. Published states stay read-only.
type partitionIndex[T any] struct {
	tree *btree.BTreeG[T]
}

func (idx partitionIndex[T]) Len() int {
	if idx.tree == nil {
		return 0
	}
	return idx.tree.Len()
}

func (idx partitionIndex[T]) Get(key T) (item T, ok bool) {
	if idx.tree != nil {
		item, ok = idx.tree.Get(key)
	}
	return
}

func (idx *partitionIndex[T]) writable(less func(T, T) bool) *btree.BTreeG[T] {
	if idx.tree == nil {
		idx.tree = btree.NewBTreeGOptions(less, btree.Options{Degree: 32, NoLocks: true})
	}
	return idx.tree
}

func (idx *partitionIndex[T]) Delete(key T) {
	if idx.tree != nil {
		idx.tree.Delete(key)
		if idx.tree.Len() == 0 {
			idx.tree = nil
		}
	}
}

func (idx partitionIndex[T]) Iter() btree.IterG[T] {
	if idx.tree == nil {
		return btree.IterG[T]{}
	}
	return idx.tree.Iter()
}

func (idx partitionIndex[T]) Scan(visit func(T) bool) {
	if idx.tree != nil {
		idx.tree.Scan(visit)
	}
}

func (idx partitionIndex[T]) Reverse(visit func(T) bool) {
	if idx.tree != nil {
		idx.tree.Reverse(visit)
	}
}

// fork gives a private state its own writable view of a populated tree.
func (idx *partitionIndex[T]) fork() {
	if idx.tree != nil {
		idx.tree = idx.tree.IsoCopy()
	}
}

// snapshotIter forks a local copy so the caller can delete from the original index.
func (idx partitionIndex[T]) snapshotIter() btree.IterG[T] {
	idx.fork()
	return idx.Iter()
}

// Bind the ordering to the index type instead of storing seven comparator
// functions in every partition state.
type rowIndex struct{ partitionIndex[*RowEntry] }
type primaryKeyIndex struct {
	partitionIndex[*PrimaryIndexEntry]
}
type objectNameIndex struct {
	partitionIndex[objectio.ObjectEntry]
}
type objectTimeIndex struct {
	partitionIndex[ObjectIndexByTSEntry]
}
type tombstoneTimeIndex struct {
	partitionIndex[objectio.ObjectEntry]
}

func (idx *rowIndex) forWrite() *btree.BTreeG[*RowEntry] {
	return idx.writable((*RowEntry).Less)
}

func (idx *primaryKeyIndex) forWrite() *btree.BTreeG[*PrimaryIndexEntry] {
	return idx.writable((*PrimaryIndexEntry).Less)
}

func (idx *rowIndex) Set(item *RowEntry) {
	idx.forWrite().Set(item)
}

func (idx *primaryKeyIndex) Set(item *PrimaryIndexEntry) {
	idx.forWrite().Set(item)
}

func (idx *objectNameIndex) Set(item objectio.ObjectEntry) {
	idx.writable(objectio.ObjectEntry.ObjectNameIndexLess).Set(item)
}

func (idx *objectTimeIndex) Set(item ObjectIndexByTSEntry) {
	idx.writable(ObjectIndexByTSEntry.Less).Set(item)
}

func (idx *tombstoneTimeIndex) Set(item objectio.ObjectEntry) {
	// A deletion moves a live entry to a different key. Keep the tree
	// during this replacement even when it contains only that entry.
	if idx.tree != nil && !item.DeleteTime.IsEmpty() {
		live := item
		live.DeleteTime = types.TS{}
		idx.tree.Delete(live)
	}
	idx.writable(objectio.ObjectEntry.ObjectDTSIndexLess).Set(item)
}
