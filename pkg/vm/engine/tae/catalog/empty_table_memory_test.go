// Copyright 2026 Matrix Origin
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
	"sync"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/stretchr/testify/require"
)

func requireEmptyObjectListTrees(t *testing.T) {
	t.Helper()
	require.Zero(t, emptyObjectListTrees.all.Len())
	require.Zero(t, emptyObjectListTrees.visible.Len())
	for _, group := range emptyObjectListTrees.groups {
		require.Zero(t, group.Len())
	}
}

func TestEmptyObjectListsShareTrees(t *testing.T) {
	a, b := NewObjectList(false), NewObjectList(true)
	require.Same(t, a.loadTrees(), b.loadTrees())

	// Operations that find nothing must accept the nil maps.
	entry := makeObjectListOrderTestEntry(1, ObjectListGroupAppendableCreate, 1)
	require.Nil(t, b.GetLastestNode(entry.ID()))
	require.NoError(t, b.DeleteAllEntries(entry.ID()))
	b.MarkRestartSealedPrefix(types.BuildTS(5, 0))
	b.WaitUntilCommitted(types.BuildTS(5, 0))
	b.rebuildCommitBookmarks()

	a.Set(entry)
	require.Equal(t, 1, a.loadTrees().all.Len())
	require.Equal(t, 1, a.loadTrees().visible.Len())
	require.Equal(t, 1, a.loadTrees().group(ObjectListGroupAppendableCreate).Len())
	require.Same(t, entry, a.GetLastestNode(entry.ID()))
	require.Zero(t, b.loadTrees().all.Len())
	requireEmptyObjectListTrees(t)

	// A snapshot taken before a write does not see it.
	before := a.loadTrees()
	a.Set(makeObjectListOrderTestEntry(2, ObjectListGroupNonAppendableCreate, 2))
	require.Equal(t, 1, before.all.Len())
	require.Equal(t, 2, a.loadTrees().all.Len())

	require.NoError(t, a.DeleteAllEntries(entry.ID()))
	require.Equal(t, 1, a.loadTrees().all.Len())
	requireEmptyObjectListTrees(t)
}

// An open iterator over an empty list must not block the first write to
// another list, although both start from the same trees.
func TestEmptyObjectListIteratorDoesNotBlockWriters(t *testing.T) {
	it := NewObjectList(false).loadTree().Iter()
	defer it.Release()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			list := NewObjectList(i%2 == 0)
			entry := makeObjectListOrderTestEntry(byte(i+1), ObjectListGroupAppendableCreate, 1)
			entry.IsTombstone = i%2 == 0
			list.WaitUntilCommitted(types.BuildTS(5, 0))
			list.Set(entry)
			if list.loadTree().Len() != 1 {
				t.Errorf("list %d has %d entries", i, list.loadTree().Len())
			}
		})
	}
	wg.Wait()
	requireEmptyObjectListTrees(t)
}

func TestTombstoneSchemaIsShared(t *testing.T) {
	a, b := MockSchema(3, 0), MockSchema(5, 0)
	require.Same(t, GetTombstoneSchema(a), GetTombstoneSchema(b))

	limits := MockSchema(3, 0)
	limits.Extra.BlockMaxRows++
	require.NotSame(t, GetTombstoneSchema(a), GetTombstoneSchema(limits))
	require.Equal(t, limits.Extra.BlockMaxRows, GetTombstoneSchema(limits).Extra.BlockMaxRows)

	other := MockSchemaAll(14, 12)
	require.NotEqual(t, a.GetPrimaryKey().Type, other.GetPrimaryKey().Type)
	require.NotSame(t, GetTombstoneSchema(a), GetTombstoneSchema(other))
	require.Equal(t, other.GetPrimaryKey().Type, GetTombstoneSchema(other).ColDefs[1].Type)
}
