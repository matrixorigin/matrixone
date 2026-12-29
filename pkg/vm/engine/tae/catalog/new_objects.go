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
	"slices"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

// newAppendableObjects remembers which tables got an appendable object, and when.
//
// Such an object is not part of a transaction, so the logtail does not have its
// creation. It has only the transactions that append to the object, and they have
// later timestamps. A checkpoint can end between the two.
type newAppendableObjects struct {
	sync.Mutex
	created []newAppendableObject // ordered by time
}

type newAppendableObject struct {
	at        types.TS
	db, table uint64
}

func compareCreation(object newAppendableObject, ts types.TS) int { return object.at.Compare(&ts) }

// AddNewAppendableObject must be called in the order of the timestamps, before
// a later timestamp is given to anyone.
func (catalog *Catalog) AddNewAppendableObject(table *TableEntry, ts types.TS) {
	objects := &catalog.newObjects
	objects.Lock()
	defer objects.Unlock()
	objects.created = append(objects.created, newAppendableObject{at: ts, db: table.GetDB().ID, table: table.ID})
}

// TablesWithNewAppendableObjects returns the tables with an appendable object that
// was created from from to to, both included.
func (catalog *Catalog) TablesWithNewAppendableObjects(from, to types.TS) *model.Tree {
	tree := model.NewTree()
	objects := &catalog.newObjects
	objects.Lock()
	defer objects.Unlock()
	first, _ := slices.BinarySearchFunc(objects.created, from, compareCreation)
	for _, object := range objects.created[first:] {
		if object.at.GT(&to) {
			break
		}
		tree.AddTable(object.db, object.table)
	}
	return tree
}

// ForgetNewAppendableObjects removes the objects that were created up to ts. The
// checkpoints must have them.
func (catalog *Catalog) ForgetNewAppendableObjects(ts types.TS) {
	objects := &catalog.newObjects
	objects.Lock()
	defer objects.Unlock()
	n, _ := slices.BinarySearchFunc(objects.created, ts.Next(), compareCreation)
	objects.created = slices.Clone(objects.created[n:])
}
