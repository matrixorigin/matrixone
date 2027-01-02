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

package logtail

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

var tableOwnerSchemaTypes = []types.Type{
	types.New(types.T_uint64, 0, 0),
	types.New(types.T_uint64, 0, 0),
	types.New(types.T_uint64, 0, 0),
}

// The owner block is keyed by physical ID, independent of account row order.
func (sm *SnapshotMeta) writeTableOwners(writer *objectio.ObjectWriter) error {
	owners := batch.NewWithTypes(tableOwnerSchemaTypes, engine.DebugAllocator)
	defer owners.Clean(engine.DebugAllocator)
	if err := sm.appendTableOwners(owners); err != nil {
		return err
	}
	owners.SetRowCount(owners.Vecs[0].Length())
	_, _, err := writer.WriteSubBlock(owners, objectio.ConvertToSchemaType(tableOwnerSchema))
	return err
}

func (sm *SnapshotMeta) appendTableOwners(owners *batch.Batch) error {
	sm.RLock()
	defer sm.RUnlock()
	for id, table := range sm.tableIDIndex {
		owner := table.owner
		if owner.logicalID == id {
			owner.logicalID = 0
		}
		if owner == (pitrOwnership{}) {
			continue
		}
		for i, value := range [...]uint64{id, owner.parentID, owner.logicalID} {
			if err := vector.AppendFixed(owners.Vecs[i], value, false, engine.DebugAllocator); err != nil {
				return err
			}
		}
	}
	return nil
}

// ReadTableInfo has already built the physical ID index. Each entry starts
// without an owner, so the index also detects duplicate links during replay.
func (sm *SnapshotMeta) restoreTableOwners(ctx context.Context, reader *ioutil.BlockReader) (err error) {
	batches, release, err := reader.LoadSubColumns(
		ctx,
		[]uint16{0, 1, 2},
		tableOwnerSchemaTypes,
		tableOwnerSchema,
		engine.DebugAllocator,
	)
	if release != nil {
		defer release()
	}
	for _, bat := range batches {
		if bat != nil {
			defer bat.Clean(engine.DebugAllocator)
		}
	}
	if err != nil {
		return err
	}
	if len(batches) != 1 || batches[0] == nil {
		return moerr.NewInternalError(ctx, "incomplete GC table ownership")
	}
	ownerBatch := batches[0]
	if len(ownerBatch.Vecs) != len(tableOwnerSchemaTypes) {
		return moerr.NewInternalError(ctx, "incomplete GC table ownership columns")
	}
	for i, vec := range ownerBatch.Vecs {
		if vec == nil || vec.GetType().Oid != types.T_uint64 || vec.Length() != ownerBatch.RowCount() || vec.HasNull() {
			return moerr.NewInternalErrorf(ctx, "invalid GC table ownership column %d", i)
		}
	}
	ids, parents, logical := ownerBatch.Vecs[0], ownerBatch.Vecs[1], ownerBatch.Vecs[2]
	sm.Lock()
	defer sm.Unlock()
	// The decoded ID column doubles as an undo list. A failed restore can
	// retry against the same account index without a second map of all IDs.
	applied := 0
	defer func() {
		if err != nil {
			for i := range applied {
				sm.tableIDIndex[vector.GetFixedAtNoTypeCheck[uint64](ids, i)].owner = pitrOwnership{}
			}
		}
	}()
	for i := range ownerBatch.RowCount() {
		id := vector.GetFixedAtNoTypeCheck[uint64](ids, i)
		owner := pitrOwnership{
			parentID:  vector.GetFixedAtNoTypeCheck[uint64](parents, i),
			logicalID: vector.GetFixedAtNoTypeCheck[uint64](logical, i),
		}
		if id == 0 || owner == (pitrOwnership{}) {
			return moerr.NewInternalErrorf(ctx, "invalid GC ownership for table %d", id)
		}
		table := sm.tableIDIndex[id]
		if table == nil {
			return moerr.NewInternalErrorf(ctx, "missing GC table ownership target %d", id)
		}
		if table.owner != (pitrOwnership{}) {
			return moerr.NewInternalErrorf(ctx, "duplicate GC ownership for table %d", id)
		}
		table.owner = owner
		applied++
	}
	return context.Cause(ctx)
}
