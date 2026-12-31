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
	"slices"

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

type tableOwnerLink struct {
	tid   uint64
	owner pitrOwnership
}

// writeTableOwners stores links for rows that survive ReadTableInfo. Live
// ordinary tables are rediscovered from mo_tables after restart.
func (sm *SnapshotMeta) writeTableOwners(writer *objectio.ObjectWriter) error {
	sm.RLock()
	links := make([]tableOwnerLink, 0)
	for id, table := range sm.tableIDIndex {
		if table == nil || (table.deleteAt.IsEmpty() && !sm.isSpecialLocked(id)) {
			continue
		}
		owner := table.owner
		if owner.logicalID == id {
			owner.logicalID = 0
		}
		if owner != (pitrOwnership{}) {
			links = append(links, tableOwnerLink{tid: id, owner: owner})
		}
	}
	sm.RUnlock()
	slices.SortFunc(links, func(a, b tableOwnerLink) int {
		if a.tid < b.tid {
			return -1
		}
		if a.tid > b.tid {
			return 1
		}
		return 0
	})

	owners := batch.NewWithSize(len(tableOwnerSchemaTypes))
	defer owners.Clean(engine.DebugAllocator)
	for i, typ := range tableOwnerSchemaTypes {
		owners.Vecs[i] = vector.NewVec(typ, engine.DebugAllocator)
		if err := owners.Vecs[i].PreExtend(len(links), engine.DebugAllocator); err != nil {
			return err
		}
	}
	for _, link := range links {
		for i, value := range [...]uint64{link.tid, link.owner.parentID, link.owner.logicalID} {
			if err := vector.AppendFixed[uint64](owners.Vecs[i], value, false, engine.DebugAllocator); err != nil {
				return err
			}
		}
	}
	owners.SetRowCount(len(links))
	_, _, err := writer.WriteSubBlock(owners, objectio.ConvertToSchemaType(tableOwnerSchema))
	return err
}

func readTableOwners(ctx context.Context, reader *ioutil.BlockReader) (map[uint64]pitrOwnership, error) {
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
	if err != nil {
		return nil, err
	}
	if len(batches) != 1 || batches[0] == nil {
		return nil, moerr.NewInternalError(ctx, "incomplete GC table ownership")
	}
	ownerBatch := batches[0]
	defer ownerBatch.Clean(engine.DebugAllocator)
	if len(ownerBatch.Vecs) != len(tableOwnerSchemaTypes) {
		return nil, moerr.NewInternalError(ctx, "incomplete GC table ownership columns")
	}
	for i, vec := range ownerBatch.Vecs {
		if vec == nil || vec.GetType().Oid != types.T_uint64 || vec.Length() != ownerBatch.RowCount() || vec.HasNull() {
			return nil, moerr.NewInternalErrorf(ctx, "invalid GC table ownership column %d", i)
		}
	}
	ids := vector.MustFixedColWithTypeCheck[uint64](ownerBatch.Vecs[0])
	parents := vector.MustFixedColWithTypeCheck[uint64](ownerBatch.Vecs[1])
	logical := vector.MustFixedColWithTypeCheck[uint64](ownerBatch.Vecs[2])
	owners := make(map[uint64]pitrOwnership, len(ids))
	for i, id := range ids {
		owner := pitrOwnership{parentID: parents[i], logicalID: logical[i]}
		if id == 0 || owner == (pitrOwnership{}) {
			return nil, moerr.NewInternalErrorf(ctx, "invalid GC ownership for table %d", id)
		}
		if _, duplicate := owners[id]; duplicate {
			return nil, moerr.NewInternalErrorf(ctx, "duplicate GC ownership for table %d", id)
		}
		owners[id] = owner
	}
	return owners, context.Cause(ctx)
}
