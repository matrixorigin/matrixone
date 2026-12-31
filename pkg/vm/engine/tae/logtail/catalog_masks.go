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

package logtail

import (
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

// Only live blocks need delete masks. A group owns at most 8 MiB of
// bitmap payload, even if a single object spans more than one group.
const catalogReadBudget = 8 << 20
const catalogMaskBlocks = catalogReadBudget * 8 / objectio.BlockMaxRows

type catalogBlock struct {
	obj  *objectInfo
	id   types.Blockid
	mask bitmap.Bitmap
}

// A short checkpoint count would omit rows. A long one would index
// past the object's block metadata.
func loadCatalogDataMeta(ctx context.Context, fs fileservice.FileService, stats *objectio.ObjectStats) (objectio.ObjectDataMeta, error) {
	loc := stats.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, fs)
	if err != nil {
		return nil, err
	}
	data, ok := meta.DataMeta()
	count := stats.BlkCnt()
	if !ok || count == 0 || data.BlockCount() != count || data.BlockIndex().BlockCount() != count {
		return nil, moerr.NewInternalErrorf(ctx, "invalid mo_tables block index for %s (expected %d blocks)", loc.Name().String(), count)
	}
	return data, nil
}

func (st *specialTableInfo) visitCatalogBlocks(
	ctx context.Context, fs fileservice.FileService, end types.TS,
	visit func(catalogBlock) error,
) error {
	var tombstones []objectio.ObjectStats
	for _, obj := range st.tombstones {
		if obj.deleteAt.IsEmpty() {
			tombstones = append(tombstones, obj.stats)
		}
	}
	var group []catalogBlock
	flush := func() error {
		if len(group) == 0 {
			return nil
		}
		if err := st.loadCatalogMasks(ctx, fs, end, group, tombstones); err != nil {
			return err
		}
		for i := range group {
			if err := visit(group[i]); err != nil {
				return err
			}
		}
		clear(group)
		group = group[:0]
		return nil
	}
	for _, obj := range st.objects {
		if _, err := loadCatalogDataMeta(ctx, fs, &obj.stats); err != nil {
			return err
		}
		for i := range obj.stats.BlkCnt() {
			if err := ctx.Err(); err != nil {
				return err
			}
			block := catalogBlock{obj: obj, id: obj.stats.ConstructBlockId(uint16(i))}
			if len(tombstones) == 0 || !obj.deleteAt.IsEmpty() {
				if err := visit(block); err != nil {
					return err
				}
				continue
			}
			group = append(group, block)
			if len(group) == catalogMaskBlocks {
				if err := flush(); err != nil {
					return err
				}
			}
		}
	}
	return flush()
}

func (st *specialTableInfo) loadCatalogMasks(
	ctx context.Context, fs fileservice.FileService, end types.TS, group []catalogBlock, tombstones []objectio.ObjectStats,
) error {
	slices.SortFunc(group, func(a, b catalogBlock) int { return a.id.Compare(&b.id) })
	masks := make(map[types.Blockid]*bitmap.Bitmap, len(group))
	for i := range group {
		masks[group[i].id] = &group[i].mask
	}
	for _, stats := range tombstones {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !stats.ZMIsEmpty() && !st.catalogMaskOverlaps(group, stats.SortKeyZoneMap()) {
			continue
		}
		if _, err := loadCatalogDataMeta(ctx, fs, &stats); err != nil {
			return err
		}
		for i := range stats.BlkCnt() {
			loc := stats.ObjectLocation()
			loc.SetID(uint16(i))
			b, _, _, err := loadVisibleTombstoneBlock(ctx, fs, loc, end, stats.GetCNCreated())
			if err != nil {
				return err
			}
			err = st.addCatalogDeletes(ctx, masks, b)
			b.Clean(common.DebugAllocator)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// A missing or incomplete zone map cannot rule out any deletes.
func (st *specialTableInfo) catalogMaskOverlaps(group []catalogBlock, zm objectio.ZoneMap) bool {
	if zm.GetType() != types.T_Rowid || len(zm.GetMinBuf()) != types.RowidSize || len(zm.GetMaxBuf()) != types.RowidSize {
		return true
	}
	first := (*types.Rowid)(zm.GetMinBuf()).CloneBlockID()
	i, _ := slices.BinarySearchFunc(group, first, func(b catalogBlock, id types.Blockid) int { return b.id.Compare(&id) })
	// The range can start past the last block of its first object.
	// Read it to check visibility before reporting an invalid delete.
	return (i < len(group) && zm.RowidPrefixEq(group[i].id[:])) || st.invalidCatalogBlock(first)
}

func (st *specialTableInfo) invalidCatalogBlock(id types.Blockid) bool {
	obj := st.objects[*id.Object()]
	return obj != nil && uint32(id.Sequence()) >= obj.stats.BlkCnt()
}

func (st *specialTableInfo) addCatalogDeletes(ctx context.Context, masks map[types.Blockid]*bitmap.Bitmap, b *batch.Batch) error {
	if len(b.Vecs) == 0 || b.Vecs[0] == nil || b.Vecs[0].GetType().Oid != types.T_Rowid || b.Vecs[0].HasNull() {
		return moerr.NewInternalError(ctx, "invalid catalog tombstone rowids")
	}
	for _, row := range vector.MustFixedColWithTypeCheck[types.Rowid](b.Vecs[0]) {
		id := row.CloneBlockID()
		mask := masks[id]
		if mask == nil {
			// A valid block from another group will be visited there.
			if st.invalidCatalogBlock(id) {
				return moerr.NewInternalError(ctx, "invalid catalog tombstone block offset")
			}
			continue
		}
		if row.GetRowOffset() >= objectio.BlockMaxRows {
			return moerr.NewInternalError(ctx, "invalid catalog tombstone offset")
		}
		mask.TryExpandWithSize(objectio.BlockMaxRows)
		mask.Add(uint64(row.GetRowOffset()))
	}
	return nil
}
