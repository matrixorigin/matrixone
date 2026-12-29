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

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

type catalogObjectMask struct {
	count  uint32
	blocks map[uint16]objectio.Bitmap
}

type catalogMasks map[objectio.ObjectId]catalogObjectMask

// Limit mask payload to one read budget, or one oversized object. The
// callback drains its readers before the group's bitmaps are released.
func withCatalogMasks(
	ctx context.Context, fs fileservice.FileService, end types.TS,
	objects []*objectInfo, tombstones []objectio.ObjectStats,
	consume func([]*objectInfo, catalogMasks) error,
) error {
	if len(tombstones) == 0 {
		return consume(objects, nil)
	}
	const maxBlocks = catalogReadBudget * 8 / objectio.BlockMaxRows
	for len(objects) > 0 {
		n, blocks := 0, 0
		masks := make(catalogMasks)
		for _, obj := range objects {
			if obj.deleteAt.IsEmpty() {
				count := int(obj.stats.BlkCnt())
				if n > 0 && blocks+count > maxBlocks {
					break
				}
				masks[*obj.stats.ObjectName().ObjectId()] = catalogObjectMask{count: obj.stats.BlkCnt()}
				blocks += count
			}
			n++
		}
		err := masks.load(ctx, fs, end, tombstones)
		if err == nil {
			err = consume(objects[:n], masks)
		}
		for _, group := range masks {
			for _, mask := range group.blocks {
				mask.Release()
			}
		}
		if err != nil {
			return err
		}
		objects = objects[n:]
	}
	return nil
}

func (m catalogMasks) load(ctx context.Context, fs fileservice.FileService, end types.TS, tombstones []objectio.ObjectStats) error {
	if len(m) == 0 {
		return nil
	}
	ctx = objectio.WithoutColumnReadSpec(ctx)
	for _, stats := range tombstones {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !stats.ZMIsEmpty() && !m.overlaps(stats.SortKeyZoneMap()) {
			continue
		}
		if stats.BlkCnt() == 0 || stats.BlkCnt() > 1<<16 {
			return moerr.NewInternalError(ctx, "invalid catalog tombstone block count")
		}
		for i := range stats.BlkCnt() {
			loc := stats.ObjectLocation()
			loc.SetID(uint16(i))
			b, _, layout, err := ioutil.LoadOneBlockWithSpecialLayout(ctx, fs, loc, objectio.SchemaData)
			if err != nil {
				return err
			}
			err = m.addBlock(ctx, b, layout, stats.GetCNCreated(), end)
			b.Clean(engine.DebugAllocator)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// A missing or incomplete zone map cannot exclude a delete.
func (m catalogMasks) overlaps(zm objectio.ZoneMap) bool {
	if zm.GetType() != types.T_Rowid || len(zm.GetMinBuf()) != types.RowidSize || len(zm.GetMaxBuf()) != types.RowidSize {
		return true
	}
	for id := range m {
		if zm.RowidPrefixEq(id[:]) {
			return true
		}
	}
	return false
}

func (m catalogMasks) addBlock(
	ctx context.Context, b *batch.Batch, layout objectio.SpecialColumnLayout, cnCreated bool, end types.TS,
) error {
	var visible bitmap.Bitmap
	if !cnCreated {
		defer visible.Free()
		if err := visibleAppendableRows(ctx, b, layout, &end, &visible); err != nil {
			return err
		}
	}
	if len(b.Vecs) == 0 || b.Vecs[0] == nil || b.Vecs[0].GetType().Oid != types.T_Rowid {
		return moerr.NewInternalError(ctx, "invalid catalog tombstone rowids")
	}
	for i, row := range vector.MustFixedColWithTypeCheck[types.Rowid](b.Vecs[0]) {
		if !cnCreated && !visible.Contains(uint64(i)) {
			continue
		}
		id := *row.BorrowObjectID()
		obj, ok := m[id]
		if !ok {
			continue
		}
		if uint32(row.GetBlockOffset()) >= obj.count || row.GetRowOffset() >= objectio.BlockMaxRows {
			return moerr.NewInternalError(ctx, "invalid catalog tombstone offset")
		}
		if obj.blocks == nil {
			obj.blocks = make(map[uint16]objectio.Bitmap)
			m[id] = obj
		}
		block := row.GetBlockOffset()
		mask, ok := obj.blocks[block]
		if !ok {
			mask = objectio.GetNoReuseBitmap()
			obj.blocks[block] = mask
		}
		mask.Add(uint64(row.GetRowOffset()))
	}
	return nil
}
