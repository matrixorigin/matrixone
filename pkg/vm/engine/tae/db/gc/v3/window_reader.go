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

package gc

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

// Window files have a fixed, five-column layout. Adjacent blocks span much of
// the same object because each column is stored across all blocks. Combine
// their data reads, but never share unpinned data across scans.
type windowReader struct {
	readutil.EmptyReader
	fs      fileservice.FileService
	files   []objectio.ObjectStats
	next    uint32
	pending []*batch.Batch
	mp      *mpool.MPool
}

func (r *windowReader) Close() error {
	for _, b := range r.pending {
		b.Clean(r.mp)
	}
	r.pending = nil
	r.files = nil
	return nil
}

func (r *windowReader) Read(
	ctx context.Context, _ []string, _ *plan.Expr, mp *mpool.MPool, out *batch.Batch,
) (bool, error) {
	out.CleanOnlyData()
	if err := context.Cause(ctx); err != nil {
		r.Close()
		return false, err
	}
	if len(r.pending) == 0 {
		if len(r.files) == 0 {
			return true, nil
		}
		if err := r.load(ctx, mp); err != nil {
			r.Close()
			return false, err
		}
	}

	// GC sorts and shrinks the caller's reusable output batch in place.
	b := r.pending[0]
	_, err := out.AppendWithCopy(ctx, mp, b)
	b.Clean(r.mp)
	r.pending[0] = nil
	r.pending = r.pending[1:]
	if err != nil {
		r.Close()
	}
	return false, err
}

func (r *windowReader) load(ctx context.Context, mp *mpool.MPool) error {
	file := &r.files[0]
	loc := file.ObjectLocation()
	meta, err := objectio.FastLoadObjectMeta(ctx, &loc, false, r.fs)
	if err != nil {
		return err
	}
	data, ok := meta.DataMeta()
	if !ok || data.BlockCount() != file.BlkCnt() || data.BlockHeader().StartID() != 0 || r.next >= file.BlkCnt() {
		return moerr.NewInternalError(ctx, "inconsistent GC window block count")
	}

	var ids [4]uint16
	group, err := windowReadGroup(ctx, data, r.next, ids[:0])
	if err != nil {
		return err
	}
	// SkipAllCache alone does not exclude remote caches. Use the same
	// unpinned read policy as late scans in SimpleMultiObjectsReader.
	const policy = fileservice.SkipAllCache | fileservice.MemoryCacheNoEvict
	r.pending, err = objectio.ReadBlocksAllColumns(ctx, &data, loc.Name().String(),
		group, ObjectTableSeqnums, policy, r.fs, mp)
	if err != nil {
		return err
	}
	r.mp = mp
	r.next += uint32(len(group))
	if r.next == file.BlkCnt() {
		r.files = r.files[1:]
		r.next = 0
	}
	return nil
}

// Limit both the physical request span and decoded bytes. One large block
// still makes progress on its own, as in the single-block reader.
func windowReadGroup(ctx context.Context, data objectio.ObjectDataMeta, first uint32, ids []uint16) ([]uint16, error) {
	const limit = 8 * mpool.MB
	start := int64(math.MaxInt64)
	var end, decoded int64
	for id := first; id < data.BlockCount() && len(ids) < cap(ids); id++ {
		block := data.GetBlockMeta(id)
		for i, col := range ObjectTableSeqnums {
			c := block.MustGetColumn(col)
			if c.DataType() != uint8(ObjectTableTypes[i].Oid) {
				return nil, moerr.NewInternalErrorf(ctx, "unexpected GC window block %d column %d type %d", id, col, c.DataType())
			}
			ext := c.Location()
			start = min(start, int64(ext.Offset()))
			end = max(end, int64(ext.Offset())+int64(ext.Length()))
			decoded += int64(ext.OriginSize())
		}
		if len(ids) > 0 && (decoded > limit || end-start > limit) {
			break
		}
		ids = append(ids, uint16(id))
	}
	return ids, nil
}
