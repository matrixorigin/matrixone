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

package objectio

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/fileservice/fscache"
)

type blockWindowPart struct {
	originSize int64
	data       fscache.Data
	spill      ColumnWindowSpill
}

func (p *blockWindowPart) close() {
	if p.data != nil {
		p.data.Release()
		p.data = nil
	}
	if p.spill != nil {
		_ = p.spill.Close()
		p.spill = nil
	}
}

func (p *blockWindowPart) addCosts(offset int, costs []uint64) error {
	if p.spill != nil {
		return addLegacyColumnWindowCosts(p.spill, p.originSize, offset, costs)
	}
	return addCachedColumnWindowCosts(p.data, offset, costs)
}

func (p *blockWindowPart) materialize(offset, length int, mp *mpool.MPool) (*vector.Vector, error) {
	if p.spill != nil {
		return materializeLegacyColumnWindow(p.spill, p.originSize, offset, length, mp)
	}
	return MaterializeCachedVectorWindow(p.data, offset, length, mp)
}

// ReadOneBlockAllColumnsBudgetedWindow sizes and materializes one extent at a
// time. The admitted prefix only shrinks as columns are added;
// previous output vectors are compacted if a later column narrows it. This
// keeps at most one decoded column or spill file live at a time. One
// oversized row is admitted to make progress.
func ReadOneBlockAllColumnsBudgetedWindow(
	ctx context.Context, meta *ObjectDataMeta, name string, id uint32,
	cols []uint16, offset, candidateRows, maxBytes int,
	policy fileservice.Policy, fs fileservice.FileService, mp *mpool.MPool,
	spillFactory ColumnWindowSpillFactory,
) (*batch.Batch, int, error) {
	if candidateRows <= 0 || maxBytes <= 0 {
		return nil, 0, moerr.NewInvalidInputNoCtx("object block window budget must be positive")
	}
	if mp == nil {
		return nil, 0, moerr.NewInvalidInputNoCtx("nil mpool for object block window")
	}
	block := meta.GetBlockMeta(id)
	if offset < 0 || offset > int(block.GetRows())-candidateRows {
		return nil, 0, moerr.NewInvalidInputNoCtx("object block window is out of range")
	}
	costs := make([]uint64, candidateRows)
	rows := candidateRows
	bat := batch.NewWithSize(len(cols))
	for i, seqnum := range cols {
		if err := ctx.Err(); err != nil {
			bat.Clean(mp)
			return nil, 0, err
		}
		ext := block.ColumnMeta(seqnum).Location()
		vec, newRows, err := readBudgetedColumnWindow(ctx, name, ext, offset,
			costs[:rows], uint64(maxBytes), policy, fs, mp, spillFactory)
		if err != nil {
			bat.Clean(mp)
			return nil, 0, err
		}
		if newRows < rows {
			for j, previous := range bat.Vecs[:i] {
				compact, cloneErr := previous.CloneWindow(0, newRows, mp)
				if cloneErr != nil {
					vec.Free(mp)
					bat.Clean(mp)
					return nil, 0, cloneErr
				}
				previous.Free(mp)
				bat.Vecs[j] = compact
			}
		}
		bat.Vecs[i] = vec
		rows = newRows
	}
	bat.SetRowCount(rows)
	return bat, rows, nil
}

// Size and copy a column while its decoded extent is owned by this call.
func readBudgetedColumnWindow(
	ctx context.Context, name string, ext Extent, offset int, costs []uint64,
	budget uint64, policy fileservice.Policy, fs fileservice.FileService, mp *mpool.MPool,
	spillFactory ColumnWindowSpillFactory,
) (*vector.Vector, int, error) {
	column := blockWindowPart{originSize: int64(ext.OriginSize())}
	defer column.close()
	if uint64(ext.OriginSize()) > budget {
		if spillFactory == nil {
			return nil, 0, moerr.NewInternalErrorNoCtx("legacy object column spill is unavailable")
		}
		file, err := spillFactory(ctx)
		if err != nil {
			return nil, 0, err
		}
		if file == nil {
			return nil, 0, moerr.NewInternalErrorNoCtx("legacy object column spill is nil")
		}
		column.spill = file
		if err := streamLegacyColumnToSpill(ctx, name, ext, fs, file); err != nil {
			return nil, 0, err
		}
	} else {
		data, err := readCachedColumnRange(ctx, name, ext, policy, fs)
		if err != nil {
			return nil, 0, err
		}
		column.data = data
	}
	if err := column.addCosts(offset, costs); err != nil {
		return nil, 0, err
	}
	rows := len(costs)
	var used uint64
	for i, cost := range costs {
		if i > 0 && (used >= budget || cost > budget-used) {
			rows = i
			break
		}
		used += cost
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	vec, err := column.materialize(offset, rows, mp)
	return vec, rows, err
}

func readCachedColumnRange(
	ctx context.Context, name string, ext Extent, policy fileservice.Policy,
	fs fileservice.FileService,
) (fscache.Data, error) {
	ioVec := &fileservice.IOVector{
		FilePath: name,
		Entries: []fileservice.IOEntry{{
			Offset: int64(ext.Offset()), Size: int64(ext.Length()),
			CachedDataSize: int64(ext.OriginSize()),
			ToCacheData:    constructorFactory(int64(ext.OriginSize()), ext.Alg()),
		}},
		Policy: policy,
	}
	if err := fs.Read(ctx, ioVec); err != nil {
		ioVec.ReleaseReadResultOnError()
		return nil, err
	}
	data := ioVec.Entries[0].CachedData
	if data == nil {
		ioVec.Release()
		return nil, moerr.NewInternalErrorNoCtx("object column cache data is unavailable")
	}
	// Transfer the cache reference to the materializer and release the I/O lease.
	ioVec.Entries[0].CachedData = nil
	ioVec.Release()
	return data, nil
}

func addCachedColumnWindowCosts(data fscache.Data, offset int, costs []uint64) error {
	var source vector.Vector
	if err := bindCachedVectorForScope(&source, data); err != nil {
		return err
	}
	defer source.Free(nil)
	if offset < 0 || offset > source.Length()-len(costs) {
		return moerr.NewInvalidInputNoCtx("object column window is out of range")
	}
	for i := range costs {
		costs[i] += uint64(source.GetType().TypeSize())
		if source.GetType().IsVarlen() && !source.IsNull(uint64(offset+i)) {
			// Charging every selected value is conservative for shared area
			// references and bounds the compact materialization as well.
			costs[i] += uint64(len(source.GetBytesAt(offset + i)))
		}
	}
	return nil
}
