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

package tables

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index/indexwrapper"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/model"
)

func PreparePhyAddrData(
	id *objectio.Blockid, startRow, length uint32, pool *vector.VectorPool,
) (col *vector.Vector, err error) {
	col = pool.GetVector(&objectio.RowidType)
	vec := col
	m := col.MPool()
	if err = objectio.ConstructRowidColumnTo(
		vec, id, startRow, length, m,
	); err != nil {
		vector.ReleaseVector(col)
		col = nil
	}
	return
}

func LoadPersistedColumnData(
	ctx context.Context,
	schema *catalog.Schema,
	rt *dbutils.Runtime,
	id *model.ID,
	colIdxs []int,
	location objectio.Location,
	mp *mpool.MPool,
	tsForAppendable *types.TS,
	needCopy bool,
) ([]*vector.Vector, *nulls.Nulls, func(), error) {
	spec := schema.ColumnReadSpec()
	cols := make([]uint16, 0, len(colIdxs))
	typs := make([]types.Type, 0, len(colIdxs))
	vectors := make([]*vector.Vector, len(colIdxs))
	outputPositions := make([]int, 0, len(colIdxs))
	commitTSIdx := -1
	abortIdx := -1
	var deletes *nulls.Nulls
	for i, colIdx := range colIdxs {
		switch colIdx {
		case objectio.SEQNUM_COMMITTS:
			cols = append(cols, objectio.SEQNUM_COMMITTS)
			typs = append(typs, objectio.TSType)
			outputPositions = append(outputPositions, i)
			commitTSIdx = len(cols) - 1
			continue
		case objectio.SEQNUM_ABORT:
			cols = append(cols, objectio.SEQNUM_ABORT)
			typs = append(typs, types.T_bool.ToType())
			outputPositions = append(outputPositions, i)
			abortIdx = len(cols) - 1
			continue
		}
		def := schema.ColDefs[colIdx]
		if def.IsPhyAddr() {
			vec, err := PreparePhyAddrData(&id.BlockID, 0, location.Rows(), rt.VectorPool.Transient)
			if err != nil {
				for _, existing := range vectors {
					if existing != nil {
						vector.ReleaseVector(existing)
					}
				}
				return nil, deletes, nil, err
			}
			vectors[i] = vec
			continue
		}
		cols = append(cols, def.SeqNum)
		typs = append(typs, def.Type)
		outputPositions = append(outputPositions, i)
	}
	if tsForAppendable != nil {
		if commitTSIdx == -1 {
			cols = append(cols, objectio.SEQNUM_COMMITTS)
			typs = append(typs, types.T_TS.ToType())
			outputPositions = append(outputPositions, -1)
			commitTSIdx = len(cols) - 1
		}
		if abortIdx == -1 {
			cols = append(cols, objectio.SEQNUM_ABORT)
			typs = append(typs, types.T_bool.ToType())
			outputPositions = append(outputPositions, -1)
			abortIdx = len(cols) - 1
		}
	}
	if len(cols) == 0 {
		return vectors, deletes, nil, nil
	}
	var vecs []*vector.Vector
	var release func()
	var err error
	readCtx, policy := objectio.WithColumnReadSpec(ctx, spec), fileservice.GetFileServicePolicy(ctx)
	if !needCopy && isScanBorrow(ctx) {
		vecs, release, err = ioutil.BorrowColumns(readCtx, cols, typs, rt.Fs, location, policy)
	} else {
		vecs, release, err = ioutil.LoadColumns2(readCtx, cols, typs, rt.Fs, location, policy, needCopy, rt.VectorPool.Transient)
	}
	if err != nil {
		for _, vec := range vectors {
			if vec != nil {
				vector.ReleaseVector(vec)
			}
		}
		return nil, deletes, nil, err
	}
	if tsForAppendable != nil {
		commits := vector.MustFixedColNoTypeCheck[types.TS](vecs[commitTSIdx])
		abortVec := vecs[abortIdx]
		var aborts []bool
		if !abortVec.IsConstNull() {
			aborts = vector.MustFixedColNoTypeCheck[bool](abortVec)
		}
		for i := range commits {
			if commits[i].GT(tsForAppendable) || (aborts != nil && aborts[i]) {
				if deletes == nil {
					var err error
					if deletes, err = nulls.NewWithSize(int(location.Rows()), mp); err != nil {
						if release != nil {
							release()
						}
						for _, vec := range vecs {
							vector.ReleaseVector(vec)
						}
						// Vectors made before the load, e.g. row IDs.
						for _, vec := range vectors {
							if vec != nil {
								vector.ReleaseVector(vec)
							}
						}
						return nil, nil, nil, err
					}
				}
				deletes.Add(uint64(i))
			}
		}
	}
	for i, vec := range vecs {
		outputPos := outputPositions[i]
		if outputPos == -1 {
			vector.ReleaseVector(vec)
			continue
		}
		vectors[outputPos] = vec
	}
	return vectors, deletes, release, nil
}

func MakeImmuIndex(
	ctx context.Context,
	meta *catalog.ObjectEntry,
	bf objectio.BloomFilter,
	rt *dbutils.Runtime,
) (idx indexwrapper.ImmutIndex, err error) {
	idx = indexwrapper.NewImmutIndex(
		meta.SortKeyZoneMap(), bf, meta.ObjectLocation(),
	)
	return
}

// appendTombstoneRow appends one tombstone row (rowID, row pkRow of pk,
// commitTS) to a batch made by catalog.NewTombstoneBatchByPKType.
func appendTombstoneRow(
	bat *batch.BatchWithDeletes, rowID types.Rowid, pk *vector.Vector, pkRow int, commitTS types.TS,
) error {
	rowIDs := bat.Vecs[objectio.TombstoneAttr_Rowid_Idx]
	if err := vector.AppendFixed(rowIDs, rowID, false, rowIDs.MPool()); err != nil {
		return err
	}
	pks := bat.Vecs[objectio.TombstoneAttr_PK_Idx]
	if err := pks.UnionOne(pk, int64(pkRow), pks.MPool()); err != nil {
		return err
	}
	commitTSs := bat.Vecs[objectio.TombstoneAttr_NA_CommitTs_Idx]
	return vector.AppendFixed(commitTSs, commitTS, false, commitTSs.MPool())
}
