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
	"slices"

	pkgcatalog "github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/iface/txnif"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

type scanNoCopyKey struct{}

// WithScanNoCopy signals the scan chain to use zero-copy mode (needCopy=false).
// Vectors will wrap fileservice buffers directly; the caller must hold the
// returned DataRelease on the batch until the data is fully consumed.
func WithScanNoCopy(ctx context.Context) context.Context {
	return context.WithValue(ctx, scanNoCopyKey{}, true)
}

type scanBorrowKey struct{}

// withScanBorrow is WithScanNoCopy without a copy of the columns of strings
// either. The caller must not change the batch.
func withScanBorrow(ctx context.Context) context.Context {
	return context.WithValue(WithScanNoCopy(ctx), scanBorrowKey{}, true)
}

func isScanBorrow(ctx context.Context) bool {
	v, _ := ctx.Value(scanBorrowKey{}).(bool)
	return v
}

func isScanNoCopy(ctx context.Context) bool {
	v, _ := ctx.Value(scanNoCopyKey{}).(bool)
	return v
}

var _ NodeT = (*persistedNode)(nil)

type persistedNode struct {
	refs.RefHelper
	object *baseObject
}

func newPersistedNode(object *baseObject) *persistedNode {
	node := &persistedNode{
		object: object,
	}
	node.OnZeroCB = node.close
	return node
}

func (node *persistedNode) close() {}

func (node *persistedNode) Rows() (uint32, error) {
	return node.object.meta.Load().GetObjectStats().Rows(), nil
}

func (node *persistedNode) Contains(
	ctx context.Context,
	keys *vector.Vector,
	keysZM index.ZM,
	txn txnif.TxnReader,
	mp *mpool.MPool,
) (err error) {
	panic("should not be called")
}
func (node *persistedNode) GetDuplicatedRows(
	ctx context.Context,
	txn txnif.TxnReader,
	lower, to types.TS,
	keys *vector.Vector,
	keysZM index.ZM,
	rowIDs *vector.Vector,
	mp *mpool.MPool,
) (err error) {
	panic("should not be balled")
}

func (node *persistedNode) GetDataWindow(
	readSchema *catalog.Schema, colIdxes []int, from, to uint32, mp *mpool.MPool,
) (bat *batch.BatchWithDeletes, err error) {
	panic("to be implemented")
}

func (node *persistedNode) IsPersisted() bool { return true }

func (node *persistedNode) Scan(
	ctx context.Context,
	bat **batch.BatchWithDeletes,
	txn txnif.TxnReader,
	readSchema *catalog.Schema,
	blkID uint16,
	colIdxes []int,
	mp *mpool.MPool,
) (err error) {
	id := node.object.meta.Load().AsCommonID()
	id.SetBlockOffset(uint16(blkID))
	location, err := node.object.buildMetalocation(uint16(blkID))
	if err != nil {
		return err
	}
	var tsForAppendable *types.TS
	if node.object.meta.Load().IsAppendable() {
		ts := txn.GetStartTS()
		tsForAppendable = &ts
	}
	vecs, deletes, release, err := LoadPersistedColumnData(
		ctx, readSchema, node.object.rt, id, colIdxes, location, mp, tsForAppendable,
		!isScanNoCopy(ctx),
	)
	if err != nil {
		return err
	}
	// The first block transfers ownership to the batch. Later blocks and
	// failed reads retain ownership until all borrowed columns are consumed.
	defer func() {
		if vecs != nil {
			releaseVectors(vecs)
			deletes.Free()
			if release != nil {
				release()
			}
		}
	}()

	// Resolve missing storage columns before appending or transferring any
	// vectors. A projection need not include rel_id or follow schema order.
	for i, idx := range colIdxes {
		if !vecs[i].IsConstNull() {
			continue
		}
		var replacement *vector.Vector
		switch {
		case idx == objectio.SEQNUM_COMMITTS:
			replacement = node.object.rt.VectorPool.Transient.GetVector(&objectio.TSType)
			if err = vector.AppendMultiFixed(replacement, node.object.meta.Load().GetCreatedAt(), false, vecs[i].Length(), replacement.MPool()); err != nil {
				vector.ReleaseVector(replacement)
				return err
			}
		case id.TableID == pkgcatalog.MO_TABLES_ID && idx == readSchema.GetColIdx(pkgcatalog.SystemRelAttr_LogicalID):
			relID := readSchema.GetColIdx(pkgcatalog.SystemRelAttr_ID)
			if relID < 0 {
				return moerr.NewInternalError(ctx, "mo_tables schema is missing rel_id")
			}
			if pos := slices.Index(colIdxes, relID); pos >= 0 {
				replacement, err = vecs[pos].Dup(mp)
				if err != nil {
					return err
				}
			} else {
				// Only old catalog blocks lacking the logical ID need this extra read.
				// The copied column owns its storage and needs no visibility scan.
				ids, _, _, err := LoadPersistedColumnData(ctx, readSchema, node.object.rt, id, []int{relID}, location, mp, nil, true)
				if err != nil {
					return err
				}
				replacement = ids[0]
			}
		default:
			continue
		}
		vector.ReleaseVector(vecs[i])
		vecs[i] = replacement
	}
	if *bat == nil {
		*bat = batch.NewBatchWithDeletes(0)
		(*bat).Deletes = deletes
		(*bat).SetRelease(release)
		for _, v := range vecs {
			(*bat).AddVector(v)
		}
		deletes = nil
		release = nil
		vecs = nil
		return nil
	}

	dst := *bat
	offset := dst.Length()
	if !deletes.IsEmpty() {
		need := offset + int(deletes.Len())
		if dst.Deletes == nil {
			dst.Deletes, err = nulls.NewWithSize(need, mp)
		} else {
			err = dst.Deletes.GetBitmap().TryExpandWithSize(need)
		}
		if err != nil {
			return err
		}
		deletes.Foreach(func(i uint64) bool {
			dst.Deletes.Add(i + uint64(offset))
			return true
		})
	}
	for i, src := range vecs {
		// A missing column can be constant NULL and borrowed columns are read-only.
		// Materialize that prefix once before extending the destination.
		if prev := dst.Vecs[i]; prev.IsConst() || prev.IsReadOnly() {
			flat := vector.NewVec(*prev.GetType(), mp)
			if err = flat.UnionBatch(prev, 0, prev.Length(), nil, mp); err != nil {
				flat.Free(mp)
				return err
			}
			vector.ReleaseVector(prev)
			dst.Vecs[i] = flat
		}
		if src.Length() > 0 {
			if err = dst.Vecs[i].UnionBatch(src, 0, src.Length(), nil, dst.Vecs[i].MPool()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (node *persistedNode) CollectObjectTombstoneInRange(
	ctx context.Context,
	start, end types.TS,
	objID *types.Objectid,
	bat **batch.BatchWithDeletes,
	mp *mpool.MPool,
	vpool *vector.VectorPool,
) (err error) {
	if !node.object.meta.Load().IsTombstone {
		panic("not support")
	}
	colIdxes := append(
		slices.Clone(objectio.TombstoneColumns_TN_Created),
		objectio.SEQNUM_ABORT,
	)
	readSchema := node.object.meta.Load().GetTable().GetLastestSchema(true)
	var startTS types.TS
	if !node.object.meta.Load().IsAppendable() {
		startTS = node.object.meta.Load().GetCreatedAt()
		if startTS.LT(&start) || startTS.GT(&end) {
			return
		}
	} else {
		createAt := node.object.meta.Load().GetCreatedAt()
		deleteAt := node.object.meta.Load().GetDeleteAt()
		if deleteAt.LT(&start) || createAt.GT(&end) {
			return
		}
	}
	id := node.object.meta.Load().AsCommonID()

	var bf objectio.BloomFilter
	if bf, err = objectio.FastLoadBF(
		ctx,
		node.object.meta.Load().GetLocation(),
		false,
		node.object.rt.Fs,
	); err != nil {
		return
	}
	objLocation := node.object.meta.Load().GetLocation()
	objDataMeta, err := objectio.FastLoadObjectMeta(ctx, &objLocation, false, node.object.GetFs())
	if err != nil {
		return err
	}
	firstBlock := objDataMeta.MustGetMeta(objectio.SchemaData).GetBlockMeta(0)
	persistedByCN := objectio.ResolveSpecialColumnLayout(firstBlock).CommitTS ==
		objectio.InvalidSpecialColumnPosition
	for blkID := 0; blkID < node.object.meta.Load().BlockCnt(); blkID++ {
		buf := bf.GetBloomFilter(uint32(blkID))
		bfIndex := index.NewEmptyBloomFilterWithType(index.HBF)
		if err = index.DecodeBloomFilter(bfIndex, buf); err != nil {
			return
		}
		containes, err := bfIndex.PrefixMayContainsKey(objID[:], index.PrefixFnID_Object, 1)
		if err != nil {
			return err
		}
		if !containes {
			continue
		}
		id.SetBlockOffset(uint16(blkID))
		location, err := node.object.buildMetalocation(uint16(blkID))
		if err != nil {
			return err
		}
		vecs, _, _, err := LoadPersistedColumnData(
			ctx, readSchema, node.object.rt, id, colIdxes, location, mp, nil,
			true,
		)
		if err != nil {
			return err
		}
		var commitTSs []types.TS
		if !persistedByCN {
			commitTSs = vector.MustFixedColWithTypeCheck[types.TS](vecs[2])
			abortVec := vecs[3]
			var aborts []bool
			if !abortVec.IsConstNull() {
				aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
			}
			rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](vecs[0])
			for i := 0; i < len(commitTSs); i++ {
				if aborts != nil && aborts[i] {
					continue
				}
				commitTS := commitTSs[i]
				if commitTS.GE(&start) && commitTS.LE(&end) &&
					types.PrefixCompare(rowIDs[i][:], objID[:]) == 0 { // TODO
					if *bat == nil {
						pkIdx := readSchema.GetColIdx(objectio.TombstoneAttr_PK_Attr)
						pkType := readSchema.ColDefs[pkIdx].GetType()
						*bat = catalog.NewTombstoneBatchByPKType(pkType, mp)
					}
					if err = appendTombstoneRow(*bat, rowIDs[i], vecs[1], i, commitTS); err != nil {
						releaseVectors(vecs)
						return err
					}
				}
			}
		} else {
			rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](vecs[0])
			for i := 0; i < len(rowIDs); i++ {
				if types.PrefixCompare(rowIDs[i][:], objID[:]) == 0 { // TODO
					if *bat == nil {
						pkIdx := readSchema.GetColIdx(objectio.TombstoneAttr_PK_Attr)
						pkType := readSchema.ColDefs[pkIdx].GetType()
						*bat = catalog.NewTombstoneBatchByPKType(pkType, mp)
					}
					if err = appendTombstoneRow(*bat, rowIDs[i], vecs[1], i, startTS); err != nil {
						releaseVectors(vecs)
						return err
					}
				}
			}
		}
		releaseVectors(vecs)
	}
	return
}

func releaseVectors(vecs []*vector.Vector) {
	for _, vec := range vecs {
		vector.ReleaseVector(vec)
	}
}

func (node *persistedNode) FillBlockTombstones(
	ctx context.Context,
	txn txnif.TxnReader,
	blkID *objectio.Blockid,
	deletes **nulls.Nulls,
	deleteStartOffset uint64,
	mp *mpool.MPool) error {
	startTS := txn.GetStartTS()
	if !node.object.meta.Load().IsAppendable() {
		node.object.RLock()
		createAt := node.object.meta.Load().GetCreatedAt()
		node.object.RUnlock()
		if createAt.GT(&startTS) {
			return nil
		}
	}
	id := node.object.meta.Load().AsCommonID()
	readSchema := node.object.meta.Load().GetTable().GetLastestSchema(true)
	var bf objectio.BloomFilter
	var err error
	if bf, err = objectio.FastLoadBF(
		ctx,
		node.object.meta.Load().GetLocation(),
		false,
		node.object.rt.Fs,
	); err != nil {
		return err
	}
	colIdxs := []int{0}
	var snapshotTS *types.TS
	if node.object.meta.Load().IsAppendable() {
		colIdxs = append(colIdxs, objectio.SEQNUM_COMMITTS, objectio.SEQNUM_ABORT)
		snapshotTS = &startTS
	}
	for tombstoneBlkID := 0; tombstoneBlkID < node.object.meta.Load().BlockCnt(); tombstoneBlkID++ {
		buf := bf.GetBloomFilter(uint32(tombstoneBlkID))
		bfIndex := index.NewEmptyBloomFilterWithType(index.HBF)
		if err := index.DecodeBloomFilter(bfIndex, buf); err != nil {
			return err
		}
		containes, err := bfIndex.PrefixMayContainsKey(blkID[:], index.PrefixFnID_Block, 2)
		if err != nil {
			return err
		}
		if !containes {
			continue
		}
		id.SetBlockOffset(uint16(tombstoneBlkID))
		location, err := node.object.buildMetalocation(uint16(tombstoneBlkID))
		if err != nil {
			return err
		}
		vecs, visibilityDeletes, _, err := LoadPersistedColumnData(
			ctx, readSchema, node.object.rt, id, colIdxs, location, mp, snapshotTS,
			true,
		)
		if err != nil {
			return err
		}
		rowIDs := vector.MustFixedColWithTypeCheck[types.Rowid](vecs[0])
		for i := 0; i < len(rowIDs); i++ {
			if visibilityDeletes != nil && visibilityDeletes.Contains(uint64(i)) {
				continue
			}
			rowID := rowIDs[i]
			if types.PrefixCompare(rowID[:], blkID[:]) == 0 {
				if *deletes == nil {
					*deletes = &nulls.Nulls{}
					(*deletes).Init(mp)
				}
				offset := rowID.GetRowOffset()
				(*deletes).Add(uint64(offset) + deleteStartOffset)
			}
		}
		visibilityDeletes.Free()
		for i := range vecs {
			vector.ReleaseVector(vecs[i])
		}
	}
	return nil
}
