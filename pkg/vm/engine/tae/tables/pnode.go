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
	replaceCommitts := func(vecs []*vector.Vector, i int) {
		createTS := node.object.meta.Load().GetCreatedAt()
		length := vecs[0].Length()
		vector.ReleaseVector(vecs[i])
		vecs[i] = node.object.rt.VectorPool.Transient.GetVector(&objectio.TSType)
		vector.AppendMultiFixed(vecs[i], createTS, false, length, vecs[i].MPool())
	}
	if err != nil {
		return err
	}
	// TODO: check visibility
	if *bat == nil {
		*bat = batch.NewBatchWithDeletes(0)
		(*bat).Deletes = deletes
		(*bat).SetRelease(release)
		for i, idx := range colIdxes {
			var attr string
			if idx == objectio.SEQNUM_COMMITTS {
				if vecs[i].IsConstNull() {
					replaceCommitts(vecs, i)
				}
				/// TODO: Read old version of nonappendable block?
			} else if idx != objectio.SEQNUM_ABORT {
				attr = readSchema.ColDefs[idx].Name
			}

			// RelLogicalID COMPAT
			if attr == pkgcatalog.SystemRelAttr_LogicalID && vecs[i].IsConstNull() {
				// rel_id precedes it in the schema and in colIdxes
				relID := slices.Index(colIdxes, readSchema.GetColIdx(pkgcatalog.SystemRelAttr_ID))
				dup, err := (*bat).Vecs[relID].Dup(mp)
				if err != nil {
					// vecs[:i] are in *bat, which the caller closes.
					for _, v := range vecs[i:] {
						vector.ReleaseVector(v)
					}
					return err
				}
				vector.ReleaseVector(vecs[i])
				vecs[i] = dup
			}
			(*bat).AddVector(vecs[i])
		}
	} else {
		len := (*bat).Length()
		if !deletes.IsEmpty() {
			// Reserve every row the merge can set, so the Adds below cannot
			// fail. Nothing loaded is in the batch yet: on failure close it.
			need := len + int(deletes.Len())
			if (*bat).Deletes == nil {
				(*bat).Deletes, err = nulls.NewWithSize(need, mp)
			} else {
				err = (*bat).Deletes.GetBitmap().TryExpandWithSize(need)
			}
			if err != nil {
				deletes.Free()
				for _, v := range vecs {
					vector.ReleaseVector(v)
				}
				if release != nil {
					release()
				}
				return err
			}
		}
		deletes.Foreach(func(i uint64) bool {
			(*bat).Deletes.Add(i + uint64(len))
			return true
		})
		// The rows are merged into the batch's own bitmap.
		deletes.Free()

		// RelLogicalID COMPAT
		var tidvec *vector.Vector
		for i, idx := range colIdxes {
			var attr string
			if idx == objectio.SEQNUM_COMMITTS {
				if vecs[i].IsConstNull() {
					replaceCommitts(vecs, i)
				}
			} else if idx != objectio.SEQNUM_ABORT {
				attr = readSchema.ColDefs[idx].Name
			}
			// RelLogicalID COMPAT
			if attr == pkgcatalog.SystemRelAttr_LogicalID && vecs[i].IsConstNull() {
				vector.ReleaseVector(vecs[i])
				vecs[i] = tidvec
			}

			// System table COMPAT: columns added in newer versions produce
			// const null vectors when reading old data blocks. The batch
			// vector from the first block may be const; convert it to a
			// regular vector so Extend (which panics on const dest) works.
			if destVec := (*bat).Vecs[i]; destVec.IsConst() {
				constInner := destVec
				length := constInner.Length()
				newInner := vector.NewVec(*constInner.GetType(), mp)
				if err = newInner.UnionBatch(constInner, 0, length, nil, mp); err != nil {
					newInner.Free(mp)
					// Close is idempotent, so closing every input vector
					// (tidvec included) is safe whatever was closed already.
					for _, v := range vecs {
						vector.ReleaseVector(v)
					}
					if tidvec != nil {
						vector.ReleaseVector(tidvec)
					}
					if release != nil {
						release()
					}
					return
				}
				vector.ReleaseVector(destVec)
				(*bat).Vecs[i] = newInner
			}
			if destVec := (*bat).Vecs[i]; vecs[i].Length() > 0 {
				if err = destVec.UnionBatch(vecs[i], 0, vecs[i].Length(), nil, destVec.MPool()); err != nil {
					// Same cleanup as above: release every input vector.
					for _, v := range vecs {
						vector.ReleaseVector(v)
					}
					if tidvec != nil {
						vector.ReleaseVector(tidvec)
					}
					if release != nil {
						release()
					}
					return
				}
			}

			// RelLogicalID COMPAT
			if attr == pkgcatalog.SystemRelAttr_ID {
				tidvec = vecs[i]
				continue
			}
			vector.ReleaseVector(vecs[i])
		}
		// RelLogicalID COMPAT
		if tidvec != nil {
			vector.ReleaseVector(tidvec)
		}
		// In zero-copy mode (needCopy=false), release frees the IOVector backing.
		// Data has been Extend()ed (copied) into the existing batch, so the
		// IOVector is no longer needed.  In copy mode release is nil.
		if release != nil {
			release()
		}
	}
	return
}

// ScanDataInRange is the pnode counterpart of memoryNode.getDataWindowOnWriteSchema
// for appendable data and tombstone objects flushed after the requested
// logtail range [start, end]. Both inserts and deletes must survive the flush.
//
// This is used by the lazy-catalog-tail path: when visitObjMeta decides to emit
// an aobj whose DeleteNode is out of the request range but whose CreateNode is
// visible, the caller needs per-row inserts for that aobj. For mnode we read
// from the in-memory node.data + appendMVCC; after TryUpgrade the mnode is gone
// and the data only lives on disk, so we must fetch it from the persisted block.
func (node *persistedNode) ScanDataInRange(
	ctx context.Context,
	batches map[uint32]*batch.BatchWithDeletes,
	start, end types.TS,
	mp *mpool.MPool,
) (err error) {
	meta := node.object.meta.Load()
	if !meta.IsAppendable() {
		return nil
	}
	createAt := meta.GetCreatedAt()
	deleteAt := meta.GetDeleteAt()
	if createAt.GT(&end) {
		return nil
	}
	if !deleteAt.IsEmpty() && deleteAt.LT(&start) {
		return nil
	}

	id := meta.AsCommonID()
	id.SetBlockOffset(0)
	location, err := node.object.buildMetalocation(0)
	if err != nil {
		return err
	}
	if location.IsEmpty() {
		return nil
	}

	readSchema := meta.GetTable().GetLastestSchema(meta.IsTombstone)
	// A flushed appendable keeps its write schema. An ALTER after end
	// must not change either the columns or the version of a historical pull.
	if !meta.IsTombstone && readSchema.Version != 0 {
		reader, err := objectio.NewObjectReaderWithStr(location.Name().String(), node.object.GetFs())
		if err != nil {
			return err
		}
		header, err := reader.ReadHeader(ctx, mp)
		if err != nil {
			return err
		}
		if version := header.SchemaVersion(); version != readSchema.Version {
			readSchema = meta.GetTable().GetVersionSchema(version)
			if readSchema == nil {
				return moerr.NewInternalErrorf(ctx, "table %d has no schema of version %d", meta.GetTable().ID, version)
			}
		}
	}
	colIdxes := make([]int, len(readSchema.ColDefs))
	for i := range colIdxes {
		colIdxes[i] = i
	}
	vecs, _, _, err := LoadPersistedColumnData(
		ctx, readSchema, node.object.rt, id, colIdxes, location, mp, nil, true,
	)
	if err != nil {
		return err
	}
	// needCopy transfers the column vectors to src. On every unsuccessful
	// exit it also owns any selection bitmap and MVCC vectors attached below.
	src := batch.NewBatchWithDeletes(len(vecs) + 2)
	src.Vecs = append(src.Vecs, vecs...)
	defer func() {
		if src != nil {
			src.Close()
		}
	}()
	commitTSVec, abortVec, err := node.object.loadPersistedMVCC(ctx, 0)
	if err != nil || commitTSVec == nil {
		return err
	}
	src.AddVector(commitTSVec)
	defer vector.ReleaseVector(abortVec)
	var aborts []bool
	if !abortVec.IsConstNull() {
		aborts = vector.MustFixedColWithTypeCheck[bool](abortVec)
	}
	commitTSs := vector.MustFixedColWithTypeCheck[types.TS](commitTSVec)
	selected := 0
	for i, ts := range commitTSs {
		if ts.GE(&start) && ts.LE(&end) && (aborts == nil || !aborts[i]) {
			selected++
			continue
		}
		if src.Deletes == nil {
			src.Deletes, err = nulls.NewWithSize(len(commitTSs), mp)
			if err != nil {
				return err
			}
		}
		src.Deletes.Add(uint64(i))
	}
	if selected == 0 {
		return nil
	}
	src.Compact()

	// Match the in-memory writer's layout, including a previously chosen
	// layout when the abort-column rollout changes within a range scan.
	dest := batches[readSchema.Version]
	withAbort := node.object.rt.PersistedAObjectAbortSupported()
	if dest != nil {
		withAbort = len(dest.Vecs) == len(src.Vecs)+1
	}
	if withAbort {
		typ := types.T_bool.ToType()
		flags := node.object.rt.VectorPool.Transient.GetVector(&typ)
		src.AddVector(flags)
		if err = vector.AppendMultiFixed(flags, false, false, selected, flags.MPool()); err != nil {
			return err
		}
	}
	if dest != nil {
		return dest.Append(src)
	}
	batches[readSchema.Version], src = src, nil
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
