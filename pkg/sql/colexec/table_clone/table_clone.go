// Copyright 2025 Matrix Origin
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

package table_clone

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

func init() {
	reuse.CreatePool[TableClone](
		func() *TableClone {
			return &TableClone{}
		},
		func(a *TableClone) {
			*a = TableClone{}
		},
		reuse.DefaultOptions[TableClone]().
			WithEnableChecker(),
	)
}

func (tc *TableClone) Free(proc *process.Process, pipelineFailed bool, err error) {
	if tc.dataObjBat != nil {
		tc.dataObjBat.Clean(proc.Mp())
	}

	if tc.tombstoneObjBat != nil {
		tc.tombstoneObjBat.Clean(proc.Mp())
	}

	for _, r := range tc.srcReader {
		r.Close()
	}

	for _, r := range tc.srcIdxReader {
		r.Close()
	}

	tc.srcRel = nil
	tc.srcReader = nil
	tc.srcIdxReader = nil
	tc.dstRel = nil
	tc.dstIdxRel = nil
}

func (tc *TableClone) Reset(proc *process.Process, pipelineFailed bool, err error) {
	if tc.dataObjBat != nil {
		tc.dataObjBat.Clean(proc.Mp())
	}

	if tc.tombstoneObjBat != nil {
		tc.tombstoneObjBat.Clean(proc.Mp())
	}

	for _, r := range tc.srcReader {
		r.Close()
	}

	for _, r := range tc.srcIdxReader {
		r.Close()
	}

	tc.srcRel = nil
	tc.srcReader = nil
	tc.srcIdxReader = nil
	tc.dstRel = nil
	tc.dstIdxRel = nil

	if tc.Ctx.SrcAutoIncrMaxValues != nil {
		clear(tc.Ctx.SrcAutoIncrMaxValues)
	}
	if tc.Ctx.SrcAutoIncrOffsets != nil {
		clear(tc.Ctx.SrcAutoIncrOffsets)
	}
	if tc.Ctx.IndexAutoIncrStates != nil {
		clear(tc.Ctx.IndexAutoIncrStates)
	}
}

func (tc *TableClone) String(buf *bytes.Buffer) {
	buf.WriteString("TableClone")
}

func (tc *TableClone) OpType() vm.OpType {
	return vm.TableClone
}

func initRelAndReader(
	ctx context.Context,
	db engine.Database,
	masterTblName string,
	relMap map[string]engine.Relation,
	readerMap map[string]engine.Reader,
	idxRelMap map[string]engine.Relation,
	idxReaderMap map[string]engine.Reader,
	metadata partition.PartitionMetadata,
	sinkerOption ioutil.SinkerOption,
) (err error) {

	var (
		tmpRel    engine.Relation
		tmpReader engine.Reader
	)

	// if it is a partitioned table
	if metadata.Partitions != nil {
		// master tables
		for _, p := range metadata.Partitions {
			if tmpRel, err = db.Relation(ctx, p.PartitionTableName, nil); err != nil {
				return err
			}

			relMap[p.Name] = tmpRel

			if readerMap != nil {
				if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel, sinkerOption); err != nil {
					return err
				}
				readerMap[p.Name] = tmpReader
			}
		}

		// index tables
		for pName, rel := range relMap {
			for _, idx := range rel.GetTableDef(ctx).Indexes {
				if tmpRel, err = db.Relation(ctx, idx.IndexTableName, nil); err != nil {
					return err
				}

				if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel, sinkerOption); err != nil {
					return err
				}

				// A multi-table index (e.g. ivfflat: metadata/centroids/entries,
				// hnsw: metadata/storage) has several IndexDefs that share one
				// IndexName but differ by IndexAlgoTableType. Keying by IndexName
				// alone collides, so only the last hidden table would survive in
				// the map and be cloned. Disambiguate by IndexAlgoTableType; the
				// (IndexName, IndexAlgoTableType) pair matches src<->dst.
				key := pName + "." + idx.IndexName + "." + idx.IndexAlgoTableType

				if idxReaderMap != nil {
					idxReaderMap[key] = tmpReader
				}

				if idxRelMap != nil {
					idxRelMap[key] = tmpRel
				}
			}
		}
	} else {
		if tmpRel, err = db.Relation(ctx, masterTblName, nil); err != nil {
			return err
		}
		relMap["p0"] = tmpRel

		if readerMap != nil {
			if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel, sinkerOption); err != nil {
				return err
			}
			readerMap["p0"] = tmpReader
		}

		for _, idx := range relMap["p0"].GetTableDef(ctx).Indexes {
			if tmpRel, err = db.Relation(ctx, idx.IndexTableName, nil); err != nil {
				return err
			}

			// See the partitioned branch above: a multi-table index shares one
			// IndexName across its hidden tables (ivfflat metadata/centroids/
			// entries), so key by (IndexName, IndexAlgoTableType) to avoid the
			// collision that would clone only the last hidden table.
			key := idx.IndexName + "." + idx.IndexAlgoTableType

			if idxReaderMap != nil {
				if idxReaderMap[key], err = disttae.NewTableMetaReader(ctx, tmpRel, sinkerOption); err != nil {
					return err
				}
			}

			if idxRelMap != nil {
				idxRelMap[key] = tmpRel
			}
		}
	}

	return nil
}

// SourceSnapshot selects the catalog owner and snapshot of the clone source.
func (tc *TableCloneCtx) SourceSnapshot(proc *process.Process) (context.Context, client.TxnOperator) {
	// A historical source belongs to this clone, even when a later
	// preparation in the same statement uses the current transaction.
	txnOp := proc.GetTxnOperator()
	ctx := proc.Ctx
	if tc.SrcObjDef.PubInfo != nil {
		// the src table is a publication
		ctx = defines.AttachAccountId(ctx, uint32(tc.SrcObjDef.PubInfo.TenantId))

	} else if tc.ScanSnapshot != nil {
		if tc.ScanSnapshot.Tenant != nil {
			// the source data may be coming from a different account.
			ctx = defines.AttachAccountId(ctx, tc.ScanSnapshot.Tenant.TenantID)
		}

		// without setting this scan ts, we could read the newly created table !!!
		if tc.ScanSnapshot.TS != nil {
			txnOp = txnOp.CloneSnapshotOp(*tc.ScanSnapshot.TS)
		}
	}

	return ctx, txnOp
}

func (tc *TableClone) Prepare(proc *process.Process) error {
	if tc.OpAnalyzer == nil {
		tc.OpAnalyzer = process.NewAnalyzer(
			tc.GetIdx(),
			false,
			true,
			"table_clone")
	} else {
		tc.OpAnalyzer.Reset()
	}

	txnMeta := proc.GetTxnOperator().Txn()
	proc.GetTxnOperator().GetWorkspace().SetCloneTxn(txnMeta.SnapshotTS.PhysicalTime)

	tc.dataObjBat = colexec.AllocCNS3ResultBat(false, proc.Mp())
	tc.tombstoneObjBat = colexec.AllocCNS3ResultBat(true, proc.Mp())

	tc.srcRel = make(map[string]engine.Relation)
	tc.srcReader = make(map[string]engine.Reader)
	tc.srcIdxReader = make(map[string]engine.Reader)

	tc.dstRel = make(map[string]engine.Relation)
	tc.dstIdxRel = make(map[string]engine.Relation)

	var (
		err   error
		srcDB engine.Database
		dstDB engine.Database
	)

	sourceCtx, txnOp := tc.Ctx.SourceSnapshot(proc)
	tc.Ctx.SrcCtx = sourceCtx

	if srcDB, err = tc.Ctx.Eng.Database(
		tc.Ctx.SrcCtx, tc.Ctx.SrcTblDef.DbName, txnOp,
	); err != nil {
		return err
	}

	if dstDB, err = tc.Ctx.Eng.Database(
		proc.Ctx, tc.Ctx.DstDatabaseName, proc.GetTxnOperator(),
	); err != nil {
		return err
	}

	var (
		pSrv = proc.GetPartitionService()

		partitioned bool
		metadata    partition.PartitionMetadata
	)

	// Round-32 review, finding 2 (issue #25590 invariant I4): the clone
	// materializes the source's rows and tombstones into brand-new
	// objects whose metadata the DESTINATION relations record into THIS
	// transaction (proc's txn - the recording transaction), so both
	// materializing writer families join the same per-object admission
	// the other producers reserve under: one in-flight unit before an
	// object goes durable, converted by the record choke that admits the
	// destination's metadata batch. The option resolves through the
	// RECORDING transaction's workspace - never through the source
	// relation's workspace, which for a snapshot clone belongs to a
	// snapshot operator that never records this metadata: reservations
	// parked there would be unconvertible. An unbound workspace (no
	// transaction operator, or a workspace without the SinkerOwner
	// surface) keeps an unhooked writer, exactly the pre-fix behavior.
	recSinkerOption := colexec.WorkspaceSinkerCapacityOption(proc)

	partitioned =
		pSrv.Enabled() &&
			features.IsPartitioned(tc.Ctx.SrcTblDef.FeatureFlag)

	// src tables
	{
		if partitioned {
			if metadata, err = pSrv.GetPartitionMetadata(
				tc.Ctx.SrcCtx, tc.Ctx.SrcTblDef.TblId, txnOp,
			); err != nil {
				return err
			}
		}

		if err = initRelAndReader(
			tc.Ctx.SrcCtx, srcDB, tc.Ctx.SrcTblDef.Name, tc.srcRel,
			tc.srcReader, nil, tc.srcIdxReader, metadata,
			recSinkerOption,
		); err != nil {
			return err
		}
	}

	// dst tables
	{
		if tc.dstMasterRel, err = dstDB.Relation(proc.Ctx, tc.Ctx.DstTblName, nil); err != nil {
			return err
		}

		if partitioned {
			if metadata, err = pSrv.GetPartitionMetadata(
				proc.Ctx, tc.dstMasterRel.GetTableID(proc.Ctx), proc.GetTxnOperator(),
			); err != nil {
				return err
			}
		}

		if err = initRelAndReader(
			proc.Ctx, dstDB, tc.dstMasterRel.GetTableName(),
			tc.dstRel, nil, tc.dstIdxRel, nil, metadata,
			recSinkerOption,
		); err != nil {
			return err
		}
	}

	return nil
}

func clone(
	dstCtx context.Context,
	srcCtx context.Context,
	mp *mpool.MPool,
	reader engine.Reader,
	dstRel engine.Relation,
	dataObjBat *batch.Batch,
	tombstoneObjBat *batch.Batch,
	writeRows bool,
) error {

	var (
		err error
	)
	metaReader := reader.(*disttae.TableMetaReader)

	if writeRows {
		reader.(*disttae.TableMetaReader).UseCloneRowWrites(dstCtx, dstRel)
	}

	checkObjStatsFmt := func(bat *batch.Batch, isTombstone bool) error {
		idx := 0
		if !isTombstone {
			idx = 1
		}

		var (
			objCnt int
			blkCnt int
			rowCnt int
		)

		log := logutil.GetGlobalLogger().Check(zap.DebugLevel, "TABLE-CLONE")
		col, area := vector.MustVarlenaRawData(bat.Vecs[idx])
		for i := range col {
			stats := objectio.ObjectStats(col[i].GetByteSlice(area))
			if stats.GetAppendable() /*|| !stats.GetCNCreated()*/ {
				return moerr.NewInternalErrorNoCtxf("object fmt wrong: %s", stats.FlagString())
			}

			if log != nil {
				objCnt++
				blkCnt += int(stats.BlkCnt())
				rowCnt += int(stats.Rows())
			}
		}

		if log == nil {
			return nil
		}
		dstDef := dstRel.GetTableDef(dstCtx)
		innerReader := reader.(*disttae.TableMetaReader)
		srcDef := innerReader.GetTableDef()

		log.Write(
			zap.Bool("isTombstone", isTombstone),
			zap.String("src", fmt.Sprintf("%s(%d)-%s(%d)", srcDef.DbName, srcDef.DbId, srcDef.Name, srcDef.TblId)),
			zap.String("dst", fmt.Sprintf("%s(%d)-%s(%d)", dstDef.DbName, dstDef.DbId, dstDef.Name, dstDef.TblId)),
			zap.Int("objCnt", objCnt),
			zap.Int("blkCnt", blkCnt),
			zap.Int("rowCnt", rowCnt),
			zap.String("read txn", innerReader.GetTxnInfo()))

		return nil
	}

	// copy data
	{
		if _, err = metaReader.ReadForClone(srcCtx, mp, dataObjBat); err != nil {
			return err
		}

		if err = checkObjStatsFmt(dataObjBat, false); err != nil {
			return err
		}

		if dataObjBat.RowCount() != 0 {
			if err = dstRel.Write(dstCtx, dataObjBat, colexec.CNS3ResultAttrs); err != nil {
				return err
			}
		}
	}

	// copy tombstone
	{
		if _, err = metaReader.ReadForClone(srcCtx, mp, tombstoneObjBat); err != nil {
			return err
		}

		if err = checkObjStatsFmt(tombstoneObjBat, true); err != nil {
			return err
		}

		if tombstoneObjBat.RowCount() != 0 {
			if err = dstRel.Delete(dstCtx, tombstoneObjBat, colexec.CNS3TombstoneResultAttrs, ""); err != nil {
				return err
			}
		}
	}

	return metaReader.FlushCloneTail(dstCtx, dstRel)
}

func (tc *TableClone) Call(proc *process.Process) (vm.CallResult, error) {

	var (
		err error
	)

	allowRowWrites := proc.Ctx.Value(tree.CloneLevelCtxKey{}) == tree.NormalCloneLevelDatabase &&
		!features.IsPartitioned(tc.Ctx.SrcTblDef.FeatureFlag) && tc.Ctx.SrcObjDef.PubInfo == nil
	for _, index := range tc.Ctx.SrcTblDef.Indexes {
		if !catalog.IsNullIndexAlgo(index.IndexAlgo) && index.IndexAlgo != catalog.MoIndexBTreeAlgo.ToString() {
			allowRowWrites = false
			break
		}
	}

	for name, srcReader := range tc.srcReader {
		if err = clone(
			proc.Ctx, tc.Ctx.SrcCtx,
			proc.Mp(), srcReader, tc.dstRel[name],
			tc.dataObjBat, tc.tombstoneObjBat, allowRowWrites,
		); err != nil {
			return vm.CallResult{}, err
		}
	}

	for idxName, reader := range tc.srcIdxReader {
		tc.dataObjBat.CleanOnlyData()
		tc.tombstoneObjBat.CleanOnlyData()

		if err = clone(
			proc.Ctx, tc.Ctx.SrcCtx,
			proc.Mp(), reader, tc.dstIdxRel[idxName],
			tc.dataObjBat, tc.tombstoneObjBat, allowRowWrites,
		); err != nil {
			return vm.CallResult{}, err
		}
	}

	if err = tc.updateDstAutoIncrColumns(proc.Ctx, proc); err != nil {
		return vm.CallResult{}, err
	}

	return vm.CallResult{}, nil
}

func (tc *TableClone) updateDstAutoIncrColumns(
	dstCtx context.Context,
	proc *process.Process,
) error {

	resetMain := !tc.Ctx.MainAutoIncrementSeeded &&
		(tc.Ctx.SrcAutoIncrMaxValues != nil || tc.Ctx.SrcAutoIncrOffsets != nil)
	if !resetMain && len(tc.Ctx.IndexAutoIncrStates) == 0 {
		return nil
	}
	if !engine.TxnSupportsAutoIncrEpochFence(proc.GetTxnOperator()) {
		return moerr.NewNotSupported(
			dstCtx,
			"AUTO_INCREMENT allocator reset requires epoch fencing on every TN service",
		)
	}

	if resetMain {
		if err := updateRelationAutoIncrement(
			dstCtx,
			proc,
			tc.dstMasterRel,
			tc.Ctx.MainAutoIncrementState(),
			tc.Ctx.RequestedAutoIncrOffset,
			true,
		); err != nil {
			return err
		}
	}

	for key, rel := range tc.dstIdxRel {
		state, ok := tc.Ctx.IndexAutoIncrStates[strings.ToLower(key)]
		if !ok {
			continue
		}
		if err := updateRelationAutoIncrement(dstCtx, proc, rel, state, 0, false); err != nil {
			return err
		}
	}

	return nil
}

func updateRelationAutoIncrement(
	ctx context.Context,
	proc *process.Process,
	rel engine.Relation,
	state AutoIncrementState,
	requestedOffset uint64,
	separateUserColumns bool,
) error {
	def := rel.GetTableDef(ctx)
	var typs []types.Type
	_, typs, _, _, _ = colexec.GetSequmsAttrsSortKeyIdxFromTableDef(def)
	tableID := rel.GetTableID(ctx)
	databaseID := rel.GetDBID(ctx)
	epochReqs := make([]*api.AlterTableReq, 0)
	setOffset := func(col incrservice.AutoColumn, offset uint64) error {
		if err := incrservice.ValidateAutoColumnOffset(ctx, typs[col.ColIndex], offset); err != nil {
			return err
		}
		if err := proc.GetIncrService().SetOffset(
			incrservice.WithAutoIDCachePolicy(ctx, def.TblId, def.AutoIdCache),
			tableID,
			col.ColIndex,
			col.ColName,
			offset,
			proc.GetTxnOperator(),
		); err != nil {
			return err
		}
		epochReqs = append(epochReqs, api.NewUpdateAutoIncrementReq(
			databaseID,
			tableID,
			offset,
			0,
		))
		return nil
	}

	if !separateUserColumns {
		for _, col := range incrservice.GetAutoColumnFromDef(def) {
			name := strings.ToLower(col.ColName)
			if err := setOffset(col, max(state.MaxValues[name], state.Offsets[name])); err != nil {
				return err
			}
		}
		if len(epochReqs) == 0 {
			return nil
		}
		return rel.AlterTable(ctx, nil, epochReqs)
	}

	for _, col := range state.MainColumns(def, requestedOffset) {
		if err := setOffset(col, col.Offset); err != nil {
			return err
		}
	}
	if len(epochReqs) == 0 {
		return nil
	}
	return rel.AlterTable(ctx, nil, epochReqs)
}

func (tc *TableClone) Release() {
	if tc != nil {
		reuse.Free[TableClone](tc, nil)
	}
}

func (tc *TableClone) GetOperatorBase() *vm.OperatorBase {
	return &tc.OperatorBase
}

func (tc *TableClone) TypeName() string {
	return "table_clone"
}
