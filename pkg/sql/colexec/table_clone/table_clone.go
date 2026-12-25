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

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/incrservice"
	"github.com/matrixorigin/matrixone/pkg/internal/sqlcompat"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/partition"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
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
				if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel); err != nil {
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

				if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel); err != nil {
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
			if tmpReader, err = disttae.NewTableMetaReader(ctx, tmpRel); err != nil {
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
				if idxReaderMap[key], err = disttae.NewTableMetaReader(ctx, tmpRel); err != nil {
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

	tc.dataObjBat = colexec.AllocCNS3ResultBat(false)
	tc.tombstoneObjBat = colexec.AllocCNS3ResultBat(true)

	tc.srcRel = make(map[string]engine.Relation)
	tc.srcReader = make(map[string]engine.Reader)
	tc.srcIdxReader = make(map[string]engine.Reader)

	tc.dstRel = make(map[string]engine.Relation)
	tc.dstIdxRel = make(map[string]engine.Relation)

	var (
		err   error
		txnOp client.TxnOperator

		srcDB engine.Database
		dstDB engine.Database
	)

	tc.Ctx.SrcCtx = proc.Ctx
	if tc.Ctx.SrcObjDef.PubInfo != nil {
		// the src table is a publication
		tc.Ctx.SrcCtx = defines.AttachAccountId(tc.Ctx.SrcCtx, uint32(tc.Ctx.SrcObjDef.PubInfo.TenantId))

	} else if tc.Ctx.ScanSnapshot != nil {
		if tc.Ctx.ScanSnapshot.Tenant != nil {
			// the source data may be coming from a different account.
			tc.Ctx.SrcCtx = defines.AttachAccountId(tc.Ctx.SrcCtx, tc.Ctx.ScanSnapshot.Tenant.TenantID)
		}

		// without setting this scan ts, we could read the newly created table !!!
		if tc.Ctx.ScanSnapshot.TS != nil {
			txnOp = proc.GetTxnOperator().CloneSnapshotOp(*tc.Ctx.ScanSnapshot.TS)
			proc.SetCloneTxnOperator(txnOp)
		}
	}

	txnOp = proc.GetCloneTxnOperator()
	if txnOp == nil {
		txnOp = proc.GetTxnOperator()
	}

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
		); err != nil {
			return err
		}
	}

	return tc.validateCloneIndexCompatibility(proc.Ctx)
}

type tableDefReader interface {
	GetTableDef() *plan.TableDef
}

func (tc *TableClone) validateCloneIndexCompatibility(dstCtx context.Context) error {
	srcCtx := dstCtx
	if tc.Ctx.SrcCtx != nil {
		srcCtx = tc.Ctx.SrcCtx
	}
	partitioned := tc.Ctx.SrcTblDef != nil && features.IsPartitioned(tc.Ctx.SrcTblDef.FeatureFlag)
	if tc.Ctx.SrcTblDef != nil && tc.dstMasterRel != nil {
		dstMasterDef := tc.dstMasterRel.GetTableDef(dstCtx)
		if dstMasterDef == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination table %q metadata is missing", tc.dstMasterRel.GetTableName())
		}
		if err := validateTableIndexCloneCompatibility(
			dstCtx,
			tc.Ctx.SrcTblDef,
			dstMasterDef,
			false,
			"",
			tc.srcIdxReader,
			tc.dstIdxRel,
			!partitioned,
		); err != nil {
			return err
		}
	}
	for pName, srcRel := range tc.srcRel {
		if srcRel == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone source partition %q is missing", pName)
		}
		dstRel := tc.dstRel[pName]
		if dstRel == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination partition %q is missing", pName)
		}
		srcDef := srcRel.GetTableDef(srcCtx)
		dstDef := dstRel.GetTableDef(dstCtx)
		if srcDef == nil || dstDef == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone partition %q table metadata is missing", pName)
		}
		if err := validateTableIndexCloneCompatibility(
			dstCtx,
			srcDef,
			dstDef,
			partitioned,
			pName,
			tc.srcIdxReader,
			tc.dstIdxRel,
			true,
		); err != nil {
			return err
		}
	}
	for pName := range tc.srcReader {
		if tc.dstRel[pName] == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination partition %q is missing", pName)
		}
	}
	for idxKey, srcReader := range tc.srcIdxReader {
		if srcReader == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone source hidden index %q reader is missing", idxKey)
		}
		if tc.dstIdxRel[idxKey] == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination hidden index %q relation is missing", idxKey)
		}
	}
	return nil
}

func validateTableIndexCloneCompatibility(
	dstCtx context.Context,
	srcDef *plan.TableDef,
	dstDef *plan.TableDef,
	partitioned bool,
	pName string,
	srcIdxReader map[string]engine.Reader,
	dstIdxRel map[string]engine.Relation,
	requirePhysicalEndpoints bool,
) error {
	if srcDef.TableType == catalog.SystemIndexRel || dstDef.TableType == catalog.SystemIndexRel {
		requireRegularKeyCol := catalog.IsUniqueIndexTable(srcDef.Name) || catalog.IsSecondaryIndexTable(srcDef.Name)
		return validateHiddenIndexKeyCompatibility(dstCtx, srcDef.Name, srcDef, dstDef, requireRegularKeyCol)
	}
	dstByKey := make(map[string]*plan.IndexDef, len(dstDef.Indexes))
	for _, dstIdx := range dstDef.Indexes {
		if dstIdx == nil {
			continue
		}
		key := sqlcompat.ToLower(dstIdx.IndexName) + "." + catalog.ToLower(dstIdx.IndexAlgoTableType)
		dstByKey[key] = dstIdx
	}
	for _, srcIdx := range srcDef.Indexes {
		if srcIdx == nil || !catalog.IsRegularIndexAlgo(srcIdx.IndexAlgo) || catalog.IsRTreeIndexAlgo(srcIdx.IndexAlgo) {
			continue
		}
		lookupKey := sqlcompat.ToLower(srcIdx.IndexName) + "." + catalog.ToLower(srcIdx.IndexAlgoTableType)
		dstIdx := dstByKey[lookupKey]
		if dstIdx == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination table %q is missing index %q", dstDef.Name, srcIdx.IndexName)
		}
		srcV1, err := catalog.HasBinaryPrefixBytesV1Encoding(srcIdx.IndexAlgoParams)
		if err != nil {
			return err
		}
		dstV1, err := catalog.HasBinaryPrefixBytesV1Encoding(dstIdx.IndexAlgoParams)
		if err != nil {
			return err
		}
		if srcV1 != dstV1 {
			return moerr.NewInternalErrorf(
				dstCtx,
				"clone index %q binary prefix encoding mismatch: source bytes_v1=%v, destination bytes_v1=%v",
				srcIdx.IndexName, srcV1, dstV1,
			)
		}
		if !requirePhysicalEndpoints {
			continue
		}
		idxKey := srcIdx.IndexName + "." + srcIdx.IndexAlgoTableType
		fullKey := idxKey
		if partitioned {
			fullKey = pName + "." + idxKey
		}
		srcReader := srcIdxReader[fullKey]
		if srcReader == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone source hidden index %q reader is missing", fullKey)
		}
		metaReader, ok := srcReader.(tableDefReader)
		if !ok {
			return moerr.NewInternalErrorf(dstCtx, "clone source hidden index %q reader lacks table metadata", fullKey)
		}
		dstRel := dstIdxRel[fullKey]
		if dstRel == nil {
			return moerr.NewInternalErrorf(dstCtx, "clone destination hidden index %q relation is missing", fullKey)
		}
		if err := validateHiddenIndexKeyCompatibility(
			dstCtx,
			srcIdx.IndexName,
			metaReader.GetTableDef(),
			dstRel.GetTableDef(dstCtx),
			true,
		); err != nil {
			return err
		}
	}
	return nil
}

func validateHiddenIndexKeyCompatibility(
	dstCtx context.Context,
	indexName string,
	srcIdxDef *plan.TableDef,
	dstIdxDef *plan.TableDef,
	requireRegularKeyCol bool,
) error {
	if srcIdxDef == nil || dstIdxDef == nil {
		return moerr.NewInternalErrorf(dstCtx, "clone hidden index %q table metadata is missing", indexName)
	}
	srcOK := srcIdxDef.TableType == catalog.SystemIndexRel || isBootstrappedSystemHiddenIndex(srcIdxDef)
	dstOK := dstIdxDef.TableType == catalog.SystemIndexRel
	if !srcOK || !dstOK {
		return moerr.NewInternalErrorf(
			dstCtx,
			"clone hidden index %q table type mismatch: source %q, destination %q",
			indexName, srcIdxDef.TableType, dstIdxDef.TableType,
		)
	}
	srcKeyCol := findHiddenIndexKeyCol(srcIdxDef, requireRegularKeyCol)
	dstKeyCol := findHiddenIndexKeyCol(dstIdxDef, requireRegularKeyCol)
	if srcKeyCol == nil || dstKeyCol == nil {
		return moerr.NewInternalErrorf(dstCtx, "clone hidden index %q key column metadata is missing", indexName)
	}
	if srcKeyCol.Typ.Id != dstKeyCol.Typ.Id {
		return moerr.NewInternalErrorf(
			dstCtx,
			"clone index %q key column type mismatch: source %d, destination %d",
			indexName, srcKeyCol.Typ.Id, dstKeyCol.Typ.Id,
		)
	}
	return nil
}

func isBootstrappedSystemHiddenIndex(def *plan.TableDef) bool {
	// The bootstrapped catalog logical-ID index table is persisted with
	// SystemOrdinaryRel ("r") in mo_catalog under fixed IDs while cloned
	// destinations always create SystemIndexRel ("i") hidden tables.
	return def.TableType == catalog.SystemOrdinaryRel &&
		def.DbId == catalog.MO_CATALOG_ID &&
		def.DbName == catalog.MO_CATALOG &&
		def.TblId == catalog.MO_TABLES_LOGICAL_ID_INDEX_ID &&
		def.Name == catalog.MO_TABLES_LOGICAL_ID_INDEX_TABLE_NAME
}

func findHiddenIndexKeyCol(def *plan.TableDef, requireRegularKeyCol bool) *plan.ColDef {
	for _, col := range def.Cols {
		if col != nil && col.Name == catalog.IndexTableIndexColName {
			return col
		}
	}
	if requireRegularKeyCol || len(def.Cols) == 0 {
		return nil
	}
	return def.Cols[0]
}

func clone(
	dstCtx context.Context,
	srcCtx context.Context,
	mp *mpool.MPool,
	reader engine.Reader,
	dstRel engine.Relation,
	dataObjBat *batch.Batch,
	tombstoneObjBat *batch.Batch,
) error {

	var (
		err error
	)
	metaReader := reader.(*disttae.TableMetaReader)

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

		col, area := vector.MustVarlenaRawData(bat.Vecs[idx])
		for i := range col {
			stats := objectio.ObjectStats(col[i].GetByteSlice(area))
			if stats.GetAppendable() /*|| !stats.GetCNCreated()*/ {
				return moerr.NewInternalErrorNoCtxf("object fmt wrong: %s", stats.FlagString())
			}

			objCnt++
			blkCnt += int(stats.BlkCnt())
			rowCnt += int(stats.Rows())
		}

		dstDef := dstRel.GetTableDef(dstCtx)
		innerReader := reader.(*disttae.TableMetaReader)
		srcDef := innerReader.GetTableDef()

		logutil.Info("TABLE-CLONE",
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
			if err = dstRel.Write(dstCtx, dataObjBat); err != nil {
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
			if err = dstRel.Delete(dstCtx, tombstoneObjBat, ""); err != nil {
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

	if err = tc.validateCloneIndexCompatibility(proc.Ctx); err != nil {
		return vm.CallResult{}, err
	}

	for name, srcReader := range tc.srcReader {
		if err = clone(
			proc.Ctx, tc.Ctx.SrcCtx,
			proc.Mp(), srcReader, tc.dstRel[name],
			tc.dataObjBat, tc.tombstoneObjBat,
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
			tc.dataObjBat, tc.tombstoneObjBat,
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
		state, ok := tc.Ctx.IndexAutoIncrStates[sqlcompat.ToLower(key)]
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
	setOffset := func(col incrservice.AutoColumn, offset uint64) error {
		if err := incrservice.ValidateAutoColumnOffset(ctx, typs[col.ColIndex].Oid, offset); err != nil {
			return err
		}
		return proc.GetIncrService().SetOffset(
			ctx,
			tableID,
			col.ColName,
			offset,
			proc.GetTxnOperator(),
		)
	}

	if !separateUserColumns {
		for _, col := range incrservice.GetAutoColumnFromDef(def) {
			name := sqlcompat.ToLower(col.ColName)
			if err := setOffset(col, max(state.MaxValues[name], state.Offsets[name])); err != nil {
				return err
			}
		}
		return nil
	}

	for _, col := range state.MainColumns(def, requestedOffset) {
		if err := setOffset(col, col.Offset); err != nil {
			return err
		}
	}
	return nil
}

func (tc *TableClone) Release() {
	if tc != nil {
		reuse.Free[TableClone](tc, nil)
	}
}

func (tc *TableClone) GetOperatorBase() *vm.OperatorBase {
	return &tc.OperatorBase
}

func (tc *TableClone) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (tc *TableClone) TypeName() string {
	return "table_clone"
}
