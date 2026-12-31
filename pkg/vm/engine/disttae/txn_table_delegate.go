// Copyright 2021-2024 Matrix Origin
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

package disttae

import (
	"context"
	"errors"
	"time"

	"github.com/fagongzi/goetty/v2/buf"
	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/api"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/pb/shard"
	pb "github.com/matrixorigin/matrixone/pkg/pb/statsinfo"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/shardservice"
	"github.com/matrixorigin/matrixone/pkg/sql/features"
	plan2 "github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/cache"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
	"go.uber.org/zap"
)

type ReaderPhase uint8

const (
	InLocal ReaderPhase = iota
	InRemote
	InEnd
)

func newTxnTableWithItem(
	db *txnDatabase,
	item cache.TableItem,
	process *process.Process,
	eng engine.Engine,
) *txnTable {
	source := item.SchemaSource()
	var defs []engine.TableDef
	var wire []byte
	if !source.Valid() {
		var err error
		defs, err = item.BuildEngineDefs()
		if err != nil {
			panic(err)
		}
		wire = item.ConstraintBytes()
	}
	tbl := &txnTable{
		db:            db,
		accountId:     item.AccountId,
		owner:         item.Owner,
		tableId:       item.Id,
		version:       item.Version,
		tableName:     item.Name,
		source:        source,
		defs:          defs,
		tableDef:      item.ReadPlanTableDef(),
		primaryIdx:    item.PrimaryIdx,
		primarySeqnum: item.PrimarySeqnum,
		clusterByIdx:  item.ClusterByIdx,
		relKind:       item.Kind,
		viewdef:       item.ViewDef,
		comment:       item.Comment,
		createSql:     item.CreateSql,
		constraint:    wire,
		partitioned:   item.Partitioned,
		partition:     item.Partition,
		extraInfo:     item.ExtraInfo,
		logicalId:     item.LogicalId,
		lastTS:        db.op.SnapshotTS(),
		eng:           eng,
	}
	tbl.proc.Store(process)
	return tbl
}

type txnTableDelegate struct {
	origin *txnTable
	parent engine.Relation

	// reusableHandle is true only for an operator-owned wrapper. The relation
	// stored in Transaction.tableCache is shared and must never be reset.
	reusableHandle bool
	cacheKey       any

	// sharding info
	shard struct {
		service shardservice.ShardService
		policy  shard.Policy
		tableID uint64
		is      bool
	}

	// combined info
	combined struct {
		tbl     *combinedTxnTable
		is      bool
		tableID uint64
	}

	isMock  bool
	isLocal func() (bool, error)
}

func MockTableDelegate(
	tableDelegate engine.Relation,
	service shardservice.ShardService,
) (engine.Relation, error) {
	delegate := tableDelegate.(*txnTableDelegate)
	tbl := &txnTableDelegate{
		origin: delegate.origin,
		isMock: true,
	}
	tbl.shard.service = service
	tbl.shard.is = false
	tbl.isLocal = func() (bool, error) {
		return false, nil
	}

	if service.Config().Enable &&
		tbl.origin.db.databaseId != catalog.MO_CATALOG_ID {
		tableID, policy, is, err := service.GetShardInfo(tbl.origin.tableId)
		if err != nil {
			return nil, err
		}

		tbl.shard.is = is
		tbl.shard.policy = policy
		tbl.shard.tableID = tableID
	}
	return tbl, nil
}

func (tbl *txnTableDelegate) CollectChanges(ctx context.Context, from, to types.TS, skipDeletes bool, mp *mpool.MPool) (engine.ChangesHandle, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.CollectChanges(ctx, from, to, skipDeletes, mp)
	}

	return tbl.origin.CollectChanges(ctx, from, to, skipDeletes, mp)
}

func (tbl *txnTableDelegate) CreatedInCurrentTxn(ctx context.Context) (bool, error) {
	if tbl == nil {
		return false, nil
	}
	if tbl.combined.is {
		return tbl.combined.tbl.CreatedInCurrentTxn(ctx)
	}
	if tbl.origin == nil {
		return false, nil
	}
	return tbl.origin.CreatedInCurrentTxn(ctx)
}

func (tbl *txnTableDelegate) CollectObjectList(ctx context.Context, from, to types.TS, bat *batch.Batch, mp *mpool.MPool) error {
	if tbl.combined.is {
		return tbl.combined.tbl.CollectObjectList(ctx, from, to, bat, mp)
	}

	return tbl.origin.CollectObjectList(ctx, from, to, bat, mp)
}

func (tbl *txnTableDelegate) Stats(
	ctx context.Context,
	sync bool,
) (*pb.StatsInfo, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.Stats(ctx, sync)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}

	if is {
		return tbl.origin.Stats(
			ctx,
			sync,
		)
	}

	var stats pb.StatsInfo
	has := false
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadStats,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			param.StatsParam.Sync = sync
		},
		func(resp []byte) error {
			if len(resp) > 0 {
				has = true
				err := stats.Unmarshal(resp)
				if err != nil {
					return err
				}
			}

			// TODO: hash shard need to merge all shard in future

			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	if !has {
		return nil, nil
	}
	return &stats, nil
}

func (tbl *txnTableDelegate) Rows(
	ctx context.Context,
) (uint64, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.Rows(ctx)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return 0, err
	}

	if is {
		return tbl.origin.Rows(
			ctx,
		)
	}

	rows := uint64(0)
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadRows,
		func(*shardservice.ReadRequest) {},
		func(resp []byte) error {
			rows += buf.Byte2Uint64(resp)

			return nil
		},
	)
	if err != nil {
		return 0, err
	}
	return rows, nil
}

func (tbl *txnTableDelegate) Size(
	ctx context.Context,
	columnName string,
) (uint64, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.Size(ctx, columnName)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return 0, err
	}
	if is {
		return tbl.origin.Size(
			ctx,
			columnName,
		)
	}

	size := uint64(0)
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadSize,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			param.SizeParam.ColumnName = columnName
		},
		func(resp []byte) error {
			size += buf.Byte2Uint64(resp)

			return nil
		},
	)
	if err != nil {
		return 0, err
	}
	return size, nil
}

func (tbl *txnTableDelegate) Ranges(ctx context.Context, rangesParam engine.RangesParam) (engine.RelData, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.Ranges(ctx, rangesParam)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.Ranges(ctx, rangesParam)
	}

	var blocks objectio.BlockInfoSlice
	var uncommitted []objectio.ObjectStats
	if rangesParam.Policy != engine.Policy_CheckCommittedOnly {
		uncommitted, _ = tbl.origin.collectUnCommittedDataObjs(rangesParam.TxnOffset)
	}
	err = tbl.origin.rangesOnePart(
		ctx,
		nil,
		tbl.origin.db.op.SnapshotTS(),
		tbl.origin.tableDef,
		rangesParam,
		&blocks,
		tbl.origin.proc.Load(),
		uncommitted,
	)
	if err != nil {
		return nil, err
	}

	var rs engine.RelData
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadRanges,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			param.RangesParam.Exprs = rangesParam.BlockFilters
			param.RangesParam.PreAllocSize = 2
			param.RangesParam.DataCollectPolicy = engine.Policy_CollectCommittedData
			param.RangesParam.TxnOffset = 0

		},
		func(resp []byte) error {
			data, err := readutil.UnmarshalRelationData(resp)
			if err != nil {
				return err
			}
			rs = data

			return nil
		},
	)
	if err != nil {
		return nil, err
	}

	part, err := tbl.origin.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}

	ret := readutil.NewBlockListRelationData(
		0,
		readutil.WithPartitionState(part))

	for i := 0; i < rs.DataCnt(); i++ {
		blk := rs.GetBlockInfo(i)
		ret.AppendBlockInfo(&blk)
	}

	for i := 0; i < len(blocks); i++ {
		ret.AppendBlockInfo(blocks.Get(i))
	}

	return ret, nil
}

func (tbl *txnTableDelegate) StarCount(ctx context.Context) (uint64, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.StarCount(ctx)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return 0, err
	}
	if is {
		return tbl.origin.StarCount(ctx)
	}

	return tbl.parent.StarCount(ctx)
}

func (tbl *txnTableDelegate) EstimateCommittedTombstoneCount(ctx context.Context) (int, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.EstimateCommittedTombstoneCount(ctx)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return 0, err
	}
	if is {
		return tbl.origin.EstimateCommittedTombstoneCount(ctx)
	}

	return tbl.parent.EstimateCommittedTombstoneCount(ctx)
}

func (tbl *txnTableDelegate) CollectTombstones(
	ctx context.Context,
	txnOffset int,
	policy engine.TombstoneCollectPolicy,
) (engine.Tombstoner, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.CollectTombstones(ctx, txnOffset, policy)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.CollectTombstones(
			ctx,
			txnOffset,
			policy,
		)
	}

	localTombstones, err := tbl.origin.CollectTombstones(
		ctx,
		txnOffset,
		engine.Policy_CollectUncommittedTombstones,
	)
	if err != nil {
		return nil, err
	}
	var remoteTombstones engine.Tombstoner
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadCollectTombstones,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			param.CollectTombstonesParam.CollectPolicy = engine.Policy_CollectCommittedTombstones
		},
		func(resp []byte) error {
			tombstones, err := readutil.UnmarshalTombstoneData(resp)
			if err != nil {
				return err
			}
			remoteTombstones = tombstones

			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	localTombstones.Merge(remoteTombstones)
	return localTombstones, nil
}

func (tbl *txnTableDelegate) GetColumMetadataScanInfo(
	ctx context.Context,
	name string,
	visitTombstone bool,
) ([]*plan.MetadataScanInfo, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.GetColumMetadataScanInfo(ctx, name, visitTombstone)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.GetColumMetadataScanInfo(
			ctx,
			name,
			visitTombstone,
		)
	}

	var m plan.MetadataScanInfos
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadGetColumMetadataScanInfo,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			param.GetColumMetadataScanInfoParam.ColumnName = name
		},
		func(resp []byte) error {
			err := m.Unmarshal(resp)
			if err != nil {
				return err
			}
			// TODO: hash shard need to merge all shard in future

			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return m.Infos, nil
}

func (tbl *txnTableDelegate) ApproxObjectsNum(
	ctx context.Context,
) int {
	if tbl.combined.is {
		return tbl.combined.tbl.ApproxObjectsNum(ctx)
	}

	is, err := tbl.isLocal()
	if err != nil {
		logutil.Infof("approx objects num err: %v", err)
		return 0
	}
	if is {
		return tbl.origin.ApproxObjectsNum(
			ctx,
		)
	}

	num := 0
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadApproxObjectsNum,
		func(*shardservice.ReadRequest) {},
		func(resp []byte) error {
			num += buf.Byte2Int(resp)

			return nil
		},
	)
	if err != nil {
		//logutil.Info("approx objects num err",
		//	zap.Error(err))
		logutil.Infof("approx objects num err: %v", err)
		return 0
	}
	return num
}

func (tbl *txnTableDelegate) BuildReaders(
	ctx context.Context,
	proc any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	policy engine.TombstoneApplyPolicy,
	filterHint engine.FilterHint,
) ([]engine.Reader, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.BuildReaders(
			ctx,
			proc,
			expr,
			relData,
			num,
			txnOffset,
			orderBy,
			policy,
			filterHint,
		)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.BuildReaders(
			ctx,
			proc,
			expr,
			relData,
			num,
			txnOffset,
			orderBy,
			engine.Policy_CheckAll,
			filterHint,
		)
	}
	return tbl.BuildShardingReaders(
		ctx,
		proc,
		expr,
		relData,
		num,
		txnOffset,
		orderBy,
		engine.Policy_CheckAll,
	)
}

func (tbl *txnTableDelegate) BuildShardingReaders(
	ctx context.Context,
	p any,
	expr *plan.Expr,
	relData engine.RelData,
	num int,
	txnOffset int,
	orderBy bool,
	policy engine.TombstoneApplyPolicy,
) ([]engine.Reader, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.BuildShardingReaders(
			ctx,
			p,
			expr,
			relData,
			num,
			txnOffset,
			orderBy,
			policy,
		)
	}

	var rds []engine.Reader
	completed := false
	defer func() {
		if !completed {
			closeReaders(rds)
		}
	}()
	proc := p.(*process.Process)

	if plan2.IsFalseExpr(expr) {
		return []engine.Reader{new(readutil.EmptyReader)}, nil
	}

	//if orderBy && num != 1 {
	//	return nil, moerr.NewInternalErrorNoCtx("orderBy only support one reader")
	//}

	_, uncommittedObjNames := tbl.origin.collectUnCommittedDataObjs(txnOffset)
	uncommittedTombstones, err := tbl.origin.CollectTombstones(
		ctx,
		txnOffset,
		engine.Policy_CollectUncommittedTombstones)
	if err != nil {
		return nil, err
	}
	group := func(rd engine.RelData) (local engine.RelData, remote engine.RelData) {
		local = rd.BuildEmptyRelData(0)
		remote = rd.BuildEmptyRelData(0)
		engine.ForRangeBlockInfo(0, rd.DataCnt(), rd, func(bi *objectio.BlockInfo) (bool, error) {
			if bi.IsMemBlk() {
				local.AppendBlockInfo(bi)
				remote.AppendBlockInfo(bi)
				return true, nil
			}
			if _, ok := uncommittedObjNames[*objectio.ShortName(&bi.BlockID)]; ok {
				local.AppendBlockInfo(bi)
			} else {
				remote.AppendBlockInfo(bi)
			}
			return true, nil
		})
		return
	}

	//relData maybe is nil, indicate that only read data from memory.
	if relData == nil || relData.DataCnt() == 0 {
		part, err2 := tbl.origin.getPartitionState(ctx)
		if err2 != nil {
			return nil, err2
		}

		relData = readutil.NewBlockListRelationData(
			1,
			readutil.WithPartitionState(part))
	}

	blkCnt := relData.DataCnt()
	newNum := num
	if blkCnt < num {
		newNum = blkCnt
		for i := 0; i < num-blkCnt; i++ {
			rds = append(rds, new(readutil.EmptyReader))
		}
	}

	mod := blkCnt % newNum
	divide := blkCnt / newNum
	current := 0
	var shard engine.RelData
	for i := 0; i < newNum; i++ {
		if i < mod {
			shard = relData.DataSlice(current, current+divide+1)
			current = current + divide + 1
		} else {
			shard = relData.DataSlice(current, current+divide)
			current = current + divide
		}

		localRelData, remoteRelData := group(shard)

		srd := &shardingLocalReader{
			tblDelegate:           tbl,
			remoteTombApplyPolicy: engine.Policy_SkipUncommitedInMemory | engine.Policy_SkipUncommitedS3,
		}

		if localRelData.DataCnt() > 0 {
			ds, err := tbl.origin.buildLocalDataSource(
				ctx,
				txnOffset,
				localRelData,
				policy|engine.Policy_SkipCommittedInMemory|engine.Policy_SkipCommittedS3,
				engine.ShardingLocalDataSource)
			if err != nil {
				return nil, err
			}
			lrd, err := readutil.NewReader(
				ctx,
				proc.Mp(),
				tbl.origin.getTxn().engine.packerPool,
				tbl.origin.getTxn().engine.fs,
				tbl.origin.GetTableDef(ctx),
				tbl.origin.db.op.SnapshotTS(),
				expr,
				ds,
				readutil.GetThresholdForReader(newNum),
				engine.FilterHint{},
			)
			if err != nil {
				return nil, err
			}
			srd.lrd = lrd
		}

		if remoteRelData.DataCnt() > 0 {
			remoteRelData.AttachTombstones(uncommittedTombstones)
			srd.remoteRelData = remoteRelData
		}
		rds = append(rds, srd)
	}

	completed = true
	return rds, nil
}

func (tbl *txnTableDelegate) PrimaryKeysMayBeModified(
	ctx context.Context,
	from types.TS,
	to types.TS,
	bat *batch.Batch,
	pkIndex int32,
	partitionIndex int32,
) (bool, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.PrimaryKeysMayBeModified(
			ctx,
			from,
			to,
			bat,
			pkIndex,
			partitionIndex,
		)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return false, err
	}
	if is {
		return tbl.origin.PrimaryKeysMayBeModified(
			ctx,
			from,
			to,
			bat,
			pkIndex,
			partitionIndex,
		)
	}

	modify := false
	keyVector := bat.GetVector(pkIndex)
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadPrimaryKeysMayBeModified,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			f, err := from.Marshal()
			if err != nil {
				panic(err)
			}
			t, err := to.Marshal()
			if err != nil {
				panic(err)
			}
			v, err := keyVector.MarshalBinary()
			if err != nil {
				panic(err)
			}
			param.PrimaryKeysMayBeModifiedParam.From = f
			param.PrimaryKeysMayBeModifiedParam.To = t
			param.PrimaryKeysMayBeModifiedParam.KeyVector = v
		},
		func(resp []byte) error {
			if buf.Byte2Uint16(resp) > 0 {
				modify = true
			}

			return nil
		},
	)
	if err != nil {
		return false, normalizePKCheckError(err)
	}
	return modify, nil
}

func normalizePKCheckError(err error) error {
	if cause := findPKCheckRollingRestart(err); cause != nil {
		// shardservice aggregates replica errors with errors.Join, while frontend
		// classifies whole-txn rollback errors by their concrete moerr type.
		return cause
	}
	return err
}

func findPKCheckRollingRestart(err error) *moerr.Error {
	if cause, ok := err.(*moerr.Error); ok &&
		cause.ErrorCode() == moerr.ErrRetryForCNRollingRestart {
		return cause
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			if cause := findPKCheckRollingRestart(child); cause != nil {
				return cause
			}
		}
		return nil
	}
	if wrapped, ok := err.(interface{ Unwrap() error }); ok {
		return findPKCheckRollingRestart(wrapped.Unwrap())
	}
	return nil
}

func (tbl *txnTableDelegate) PrimaryKeysMayBeUpserted(
	ctx context.Context,
	from types.TS,
	to types.TS,
	bat *batch.Batch,
	pkIndex int32,
) (bool, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.PrimaryKeysMayBeUpserted(
			ctx,
			from,
			to,
			bat,
			pkIndex,
		)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return false, err
	}
	if is {
		return tbl.origin.PrimaryKeysMayBeUpserted(
			ctx,
			from,
			to,
			bat,
			pkIndex,
		)
	}

	modify := false
	keyVector := bat.GetVector(pkIndex)
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadPrimaryKeysMayBeUpserted,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			f, err := from.Marshal()
			if err != nil {
				panic(err)
			}
			t, err := to.Marshal()
			if err != nil {
				panic(err)
			}
			v, err := keyVector.MarshalBinary()
			if err != nil {
				panic(err)
			}
			param.PrimaryKeysMayBeModifiedParam.From = f
			param.PrimaryKeysMayBeModifiedParam.To = t
			param.PrimaryKeysMayBeModifiedParam.KeyVector = v
		},
		func(resp []byte) error {
			if buf.Byte2Uint16(resp) > 0 {
				modify = true
			}

			return nil
		},
	)
	if err != nil {
		return false, err
	}
	return modify, nil
}

func (tbl *txnTableDelegate) MergeObjects(
	ctx context.Context,
	objstats []objectio.ObjectStats,
	targetObjSize uint32,
) (*api.MergeCommitEntry, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.MergeObjects(
			ctx,
			objstats,
			targetObjSize,
		)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.MergeObjects(ctx, objstats, targetObjSize)
	}

	var entry api.MergeCommitEntry
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadMergeObjects,
		func(request *shardservice.ReadRequest) {
			param := &request.Param
			os := make([][]byte, len(objstats))
			for i, o := range objstats {
				os[i] = o.Marshal()
			}
			param.MergeObjectsParam.Objstats = os
			param.MergeObjectsParam.TargetObjSize = targetObjSize
		},
		func(resp []byte) error {
			err := entry.Unmarshal(resp)
			if err != nil {
				return err
			}
			// TODO: hash shard need to merge all shard in future

			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return &entry, nil
}

const maxLocalDataObjectIndexEntries = 4096

// VisitLocalDataObjectStats visits the visible data objects in an already
// subscribed local partition. Placement callers must fall back if the
// snapshot is unavailable, or if the metadata walk would exceed its budget.
func (tbl *txnTableDelegate) VisitLocalDataObjectStats(
	ctx context.Context, snapshot timestamp.Timestamp, limit int, visit func(objectio.ObjectStats) bool,
) bool {
	if ctx.Err() != nil || tbl.combined.is || tbl.shard.is || snapshot.IsEmpty() ||
		!snapshot.Equal(tbl.origin.db.op.SnapshotTS()) {
		return false
	}
	t := tbl.origin
	ps, subscribed, _, pending := t.eng.(*Engine).PushClient().getSubscribedSnapshotForPKCheck(
		ctx, uint64(t.accountId), t.db.databaseId, t.tableId,
	)
	if !subscribed {
		return false
	}
	if ready, _ := canServeTableSnapshotWithPending(ps, snapshot, pending); !ready {
		return false
	}
	// The immutable state's index length includes invisible entries that
	// NewObjectsIter may skip internally. Bound that work as well.
	if ps.ApproxDataObjectsNum() > maxLocalDataObjectIndexEntries || ps.ApproxInMemRows() > limit {
		return false
	}
	ts := types.TimestampToTS(snapshot)
	rows := ps.NewRowsIter(ts, nil, false)
	defer rows.Close()
	if rows.Next() {
		return false
	}
	objects, err := ps.NewObjectsIter(ts, true, false)
	if err != nil {
		return false
	}
	defer objects.Close()
	for n := 0; ctx.Err() == nil && objects.Next(); n++ {
		if n >= limit || !visit(objects.Entry().ObjectStats) {
			return false
		}
	}
	return ctx.Err() == nil
}

func (tbl *txnTableDelegate) GetNonAppendableObjectStats(ctx context.Context) ([]objectio.ObjectStats, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.GetNonAppendableObjectStats(ctx)
	}

	is, err := tbl.isLocal()
	if err != nil {
		return nil, err
	}
	if is {
		return tbl.origin.GetNonAppendableObjectStats(
			ctx,
		)
	}

	var stats []objectio.ObjectStats
	err = tbl.forwardRead(
		ctx,
		shardservice.ReadVisibleObjectStats,
		func(*shardservice.ReadRequest) {},
		func(resp []byte) error {
			if len(resp)%objectio.ObjectStatsLen != 0 {
				panic("invalid resp")
			}
			size := len(resp) / objectio.ObjectStatsLen
			stats = make([]objectio.ObjectStats, size)
			for i := range size {
				stats[i].UnMarshal(resp[i*objectio.ObjectStatsLen:])
			}

			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return stats, nil
}

func (tbl *txnTableDelegate) ValidatedCatalogKind() (string, bool) {
	if tbl.combined.is {
		return tbl.combined.tbl.primary.ValidatedCatalogKind()
	}
	return tbl.origin.ValidatedCatalogKind()
}

func (tbl *txnTableDelegate) TableDefs(
	ctx context.Context,
) ([]engine.TableDef, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.TableDefs(ctx)
	}
	return tbl.origin.TableDefs(ctx)
}

func (tbl *txnTableDelegate) GetTableDef(
	ctx context.Context,
) *plan.TableDef {
	if tbl.combined.is {
		return tbl.combined.tbl.GetTableDef(ctx)
	}
	return tbl.origin.GetTableDef(ctx)
}

func (tbl *txnTableDelegate) CopyTableDef(
	ctx context.Context,
) *plan.TableDef {
	if tbl.combined.is {
		return tbl.combined.tbl.CopyTableDef(ctx)
	}
	return tbl.origin.CopyTableDef(ctx)
}

func (tbl *txnTableDelegate) GetPrimaryKeys(
	ctx context.Context,
) ([]*engine.Attribute, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.GetPrimaryKeys(ctx)
	}
	return tbl.origin.GetPrimaryKeys(ctx)
}

func (tbl *txnTableDelegate) Write(
	ctx context.Context,
	bat *batch.Batch,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.Write(ctx, bat)
	}
	return tbl.origin.Write(ctx, bat)
}

func (tbl *txnTableDelegate) Delete(
	ctx context.Context,
	bat *batch.Batch,
	name string,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.Delete(ctx, bat, name)
	}
	return tbl.origin.Delete(ctx, bat, name)
}

func (tbl *txnTableDelegate) SoftDeleteObject(ctx context.Context, objID *objectio.ObjectId, isTombstone bool) error {
	if tbl.combined.is {
		// For combined table, we need to handle it differently
		// For now, delegate to origin
		return tbl.origin.SoftDeleteObject(ctx, objID, isTombstone)
	}
	return tbl.origin.SoftDeleteObject(ctx, objID, isTombstone)
}

func (tbl *txnTableDelegate) AddTableDef(
	ctx context.Context,
	def engine.TableDef,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.AddTableDef(ctx, def)
	}
	return tbl.origin.AddTableDef(ctx, def)
}

func (tbl *txnTableDelegate) DelTableDef(
	ctx context.Context,
	def engine.TableDef,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.DelTableDef(ctx, def)
	}
	return tbl.origin.DelTableDef(ctx, def)
}

func (tbl *txnTableDelegate) AlterTable(
	ctx context.Context,
	c *engine.ConstraintDef,
	reqs []*api.AlterTableReq,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.AlterTable(ctx, c, reqs)
	}
	return tbl.origin.AlterTable(ctx, c, reqs)
}

func (tbl *txnTableDelegate) UpdateConstraint(
	ctx context.Context,
	c *engine.ConstraintDef,
) error {
	if tbl.combined.is {
		return tbl.combined.tbl.UpdateConstraint(ctx, c)
	}
	return tbl.origin.UpdateConstraint(ctx, c)
}

func (tbl *txnTableDelegate) RenameAsReplacement(ctx context.Context, source engine.Relation) error {
	return tbl.origin.RenameAsReplacement(ctx, source)
}

// GetPhysicalWriteTableIDs returns the table IDs whose active workspace
// entries belong to this relation. Combined current relations may route DML
// to physical members rather than the logical root.
func (tbl *txnTableDelegate) GetPhysicalWriteTableIDs(ctx context.Context) ([]uint64, error) {
	if tbl == nil || tbl.origin == nil {
		return nil, moerr.NewInternalError(ctx, "cannot establish physical write table membership: missing relation")
	}
	if tbl.combined.is {
		return tbl.combined.tbl.physicalWriteTableIDs(ctx, tbl.origin.GetDBID(ctx), tbl.origin.GetTableID(ctx))
	}
	return tbl.origin.GetPhysicalWriteTableIDs(ctx)
}

func (tbl *txnTableDelegate) GetTableID(
	ctx context.Context,
) uint64 {
	if tbl.combined.is {
		return tbl.combined.tbl.GetTableID(ctx)
	}
	return tbl.origin.GetTableID(ctx)
}

func (tbl *txnTableDelegate) GetTableIdentity() defines.TableIdentity {
	if tbl.combined.is {
		return tbl.combined.tbl.GetTableIdentity()
	}
	return tbl.origin.GetTableIdentity()
}

func (tbl *txnTableDelegate) GetTableName() string {
	if tbl.combined.is {
		return tbl.combined.tbl.GetTableName()
	}
	return tbl.origin.GetTableName()
}

func (tbl *txnTableDelegate) GetDBID(
	ctx context.Context,
) uint64 {
	if tbl.combined.is {
		return tbl.combined.tbl.GetDBID(ctx)
	}
	return tbl.origin.GetDBID(ctx)
}

func (tbl *txnTableDelegate) TableColumns(
	ctx context.Context,
) ([]*engine.Attribute, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.TableColumns(ctx)
	}
	return tbl.origin.TableColumns(ctx)
}

func (tbl *txnTableDelegate) MaxAndMinValuesUsePlannerColumns() bool {
	return !tbl.combined.is && tbl.origin.MaxAndMinValuesUsePlannerColumns()
}

func (tbl *txnTableDelegate) MaxAndMinValues(
	ctx context.Context,
) ([][2]any, []uint8, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.MaxAndMinValues(ctx)
	}
	return tbl.origin.MaxAndMinValues(ctx)
}

func (tbl *txnTableDelegate) GetEngineType() engine.EngineType {
	if tbl.combined.is {
		return tbl.combined.tbl.GetEngineType()
	}
	return tbl.origin.GetEngineType()
}

func (tbl *txnTableDelegate) GetProcess() any {
	if tbl.combined.is {
		return tbl.combined.tbl.GetProcess()
	}
	return tbl.origin.GetProcess()
}

func (tbl *txnTableDelegate) GetExtraInfo() *api.SchemaExtra {
	return tbl.origin.extraInfo
}

func (tbl *txnTableDelegate) GetFlushTS(
	ctx context.Context,
) (types.TS, error) {
	if tbl.combined.is {
		return tbl.combined.tbl.GetFlushTS(ctx)
	}
	return tbl.origin.GetFlushTS(ctx)
}

func (tbl *txnTableDelegate) NewRelationHandle() engine.Relation {
	handle := &txnTableDelegate{
		reusableHandle: true,
		isMock:         tbl.isMock,
		cacheKey: genTableKey(
			tbl.origin.accountId,
			tbl.origin.tableName,
			tbl.origin.db.databaseId,
			tbl.origin.db.databaseName,
		),
	}
	handle.bindCanonical(tbl)
	if tbl.isMock {
		handle.isLocal = tbl.isLocal
	} else {
		handle.isLocal = handle.isLocalFunc
	}
	return handle
}

func (tbl *txnTableDelegate) Reset(op client.TxnOperator) error {
	if !tbl.reusableHandle {
		return moerr.NewInternalErrorNoCtx("cannot reset a shared relation; use an exclusive relation handle")
	}
	txn, err := txnIsValid(op)
	if err != nil {
		return err
	}
	if txn == nil {
		return moerr.NewInternalErrorNoCtx("relation handle requires a disttae transaction workspace")
	}
	if txn.proc == nil {
		return moerr.NewInternalErrorNoCtx("transaction process is nil when resetting relation handle")
	}
	key := genTableKey(
		tbl.origin.accountId,
		tbl.origin.tableName,
		tbl.origin.db.databaseId,
		tbl.origin.db.databaseName,
	)
	openSys := tbl.origin.db.databaseId == catalog.MO_CATALOG_ID &&
		catalog.IsSystemTableByName(tbl.origin.tableName)
	if !openSys && txn.tableOps != nil {
		if txn.tableOps.existAndDeleted(key) {
			return moerr.NewNoSuchTable(
				txn.proc.Ctx,
				tbl.origin.db.databaseName,
				tbl.origin.tableName,
			)
		}
		if created := txn.tableOps.existAndActive(key); created != nil {
			created.proc.Store(txn.proc)
			return tbl.bindRelation(created)
		}
	}
	if txn.tableCache != nil {
		if value, ok := txn.tableCache.Load(tbl.cacheKey); ok {
			canonical := value.(*txnTableDelegate)
			if canonical.origin.lastTS.Equal(op.SnapshotTS()) {
				canonical.origin.proc.Store(txn.proc)
				tbl.bindCanonical(canonical)
				return nil
			}
		}
		if canonical := txn.getCachedTableByKey(txn.proc.Ctx, key, tbl.cacheKey); canonical != nil {
			canonical.origin.proc.Store(txn.proc)
			tbl.bindCanonical(canonical)
			return nil
		}
	}

	return tbl.resetFromCatalog(op, txn)
}

// Keep the cache-miss path separate so its transaction-local database can
// escape only when a new canonical relation actually has to be constructed.
func (tbl *txnTableDelegate) resetFromCatalog(
	op client.TxnOperator,
	txn *Transaction,
) error {
	db := *tbl.origin.db
	db.op = op
	ctx := defines.AttachAccountId(txn.proc.Ctx, tbl.origin.accountId)
	rel, err := db.relation(ctx, tbl.origin.tableName, txn.proc)
	if err != nil {
		return err
	}
	if rel == nil {
		return moerr.NewNoSuchTable(
			ctx,
			tbl.origin.db.databaseName,
			tbl.origin.tableName,
		)
	}
	return tbl.bindRelation(rel)
}

func (tbl *txnTableDelegate) bindRelation(rel engine.Relation) error {
	switch canonical := rel.(type) {
	case *txnTableDelegate:
		tbl.bindCanonical(canonical)
	case *txnTable:
		tbl.bindCanonical(&txnTableDelegate{origin: canonical})
	default:
		return moerr.NewInternalErrorNoCtxf("unexpected disttae relation type %T", rel)
	}
	return nil
}

func (tbl *txnTableDelegate) bindCanonical(canonical *txnTableDelegate) {
	tbl.origin = canonical.origin
	tbl.parent = canonical.parent
	tbl.shard = canonical.shard
	tbl.combined = canonical.combined
}

func (tbl *txnTableDelegate) isLocalFunc() (bool, error) {
	if !tbl.shard.is || // is not sharding table
		!tbl.shard.service.Config().Enable || // sharding not enabled
		!tbl.shard.is || // sharding not enabled
		(tbl.shard.policy == shard.Policy_Partition && tbl.origin.tableId == tbl.shard.tableID) { // partition table self.
		return true, nil
	}

	return tbl.hasAllLocalReplicas() // all shard replicas on local
}

func (tbl *txnTableDelegate) hasAllLocalReplicas() (bool, error) {
	return tbl.shard.service.HasLocalReplica(
		tbl.shard.tableID,
		tbl.origin.tableId,
	)
}

// Service fanout joins failures in encounter order. Preserve that primary
// cause's identity for the engine's direct typed-error classifiers; later
// failures remain diagnostics, never a reason to promote a later retry.
func primaryShardReadError(ctx context.Context, err error) error {
	for current := err; current != nil; {
		switch wrapped := current.(type) {
		case interface{ Unwrap() []error }:
			var primary error
			for _, cause := range wrapped.Unwrap() {
				selected := primaryShardReadError(ctx, cause)
				if selected == nil {
					continue
				}
				if primary == nil {
					primary = selected
				} else {
					logutil.Warn("secondary shard read failure", zap.Error(selected))
				}
			}
			if primary != nil {
				return primary
			}
			return err
		case interface{ Unwrap() error }:
			current = wrapped.Unwrap()
		default:
			current = nil
		}
	}
	var typed *moerr.Error
	if errors.As(err, &typed) {
		return typed
	}
	if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
		return cause
	}
	return err
}

func (tbl *txnTableDelegate) getReadRequest(
	ctx context.Context,
	method int,
	apply func([]byte) error,
) (shardservice.ReadRequest, error) {
	processInfo, err := tbl.origin.proc.Load().BuildProcessInfo(
		tbl.origin.createSql,
	)
	if err != nil {
		return shardservice.ReadRequest{}, err
	}

	createdInTx, err := tbl.origin.isCreatedInTxn(ctx)
	if err != nil {
		return shardservice.ReadRequest{}, err
	}

	return shardservice.ReadRequest{
		TableID: tbl.shard.tableID,
		Method:  method,
		Param: shard.ReadParam{
			Process: processInfo,
			TxnTable: shard.TxnTable{
				DatabaseID:   tbl.origin.db.databaseId,
				DatabaseName: tbl.origin.db.databaseName,
				AccountID:    uint64(tbl.origin.accountId),
				TableName:    tbl.origin.tableName,
				CreatedInTxn: createdInTx,
			},
		},
		Apply: apply,
	}, nil
}

func (tbl *txnTableDelegate) getPartitionIndexesTables(
	proc *process.Process,
) ([]engine.Relation, error) {
	ps := proc.GetPartitionService()
	metadata, err := ps.GetPartitionMetadata(
		proc.Ctx,
		tbl.parent.GetTableID(proc.Ctx),
		proc.GetTxnOperator(),
	)
	if err != nil {
		return nil, err
	}

	e := tbl.origin.db.getEng()
	idx := -1
	for i, indexID := range tbl.parent.GetExtraInfo().IndexTables {
		if indexID == tbl.origin.tableId {
			idx = i
			break
		}
	}
	if idx == -1 {
		panic("BUG: index table not found in main table")
	}

	relations := make([]engine.Relation, 0, len(metadata.Partitions))
	for _, p := range metadata.Partitions {
		_, _, r, err := e.GetRelationById(
			proc.Ctx,
			proc.GetTxnOperator(),
			p.PartitionID,
		)
		if err != nil {
			return nil, err
		}

		_, _, r, err = e.GetRelationById(
			proc.Ctx,
			proc.GetTxnOperator(),
			r.GetExtraInfo().IndexTables[idx],
		)
		if err != nil {
			return nil, err
		}
		relations = append(relations, r)
	}
	return relations, nil
}

func (tbl *txnTableDelegate) IsPartitionIndexTable() bool {
	return tbl.parent != nil &&
		features.IsPartitioned(tbl.parent.GetExtraInfo().FeatureFlag)
}

// Just for UT.
func (tbl *txnTableDelegate) mockForwardRead(
	ctx context.Context,
	method int,
	request shardservice.ReadRequest,
) ([]byte, error) {

	handles := map[int]shardservice.ReadFunc{
		shardservice.ReadRows:                     HandleShardingReadRows,
		shardservice.ReadSize:                     HandleShardingReadSize,
		shardservice.ReadStats:                    HandleShardingReadStatus,
		shardservice.ReadApproxObjectsNum:         HandleShardingReadApproxObjectsNum,
		shardservice.ReadRanges:                   HandleShardingReadRanges,
		shardservice.ReadGetColumMetadataScanInfo: HandleShardingReadGetColumMetadataScanInfo,
		shardservice.ReadBuildReader:              HandleShardingReadBuildReader,
		shardservice.ReadPrimaryKeysMayBeModified: HandleShardingReadPrimaryKeysMayBeModified,
		shardservice.ReadPrimaryKeysMayBeUpserted: HandleShardingReadPrimaryKeysMayBeUpserted,
		shardservice.ReadMergeObjects:             HandleShardingReadMergeObjects,
		shardservice.ReadVisibleObjectStats:       HandleShardingReadVisibleObjectStats,
		shardservice.ReadClose:                    HandleShardingReadClose,
		shardservice.ReadNext:                     HandleShardingReadNext,
		shardservice.ReadCollectTombstones:        HandleShardingReadCollectTombstones,
	}
	buf := morpc.NewBuffer()
	resp, err := handles[method](
		ctx,
		shard.TableShard{},
		tbl.origin.getEngine(),
		request.Param,
		tbl.origin.db.op.SnapshotTS(),
		buf,
	)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

func (tbl *txnTableDelegate) forwardRead(
	ctx context.Context,
	method int,
	setup func(*shardservice.ReadRequest),
	apply func([]byte) error,
) error {
	request, err := tbl.getReadRequest(
		ctx,
		method,
		apply,
	)
	if err != nil {
		return err
	}

	setup(&request)

	if tbl.isMock {
		res, err := tbl.mockForwardRead(ctx, method, request)
		if err != nil {
			return err
		}
		return apply(res)
	}

	shardID := uint64(0)
	switch tbl.shard.policy {
	case shard.Policy_Partition:
		// Partition sharding only send to the current shard. The partition table id
		// is the shard id
		shardID = tbl.origin.tableId
	default:
		// otherwise, we need send to all shards
	}

	err = tbl.shard.service.Read(
		ctx,
		request,
		shardservice.ReadOptions{}.
			ReadAt(tbl.origin.getTxn().op.SnapshotTS()).
			Shard(shardID),
	)
	if err != nil {
		return err
	}

	return nil
}

type shardingLocalReader struct {
	iteratePhase ReaderPhase
	closed       bool
	lrd          engine.Reader
	tblDelegate  *txnTableDelegate
	streamID     types.Uuid
	//relation data to distribute to remote CN which holds shard's partition state.
	remoteRelData         engine.RelData
	remoteTombApplyPolicy engine.TombstoneApplyPolicy
}

// TODO::
func MockShardingLocalReader() engine.Reader {
	return &shardingLocalReader{}
}

func (r *shardingLocalReader) Read(
	ctx context.Context,
	cols []string,
	expr *plan.Expr,
	mp *mpool.MPool,
	bat *batch.Batch,
) (isEnd bool, err error) {
	defer func() {
		err = primaryShardReadError(ctx, err)
		if err != nil {
			bat.CleanOnlyData()
		}
		if err != nil || isEnd {
			r.close()
		}
	}()

	for {

		switch r.iteratePhase {
		case InLocal:
			if r.lrd != nil {
				isEnd, err = r.lrd.Read(ctx, cols, expr, mp, bat)
				if err != nil {
					return
				}
				if !isEnd {
					return
				}
			}
			if r.remoteRelData == nil || r.remoteRelData.DataCnt() == 0 {
				r.iteratePhase = InEnd
				return
			}
			relData, err := r.remoteRelData.MarshalBinary()
			if err != nil {
				return false, err
			}
			err = r.tblDelegate.forwardRead(
				ctx,
				shardservice.ReadBuildReader,
				func(request *shardservice.ReadRequest) {
					param := &request.Param
					param.ReaderBuildParam.RelData = relData
					param.ReaderBuildParam.Expr = expr
					param.ReaderBuildParam.TombstoneApplyPolicy = int32(r.remoteTombApplyPolicy)
				},
				func(resp []byte) error {
					if len(resp) != len(r.streamID) {
						return moerr.NewInvalidInput(ctx, "invalid sharded reader UUID")
					}
					r.streamID = types.DecodeUuid(resp)

					return nil
				},
			)
			if err != nil {
				return false, err
			}
			r.iteratePhase = InRemote
		case InRemote:
			err = r.tblDelegate.forwardRead(
				ctx,
				shardservice.ReadNext,
				func(request *shardservice.ReadRequest) {
					param := &request.Param
					param.ReadNextParam.Uuid = types.EncodeUuid(&r.streamID)
					param.ReadNextParam.Columns = cols
				},
				func(resp []byte) error {
					if cause := context.Cause(ctx); cause != nil {
						return cause
					}
					if len(resp) == 0 || resp[0] > 1 {
						return moerr.NewInvalidInput(ctx, "invalid sharded reader end flag")
					}
					isEnd = types.DecodeBool(resp)
					if isEnd {
						return nil
					}
					if len(resp) < 5 {
						return moerr.NewInvalidInput(ctx, "truncated sharded reader batch size")
					}
					length := types.DecodeUint32(resp[1:5])
					if uint64(length) > uint64(len(resp)-5) {
						return moerr.NewInvalidInput(ctx, "truncated sharded reader batch")
					}
					var decoded batch.Batch
					defer decoded.Clean(nil)
					if decodeErr := decoded.UnmarshalBinaryWithAnyMp(resp[5:5+int(length)], nil); decodeErr != nil {
						return moerr.NewInvalidInputf(ctx, "invalid sharded reader batch: %v", decodeErr)
					}
					if len(decoded.Vecs) != len(cols) {
						return moerr.NewInvalidInput(ctx, "invalid sharded reader column count")
					}
					if lengthErr := decoded.CheckLength(); lengthErr != nil {
						return moerr.NewInvalidInputf(ctx, "invalid sharded reader columns: %v", lengthErr)
					}
					// The callback owns the response only until it returns. Clone
					// into the destination's existing account before release.
					return bat.CopyFrom(ctx, &decoded, mp)
				},
			)
			if err != nil {
				return false, err
			}
			if isEnd {
				r.iteratePhase = InEnd
			}
			return
		case InEnd:
			return true, nil
		}

	}

}

func (r *shardingLocalReader) Close() error {
	return r.close()
}

func (r *shardingLocalReader) close() error {
	if !r.closed {
		if r.lrd != nil {
			r.lrd.Close()
		}
		if r.remoteRelData != nil {
			ctx, cancel := context.WithTimeoutCause(context.Background(), time.Second*10, moerr.CauseShardingLocalReader)
			defer cancel()

			err := r.tblDelegate.forwardRead(
				ctx,
				shardservice.ReadClose,
				func(request *shardservice.ReadRequest) {
					param := &request.Param
					param.ReadCloseParam.Uuid = types.EncodeUuid(&r.streamID)
				},
				func(resp []byte) error {

					return nil
				},
			)
			if err != nil {
				return moerr.AttachCause(ctx, err)
			}
		}
		r.closed = true
	}
	return nil
}

func (r *shardingLocalReader) SetOrderBy(orderby []*plan.OrderBySpec) {
}

func (r *shardingLocalReader) SetIndexParam(param *plan.IndexReaderParam) {
}

func (r *shardingLocalReader) GetOrderBy() []*plan.OrderBySpec {
	return nil
}

func (r *shardingLocalReader) SetFilterZM(zm objectio.ZoneMap) {
}
