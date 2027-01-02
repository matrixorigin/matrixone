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

package deletion

import (
	"slices"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/reuse"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/sql/colexec"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

var _ vm.Operator = new(Deletion)

// make it mutable in ut
var (
	flushThreshold = 5 * mpool.MB
)

// SetCNFlushDeletesThreshold update threshold to n MB
func SetCNFlushDeletesThreshold(n int) {
	flushThreshold = n * mpool.MB
}

type BatchPool struct {
	pools []*batch.Batch
}

func (pool *BatchPool) put(bat *batch.Batch) {
	pool.pools = append(pool.pools, bat)
}

func (pool *BatchPool) get() *batch.Batch {
	if len(pool.pools) == 0 {
		return nil
	}
	bat := pool.pools[0]
	pool.pools = pool.pools[1:]
	return bat
}

// for now, we won't do compaction for cn block
type container struct {
	blockId_bitmap                       map[types.Blockid]*nulls.Nulls
	partitionId_blockId_rowIdBatch       map[int]map[types.Blockid]*batch.Batch // PartitionId -> blockId -> RowIdBatch
	partitionId_tombstoneObjectStatsBats map[int][]*batch.Batch                 // PartitionId -> tombstone object stats
	// don't flush cn block rowId and rawBatch
	// we just do compaction for cn block in the
	// future
	blockId_type   map[types.Blockid]int8
	batch_size     uint32
	deleted_length uint32
	pool           *BatchPool
	// debug_len      uint32

	state        vm.CtrState
	resBat       *batch.Batch
	source       engine.Relation
	affectedRows uint64
}
type Deletion struct {
	delegated bool
	input     vm.CallResult
	ctr       container
	DeleteCtx *DeleteCtx

	// for delete filter below
	// mp[segmentId] = 1 => txnWorkSpace,mp[segmentId] = 2 => CN Block
	SegmentMap   map[string]int32
	RemoteDelete bool
	IBucket      uint32
	Nbucket      uint32

	vm.OperatorBase
}

func (deletion *Deletion) GetOperatorBase() *vm.OperatorBase {
	return &deletion.OperatorBase
}

func init() {
	reuse.CreatePool[Deletion](
		func() *Deletion {
			return &Deletion{}
		},
		func(a *Deletion) {
			*a = Deletion{}
		},
		reuse.DefaultOptions[Deletion]().
			WithEnableChecker(),
	)
}

func (deletion Deletion) TypeName() string {
	return opName
}

func NewArgument() *Deletion {
	return reuse.Alloc[Deletion](nil)
}

func (deletion *Deletion) Release() {
	if deletion != nil {
		reuse.Free[Deletion](deletion, nil)
	}
}

type DeleteCtx struct {
	CanTruncate     bool
	RowIdIdx        int // The array index position of the rowid column
	Ref             *plan.ObjectRef
	AddAffectedRows bool // for hidden table, should not update affect Rows
	PrimaryKeyIdx   int

	Engine engine.Engine
}

func (deletion *Deletion) Reset(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &deletion.ctr
	ctr.state = vm.Build
	if deletion.RemoteDelete {
		for k := range ctr.blockId_bitmap {
			delete(ctr.blockId_bitmap, k)
		}
		for pidx, blockidRowidbatch := range ctr.partitionId_blockId_rowIdBatch {
			for blkid, bat := range blockidRowidbatch {
				if bat != nil {
					bat.Clean(proc.GetMPool())
				}
				delete(blockidRowidbatch, blkid)
			}
			delete(ctr.partitionId_blockId_rowIdBatch, pidx)
		}

		for pIdx, bats := range ctr.partitionId_tombstoneObjectStatsBats {
			for _, bat := range bats {
				if bat != nil {
					bat.Clean(proc.GetMPool())
				}
			}
			delete(ctr.partitionId_tombstoneObjectStatsBats, pIdx)
		}

		for blkid := range ctr.blockId_type {
			delete(ctr.blockId_type, blkid)
		}
		for _, bat := range ctr.pool.pools {
			bat.Clean(proc.GetMPool())
		}
		ctr.pool.pools = ctr.pool.pools[:0]
	}

	if ctr.resBat != nil {
		ctr.resBat.CleanOnlyData()
	}

	ctr.batch_size = 0
	ctr.deleted_length = 0
}

// delete from t1 using t1 join t2 on t1.a = t2.a;
func (deletion *Deletion) Free(proc *process.Process, pipelineFailed bool, err error) {
	ctr := &deletion.ctr
	if deletion.RemoteDelete {
		deletion.SegmentMap = nil
		ctr.blockId_bitmap = nil
		ctr.partitionId_blockId_rowIdBatch = nil
		ctr.partitionId_tombstoneObjectStatsBats = nil
		ctr.blockId_type = nil
		ctr.pool = nil
	}

	if ctr.resBat != nil {
		ctr.resBat.Clean(proc.GetMPool())
		ctr.resBat = nil
	}

	ctr.source = nil
}

func (deletion *Deletion) ExecProjection(proc *process.Process, input *batch.Batch) (*batch.Batch, error) {
	return input, nil
}

func (deletion *Deletion) GetAffectedRows() uint64 {
	return deletion.ctr.affectedRows
}

func (deletion *Deletion) SplitBatch(proc *process.Process, srcBat *batch.Batch, analyzer process.Analyzer) error {
	delCtx := deletion.DeleteCtx
	if err := collectBatchInfo(proc, deletion, srcBat, delCtx.RowIdIdx, 0, delCtx.PrimaryKeyIdx); err != nil {
		return err
	}
	if deletion.ctr.batch_size >= uint32(flushThreshold) {
		size, err := deletion.ctr.flush(proc, analyzer)
		if err != nil {
			return err
		}
		deletion.ctr.batch_size -= size
	}
	return nil
}

func (ctr *container) flush(proc *process.Process, analyzer process.Analyzer) (uint32, error) {

	fs, err := colexec.GetSharedFSFromProc(proc)
	if err != nil {
		return 0, err
	}

	resSize := uint32(0)
	for pidx, blockId_rowIdBatch := range ctr.partitionId_blockId_rowIdBatch {
		blkids := make([]types.Blockid, 0, len(blockId_rowIdBatch))
		for blkid := range blockId_rowIdBatch {
			//Don't flush rowids belong to uncommitted cn block and raw data batch in txn's workspace.
			if ctr.blockId_type[blkid] == DeletionOnTxnUnCommit {
				continue
			}
			blkids = append(blkids, blkid)
		}

		var (
			err       error
			statsList []objectio.ObjectStats
			s3writer  *colexec.CNS3Writer
		)

		defer func() {
			if s3writer != nil {
				s3writer.Close()
			}
		}()

		slices.SortFunc(blkids, func(a, b types.Blockid) int {
			return a.Compare(&b)
		})
		for _, blkid := range blkids {
			bat := blockId_rowIdBatch[blkid]

			if s3writer == nil {
				pkType := *bat.Vecs[1].GetType()
				s3writer = colexec.NewCNS3TombstoneWriter(proc.Mp(), fs, pkType, -1)
			}

			if err = s3writer.Write(proc.Ctx, bat); err != nil {
				return 0, err
			}

			resSize += uint32(bat.Size())
			bat.CleanOnlyData()
			ctr.pool.put(bat)
			delete(blockId_rowIdBatch, blkid)
		}

		if s3writer == nil {
			continue
		}

		crs := analyzer.GetOpCounterSet()
		newCtx := perfcounter.AttachS3RequestKey(proc.Ctx, crs)
		if statsList, err = process.MeasureFilesystemWait(analyzer, func() ([]objectio.ObjectStats, error) {
			return s3writer.Sync(newCtx)
		}); err != nil {
			return 0, err
		}

		for _, stats := range statsList {
			bat := batch.New([]string{catalog.ObjectMeta_ObjectStats})
			bat.SetVector(0, vector.NewVec(types.T_text.ToType()))
			if err = vector.AppendBytes(
				bat.GetVector(0), stats.Marshal(), false, proc.GetMPool()); err != nil {
				return 0, err
			}

			bat.SetRowCount(bat.Vecs[0].Length())
			ctr.partitionId_tombstoneObjectStatsBats[pidx] =
				append(ctr.partitionId_tombstoneObjectStatsBats[pidx], bat)
		}
	}
	return resSize, nil
}

// collectBatchInfo groups unique row IDs and their keys for remote deletion.
func collectBatchInfo(proc *process.Process, deletion *Deletion, src *batch.Batch, rowIdIdx, pIdx, pkIdx int) error {
	ctr := &deletion.ctr
	mp := proc.Mp()
	ids := src.Vecs[rowIdIdx]
	keys := src.Vecs[pkIdx]
	blocks := ctr.partitionId_blockId_rowIdBatch[pIdx]
	var tableID uint64
	var txnID []byte
	if deletion.DeleteCtx != nil && deletion.DeleteCtx.Ref != nil {
		tableID = uint64(deletion.DeleteCtx.Ref.Obj)
	}
	if txnOp := proc.GetTxnOperator(); txnOp != nil {
		txnID = txnOp.Txn().ID
	}
	for i, id := range vector.MustFixedColWithTypeCheck[types.Rowid](ids) {
		if ids.IsNull(uint64(i)) || uint32(id.GetBlockOffset())%deletion.Nbucket != deletion.IBucket {
			continue
		}
		block := id.CloneBlockID()
		offset := uint64(id.GetRowOffset())
		seen := ctr.blockId_bitmap[block]
		if seen == nil {
			seen = nulls.NewWithSize(int(options.DefaultBlockMaxRows))
			ctr.blockId_bitmap[block] = seen
		}
		if seen.Contains(offset) {
			continue
		}
		dst := blocks[block]
		if dst == nil {
			if blocks == nil {
				blocks = make(map[types.Blockid]*batch.Batch)
				ctr.partitionId_blockId_rowIdBatch[pIdx] = blocks
			}
			dst = ctr.pool.get()
			if dst == nil {
				dst = makeDelBatch(*keys.GetType())
			}
			blocks[block] = dst
			segment := id.CloneSegmentID()
			kind := int8(DeletionOnCommitted)
			if colexec.IsDeletionOnTxnUnCommit(deletion.SegmentMap, &segment, tableID, txnID) {
				kind = DeletionOnTxnUnCommit
			}
			ctr.blockId_type[block] = kind
		}
		// Publish only complete row/key pairs. The size delta matches the bytes
		// subtracted by flush without rescanning previously buffered blocks.
		before := dst.Size()
		if err := appendDeleteRow(dst, id, keys, int64(i), mp); err != nil {
			return err
		}
		seen.Add(offset)
		ctr.deleted_length++
		ctr.batch_size += uint32(dst.Size() - before)
	}
	return nil
}

func appendDeleteRow(dst *batch.Batch, id types.Rowid, keys *vector.Vector, row int64, mp *mpool.MPool) error {
	ids, pk := dst.Vecs[0], dst.Vecs[1]
	prevID := ids.MakeAppendCheckpoint()
	if err := vector.AppendFixed(ids, id, false, mp); err != nil {
		return vector.JoinAppendRollbackError(err, ids.RollbackAppend(prevID, 1))
	}
	prevKey := pk.MakeAppendCheckpoint()
	if err := pk.UnionOne(keys, row, mp); err != nil {
		err = vector.JoinAppendRollbackError(err, ids.RollbackAppend(prevID, 1))
		return vector.JoinAppendRollbackError(err, pk.RollbackAppend(prevKey, 1))
	}
	dst.SetRowCount(ids.Length())
	return nil
}

func makeDelBatch(pkType types.Type) *batch.Batch {
	bat := batch.New([]string{catalog.Row_ID, "pk"})
	bat.SetVector(0, vector.NewVec(types.T_Rowid.ToType()))
	bat.SetVector(1, vector.NewVec(pkType))
	return bat
}

func makeDelRemoteBatch() *batch.Batch {
	bat := batch.NewWithSize(5)
	bat.Attrs = []string{
		catalog.BlockMeta_Delete_ID,
		catalog.BlockMeta_DeltaLoc,
		catalog.BlockMeta_Type,
		catalog.BlockMeta_Partition,
		catalog.BlockMeta_Deletes_Length,
	}
	bat.SetVector(0, vector.NewVec(types.T_text.ToType()))
	bat.SetVector(1, vector.NewVec(types.T_text.ToType()))
	bat.SetVector(2, vector.NewVec(types.T_int8.ToType()))
	bat.SetVector(3, vector.NewVec(types.T_int32.ToType()))
	//bat.Vecs[4] is constant
	return bat
}
