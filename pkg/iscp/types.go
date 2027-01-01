// Copyright 2024 Matrix Origin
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

package iscp

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	iscpmeta "github.com/matrixorigin/matrixone/pkg/iscp/metadata"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/changebatch"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/cmd_util"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
	"github.com/tidwall/btree"
)

type ConsumerType int8

const (
	ConsumerType_IndexSync ConsumerType = iota
	ConsumerType_CNConsumer
	ConsumerType_MaterializedView

	ConsumerType_CustomizedStart = 1000
)

const (
	ISCPJobState_Invalid   = iscpmeta.StateInvalid
	ISCPJobState_Pending   = iscpmeta.StatePending
	ISCPJobState_Running   = iscpmeta.StateRunning
	ISCPJobState_Completed = iscpmeta.StateCompleted
	ISCPJobState_Error     = iscpmeta.StateError
	ISCPJobState_Canceled  = iscpmeta.StateCanceled
)

type DataRetriever interface {
	Next() (iscpData *ISCPData)
	UpdateWatermark(ctx context.Context, cnUUID string, txn client.TxnOperator) error
	GetDataType() int8
	GetAccountID() uint32
	GetTableID() uint64
	// GetToTS is the upper bound of the change range this iteration carries -- the same
	// value UpdateWatermark persists. It is the data version an index generation built from
	// this data reflects, so a consumer can record it as the generation's build_ts.
	//
	// Deliberately NOT the consumer's own transaction SnapshotTS, which is >= this and would
	// claim coverage of changes committed after the range was collected but not applied.
	GetToTS() types.TS
}

// In an iteration, the table's data is propagated downstream.
// A newly created job will immediately trigger an iteration.
// Subsequent iterations are triggered according to the job's configuration.
// In an iteration, data is collected via CollectChanges and distributed to consumers through data retrievers.
// A single iteration can correspond to multiple consumers.
/*
              +--------------------+
              |   Source Table     |
              |  data [from, to]   |
              +--------+-----------+
                       |
               [Read a data batch]
                       |
        +--------------+--------------+--------------+
        |                             |              |
   +----v----+                  +-----v----+    +-----v----+
   |Consumer1|                  |Consumer2 |    |Consumer3 |
   | .Next() |                  | .Next()  |    | .Next()  |
   +---------+                  +----------+    +----------+
        |                             |              |
  Receives batch               Receives batch   Receives batch

*/

type IterationContext struct {
	reservation  *iterationReservation
	accountID    uint32
	tableID      uint64
	sourceTables []TableInfo
	// Index reads keep their own range and batch layout.
	indexJob bool
	budget   iterationRowBudget
	jobNames []string
	jobIDs   []uint64
	lsn      []uint64
	stages   []int8
	fromTS   types.TS
	toTS     types.TS
}

type ISCPData struct {
	refcnt refs.Count

	// SourceTableID identifies the source relation that produced this batch.
	// Zero preserves the legacy single-table shape.
	SourceTableID uint64
	insertBatch   *AtomicBatch
	deleteBatch   *AtomicBatch
	noMoreData    bool
	err           error
}

const (
	JobStage_Init    = iscpmeta.StageInit
	JobStage_Running = iscpmeta.StageRunning
)

// atomicInitLifecycleVersion marks generations whose InitSQL effects and
// Init -> Running transition share one transaction. Persist it at registration,
// before an executor can recover the fresh row. An absent/zero value cannot
// establish that guarantee for an existing Init row.
const atomicInitLifecycleVersion uint64 = 1

type JobStatus struct {
	LSN              uint64
	Stage            int8
	LifecycleVersion uint64 `json:",omitempty"`
	TaskID           uint64
	From             types.TS
	To               types.TS
	StartAt          types.TS
	EndAt            types.TS
	ErrorCode        int
	ErrorMsg         string
}

// Intra-System Change Propagation Task Executor
// iscp executor manages iterations, updates watermarks, and updates the iscp table.
type ISCPTaskExecutor struct {
	tables      *btree.BTreeG[*TableEntry]
	tableMu     sync.RWMutex
	mp          *mpool.MPool
	cnUUID      string
	txnEngine   engine.Engine
	cnTxnClient client.TxnClient
	// rootFS is the CN's root FileService (the one that resolves the LOCAL SSD
	// sub-service). Set by ISCPTaskExecutorFactory before Start(). Index CDC
	// consumers that spill to disk (e.g. fulltext2's tail) read it via
	// GetExecutorRuntime(cnUUID) to route scratch onto the fast LOCAL mount
	// instead of the OS temp dir. May be nil (tests / no LOCAL attached).
	rootFS fileservice.FileService

	iscpLogWm       types.TS
	prevISCPTableID uint64

	rpcHandleFn func(
		ctx context.Context,
		meta txn.TxnMeta,
		req *cmd_util.GetChangedTableListReq,
		resp *cmd_util.GetChangedTableListResp,
	) (func(), error) // for test
	option *ISCPExecutorOption

	ctx       context.Context
	cancel    context.CancelFunc
	ownerCtx  context.Context
	terminate context.CancelFunc

	worker Worker
	wg     sync.WaitGroup

	running   bool
	runningMu sync.Mutex

	runtimeMu        sync.Mutex
	fencedJobs       map[JobRuntimeKey]JobFence
	runningConsumers map[JobRuntimeKey]map[uint64]*RunningJobConsumer
}

type JobRuntimeKey struct {
	AccountID uint32
	TableID   uint64
	JobName   string
	JobID     uint64
}

type JobFence struct {
	ExpireAt time.Time
}

type RunningJobConsumer struct {
	key   JobRuntimeKey
	jobID uint64

	cancel          context.CancelFunc
	cancelRetriever func(error)
	done            chan struct{}
}

// Intra-System Change Propagation Job Entry
type JobEntry struct {
	tableInfo    *TableEntry
	jobName      string
	jobSpec      *TriggerSpec
	sourceTables []TableInfo
	jobID        uint64

	watermark          types.TS
	persistedWatermark types.TS
	state              int8
	stage              int8
	dropAt             types.Timestamp
	currentLSN         uint64
	reservation        *iterationReservation
	// consumerType selects both batch-layout compatibility and watermark flush
	// policy; the trigger-only jobSpec does not retain the consumer projection.
	consumerType       ConsumerType
	idleWatermarkStale bool
	// isIndexJob marks a ConsumerType_IndexSync job. It selects its own
	// range, may share an in-step read, and uses IndexFlushWatermarkInterval.
	isIndexJob bool
}

type JobKey struct {
	JobName string
	JobID   uint64
}

// Intra-System Change Propagation Table Entry
type TableEntry struct {
	exec      *ISCPTaskExecutor
	accountID uint32
	dbID      uint64
	tableID   uint64
	tableName string
	dbName    string
	jobs      map[JobKey]*JobEntry
	mu        sync.RWMutex
}

type JobID struct {
	DBName    string
	TableName string
	JobName   string
}

type JobSpec struct {
	Priority int8
	ConsumerInfo
	TriggerSpec
}

type Schedule struct {
	Interval time.Duration
	Share    bool
}

type TriggerSpec struct {
	JobType uint16
	Schedule
	// TargetRows opts this independent iteration into a soft source-change
	// row budget. Zero preserves the historical full-range behavior.
	TargetRows int
}

type ConsumerInfo struct {
	MVReference  *mvdefinition.Reference `json:",omitempty"`
	ConsumerType int8
	IndexName    string
	TableName    string
	DBName       string
	Columns      []string
	SrcTable     TableInfo
	// SrcTables contains all source relations for a logical job. SrcTable is
	// retained as the compatibility anchor for legacy single-table jobs.
	SrcTables  []TableInfo
	InitSQL    string
	RefreshSQL string
	// IncrementalSpec is a planner-produced JSON description for the
	// supported direct-column aggregate subset. Empty means full refresh.
	IncrementalSpec string
	// Only an explicit FORCE policy permits complete refresh after a failed delta.
	RefreshMethod string
}

type TableInfo struct {
	DBName    string
	DBID      uint64
	TableName string
	TableID   uint64
}

const MaxSourceTables = mvdefinition.MaxSources

func (info *ConsumerInfo) SourceTableInfos() []TableInfo {
	if info == nil {
		return nil
	}
	if len(info.SrcTables) == 0 {
		if info.SrcTable.TableID == 0 {
			return nil
		}
		return []TableInfo{info.SrcTable}
	}
	return info.SrcTables
}

type Consumer interface {
	Consume(context.Context, DataRetriever) error
}

type OutputType int8

const (
	OutputTypeSnapshot OutputType = iota
	OutputTypeTail
)

func (t OutputType) String() string {
	switch t {
	case OutputTypeSnapshot:
		return "Snapshot"
	case OutputTypeTail:
		return "Tail"
	default:
		return "usp output type"
	}
}

type RowType int

const (
	NoOp RowType = iota
	InsertRow
	DeleteRow
	UpsertRow
)

type RowIterator interface {
	Next() bool
	Row(ctx context.Context, row []any) error
	Close()
}

// AtomicBatch holds batches from [Tail_wip,...,Tail_done] or [Tail_done].
// These batches have atomicity
type AtomicBatch struct {
	Mp      *mpool.MPool
	Batches []*batch.Batch
	Rows    *btree.BTreeG[AtomicBatchRow]
	// Column names belong to the source relation, not to batch.Batch.
	Attrs []string
}

func NewAtomicBatch(mp *mpool.MPool) *AtomicBatch {
	opts := btree.Options{
		Degree: 64,
	}
	ret := &AtomicBatch{
		Mp:   mp,
		Rows: btree.NewBTreeGOptions(AtomicBatchRow.Less, opts),
	}
	return ret
}

type AtomicBatchRow struct {
	Ts     types.TS
	Pk     []byte
	Offset int
	Src    *batch.Batch
}

func (row AtomicBatchRow) Less(other AtomicBatchRow) bool {
	//ts asc
	if row.Ts.LT(&other.Ts) {
		return true
	}
	if row.Ts.GT(&other.Ts) {
		return false
	}
	//pk asc
	return bytes.Compare(row.Pk, other.Pk) < 0
}

func (bat *AtomicBatch) Append(
	packer *types.Packer,
	batch *batch.Batch,
	tsColIdx, compositedPkColIdx int,
) {

	if batch != nil {
		//ts columns
		tsVec := vector.MustFixedColWithTypeCheck[types.TS](batch.Vecs[tsColIdx])
		//composited pk columns
		var compositedPkBytes [][]byte
		if batch.Vecs[compositedPkColIdx].GetType().Oid == types.T_Rowid {
			rowids := vector.MustFixedColWithTypeCheck[types.Rowid](batch.Vecs[compositedPkColIdx])
			compositedPkBytes = make([][]byte, len(rowids))
			for i := range rowids {
				compositedPkBytes[i] = append([]byte(nil), rowids[i][:]...)
			}
		} else {
			compositedPkBytes = readutil.EncodePrimaryKeyVector(batch.Vecs[compositedPkColIdx], packer)
		}

		for i, pk := range compositedPkBytes {
			// if ts is constant, then tsVec[0] is the ts for all rows
			ts := tsVec[0]
			if i < len(tsVec) {
				ts = tsVec[i]
			}

			row := AtomicBatchRow{
				Ts:     ts,
				Pk:     pk,
				Offset: i,
				Src:    batch,
			}
			bat.Rows.Set(row)
		}

		bat.Batches = append(bat.Batches, batch)
	}
}

func (bat *AtomicBatch) Close() {
	for _, oneBat := range bat.Batches {
		oneBat.Clean(bat.Mp)
	}
	if bat.Rows != nil {
		bat.Rows.Clear()
		bat.Rows = nil
	}
	bat.Batches = nil
	bat.Attrs = nil
	bat.Mp = nil
}

func (bat *AtomicBatch) GetRowIterator() RowIterator {
	return &atomicBatchRowIter{
		iter: bat.Rows.Iter(),
	}
}

func (bat *AtomicBatch) GetProjectedRowIterator(srcIdx []int) RowIterator {
	return &atomicBatchRowIter{
		iter:   bat.Rows.Iter(),
		srcIdx: srcIdx,
	}
}

var _ RowIterator = new(atomicBatchRowIter)

type atomicBatchRowIter struct {
	iter   btree.IterG[AtomicBatchRow]
	srcIdx []int
}

func (iter *atomicBatchRowIter) Item() AtomicBatchRow {
	return iter.iter.Item()
}

func (iter *atomicBatchRowIter) Next() bool {
	return iter.iter.Next()
}

func (iter *atomicBatchRowIter) Row(ctx context.Context, row []any) error {
	batchRow := iter.iter.Item()
	return changebatch.ReadRow(ctx, batchRow.Src, batchRow.Offset, row, iter.srcIdx)
}

func (iter *atomicBatchRowIter) Close() {
	iter.iter.Release()
}
