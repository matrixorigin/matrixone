// Copyright 2022 Matrix Origin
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

package colexec

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/rscthrottler"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/nulls"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/sort"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const (
	// WriteS3Threshold when batches'  size of table reaches this, we will
	// trigger write s3
	WriteS3Threshold         = 128 * mpool.MB
	FaultInjectedS3Threshold = 512 * mpool.KB
)

type CNS3Writer struct {
	sinker              *ioutil.Sinker
	isTombstone         bool
	blockInfoBat        *batch.Batch
	memorySizeThreshold int
}

func (w *CNS3Writer) String() string {
	buf := bytes.NewBuffer(nil)
	buf.WriteString(fmt.Sprintf("Sinker: %s\n", w.sinker.String()))
	inMemoryThreshold := w.sinker.GetInMemoryThreshold()
	flushOnSync := inMemoryThreshold == math.MaxInt
	var flushOnSyncBatches []*batch.Batch
	if flushOnSync {
		flushOnSyncBatches = w.sinker.GetInMemoryData()
	}

	result, _ := w.sinker.GetResult()

	buf.WriteString(fmt.Sprintf(
		"Others: {result_len=%d, isTombstone=%v, flushOnSync=%v, flushOnSyncBatches_len=%d, blockInfoBat=%v}",
		len(result),
		w.isTombstone,
		flushOnSync,
		len(flushOnSyncBatches),
		common.MoBatchToString(w.blockInfoBat, w.blockInfoBat.RowCount())),
	)

	return buf.String()
}

func NewCNS3TombstoneWriter(
	mp *mpool.MPool,
	fs fileservice.FileService,
	pkType types.Type,
	memoryThreshold int,
	opts ...ioutil.SinkerOption,
) *CNS3Writer {

	writer := &CNS3Writer{
		isTombstone: true,
	}

	if memoryThreshold < 0 {
		memoryThreshold = WriteS3Threshold
	}

	opts = append(opts, ioutil.WithByteBoundedRuns(), ioutil.WithUnpublishedRunCleanup())
	opts = append(opts, ioutil.WithMemorySizeThreshold(memoryThreshold))
	opts = append(opts, ioutil.WithTailSizeCap(0))

	writer.sinker = ioutil.NewTombstoneSinker(
		objectio.HiddenColumnSelection_None,
		pkType,
		mp,
		fs,
		opts...,
	)

	writer.ResetBlockInfoBat()

	return writer
}

func GetSequmsAttrsSortKeyIdxFromTableDef(
	tableDef *plan.TableDef,
) ([]uint16, []types.Type, []string, int, bool) {

	var (
		sequms       []uint16
		sortKeyIdx   = -1
		isPrimaryKey bool

		attrs     []string
		attrTypes []types.Type
	)

	for idx, colDef := range tableDef.Cols {
		if colDef.Name == tableDef.Pkey.PkeyColName && !catalog.IsFakePkName(colDef.Name) {
			sortKeyIdx = idx
			isPrimaryKey = true
			break
		}
	}

	// create table t1(a int primary key) cluster by a ==> not support
	// the `primary key` and `cluster by` cannot both exist.
	// the condition of sortIdx == -1 may be unnecessary.
	if sortKeyIdx == -1 && tableDef.ClusterBy != nil {
		// the rowId column has been excluded from the TableDef of the target table for the insert statements(insert,load).
		// link: pkg/sql/plan/build_constraint_util.go --> func setTableExprToDmlTableInfo,
		// and the sortKeyIdx position can be directly obtained by using a name that matches the sorting key.
		for idx, colDef := range tableDef.Cols {
			if colDef.Name == tableDef.ClusterBy.Name {
				sortKeyIdx = idx
			}
		}
	}

	for i, colDef := range tableDef.Cols {
		if colDef.Name != catalog.Row_ID {
			sequms = append(sequms, uint16(colDef.Seqnum))
			attrs = append(attrs, colDef.Name)

			attrTypes = append(attrTypes, types.New(types.T(colDef.Typ.Id), colDef.Typ.Width, colDef.Typ.Scale))
		} else {
			// check rowid as the last column
			if i != len(tableDef.Cols)-1 {
				logutil.Errorf("bad rowid position for %q, %+v", tableDef.Name, colDef)
			}
		}
	}
	logutil.Debugf("s3 table set from NewS3Writer %q seqnums: %+v", tableDef.Name, sequms)

	return sequms, attrTypes, attrs, sortKeyIdx, isPrimaryKey
}

// `flushOnSync` true means memoryThreshold is math.MaxInt
// `memoryThreshold`
// 1. only effect when `flushOnSync` is false
// 2. < 0 use default threshold
func NewCNS3DataWriter(
	mp *mpool.MPool,
	fs fileservice.FileService,
	tableDef *plan.TableDef,
	memoryThreshold int,
	flushOnSync bool,
	sinkerOpts ...ioutil.SinkerOption,
) *CNS3Writer {

	writer := new(CNS3Writer)

	sequms, attrTypes, attrs, sortKeyIdx, isPrimaryKey := GetSequmsAttrsSortKeyIdxFromTableDef(tableDef)

	factor := ioutil.NewFSinkerImplFactory(sequms, sortKeyIdx, isPrimaryKey, false, tableDef.Version)
	if memoryThreshold < 0 {
		memoryThreshold = WriteS3Threshold
	}

	if faultInjected, _ := objectio.LogCNFlushSmallObjsInjected(
		tableDef.DbName, tableDef.Name,
	); faultInjected {
		memoryThreshold = FaultInjectedS3Threshold
	}
	if flushOnSync {
		// do not flush on sync, so the threshold is the max int
		memoryThreshold = math.MaxInt
	} else {
		sinkerOpts = append(sinkerOpts, ioutil.WithByteBoundedRuns(), ioutil.WithUnpublishedRunCleanup())
	}
	writer.memorySizeThreshold = memoryThreshold

	sinkerOpts = append(sinkerOpts, ioutil.WithMemorySizeThreshold(memoryThreshold))
	sinkerOpts = append(sinkerOpts, ioutil.WithTailSizeCap(0))
	sinkerOpts = append(sinkerOpts, ioutil.WithOffHeap())
	writer.sinker = ioutil.NewSinker(
		sortKeyIdx,
		attrs,
		attrTypes,
		factor,
		mp,
		fs,
		sinkerOpts...,
	)

	writer.ResetBlockInfoBat()

	return writer
}

func (w *CNS3Writer) Write(ctx context.Context, bat *batch.Batch) error {
	return w.sinker.Write(ctx, bat)
}

// TakeStagedBatches transfers the not-yet-persisted tail to the caller. The
// batches keep the writer's pool; the caller must release them with that pool.
// If the tail exceeds maxBytes, it stays with the writer for normal Sync.
// Objects already spilled remain owned by this writer and are returned by Sync.
func (w *CNS3Writer) TakeStagedBatches(maxBytes int) []*batch.Batch {
	if w.sinker.StagedSize() > maxBytes {
		return nil
	}
	return w.sinker.TakeStagedBatches()
}

func (w *CNS3Writer) MemorySizeThreshold() int {
	return w.memorySizeThreshold
}

func (w *CNS3Writer) WriteOwned(ctx context.Context, bat *batch.Batch) (bool, error) {
	return w.sinker.WriteOwned(ctx, bat)
}

func (w *CNS3Writer) AppendAllocation(bat *batch.Batch) int64 { return w.sinker.AppendAllocation(bat) }

func (w *CNS3Writer) RetainedBitmapBytes() int64 { return w.sinker.RetainedBitmapBytes() }

func (w *CNS3Writer) StagedSize() int64 { return int64(w.sinker.StagedSize()) }

func (w *CNS3Writer) Flush(ctx context.Context) error { return w.sinker.Flush(ctx) }

func (w *CNS3Writer) TakeCompletedStats() ([]objectio.ObjectStats, error) {
	return w.sinker.TakeCompletedResults()
}

func (w *CNS3Writer) WriteBorrowedToFile(ctx context.Context, bat *batch.Batch, workspace *rscthrottler.WorkspaceLease) error {
	return w.sinker.WriteBorrowedToFile(ctx, bat, workspace)
}

func (w *CNS3Writer) Sync(ctx context.Context) (stats []objectio.ObjectStats, err error) {
	if err = w.sinker.Sync(ctx); err != nil {
		return
	}

	stats, _ = w.sinker.GetResult()
	return
}

func (w *CNS3Writer) SyncAndFillBlockInfoBat(ctx context.Context) (*batch.Batch, error) {
	stats, _, err := w.sinker.SyncAndTakeResults(ctx)
	if err != nil {
		return nil, err
	}

	w.ResetBlockInfoBat()
	if len(stats) == 0 {
		return w.blockInfoBat, nil
	}

	if err := ExpandObjectStatsToBatch(
		w.sinker.GetMPool(),
		w.isTombstone,
		w.blockInfoBat,
		true,
		stats...,
	); err != nil {
		return nil, err
	}

	return w.blockInfoBat, nil
}

// Discard removes untransferred outputs before closing an aborted writer.
func (w *CNS3Writer) Discard(ctx context.Context) error {
	var err error
	if w.sinker != nil {
		err = w.sinker.CleanupPersisted(ctx)
	}
	return errors.Join(err, w.Close())
}

func (w *CNS3Writer) Close() (err error) {
	var mp *mpool.MPool
	if w.sinker != nil {
		mp = w.sinker.GetMPool()
		if err = w.sinker.Close(); err == nil {
			w.sinker = nil
		}
	}

	if w.blockInfoBat != nil {
		w.blockInfoBat.Clean(mp)
		w.blockInfoBat = nil
	}

	return err
}

// Reset discards any buffered or staged data accumulated since the last
// Sync, without tearing down the underlying sinker. Call this when the
// enclosing pipeline execution is being reset so that stale data is not
// carried into the next execution. The sinker's buffer pool and arena
// are kept alive for efficient reuse.
func (w *CNS3Writer) Reset() {
	if w.sinker != nil {
		w.sinker.Reset()
	}
	if w.blockInfoBat != nil {
		w.blockInfoBat.CleanOnlyData()
	}
}

func ExpandObjectStatsToBatch(
	mp *mpool.MPool,
	isTombstone bool,
	outBath *batch.Batch,
	isCNCreated bool,
	statsList ...objectio.ObjectStats,
) (err error) {

	if !isTombstone {
		objectio.ForeachBlkInObjStatsList(
			true, nil,
			func(blk objectio.BlockInfo, blkMeta objectio.BlockObject) bool {
				if err = vector.AppendBytes(
					outBath.Vecs[0],
					objectio.EncodeBlockInfo(&blk), false, mp); err != nil {
					return false
				}

				return true

			}, statsList...)

		for i := range statsList {
			if isCNCreated {
				objectio.WithCNCreated()(&statsList[i])
			}

			if err = vector.AppendBytes(outBath.Vecs[1],
				statsList[i].Marshal(), false, mp); err != nil {
				return err
			}
		}
	} else {
		for i := range statsList {
			if isCNCreated {
				objectio.WithCNCreated()(&statsList[i])
			}

			if err = vector.AppendBytes(outBath.Vecs[0],
				statsList[i].Marshal(), false, mp); err != nil {
				return err
			}
		}
	}

	outBath.SetRowCount(outBath.Vecs[0].Length())
	return nil
}

func (w *CNS3Writer) FillBlockInfoBat() (*batch.Batch, error) {

	w.ResetBlockInfoBat()

	result, _ := w.sinker.GetResult()

	if err := ExpandObjectStatsToBatch(
		w.sinker.GetMPool(),
		w.isTombstone,
		w.blockInfoBat,
		true,
		result...,
	); err != nil {
		return nil, err
	}

	return w.blockInfoBat, nil
}

func AllocCNS3ResultBat(
	isTombstone bool,
) *batch.Batch {

	var (
		attrs     []string
		attrTypes []types.Type

		blockInfoBat *batch.Batch
	)

	if !isTombstone {
		attrs = []string{catalog.BlockMeta_BlockInfo, catalog.ObjectMeta_ObjectStats}
		attrTypes = []types.Type{types.T_text.ToType(), types.T_binary.ToType()}
	} else {
		attrs = []string{catalog.ObjectMeta_ObjectStats}
		attrTypes = []types.Type{types.T_binary.ToType()}
	}

	blockInfoBat = batch.NewWithSize(len(attrs))
	blockInfoBat.Attrs = attrs

	for i := range attrs {
		blockInfoBat.Vecs[i] = vector.NewVec(attrTypes[i])
	}

	return blockInfoBat
}

func (w *CNS3Writer) ResetBlockInfoBat() {

	if w.blockInfoBat != nil {
		w.blockInfoBat.CleanOnlyData()
	} else {
		w.blockInfoBat = AllocCNS3ResultBat(w.isTombstone)
	}
}

// reference to pkg/sql/colexec/order/order.go logic
func SortByKey(
	proc *process.Process,
	bat *batch.Batch,
	sortIndex int,
	allow_null bool,
	m *mpool.MPool,
) error {

	hasNull := false
	// Not-Null Check, notice that cluster by support null value
	if nulls.Any(bat.Vecs[sortIndex].GetNulls()) {
		hasNull = true
		if !allow_null {
			return moerr.NewConstraintViolationf(proc.Ctx,
				"sort key can not be null, sortIndex = %d, sortCol = %s",
				sortIndex, bat.Attrs[sortIndex])
		}
	}
	rowCount := int64(bat.RowCount())
	sels := vector.GetSels()
	defer func() {
		vector.PutSels(sels)
	}()
	for i := int64(0); i < rowCount; i++ {
		sels = append(sels, i)
	}
	ovec := bat.GetVector(int32(sortIndex))
	if allow_null {
		// null last
		sort.Sort(false, true, hasNull, sels, ovec)
	} else {
		sort.Sort(false, false, hasNull, sels, ovec)
	}

	needSort := false
	for i := int64(0); i < int64(rowCount); i++ {
		if sels[i] != i {
			needSort = true
			break
		}
	}
	if needSort {
		return bat.Shuffle(sels, m)
	}
	return nil
}

func (w *CNS3Writer) PersistedNames() []string {
	if w == nil || w.sinker == nil {
		return nil
	}
	return w.sinker.PersistedNames()
}

func (w *CNS3Writer) AbandonAndRetainableNames() []string {
	if w == nil || w.sinker == nil {
		return nil
	}
	return w.sinker.AbandonAndRetainableNames()
}

func (w *CNS3Writer) CancelPending() {
	if w != nil && w.sinker != nil {
		w.sinker.CancelPending()
	}
}

func (w *CNS3Writer) HasUncommittedCapacityHook() bool {
	if w == nil || w.sinker == nil {
		return false
	}
	return w.sinker.HasUncommittedCapacityHook()
}

func (w *CNS3Writer) WorkspaceOwnsCleanup() bool {
	return w != nil && w.sinker != nil && w.sinker.WorkspaceOwnsCleanup()
}

func WorkspaceSinkerCapacityOption(proc *process.Process) ioutil.SinkerOption {
	if proc == nil {
		return nil
	}
	txnOp := proc.GetTxnOperator()
	if txnOp == nil {
		return nil
	}
	owner, ok := txnOp.GetWorkspace().(ioutil.SinkerOwner)
	if !ok {
		return nil
	}
	return owner.SinkerCapacityOption()
}

func WorkspaceHandoffEnabled(proc *process.Process) bool {
	if proc == nil || proc.GetTxnOperator() == nil {
		return false
	}
	owner, ok := proc.GetTxnOperator().GetWorkspace().(interface {
		RemoteWorkspaceHandoffScope() (ioutil.RemoteWorkspaceHandoffScope, bool)
	})
	if !ok {
		return false
	}
	_, configured := owner.RemoteWorkspaceHandoffScope()
	return configured
}

// WorkspaceHandoffObjectNames extracts the object identities in a metadata
// vector. It is used before output publication and after workspace admission.
func WorkspaceHandoffObjectNames(bat *batch.Batch, statsColumn int) ([]string, error) {
	if bat == nil || statsColumn < 0 || statsColumn >= len(bat.Vecs) || bat.Vecs[statsColumn] == nil {
		return nil, moerr.NewInvalidInputNoCtx("invalid workspace object statistics batch")
	}
	vec := bat.Vecs[statsColumn]
	names := make([]string, 0, vec.Length())
	for i := 0; i < vec.Length(); i++ {
		raw := vec.GetBytesAt(i)
		if len(raw) != objectio.ObjectStatsLen {
			return nil, moerr.NewInvalidInputNoCtx("invalid workspace object statistics")
		}
		stats := objectio.ObjectStats(raw)
		names = append(names, stats.ObjectName().String())
	}
	return names, nil
}

// AttachWorkspaceHandoffScope labels a final transient DML metadata batch.
// Batch.Append does not copy ExtraBuf, so the producing operator calls this
// only after it has combined the metadata for that output batch.
func AttachWorkspaceHandoffScope(proc *process.Process, bat *batch.Batch, names ...string) error {
	if bat == nil || bat.IsEmpty() {
		return nil
	}
	var scope ioutil.RemoteWorkspaceHandoffScope
	var configured bool
	if proc != nil && proc.GetTxnOperator() != nil {
		if owner, ok := proc.GetTxnOperator().GetWorkspace().(interface {
			RemoteWorkspaceHandoffScope() (ioutil.RemoteWorkspaceHandoffScope, bool)
		}); ok {
			scope, configured = owner.RemoteWorkspaceHandoffScope()
		}
	}
	if !configured {
		_, present, err := ioutil.ParseRemoteWorkspaceHandoffScope(bat.ExtraBuf)
		if present || err != nil {
			return moerr.NewInvalidStateNoCtx("DML batch retained a stale workspace handoff scope")
		}
		return nil
	}
	encoded, err := ioutil.MarshalRemoteWorkspaceHandoffScope(scope)
	if err != nil {
		return err
	}
	if len(bat.ExtraBuf) != 0 && !bytes.Equal(bat.ExtraBuf, encoded) {
		return moerr.NewInvalidStateNoCtx("DML batch has conflicting workspace handoff metadata")
	}
	owner, ok := proc.GetTxnOperator().GetWorkspace().(interface{ MarkRemoteWorkspaceOutputReady([]string) error })
	if !ok {
		return moerr.NewInvalidStateNoCtx("remote workspace cannot fence emitted objects")
	}
	if err := owner.MarkRemoteWorkspaceOutputReady(names); err != nil {
		return err
	}
	bat.ExtraBuf = append(bat.ExtraBuf[:0], encoded...)
	return nil
}

func (w *CNS3Writer) RebindWorkspaceSinkerCapacity(proc *process.Process) {
	if w == nil || w.sinker == nil {
		return
	}
	w.ClearWorkspaceSinkerCapacity()
	if opt := WorkspaceSinkerCapacityOption(proc); opt != nil {
		opt(w.sinker)
	}
}

func (w *CNS3Writer) ClearWorkspaceSinkerCapacity() {
	if w == nil || w.sinker == nil {
		return
	}
	w.sinker.RebindUncommittedCapacityHook(nil)
	w.sinker.ClearWorkspaceOwnedCleanup()
}
