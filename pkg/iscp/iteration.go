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

package iscp

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/catalog/mvdefinition"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
	"github.com/matrixorigin/matrixone/pkg/util/json"
	"github.com/matrixorigin/matrixone/pkg/vectorindex/sqlexec"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"go.uber.org/zap"
)

type DataRetrieverConsumer interface {
	DataRetriever
	SetNextBatch(*ISCPData) bool
	SetError(error)
	Cancel(error)
	IsCanceled() bool
	Close()
}

// changePayloadConsumer lets a consumer opt out of decoding an iteration's
// row payload when the iteration boundary alone is sufficient. Consumers that
// do not implement this interface conservatively keep the historical payload
// delivery behavior.
type changePayloadConsumer interface {
	NeedsChangePayload(dataType int8) bool
}

type iterationSourceChanges struct {
	tableID uint64
	rel     engine.Relation
	def     *plan.TableDef
	changes engine.ChangesHandle
}

// iscpInsertBatchAttrs derives the logical names from the source definition.
// Object batches carry vectors without names; the ISCP stream owns this schema.
func iscpInsertBatchAttrs(bat *batch.Batch, def *plan.TableDef, retainRowID bool) ([]string, error) {
	if bat == nil || def == nil {
		return nil, nil
	}

	attrs := make([]string, 0, len(def.Cols)+1)
	if retainRowID {
		attrs = append(attrs, catalog.Row_ID)
	}
	hasCommitTS := false
	for _, col := range def.Cols {
		if strings.EqualFold(col.Name, catalog.Row_ID) {
			continue
		}
		attrs = append(attrs, col.Name)
		hasCommitTS = hasCommitTS || strings.EqualFold(col.Name, objectio.DefaultCommitTS_Attr)
	}
	if !hasCommitTS {
		attrs = append(attrs, objectio.DefaultCommitTS_Attr)
	}
	expectedCount := len(attrs)
	if len(bat.Vecs) != expectedCount {
		return nil, moerr.NewInternalErrorNoCtxf(
			"ISCP insert batch schema mismatch: got %d vectors, expected %d",
			len(bat.Vecs), expectedCount,
		)
	}
	if retainRowID && (bat.Vecs[0] == nil || bat.Vecs[0].GetType().Oid != types.T_Rowid) {
		return nil, moerr.NewInternalErrorNoCtx("ISCP insert batch is missing the retained rowid")
	}
	if len(bat.Vecs) == 0 || bat.Vecs[len(bat.Vecs)-1] == nil || bat.Vecs[len(bat.Vecs)-1].GetType().Oid != types.T_TS {
		return nil, moerr.NewInternalErrorNoCtx("ISCP insert batch is missing the commit timestamp")
	}
	return attrs, nil
}

func resolveMVBatchIndexes(bat *batch.Batch, def *plan.TableDef, insert bool, retainRowID bool) (tsIdx, pkIdx int) {
	tsIdx, pkIdx = -1, -1
	if bat == nil || def == nil {
		return -1, -1
	}
	if insert {
		for i := len(bat.Vecs) - 1; i >= 0; i-- {
			if bat.Vecs[i] != nil && bat.Vecs[i].GetType().Oid == types.T_TS {
				tsIdx = i
				break
			}
		}
		if retainRowID {
			for i, vec := range bat.Vecs {
				if vec != nil && vec.GetType().Oid == types.T_Rowid {
					return tsIdx, i
				}
			}
		}
		if len(def.Pkey.Names) == 1 {
			for i, col := range def.Cols {
				if col.Name == def.Pkey.Names[0] {
					pkIdx = i
					if retainRowID {
						pkIdx++
					}
					break
				}
			}
		}
		if pkIdx < 0 {
			pkIdx = len(bat.Vecs) - 2
		}
		return tsIdx, pkIdx
	}
	for i, vec := range bat.Vecs {
		if vec != nil && vec.GetType().Oid == types.T_TS {
			tsIdx = i
			break
		}
	}
	if retainRowID {
		for i, vec := range bat.Vecs {
			if vec != nil && vec.GetType().Oid == types.T_Rowid {
				return tsIdx, i
			}
		}
		pkIdx = 0
	} else {
		pkIdx = 0
	}
	return tsIdx, pkIdx
}

func resolveSingleSourceInsertIndexes(def *plan.TableDef, retainRowID bool) (tsIdx, pkIdx int) {
	tsIdx = len(def.Cols) - 1
	pkIdx = len(def.Cols) - 2
	if retainRowID {
		tsIdx++
		pkIdx++
	}
	if len(def.Pkey.Names) == 1 {
		pkIdx = int(def.Name2ColIndex[def.Pkey.Names[0]])
		// CollectChanges prepends the retained rowid to the insert batch. The
		// table definition indexes do not include that synthetic column.
		if retainRowID {
			pkIdx++
		}
	}
	return
}

func (iterCtx *IterationContext) String() string {
	return fmt.Sprintf("%d-%d-%v, %v->%v, lsn=%v, ids=%v",
		iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames, iterCtx.fromTS.ToString(), iterCtx.toTS.ToString(), iterCtx.lsn, iterCtx.jobIDs)
}

func ExecuteIteration(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	iterCtx *IterationContext,
	mp *mpool.MPool,
) (err error) {
	return ExecuteIterationWithRuntime(ctx, nil, cnUUID, cnEngine, cnTxnClient, iterCtx, mp)
}

func ExecuteIterationWithRuntime(
	ctx context.Context,
	runtime *ISCPTaskExecutor,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	iterCtx *IterationContext,
	mp *mpool.MPool,
) (err error) {
	iterCtx = runtime.filterFencedIteration(iterCtx)
	if iterCtx == nil {
		return nil
	}
	packer := types.NewPacker()
	defer packer.Close()

	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Hour, moerr.CauseISCPIterationTimeout)
	defer cancel()

	nowTs := cnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp iteration",
		0)
	txnOp, err := cnTxnClient.New(ctx, nowTs, createByOpt)
	if txnOp != nil {
		defer func() {
			err = finishISCPTransaction(ctx, txnOp, err)
		}()
	}
	if err != nil {
		return
	}
	err = cnEngine.New(ctx, txnOp)
	if err != nil {
		return
	}

	statuses := make([]*JobStatus, len(iterCtx.jobNames))
	jobSpecs, prevStatus, committedWatermark, err := GetJobSpecs(
		ctx,
		cnUUID,
		cnTxnClient,
		cnEngine,
		txnOp,
		iterCtx.accountID,
		iterCtx.tableID,
		iterCtx.jobNames,
		iterCtx.lsn,
		iterCtx.fromTS,
		statuses,
		iterCtx.jobIDs,
	)
	if err != nil {
		if isPermanentError(err) {
			return nil
		}
		return
	}
	// The scheduler stage belongs to the same job generation selected above and
	// is a monotonic lower bound. A catalog snapshot can lag a durable transition
	// or expose a stage erased by a legacy watermark flush. Reconcile before
	// deciding whether InitSQL is allowed to run.
	reconcileIterationStages(iterCtx, prevStatus)
	preLSN := make([]uint64, len(iterCtx.jobNames))
	for i := range iterCtx.jobNames {
		preLSN[i] = iterCtx.lsn[i] - 1
	}

	var needInit bool
	for i := range prevStatus {
		if jobNeedsInitSQL(jobSpecs[i], prevStatus[i]) {
			if len(iterCtx.jobNames) != 1 {
				errMsg := "init sql is not supported for multiple jobs"
				return FlushPermanentErrorMessage(
					ctx,
					cnUUID,
					cnEngine,
					cnTxnClient,
					iterCtx.accountID,
					iterCtx.tableID,
					iterCtx.jobNames,
					iterCtx.jobIDs,
					iterCtx.lsn,
					statuses,
					errMsg,
					preLSN,
				)
			}
			needInit = true
			break
		}
	}
	if needInit {
		completedStatus := atomicInitCompletionStatus(prevStatus[0], iterCtx.lsn[0])
		retirement := &initSQLRetirement{
			job: NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0]),
		}
		err = runInitSQLWithRuntime(
			ctx,
			runtime,
			iterCtx,
			func(initCtx context.Context) error {
				ctxWithAccount := context.WithValue(initCtx, defines.TenantIDKey{}, iterCtx.accountID)
				ctxWithAccount = context.WithValue(ctxWithAccount, initSQLRetirementKey{}, retirement)
				return processInitSQL(
					ctxWithAccount, cnUUID, cnEngine, cnTxnClient,
					jobSpecs[0].ConsumerInfo.InitSQL,
					jobSpecs[0].ConsumerInfo.SrcTable.DBName,
					jobSpecs[0].ConsumerInfo.SrcTable.TableName,
					jobSpecs[0].ConsumerInfo.IndexName,
					func(completeCtx context.Context, txn client.TxnOperator) error {
						completeCtx = context.WithValue(
							completeCtx, defines.TenantIDKey{}, catalog.System_Account)
						return flushStatus(
							completeCtx,
							cnUUID,
							txn,
							iterCtx.accountID,
							iterCtx.tableID,
							iterCtx.jobNames[0],
							iterCtx.jobIDs[0],
							&completedStatus,
							nil,
							ISCPJobState_Completed,
							preLSN[0],
							!retirement.retired.Load(),
						)
					},
					iterCtx.tableID,
				)
			},
		)
		if err != nil {
			if errors.Is(err, errInitSQLJobFenced) {
				return nil
			}
			if isPermanentError(err) {
				return FlushPermanentErrorMessage(
					ctx,
					cnUUID,
					cnEngine,
					cnTxnClient,
					iterCtx.accountID,
					iterCtx.tableID,
					iterCtx.jobNames,
					iterCtx.jobIDs,
					iterCtx.lsn,
					statuses,
					err.Error(),
					preLSN,
				)
			}
			return
		}
		return nil
	}
	ctxWithAccount := context.WithValue(ctx, defines.TenantIDKey{}, iterCtx.accountID)
	keep := make([]int, 0, len(jobSpecs))
	for i, spec := range jobSpecs {
		if spec.ConsumerType == int8(ConsumerType_MaterializedView) {
			d, loadErr := LoadMaterializedViewDefinition(ctxWithAccount, cnEngine, cnUUID, txnOp, &spec.ConsumerInfo, false)
			if loadErr == nil {
				var projected *ConsumerInfo
				projected, loadErr = MaterializedViewInfo(d)
				if loadErr == nil {
					spec.ConsumerInfo = *projected
				}
			}
			if loadErr != nil {
				if !isPermanentError(loadErr) {
					return loadErr
				}
				// A changed definition belongs to this job alone. Persist its
				// terminal status before narrowing the shared iteration, so a
				// healthy peer can still consume the selected range.
				flushErr := FlushPermanentErrorMessage(ctx, cnUUID, cnEngine, cnTxnClient,
					iterCtx.accountID, iterCtx.tableID,
					[]string{iterCtx.jobNames[i]}, []uint64{iterCtx.jobIDs[i]},
					[]uint64{iterCtx.lsn[i]}, []*JobStatus{prevStatus[i]},
					loadErr.Error(), []uint64{preLSN[i]})
				if flushErr != nil && !isSupersededIteration(flushErr) {
					return flushErr
				}
				continue
			}
		}
		keep = append(keep, i)
	}
	if len(keep) != len(jobSpecs) {
		originalJobCount := len(jobSpecs)
		jobSpecs = selectIterationJobs(jobSpecs, keep)
		prevStatus = selectIterationJobs(prevStatus, keep)
		committedWatermark = selectIterationJobs(committedWatermark, keep)
		statuses = selectIterationJobs(statuses, keep)
		preLSN = selectIterationJobs(preLSN, keep)
		iterCtx.jobNames = selectIterationJobs(iterCtx.jobNames, keep)
		iterCtx.jobIDs = selectIterationJobs(iterCtx.jobIDs, keep)
		iterCtx.lsn = selectIterationJobs(iterCtx.lsn, keep)
		if len(iterCtx.stages) == originalJobCount {
			iterCtx.stages = selectIterationJobs(iterCtx.stages, keep)
		} else {
			iterCtx.stages = nil
		}
		iterCtx.sourceTables = iterationSourcesForJobs(jobSpecs)
		if len(jobSpecs) == 0 {
			return nil
		}
	}
	dbName := jobSpecs[0].ConsumerInfo.SrcTable.DBName
	tableName := jobSpecs[0].ConsumerInfo.SrcTable.TableName
	db, err := cnEngine.Database(ctxWithAccount, dbName, txnOp)
	if err != nil {
		return
	}
	rel, err := db.Relation(ctxWithAccount, tableName, nil)
	if err != nil {
		return
	}
	tableDef := rel.CopyTableDef(ctxWithAccount)
	if rel.GetTableID(ctxWithAccount) != iterCtx.tableID {
		return moerr.NewInternalErrorNoCtx("table id mismatch")
	}
	if tableDef.TableType == catalog.SystemTemporaryTable {
		// The source identity was validated against the scheduled job above.
		// Tail/snapshot index consumers need the same internal access as InitSQL.
		ctx = defines.AttachTemporaryTableAccess(ctx)
	}

	if iterCtx.fromTS.IsEmpty() {
		iterCtx.toTS = types.TimestampToTS(txnOp.SnapshotTS())
	}
	collectCtx := collectChangesCtxForJobs(ctx, jobSpecs, prevStatus, committedWatermark)
	if !iterCtx.fromTS.IsEmpty() {
		var targetRows int
		targetRows, err = iterCtx.rowBudget(jobSpecs)
		if err != nil {
			return
		}
		if targetRows > 0 {
			var observedRows int
			observedRows, err = selectRowBudgetForIteration(
				collectChangesCtxForJobs(ctx, jobSpecs, prevStatus, committedWatermark),
				iterCtx, targetRows,
				func(probeCtx context.Context, from, to types.TS, target int) (int, error) {
					return probeChangeRows(
						probeCtx, from, to, target, mp,
						func(readCtx context.Context, readFrom, readTo types.TS) (engine.ChangesHandle, error) {
							return CollectChanges(readCtx, rel, readFrom, readTo, mp)
						},
					)
				},
			)
			if err != nil {
				return
			}
			if observedRows > targetRows {
				// Avoid a quick batch in each reader. A combined partition
				// reader may still assemble the entire commit before delivery.
				collectCtx = engine.WithCollectChangesDisableQuick(collectCtx)
			}
		}
	}

	startAt := types.BuildTS(time.Now().UnixNano(), 0)
	for i := range iterCtx.jobNames {
		statuses[i] = &JobStatus{
			From:  iterCtx.fromTS,
			To:    iterCtx.toTS,
			Stage: prevStatus[i].Stage,
		}
		statuses[i].StartAt = startAt
	}
	// MV consumers need the tombstone rowid to recover deleted rows.
	for _, spec := range jobSpecs {
		if spec.ConsumerType == int8(ConsumerType_MaterializedView) {
			collectCtx = engine.WithRetainRowID(collectCtx, true)
			break
		}
	}

	// A shared iteration is admitted from the union of all jobs' source
	// tables. Collect every relation in that union; each consumer is filtered
	// to its own source set when the batches are fanned out below.
	sources := iterCtx.sourceTables
	if len(sources) == 0 {
		sources = []TableInfo{jobSpecs[0].ConsumerInfo.SrcTable}
	}
	if len(sources) > MaxSourceTables {
		return moerr.NewInternalErrorNoCtxf("too many ISCP source tables: %d", len(sources))
	}
	changeStreams := make([]iterationSourceChanges, 0, len(sources))
	for _, source := range sources {
		sourceDB, sourceErr := cnEngine.Database(ctxWithAccount, source.DBName, txnOp)
		if sourceErr != nil {
			return sourceErr
		}
		sourceRel, sourceErr := sourceDB.Relation(ctxWithAccount, source.TableName, nil)
		if sourceErr != nil {
			return sourceErr
		}
		if source.TableID != 0 && sourceRel.GetTableID(ctxWithAccount) != source.TableID {
			return moerr.NewInternalErrorNoCtx("source table id mismatch")
		}
		sourceChanges, sourceErr := CollectChanges(collectCtx, sourceRel, iterCtx.fromTS, iterCtx.toTS, mp)
		if sourceErr != nil {
			return sourceErr
		}
		if sourceChanges == nil {
			return moerr.NewInternalErrorNoCtx("source returned no change handle")
		}
		// Own each handle immediately: any later source lookup/open can fail.
		defer sourceChanges.Close()
		changeStreams = append(changeStreams, iterationSourceChanges{
			tableID: sourceRel.GetTableID(ctxWithAccount),
			rel:     sourceRel,
			// Keep the legacy index path byte-for-byte for single-source jobs.
			// Multi-source jobs need a per-relation definition because their
			// source schemas can differ.
			def: func() *plan.TableDef {
				if len(sources) == 1 {
					return nil
				}
				return sourceRel.CopyTableDef(ctxWithAccount)
			}(),
			changes: sourceChanges,
		})
	}
	// injection is for ut
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "collectChanges" {
		err = moerr.NewInternalErrorNoCtx(msg)
		objectio.WaitForISCPExecutorFault(ctx, msg)
	}
	// injection is for ut
	if msg, injected := objectio.ISCPExecutorInjected(); injected && strings.HasPrefix(msg, "iteration:") {
		strs := strings.Split(msg, ":")
		for i := 1; i < len(strs); i++ {
			if strs[i] == tableName {
				err = moerr.NewInternalErrorNoCtx(msg)
			}
		}
	}
	if err != nil {
		return
	}

	consumers := make([]Consumer, len(jobSpecs))
	for i := range jobSpecs {
		jobID := JobID{
			JobName:   iterCtx.jobNames[i],
			DBName:    dbName,
			TableName: tableName,
		}
		consumers[i], err = NewConsumer(cnUUID, cnEngine, cnTxnClient, rel.CopyTableDef(ctx), jobID, &jobSpecs[i].ConsumerInfo)
		if err != nil {
			return
		}
	}

	retainRowID := engine.RetainRowIDFromContext(collectCtx)
	insTSColIdx, insCompositedPkColIdx := resolveSingleSourceInsertIndexes(tableDef, retainRowID)
	if !retainRowID {
		insTSColIdx, insCompositedPkColIdx, err = resolveInsertBatchColIndices(tableDef)
		if err != nil {
			return
		}
	}
	delTSColIdx := 1
	delCompositedPkColIdx := 0
	if retainRowID {
		delTSColIdx = 2
		delCompositedPkColIdx = 1
	}
	typ := ISCPDataType_Tail
	if iterCtx.fromTS.IsEmpty() {
		typ = ISCPDataType_Snapshot
	}

	err = FlushJobStatusOnIterationState(
		ctx,
		cnUUID,
		cnEngine,
		cnTxnClient,
		iterCtx.accountID,
		iterCtx.tableID,
		iterCtx.jobNames,
		iterCtx.jobIDs,
		iterCtx.lsn,
		statuses,
		nil,
		ISCPJobState_Running,
		preLSN,
	)
	if err != nil {
		// A lost CAS aborts the whole claim, including live siblings. No
		// commit was attempted, even if rollback itself also returned an
		// error. Preserve both causes and do not depend on another write.
		if errors.Is(err, errISCPStatusCASLost) {
			iterCtx.rollbackPending()
		}
		return
	}

	runISCPTaskIterationConsumers(
		ctx,
		runtime,
		iterCtx,
		changeStreams,
		consumers,
		statuses,
		tableDef,
		typ,
		packer,
		mp,
		insTSColIdx,
		insCompositedPkColIdx,
		delTSColIdx,
		delCompositedPkColIdx,
		retainRowID,
		jobSpecs,
	)
	var finalErr error
	for i, status := range statuses {
		// Consumer handles have drained. The terminal CAS can wait for
		// the retiring DDL: rollback allows settlement, commit rejects it.
		// Atomic snapshots have already committed their watermark. A second
		// status write could race the next iteration.
		if status.ErrorCode != 0 || (typ == ISCPDataType_Snapshot && !commitsSnapshot(consumers[i])) {
			state := ISCPJobState_Completed
			if status.PermanentlyFailed() {
				state = ISCPJobState_Error
			}
			var watermark *types.TS
			if status.ErrorCode == 0 {
				watermark = &status.To
			}
			err = flushFinalJobStatusOnIterationState(
				ctx,
				cnUUID,
				cnEngine,
				cnTxnClient,
				iterCtx,
				i,
				status,
				watermark,
				state,
			)
			if err != nil {
				finalErr = errors.Join(finalErr, err)
				logutil.Error(
					"ISCP-Task iteration flush job status failed",
					zap.Error(err),
				)
			}
		}
	}

	return finalErr
}

func selectIterationJobs[T any](values []T, indices []int) []T {
	selected := make([]T, 0, len(indices))
	for _, index := range indices {
		selected = append(selected, values[index])
	}
	return selected
}

// A scheduled union may include a source used only by a job whose definition
// has since become invalid. Build the stream from the surviving catalog jobs.
func iterationSourcesForJobs(specs []*JobSpec) []TableInfo {
	seen := make(map[[2]uint64]struct{})
	var sources []TableInfo
	for _, spec := range specs {
		for _, source := range spec.ConsumerInfo.SourceTableInfos() {
			key := [2]uint64{source.DBID, source.TableID}
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			sources = append(sources, source)
		}
	}
	return sources
}

func reconcileIterationStages(iterCtx *IterationContext, statuses []*JobStatus) {
	if iterCtx == nil || len(iterCtx.stages) != len(statuses) {
		return
	}
	for i, status := range statuses {
		if status != nil && status.Stage < iterCtx.stages[i] {
			status.Stage = iterCtx.stages[i]
		}
	}
}

func jobNeedsInitSQL(jobSpec *JobSpec, status *JobStatus) bool {
	return jobSpec != nil &&
		status != nil &&
		status.Stage == JobStage_Init &&
		jobSpec.ConsumerInfo.InitSQL != ""
}

// collectChangesCtxForJobs returns the context one iteration must read its
// change range with.
//
// A key that is both inserted and deleted inside the range is normally
// coalesced away as "no net change" (filterBatch Case 2.2). Index consumers
// must receive the trailing DELETE: their materialized base can already hold
// the key even when its INSERT falls inside the collected range. This happens
// after COPY ALTER's inline index build as well as when a copied index is
// re-armed at a DDL transaction's pre-commit snapshot (#28847, #30335).
//
// An MV needs all row versions: a group move followed by a delete in the same
// range must retain the original group's negative delta.
// An InitSQL-seeded non-index consumer uses trailing deletes only until its first
// range is durably applied. Index consumers use it for every range, including
// generations with no InitSQL; deleting an absent key is semantically
// idempotent. Append-only index sinks still retain the extra tombstones.
func collectChangesCtxForJobs(
	ctx context.Context,
	jobSpecs []*JobSpec,
	prevStatus []*JobStatus,
	committedWatermark []types.TS,
) context.Context {
	keepTrailingDeletes := false
	preserveAllVersions := false
	for i := range prevStatus {
		if jobSpecs[i] == nil || prevStatus[i] == nil {
			continue
		}
		if jobSpecs[i].ConsumerInfo.ConsumerType == int8(ConsumerType_MaterializedView) {
			preserveAllVersions = true
		}
		if jobSpecs[i].ConsumerInfo.ConsumerType == int8(ConsumerType_IndexSync) ||
			jobStateMayLagRangeStart(jobSpecs[i], prevStatus[i], committedWatermark[i]) {
			keepTrailingDeletes = true
		}
	}
	if preserveAllVersions {
		ctx = engine.WithCollectChangesPreserveAllVersions(ctx)
	}
	if keepTrailingDeletes {
		ctx = engine.WithCollectChangesKeepTrailingDeletes(ctx)
	}
	return ctx
}

// jobStateMayLagRangeStart reports whether a job generation was seeded by
// InitSQL and its materialized state may still predate the range start.
//
// A selected range is not evidence of consumption. ExecuteIterationWithRuntime
// persists statuses[i].To with ISCPJobState_Running before the consumers run,
// and repairAbandonedJobs turns such an abandoned row into Completed while
// leaving To and the zero ErrorCode untouched, so a populated To alone would
// switch the option off after a stop that consumed nothing. Only the sink
// transaction's UpdateWatermark advances mo_iscp_log.watermark to that To -- the
// Snapshot path's final flush does the same -- which makes the watermark the
// durable commit boundary. The ErrorCode arm stays separate: a maintenance
// watermark flush advances the column without replacing job_status, so a failed
// range keeps its retry opt-in even if the column later moves past it.
func jobStateMayLagRangeStart(jobSpec *JobSpec, status *JobStatus, committed types.TS) bool {
	if jobSpec == nil || status == nil || jobSpec.ConsumerInfo.InitSQL == "" {
		return false
	}
	if status.ErrorCode != 0 {
		return true
	}
	return status.To.IsEmpty() || !committed.GE(&status.To)
}

func atomicInitCompletionStatus(previous *JobStatus, nextLSN uint64) JobStatus {
	completed := *previous
	completed.LSN = nextLSN
	completed.Stage = JobStage_Running
	completed.LifecycleVersion = max(
		completed.LifecycleVersion, atomicInitLifecycleVersion)
	completed.ErrorCode = 0
	completed.ErrorMsg = ""
	return completed
}

func runISCPTaskIterationConsumers(
	ctx context.Context,
	runtime *ISCPTaskExecutor,
	iterCtx *IterationContext,
	changeStreams []iterationSourceChanges,
	consumers []Consumer,
	statuses []*JobStatus,
	defaultTableDef *plan.TableDef,
	typ int8,
	packer *types.Packer,
	mp *mpool.MPool,
	insTSColIdx int,
	insCompositedPkColIdx int,
	delTSColIdx int,
	delCompositedPkColIdx int,
	retainRowID bool,
	jobSpecs []*JobSpec,
) {
	ctxWithCancel, cancel := context.WithCancel(ctx)
	defer cancel()

	needsChangePayload := false
	for _, consumer := range consumers {
		if consumer == nil {
			continue
		}
		payloadConsumer, ok := consumer.(changePayloadConsumer)
		if !ok || payloadConsumer.NeedsChangePayload(typ) {
			needsChangePayload = true
			break
		}
	}

	dataRetrievers := make([]DataRetrieverConsumer, len(consumers))
	for i := range consumers {
		if consumers[i] == nil {
			continue
		}
		retriever := NewDataRetriever(
			ctxWithCancel,
			iterCtx.accountID,
			iterCtx.tableID,
			iterCtx.jobNames[i],
			iterCtx.jobIDs[i],
			statuses[i],
			iterCtx.lsn[i],
			typ,
		)
		retriever.atomicSnapshot = typ == ISCPDataType_Snapshot && commitsSnapshot(consumers[i])
		dataRetrievers[i] = retriever
		defer retriever.Close()
	}

	allocateAtomicBatchIfNeed := func(atomicBatch *AtomicBatch) *AtomicBatch {
		if atomicBatch == nil {
			atomicBatch = NewAtomicBatch(mp)
		}
		return atomicBatch
	}

	changeHandelWg := sync.WaitGroup{}
	changeHandelWg.Add(1)
	go func() {
		defer changeHandelWg.Done()
		var dataLength int
		streamIdx := 0
		var pendingInsert, pendingDelete *AtomicBatch
		defer func() {
			if pendingInsert != nil {
				closePendingTailBatch(pendingInsert)
			}
			if pendingDelete != nil {
				closePendingTailBatch(pendingDelete)
			}
			logutil.Infof("ISCP-Task iteration %s, data length %d", iterCtx.String(), dataLength)
		}()
		if !needsChangePayload {
			// Complete-refresh consumers evaluate their source at toTS.
			data := NewISCPData(true, nil, nil, nil)
			active := make([]DataRetrieverConsumer, 0, len(dataRetrievers))
			for _, retriever := range dataRetrievers {
				if retriever != nil && !retriever.IsCanceled() {
					active = append(active, retriever)
				}
			}
			data.Set(len(active))
			if len(active) == 0 {
				data.Close()
			}
			for _, retriever := range active {
				if !retriever.SetNextBatch(data) {
					data.Done()
				}
			}
			return
		}
		for {
			select {
			case <-ctxWithCancel.Done():
				return
			default:
			}
			stream := changeStreams[streamIdx]
			var data *ISCPData
			// Append transfers each source batch to an AtomicBatch. Clean
			// batches that were not transferred on every error and skip path.
			func() {
				insertData, deleteData, currentHint, readErr := stream.changes.Next(ctxWithCancel, mp)
				defer func() {
					if insertData != nil {
						insertData.Clean(mp)
					}
					if deleteData != nil {
						deleteData.Clean(mp)
					}
				}()
				if insertData != nil {
					dataLength += insertData.RowCount()
				}
				if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "changesNext" {
					readErr = moerr.NewInternalErrorNoCtx(msg)
					objectio.WaitForISCPExecutorFault(ctxWithCancel, msg)
				}
				if readErr != nil {
					jobNames := ""
					for _, jobName := range iterCtx.jobNames {
						jobNames = fmt.Sprintf("%s%s, ", jobNames, jobName)
					}
					logutil.Error("ISCP-Task sink iteration failed",
						zap.Uint32("tenantID", iterCtx.accountID),
						zap.Uint64("tableID", iterCtx.tableID),
						zap.String("jobName", jobNames),
						zap.Error(readErr),
						zap.String("from", iterCtx.fromTS.ToString()),
						zap.String("to", iterCtx.toTS.ToString()))
					data = NewISCPData(true, nil, nil, readErr)
					return
				}
				if insertData == nil && deleteData == nil {
					if pendingInsert != nil || pendingDelete != nil || currentHint == engine.ChangesHandle_Tail_wip {
						data = NewISCPData(true, nil, nil, moerr.NewInternalErrorNoCtx("incomplete ISCP tail change group"))
					} else if streamIdx+1 < len(changeStreams) {
						streamIdx++
					} else {
						data = NewISCPData(true, nil, nil, nil)
					}
					return
				}
				streamInsTSColIdx, streamInsPKColIdx := insTSColIdx, insCompositedPkColIdx
				streamDelTSColIdx, streamDelPKColIdx := delTSColIdx, delCompositedPkColIdx
				if stream.def != nil {
					streamInsTSColIdx = len(stream.def.Cols) - 1
					streamInsPKColIdx = len(stream.def.Cols) - 2
					streamDelTSColIdx, streamDelPKColIdx = 1, 0
					if retainRowID {
						streamInsTSColIdx++
						streamInsPKColIdx++
						streamDelTSColIdx, streamDelPKColIdx = 2, 1
					}
					if stream.def.Pkey != nil && len(stream.def.Pkey.Names) == 1 {
						streamInsPKColIdx = int(stream.def.Name2ColIndex[stream.def.Pkey.Names[0]])
					}
					if !retainRowID {
						streamInsTSColIdx, streamInsPKColIdx, readErr = resolveInsertBatchColIndices(stream.def)
						if readErr != nil {
							data = NewISCPData(true, nil, nil, readErr)
							return
						}
					}
				}
				streamDef := stream.def
				if streamDef == nil {
					streamDef = defaultTableDef
				}
				var insertAttrs []string
				if retainRowID && streamDef != nil {
					if insertData != nil {
						insertAttrs, readErr = iscpInsertBatchAttrs(insertData, streamDef, true)
						if readErr == nil {
							streamInsTSColIdx, streamInsPKColIdx = resolveMVBatchIndexes(insertData, streamDef, true, true)
						}
					}
					if readErr == nil && deleteData != nil {
						streamDelTSColIdx, streamDelPKColIdx = resolveMVBatchIndexes(deleteData, streamDef, false, true)
					}
				}
				if readErr != nil {
					data = NewISCPData(true, nil, nil, readErr)
					return
				}
				switch currentHint {
				case engine.ChangesHandle_Snapshot:
					if typ != ISCPDataType_Snapshot || pendingInsert != nil || pendingDelete != nil || deleteData != nil {
						readErr = moerr.NewInternalErrorNoCtx("invalid ISCP snapshot change group")
						break
					}
					if readErr = validateAtomicBatchColIndices(insertData, streamInsTSColIdx, streamInsPKColIdx); readErr != nil {
						break
					}
					insertBatch := NewAtomicBatch(mp)
					insertBatch.Attrs = insertAttrs
					insertBatch.Append(packer, insertData, streamInsTSColIdx, streamInsPKColIdx)
					insertData = nil
					data = NewISCPData(false, insertBatch, nil, nil)
					data.SetSourceTableID(stream.tableID)
				case engine.ChangesHandle_Tail_wip, engine.ChangesHandle_Tail_done:
					if typ != ISCPDataType_Tail {
						readErr = moerr.NewInternalErrorNoCtx("invalid ISCP tail change group")
						break
					}
					if readErr = validateAtomicBatchColIndices(insertData, streamInsTSColIdx, streamInsPKColIdx); readErr != nil {
						break
					}
					if readErr = validateAtomicBatchColIndices(deleteData, streamDelTSColIdx, streamDelPKColIdx); readErr != nil {
						break
					}
					pendingInsert = allocateAtomicBatchIfNeed(pendingInsert)
					pendingDelete = allocateAtomicBatchIfNeed(pendingDelete)
					if insertData != nil {
						pendingInsert.Attrs = insertAttrs
					}
					if retainRowID {
						pendingDelete.Attrs = []string{catalog.Row_ID, objectio.TombstoneAttr_PK_Attr, objectio.DefaultCommitTS_Attr}
					}
					pendingInsert.Append(packer, insertData, streamInsTSColIdx, streamInsPKColIdx)
					insertData = nil
					pendingDelete.Append(packer, deleteData, streamDelTSColIdx, streamDelPKColIdx)
					deleteData = nil
					if currentHint == engine.ChangesHandle_Tail_wip {
						return
					}
					data = NewISCPData(false, pendingInsert, pendingDelete, nil)
					data.SetSourceTableID(stream.tableID)
					pendingInsert, pendingDelete = nil, nil
				default:
					readErr = moerr.NewInternalErrorNoCtxf("invalid hint %d", currentHint)
				}
				if readErr != nil {
					data = NewISCPData(true, nil, nil, readErr)
				}
			}()
			if data == nil {
				continue
			}
			noMoreData := data.noMoreData
			active := make([]DataRetrieverConsumer, 0, len(dataRetrievers))
			for i := range dataRetrievers {
				if dataRetrievers[i] != nil && !dataRetrievers[i].IsCanceled() && consumerAcceptsSource(jobSpecs, i, data.SourceTableID) {
					active = append(active, dataRetrievers[i])
				}
			}
			data.Set(len(active))
			if len(active) == 0 {
				data.Close()
			}
			for _, retriever := range active {
				if objectio.WaitInjected(objectio.FJ_ISCPCancelFanoutBeforeSend) {
					logutil.Infof("ISCP-Task cancel fault wait %s", objectio.FJ_ISCPCancelFanoutBeforeSend)
				}
				if msg, injected := objectio.ISCPExecutorInjected(); injected && strings.HasPrefix(msg, "iscp:fanout-before-send:") {
					logutil.Infof("ISCP-Task injected hook %s", msg)
				}
				if !retriever.SetNextBatch(data) {
					data.Done()
				}
			}
			if noMoreData {
				return
			}
		}
	}()

	waitGroups := make([]sync.WaitGroup, len(consumers))
	for i, consumerEntry := range consumers {
		if dataRetrievers[i] == nil {
			continue
		}
		waitGroups[i].Add(1)
		go func(i int) {
			defer waitGroups[i].Done()
			consumerCtx, consumerCancel := context.WithCancel(ctx)
			defer consumerCancel()
			consumerCtx = context.WithValue(consumerCtx, defines.TenantIDKey{}, catalog.System_Account)
			var handle *RunningJobConsumer
			key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[i], iterCtx.jobIDs[i])
			if runtime != nil {
				var ok bool
				handle, ok = runtime.RegisterRunningConsumer(
					key,
					iterCtx.jobIDs[i],
					iterCtx.lsn[i],
					consumerCancel,
					dataRetrievers[i].Cancel,
				)
				if !ok {
					err := moerr.NewInternalErrorNoCtx("iscp job consumer canceled")
					statuses[i].SetError(err)
					dataRetrievers[i].Cancel(err)
					return
				}
				if objectio.WaitInjected(objectio.FJ_ISCPCancelAfterRegisterConsumer) {
					logutil.Infof("ISCP-Task cancel fault wait %s job=%s", objectio.FJ_ISCPCancelAfterRegisterConsumer, iterCtx.jobNames[i])
				}
				if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "iscp:after-register-consumer:"+iterCtx.jobNames[i] {
					logutil.Infof("ISCP-Task injected hook %s", msg)
				}
				defer runtime.UnregisterRunningConsumer(handle)
			}
			err := consumerEntry.Consume(consumerCtx, dataRetrievers[i])
			if err != nil {
				statuses[i].SetError(err)
				dataRetrievers[i].SetError(err)
				if runtime != nil && runtime.IsJobFenced(key) {
					return
				}
				logutil.Error(
					"ISCP-Task sink consume failed",
					zap.Uint32("tenantID", iterCtx.accountID),
					zap.Uint64("tableID", iterCtx.tableID),
					zap.String("jobName", iterCtx.jobNames[i]),
					zap.Error(err),
					zap.String("from", iterCtx.fromTS.ToString()),
					zap.String("to", iterCtx.toTS.ToString()),
				)
			}
		}(i)
	}
	for i := range waitGroups {
		waitGroups[i].Wait()
	}

	cancel()
	changeHandelWg.Wait()
}

// consumerAcceptsSource keeps a shared iteration's union stream from leaking
// rows from one job's source set into another job. A zero source ID is the
// legacy single-source/error shape and is intentionally broadcast.
func consumerAcceptsSource(jobSpecs []*JobSpec, consumerIdx int, sourceID uint64) bool {
	if sourceID == 0 || consumerIdx < 0 || consumerIdx >= len(jobSpecs) || jobSpecs[consumerIdx] == nil {
		return true
	}
	sources := jobSpecs[consumerIdx].ConsumerInfo.SourceTableInfos()
	if len(sources) == 0 {
		return true
	}
	for _, source := range sources {
		if source.TableID == 0 {
			// Persisted legacy jobs may not have resolved source IDs yet. Keep
			// their compatibility behavior until registration resolves them.
			return true
		}
		if source.TableID == sourceID {
			return true
		}
	}
	return false
}

func flushFinalJobStatusOnIterationState(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	iterCtx *IterationContext,
	jobIdx int,
	status *JobStatus,
	watermark *types.TS,
	state int8,
) error {
	return retry(
		ctx,
		func() error {
			return FlushJobStatusOnIterationState(
				ctx,
				cnUUID,
				cnEngine,
				cnTxnClient,
				iterCtx.accountID,
				iterCtx.tableID,
				[]string{iterCtx.jobNames[jobIdx]},
				[]uint64{iterCtx.jobIDs[jobIdx]},
				[]uint64{iterCtx.lsn[jobIdx]},
				[]*JobStatus{status},
				watermark,
				state,
				[]uint64{iterCtx.lsn[jobIdx]},
			)
		},
		SubmitRetryTimes,
		DefaultRetryInterval,
		SubmitRetryDuration,
	)
}

// closePendingTailBatch releases a tail batch the producer still holds when
// the iteration ends. The caller joins the producer, so the iteration returns
// only after this completes. Tests replace it to hold cleanup open.
var closePendingTailBatch = func(atomicBatch *AtomicBatch) {
	atomicBatch.Close()
}

var FlushJobStatusOnIterationState = func(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	accountID uint32,
	tableID uint64,
	jobNames []string,
	jobIDs []uint64,
	lsns []uint64,
	jobStatuses []*JobStatus,
	watermark *types.TS,
	state int8,
	prevLSN []uint64,
) (err error) {
	jobStatuses = normalizeJobStatuses(jobStatuses, lsns)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.CauseISCPFlushJobStatusTimeout)
	defer cancel()
	txnWriter, err := getTxn(ctx, cnEngine, cnTxnClient, "iscp iteration")
	if err != nil {
		return
	}
	defer func() {
		err = finishISCPTransaction(ctx, txnWriter, err)
		if err != nil {
			logutil.Error(
				"ISCP-Task flush job status failed",
				zap.Uint32("tenantID", accountID),
				zap.Uint64("tableID", tableID),
				zap.Strings("jobNames", jobNames),
				zap.Int8("state", state),
				zap.Error(err),
			)
		}
	}()
	for i := range jobNames {
		err = FlushStatus(
			ctx,
			cnUUID,
			txnWriter,
			accountID,
			tableID,
			jobNames[i],
			jobIDs[i],
			jobStatuses[i],
			watermark,
			state,
			prevLSN[i],
		)
		if err != nil {
			// Running still needs an all-or-nothing claim. A terminal
			// status-only update can settle its live members even if
			// another member was retired or advanced by another owner.
			if len(jobNames) > 1 && watermark == nil && state != ISCPJobState_Running && isSupersededIteration(err) {
				err = nil
				continue
			}
			return
		}
	}
	return
}

func FlushStatus(
	ctx context.Context,
	cnUUID string,
	txn client.TxnOperator,
	tenantId uint32,
	tableID uint64,
	jobName string,
	jobID uint64,
	jobStatus *JobStatus,
	watermark *types.TS,
	state int8,
	prevLSN uint64,
) (err error) {
	return flushStatus(ctx, cnUUID, txn, tenantId, tableID, jobName, jobID, jobStatus,
		watermark, state, prevLSN, true)
}

func flushStatus(
	ctx context.Context, cnUUID string, txn client.TxnOperator, tenantID uint32,
	tableID uint64, jobName string, jobID uint64, jobStatus *JobStatus, watermark *types.TS,
	state int8, prevLSN uint64, requireActive bool,
) (err error) {
	statusJSON, err := MarshalJobStatus(jobStatus)
	if err != nil {
		return
	}
	sql := cdc.CDCSQLBuilder.ISCPLogUpdateIterationSQL(
		tenantID, tableID, jobName, jobID, watermark, statusJSON, jobStatus.Stage,
		jobStatus.LifecycleVersion, state, prevLSN, requireActive,
	)
	result, err := ExecWithResult(ctx, sql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	if result.AffectedRows != 1 {
		return newISCPStatusCASLostError("iscp flush status", jobName, jobID, result.AffectedRows)
	}
	return
}

func normalizeJobStatuses(jobStatuses []*JobStatus, lsns []uint64) []*JobStatus {
	if len(jobStatuses) != len(lsns) {
		normalized := make([]*JobStatus, len(lsns))
		copy(normalized, jobStatuses)
		jobStatuses = normalized
	}
	for i := range lsns {
		if jobStatuses[i] == nil {
			jobStatuses[i] = &JobStatus{}
		}
		jobStatuses[i].LSN = lsns[i]
	}
	return jobStatuses
}

var GetJobSpecs = func(
	ctx context.Context,
	cnUUID string,
	cnTxnClient client.TxnClient,
	cnEngine engine.Engine,
	txn client.TxnOperator,
	tenantId uint32,
	tableID uint64,
	jobName []string,
	lsns []uint64,
	watermark types.TS,
	jobStatuses []*JobStatus,
	jobIDs []uint64,
) (jobSpec []*JobSpec, prevStatus []*JobStatus, committedWatermark []types.TS, err error) {
	var buf bytes.Buffer
	// watermark is the durable consumption boundary: only the transaction that
	// applies a range advances it to that range's job_status.To.
	buf.WriteString("SELECT job_name, job_id, job_spec, job_status, watermark FROM mo_catalog.mo_iscp_log WHERE")
	for i, jobName := range jobName {
		if i > 0 {
			buf.WriteString(" OR")
		}
		buf.WriteString(fmt.Sprintf(" (account_id = %d AND table_id = %d AND job_name = %s AND job_id = %d)",
			tenantId, tableID, sqlquote.String(jobName), jobIDs[i]))
	}
	sql := buf.String()
	execResult, err := ExecWithResult(ctx, sql, cnUUID, txn)
	if err != nil {
		return
	}
	prevLSNs := make([]uint64, len(jobName))
	for i := range jobName {
		prevLSNs[i] = lsns[i] - 1
	}
	defer execResult.Close()
	expectedJobs := make(map[JobKey]int, len(jobName))
	for i := range jobName {
		expectedJobs[JobKey{JobName: jobName[i], JobID: jobIDs[i]}] = i
	}
	jobSpec = make([]*JobSpec, len(jobName))
	prevStatus = make([]*JobStatus, len(jobName))
	committedWatermark = make([]types.TS, len(jobName))
	var foundRows int
	var permanentErrMsg string
	execResult.ReadRows(func(rows int, cols []*vector.Vector) bool {
		currentJobNames := executor.GetStringRows(cols[0])
		currentJobIDs := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		for i := 0; i < rows; i++ {
			jobIdx, ok := expectedJobs[JobKey{JobName: currentJobNames[i], JobID: currentJobIDs[i]}]
			if !ok {
				permanentErrMsg = fmt.Sprintf("unexpected job %s/%d", currentJobNames[i], currentJobIDs[i])
				return false
			}
			if jobSpec[jobIdx] != nil || prevStatus[jobIdx] != nil {
				permanentErrMsg = fmt.Sprintf("duplicate job %s/%d", currentJobNames[i], currentJobIDs[i])
				return false
			}
			jobSpec[jobIdx], err = UnmarshalJobSpec([]byte(cols[2].GetStringAt(i)))
			if err != nil {
				permanentErrMsg = err.Error()
				return false
			}
			prevStatus[jobIdx], err = UnmarshalJobStatus([]byte(cols[3].GetStringAt(i)))
			if err != nil {
				permanentErrMsg = err.Error()
				return false
			}
			committedWatermark[jobIdx] = types.StringToTS(cols[4].GetStringAt(i))
			foundRows++
		}
		return true
	})
	if permanentErrMsg == "" && foundRows != len(jobName) {
		permanentErrMsg = fmt.Sprintf("invalid rows %d, expected %d", foundRows, len(jobName))
	}
	if permanentErrMsg != "" {
		err = FlushPermanentErrorMessage(
			ctx,
			cnUUID,
			cnEngine,
			cnTxnClient,
			tenantId,
			tableID,
			jobName,
			jobIDs,
			lsns,
			jobStatuses,
			permanentErrMsg,
			prevLSNs,
		)
		if err == nil {
			err = errPermanent
		}
		return nil, nil, nil, err
	}
	return
}

// permanentError stops its job instead of having it retried.
type permanentError struct{ cause error }

func (e permanentError) Error() string {
	if e.cause == nil {
		return "permanent error"
	}
	return e.cause.Error()
}

func (e permanentError) Unwrap() error { return e.cause }

var errPermanent error = permanentError{}

// NewPermanentError returns err as an error that stops its job: the job is not retried until
// the index is rebuilt.
func NewPermanentError(err error) error {
	return permanentError{cause: err}
}

type iscpStatusCASLostError struct {
	operation    string
	jobName      string
	jobID        uint64
	affectedRows uint64
}

func (e *iscpStatusCASLostError) Error() string {
	return fmt.Sprintf(
		"iscp status compare-and-swap lost: %s affected %d rows for job %s (id=%d), expected 1",
		e.operation,
		e.affectedRows,
		e.jobName,
		e.jobID,
	)
}

func (e *iscpStatusCASLostError) Is(target error) bool {
	_, ok := target.(*iscpStatusCASLostError)
	return ok
}

var errISCPStatusCASLost error = &iscpStatusCASLostError{}

func newISCPStatusCASLostError(operation, jobName string, jobID, affectedRows uint64) error {
	return &iscpStatusCASLostError{
		operation:    operation,
		jobName:      jobName,
		jobID:        jobID,
		affectedRows: affectedRows,
	}
}

func FlushPermanentErrorMessage(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	accountID uint32,
	tableID uint64,
	jobNames []string,
	jobIDs []uint64,
	lsns []uint64,
	jobStatuses []*JobStatus,
	errMsg string,
	prevLSN []uint64,
) (err error) {
	logutil.Error(
		"ISCP-Task Flush Permanent Error Message",
		zap.Uint32("accountID", accountID),
		zap.Uint64("tableID", tableID),
		zap.Strings("jobNames", jobNames),
		zap.Any("jobIDs", jobIDs),
		zap.String("errMsg", errMsg),
	)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.CauseISCPFlushPermanentErrorMessageTimeout)
	defer cancel()
	jobStatuses = normalizeJobStatuses(jobStatuses, lsns)
	for _, status := range jobStatuses {
		status.ErrorCode = PermanentErrorThreshold
		status.ErrorMsg = errMsg
	}
	return FlushJobStatusOnIterationState(
		ctx,
		cnUUID,
		cnEngine,
		cnTxnClient,
		accountID,
		tableID,
		jobNames,
		jobIDs,
		lsns,
		jobStatuses,
		nil,
		ISCPJobState_Error,
		prevLSN,
	)
}

// isPermanentError reports whether err stops its job: a permanentError, or an index that cannot
// store more of the source rows than it may, which fails the same way until it is rebuilt.
func isPermanentError(err error) bool {
	var target permanentError
	var invalid *mvdefinition.InvalidDefinition
	if errors.As(err, &target) || errors.As(err, &invalid) || errors.Is(err, engine.ErrRowIDReadLimit) || errors.Is(err, errMaterializedViewDeltaSQLTooLarge) {
		return true
	}
	var me *moerr.Error
	return errors.As(err, &me) &&
		(me.ErrorCode() == moerr.ErrIndexTooManyBadRecords || me.ErrorCode() == moerr.ErrIndexAllRowsBad)
}

func (status *JobStatus) SetError(err error) {
	if err == nil {
		return
	}
	if isPermanentError(err) {
		status.ErrorCode = PermanentErrorThreshold
	} else {
		status.ErrorCode = 1
	}
	status.ErrorMsg = err.Error()
}

func (status *JobStatus) PermanentlyFailed() bool {
	return status.ErrorCode >= PermanentErrorThreshold
}

func NewIterationContext(accountID uint32, tableID uint64, jobNames []string, jobIDs []uint64, lsn []uint64, fromTS types.TS, toTS types.TS) *IterationContext {
	return &IterationContext{
		accountID: accountID,
		tableID:   tableID,
		jobNames:  jobNames,
		jobIDs:    jobIDs,
		lsn:       lsn,
		fromTS:    fromTS,
		toTS:      toTS,
	}
}

// initSQLSessionVars loads the source table's def and returns the target
// index's captured session_vars blob (algo_params.session_vars, JSON text), or
// nil if absent. Load failures (Database/Relation) and the IndexParamsSessionVars
// parse error are returned so the caller can fail the InitSQL rather than
// silently rebuild with defaults; an absent blob (no index match, or no
// session_vars key) is (nil, nil) — legitimate, skip the overlay.
func initSQLSessionVars(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator, dbName, tableName, indexName string) (context.Context, []byte, error) {
	if dbName == "" || tableName == "" || indexName == "" {
		return ctx, nil, nil
	}
	db, err := cnEngine.Database(ctx, dbName, txnOp)
	if err != nil {
		return ctx, nil, err
	}
	rel, err := db.Relation(ctx, tableName, nil)
	if err != nil {
		return ctx, nil, err
	}
	tableDef := rel.CopyTableDef(ctx)
	if tableDef == nil {
		return ctx, nil, nil
	}
	for _, idx := range tableDef.Indexes {
		if idx.IndexName != indexName {
			continue
		}
		sv, serr := catalog.IndexParamsSessionVars(idx.IndexAlgoParams)
		if serr != nil {
			return ctx, nil, serr
		}
		// InitSQL is trusted index-maintenance SQL generated for this source.
		// Its background executor has no frontend session. Scope the existing
		// internal capability to this initialization transaction only, after
		// resolving both the source and the named index in its tenant.
		if tableDef.TableType == catalog.SystemTemporaryTable {
			ctx = defines.AttachTemporaryTableAccess(ctx)
		}
		return ctx, sv, nil
	}
	return ctx, nil, nil
}

// initSQLResolver builds the system-variable resolver for an InitSQL build.
// When sessionVars (the index's captured algo_params.session_vars) is present,
// its typed values overlay the process defaults so the background build
// (cagra_create/ivfpq_create/...) reproduces the create-time config (e.g.
// kmeans_train_percent); every other var falls through to
// executor.DefaultResolveVariable. With no sessionVars it IS
// DefaultResolveVariable (may be nil — caller guards), preserving prior
// behaviour. Note md.ResolveVariableFunc errors on a var it doesn't hold, so
// the wrapper falls back on error rather than propagating it.
func initSQLResolver(sessionVars []byte) (func(string, bool, bool) (interface{}, error), error) {
	def := executor.DefaultResolveVariable
	if len(sessionVars) == 0 {
		// No captured session_vars (old index / non-vector / no build vars):
		// skip the overlay and resolve through the process default. Not an error.
		return def, nil
	}
	// session_vars is JSON *text* (from algo_params), so parse it with the text
	// parser (NewMetadataFromJson → bytejson.ParseFromString). NewMetadata uses
	// bj.Unmarshal, which expects the binary bytejson encoding and would silently
	// mis-parse the text → md.bj garbage → every lookup falls back.
	md, err := sqlexec.NewMetadataFromJson(string(sessionVars))
	if err != nil {
		// session_vars is present but unparseable — surface the error rather than
		// silently rebuilding with defaults (which would corrupt the index).
		return nil, err
	}
	if md == nil {
		return def, nil
	}
	return func(name string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		// Captured vars resolve from the overlay; everything else (timezone,
		// sql_mode, …) falls through to the process default — that per-variable
		// fallback is expected, unlike the parse-failure case above.
		if v, verr := md.ResolveVariableFunc(name, isSystemVar, isGlobalVar); verr == nil && v != nil {
			return v, nil
		}
		if def != nil {
			return def(name, isSystemVar, isGlobalVar)
		}
		return nil, nil
	}, nil
}

type initSQLJobFencedError struct{}

func (initSQLJobFencedError) Error() string {
	return "iscp init sql job fenced"
}

func (initSQLJobFencedError) Is(target error) bool {
	_, ok := target.(initSQLJobFencedError)
	return ok
}

var errInitSQLJobFenced error = initSQLJobFencedError{}

func runInitSQLWithRuntime(
	ctx context.Context,
	runtime *ISCPTaskExecutor,
	iterCtx *IterationContext,
	run func(context.Context) error,
) error {
	if run == nil {
		return nil
	}
	if runtime == nil {
		return run(ctx)
	}
	key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0])
	initCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	handle, ok := runtime.RegisterRunningConsumer(
		key,
		iterCtx.jobIDs[0],
		iterCtx.lsn[0],
		cancel,
		nil,
	)
	if !ok {
		return errInitSQLJobFenced
	}
	defer runtime.UnregisterRunningConsumer(handle)
	return run(initCtx)
}

func ProcessInitSQL(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	sql string,
	dbName string,
	tableName string,
	indexName string,
) error {
	return processInitSQL(
		ctx, cnUUID, cnEngine, cnTxnClient,
		sql, dbName, tableName, indexName, nil,
	)
}

type initSQLStep func(context.Context, client.TxnOperator) error

func runInitSQLTransaction(
	ctx context.Context,
	txnOp client.TxnOperator,
	run initSQLStep,
	complete initSQLStep,
) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			cleanupErr := finishISCPTransaction(
				ctx,
				txnOp,
				moerr.NewInternalErrorNoCtx("iscp init sql panicked"),
			)
			logutil.Error("ISCP-Task init sql panic rollback", zap.Error(cleanupErr))
			panic(recovered)
		}
		err = finishISCPTransaction(ctx, txnOp, err)
	}()
	if run != nil {
		err = run(ctx, txnOp)
		if err != nil {
			return
		}
	}
	if err = ctx.Err(); err != nil {
		return
	}
	if complete != nil {
		err = complete(ctx, txnOp)
		if err != nil {
			return
		}
	}
	err = ctx.Err()
	return
}

// processInitSQL commits the initialization statements and their lifecycle
// transition in one transaction. A retry can therefore observe either neither
// side effect or both; it can never re-run a committed initialization whose
// Stage=Running write was lost in a separate transaction.
func processInitSQL(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	sql string,
	dbName string,
	tableName string,
	indexName string,
	complete initSQLStep,
	expectedSourceID ...uint64,
) (err error) {
	decoded, err := base64.StdEncoding.DecodeString(sql)
	if err != nil {
		return
	}
	sql = string(decoded)
	nowTs := cnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp process init sql",
		0)
	txnOp, err := cnTxnClient.New(ctx, nowTs, createByOpt)
	if err != nil {
		return finishISCPTransaction(ctx, txnOp, err)
	}
	if retirement, ok := ctx.Value(initSQLRetirementKey{}).(*initSQLRetirement); ok {
		retirement.txn = txnOp
	}
	return runInitSQLTransaction(
		ctx,
		txnOp,
		func(runCtx context.Context, txn client.TxnOperator) error {
			// injection is for ut
			if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "processInitSQLNewTxn" {
				return moerr.NewInternalErrorNoCtx(msg)
			}
			if err := cnEngine.New(runCtx, txn); err != nil {
				return err
			}
			if len(expectedSourceID) > 0 {
				if err := checkInitSQLSourceID(runCtx, cnEngine, txn, dbName, tableName, expectedSourceID[0]); err != nil {
					return err
				}
			}

			// Fetch the target index's captured build-time session vars from
			// algo_params.session_vars (recorded at CREATE INDEX). The InitSQL build
			// (cagra_create/ivfpq_create/...) resolves vars like kmeans_train_percent
			// through this process's resolver; overlaying the captured values lets the
			// background rebuild reproduce the create-time config instead of process
			// defaults. A load/parse failure is surfaced; an absent blob yields nil.
			runCtx, sessionVars, err := initSQLSessionVars(runCtx, cnEngine, txn, dbName, tableName, indexName)
			if err != nil {
				return err
			}

			// Run the InitSQL through sqlexec's background SqlContext rather than the
			// frontend back-exec. sqlexec.RunSql (SqlContext path) runs IsFrontend=false
			// and passes the SqlContext's ResolveVariableFunc straight into the executor
			// opts, so the overlay built from algo_params.session_vars
			// (kmeans_train_percent etc.) actually reaches the cuvs build. The frontend
			// back-exec instead resets the proc resolver to the back session's default
			// (back_exec.go), silently dropping the overlay. initSQLResolver overlays the
			// captured session_vars on top of executor.DefaultResolveVariable.
			accountId, err := defines.GetAccountId(runCtx)
			if err != nil {
				return err
			}
			resolver, err := initSQLResolver(sessionVars)
			if err != nil {
				return err
			}
			sqlctx := sqlexec.NewSqlContext(runCtx, cnUUID, txn, accountId, resolver)
			sqlproc := sqlexec.NewSqlProcessWithContext(sqlctx)
			stmts, err := initSQLStatements(sql, dbName, tableName, indexName)
			if err != nil {
				return err
			}
			maintenance, err := resolveInitSQLMaintenance(runCtx, cnEngine, txn, dbName, tableName, indexName, expectedSourceID, stmts)
			if err != nil {
				return err
			}
			// InitSQL is a JSON array of statements (the multi-statement form), or a JSON
			// string / raw single statement (backward-compat). ISCP has no multi-statement
			// executor, so run each in sequence within this txn.
			for i, stmt := range stmts {
				if stmt == "" {
					continue
				}
				if maintenance != nil && maintenance.statement == i {
					sqlproc.IndexMaintenanceSpec, sqlproc.IndexMaintenanceValidator = maintenance.spec, maintenance.validator
				} else {
					sqlproc.IndexMaintenanceSpec, sqlproc.IndexMaintenanceValidator = nil, nil
				}
				res, err := sqlexec.RunSql(sqlproc, stmt)
				if err != nil {
					return err
				}
				res.Close()
			}
			return nil
		},
		complete,
	)
}

// initSQLStatements returns the statements of InitSQL payload s: an InitSQL template
// rendered with the job's database, table and index names, or splitInitSQL(s).
func initSQLStatements(s, dbName, tableName, indexName string) ([]string, error) {
	t, ok, err := compileplugin.DecodeInitSQLTemplate(s)
	if err != nil {
		return nil, err
	}
	if !ok {
		return splitInitSQL(s), nil
	}
	t.Vars.DB, t.Vars.Table, t.Vars.Index = dbName, tableName, indexName
	stmts, err := t.Render()
	if err != nil {
		return nil, err
	}
	logutil.Info("ISCP-Task rendered init sql",
		zap.String("db", dbName),
		zap.String("table", tableName),
		zap.String("index", indexName),
		zap.Strings("sql", stmts),
	)
	return stmts, nil
}

// splitInitSQL parses a decoded InitSQL payload into individual statements. The
// canonical form is a JSON array of statements; a JSON string is one statement;
// anything that isn't valid JSON is treated as a single raw statement so
// pre-existing InitSQLs (e.g. "SELECT 1", cagra/ivfpq builds) keep working.
func splitInitSQL(s string) []string {
	if s == "" {
		return nil
	}
	var arr []string
	if json.Unmarshal([]byte(s), &arr) == nil {
		return arr
	}
	var one string
	if json.Unmarshal([]byte(s), &one) == nil {
		return []string{one}
	}
	return []string{s}
}
