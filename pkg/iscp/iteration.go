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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	indexplugin "github.com/matrixorigin/matrixone/pkg/indexplugin"
	compileplugin "github.com/matrixorigin/matrixone/pkg/indexplugin/compile"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	pbtxn "github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/dialect"
	"github.com/matrixorigin/matrixone/pkg/sql/parsers/tree"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/util/executor"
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
	if iterCtx == nil {
		return nil
	}
	if err = runtime.checkIterationFences(iterCtx); err != nil {
		return err
	}
	packer := types.NewPacker()
	defer packer.Close()

	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Hour, moerr.NewInternalErrorNoCtx("iscp iteration timeout"))
	defer cancel()

	nowTs := cnEngine.LatestLogtailAppliedTime()
	createByOpt := client.WithTxnCreateBy(
		0,
		"",
		"iscp iteration",
		0)
	txnOp, err := cnTxnClient.New(ctx, nowTs, createByOpt)
	if txnOp != nil {
		defer func() { err = finishISCPTransaction(ctx, txnOp, err) }()
	}
	if err != nil {
		return
	}
	err = cnEngine.New(ctx, txnOp)
	if err != nil {
		return
	}

	statuses := make([]*JobStatus, len(iterCtx.jobNames))
	jobSpecs, prevStatus, prevStates, err := GetJobSpecs(ctx, cnUUID, txnOp, iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames, iterCtx.jobIDs)
	if err != nil {
		return
	}
	iterCtx, jobSpecs, prevStatus, err = unfinishedIteration(iterCtx, jobSpecs, prevStatus, prevStates)
	if err != nil || iterCtx == nil {
		return err
	}
	statuses = statuses[:len(iterCtx.jobNames)]
	preLSN := make([]uint64, len(iterCtx.jobNames))
	for i := range iterCtx.jobNames {
		preLSN[i] = iterCtx.lsn[i] - 1
	}

	dbName := jobSpecs[0].ConsumerInfo.SrcTable.DBName
	tableName := jobSpecs[0].ConsumerInfo.SrcTable.TableName
	ctxWithAccount := context.WithValue(ctx, defines.TenantIDKey{}, iterCtx.accountID)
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

	var needInit bool
	for i := range prevStatus {
		if prevStatus[i].Stage == JobStage_Init && jobSpecs[i].needsInitializer() {
			if len(iterCtx.jobNames) != 1 {
				return moerr.NewInternalError(ctx, "init sql is not supported for multiple jobs")
			}
			needInit = true
			break
		}
	}
	if needInit {
		status := &JobStatus{LSN: iterCtx.lsn[0], Stage: prevStatus[0].Stage, From: iterCtx.fromTS, To: previousWatermark(iterCtx.fromTS)}
		statuses[0] = status
		if err = FlushJobStatusOnIterationState(ctx, cnUUID, cnEngine, cnTxnClient, iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames, iterCtx.jobIDs, iterCtx.lsn, statuses, previousWatermark(iterCtx.fromTS), ISCPJobState_Running, preLSN); err != nil {
			return err
		}
		var initializer *IndexConsumer
		// Admission remains immutable until success is durable. A rolled-back
		// completion must not make the next generation skip the initializer.
		completedStatus := *status
		completedStatus.Stage = JobStage_Running
		retriever := NewDataRetriever(ctx, iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0], &completedStatus, iterCtx.lsn[0], ISCPDataType_Snapshot)
		defer retriever.Close()
		var finishSnapshot func() error
		var uncertain bool
		err = runInitSQLWithRuntime(ctx, runtime, iterCtx, func(initCtx context.Context) (initErr error) {
			initCtx = defines.AttachAccountId(initCtx, iterCtx.accountID)
			defer func() {
				if initErr == nil {
					return
				}
				if initCtx.Err() != nil {
					initErr = errors.Join(errIterationNeedsRecovery, initErr)
					return
				}
				if uncertain {
					resolved, readErr := reconcileIterationPublication(initCtx, cnUUID, cnEngine, cnTxnClient, iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames, iterCtx.jobIDs, iterCtx.lsn)
					if resolved {
						initErr = nil
					} else {
						initErr = errors.Join(errIterationNeedsRecovery, initErr, readErr)
					}
					return
				}
				failureStatus := *status
				failureStatus.SetError(initErr)
				publicationErr := flushFinalJobStatusOnIterationState(initCtx, cnUUID, cnEngine, cnTxnClient, iterCtx, 0, &failureStatus, previousWatermark(iterCtx.fromTS), ISCPJobState_Completed)
				if publicationErr != nil {
					initErr = errors.Join(initErr, publicationErr)
				}
			}()
			switch jobSpecs[0].ConsumerInfo.ConsumerType {
			case int8(ConsumerType_IndexSync):
				consumer, e := NewIndexConsumer(cnUUID, cnEngine, cnTxnClient, tableDef, JobID{DBName: dbName, TableName: tableName, JobName: iterCtx.jobNames[0]}, &jobSpecs[0].ConsumerInfo)
				if e != nil {
					return e
				}
				initializer = consumer.(*IndexConsumer)
				defer initializer.invalidateOutputCaches()
				if e = initializer.captureOutputTables(initCtx, db); e != nil {
					return e
				}
				retriever.validateOutput = initializer.validateOutputTables
			case int8(ConsumerType_CNConsumer):
				if jobSpecs[0].InitSQLCoversSnapshot {
					return moerr.NewInternalError(initCtx, "non-index initializer cannot publish a source snapshot")
				}
			default:
				return moerr.NewInternalErrorf(initCtx, "unsupported ISCP consumer type %d", jobSpecs[0].ConsumerInfo.ConsumerType)
			}
			return processInitSQL(initCtx, cnUUID, cnEngine, cnTxnClient, &jobSpecs[0].ConsumerInfo,
				func(proc *sqlexec.SqlProcess) error {
					if err := retriever.GuardSnapshot(proc.GetContext(), cnUUID, proc.SqlCtx.Txn()); err != nil {
						return err
					}
					if jobSpecs[0].InitSQLCoversSnapshot {
						owner, ok := initializer.sqlWriter.(SourceSnapshotWriter)
						if !ok {
							return moerr.NewInternalError(proc.GetContext(), "full-source initializer has no snapshot publication owner")
						}
						var err error
						finishSnapshot, err = owner.PrepareSourceSnapshot(proc)
						return err
					}
					return nil
				}, func(proc *sqlexec.SqlProcess, snapshot types.TS) error {
					if jobSpecs[0].InitSQLCoversSnapshot {
						if err := finishSnapshot(); err != nil {
							return err
						}
						completedStatus.To = snapshot
					}
					if objectio.ISCPIndexWatermarkErrInjected() {
						return injectedISCPIndexErr("watermark")
					}
					err := retriever.UpdateWatermark(proc.GetContext(), cnUUID, proc.SqlCtx.Txn())
					if err != nil {
						// A legacy REINDEX initializer can retire its own job. Its successor
						// owns the new output and cursor inside this same transaction.
						if initializer != nil && !jobSpecs[0].InitSQLCoversSnapshot {
							advanced, readErr := initializer.jobAdvancedInTxn(proc, iterCtx.jobIDs[0])
							if advanced {
								return nil
							}
							return errors.Join(err, readErr)
						}
						return err
					}
					return nil
				}, &uncertain)
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, errInitSQLJobFenced) {
			return errIterationNeedsRecovery
		}
		return err
	}

	if iterCtx.fromTS.IsEmpty() {
		iterCtx.toTS = types.TimestampToTS(txnOp.SnapshotTS())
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
	changes, err := CollectChanges(indexSyncChangesContext(ctx, jobSpecs), rel, iterCtx.fromTS, iterCtx.toTS, mp)
	if err != nil {
		return
	}
	if changes != nil {
		defer changes.Close()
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
		if consumer, ok := consumers[i].(*IndexConsumer); ok {
			if err = consumer.captureOutputTables(ctxWithAccount, db); err != nil {
				return
			}
		}
	}

	insTSColIdx := len(tableDef.Cols) - 1
	insCompositedPkColIdx := len(tableDef.Cols) - 2
	delTSColIdx := 1
	delCompositedPkColIdx := 0
	if len(tableDef.Pkey.Names) == 1 {
		insCompositedPkColIdx = int(tableDef.Name2ColIndex[tableDef.Pkey.Names[0]])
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
		previousWatermark(iterCtx.fromTS),
		ISCPJobState_Running,
		preLSN,
	)
	if err != nil {
		return
	}

	needsRecovery := runISCPTaskIterationConsumers(
		ctx,
		runtime,
		iterCtx,
		changes,
		consumers,
		statuses,
		typ,
		packer,
		mp,
		insTSColIdx,
		insCompositedPkColIdx,
		delTSColIdx,
		delCompositedPkColIdx,
	)
	var publicationErr error
	for i, status := range statuses {
		if consumer, ok := consumers[i].(*IndexConsumer); ok {
			consumer.invalidateOutputCaches()
		}
		if needsRecovery[i] || (runtime != nil && runtime.IsJobFenced(NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[i], iterCtx.jobIDs[i]))) {
			publicationErr = errors.Join(publicationErr, errIterationNeedsRecovery)
			continue
		}
		_, indexConsumer := consumers[i].(*IndexConsumer)
		if status.ErrorCode != 0 || (typ == ISCPDataType_Snapshot && !indexConsumer) {
			state := ISCPJobState_Completed
			if status.PermanentlyFailed() {
				state = ISCPJobState_Error
			}
			watermark := previousWatermark(status.From)
			if status.ErrorCode == 0 {
				watermark = status.To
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
				logutil.Error(
					"ISCP-Task iteration flush job status failed",
					zap.Error(err),
				)
				publicationErr = errors.Join(publicationErr, err)
			}
		}
	}

	return errors.Join(publicationErr, runtime.checkIterationFences(iterCtx))
}

// IndexSync can already have a key from a copied or inline-built index, even
// when the key's source INSERT is inside the collected range. Keep its final
// DELETE for every IndexSync range so it can shadow the materialized entry.
func indexSyncChangesContext(ctx context.Context, jobs []*JobSpec) context.Context {
	for _, job := range jobs {
		if job.ConsumerInfo.ConsumerType == int8(ConsumerType_IndexSync) {
			return engine.WithCollectChangesKeepTrailingDeletes(ctx)
		}
	}
	return ctx
}

func runISCPTaskIterationConsumers(
	ctx context.Context,
	runtime *ISCPTaskExecutor,
	iterCtx *IterationContext,
	changes engine.ChangesHandle,
	consumers []Consumer,
	statuses []*JobStatus,
	typ int8,
	packer *types.Packer,
	mp *mpool.MPool,
	insTSColIdx int,
	insCompositedPkColIdx int,
	delTSColIdx int,
	delCompositedPkColIdx int,
) []bool {
	needsRecovery := make([]bool, len(consumers))
	ctxWithCancel, cancel := context.WithCancel(ctx)
	defer cancel()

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
		if consumer, ok := consumers[i].(*IndexConsumer); ok {
			retriever.validateOutput = consumer.validateOutputTables
		}
		dataRetrievers[i] = retriever
		defer dataRetrievers[i].Close()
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
		var dataLength int
		defer func() {
			logutil.Infof("ISCP-Task iteration %s, data length %d", iterCtx.String(), dataLength)
		}()
		defer changeHandelWg.Done()
		for {
			select {
			case <-ctxWithCancel.Done():
				return
			default:
			}
			var data *ISCPData
			insertData, deleteData, currentHint, err := changes.Next(ctxWithCancel, mp)
			if insertData != nil {
				dataLength += insertData.RowCount()
			}
			// injection is for ut
			if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "changesNext" {
				err = moerr.NewInternalErrorNoCtx(msg)
				objectio.WaitForISCPExecutorFault(ctxWithCancel, msg)
			}
			if err != nil {
				jobNames := ""
				for _, jobName := range iterCtx.jobNames {
					jobNames = fmt.Sprintf("%s%s, ", jobNames, jobName)
				}
				logutil.Error(
					"ISCP-Task sink iteration failed",
					zap.Uint32("tenantID", iterCtx.accountID),
					zap.Uint64("tableID", iterCtx.tableID),
					zap.String("jobName", jobNames),
					zap.Error(err),
					zap.String("from", iterCtx.fromTS.ToString()),
					zap.String("to", iterCtx.toTS.ToString()),
				)
				data = NewISCPData(true, nil, nil, err)
			} else {
				// both nil denote no more data (end of this tail)
				if insertData == nil && deleteData == nil {
					data = NewISCPData(true, nil, nil, err)
				} else {
					var insertAtmBatch *AtomicBatch
					var deleteAtmBatch *AtomicBatch
					switch currentHint {
					case engine.ChangesHandle_Snapshot:
						if typ != ISCPDataType_Snapshot {
							err = moerr.NewInternalErrorNoCtx(fmt.Sprintf("invalid type %d, should be snapshot", typ))
							data = NewISCPData(true, nil, nil, err)
						} else {
							insertAtmBatch = allocateAtomicBatchIfNeed(insertAtmBatch)
							insertAtmBatch.Append(packer, insertData, insTSColIdx, insCompositedPkColIdx)
							data = NewISCPData(false, insertAtmBatch, nil, nil)
						}
					case engine.ChangesHandle_Tail_wip:
						err = moerr.NewInternalErrorNoCtx(fmt.Sprintf("invalid hint %d", currentHint))
						data = NewISCPData(true, nil, nil, err)
					case engine.ChangesHandle_Tail_done:
						if typ != ISCPDataType_Tail {
							err = moerr.NewInternalErrorNoCtx(fmt.Sprintf("invalid type %d, should be tail", typ))
							data = NewISCPData(true, nil, nil, err)
						} else {
							insertAtmBatch = allocateAtomicBatchIfNeed(insertAtmBatch)
							deleteAtmBatch = allocateAtomicBatchIfNeed(deleteAtmBatch)
							insertAtmBatch.Append(packer, insertData, insTSColIdx, insCompositedPkColIdx)
							deleteAtmBatch.Append(packer, deleteData, delTSColIdx, delCompositedPkColIdx)
							data = NewISCPData(false, insertAtmBatch, deleteAtmBatch, nil)
						}

					}
				}
			}

			noMoreData := data.noMoreData
			active := make([]DataRetrieverConsumer, 0, len(dataRetrievers))
			for i := range dataRetrievers {
				if dataRetrievers[i] != nil && !dataRetrievers[i].IsCanceled() {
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
			consumerCtx, consumerCancel := context.WithCancelCause(ctx)
			defer consumerCancel(nil)
			consumerCtx = context.WithValue(consumerCtx, defines.TenantIDKey{}, catalog.System_Account)
			var handle *RunningJobConsumer
			key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[i], iterCtx.jobIDs[i])
			if runtime != nil {
				var ok bool
				handle, ok = runtime.RegisterRunningConsumer(
					key,
					iterCtx.jobIDs[i],
					iterCtx.lsn[i],
					func() { consumerCancel(errIterationNeedsRecovery) },
					dataRetrievers[i].Cancel,
				)
				if !ok {
					needsRecovery[i] = true
					dataRetrievers[i].Cancel(moerr.NewInternalErrorNoCtx("iscp job consumer canceled"))
					return
				}
				if objectio.WaitInjected(objectio.FJ_ISCPCancelAfterRegisterConsumer) {
					logutil.Infof("ISCP-Task cancel fault wait %s job=%s", objectio.FJ_ISCPCancelAfterRegisterConsumer, iterCtx.jobNames[i])
				}
				if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "iscp:after-register-consumer:"+iterCtx.jobNames[i] {
					logutil.Infof("ISCP-Task injected hook %s", msg)
				}
				// Unregister under the runtime lock before reading the cause,
				// so no fence callback can arrive after the observation.
				// Rollback may already have removed the live fence map entry.
				defer func() {
					runtime.UnregisterRunningConsumer(handle)
					needsRecovery[i] = errors.Is(context.Cause(consumerCtx), errIterationNeedsRecovery)
				}()
			}
			err := consumerEntry.Consume(consumerCtx, dataRetrievers[i])
			if errors.Is(context.Cause(consumerCtx), errIterationNeedsRecovery) {
				return
			}
			if err != nil {
				logutil.Error(
					"ISCP-Task sink consume failed",
					zap.Uint32("tenantID", iterCtx.accountID),
					zap.Uint64("tableID", iterCtx.tableID),
					zap.String("jobName", iterCtx.jobNames[i]),
					zap.Error(err),
					zap.String("from", iterCtx.fromTS.ToString()),
					zap.String("to", iterCtx.toTS.ToString()),
				)
				dataRetrievers[i].SetError(err)
				statuses[i].SetError(err)
			}
		}(i)
	}
	for i := range waitGroups {
		waitGroups[i].Wait()
	}

	cancel()
	changeHandelWg.Wait()
	return needsRecovery
}

func flushFinalJobStatusOnIterationState(
	ctx context.Context,
	cnUUID string,
	cnEngine engine.Engine,
	cnTxnClient client.TxnClient,
	iterCtx *IterationContext,
	jobIdx int,
	status *JobStatus,
	watermark types.TS,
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
	watermark types.TS,
	state int8,
	prevLSN []uint64,
) (err error) {
	jobStatuses = normalizeJobStatuses(jobStatuses, lsns)
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.NewInternalErrorNoCtx("iscp flush job status timeout"))
	defer cancel()
	txnWriter, err := getTxn(ctx, cnEngine, cnTxnClient, "iscp iteration",
		client.WithTxnIsolation(pbtxn.TxnIsolation_SI),
	)
	if err != nil {
		return
	}
	defer func() {
		err = finishISCPTransaction(ctx, txnWriter, err)
		if err != nil && state != ISCPJobState_Running {
			resolved, readErr := reconcileIterationPublication(ctx, cnUUID, cnEngine, cnTxnClient, accountID, tableID, jobNames, jobIDs, lsns)
			if resolved {
				err = nil
			} else {
				err = errors.Join(err, readErr)
			}
		}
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
	watermark types.TS,
	state int8,
	prevLSN uint64,
) (err error) {
	statusJson, err := MarshalJobStatus(jobStatus)
	if err != nil {
		return
	}
	sql := cdc.CDCSQLBuilder.ISCPLogUpdateResultSQL(
		tenantId,
		tableID,
		jobName,
		jobID,
		watermark,
		statusJson,
		state,
		prevLSN,
	)
	expectedState := ISCPJobState_Completed
	if jobStatus.LSN == prevLSN {
		expectedState = ISCPJobState_Running
	}
	sql += fmt.Sprintf(" AND job_state = %d", expectedState)
	result, err := ExecWithResult(ctx, sql, cnUUID, txn)
	if err != nil {
		return
	}
	defer result.Close()
	if result.AffectedRows != 1 {
		return moerr.NewInternalErrorNoCtxf("iscp flush status: update affected %d rows for job %s (id=%d), expected 1",
			result.AffectedRows, jobName, jobID)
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

var GetJobSpecs = func(ctx context.Context, cnUUID string, txn client.TxnOperator, tenantId uint32, tableID uint64, jobName []string, jobIDs []uint64) (jobSpec []*JobSpec, prevStatus []*JobStatus, prevStates []int8, err error) {
	var buf bytes.Buffer
	buf.WriteString("SELECT job_name, job_id, job_spec, job_status, job_state FROM mo_catalog.mo_iscp_log WHERE")
	for i, jobName := range jobName {
		if i > 0 {
			buf.WriteString(" OR")
		}
		buf.WriteString(fmt.Sprintf(" (account_id = %d AND table_id = %d AND job_name = %s AND job_id = %d AND drop_at IS NULL)",
			tenantId, tableID, sqlquote.String(jobName), jobIDs[i]))
	}
	sql := buf.String()
	execResult, err := ExecWithResult(ctx, sql, cnUUID, txn)
	if err != nil {
		return
	}
	defer execResult.Close()
	expectedJobs := make(map[JobKey]int, len(jobName))
	for i := range jobName {
		expectedJobs[JobKey{JobName: jobName[i], JobID: jobIDs[i]}] = i
	}
	jobSpec = make([]*JobSpec, len(jobName))
	prevStatus = make([]*JobStatus, len(jobName))
	prevStates = make([]int8, len(jobName))
	var permanentErrMsg string
	execResult.ReadRows(func(rows int, cols []*vector.Vector) bool {
		currentJobNames := executor.GetStringRows(cols[0])
		currentJobIDs := vector.MustFixedColWithTypeCheck[uint64](cols[1])
		currentStates := vector.MustFixedColWithTypeCheck[int8](cols[4])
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
			prevStates[jobIdx] = currentStates[i]
		}
		return true
	})
	if permanentErrMsg != "" {
		if err == nil {
			err = moerr.NewInternalError(ctx, permanentErrMsg)
		}
		return nil, nil, nil, err
	}
	// Absent exact generations are retired independently; malformed rows above
	// remain errors and never authorize writes to sibling jobs.

	return
}

type permanentError struct{}

func (permanentError) Error() string {
	return "permanent error"
}

func isPermanentError(err error) bool {
	var target permanentError
	return errors.As(err, &target)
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

func initSQLSource(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator, source TableInfo) (*plan.TableDef, error) {
	db, err := cnEngine.Database(ctx, source.DBName, txnOp)
	if err != nil {
		return nil, err
	}
	rel, err := db.Relation(ctx, source.TableName, nil)
	if err != nil {
		return nil, err
	}
	if source.TableID != 0 && rel.GetTableID(ctx) != source.TableID {
		return nil, moerr.NewInternalError(ctx, "iscp source relation changed")
	}
	return rel.CopyTableDef(ctx), nil
}

func initSQLSessionVars(tableDef *plan.TableDef, indexName string) ([]byte, error) {
	for _, idx := range tableDef.GetIndexes() {
		if idx.IndexName == indexName {
			return catalog.IndexParamsSessionVars(idx.IndexAlgoParams)
		}
	}
	return nil, nil
}

type snapshotBuildContext struct {
	database string
	table    *plan.TableDef
	resolve  func(string, bool, bool) (any, error)
}

func (c snapshotBuildContext) QryDatabase() string              { return c.database }
func (c snapshotBuildContext) OriginalTableDef() *plan.TableDef { return c.table }
func (c snapshotBuildContext) ResolveVariable(name string, system, global bool) (any, error) {
	if c.resolve == nil {
		return nil, moerr.NewInternalErrorNoCtx("iscp index build variable resolver is unavailable")
	}
	return c.resolve(name, system, global)
}

func sourceSnapshotStatements(ctx context.Context, build snapshotBuildContext, indexName string) ([]string, error) {
	defs := make(map[string]*plan.IndexDef)
	var algo string
	for _, idx := range build.table.Indexes {
		if idx.TableExist && idx.IndexName == indexName {
			defs[catalog.ToLower(idx.IndexAlgoTableType)] = idx
			algo = idx.IndexAlgo
		}
	}
	if plugin, ok := indexplugin.Get(algo); ok {
		if init, ok := plugin.Compile().(compileplugin.SourceSnapshotInitializer); ok {
			return init.SourceSnapshotInitSQL(build, defs)
		}
	}
	return nil, moerr.NewInternalErrorf(ctx, "index %q has no full-source initializer", indexName)
}

// initSQLResolver overlays typed, persisted vars on the underlying resolver.
// The DDL's build-only settings can override the catalog for one rebuild.
func initSQLResolver(sessionVars []byte, fallback func(string, bool, bool) (any, error)) (func(string, bool, bool) (any, error), error) {
	if len(sessionVars) == 0 {
		return fallback, nil
	}
	// Persisted settings use JSON text; NewMetadata expects binary bytejson.
	md, err := sqlexec.NewMetadataFromJson(string(sessionVars))
	if err != nil {
		return nil, err
	}
	if md == nil {
		return fallback, nil
	}
	return func(name string, isSystemVar, isGlobalVar bool) (interface{}, error) {
		if v, verr := md.ResolveVariableFunc(name, isSystemVar, isGlobalVar); verr == nil && v != nil {
			return v, nil
		}
		if fallback != nil {
			return fallback(name, isSystemVar, isGlobalVar)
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
) (err error) {
	if run == nil {
		return nil
	}
	if runtime == nil {
		return run(ctx)
	}
	key := NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[0], iterCtx.jobIDs[0])
	initCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	handle, ok := runtime.RegisterRunningConsumer(
		key,
		iterCtx.jobIDs[0],
		iterCtx.lsn[0],
		func() { cancel(errIterationNeedsRecovery) },
		nil,
	)
	if !ok {
		return errInitSQLJobFenced
	}
	defer func() {
		runtime.UnregisterRunningConsumer(handle)
		if errors.Is(context.Cause(initCtx), errIterationNeedsRecovery) {
			err = errors.Join(errIterationNeedsRecovery, err)
		}
	}()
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
) (err error) {
	info := &ConsumerInfo{InitSQL: sql, IndexName: indexName, SrcTable: TableInfo{DBName: dbName, TableName: tableName}}
	return processInitSQL(ctx, cnUUID, cnEngine, cnTxnClient, info, nil, nil, nil)
}

type initSQLReindexGuardKey struct{}

// GuardInitSQLReindex fences the initializer after REINDEX holds its DDL
// locks and before it changes the index. Foreground REINDEX has no guard.
func GuardInitSQLReindex(ctx context.Context, txn client.TxnOperator) error {
	guard, ok := ctx.Value(initSQLReindexGuardKey{}).(func(client.TxnOperator) error)
	if !ok {
		return nil
	}
	return guard(txn)
}

func isInitSQLReindex(ctx context.Context, statements []string) bool {
	if len(statements) != 1 {
		return false
	}
	stmts, err := parsers.Parse(ctx, dialect.MYSQL, statements[0], 1)
	for _, stmt := range stmts {
		defer stmt.Free()
	}
	if err != nil || len(stmts) != 1 {
		return false
	}
	alter, ok := stmts[0].(*tree.AlterTable)
	if !ok || len(alter.Options) != 1 || alter.PartitionOption != nil {
		return false
	}
	reindex, ok := alter.Options[0].(*tree.AlterOptionAlterReIndex)
	return ok && reindex.ForceSync
}

func processInitSQL(ctx context.Context, cnUUID string, cnEngine engine.Engine, cnTxnClient client.TxnClient, info *ConsumerInfo, before func(*sqlexec.SqlProcess) error, complete func(*sqlexec.SqlProcess, types.TS) error, uncertain *bool) (err error) {
	var statements []string
	if !info.InitSQLCoversSnapshot {
		decoded, err := base64.StdEncoding.DecodeString(info.InitSQL)
		if err != nil {
			return err
		}
		statements = splitInitSQL(string(decoded))
	}
	completed := false
	// InitSQL writes model/output data together with the guarded job watermark.
	// Keep its validation snapshot fixed through completion so an optimistic
	// DDL retirement cannot be hidden by an RC commit refresh.
	txnOp, err := sqlexec.GetTxn(ctx, cnEngine, cnTxnClient, "iscp process init sql",
		client.WithTxnIsolation(pbtxn.TxnIsolation_SI),
	)
	if txnOp != nil {
		// Commit only when every InitSQL statement succeeded; roll back on any
		// error so a multi-statement InitSQL (postings-populate + WAND build) is
		// atomic — a mid-sequence failure must not leave the earlier statements
		// committed (which an ISCP retry would then re-apply). Finalize under a
		// bounded cleanup context, and roll back on abnormal unwinding.
		defer func() {
			if err == nil {
				err = ctx.Err()
			}
			cleanupCtx, cancel := context.WithTimeoutCause(context.WithoutCancel(ctx), 5*time.Minute, moerr.NewInternalErrorNoCtx("iscp transaction finish timeout"))
			defer cancel()
			if err != nil || !completed {
				rollbackErr := txnOp.Rollback(cleanupCtx)
				if uncertain != nil && rollbackErr != nil {
					*uncertain = true
				}
				if rollbackErr != nil {
					err = errors.Join(err, rollbackErr)
				}
				return
			}
			err = txnOp.Commit(cleanupCtx)
			if uncertain != nil && err != nil {
				*uncertain = true
			}
		}()
	}
	// injection is for ut

	if msg, injected := objectio.ISCPExecutorInjected(); injected {
		switch msg {
		case "processInitSQLNewTxn":
			err = moerr.NewInternalErrorNoCtx(msg)
		case "processInitSQLSnapshot":
			objectio.WaitForISCPExecutorFault(ctx, msg)
		}
	}
	if err != nil {
		return
	}
	err = cnEngine.New(ctx, txnOp)
	if err != nil {
		return
	}

	var source *plan.TableDef
	var sessionVars []byte
	dbName, tableName := info.SrcTable.DBName, info.SrcTable.TableName
	if dbName != "" && tableName != "" && info.IndexName != "" {
		source, err = initSQLSource(ctx, cnEngine, txnOp, info.SrcTable)
		if err != nil {
			return
		}
		sessionVars, err = initSQLSessionVars(source, info.IndexName)
		if err != nil {
			return
		}
	}
	if info.InitSQLCoversSnapshot && (info.SrcTable.TableID == 0 || source == nil) {
		return moerr.NewInternalError(ctx, "iscp source relation changed")
	}

	accountId, aerr := defines.GetAccountId(ctx)
	if aerr != nil {
		err = aerr
		return
	}
	resolver, rerr := initSQLResolver(sessionVars, executor.DefaultResolveVariable)
	if rerr != nil {
		err = rerr
		return
	}
	sqlctx := sqlexec.NewSqlContext(ctx, cnUUID, txnOp, accountId, resolver)
	sqlproc := sqlexec.NewSqlProcessWithContext(sqlctx)
	statementProc := sqlproc
	var guardedReindex, guardRan bool
	if before != nil {
		guardedReindex = info.ConsumerType == int8(ConsumerType_IndexSync) &&
			!info.InitSQLCoversSnapshot && isInitSQLReindex(ctx, statements)
		if guardedReindex {
			// DDL that retires an index takes catalog and table locks before
			// updating mo_iscp_log. Let the REINDEX action take them first too.
			guard := func(txn client.TxnOperator) error {
				if txn != txnOp {
					return moerr.NewInternalError(ctx, "iscp reindex guard transaction changed")
				}
				if err := before(sqlproc); err != nil {
					return err
				}
				guardRan = true
				return nil
			}
			statementCtx := *sqlctx
			statementCtx.Ctx = context.WithValue(ctx, initSQLReindexGuardKey{}, guard)
			statementProc = sqlexec.NewSqlProcessWithContext(&statementCtx)
		} else if err = before(sqlproc); err != nil {
			return err
		}
	}
	if info.InitSQLCoversSnapshot {
		buildResolver, rerr := initSQLResolver(info.SnapshotBuildVars, resolver)
		if rerr != nil {
			return rerr
		}
		statements, err = sourceSnapshotStatements(ctx, snapshotBuildContext{database: dbName, table: source, resolve: buildResolver}, info.IndexName)
		if err != nil {
			return err
		}
	}
	for _, stmt := range statements {
		if stmt == "" {
			continue
		}
		res, e := sqlexec.RunSql(statementProc, stmt)
		if e != nil {
			err = e
			return
		}
		res.Close()
	}
	if guardedReindex && !guardRan {
		return moerr.NewInternalError(ctx, "iscp reindex did not run its guard")
	}
	if err = ctx.Err(); err != nil {
		return
	}
	if complete != nil {
		err = complete(sqlproc, types.TimestampToTS(txnOp.SnapshotTS()))
	}
	completed = true
	return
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

func finishISCPTransaction(ctx context.Context, txnOp client.TxnOperator, err error) error {
	if txnOp == nil {
		return err
	}
	cleanupCtx, cancel := context.WithTimeoutCause(
		context.WithoutCancel(ctx),
		time.Minute*5,
		moerr.NewInternalErrorNoCtx("iscp transaction finish timeout"),
	)
	defer cancel()
	if err != nil {
		if rollbackErr := txnOp.Rollback(cleanupCtx); rollbackErr != nil {
			return errors.Join(err, rollbackErr)
		}
		return err
	}
	return txnOp.Commit(cleanupCtx)
}
