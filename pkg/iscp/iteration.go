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
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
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
	iterCtx = runtime.skipFencedJobs(iterCtx)
	if iterCtx == nil {
		return nil
	}
	packer := types.NewPacker()
	defer packer.Close()

	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx = runtime.withIterationLease(ctx)
	ctxWithoutTimeout := ctx
	ctx, cancel := context.WithTimeoutCause(ctx, time.Hour, moerr.NewInternalErrorNoCtx("iscp iteration timeout"))
	defer cancel()

	txnOp, err := getTxn(ctx, cnEngine, cnTxnClient, "iscp iteration")
	if err != nil {
		return err
	}
	defer func() {
		// This transaction owns only the source/catalog view.
		err = finishISCPTransaction(ctx, txnOp, err)
	}()

	statuses := make([]*JobStatus, len(iterCtx.jobNames))
	jobSpecs, prevStatus, err := GetJobSpecs(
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
	iterCtx, jobSpecs, prevStatus, err = skipPublishedJobs(ctx, cnUUID, txnOp, iterCtx, jobSpecs, prevStatus)
	if err != nil || iterCtx == nil {
		return err
	}
	statuses = statuses[:len(iterCtx.jobNames)]
	preLSN := make([]uint64, len(iterCtx.jobNames))
	for i := range iterCtx.jobNames {
		preLSN[i] = iterCtx.lsn[i] - 1
	}

	var needInit bool
	for i := range prevStatus {
		if prevStatus[i].Stage == JobStage_Init && jobSpecs[i].ConsumerInfo.InitSQL != "" {
			if len(iterCtx.jobNames) != 1 {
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
					types.MaxTs(),
					"init sql is not supported for multiple jobs",
					preLSN,
				)
			}
			needInit = true
			break
		}
	}
	if needInit {
		info := &jobSpecs[0].ConsumerInfo
		if info.ConsumerType == int8(ConsumerType_IndexSync) && info.IndexName != "" && info.SrcTable.DBName != "" {
			srcCtx := defines.AttachAccountId(ctx, iterCtx.accountID)
			db, e := cnEngine.Database(srcCtx, info.SrcTable.DBName, txnOp)
			if e != nil {
				return e
			}
			rel, e := db.Relation(srcCtx, info.SrcTable.TableName, nil)
			if e != nil {
				return e
			}
			if rel.GetTableID(srcCtx) != iterCtx.tableID {
				return moerr.NewInternalError(ctx, "iscp source relation changed")
			}
			tableDef := rel.CopyTableDef(srcCtx)
			for _, idx := range tableDef.Indexes {
				if idx.IndexName == info.IndexName && idx.IndexAlgo == catalog.MoIndexFullText2Algo.ToString() {
					err := executeFulltext2Init(ctx, runtime, cnUUID, cnEngine, cnTxnClient, iterCtx, db, tableDef, info)
					if errors.Is(err, errInitSQLJobFenced) {
						runtime.deferFencedJobRepair(iterCtx, 0)
						return nil
					}
					return err
				}
			}
		}
		err = runInitSQLWithRuntime(
			ctx,
			runtime,
			iterCtx,
			func(initCtx context.Context) error {
				ctxWithAccount := context.WithValue(initCtx, defines.TenantIDKey{}, iterCtx.accountID)
				return ProcessInitSQL(
					ctxWithAccount, cnUUID, cnEngine, cnTxnClient,
					jobSpecs[0].ConsumerInfo.InitSQL,
					jobSpecs[0].ConsumerInfo.SrcTable.DBName,
					jobSpecs[0].ConsumerInfo.SrcTable.TableName,
					jobSpecs[0].ConsumerInfo.IndexName,
				)
			},
		)
		if err != nil {
			if errors.Is(err, errInitSQLJobFenced) {
				runtime.deferFencedJobRepair(iterCtx, 0)
				return nil
			}
			return
		}
		completedStatus := *prevStatus[0]
		completedStatus.Stage = JobStage_Running
		statuses[0] = &completedStatus
		err = retry(
			ctx,
			func() error {
				return FlushJobStatusOnIterationState(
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
					ISCPJobState_Completed,
					preLSN,
				)
			},
			SubmitRetryTimes,
			DefaultRetryInterval,
			SubmitRetryDuration,
		)
		if err != nil {
			return
		}
		return nil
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
	changes, err := CollectChanges(indexSyncChangesContext(ctxWithoutTimeout, jobSpecs), rel, iterCtx.fromTS, iterCtx.toTS, mp)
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
		consumers[i], err = NewConsumer(cnUUID, cnEngine, cnTxnClient, tableDef, jobID, &jobSpecs[i].ConsumerInfo)
		if err != nil {
			return
		}
		if consumer, ok := consumers[i].(*IndexConsumer); ok && consumer.ownsSnapshotPublication() {
			if err = consumer.captureFulltext2Output(ctxWithAccount, db); err != nil {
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

	err = admitIteration(ctx, cnUUID, cnEngine, cnTxnClient, iterCtx, statuses, preLSN)
	if err != nil {
		if runtime != nil {
			for i := range iterCtx.jobNames {
				runtime.deferFencedJobRepair(iterCtx, i)
			}
			return nil
		}
		return err
	}

	needsRecovery := runISCPTaskIterationConsumers(
		ctxWithoutTimeout,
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
		if needsRecovery[i] || (runtime != nil && runtime.IsJobFenced(NewJobRuntimeKey(iterCtx.accountID, iterCtx.tableID, iterCtx.jobNames[i], iterCtx.jobIDs[i]))) {
			runtime.deferFencedJobRepair(iterCtx, i)
			continue
		}
		consumer, indexConsumer := consumers[i].(*IndexConsumer)
		ownsSnapshot := indexConsumer && consumer.ownsSnapshotPublication()
		if status.ErrorCode != 0 || (typ == ISCPDataType_Snapshot && !ownsSnapshot) {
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
				publicationErr = errors.Join(publicationErr, errIterationNeedsRecovery, err)
			}
		}
	}

	return publicationErr
}

// IndexSync can already have a key from a copied or inline-built index, even
// when the key's source INSERT is inside the collected range. Keep its final
// DELETE for every IndexSync range so it can shadow the materialized entry.
func indexSyncChangesContext(ctx context.Context, jobs []*JobSpec) context.Context {
	for _, job := range jobs {
		if job != nil && job.ConsumerInfo.ConsumerType == int8(ConsumerType_IndexSync) {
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
			retriever.atomicOutput = consumer.ownsSnapshotPublication()
		}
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
			var insertData, deleteData *batch.Batch
			var currentHint engine.ChangesHandle_Hint
			var err error
			if changes != nil {
				insertData, deleteData, currentHint, err = changes.Next(ctxWithCancel, mp)
			}
			if insertData != nil {
				dataLength += insertData.RowCount()
			}
			// injection is for ut
			if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "changesNext" {
				err = moerr.NewInternalErrorNoCtx(msg)
				objectio.WaitForISCPExecutorFault(ctxWithCancel, msg)
			}
			if err != nil {
				if insertData != nil {
					insertData.Clean(mp)
				}
				if deleteData != nil {
					deleteData.Clean(mp)
				}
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

	needsRecovery := make([]bool, len(consumers))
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
					func() { consumerCancel(errInitSQLJobFenced) },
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
				defer func() {
					runtime.UnregisterRunningConsumer(handle)
					// A DDL rollback may have removed the fence by now.
					needsRecovery[i] = errors.Is(context.Cause(consumerCtx), errInitSQLJobFenced)
				}()
			}
			err := consumerEntry.Consume(consumerCtx, dataRetrievers[i])
			if err != nil {
				dataRetrievers[i].SetError(err)
				if errors.Is(context.Cause(consumerCtx), errInitSQLJobFenced) {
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
		DefaultRetryTimes,
		DefaultRetryInterval,
		DefaultRetryDuration,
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
	if state == ISCPJobState_Running {
		if exec, ok := ctx.Value(iterationLeaseKey{}).(*ISCPTaskExecutor); ok {
			for _, status := range jobStatuses {
				status.TaskID = exec.daemonTaskID
			}
		}
	}
	ctx = context.WithValue(ctx, defines.TenantIDKey{}, catalog.System_Account)
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.NewInternalErrorNoCtx("iscp flush job status timeout"))
	defer cancel()
	err = runIterationWrite(ctx, cnEngine, cnTxnClient, "iscp iteration status", state == ISCPJobState_Running, func(txnWriter client.TxnOperator) error {
		for i := range jobNames {
			if err := FlushStatus(ctx, cnUUID, txnWriter, accountID, tableID, jobNames[i], jobIDs[i],
				jobStatuses[i], watermark, state, prevLSN[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		if _, managed := ctx.Value(iterationLeaseKey{}).(*ISCPTaskExecutor); managed {
			resolved, readErr := reconcileIterationPublication(ctx, cnUUID, cnEngine, cnTxnClient,
				accountID, tableID, jobNames, jobIDs, jobStatuses, state)
			if resolved {
				return nil
			}
			err = errors.Join(err, readErr)
		}
	}
	return err
}

func FlushStatus(
	ctx context.Context, cnUUID string, txn client.TxnOperator,
	tenantID uint32, tableID uint64, jobName string, jobID uint64,
	jobStatus *JobStatus, watermark types.TS, state int8, prevLSN uint64,
) error {
	return updateJobStatus(ctx, cnUUID, txn, tenantID, tableID, jobName, jobID, jobStatus, watermark, state, prevLSN, true)
}

func updateJobStatus(
	ctx context.Context, cnUUID string, txn client.TxnOperator,
	tenantID uint32, tableID uint64, jobName string, jobID uint64,
	jobStatus *JobStatus, watermark types.TS, state int8, prevLSN uint64, strict bool,
) error {
	statusJSON, err := MarshalJobStatus(jobStatus)
	if err != nil {
		return err
	}
	sql := cdc.CDCSQLBuilder.ISCPLogUpdateResultSQL(tenantID, tableID, jobName, jobID, watermark, statusJSON, state, prevLSN)
	if strict {
		expectedState := ISCPJobState_Completed
		if jobStatus.LSN == prevLSN {
			expectedState = ISCPJobState_Running
		}
		sql += fmt.Sprintf(" AND job_state = %d", expectedState)
	}
	result, err := ExecWithResult(ctx, sql, cnUUID, txn)
	if err != nil {
		return err
	}
	defer result.Close()
	if strict && result.AffectedRows != 1 {
		return moerr.NewInternalErrorNoCtxf("iscp flush status: update affected %d rows for job %s (id=%d), expected 1",
			result.AffectedRows, jobName, jobID)
	}
	return nil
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
) (jobSpec []*JobSpec, prevStatus []*JobStatus, err error) {
	var buf bytes.Buffer
	buf.WriteString("SELECT job_name, job_id, job_spec, job_status FROM mo_catalog.mo_iscp_log WHERE")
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
		}
		return true
	})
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
			types.MaxTs(),
			permanentErrMsg,
			prevLSNs,
		)
		if err == nil {
			err = errPermanent
		}
		return nil, nil, err
	}
	return
}

type permanentError struct{}

func (permanentError) Error() string {
	return "permanent error"
}

var errPermanent error = permanentError{}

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
	watermark types.TS,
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
	ctx, cancel := context.WithTimeoutCause(ctx, time.Minute*5, moerr.NewInternalErrorNoCtx("iscp flush permanent error message timeout"))
	defer cancel()
	jobStatuses = normalizeJobStatuses(jobStatuses, lsns)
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
		watermark,
		ISCPJobState_Error,
		prevLSN,
	)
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

// initSQLSessionVars loads the source table's def and returns the target
// index's captured session_vars blob (algo_params.session_vars, JSON text), or
// nil if absent. Load failures (Database/Relation) and the IndexParamsSessionVars
// parse error are returned so the caller can fail the InitSQL rather than
// silently rebuild with defaults; an absent blob (no index match, or no
// session_vars key) is (nil, nil) — legitimate, skip the overlay.
func initSQLSessionVars(ctx context.Context, cnEngine engine.Engine, txnOp client.TxnOperator, dbName, tableName, indexName string) ([]byte, error) {
	if dbName == "" || tableName == "" || indexName == "" {
		return nil, nil
	}
	db, err := cnEngine.Database(ctx, dbName, txnOp)
	if err != nil {
		return nil, err
	}
	rel, err := db.Relation(ctx, tableName, nil)
	if err != nil {
		return nil, err
	}
	tableDef := rel.CopyTableDef(ctx)
	if tableDef == nil {
		return nil, nil
	}
	for _, idx := range tableDef.Indexes {
		if idx.IndexName != indexName {
			continue
		}
		sv, serr := catalog.IndexParamsSessionVars(idx.IndexAlgoParams)
		if serr != nil {
			return nil, serr
		}
		return sv, nil
	}
	return nil, nil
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
		func() { cancel(errInitSQLJobFenced) },
		nil,
	)
	if !ok {
		return errInitSQLJobFenced
	}
	defer func() {
		runtime.UnregisterRunningConsumer(handle)
		if errors.Is(context.Cause(initCtx), errInitSQLJobFenced) {
			err = errInitSQLJobFenced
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
	txnOp, err := getTxn(ctx, cnEngine, cnTxnClient, "iscp process init sql")
	if err != nil {
		return err
	}
	defer func() {
		err = finishISCPTransaction(ctx, txnOp, err)
	}()
	return processInitSQLInTxn(ctx, cnUUID, cnEngine, txnOp, sql, dbName, tableName, indexName)
}

func processInitSQLInTxn(ctx context.Context, cnUUID string, cnEngine engine.Engine, txnOp client.TxnOperator,
	sql, dbName, tableName, indexName string,
) (err error) {
	decoded, err := base64.StdEncoding.DecodeString(sql)
	if err != nil {
		return err
	}
	sql = string(decoded)
	if msg, injected := objectio.ISCPExecutorInjected(); injected && msg == "processInitSQLNewTxn" {
		return moerr.NewInternalErrorNoCtx(msg)
	}

	// Fetch the target index's captured build-time session vars from
	// algo_params.session_vars (recorded at CREATE INDEX). The InitSQL build
	// (cagra_create/ivfpq_create/...) resolves vars like kmeans_train_percent
	// through this process's resolver; overlaying the captured values lets the
	// background rebuild reproduce the create-time config instead of process
	// defaults. A load/parse failure is surfaced; an absent blob yields nil.
	sessionVars, svErr := initSQLSessionVars(ctx, cnEngine, txnOp, dbName, tableName, indexName)
	if svErr != nil {
		err = svErr
		return
	}

	// Run the InitSQL through sqlexec's background SqlContext rather than the
	// frontend back-exec. sqlexec.RunSql (SqlContext path) runs IsFrontend=false
	// and passes the SqlContext's ResolveVariableFunc straight into the executor
	// opts, so the overlay built from algo_params.session_vars
	// (kmeans_train_percent etc.) actually reaches the cuvs build. The frontend
	// back-exec instead resets the proc resolver to the back session's default
	// (back_exec.go), silently dropping the overlay. initSQLResolver overlays the
	// captured session_vars on top of executor.DefaultResolveVariable.
	accountId, aerr := defines.GetAccountId(ctx)
	if aerr != nil {
		err = aerr
		return
	}
	resolver, rerr := initSQLResolver(sessionVars)
	if rerr != nil {
		err = rerr
		return
	}
	sqlctx := sqlexec.NewSqlContext(ctx, cnUUID, txnOp, accountId, resolver)
	sqlproc := sqlexec.NewSqlProcessWithContext(sqlctx)
	// InitSQL is a JSON array of statements (the multi-statement form), or a JSON
	// string / raw single statement (backward-compat). ISCP has no multi-statement
	// executor, so run each in sequence within this txn.
	for _, stmt := range splitInitSQL(sql) {
		if stmt == "" {
			continue
		}
		res, e := sqlexec.RunSql(sqlproc, stmt)
		if e != nil {
			err = e
			return
		}
		res.Close()
	}
	if err = ctx.Err(); err != nil {
		return
	}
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
