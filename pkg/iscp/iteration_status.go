// Copyright 2026 Matrix Origin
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
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/sqlquote"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/task"
	"github.com/matrixorigin/matrixone/pkg/pb/timestamp"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

var errIterationNeedsRecovery = moerr.NewInternalErrorNoCtx("iscp iteration needs durable recovery")

type iterationLeaseKey struct{}

func (exec *ISCPTaskExecutor) withIterationLease(ctx context.Context) context.Context {
	if exec == nil || exec.daemonTaskID == 0 {
		return ctx
	}
	return context.WithValue(ctx, iterationLeaseKey{}, exec)
}

// Serialize short catalog transitions with daemon claims. An output writer
// fences on its Running job row, which the claim revokes transactionally.
func guardIterationLease(ctx context.Context, txnOp client.TxnOperator, admitting bool) error {
	exec, _ := ctx.Value(iterationLeaseKey{}).(*ISCPTaskExecutor)
	if exec == nil {
		return nil
	}
	sysCtx := defines.AttachAccountId(ctx, catalog.System_Account)
	query := fmt.Sprintf(
		"UPDATE mo_task.sys_daemon_task SET task_runner = task_runner WHERE task_id = %d AND task_metadata_executor = %d AND task_type = 'ISCP' AND task_runner = %s",
		exec.daemonTaskID, task.TaskCode_ISCPExecutor, sqlquote.String(exec.cnUUID),
	)
	if admitting {
		query += fmt.Sprintf(" AND task_status = %d", task.TaskStatus_Running)
	} else {
		// Restart repairs durable state before its control handler returns
		// the daemon to Running. Cancellation closes both write paths.
		query += fmt.Sprintf(" AND task_status IN (%d, %d, %d, %d)", task.TaskStatus_Running,
			task.TaskStatus_PauseRequested, task.TaskStatus_ResumeRequested, task.TaskStatus_RestartRequested)
	}
	result, err := ExecWithResult(sysCtx, query, exec.cnUUID, txnOp)
	if err != nil {
		return err
	}
	defer result.Close()
	if result.AffectedRows != 1 {
		return moerr.NewInvalidTask(ctx, exec.cnUUID, exec.daemonTaskID)
	}
	return nil
}

func runIterationWrite(ctx context.Context, eng engine.Engine, tc client.TxnClient, info string, admitting bool, write func(client.TxnOperator) error) error {
	return runIterationTxn(ctx, eng, tc, info, func(op client.TxnOperator) error {
		// Match the daemon claim's lock order: lease row, then job rows.
		if err := guardIterationLease(ctx, op, admitting); err != nil {
			return err
		}
		return write(op)
	})
}

// Pin the snapshot through commit. RC commit refresh can hide a conflicting
// retirement, takeover or replacement of a Running generation.
func runIterationTxn(ctx context.Context, eng engine.Engine, tc client.TxnClient, info string, write func(client.TxnOperator) error) (err error) {
	op, err := getTxn(ctx, eng, tc, info, client.WithTxnIsolation(txn.TxnIsolation_SI))
	if err != nil {
		return err
	}
	finished := false
	defer func() {
		if !finished {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			if rollbackErr := op.Rollback(cleanup); rollbackErr != nil {
				logutil.Errorf("ISCP-Task rollback after abnormal exit failed: %v", rollbackErr)
			}
		}
	}()
	err = write(op)
	if err == nil {
		err = ctx.Err()
	}
	finished = true
	return finishISCPTransaction(ctx, op, err)
}

func previousWatermark(from types.TS) types.TS {
	if from.IsEmpty() {
		return from
	}
	// Changes are read from an inclusive lower bound.
	return from.Prev()
}

// A failed acknowledgement is ambiguous. Read the exact active generation in
// a new transaction after the writer has been finalized.
func reconcileIterationPublication(ctx context.Context, cnUUID string, eng engine.Engine, tc client.TxnClient,
	accountID uint32, tableID uint64, names []string, ids []uint64, statuses []*JobStatus, targetState int8,
) (resolved bool, err error) {
	op, err := getTxn(ctx, eng, tc, "iscp reconcile publication")
	if err != nil {
		return false, err
	}
	defer func() {
		err = finishISCPTransaction(ctx, op, err)
		resolved = resolved && err == nil
	}()
	if err := op.UpdateSnapshot(ctx, timestamp.Timestamp{}); err != nil {
		return false, err
	}
	for i, name := range names {
		status, state, err := readIterationJob(ctx, cnUUID, op, accountID, tableID, name, ids[i])
		if err != nil {
			return false, err
		}
		if !publicationResolved(status, state, statuses[i], targetState) {
			return false, nil
		}
	}
	return true, nil
}

func publicationResolved(status *JobStatus, state int8, expected *JobStatus, targetState int8) bool {
	if targetState == ISCPJobState_Running {
		// Resume admission only if this attempt's Running marker is durable.
		return status != nil && state == ISCPJobState_Running && status.LSN == expected.LSN && status.StartAt == expected.StartAt
	}
	// A retired/superseded attempt cannot publish again. A terminal state
	// at this LSN includes success even when the caller observed a commit error.
	return status == nil || status.LSN > expected.LSN ||
		state == ISCPJobState_Error || state == ISCPJobState_Canceled ||
		(status.LSN == expected.LSN && state == ISCPJobState_Completed)
}

func readIterationJob(ctx context.Context, cnUUID string, op client.TxnOperator,
	accountID uint32, tableID uint64, name string, id uint64,
) (status *JobStatus, state int8, err error) {
	query := fmt.Sprintf("SELECT job_status, job_state FROM mo_catalog.mo_iscp_log WHERE account_id = %d AND table_id = %d AND job_name = %s AND job_id = %d AND drop_at IS NULL",
		accountID, tableID, sqlquote.String(name), id)
	result, err := ExecWithResult(ctx, query, cnUUID, op)
	if err != nil {
		return nil, 0, err
	}
	defer result.Close()
	result.ReadRows(func(rows int, cols []*vector.Vector) bool {
		for i := 0; i < rows; i++ {
			if status != nil {
				err = moerr.NewInternalError(ctx, "duplicate active ISCP generation")
				return false
			}
			status, err = UnmarshalJobStatus([]byte(cols[0].GetStringAt(i)))
			if err != nil {
				return false
			}
			state = vector.GetFixedAtNoTypeCheck[int8](cols[1], i)
		}
		return true
	})
	return status, state, err
}

func admitIteration(ctx context.Context, cnUUID string, eng engine.Engine, tc client.TxnClient,
	iter *IterationContext, statuses []*JobStatus, prevLSN []uint64,
) error {
	err := retry(ctx, func() error {
		return FlushJobStatusOnIterationState(ctx, cnUUID, eng, tc, iter.accountID, iter.tableID,
			iter.jobNames, iter.jobIDs, iter.lsn, statuses, previousWatermark(iter.fromTS), ISCPJobState_Running, prevLSN)
	}, DefaultRetryTimes, DefaultRetryInterval, DefaultRetryDuration)
	if err != nil {
		return errors.Join(errIterationNeedsRecovery, err)
	}
	return nil
}

func skipPublishedJobs(ctx context.Context, cnUUID string, txn client.TxnOperator, iter *IterationContext,
	specs []*JobSpec, previous []*JobStatus,
) (*IterationContext, []*JobSpec, []*JobStatus, error) {
	var kept []int
	for i, status := range previous {
		if status == nil {
			// DDL can retire a queued generation before the worker reads it.
			continue
		}
		if status.LSN < iter.lsn[i] {
			kept = append(kept, i)
			continue
		}
		current, state, err := readIterationJob(ctx, cnUUID, txn, iter.accountID, iter.tableID, iter.jobNames[i], iter.jobIDs[i])
		if err != nil {
			return nil, nil, nil, err
		}
		if !publicationResolved(current, state, &JobStatus{LSN: iter.lsn[i]}, ISCPJobState_Completed) {
			return nil, nil, nil, errIterationNeedsRecovery
		}
	}
	if len(kept) == len(iter.jobNames) {
		return iter, specs, previous, nil
	}
	keepSpecs := make([]*JobSpec, 0, len(kept))
	keepStatus := make([]*JobStatus, 0, len(kept))
	for _, i := range kept {
		keepSpecs = append(keepSpecs, specs[i])
		keepStatus = append(keepStatus, previous[i])
	}
	return iter.retainJobs(kept), keepSpecs, keepStatus, nil
}

// Repair only this job after its DDL drains. The scheduler retries failures
// on later ticks without canceling its worker or retaining a worker slot.
func (exec *ISCPTaskExecutor) deferFencedJobRepair(iter *IterationContext, i int) {
	exec.runtimeMu.Lock()
	defer exec.runtimeMu.Unlock()
	if exec.fencedRepairs == nil {
		exec.fencedRepairs = make(map[JobRuntimeKey]uint64)
	}
	exec.fencedRepairs[NewJobRuntimeKey(iter.accountID, iter.tableID, iter.jobNames[i], iter.jobIDs[i])] = iter.lsn[i]
}

func (exec *ISCPTaskExecutor) repairFencedJobs(ctx context.Context) {
	exec.runtimeMu.Lock()
	ready := make(map[JobRuntimeKey]uint64)
	for key, lsn := range exec.fencedRepairs {
		if !exec.isJobFencedLocked(key, time.Now()) {
			ready[key] = lsn
		}
		if len(ready) >= 128 {
			break
		}
	}
	exec.runtimeMu.Unlock()
	if len(ready) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(exec.withIterationLease(ctx), time.Second)
	defer cancel()
	for key, lsn := range ready {
		queued := false
		err := runIterationWrite(ctx, exec.txnEngine, exec.cnTxnClient, "iscp repair fenced job", false, func(op client.TxnOperator) error {
			sql := fmt.Sprintf("UPDATE mo_catalog.mo_iscp_log SET job_state = %d WHERE account_id = %d AND table_id = %d AND job_name = %s AND job_id = %d AND drop_at IS NULL AND job_state = %d AND JSON_EXTRACT(job_status, '$.LSN') = '%d'",
				ISCPJobState_Completed, key.AccountID, key.TableID, sqlquote.String(key.JobName), key.JobID, ISCPJobState_Running, lsn)
			result, err := ExecWithResult(ctx, sql, exec.cnUUID, op)
			if err != nil {
				return err
			}
			rows := result.AffectedRows
			result.Close()
			if rows == 0 {
				status, state, err := readIterationJob(ctx, exec.cnUUID, op, key.AccountID, key.TableID, key.JobName, key.JobID)
				queued = status != nil && status.LSN == lsn-1 && state == ISCPJobState_Completed
				return err
			}
			return nil
		})
		if err != nil {
			logutil.Errorf("ISCP-Task fenced job recovery failed for %v at LSN %d: %v", key, lsn, err)
			return
		}
		if queued {
			if table, ok := exec.getTable(key.AccountID, key.TableID); ok {
				table.releaseQueuedJob(JobKey{JobName: key.JobName, JobID: key.JobID}, lsn)
			}
		}
		exec.runtimeMu.Lock()
		if exec.fencedRepairs[key] == lsn {
			delete(exec.fencedRepairs, key)
		}
		exec.runtimeMu.Unlock()
	}
}
