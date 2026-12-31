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
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"go.uber.org/zap"
)

func tableInfoLess(a, b *TableEntry) bool {
	if a.accountID != b.accountID {
		return a.accountID < b.accountID
	}
	return a.tableID < b.tableID
}

func NewTableEntry(
	exec *ISCPTaskExecutor,
	accountID uint32,
	dbID, tableID uint64,
	dbName, tableName string,
) *TableEntry {
	return &TableEntry{
		exec:      exec,
		accountID: accountID,
		jobs:      make(map[JobKey]*JobEntry),
		dbID:      dbID,
		tableID:   tableID,
		dbName:    dbName,
		tableName: tableName,
		mu:        sync.RWMutex{},
	}
}
func (t *TableEntry) AddOrUpdateSinker(
	ctx context.Context,
	jobName string,
	jobSpec *JobSpec,
	jobStatus *JobStatus,
	jobID uint64,
	watermark types.TS,
	state int8,
	dropAt types.Timestamp,
) (newCreate bool, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := JobKey{
		JobName: jobName,
		JobID:   jobID,
	}
	jobEntry, ok := t.jobs[key]
	indexJob := jobSpec.ConsumerInfo.ConsumerType == int8(ConsumerType_IndexSync)
	if !ok {
		newCreate = true
		// Pending/Running is only durable while an iteration is being
		// admitted or executed.  If this is the first time this job is seen
		// by the current executor generation, there cannot be an in-flight
		// worker for it.  Treat the state as completed so the initial
		// snapshot (or the interrupted iteration) can be scheduled again.
		// Without this, a transient task-runner lookup failure can leave a
		// newly registered job permanently invisible to getCandidate().
		if state == ISCPJobState_Pending || state == ISCPJobState_Running {
			state = ISCPJobState_Completed
		}
		jobEntry = NewJobEntryWithStatus(t, jobName, jobSpec, jobStatus, jobID, watermark, state, dropAt)
		t.jobs[key] = jobEntry
	} else {
		budgetChanged := jobEntry.jobSpec.TargetRows != jobSpec.TargetRows ||
			jobEntry.jobSpec.JobType != jobSpec.JobType || jobEntry.isIndexJob != indexJob
		if err = jobEntry.update(ctx, jobSpec, jobStatus, watermark, state, dropAt); err != nil {
			return
		}
		jobEntry.isIndexJob = indexJob
		if !budgetChanged {
			return
		}
	}
	if reason := invalidRowBudgetReason(jobSpec.TargetRows, jobSpec.JobType, indexJob); reason != "" && dropAt == 0 {
		logutil.Warn("ISCP job has an invalid row budget",
			zap.Uint32("account", t.accountID), zap.Uint64("table", t.tableID),
			zap.String("job", jobName), zap.Uint64("jobID", jobID), zap.String("reason", reason))
	}
	return
}

// for UT
func (t *TableEntry) GetWatermark(jobName string) (watermark types.TS, ok bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, sinker := range t.jobs {
		if sinker.jobName == jobName && sinker.dropAt == 0 {
			return sinker.watermark, true
		}
	}
	return types.TS{}, false
}

func (t *TableEntry) getJobState(jobName string) (lsn uint64, state int8, ok bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, job := range t.jobs {
		if job.jobName == jobName && job.dropAt == 0 {
			return job.currentLSN, job.state, true
		}
	}
	return 0, ISCPJobState_Invalid, false
}

func (t *TableEntry) IsEmpty() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.jobs) == 0
}

// sourceTableInfos returns the union of source relations used by active jobs
// on this anchor. The anchor itself is retained for legacy jobs.
func (t *TableEntry) sourceTableInfos() []TableInfo {
	t.mu.RLock()
	defer t.mu.RUnlock()
	seen := make(map[[2]uint64]struct{})
	result := make([]TableInfo, 0)
	for _, job := range t.jobs {
		if job.dropAt != 0 || job.state == ISCPJobState_Error {
			continue
		}
		sources := job.sourceTables
		if len(sources) == 0 {
			sources = []TableInfo{{DBID: t.dbID, TableID: t.tableID, DBName: t.dbName, TableName: t.tableName}}
		}
		for _, source := range sources {
			key := [2]uint64{source.DBID, source.TableID}
			if source.TableID == 0 {
				key[0], key[1] = 0, uint64(len(result)+1)
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			result = append(result, source)
		}
	}
	return result
}

func (t *TableEntry) gcInMemoryJob(threshold time.Duration) (isEmpty bool) {
	return t.gcInMemoryJobAt(time.Now(), threshold)
}

func (t *TableEntry) gcInMemoryJobAt(now time.Time, threshold time.Duration) (isEmpty bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	jobsToDelete := make([]JobKey, 0)
	cutoff := types.UnixMicroToTimestamp(now.Add(-threshold).UnixMicro())
	for _, jobEntry := range t.jobs {
		if jobEntry.dropAt != 0 && jobEntry.dropAt <= cutoff {
			jobsToDelete = append(
				jobsToDelete,
				JobKey{
					JobName: jobEntry.jobName,
					JobID:   jobEntry.jobID,
				},
			)
		}
	}
	for _, jobName := range jobsToDelete {
		delete(t.jobs, jobName)
	}
	if len(jobsToDelete) != 0 {
		logutil.Info(
			"ISCP-Task gc in memory job",
			zap.Uint64("table", t.tableID),
			zap.Any("jobsToDelete", jobsToDelete),
		)
	}
	return len(t.jobs) == 0
}

func (t *TableEntry) getCandidate() (iter []*IterationContext, minFromTS types.TS) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	candidates := make([]*JobEntry, 0, len(t.jobs))
	for _, sinker := range t.jobs {
		if !sinker.IsInitedAndFinished() {
			continue
		}
		if sinker.dropAt != 0 {
			continue
		}
		// Replayed invalid specs stay ineligible without moving their watermark.
		if invalidRowBudgetReason(sinker.jobSpec.TargetRows, sinker.jobSpec.JobType, sinker.isIndexJob) != "" {
			continue
		}
		if t.exec != nil && t.exec.IsJobFenced(NewJobRuntimeKey(t.accountID, t.tableID, sinker.jobName, sinker.jobID)) {
			continue
		}
		candidates = append(candidates, sinker)
	}
	iterations := make([]*IterationContext, 0, len(candidates))
	shareableIterations := make(map[[2]bool][]*IterationContext)
	// Index consumers build and publish their own index generations. Their
	// progress must not affect the range selected for other consumers.
	sharedCandidates := make([]*JobEntry, 0, len(candidates))
	for _, candidate := range candidates {
		if !candidate.isIndexJob {
			sharedCandidates = append(sharedCandidates, candidate)
		}
	}
	minFromTS = types.MaxTs()
	for _, sinker := range candidates {
		budget := iterationRowBudget{target: sinker.jobSpec.TargetRows, jobType: sinker.jobSpec.JobType, captured: true}
		if sinker.watermark.IsEmpty() && sinker.state == ISCPJobState_Completed {
			iterations = append(iterations, &IterationContext{
				tableID:      t.tableID,
				accountID:    t.accountID,
				sourceTables: append([]TableInfo(nil), sinker.sourceTables...),
				indexJob:     sinker.isIndexJob,
				budget:       budget,
				jobNames:     []string{sinker.jobName},
				jobIDs:       []uint64{sinker.jobID},
				lsn:          []uint64{sinker.currentLSN + 1},
				stages:       []int8{sinker.stage},
				fromTS:       types.TS{},
				toTS:         types.TS{},
			})
			continue
		}
		var ok, share bool
		var from, to types.TS
		if sinker.isIndexJob {
			// Each index selects from its own watermark. In-step indexes may
			// share the same read; a lagging index catches up separately.
			if sinker.jobSpec.JobType == TriggerType_Default {
				ok, from, to, _ = checkAlwaysUpdateJobConfig(nil, sinker, types.MaxTs())
			} else {
				spec := *sinker.jobSpec
				spec.Share = false
				ok, from, to, _ = spec.Check(nil, sinker, types.MaxTs())
			}
			share = sinker.jobSpec.JobType != TriggerType_Timed || sinker.jobSpec.Share
		} else {
			ok, from, to, share = sinker.jobSpec.Check(sharedCandidates, sinker, types.MaxTs())
		}
		if !ok {
			continue
		}
		// InitSQL is executed for exactly one job at a time. Keep its iteration
		// out of the shared pool until the durable stage advances to Running.
		if sinker.stage == JobStage_Init {
			share = false
		}
		// A shared stream has one physical batch layout. MV needs retained RowID
		// for historical deletes; index consumers expect the legacy PK-first
		// layout. Sharing only compatible jobs avoids copying/projecting batches.
		retainRowID := sinker.consumerType == ConsumerType_MaterializedView
		foundIteration := false
		if share {
			shareKey := [2]bool{retainRowID, sinker.isIndexJob}
			for _, iter := range shareableIterations[shareKey] {
				if !iter.fromTS.EQ(&from) || !iter.toTS.EQ(&to) || iter.budget.target != budget.target {
					continue
				}
				if sourceTablesUnionSize(iter.sourceTables, sinker.sourceTables) > MaxSourceTables {
					// An oversized union cannot be collected by one iteration.
					continue
				}
				iter.jobNames = append(iter.jobNames, sinker.jobName)
				iter.jobIDs = append(iter.jobIDs, sinker.jobID)
				iter.lsn = append(iter.lsn, sinker.currentLSN+1)
				iter.stages = append(iter.stages, sinker.stage)
				seen := make(map[[2]uint64]struct{}, len(iter.sourceTables))
				for _, source := range iter.sourceTables {
					seen[[2]uint64{source.DBID, source.TableID}] = struct{}{}
				}
				for _, source := range sinker.sourceTables {
					key := [2]uint64{source.DBID, source.TableID}
					if _, exists := seen[key]; !exists {
						iter.sourceTables = append(iter.sourceTables, source)
						seen[key] = struct{}{}
					}
				}
				foundIteration = true
				break
			}
		}
		if !foundIteration {
			iter := &IterationContext{
				tableID:      t.tableID,
				accountID:    t.accountID,
				sourceTables: append([]TableInfo(nil), sinker.sourceTables...),
				indexJob:     sinker.isIndexJob,
				budget:       budget,
				jobNames:     []string{sinker.jobName},
				jobIDs:       []uint64{sinker.jobID},
				lsn:          []uint64{sinker.currentLSN + 1},
				stages:       []int8{sinker.stage},
				fromTS:       from,
				toTS:         to,
			}
			iterations = append(iterations, iter)
			if share && sinker.stage != JobStage_Init {
				shareKey := [2]bool{retainRowID, sinker.isIndexJob}
				shareableIterations[shareKey] = append(shareableIterations[shareKey], iter)
			}
			if from.LT(&minFromTS) {
				minFromTS = from
			}
		}
	}
	return iterations, minFromTS
}

func sourceTablesUnionSize(left, right []TableInfo) int {
	seen := make(map[[2]uint64]struct{}, len(left)+len(right))
	for _, source := range left {
		seen[[2]uint64{source.DBID, source.TableID}] = struct{}{}
	}
	for _, source := range right {
		seen[[2]uint64{source.DBID, source.TableID}] = struct{}{}
	}
	return len(seen)
}

// A filtered iteration shares its original reservation. The LSN alone cannot
// identify an owner: a retry can reserve the same LSN after a failed claim.
type iterationReservation struct {
	table *TableEntry
}

func (t *TableEntry) submitIteration(worker Worker, iter *IterationContext) error {
	// A worker can finish before Submit returns. Publish the reservation first,
	// without holding the table lock across a potentially blocking send.
	if err := t.markIterationPending(iter); err != nil {
		return err
	}
	if err := worker.Submit(iter); err != nil {
		iter.rollbackPending()
		return err
	}
	return nil
}

// Validate the entire group before reserving any member.
func (t *TableEntry) markIterationPending(iter *IterationContext) error {
	if iter == nil ||
		len(iter.jobNames) != len(iter.jobIDs) ||
		len(iter.jobNames) != len(iter.lsn) ||
		len(iter.jobNames) != len(iter.stages) {
		return moerr.NewInternalErrorNoCtx("invalid ISCP iteration")
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	jobs := make([]*JobEntry, len(iter.jobNames))
	for i, jobName := range iter.jobNames {
		job := t.jobs[JobKey{JobName: jobName, JobID: iter.jobIDs[i]}]
		if job == nil {
			return moerr.NewInternalErrorNoCtxf("ISCP job %s/%d no longer exists", jobName, iter.jobIDs[i])
		}
		if job.state != ISCPJobState_Completed || job.currentLSN+1 != iter.lsn[i] {
			return moerr.NewInternalErrorNoCtxf(
				"ISCP job %s/%d changed before admission: state %d, lsn %d, iteration lsn %d",
				jobName,
				iter.jobIDs[i],
				job.state,
				job.currentLSN,
				iter.lsn[i],
			)
		}
		jobs[i] = job
	}
	iter.reservation = &iterationReservation{table: t}
	for i, job := range jobs {
		job.reservation = iter.reservation
		job.currentLSN = iter.lsn[i]
		job.state = ISCPJobState_Pending
	}
	return nil
}

// rollbackPending undoes only the optimistic admission. No consumer has run
// and the claim transaction never committed, so progress is unchanged.
func (iterCtx *IterationContext) rollbackPending() {
	if iterCtx.reservation == nil {
		return
	}
	t := iterCtx.reservation.table
	t.mu.Lock()
	defer t.mu.Unlock()
	for i, name := range iterCtx.jobNames {
		job := t.jobs[JobKey{JobName: name, JobID: iterCtx.jobIDs[i]}]
		if job == nil || job.reservation != iterCtx.reservation ||
			job.state != ISCPJobState_Pending || job.currentLSN != iterCtx.lsn[i] {
			continue
		}
		job.reservation = nil
		job.currentLSN--
		job.state = ISCPJobState_Completed
	}
}

func (t *TableEntry) UpdateWatermark(iter *IterationContext) error {
	if iter.fromTS.GE(&iter.toTS) {
		return nil
	}
	if len(iter.jobNames) != len(iter.jobIDs) {
		return moerr.NewInternalErrorNoCtx("invalid ISCP watermark iteration")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	// Validate the complete shared iteration before advancing any member. Init
	// owns a lifecycle transition and may only be completed by the worker after
	// InitSQL succeeds; a clean-table maintenance pass cannot prove that.
	for i, jobName := range iter.jobNames {
		jobEntry := t.jobs[JobKey{
			JobName: jobName,
			JobID:   iter.jobIDs[i],
		}]
		if jobEntry == nil {
			return moerr.NewInternalErrorNoCtxf(
				"ISCP job %s/%d no longer exists", jobName, iter.jobIDs[i])
		}
		if jobEntry.stage == JobStage_Init {
			return moerr.NewInternalErrorNoCtxf(
				"ISCP job %s/%d cannot advance watermark before initialization",
				jobName, iter.jobIDs[i])
		}
		expectedFrom := jobEntry.watermark.Next()
		if !expectedFrom.EQ(&iter.fromTS) {
			// No member has been advanced yet, so fencing a discontinuity cannot
			// leave a shared iteration partially applied in memory.
			return jobEntry.UpdateWatermark(
				iter.fromTS, iter.toTS, t.exec.option.FlushWatermarkInterval)
		}
	}
	for i, jobName := range iter.jobNames {
		t.jobs[JobKey{JobName: jobName, JobID: iter.jobIDs[i]}].watermark = iter.toTS
	}
	return nil
}

type watermarkFlushReservation struct {
	jobKey            JobKey
	currentLSN        uint64
	previousPersisted types.TS
	flushedWatermark  types.TS
}

func (t *TableEntry) tryFlushWatermark(
	ctx context.Context,
	txn client.TxnOperator,
	threshold time.Duration,
) (reservations []watermarkFlushReservation, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for jobKey, jobEntry := range t.jobs {
		previousPersisted := jobEntry.persistedWatermark
		needFlush, flushErr := jobEntry.tryFlushWatermark(ctx, txn, threshold)
		if flushErr != nil {
			return reservations, flushErr
		}
		if needFlush {
			reservations = append(reservations, watermarkFlushReservation{
				jobKey:            jobKey,
				currentLSN:        jobEntry.currentLSN,
				previousPersisted: previousPersisted,
				flushedWatermark:  jobEntry.watermark,
			})
		}
	}
	return reservations, nil
}

func (t *TableEntry) rollbackWatermarkFlushes(reservations []watermarkFlushReservation) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, reservation := range reservations {
		jobEntry := t.jobs[reservation.jobKey]
		if jobEntry == nil ||
			jobEntry.currentLSN != reservation.currentLSN ||
			jobEntry.state != ISCPJobState_Pending ||
			!jobEntry.persistedWatermark.EQ(&reservation.flushedWatermark) {
			continue
		}
		jobEntry.state = ISCPJobState_Completed
		jobEntry.persistedWatermark = reservation.previousPersisted
	}
}

func (t *TableEntry) String() string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	tableStr := fmt.Sprintf("\tTable[%d,%s-%d,%s-%d]", t.accountID, t.dbName, t.dbID, t.tableName, t.tableID)
	tableStr += "\n"
	for _, sinker := range t.jobs {
		tableStr += fmt.Sprintf("\t\t%s\n", sinker.StringLocked())
	}
	return tableStr
}
