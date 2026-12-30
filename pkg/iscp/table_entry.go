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
) (newCreate bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := JobKey{
		JobName: jobName,
		JobID:   jobID,
	}
	jobEntry, ok := t.jobs[key]
	if !ok || jobEntry.jobID < jobID {
		newCreate = true
		jobEntry = NewJobEntryWithStatus(t, jobName, jobSpec, jobStatus, jobID, watermark, state, dropAt)
		t.jobs[key] = jobEntry
		return
	}
	if jobEntry.jobID > jobID {
		return
	}
	jobEntry.update(ctx, jobSpec, jobStatus, watermark, state, dropAt)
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

func (t *TableEntry) gcInMemoryJob(threshold time.Duration) (isEmpty bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	jobsToDelete := make([]JobKey, 0)
	now := time.Now()
	for _, jobEntry := range t.jobs {
		loc := now.Location()
		if jobEntry.dropAt != 0 && uint64(now.Unix())-uint64(threshold) >= uint64(jobEntry.dropAt.ToDatetime(loc).UnixTimestamp(loc)) {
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
		if !sinker.isActiveAndCompleted() {
			continue
		}
		if t.exec != nil && t.exec.IsJobFenced(NewJobRuntimeKey(t.accountID, t.tableID, sinker.jobName, sinker.jobID)) {
			continue
		}
		candidates = append(candidates, sinker)
	}
	iterations := make([]*IterationContext, 0, len(candidates))
	shareableIterations := make([]*IterationContext, 0, len(candidates))
	minFromTS = types.MaxTs()
	for _, sinker := range candidates {
		if sinker.watermark.IsEmpty() {
			iterations = append(iterations, &IterationContext{
				tableID:   t.tableID,
				accountID: t.accountID,
				jobNames:  []string{sinker.jobName},
				jobIDs:    []uint64{sinker.jobID},
				lsn:       []uint64{sinker.currentLSN + 1},
				fromTS:    types.TS{},
				toTS:      types.TS{},
			})
			continue
		}
		ok, from, to, share := sinker.jobSpec.Check(candidates, sinker, types.MaxTs())
		if !ok {
			continue
		}
		foundIteration := false
		// InitSQL requires a single-job iteration even when the ranges match.
		if share && sinker.stage != JobStage_Init {
			for _, iter := range shareableIterations {
				if iter.fromTS.EQ(&from) && iter.toTS.EQ(&to) {
					iter.jobNames = append(iter.jobNames, sinker.jobName)
					iter.jobIDs = append(iter.jobIDs, sinker.jobID)
					iter.lsn = append(iter.lsn, sinker.currentLSN+1)
					foundIteration = true
					break
				}
			}
		}
		if !foundIteration {
			iter := &IterationContext{
				tableID:   t.tableID,
				accountID: t.accountID,
				jobNames:  []string{sinker.jobName},
				jobIDs:    []uint64{sinker.jobID},
				lsn:       []uint64{sinker.currentLSN + 1},
				fromTS:    from,
				toTS:      to,
			}
			iterations = append(iterations, iter)
			if sinker.stage != JobStage_Init {
				shareableIterations = append(shareableIterations, iter)
			}
			if from.LT(&minFromTS) {
				minFromTS = from
			}
		}
	}
	return iterations, minFromTS
}

// markIterationPending records ownership only after a worker accepts the
// iteration. Validate the complete shared iteration before changing any job so
// the in-memory transition is all-or-nothing.
func (t *TableEntry) markIterationPending(iter *IterationContext) error {
	if iter == nil || len(iter.jobNames) != len(iter.jobIDs) || len(iter.jobNames) != len(iter.lsn) {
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
	for i, job := range jobs {
		job.currentLSN = iter.lsn[i]
		job.state = ISCPJobState_Pending
		job.idleWatermarkStale = false
	}
	return nil
}

func (t *TableEntry) UpdateWatermark(iter *IterationContext) error {
	if iter.fromTS.GE(&iter.toTS) {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(iter.jobNames) != len(iter.jobIDs) || len(iter.jobNames) != len(iter.lsn) {
		return moerr.NewInternalErrorNoCtx("invalid ISCP clean iteration")
	}
	for i, jobName := range iter.jobNames {
		jobEntry := t.jobs[JobKey{
			JobName: jobName,
			JobID:   iter.jobIDs[i],
		}]
		if jobEntry == nil || !jobEntry.isActiveAndCompleted() || jobEntry.currentLSN+1 != iter.lsn[i] || (t.exec != nil && t.exec.IsJobFenced(NewJobRuntimeKey(t.accountID, t.tableID, jobName, iter.jobIDs[i]))) {
			return nil
		}
		next := jobEntry.watermark.Next()
		if !next.EQ(&iter.fromTS) {
			return moerr.NewInternalErrorNoCtxf("ISCP clean iteration watermark mismatch for job %s/%d", jobName, iter.jobIDs[i])
		}
	}
	for i, jobName := range iter.jobNames {
		t.jobs[JobKey{JobName: jobName, JobID: iter.jobIDs[i]}].watermark = iter.toTS
	}
	return nil
}

type watermarkFlush struct {
	table     *TableEntry
	job       *JobEntry
	lsn       uint64
	watermark types.TS
}

func (t *TableEntry) idleWatermarkFlushes(threshold time.Duration) []watermarkFlush {
	t.mu.RLock()
	defer t.mu.RUnlock()
	var updates []watermarkFlush
	for _, job := range t.jobs {
		if !job.isActiveAndCompleted() || job.idleWatermarkStale ||
			job.watermark.Physical()-job.persistedWatermark.Physical() < threshold.Nanoseconds() {
			continue
		}
		if t.exec != nil && t.exec.IsJobFenced(NewJobRuntimeKey(t.accountID, t.tableID, job.jobName, job.jobID)) {
			continue
		}
		updates = append(updates, watermarkFlush{table: t, job: job, lsn: job.currentLSN, watermark: job.watermark})
	}
	return updates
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
