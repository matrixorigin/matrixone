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
	"time"

	"github.com/matrixorigin/matrixone/pkg/cdc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"go.uber.org/zap"
)

const (
	PermanentErrorThreshold = 10000
)

func NewJobEntry(
	tableInfo *TableEntry,
	jobName string,
	jobSpec *JobSpec,
	jobID uint64,
	watermark types.TS,
	state int8,
	dropAt types.Timestamp,
) *JobEntry {
	return NewJobEntryWithStatus(
		tableInfo, jobName, jobSpec, nil, jobID, watermark, state, dropAt,
	)
}

// NewJobEntryWithStatus restores an entry from both catalog state and its
// durable progress and initialization stage. NewJobEntry remains the constructor
// for callers that do not have persisted status.
func NewJobEntryWithStatus(
	tableInfo *TableEntry,
	jobName string,
	jobSpec *JobSpec,
	jobStatus *JobStatus,
	jobID uint64,
	watermark types.TS,
	state int8,
	dropAt types.Timestamp,
) *JobEntry {
	var currentLSN uint64
	stage := JobStage_Running
	if jobStatus != nil {
		currentLSN = jobStatus.LSN
		stage = jobStatus.Stage
	}
	jobEntry := &JobEntry{
		tableInfo:          tableInfo,
		jobName:            jobName,
		jobID:              jobID,
		jobSpec:            &jobSpec.TriggerSpec,
		watermark:          watermark,
		persistedWatermark: watermark,
		state:              state,
		stage:              stage,
		dropAt:             dropAt,
		currentLSN:         currentLSN,
	}
	return jobEntry
}

func (jobEntry *JobEntry) update(
	ctx context.Context,
	jobSpec *JobSpec,
	jobStatus *JobStatus,
	watermark types.TS,
	state int8,
	dropAt types.Timestamp,
) {
	jobEntry.jobSpec = &jobSpec.TriggerSpec
	jobEntry.dropAt = dropAt
	if jobEntry.state == ISCPJobState_Error {
		return
	}
	// A job generation's stage only advances. Initialization can complete
	// without changing the LSN or iteration state.
	if jobEntry.stage < jobStatus.Stage {
		jobEntry.stage = jobStatus.Stage
	}
	needApply := false
	if jobEntry.currentLSN < jobStatus.LSN {
		needApply = true
	}
	if jobEntry.currentLSN == jobStatus.LSN && jobEntry.state < state {
		needApply = true
	}
	if needApply {
		jobEntry.currentLSN = jobStatus.LSN
		jobEntry.persistedWatermark = watermark
		jobEntry.watermark = watermark
		jobEntry.state = state
	}
}

func (jobEntry *JobEntry) isActiveAndCompleted() bool {
	return jobEntry.dropAt == 0 && jobEntry.state == ISCPJobState_Completed
}

func (jobEntry *JobEntry) tryFlushWatermark(
	ctx context.Context,
	txn client.TxnOperator,
	threshold time.Duration,
) (bool, error) {
	if !jobEntry.isActiveAndCompleted() ||
		jobEntry.watermark.Physical()-jobEntry.persistedWatermark.Physical() < threshold.Nanoseconds() {
		return false, nil
	}
	sql := cdc.CDCSQLBuilder.ISCPLogAdvanceWatermarkSQL(
		jobEntry.tableInfo.accountID,
		jobEntry.tableInfo.tableID,
		jobEntry.jobName,
		jobEntry.jobID,
		jobEntry.watermark,
		jobEntry.currentLSN,
	)
	result, err := ExecWithResult(
		ctx,
		sql,
		jobEntry.tableInfo.exec.cnUUID,
		txn,
	)
	if err != nil {
		logutil.Error(
			"ISCP-Task flush watermark failed",
			zap.String("job", jobEntry.jobName),
			zap.String("table", jobEntry.tableInfo.tableName),
			zap.String("database", jobEntry.tableInfo.dbName),
			zap.Uint64("tableID", jobEntry.tableInfo.tableID),
			zap.Uint64("jobID", jobEntry.jobID),
			zap.String("watermark", jobEntry.watermark.ToString()),
			zap.String("persistedWatermark", jobEntry.persistedWatermark.ToString()),
			zap.Error(err),
		)
		return false, err
	}
	defer result.Close()
	if result.AffectedRows != 1 {
		return false, moerr.NewInternalErrorNoCtxf("iscp flush watermark: update affected %d rows for job %s (id=%d), expected 1", result.AffectedRows, jobEntry.jobName, jobEntry.jobID)
	}
	return true, nil
}

func (jobEntry *JobEntry) StringLocked() string {
	stateStr := "I"
	switch jobEntry.state {
	case ISCPJobState_Running:
		stateStr = "R"
	case ISCPJobState_Completed:
		stateStr = "F"
	case ISCPJobState_Error:
		stateStr = "E"
	case ISCPJobState_Canceled:
		stateStr = "C"
	}
	return fmt.Sprintf(
		"Index[%s-%d]%s,%v[%v]%v",
		jobEntry.jobName,
		jobEntry.jobID,
		jobEntry.watermark.ToString(),
		jobEntry.jobSpec,
		stateStr,
		jobEntry.dropAt,
	)
}
