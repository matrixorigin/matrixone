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

package iceberg

import (
	"context"
	"strconv"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	icebergwrite "github.com/matrixorigin/matrixone/pkg/iceberg/write"
)

type PublishJobInserter interface {
	InsertPublishJob(ctx context.Context, job model.PublishJob) error
}

type OrphanFileInserter interface {
	InsertOrphanFile(ctx context.Context, file model.OrphanFile) error
}

type PublishAuditRecorder struct {
	DAO PublishJobInserter
}

func (r PublishAuditRecorder) RecordPublish(ctx context.Context, audit icebergwrite.PublishAudit) error {
	if r.DAO == nil {
		return moerr.NewInvalidInput(ctx, "iceberg publish audit recorder requires a DAO")
	}
	return r.DAO.InsertPublishJob(ctx, publishJobFromAudit(audit))
}

func publishJobFromAudit(audit icebergwrite.PublishAudit) model.PublishJob {
	return model.PublishJob{
		AccountID:       audit.AccountID,
		JobID:           audit.JobID,
		SourceDB:        audit.SourceDB,
		SourceTable:     audit.SourceTable,
		TargetCatalogID: audit.TargetCatalogID,
		TargetNamespace: audit.TargetNamespace,
		TargetTable:     audit.TargetTable,
		SourceBatch:     audit.SourceBatch,
		WatermarkStart:  audit.WatermarkStart,
		WatermarkEnd:    audit.WatermarkEnd,
		BusinessWindow:  audit.BusinessWindow,
		SnapshotID:      optionalInt64String(audit.SnapshotID),
		CommitID:        audit.CommitID,
		RowCount:        nonNegativeUint64(audit.RowCount),
		FileCount:       uint64(audit.FileCount),
		Status:          audit.Status,
		ErrorCategory:   audit.ErrorCategory,
		Version:         1,
	}
}

// SQL writers admit the job before any object write. Terminal audit
// updates that row in place so there is no unprotected gap before publication.
type publishJobStore interface {
	AdmitPublishJob(context.Context, model.PublishJob) (string, error)
	FinishPublishJob(context.Context, model.PublishJob, string) error
	RemoveRunningPublishJob(context.Context, model.PublishJob, string) error
}

type runningPublishAuditRecorder struct {
	store publishJobStore
	token string
}

func (r runningPublishAuditRecorder) RecordPublish(ctx context.Context, audit icebergwrite.PublishAudit) error {
	job := publishJobFromAudit(audit)
	return retryPublishJobFinalization(ctx, func(ctx context.Context) error {
		return r.store.FinishPublishJob(ctx, job, r.token)
	})
}

// Retry only the local, idempotent metadata mutation. Replaying the external
// commit after a local transaction error could publish an extra snapshot.
// Give finalization its own budget so verification or orphan registration
// cannot use the entire deadline before the first metadata attempt.
func retryPublishJobFinalization(ctx context.Context, finalize func(context.Context) error) error {
	recoveryCtx, cancel := icebergwrite.NewRecoveryContext(ctx)
	defer cancel()
	var err error
	for attempt := 0; attempt < 3 && recoveryCtx.Err() == nil; attempt++ {
		attemptCtx, cancelAttempt := context.WithTimeoutCause(
			recoveryCtx,
			icebergwrite.DefaultRecoveryTimeout/3,
			moerr.NewInternalError(recoveryCtx, "Iceberg publish job finalization attempt timed out"),
		)
		err = moerr.AttachCause(attemptCtx, finalize(attemptCtx))
		cancelAttempt()
		if err == nil {
			return nil
		}
	}
	if err == nil {
		err = context.Cause(recoveryCtx)
	}
	return err
}

func removeRunningPublishJob(ctx context.Context, store publishJobStore, job model.PublishJob, token string) error {
	return retryPublishJobFinalization(ctx, func(ctx context.Context) error {
		return store.RemoveRunningPublishJob(ctx, job, token)
	})
}

type OrphanFileRecorder struct {
	DAO OrphanFileInserter
}

func (r OrphanFileRecorder) RecordOrphans(ctx context.Context, candidates []icebergwrite.OrphanCandidate) error {
	if r.DAO == nil {
		return moerr.NewInvalidInput(ctx, "iceberg orphan recorder requires a DAO")
	}
	for _, candidate := range candidates {
		if err := r.DAO.InsertOrphanFile(ctx, model.OrphanFile{
			AccountID:         candidate.AccountID,
			JobID:             candidate.JobID,
			CatalogID:         candidate.CatalogID,
			Namespace:         candidate.Namespace,
			TableName:         candidate.TableName,
			TableLocationHash: candidate.TableLocationHash,
			FilePath:          candidate.FilePath,
			FilePathHash:      candidate.FilePathHash,
			FilePathRedacted:  candidate.FilePathRedacted,
			WrittenAt:         candidate.WrittenAt,
			ExpireAt:          candidate.ExpireAt,
			CleanupStatus:     candidate.CleanupStatus,
			Version:           1,
		}); err != nil {
			return err
		}
	}
	return nil
}

func optionalInt64String(value int64) string {
	if value == 0 {
		return ""
	}
	return strconv.FormatInt(value, 10)
}

func nonNegativeUint64(value int64) uint64 {
	if value <= 0 {
		return 0
	}
	return uint64(value)
}
