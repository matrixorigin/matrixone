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
	"errors"
	"io"
	"strings"
	"time"

	"github.com/matrixorigin/matrixone/pkg/iceberg/api"
	"github.com/matrixorigin/matrixone/pkg/iceberg/dml"
	"github.com/matrixorigin/matrixone/pkg/iceberg/model"
	icebergwrite "github.com/matrixorigin/matrixone/pkg/iceberg/write"
)

type DMLActionExecutor struct {
	ParquetOptions     icebergwrite.ParquetOptions
	ParquetOptionsErr  error
	Workflow           dml.CommitWorkflow
	publishStore       publishJobStore
	Catalog            api.CatalogRequest
	TableLocation      string
	FormatVersion      int
	Schema             api.Schema
	PartitionSpecs     []api.PartitionSpec
	SnapshotID         int64
	SequenceNumber     int64
	TimestampMS        int64
	PreservedManifests []api.ManifestFile
	PreservedSources   []dml.PreservedManifestSource
}

func (e DMLActionExecutor) CommitDelete(ctx context.Context, req DMLDeleteActionStreamRequest) (DMLCommitActionStreamResult, error) {
	req.TableLocation = api.FirstNonBlankPreserveWhitespace(req.TableLocation, e.TableLocation)
	if req.SnapshotID == 0 {
		req.SnapshotID = e.SnapshotID
	}
	if err := e.validateCommitPrerequisites(ctx, req.TableLocation, req.SnapshotID); err != nil {
		return DMLCommitActionStreamResult{}, err
	}
	return e.execute(ctx, req.Base, dml.OperationDelete, req.TableLocation, req.SnapshotID,
		req.MemoryLimitBytes, req.InitialMemoryBytes, req.MemoryBudget,
		func(tracker *dmlMaterializedObjectTracker) (*dml.ActionStream, error) {
			wrapDMLDeleteRequestWriters(&req, tracker)
			return BuildDMLDeleteActionStream(ctx, req)
		})
}

func (e DMLActionExecutor) CommitUpdate(ctx context.Context, req DMLUpdateActionStreamRequest) (DMLCommitActionStreamResult, error) {
	if e.ParquetOptionsErr != nil {
		return DMLCommitActionStreamResult{}, api.ToMOErr(ctx, e.ParquetOptionsErr)
	}
	req.ParquetOptions = e.ParquetOptions
	req.TableLocation = api.FirstNonBlankPreserveWhitespace(req.TableLocation, e.TableLocation)
	if req.SnapshotID == 0 {
		req.SnapshotID = e.SnapshotID
	}
	if err := e.validateCommitPrerequisites(ctx, req.TableLocation, req.SnapshotID); err != nil {
		return DMLCommitActionStreamResult{}, err
	}
	return e.execute(ctx, req.Base, dml.OperationUpdate, req.TableLocation, req.SnapshotID,
		req.MemoryLimitBytes, req.InitialMemoryBytes, req.MemoryBudget,
		func(tracker *dmlMaterializedObjectTracker) (*dml.ActionStream, error) {
			wrapDMLUpdateRequestWriters(&req, tracker)
			return BuildDMLUpdateActionStream(ctx, req)
		})
}

func (e DMLActionExecutor) CommitMerge(ctx context.Context, req DMLMergeActionStreamRequest) (DMLCommitActionStreamResult, error) {
	if e.ParquetOptionsErr != nil {
		return DMLCommitActionStreamResult{}, api.ToMOErr(ctx, e.ParquetOptionsErr)
	}
	req.ParquetOptions = e.ParquetOptions
	req.TableLocation = api.FirstNonBlankPreserveWhitespace(req.TableLocation, e.TableLocation)
	if req.SnapshotID == 0 {
		req.SnapshotID = e.SnapshotID
	}
	if err := e.validateCommitPrerequisites(ctx, req.TableLocation, req.SnapshotID); err != nil {
		return DMLCommitActionStreamResult{}, err
	}
	return e.execute(ctx, req.Base, dml.OperationMerge, req.TableLocation, req.SnapshotID,
		req.MemoryLimitBytes, req.InitialMemoryBytes, req.MemoryBudget,
		func(tracker *dmlMaterializedObjectTracker) (*dml.ActionStream, error) {
			wrapDMLMergeRequestWriters(&req, tracker)
			return BuildDMLMergeActionStream(ctx, req)
		})
}

func (e DMLActionExecutor) CommitOverwrite(ctx context.Context, req DMLOverwriteActionStreamRequest) (DMLCommitActionStreamResult, error) {
	if e.ParquetOptionsErr != nil {
		return DMLCommitActionStreamResult{}, api.ToMOErr(ctx, e.ParquetOptionsErr)
	}
	req.ParquetOptions = e.ParquetOptions
	req.TableLocation = api.FirstNonBlankPreserveWhitespace(req.TableLocation, e.TableLocation)
	if req.SnapshotID == 0 {
		req.SnapshotID = e.SnapshotID
	}
	if err := e.validateCommitPrerequisites(ctx, req.TableLocation, req.SnapshotID); err != nil {
		return DMLCommitActionStreamResult{}, err
	}
	return e.execute(ctx, req.Base, dml.OperationOverwrite, req.TableLocation, req.SnapshotID,
		req.MemoryLimitBytes, req.InitialMemoryBytes, req.MemoryBudget,
		func(tracker *dmlMaterializedObjectTracker) (*dml.ActionStream, error) {
			wrapDMLOverwriteRequestWriters(&req, tracker)
			return BuildDMLOverwriteActionStream(ctx, req)
		})
}

// All four SQL DML actions materialize files during stream construction.
// Admit after local prerequisites and before constructing any of those files.
func (e DMLActionExecutor) execute(ctx context.Context, base dml.CommitBase, operation dml.Operation, tableLocation string,
	snapshotID, memoryLimit, initialMemory int64, budget *dmlMemoryBudget,
	build func(*dmlMaterializedObjectTracker) (*dml.ActionStream, error),
) (DMLCommitActionStreamResult, error) {
	var job model.PublishJob
	var token string
	if e.publishStore != nil {
		job = model.PublishJob{
			AccountID:       e.Catalog.Catalog.AccountID,
			JobID:           api.FirstNonBlankPreserveWhitespace(base.StatementID, base.IdempotencyKey),
			TargetCatalogID: e.Catalog.Catalog.CatalogID,
			TargetNamespace: strings.Join(base.Namespace, "."),
			TargetTable:     base.Table,
			SourceBatch:     string(operation),
			Status:          "running",
			Version:         1,
		}
		var err error
		token, err = e.publishStore.AdmitPublishJob(ctx, job)
		if err != nil {
			return DMLCommitActionStreamResult{}, api.ToMOErr(ctx, err)
		}
		e.Workflow.AuditRecorder = runningPublishAuditRecorder{store: e.publishStore, token: token}
	}
	tracker := newDMLMaterializedObjectTracker()
	prepareFailed := func(err error) error {
		return e.recordDMLBuildFailureWithJob(ctx, err, tableLocation, base, tracker.paths(), job, token)
	}
	stream, err := build(tracker)
	if err != nil {
		return DMLCommitActionStreamResult{}, prepareFailed(err)
	}
	return e.commit(ctx, tableLocation, snapshotID, memoryLimit, effectiveDMLInitialMemory(initialMemory, budget), stream, prepareFailed)
}

func effectiveDMLInitialMemory(configured int64, budget *dmlMemoryBudget) int64 {
	if budget == nil {
		return configured
	}
	if used := budget.usedBytes(); used > configured {
		return used
	}
	return configured
}

func (e DMLActionExecutor) recordDMLBuildFailureWithJob(ctx context.Context, buildErr error, tableLocation string, base dml.CommitBase, paths []string, job model.PublishJob, token string) error {
	recoveryCtx, cancel := icebergwrite.NewRecoveryContext(ctx)
	defer cancel()
	recordErr := e.recordMaterializedOrphans(recoveryCtx, tableLocation, base, paths)
	if recordErr == nil && token != "" {
		// Any attempted objects now have durable orphan records. If that
		// write failed, retain the running dependency.
		recordErr = removeRunningPublishJob(ctx, e.publishStore, job, token)
	}
	return joinDMLBuildAndOrphanRecordErrors(buildErr, recordErr)
}

func joinDMLBuildAndOrphanRecordErrors(buildErr, recordErr error) error {
	if recordErr == nil {
		return buildErr
	}
	return errors.Join(buildErr, recordErr)
}

func (e DMLActionExecutor) commit(ctx context.Context, tableLocation string, snapshotID, maxMemoryBytes, initialMemoryBytes int64, stream *dml.ActionStream, prepareFailed func(error) error) (DMLCommitActionStreamResult, error) {
	if stream == nil {
		return DMLCommitActionStreamResult{}, prepareFailed(api.ToMOErr(ctx, api.NewError(api.ErrMetadataInvalid, "Iceberg DML action executor produced an empty action stream", nil)))
	}
	return commitDMLActionStream(ctx, DMLCommitActionStreamSpec{
		Workflow:       e.Workflow,
		Catalog:        e.Catalog,
		Stream:         *stream,
		TableLocation:  strings.TrimRight(strings.TrimSpace(tableLocation), "/"),
		FormatVersion:  e.FormatVersion,
		Schema:         e.Schema,
		PartitionSpecs: append([]api.PartitionSpec(nil), e.PartitionSpecs...),
		SnapshotID:     snapshotID,
		SequenceNumber: e.SequenceNumber,
		TimestampMS:    e.TimestampMS,
		PreservedManifests: append([]api.ManifestFile(nil),
			e.PreservedManifests...),
		PreservedSources: append([]dml.PreservedManifestSource(nil),
			e.PreservedSources...),
		MaxMemoryBytes:     maxMemoryBytes,
		InitialMemoryBytes: initialMemoryBytes,
	}, prepareFailed)
}

func (e DMLActionExecutor) validateCommitPrerequisites(ctx context.Context, tableLocation string, snapshotID int64) error {
	if e.Workflow.ManifestWriter == nil {
		return api.ToMOErr(ctx, api.NewError(api.ErrConfigInvalid, "Iceberg DML action executor requires a manifest writer before materializing data or delete files", nil))
	}
	if e.Workflow.Committer == nil {
		return api.ToMOErr(ctx, api.NewError(api.ErrConfigInvalid, "Iceberg DML action executor requires a committer before materializing data or delete files", nil))
	}
	if strings.TrimSpace(tableLocation) == "" {
		return api.ToMOErr(ctx, api.NewError(api.ErrConfigInvalid, "Iceberg DML action executor requires table location before materializing data or delete files", nil))
	}
	if snapshotID <= 0 || e.SequenceNumber <= 0 {
		return api.ToMOErr(ctx, api.NewError(api.ErrConfigInvalid, "Iceberg DML action executor requires positive snapshot and sequence numbers before materializing data or delete files", nil))
	}
	return nil
}

func (e DMLActionExecutor) recordMaterializedOrphans(ctx context.Context, tableLocation string, base dml.CommitBase, paths []string) error {
	if e.Workflow.OrphanRecorder == nil || len(paths) == 0 {
		return nil
	}
	now := time.Now()
	if e.Workflow.Now != nil {
		now = e.Workflow.Now()
	}
	ttl := e.Workflow.OrphanTTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	candidates := make([]icebergwrite.OrphanCandidate, 0, len(paths))
	for _, path := range paths {
		path = strings.TrimSpace(path)
		if path == "" {
			continue
		}
		candidates = append(candidates, icebergwrite.OrphanCandidate{
			AccountID:         e.Catalog.Catalog.AccountID,
			CatalogID:         e.Catalog.Catalog.CatalogID,
			JobID:             api.FirstNonBlankPreserveWhitespace(base.StatementID, base.IdempotencyKey),
			Namespace:         strings.Join(base.Namespace, "."),
			TableName:         base.Table,
			TableLocationHash: api.PathHash(api.FirstNonBlankPreserveWhitespace(tableLocation, base.Table)),
			FilePath:          path,
			FilePathHash:      api.PathHash(path),
			FilePathRedacted:  api.RedactPath(path),
			WrittenAt:         now,
			ExpireAt:          now.Add(ttl),
			CleanupStatus:     "pending",
		})
	}
	if len(candidates) == 0 {
		return nil
	}
	return e.Workflow.OrphanRecorder.RecordOrphans(ctx, candidates)
}

type dmlMaterializedObjectTracker struct {
	seen  map[string]struct{}
	items []string
}

func newDMLMaterializedObjectTracker() *dmlMaterializedObjectTracker {
	return &dmlMaterializedObjectTracker{seen: make(map[string]struct{})}
}

func (t *dmlMaterializedObjectTracker) track(path string) {
	if t == nil {
		return
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return
	}
	if _, ok := t.seen[path]; ok {
		return
	}
	t.seen[path] = struct{}{}
	t.items = append(t.items, path)
}

func (t *dmlMaterializedObjectTracker) pathsCopy() []string {
	if t == nil || len(t.items) == 0 {
		return nil
	}
	return append([]string(nil), t.items...)
}

func (t *dmlMaterializedObjectTracker) paths() []string {
	return t.pathsCopy()
}

type trackingDMLDeleteObjectWriter struct {
	inner   dml.DeleteObjectWriter
	tracker *dmlMaterializedObjectTracker
}

func (w trackingDMLDeleteObjectWriter) WriteObject(ctx context.Context, location string, payload []byte) error {
	if w.inner == nil {
		return api.NewError(api.ErrConfigInvalid, "Iceberg DML object tracker requires object writer", nil)
	}
	// Object stores can report an error after accepting some or all of the
	// payload. Conservatively remember the attempted location before the call;
	// the tracker is persisted only when action construction fails.
	w.tracker.track(location)
	return w.inner.WriteObject(ctx, location, payload)
}

type trackingDMLDataFileOutputFactory struct {
	inner   icebergwrite.DataFileOutputFactory
	tracker *dmlMaterializedObjectTracker
}

func (f trackingDMLDataFileOutputFactory) CreateDataFile(ctx context.Context, location string) (io.WriteCloser, error) {
	if f.inner == nil {
		return nil, api.NewError(api.ErrConfigInvalid, "Iceberg DML object tracker requires output factory", nil)
	}
	wc, err := f.inner.CreateDataFile(ctx, location)
	if err != nil {
		return nil, err
	}
	// A successfully-created sink may publish an object even when a later write
	// or close reports failure, so retain its location for orphan recovery.
	f.tracker.track(location)
	return wc, nil
}

func wrapDMLDeleteObjectWriter(writer dml.DeleteObjectWriter, tracker *dmlMaterializedObjectTracker) dml.DeleteObjectWriter {
	if writer == nil {
		return nil
	}
	return trackingDMLDeleteObjectWriter{inner: writer, tracker: tracker}
}

func wrapDMLDataFileOutputFactory(factory icebergwrite.DataFileOutputFactory, tracker *dmlMaterializedObjectTracker) icebergwrite.DataFileOutputFactory {
	if factory == nil {
		return nil
	}
	return trackingDMLDataFileOutputFactory{inner: factory, tracker: tracker}
}

func wrapDMLReplacementBatchWriters(batch *DMLReplacementDataBatch, tracker *dmlMaterializedObjectTracker) {
	if batch == nil {
		return
	}
	batch.ObjectWriter = wrapDMLDeleteObjectWriter(batch.ObjectWriter, tracker)
	batch.OutputFactory = wrapDMLDataFileOutputFactory(batch.OutputFactory, tracker)
}

func wrapDMLDeleteRequestWriters(req *DMLDeleteActionStreamRequest, tracker *dmlMaterializedObjectTracker) {
	if req == nil {
		return
	}
	req.ObjectWriter = wrapDMLDeleteObjectWriter(req.ObjectWriter, tracker)
}

func wrapDMLUpdateRequestWriters(req *DMLUpdateActionStreamRequest, tracker *dmlMaterializedObjectTracker) {
	if req == nil {
		return
	}
	wrapDMLDeleteRequestWriters(&req.DMLDeleteActionStreamRequest, tracker)
	wrapDMLReplacementBatchWriters(&req.ReplacementBatch, tracker)
	for idx := range req.ReplacementBatches {
		wrapDMLReplacementBatchWriters(&req.ReplacementBatches[idx], tracker)
	}
}

func wrapDMLMergeRequestWriters(req *DMLMergeActionStreamRequest, tracker *dmlMaterializedObjectTracker) {
	if req == nil {
		return
	}
	req.ObjectWriter = wrapDMLDeleteObjectWriter(req.ObjectWriter, tracker)
	wrapDMLReplacementBatchWriters(&req.MatchedUpdateReplacementBatch, tracker)
	for idx := range req.MatchedUpdateReplacementBatches {
		wrapDMLReplacementBatchWriters(&req.MatchedUpdateReplacementBatches[idx], tracker)
	}
	wrapDMLReplacementBatchWriters(&req.UnmatchedAppendBatch, tracker)
	for idx := range req.UnmatchedAppendBatches {
		wrapDMLReplacementBatchWriters(&req.UnmatchedAppendBatches[idx], tracker)
	}
}

func wrapDMLOverwriteRequestWriters(req *DMLOverwriteActionStreamRequest, tracker *dmlMaterializedObjectTracker) {
	if req == nil {
		return
	}
	req.ObjectWriter = wrapDMLDeleteObjectWriter(req.ObjectWriter, tracker)
	wrapDMLReplacementBatchWriters(&req.ReplacementBatch, tracker)
	for idx := range req.ReplacementBatches {
		wrapDMLReplacementBatchWriters(&req.ReplacementBatches[idx], tracker)
	}
}
