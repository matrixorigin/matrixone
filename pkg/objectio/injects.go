// Copyright 2021 - 2022 Matrix Origin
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

package objectio

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/util/fault"
)

const (
	FJ_EmptyDB  = ""
	FJ_EmptyTBL = ""
)

const (
	FJ_CommitDelete  = "fj/commit/delete"
	FJ_CommitSlowLog = "fj/commit/slowlog"
	FJ_CommitWait    = "fj/commit/wait"
	// FJ_CommitWaitTargetTenant restricts FJ_CommitWait to one tenant in
	// multi-tenant lifecycle tests. Without this selector, FJ_CommitWait keeps
	// its original process-wide behavior. CommitWaitInjected reads the
	// selector as configuration inside its atomic trigger; the point's own
	// action never runs.
	FJ_CommitWaitTargetTenant = "fj/commit/wait-target-tenant"
	// FJ_CommitWaitTargetTxn restricts the barrier to one transaction, including
	// when other transactions from the same tenant finish asynchronously.
	FJ_CommitWaitTargetTxn        = "fj/commit/wait-target-txn"
	FJ_TransferSlow               = "fj/transfer/slow"
	FJ_DataMergeAfterCollectTS    = "fj/merge/data/after-collect-ts"
	FJ_TransferError              = "fj/transfer/error"
	FJ_TransferErrorAfterTransfer = "fj/transfer/error-after-transfer"
	FJ_FlushTimeout               = "fj/flush/timeout"
	FJ_FlushEntry                 = "fj/flush/entry"

	FJ_CheckpointSave      = "fj/checkpoint/save"
	FJ_GCKPWait1           = "fj/gckp/wait1"
	FJ_GCKPWaitAfterIntent = "fj/gckp/wait-after-intent"

	FJ_TraceRanges         = "fj/trace/ranges"
	FJ_TracePartitionState = "fj/trace/partitionstate"
	FJ_PrefetchThreshold   = "fj/prefetch/threshold"

	FJ_Debug19524 = "fj/debug/19524"

	FJ_CNRecvErr        = "fj/cn/recv/err"
	FJ_CNSubSysErr      = "fj/cn/recv/subsyserr"
	FJ_CNReplayCacheErr = "fj/cn/recv/rcacheerr"

	FJ_LogReader    = "fj/log/reader"
	FJ_LogWorkspace = "fj/log/workspace"

	FJ_CronJobsOpen = "fj/cronjobs/open"
	FJ_CDCRecordTxn = "fj/cdc/recordtxn"

	FJ_CDCExecutor      = "fj/cdc/executor"
	FJ_CDCScanTable     = "fj/cdc/scantable"
	FJ_TableChangesRead = "fj/table-changes/read"

	FJ_ISCPIndexSendError     = "fj/iscp/index/send/error"
	FJ_ISCPIndexSendBlock     = "fj/iscp/index/send/block"
	FJ_ISCPIndexExecError     = "fj/iscp/index/exec/error"
	FJ_ISCPIndexWatermarkErr  = "fj/iscp/index/watermark/error"
	FJ_ISCPIndexCloseBlock    = "fj/iscp/index/close/block"
	FJ_ISCPIndexHnswUpdateErr = "fj/iscp/index/hnsw/update/error"
	FJ_ISCPIndexHnswSaveErr   = "fj/iscp/index/hnsw/save/error"
	FJ_ISCPIndexCuvsAppendErr = "fj/iscp/index/cuvs/append/error"
	FJ_ISCPIndexCuvsSaveErr   = "fj/iscp/index/cuvs/save/error"

	FJ_ISCPCancelAfterSubmit           = "fj/iscp/cancel/after-submit"
	FJ_ISCPCancelAfterRegisterConsumer = "fj/iscp/cancel/after-register-consumer"
	FJ_ISCPCancelFanoutBeforeSend      = "fj/iscp/cancel/fanout-before-send"
	FJ_ISCPCancelHnswBeforeSave        = "fj/iscp/cancel/hnsw-before-save"
	FJ_ISCPCancelBeforeUpdateWatermark = "fj/iscp/cancel/before-update-watermark"
	FJ_ISCPCancelLongBeforeSend        = "fj/iscp/cancel/long/before-send"
	FJ_ISCPCancelLongBeforeExec        = "fj/iscp/cancel/long/before-exec"
	FJ_ISCPCancelLongHnswBeforeUpdate  = "fj/iscp/cancel/long/hnsw-before-update"
	FJ_ISCPCancelLongHnswBeforeSave    = "fj/iscp/cancel/long/hnsw-before-save"
	FJ_ISCPCancelLongBeforeWatermark   = "fj/iscp/cancel/long/before-watermark"
	FJ_ISCPCancelExecutorNotReady      = "fj/iscp/cancel/executor-not-ready"
	FJ_ISCPCancelForceRemote           = "fj/iscp/cancel/force-remote"
	FJ_ISCPCancelRemoveFenceError      = "fj/iscp/cancel/remove-fence-error"
	FJ_ISCPCancelRollbackFenceTTL      = "fj/iscp/cancel/rollback-fence-ttl"

	FJ_PublicationSnapshotFinished = "fj/publication/snapshot/finished"

	FJ_UpstreamSQLHelper = "fj/publication/upstream/sqlhelper"

	FJ_WALReplayFailed = "fj/wal/replay/failed"

	FJ_CDCHandleSlow   = "fj/cdc/handleslow"
	FJ_CDCHandleErr    = "fj/cdc/handleerr"
	FJ_CDCScanTableErr = "fj/cdc/scantableerr"
	FJ_CDCAddExecErr   = "fj/cdc/addexecerr"

	FJ_CNFlushSmallObjs      = "fj/cn/flush_small_objs"
	FJ_CNSubscribeTableFail  = "fj/cn/subscribe_table_fail"
	FJ_CNWorkspaceForceFlush = "fj/cn/workspace_force_flush"

	FJ_CNCLONEFailed                    = "fj/cn/clone_fails"
	FJ_CNCommitAfterWorkspaceDumpFailed = "fj/cn/commit_after_workspace_dump_fails"
	FJ_CNNeedRetryError                 = "fj/cn/need_retry_error"

	// FJ_CNReenterSnapshotOffsetOnGetTable is a test-only fault that makes
	// Transaction.getTable reenter UpdateSnapshotWriteOffset, deterministically
	// simulating the internal-SQL leg of the issue #25557 deadlock:
	// getTable -> Engine.Database -> loadDatabaseFromStorage -> execReadSql
	// -> NewCompile -> UpdateSnapshotWriteOffset.
	FJ_CNReenterSnapshotOffsetOnGetTable = "fj/cn/reenter_snapshot_offset_on_get_table"

	// FJ_CNWorkspaceMergeRowidAllocFailed is a test-only fault that makes
	// the >=30-entries merge pass of the admission merge fail exactly at
	// its combined-batch rowid regeneration. Before the round-6 rewrite
	// of issue #25590 this fired AFTER the merge had already destroyed
	// the combined sources, which left the retained batch mixing the
	// rowids of several blocks with no reader-safe invariants left.
	FJ_CNWorkspaceMergeRowidAllocFailed = "fj/cn/workspace_merge_rowid_alloc_failed"

	// FJ_CNWorkspaceCompactPublishFailed is a test-only fault that makes
	// the object-compaction pass of the admission merge fail exactly at
	// the post-lookup re-publication of another object sharing a metadata
	// batch with a compacted (dirty) object — the mpool-fallible window
	// between the compaction's table resolution and the pending-deletion
	// rewrite. Before the round-7 fix of issue #25590 this fired where the
	// compaction still wiped pending deletedBlocks unconditionally while
	// the dirty object had not been rewritten yet, so the retried
	// admission resurrected the rows those marks deleted.
	FJ_CNWorkspaceCompactPublishFailed = "fj/cn/workspace_compact_publish_failed"

	// FJ_CNDumpResolveWindowWait is a test-only orchestration point inside the
	// unlocked table-resolution window of a workspace dump. Armed with the
	// WAIT action, it parks the dumping goroutine right before the transaction
	// lock is re-acquired, so a test can deterministically mutate the
	// workspace from another goroutine while the window is open.
	FJ_CNDumpResolveWindowWait = "fj/cn/dump_resolve_window_wait"

	// FJ_CNWorkspaceRecordStageFailed is a test-only fault that fails one
	// table's S3 metadata record inside its fallible preparation (the
	// staged record phase of issue #25590's object compaction): armed
	// with the table's name — or empty to fire for every record — it
	// makes the record fail AFTER an earlier replacement of the same
	// pass has already staged, which is the exact window the round-20
	// atomicity contract covers: nothing the failed record prepared may
	// survive a partially failed pass as a live workspace entry.
	FJ_CNWorkspaceRecordStageFailed = "fj/cn/workspace_record_stage_failed"

	// Installs a fault after a relation batch has been written to the CN workspace.
	// The transaction and table selectors are installed before the trigger.
	FJ_CNWorkspaceWriteFailed      = "fj/cn/workspace_write_failed"
	FJ_CNWorkspaceWriteTargetTxn   = "fj/cn/workspace_write_target_txn"
	FJ_CNWorkspaceWriteTargetTable = "fj/cn/workspace_write_target_table"

	// The four FJ_CNDump{Insert,Delete}{Write,Sync}Failed keys are test-only
	// faults inside the fallible publication phase of the workspace dumps
	// (Transaction.dumpInsertBatchLocked / dumpDeleteBatchLocked). They let a
	// test fail the publication deterministically — before the writer Write,
	// or between Write and Sync — to pin that a failed dump leaves the
	// workspace intact instead of discarding staged sources whose
	// replacement file entries were never published (issue #25590).
	FJ_CNDumpInsertWriteFailed = "fj/cn/dump_insert_write_fails"
	FJ_CNDumpInsertSyncFailed  = "fj/cn/dump_insert_sync_fails"
	FJ_CNDumpDeleteWriteFailed = "fj/cn/dump_delete_write_fails"
	FJ_CNDumpDeleteSyncFailed  = "fj/cn/dump_delete_sync_fails"

	// FJ_CNDumpDeleteCloseFailed fails the tombstone writer's Close AFTER
	// the replacement entry is recorded, pinning that such a table counts
	// as published (retiring to its sources would double-apply the
	// tombstones) while the dump still reports the error.
	FJ_CNDumpDeleteCloseFailed = "fj/cn/dump_delete_close_fails"

	// FJ_ArrowLoadRolloutWait is a test-only post-admission/pre-publication
	// barrier. Arrow's reader triggers it after a range has been admitted and
	// converted, but before the batch is published to the LOAD pipeline, so a
	// lifecycle test can hold a real statement without relying on observer timing.
	FJ_ArrowLoadRolloutWait = "fj/arrow/load/rollout_wait"
)

const (
	FJ_LogLevel0 = iota
	FJ_LogLevel1
	FJ_LogLevel2
	FJ_LogLevel3
)

// ParseFJIntArgs parses the injected fault integer argument
// and returns the log level and function id
// logLevel = iarg % 10 and funcId = iarg / 10
// iarg quick mapping:
// 0->3: logLevel = 0->3, database name equal
// 10->13: logLevel = 0->3, database name contains
// 20->23: logLevel = 0->3, table name equal
// 30->33: logLevel = 0->3, table name contains
// 40->43: logLevel = 0->3, database name and table name contains
func ParseLoggingIntArgs(iarg int) (logLevel int, funcId int) {
	logLevel = iarg % 10
	if logLevel >= FJ_LogLevel3 {
		logLevel = FJ_LogLevel3
	}
	funcId = iarg / 10
	return
}

func ParseLoggingSArgs(sarg string, funcId int, args ...string) bool {
	if len(args) == 0 {
		return false
	}
	switch funcId {
	case 0: // equal args[0]
		return sarg == args[0] || args[0] == ""
	case 1: // contains args[0]
		return strings.Contains(sarg, args[0])
	case 2: // equal args[1]
		if len(args) < 2 {
			return false
		}
		return sarg == args[1] || args[1] == ""
	case 3: // contains args[1]
		if len(args) < 2 {
			return false
		}
		return strings.Contains(sarg, args[1])
	case 4: // contains args[0] and args[1]
		params := strings.Split(sarg, ".")
		if len(params) != 2 {
			return false
		}
		return strings.Contains(params[0], args[0]) && strings.Contains(params[1], args[1])
	default:
		return false
	}
}

func makeInjectIntArg(level, funcId int) int {
	return level + funcId*10
}

func MakeInjectTableLoggingIntArg(level int, isEqual bool) int {
	// 0 means equal database name
	// 1 means contains database name
	// 2 means equal table name
	// 3 means contains table name
	// 4 means contains database name and table name
	if isEqual {
		return makeInjectIntArg(level, 2)
	}
	return makeInjectIntArg(level, 3)
}

func MakeInjectDBLoggingIntArg(level int, isEqual bool) int {
	if isEqual {
		return makeInjectIntArg(level, 0)
	}
	return makeInjectIntArg(level, 1)
}

func MakeInjectDBAndTableLoggingIntArg(level int) int {
	return makeInjectIntArg(level, 4)
}

func checkLoggingArgs(
	iarg int, sarg string, inputArgs ...string,
) (bool, int) {
	level, funcId := ParseLoggingIntArgs(iarg)
	ok := ParseLoggingSArgs(sarg, funcId, inputArgs...)
	if !ok {
		return false, 0
	}
	return ok, level
}

func LogWorkspaceInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_LogWorkspace)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, args...)
}

// `name` is the table name
// return injected, logLevel
func LogReaderInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_LogReader)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, args...)
}

func LogCNFlushSmallObjsInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_CNFlushSmallObjs)
	if !injected {
		return false, 0
	}

	ok, level := checkLoggingArgs(int(iarg), sarg, args...)
	return ok, level
}

func CNWorkspaceForceFlushInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNWorkspaceForceFlush)
	return injected
}

func CNCommitAfterWorkspaceDumpFailedInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_CNCommitAfterWorkspaceDumpFailed)
	return sarg, injected
}

func LogCNNeedRetryErrorInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_CNNeedRetryError)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, args...)
}

func LogCNCloneFailedInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_CNCLONEFailed)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, args...)
}

func LogCNSubscribeTableFailInjected(args ...string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_CNSubscribeTableFail)
	if !injected {
		return false, 0
	}

	ok, level := checkLoggingArgs(int(iarg), sarg, args...)
	return ok, level
}

func InjectLogPartitionState(
	databaseName string,
	tableName string,
	level int,
) (rmFault func(), err error) {
	return InjectLogging(
		FJ_TracePartitionState,
		databaseName,
		tableName,
		level,
		false,
	)
}

func InjectLogging(
	key string,
	databaseName string,
	tableName string,
	level int,
	isEqual bool,
) (rmFault func(), err error) {
	var (
		iarg int64
		sarg string
	)
	if databaseName != FJ_EmptyDB && tableName != FJ_EmptyTBL {
		iarg = int64(MakeInjectDBAndTableLoggingIntArg(level))
		sarg = databaseName + "." + tableName
	} else if databaseName != "" {
		iarg = int64(MakeInjectDBLoggingIntArg(level, isEqual))
		sarg = databaseName
	} else if tableName != "" {
		iarg = int64(MakeInjectTableLoggingIntArg(level, isEqual))
		sarg = tableName
	} else {
		return func() {}, nil
	}
	if err = fault.AddFaultPoint(
		context.Background(),
		key,
		":::",
		"echo",
		iarg,
		sarg,
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), key)
	}
	return
}

func SimpleInject(key string) (rmFault func(), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		key,
		":::",
		"echo",
		0,
		"",
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), key)
	}
	return
}

func SimpleInjected(key string) bool {
	_, _, injected := fault.TriggerFault(key)
	return injected
}

// CNReenterSnapshotOffsetOnGetTableInjected reports whether the
// FJ_CNReenterSnapshotOffsetOnGetTable fault is active. When it is,
// Transaction.getTable simulates the internal-SQL leg of the issue #25557
// deadlock chain (taking the transaction lock and capturing the workspace
// write offset). The iarg selects the variant:
//
//	0 (the SimpleInject default): fail with an injected error afterwards;
//	1: continue the normal lookup;
//	2: additionally call UpdateSnapshotWriteOffset — a rogue boundary
//	   advance that the fixed internal SQL never performs — then fail with
//	   the injected error.
func CNReenterSnapshotOffsetOnGetTableInjected() (injected bool, rogueUpdate bool, errorOut bool) {
	iarg, _, injected := fault.TriggerFault(FJ_CNReenterSnapshotOffsetOnGetTable)
	if !injected {
		return false, false, false
	}
	return true, iarg == 2, iarg != 1
}

// CNWorkspaceMergeRowidAllocFailedInjected reports whether the
// FJ_CNWorkspaceMergeRowidAllocFailed fault is active: when it is, the
// admission merge's staged publication fails before the regenerated rowids
// of the combined raw-insert batch are installed.
func CNWorkspaceMergeRowidAllocFailedInjected() bool {
	return SimpleInjected(FJ_CNWorkspaceMergeRowidAllocFailed)
}

// CNWorkspaceCompactPublishFailedInjected reports whether the
// FJ_CNWorkspaceCompactPublishFailed fault is active: when it is, the
// object-compaction pass' re-publication of a metadata-batch-sharing
// object fails after the compaction's table lookup has resolved, so the
// pass returns mid-batch with the dirty object's rewrite still pending.
func CNWorkspaceCompactPublishFailedInjected() bool {
	return SimpleInjected(FJ_CNWorkspaceCompactPublishFailed)
}

// CNWorkspaceRecordStageFailedInjected reports whether the table's S3
// record belongs to the FJ_CNWorkspaceRecordStageFailed fault — armed by
// table name (or with no name to refuse every record): the staged record
// fails at the head of its fallible preparation, consuming nothing, which
// lets a regression deterministically fail one pass record after an
// earlier replacement already staged (issue #25590 round-20 review).
func CNWorkspaceRecordStageFailedInjected(tbName string) bool {
	_, sarg, injected := fault.TriggerFault(FJ_CNWorkspaceRecordStageFailed)
	return injected && (sarg == "" || sarg == tbName)
}

// CNDumpResolveWindowWait triggers FJ_CNDumpResolveWindowWait. With the WAIT
// action armed it blocks until a test notifies the fault point; when the
// fault is not registered it is a no-op.
func CNDumpResolveWindowWait() {
	fault.TriggerFault(FJ_CNDumpResolveWindowWait)
}

// The four CNDump staged-publication faults report whether the matching
// fallible phase of a workspace dump must fail with an injected storage
// error. dumpInsertBatchLocked/dumpDeleteBatchLocked consult them inside
// their per-table publication: a fired Write fault aborts before the s3
// writer is used, a fired Sync fault aborts between Write and Sync. Both
// leave the staged workspace sources untouched, pinning the failure-atomic
// staging contract of issue #25590: sources are retired only after their
// replacement file entries are published.
func CNDumpInsertWriteFailedInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNDumpInsertWriteFailed)
	return injected
}

func CNDumpInsertSyncFailedInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNDumpInsertSyncFailed)
	return injected
}

func CNDumpDeleteWriteFailedInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNDumpDeleteWriteFailed)
	return injected
}

func CNDumpDeleteSyncFailedInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNDumpDeleteSyncFailed)
	return injected
}

// CNDumpDeleteCloseFailedInjected reports whether the tombstone writer's
// Close, after its table's replacement entry is recorded, must fail with an
// injected error (issue #25590).
func CNDumpDeleteCloseFailedInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CNDumpDeleteCloseFailed)
	return injected
}

// inject log reader and partition state
// `name` is the table name
func InjectLog1(
	tableName string,
	level int,
) (rmFault func(), err error) {
	iarg := int64(MakeInjectTableLoggingIntArg(level, true))
	rmFault = func() {}
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_LogReader,
		":::",
		"echo",
		iarg,
		tableName,
		false,
	); err != nil {
		return
	}
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_TracePartitionState,
		":::",
		"echo",
		iarg,
		tableName,
		false,
	); err != nil {
		fault.RemoveFaultPoint(context.Background(), FJ_LogReader)
		return
	}

	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_LogWorkspace,
		":::",
		"echo",
		iarg,
		tableName,
		false,
	); err != nil {
		fault.RemoveFaultPoint(context.Background(), FJ_LogReader)
		fault.RemoveFaultPoint(context.Background(), FJ_TracePartitionState)
		return
	}

	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), FJ_LogWorkspace)
		fault.RemoveFaultPoint(context.Background(), FJ_TracePartitionState)
		fault.RemoveFaultPoint(context.Background(), FJ_LogReader)
	}
	return
}

func CheckpointSaveInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_CheckpointSave)
	return sarg, injected
}

func PrintFlushEntryInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_FlushEntry)
	return sarg, injected
}

// CommitWaitInjected reports the scoped commit barrier for the accepted
// tenant and transaction. Selector matching and consumption of the barrier's
// trigger count run in one faultMap operation: a commit admitted before the
// selectors and the barrier were installed can neither consume the barrier
// nor wait on it unless the installed selectors match.
func CommitWaitInjected(tenantID uint32, txnID string) (string, bool) {
	_, sarg, injected := fault.TriggerFaultScoped(
		FJ_CommitWait,
		fault.IntSelector(FJ_CommitWaitTargetTenant, int64(tenantID)),
		fault.StringSelector(FJ_CommitWaitTargetTxn, txnID),
	)
	return sarg, injected
}

func WaitInjected(key string) bool {
	_, _, injected := fault.TriggerFault(key)
	return injected
}

func WaitInjectedCtx(ctx context.Context, key string) bool {
	_, _, injected := fault.TriggerFaultWithContext(ctx, key)
	return injected
}

func NotifyInjected(key string) {
	fault.TriggerFault(key)
}

func ISCPExecutorInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_CDCExecutor)
	return sarg, injected
}

// ISCPExecutorFaultWaitKey identifies the optional phase barrier for one
// executor fault. Tests install the barrier before enabling the matching fault,
// then observe its waiter to prove that the asynchronous worker reached the
// intended failure point.
func ISCPExecutorFaultWaitKey(msg string) string {
	return FJ_CDCExecutor + ":" + msg
}

func WaitForISCPExecutorFault(ctx context.Context, msg string) {
	WaitInjectedCtx(ctx, ISCPExecutorFaultWaitKey(msg))
}

func CDCScanTableInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_CDCScanTable)
	return sarg, injected
}

func TableChangesReadInjected() (string, bool) {
	_, point, injected := fault.TriggerFault(FJ_TableChangesRead)
	return point, injected
}

func ISCPIndexSendErrorInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexSendError)
	return injected
}

func ISCPIndexSendBlockInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexSendBlock)
	return injected
}

func ISCPIndexExecErrorInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexExecError)
	return injected
}

func ISCPIndexWatermarkErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexWatermarkErr)
	return injected
}

func ISCPIndexCloseBlockInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexCloseBlock)
	return injected
}

func ISCPIndexHnswUpdateErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexHnswUpdateErr)
	return injected
}

func ISCPIndexHnswSaveErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexHnswSaveErr)
	return injected
}

func ISCPIndexCuvsAppendErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexCuvsAppendErr)
	return injected
}

func ISCPIndexCuvsSaveErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_ISCPIndexCuvsSaveErr)
	return injected
}

func InjectWait(key string) (rmFault func(), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		key,
		":::",
		"wait",
		0,
		"",
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), key)
	}
	return
}

func InjectNotify(key, target string) (rmFault func(), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		key,
		":::",
		"notify",
		0,
		target,
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), key)
	}
	return
}

func InjectCheckpointSave(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_CheckpointSave,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(
			context.Background(), FJ_CheckpointSave,
		)
	}
	return
}

func InjectPrintFlushEntry(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_FlushEntry,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_FlushEntry)
	}
	return
}
func InjectCommitWait(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_CommitWait,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_CommitWait)
	}
	return
}

func InjectCDCExecutor(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_CDCExecutor,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_CDCExecutor)
	}
	return
}

func InjectCDCScanTable(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_CDCScanTable,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_CDCScanTable)
	}
	return
}

func InjectTableChangesRead(point string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_TableChangesRead,
		":::",
		"echo",
		0,
		point,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_TableChangesRead)
	}
	return
}

func Debug19524Injected() bool {
	_, _, injected := fault.TriggerFault(FJ_Debug19524)
	return injected
}

func CNRecvErrInjected() (bool, int) {
	p, _, injected := fault.TriggerFault(FJ_CNRecvErr)
	return injected, int(p)
}

func CNSubSysErrInjected() (bool, int) {
	p, _, injected := fault.TriggerFault(FJ_CNSubSysErr)
	return injected, int(p)
}

func CNReplayCacheErrInjected() (bool, int) {
	p, _, injected := fault.TriggerFault(FJ_CNReplayCacheErr)
	return injected, int(p)
}

func RangesLogInjected(dbName, tableName string) (bool, int) {
	_, sarg, injected := fault.TriggerFault(FJ_TraceRanges)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(0, sarg, dbName, tableName)
}

func InjectPrefetchThreshold(threshold int) (rmFault func(), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_PrefetchThreshold,
		":::",
		"echo",
		int64(threshold),
		"",
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(context.Background(), FJ_PrefetchThreshold)
	}
	return
}

// bool: injected or not
// int: threshold. 1 means 1 millisecond
func PrefetchMetaThresholdInjected() (bool, int) {
	iarg, _, injected := fault.TriggerFault(FJ_PrefetchThreshold)
	if !injected {
		return false, 0
	}
	return true, int(iarg)
}

func InjectLogRanges(
	ctx context.Context,
	tableName string,
) (rmFault func(), err error) {
	rmFault = func() {}
	if err = fault.AddFaultPoint(
		ctx,
		FJ_TraceRanges,
		":::",
		"echo",
		int64(MakeInjectTableLoggingIntArg(0, true)),
		tableName,
		false,
	); err != nil {
		return
	}
	rmFault = func() {
		fault.RemoveFaultPoint(ctx, FJ_TraceRanges)
	}
	return
}

func PartitionStateInjected(dbName, tableName string) (bool, int) {
	iarg, sarg, injected := fault.TriggerFault(FJ_TracePartitionState)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, dbName, tableName)
}

func InjectCDCRecordTxn(
	databaseName string,
	tableName string,
	level int,
) (rmFault func(), err error) {
	return InjectLogging(
		FJ_CDCRecordTxn,
		databaseName,
		tableName,
		level,
		false,
	)
}

func CDCRecordTxnInjected(dbName, tableName string) (bool, int) {
	// for debug
	if strings.Contains(tableName, "bmsql") {
		return true, 0
	}

	iarg, sarg, injected := fault.TriggerFault(FJ_CDCRecordTxn)
	if !injected {
		return false, 0
	}
	return checkLoggingArgs(int(iarg), sarg, dbName, tableName)
}

func CDCHandleSlowInjected() (sleepSeconds int64, injected bool) {
	iarg, _, injected := fault.TriggerFault(FJ_CDCHandleSlow)
	return iarg, injected
}

func CDCHandleErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CDCHandleErr)
	return injected
}

func CDCScanTableErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CDCScanTableErr)
	return injected
}

func CDCAddExecErrInjected() bool {
	_, _, injected := fault.TriggerFault(FJ_CDCAddExecErr)
	return injected
}

func WALReplayFailedExecutorInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_WALReplayFailed)
	return sarg, injected
}

func InjectWALReplayFailed(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_WALReplayFailed,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_WALReplayFailed)
	}
	return
}

func InjectPublicationSnapshotFinished(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_PublicationSnapshotFinished,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_PublicationSnapshotFinished)
	}
	return
}

func PublicationSnapshotFinishedInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_PublicationSnapshotFinished)
	return sarg, injected
}

func InjectUpstreamSQLHelper(msg string) (rmFault func() (bool, error), err error) {
	if err = fault.AddFaultPoint(
		context.Background(),
		FJ_UpstreamSQLHelper,
		":::",
		"echo",
		0,
		msg,
		false,
	); err != nil {
		return
	}
	rmFault = func() (ok bool, err error) {
		return fault.RemoveFaultPoint(context.Background(), FJ_UpstreamSQLHelper)
	}
	return
}

func UpstreamSQLHelperInjected() (string, bool) {
	_, sarg, injected := fault.TriggerFault(FJ_UpstreamSQLHelper)
	return sarg, injected
}

// CNWorkspaceAllocationLimit returns a test-only limit for one explicitly named
// database. An empty selector is deliberately inert to protect unrelated work.
func CNWorkspaceAllocationLimit(database string) uint64 {
	limit, target, injected := fault.TriggerFault("fj/cn/workspace_allocation_limit")
	if !injected || target == "" || target != database || limit <= 0 {
		return 0
	}
	return uint64(limit)
}
