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

package ctl

import (
	"context"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

type serviceType string

var (
	tn serviceType = "DN"
	cn serviceType = "CN"

	PingMethod                            = "PING"
	FlushMethod                           = "FLUSH"
	TaskMethod                            = "TASK"
	UseSnapshotMethod                     = "USESNAPSHOT"
	GetSnapshotMethod                     = "GETSNAPSHOT"
	CheckpointMethod                      = "CHECKPOINT"
	GlobalCheckpointMethod                = "GLOBALCHECKPOINT"
	ForceGCMethod                         = "FORCEGC"
	GCReadersMethod                       = "GC_READERS"
	InspectMethod                         = "INSPECT"
	LabelMethod                           = "LABEL"
	WorkStateMethod                       = "WORKSTATE"
	SyncCommitMethod                      = "SYNCCOMMIT"
	AddFaultPointMethod                   = "ADDFAULTPOINT"
	BackupMethod                          = "BACKUP"
	TraceSpanMethod                       = "TRACESPAN"
	CoreDumpMethod                        = "COREDUMP"
	InterceptCommitMethod                 = "INTERCEPTCOMMIT"
	MergeObjectsMethod                    = "MERGEOBJECTS"
	DiskCleanerMethod                     = "DISKCLEANER"
	GetProtocolVersionMethod              = "GETPROTOCOLVERSION"
	SetProtocolVersionMethod              = "SETPROTOCOLVERSION"
	RemoveRemoteLockTable                 = strings.ToUpper("RemoveRemoteLockTable")
	SetVectorIndexFreshnessIntervalMethod = strings.ToUpper("SetVectorIndexFreshnessInterval")
	GetLatestBind                         = strings.ToUpper("GetLatestBind")
	UnsubscribeTable                      = "UNSUBSCRIBE_TABLE"
	HandleTxnTrace                        = strings.ToUpper("txn-trace")
	ReloadAutoIncrementCache              = strings.ToUpper("reload-auto-increment-cache")
	CtlReaderMethod                       = strings.ToUpper("reader")
	GetTableShards                        = strings.ToUpper("get-table-shards")
	MoTableStats                          = strings.ToUpper("MoTableStats")
	WorkspaceThreshold                    = strings.ToUpper("WorkspaceThreshold")
	TableExtra                            = strings.ToUpper("table-extra")
	PrefetchOnSubscribed                  = strings.ToUpper("prefetch-on-subscribed")
	GCCatalogCacheMethod                  = strings.ToUpper("GCCatalogCache")
)

var (
	supportedServiceTypes = map[serviceType]struct{}{
		tn: {},
		cn: {},
	}
)

var (
	// register all supported debug command here
	supportedCmds = map[string]handleFunc{
		"STATEMENTEXPORTLOCK":                 handleStatementExportLock,
		PingMethod:                            handlePing(),
		FlushMethod:                           handleFlush(),
		TaskMethod:                            handleTask,
		UseSnapshotMethod:                     handleUseSnapshotTS,
		GetSnapshotMethod:                     handleGetSnapshotTS,
		CheckpointMethod:                      handleCheckpoint(),
		GlobalCheckpointMethod:                handleGlobalCheckpoint(),
		ForceGCMethod:                         handleCNGC,
		GCReadersMethod:                       handleGCReaders,
		InspectMethod:                         handleInspectTN(),
		LabelMethod:                           handleSetLabel,
		WorkStateMethod:                       handleSetWorkState,
		SyncCommitMethod:                      handleSyncCommit,
		AddFaultPointMethod:                   handleAddFaultPoint(),
		BackupMethod:                          handleBackup(),
		TraceSpanMethod:                       handleTraceSpan,
		CoreDumpMethod:                        handleCoreDump,
		InterceptCommitMethod:                 handleInterceptCommit(),
		MergeObjectsMethod:                    handleCNMerge,
		DiskCleanerMethod:                     handleDiskCleaner(),
		GetProtocolVersionMethod:              handleGetProtocolVersion,
		SetProtocolVersionMethod:              handleSetProtocolVersion,
		RemoveRemoteLockTable:                 handleRemoveRemoteLockTable,
		SetVectorIndexFreshnessIntervalMethod: handleSetVectorIndexFreshnessInterval,
		GetLatestBind:                         handleGetLatestBind,
		UnsubscribeTable:                      handleUnsubscribeTable,
		HandleTxnTrace:                        handleTxnTrace,
		ReloadAutoIncrementCache:              handleReloadAutoIncrementCache,
		CtlReaderMethod:                       handleCtlReader,
		GetTableShards:                        handleGetTableShards,
		MoTableStats:                          handleMoTableStats,
		WorkspaceThreshold:                    handleWorkspaceThreshold,
		TableExtra:                            handleTableExtra,
		PrefetchOnSubscribed:                  handlePrefetchOnSubscribed,
		GCCatalogCacheMethod:                  handleGCCatalogCache,
	}
)

type requestSender = func(context.Context, *process.Process, []txn.CNOpRequest) ([]txn.CNOpResponse, error)

type handleFunc func(proc *process.Process,
	service serviceType,
	parameter string,
	sender requestSender) (Result, error)

// Result ctl result
type Result struct {
	Method string `json:"method"`
	Data   any    `json:"result"`
}

// GetFirstTNResponse returns the first response for callers that require a TN target.
// Commands for which an empty target set is valid should use Result.Data directly.
func GetFirstTNResponse(ctx context.Context, result Result) (any, error) {
	responses, ok := result.Data.([]any)
	if !ok {
		return nil, moerr.NewInternalErrorf(ctx, "invalid TN response data %T", result.Data)
	}
	if len(responses) == 0 {
		return nil, moerr.NewNoAvailableBackend(ctx)
	}
	return responses[0], nil
}
