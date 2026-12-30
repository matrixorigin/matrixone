// Copyright 2023 Matrix Origin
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

package v2

import (
	"math"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

var (
	registry = prometheus.NewRegistry()
)

func GetPrometheusRegistry() prometheus.Registerer {
	return registry
}

func GetPrometheusGatherer() prometheus.Gatherer {
	return registry
}

func init() {
	registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	registry.MustRegister(collectors.NewGoCollector(
		collectors.WithGoCollectorRuntimeMetrics(collectors.MetricsAll),
	))

	initFileServiceMetrics()
	initLogtailMetrics()
	initTxnMetrics()
	initLockServiceMetrics()
	initTaskMetrics()
	initRPCMetrics()
	initMemMetrics()
	initTraceMetrics()
	initProxyMetrics()
	initFrontendMetrics()
	initPipelineMetrics()
	initSQLMetrics()
	initMongoDBMetrics()
	initScheduleMetrics()
	initLogServiceMetrics()
	initShardingMetrics()
	initGCMetrics()
	initCCPRMetrics()
	initCatalogCacheMetrics()
	initExecutionResourceMetrics()
	initHashBuildMetrics()
	initArrowLoadMetrics()

	registry.MustRegister(HeartbeatHistogram)
	registry.MustRegister(HeartbeatFailureCounter)
	registry.MustRegister(ScheduleCommandPollHistogram)
	registry.MustRegister(ScheduleCommandPollFailureCounter)
	registry.MustRegister(HeartbeatRecvHistogram)
	registry.MustRegister(HeartbeatRecvFailureCounter)
	registry.MustRegister(statsTriggerCounter)
	registry.MustRegister(StatsTriggerQueueSizeGauge)
	registry.MustRegister(StatsUpdateDurationHistogram)
	registry.MustRegister(StatsUpdateBlockCounter)
}

func initArrowLoadMetrics() {
	registry.MustRegister(ArrowLoadObjectCounter)
	registry.MustRegister(ArrowLoadShardCounter)
	registry.MustRegister(ArrowLoadRecordCounter)
	registry.MustRegister(ArrowLoadBatchCounter)
	registry.MustRegister(ArrowLoadRowCounter)
	registry.MustRegister(ArrowLoadPayloadBytesCounter)
	registry.MustRegister(ArrowLoadCopyBytesCounter)
	registry.MustRegister(ArrowLoadConversionColumnCounter)
	registry.MustRegister(ArrowLoadFallbackCounter)
	registry.MustRegister(ArrowLoadErrorCounter)
	registry.MustRegister(ArrowLoadPhaseDurationHistogram)
	registry.MustRegister(ArrowLoadPinnedBytesGauge)
	registry.MustRegister(ArrowLoadPinnedBytesHighWaterGauge)
}

func initMemMetrics() {
	registry.MustRegister(memMPoolAllocatedSizeGauge)
	registry.MustRegister(MemObjectIOPooledSerialBytesGauge)
	registry.MustRegister(MemTotalCrossPoolFreeCounter)
	registry.MustRegister(memMPoolHighWaterMarkGauge)
	registry.MustRegister(MemMPoolOnHeapOutstandingBytesGauge)
	registry.MustRegister(MemMPoolOnHeapOutstandingObjectsGauge)
	registry.MustRegister(MallocCounter)
	registry.MustRegister(MallocGauge)
	registry.MustRegister(OffHeapInuseGauge)
}

func initTaskMetrics() {
	registry.MustRegister(taskShortDurationHistogram)
	registry.MustRegister(taskLongDurationHistogram)
	registry.MustRegister(taskCheckpointRetryCounter)
	registry.MustRegister(sqlTaskControlFailureCounter, sqlTaskPendingGauge)

	registry.MustRegister(taskDNMergeStuffCounter)
	registry.MustRegister(taskDNMergeDurationHistogram)

	registry.MustRegister(transferPageHitHistogram)
	registry.MustRegister(TransferPageRowHistogram)
	registry.MustRegister(TaskMergeTransferPageLengthGauge)
	registry.MustRegister(transferDurationHistogram)
	registry.MustRegister(transferShortDurationHistogram)
	registry.MustRegister(transferPageWriteCounter)

	registry.MustRegister(TaskStorageUsageCacheMemUsedGauge)
	registry.MustRegister(TaskMergeOOMPauseCounter)
	registry.MustRegister(TaskMergeAvailableMemoryGauge)

	registry.MustRegister(moTableStatsDurHistogram)
	registry.MustRegister(moTableStatsCountingHistogram)
}

func initFileServiceMetrics() {
	registry.MustRegister(fsReadCounter)
	registry.MustRegister(sharedDecodeCounter, SharedDecodeActive, SharedDecodeReserved)
	registry.MustRegister(fsCacheBytes)
	registry.MustRegister(fsCacheAllocatorArenas)
	registry.MustRegister(fsCachePressureCounter)
	registry.MustRegister(fsCachePressureEvictDuration)

	registry.MustRegister(s3IOBytesHistogram)
	registry.MustRegister(s3ConnDurationHistogram)
	registry.MustRegister(localIOBytesHistogram)

	registry.MustRegister(ioMergerCounter)
	registry.MustRegister(ioMergerDuration)
	registry.MustRegister(fsReadWriteDuration)
	registry.MustRegister(fsMultipartInitCounter)
	registry.MustRegister(FSObjectStorageOperations)
	registry.MustRegister(FSObjectStorageRequestsGauge)
	registry.MustRegister(FSObjectStorageMemoryGauge)
	registry.MustRegister(FSObjectStorageRoom)
	registry.MustRegister(FSFillBodyFirstByte, FSFillBodyGap, FSFillWaiterDuration, FSFillWaiters,
		FSFillRecovery, FSFillAttempts, FSFillCloseDuration)

	registry.MustRegister(FSHTTPTraceCounter)
	registry.MustRegister(S3ConnActiveGauge)

	registry.MustRegister(FSDiskCacheEvictCounter)
	registry.MustRegister(FSDiskCacheErrorCounter)
	registry.MustRegister(FSDiskCachePublisherGauge)
	registry.MustRegister(FSDiskCachePublisherWaitDuration)
	registry.MustRegister(FSDiskCacheDownloadReadCounter)
	registry.MustRegister(FSPrefetchObjectCounter)
	registry.MustRegister(FSPrefetchObjectWaitingGauge)
	registry.MustRegister(FSPrefetchObjectWaitDuration)
	registry.MustRegister(FSPrefetchReadCounter)
}

func initLogtailMetrics() {
	registry.MustRegister(LogtailLoadCheckpointCounter)
	registry.MustRegister(logtailReceivedCounter)

	registry.MustRegister(logTailQueueSizeGauge)

	registry.MustRegister(LogTailBytesHistogram)
	registry.MustRegister(logTailApplyDurationHistogram)
	registry.MustRegister(logtailUpdatePartitionDurationHistogram)
	registry.MustRegister(LogTailAppendDurationHistogram)
	registry.MustRegister(LogTailLoadCheckpointDurationHistogram)

	registry.MustRegister(LogTailPushCollectionDurationHistogram)
	registry.MustRegister(LogTailPullCollectionPhase1DurationHistogram)
	registry.MustRegister(LogTailPullCollectionPhase2DurationHistogram)
	registry.MustRegister(LogTailSubscriptionCounter)
	registry.MustRegister(LogTailReadBarrierReconnectRetryCounter)
	registry.MustRegister(txnTNSideDurationHistogram)
}

func initTxnMetrics() {
	registry.MustRegister(txnCounter)
	registry.MustRegister(txnStatementCounter)
	registry.MustRegister(txnCommitCounter)
	registry.MustRegister(TxnRollbackCounter)
	registry.MustRegister(TxnUserRollbackCounter)
	registry.MustRegister(TxnRollbackLastStatementCounter)
	registry.MustRegister(txnLockCounter)
	registry.MustRegister(TxnDeadlockDetectorEnqueueCounter)
	registry.MustRegister(TxnDeadlockOwnerLocalCounter)
	registry.MustRegister(TxnRemoteLockOwnerTimeoutCounter)
	registry.MustRegister(TxnLockActiveTxnRecoveryCounter)
	registry.MustRegister(TxnLockRPCQueueRejectCounter)
	registry.MustRegister(txnPKChangeCheckCounter)
	registry.MustRegister(txnPKMayBeChangedCounter)
	registry.MustRegister(TxnAObjectMaxCommitStateGauge)
	registry.MustRegister(TxnAObjectMaxCommitTableTotalGauge)
	registry.MustRegister(TxnTNPrePrepareObjectScanCounter)
	registry.MustRegister(TxnTNPrePrepareObjectBookmarkCounter)

	registry.MustRegister(txnQueueSizeGauge)
	registry.MustRegister(TxnTNCommitQueueStageDurationHistogram)
	registry.MustRegister(TxnTNFreezeDurationHistogram)
	registry.MustRegister(TxnDeadlockDetectorQueueDepthGauge)

	registry.MustRegister(txnCommitDurationHistogram)
	registry.MustRegister(TxnLifeCycleDurationHistogram)
	registry.MustRegister(TxnLifeCycleStatementsTotalHistogram)
	registry.MustRegister(txnCreateDurationHistogram)
	registry.MustRegister(txnStatementDurationHistogram)
	registry.MustRegister(txnLoadLogtailReadBarrierDurationHistogram)
	registry.MustRegister(changeWatchDurationHistogram)
	registry.MustRegister(txnLockDurationHistogram)
	registry.MustRegister(txnUnlockDurationHistogram)
	registry.MustRegister(TxnTableRangeDurationHistogram)
	registry.MustRegister(TxnCheckPKDupDurationHistogram)
	registry.MustRegister(TxnPKMayBeChangedDurationHistogram)
	registry.MustRegister(TxnLazyLoadCkpDurationHistogram)
	registry.MustRegister(TxnPKExistInMemDurationHistogram)
	registry.MustRegister(TxnLockWaitersTotalHistogram)
	registry.MustRegister(txnTableRangeTotalHistogram)
	registry.MustRegister(txnMpoolDurationHistogram)
	registry.MustRegister(TxnUnlockTableTotalHistogram)
	registry.MustRegister(txnReaderDurationHistogram)

	registry.MustRegister(txnCNCommittedLocationQuantityGauge)

	registry.MustRegister(txnRangesSelectivityHistogram)
	registry.MustRegister(txnTNDeduplicateDurationHistogram)
	registry.MustRegister(TxnTNLogServiceAppendDurationHistogram)

	registry.MustRegister(TxnReaderScannedTotalTombstoneHistogram)
	registry.MustRegister(TxnReaderEachBLKLoadedTombstoneHistogram)
	registry.MustRegister(txnReaderTombstoneSelectivityHistogram)
	registry.MustRegister(txnTransferDurationHistogram)
	registry.MustRegister(TransferTombstonesCountHistogram)
	registry.MustRegister(txnS3TombstoneCounter)
	registry.MustRegister(txnS3TombstoneDurationHistogram)
	registry.MustRegister(TxnExtraWorkspaceQuotaGauge)
	registry.MustRegister(txnSelectivityHistogram)
	registry.MustRegister(txnColumnReadHistogram)
	registry.MustRegister(txnReadSizeHistogram)

	registry.MustRegister(starcountPathCounter)
	registry.MustRegister(StarcountDurationHistogram)
	registry.MustRegister(StarcountResultRowsHistogram)
	registry.MustRegister(StarcountEstimateTombstoneRowsHistogram)
	registry.MustRegister(StarcountEstimateTombstoneObjectsHistogram)
	registry.MustRegister(StarcountEstimateOverActualRatioHistogram)
	registry.MustRegister(StarcountAppendableScanDurationSecondsHistogram)
	registry.MustRegister(StarcountAppendableObjectsScannedHistogram)
}

func initRPCMetrics() {
	registry.MustRegister(RPCClientCreateCounter)
	registry.MustRegister(rpcBackendCreateCounter)
	registry.MustRegister(rpcBackendClosedCounter)
	registry.MustRegister(rpcBackendConnectCounter)
	registry.MustRegister(rpcMessageCounter)
	registry.MustRegister(rpcClientRequestStartedCounter)
	registry.MustRegister(rpcClientRequestCompletedCounter)
	registry.MustRegister(rpcNetworkBytesCounter)
	registry.MustRegister(rpcGCChannelDropCounter)
	registry.MustRegister(rpcGCIdleBackendsCleanedCounter)
	registry.MustRegister(rpcGCInactiveProcessedCounter)
	registry.MustRegister(rpcGCCreateProcessedCounter)
	registry.MustRegister(rpcBackendAutoCreateTimeoutCounter)
	registry.MustRegister(rpcBackendAutoCreateTimeoutEventCounter)
	registry.MustRegister(rpcBackendUnavailableCounter)
	registry.MustRegister(rpcCircuitBreakerStateGauge)
	registry.MustRegister(rpcCircuitBreakerTripsCounter)
	registry.MustRegister(rpcBackendErrorCounter)
	registry.MustRegister(lockserviceRemoteRPCErrorCounter)

	registry.MustRegister(rpcBackendPoolSizeGauge)
	registry.MustRegister(rpcSendingQueueSizeGauge)
	registry.MustRegister(rpcSendingBatchSizeGauge)
	registry.MustRegister(rpcServerSessionSizeGauge)
	registry.MustRegister(rpcServerStreamStateGauge)
	registry.MustRegister(rpcGCRegisteredClientsGauge)
	registry.MustRegister(rpcGCChannelQueueLengthGauge)
	registry.MustRegister(rpcBackendActiveRequestsGauge)
	registry.MustRegister(rpcBackendWriteQueueLengthGauge)
	registry.MustRegister(rpcBackendBusyGauge)
	registry.MustRegister(rpcClientActiveGauge)

	registry.MustRegister(rpcBackendConnectDurationHistogram)
	registry.MustRegister(rpcBackendConnectAttemptDurationHistogram)
	registry.MustRegister(rpcWriteDurationHistogram)
	registry.MustRegister(rpcWriteLatencyDurationHistogram)
	registry.MustRegister(rpcBackendDoneDurationHistogram)
	registry.MustRegister(rpcClientRequestDurationHistogram)

}

func initProxyMetrics() {
	registry.MustRegister(proxyConnectCounter)
	registry.MustRegister(ProxyConnectionsCurrentGauge)
	registry.MustRegister(proxyDisconnectCounter)
	registry.MustRegister(proxyTransferCounter)
	registry.MustRegister(ProxyTransferDurationHistogram)
	registry.MustRegister(ProxyDrainCounter)
	registry.MustRegister(ProxyAvailableBackendServerNumGauge)
	registry.MustRegister(ProxyTransferQueueSizeGauge)
	registry.MustRegister(ProxyConnectionsNeedToTransferGauge)
	registry.MustRegister(ProxyConnectionsTransferIntentGauge)
	registry.MustRegister(ProxyCNHealthCounter)
	registry.MustRegister(ProxyBackendHandshakeDurationHistogram)
	registry.MustRegister(ProxyBackendHandshakeInflightGauge)
	registry.MustRegister(ProxyBackendHandshakeEventCounter)
}

func initFrontendMetrics() {
	registry.MustRegister(acceptConnDurationHistogram)
	registry.MustRegister(routineCounter)
	registry.MustRegister(requestCounter)
	registry.MustRegister(resolveDurationHistogram)
	registry.MustRegister(createAccountDurationHistogram)
	registry.MustRegister(pubSubDurationHistogram)
	registry.MustRegister(sqlLengthHistogram)
	registry.MustRegister(cdcRecordCounter)
	registry.MustRegister(cdcErrorCounter)
	registry.MustRegister(cdcProcessingRecordCountGauge)
	registry.MustRegister(cdcMemoryGauge)
	registry.MustRegister(cdcDurationHistogram)
}

func initPipelineMetrics() {
	registry.MustRegister(PipelineServerDurationHistogram)
	registry.MustRegister(pipelineStreamGauge)
	registry.MustRegister(PipelineCleanupEventCounter)
	registry.MustRegister(PipelineStreamTeardownCounter)
	registry.MustRegister(PipelineStreamLifecycleGauge)
	registry.MustRegister(PipelineStreamFinishDurationHistogram)
	registry.MustRegister(PipelineRemoteReceiverWaitDurationHistogram)
}

func initMongoDBMetrics() {
	registry.MustRegister(MongoDBScanDocumentsCounter)
	registry.MustRegister(MongoDBScanRawBytesCounter)
	registry.MustRegister(MongoDBConversionErrorCounter)
	registry.MustRegister(MongoDBCursorEventCounter)
	registry.MustRegister(MongoDBPhaseDurationHistogram)
	registry.MustRegister(MongoDBDriverCommandCounter)
	registry.MustRegister(MongoDBDriverCommandDurationHistogram)
	registry.MustRegister(MongoDBRetryableFindCounter)
	registry.MustRegister(MongoDBPoolEventCounter)
	registry.MustRegister(MongoDBPoolEventDurationHistogram)
	registry.MustRegister(MongoDBPoolCheckedOutGauge)
	registry.MustRegister(MongoDBSelectedServerRoleCounter)
	registry.MustRegister(MongoDBServerHeartbeatDurationHistogram)
}

func initLogServiceMetrics() {
	registry.MustRegister(LogServiceAppendDurationHistogram)
	registry.MustRegister(LogServiceAppendCounter)
	registry.MustRegister(LogServiceAppendBytesHistogram)
	registry.MustRegister(LogServiceReplicaHealthGauge)
}

func initShardingMetrics() {
	registry.MustRegister(replicaOperatorCounter)
	registry.MustRegister(replicaReadCounter)
	registry.MustRegister(ReplicaCountGauge)
	registry.MustRegister(ReplicaFreezeCNCountGauge)
}

func initCCPRMetrics() {
	// Task and iteration counters
	registry.MustRegister(ccprTaskCounter)
	registry.MustRegister(ccprIterationCounter)

	// Object processing counters
	registry.MustRegister(ccprObjectCounter)
	registry.MustRegister(ccprObjectBytesCounter)

	// Job counters
	registry.MustRegister(ccprJobCounter)

	// Error and retry counters
	registry.MustRegister(ccprErrorCounter)
	registry.MustRegister(CCPRRetryCounter)

	// DDL counters
	registry.MustRegister(ccprDDLCounter)

	// Duration histograms
	registry.MustRegister(ccprIterationDurationHistogram)
	registry.MustRegister(ccprJobDurationHistogram)
	registry.MustRegister(CCPRObjectSizeBytesHistogram)
	registry.MustRegister(CCPRChunkSizeBytesHistogram)

	// Queue size gauges
	registry.MustRegister(ccprQueueSizeGauge)

	// Running gauges
	registry.MustRegister(ccprRunningGauge)
	registry.MustRegister(CCPRAObjectMapSizeGauge)

	// Snapshot counters
	registry.MustRegister(ccprSnapshotCounter)

	// GC metrics
	registry.MustRegister(CCPRGCRunCounter)
	registry.MustRegister(CCPRGCDurationHistogram)

	// Sync protection counters
	registry.MustRegister(ccprSyncProtectionCounter)

	// Memory metrics
	registry.MustRegister(ccprMemoryGauge)
	registry.MustRegister(ccprMemoryAllocCounter)
	registry.MustRegister(ccprMemoryAllocBytesCounter)
	registry.MustRegister(ccprMemoryFreeCounter)
	registry.MustRegister(ccprPoolCounter)
	registry.MustRegister(CCPRMemoryAllocSizeHistogram)
	registry.MustRegister(CCPRMemoryWaitDurationHistogram)
	registry.MustRegister(CCPRMemoryLimitGauge)

	// Replication lag gauge
	registry.MustRegister(CCPRReplicationLagGauge)
}

var (
	minDuration    = float64(time.Nanosecond*100) / float64(time.Second)
	maxDuration    = float64(time.Hour*10) / float64(time.Second)
	durationFactor = 1.2
	durationCount  = int(math.Ceil(
		math.Log2(maxDuration/minDuration) / math.Log2(durationFactor),
	))
)

func getDurationBuckets() []float64 {
	return append(prometheus.ExponentialBucketsRange(minDuration, maxDuration, durationCount), math.MaxFloat64)
}
