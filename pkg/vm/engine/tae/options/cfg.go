// Copyright 2021 Matrix Origin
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

package options

import (
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
)

const (
	defaultRpcMaxMessageSize      = 16 * mpool.KB
	defaultRpcEnableChecksum      = true
	defaultLogtailCollectInterval = 50 * time.Millisecond
	defaultResponseSendTimeout    = time.Minute
	defaultRpcStreamPoisonTime    = 5 * time.Second
	// The default value of PullWorkerPoolSize.
	defaultPullWorkerPoolSize = 50
)

type StorageCfg struct {
	BlockMaxRows    uint32 `toml:"block-max-rows"`
	ObjectMaxBlocks uint16 `toml:"object-max-blocks"`
}

type CheckpointCfg struct {
	EarlyTableFlushCheck      time.Duration `toml:"-" json:"-"`
	FlushInterval             time.Duration `toml:"flush-inerterval"`
	TransferInterval          time.Duration `toml:"transfer-interval"`
	MetadataCheckInterval     time.Duration `toml:"metadata-check-inerterval"`
	MinCount                  int64         `toml:"checkpoint-min-count"`
	ScanInterval              time.Duration `toml:"scan-interval"`
	IncrementalInterval       time.Duration `toml:"checkpoint-incremental-interval"`
	GlobalMinCount            int64         `toml:"checkpoint-global-interval"`
	OverallFlushMemControl    uint64        `toml:"overall-flush-mem-control"`
	ForceUpdateGlobalInterval bool
	GlobalVersionInterval     time.Duration `toml:"global-version-interval"`
	GCCheckpointInterval      time.Duration
	DisableGCCheckpoint       bool
	ReservedWALEntryCount     uint64
	TableIDHistoryDuration    time.Duration `toml:"table-id-history-duration"`
	TableIDSinkerThreshold    int           `toml:"table-id-sinker-threshold"`

	// only for test
	// it is used to control the block rows of the checkpoint
	BlockRows int
	Size      int
}

type GCCfg struct {
	GCTTL             time.Duration `toml:"gc-ttl"`
	GCInMemoryTTL     time.Duration `toml:"gc-in-memory-ttl"`
	ScanGCInterval    time.Duration `toml:"scan-gc-interval"`
	DisableGC         bool          `toml:"disable-gc"`
	CheckGC           bool          `toml:"check-gc"`
	CacheSize         int           `toml:"cache-size"`
	GCMergeCount      int           `toml:"gc-merge-count"`
	GCScanCount       int           `toml:"gc-scan-count"`
	GCestimateRows    int           `toml:"gc-estimate-rows"`
	GCProbility       float64       `toml:"gc-probility"`
	GCDeleteTimeout   time.Duration `toml:"gc-delete-timeout"`
	GCDeleteBatchSize int           `toml:"gc-delete-batch-size"`
	GCDeleteWorkerNum int           `toml:"gc-delete-worker-num"`
}

type CatalogCfg struct {
	// OpenTablesBudget is the estimated memory of open tables, in bytes, above
	// which tables that are not used are unloaded.
	OpenTablesBudget int
	GCInterval       time.Duration
	DisableGC        bool
}

type SchedulerCfg struct {
	IOWorkers    int `toml:"io-workers"`
	AsyncWorkers int `toml:"async-workers"`
}

type LogtailCfg struct {
	PageSize int32 `toml:"page-size"`
}

type LogtailServerCfg struct {
	RpcMaxMessageSize      int64
	RpcEnableChecksum      bool
	RPCStreamPoisonTime    time.Duration
	LogtailCollectInterval time.Duration
	ResponseSendTimeout    time.Duration
	// PullWorkerPoolSize is the size of the pull worker pool.
	// Means there are x pull workers working at most.
	// Default value is defaultPullWorkerPoolSize=50.
	PullWorkerPoolSize int64
	// Security sets which connections must use mutual TLS.
	Security *morpc.Security
}

func NewDefaultLogtailServerCfg() *LogtailServerCfg {
	return &LogtailServerCfg{
		RpcMaxMessageSize:      defaultRpcMaxMessageSize,
		RpcEnableChecksum:      defaultRpcEnableChecksum,
		RPCStreamPoisonTime:    defaultRpcStreamPoisonTime,
		LogtailCollectInterval: defaultLogtailCollectInterval,
		ResponseSendTimeout:    defaultResponseSendTimeout,
		PullWorkerPoolSize:     defaultPullWorkerPoolSize,
	}
}

func (l *LogtailServerCfg) Validate() {
	if l.RpcMaxMessageSize <= 0 {
		l.RpcMaxMessageSize = defaultRpcMaxMessageSize
	}
	if l.RPCStreamPoisonTime <= 0 {
		l.RPCStreamPoisonTime = defaultRpcStreamPoisonTime
	}
	if l.LogtailCollectInterval <= 0 {
		l.LogtailCollectInterval = defaultLogtailCollectInterval
	}
	if l.ResponseSendTimeout <= 0 {
		l.ResponseSendTimeout = defaultResponseSendTimeout
	}
	if l.PullWorkerPoolSize <= 0 {
		l.PullWorkerPoolSize = defaultPullWorkerPoolSize
	}
}
