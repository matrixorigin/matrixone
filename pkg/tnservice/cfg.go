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

package tnservice

import (
	"context"
	"path/filepath"
	"strings"
	"time"

	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/shardservice"
	"github.com/matrixorigin/matrixone/pkg/util"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/lockservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/txn"
	"github.com/matrixorigin/matrixone/pkg/txn/rpc"
	"github.com/matrixorigin/matrixone/pkg/util/toml"
	logtailservice "github.com/matrixorigin/matrixone/pkg/vm/engine/tae/logtail/service"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/options"
)

var (
	defaultListenAddress         = "0.0.0.0:22000"
	defaultServiceAddress        = "127.0.0.1:22000"
	defaultLogtailListenAddress  = "0.0.0.0:22001"
	defaultLogtailServiceAddress = "127.0.0.1:22001"
	defaultLockListenAddress     = "0.0.0.0:22002"
	defaultLockServiceAddress    = "127.0.0.1:22002"
	defaultShardListenAddress    = "0.0.0.0:22003"
	defaultShardServiceAddress   = "127.0.0.1:22003"
	defaultZombieTimeout         = time.Hour
	defaultDiscoveryTimeout      = time.Second * 30
	defaultHeatbeatInterval      = time.Second
	defaultConnectTimeout        = time.Second * 30
	defaultHeatbeatTimeout       = time.Second * 3

	defaultFlushInterval         = time.Second * 60
	defaultScanInterval          = time.Second * 5
	defaultGlobalMinCount        = int64(40)
	defaultMinCount              = int64(100)
	defaultReservedWALEntryCount = uint64(5000)

	defaultRpcMaxMsgSize              = 1024 * mpool.KB
	defaultRPCStreamPoisonTime        = 5 * time.Second
	defaultLogtailCollectInterval     = 2 * time.Millisecond
	defaultLogtailResponseSendTimeout = time.Minute
	defaultPullWorkerPoolSize         = 50

	storageDir     = "storage"
	defaultDataDir = "./mo-data"

	// Service ports related.
	defaultServiceHost = "127.0.0.1"
	defaultTxnMode     = txn.TxnMode_Pessimistic
)

// Config tn store configuration
type Config struct {
	// DataDir data dir
	DataDir string `toml:"-" user_setting:"basic"`
	// UUID tn store uuid
	UUID string `toml:"uuid" user_setting:"basic"`
	// ListenAddress listening address for receiving external requests.
	ListenAddress string `toml:"listen-address"`
	// ServiceAddress service address for communication, if this address is not set, use
	// ListenAddress as the communication address.
	ServiceAddress string `toml:"service-address"`

	// PortBase is the base port for the service. We reserve reservedPorts for
	// the service to start internal server inside it.
	//
	// TODO(volgariver6): The value of this field is also used to determine the version
	// of MO. If it is not set, we use the old listen-address/service-address fields, and
	// if it is set, we use the new policy to distribute the ports to all services.
	PortBase int `toml:"port-base" user_setting:"basic"`
	// ServiceHost is the host name/IP for the service address of RPC request. There is
	// no port value in it.
	ServiceHost string `toml:"service-host" user_setting:"basic"`

	// HAKeeper configuration
	HAKeeper struct {
		// HeatbeatInterval heartbeat interval to send message to hakeeper. Default is 1s
		HeatbeatInterval toml.Duration `toml:"hakeeper-heartbeat-interval"`
		// HeatbeatTimeout heartbeat request timeout. Default is 3s
		HeatbeatTimeout toml.Duration `toml:"hakeeper-heartbeat-timeout"`
		// DiscoveryTimeout discovery HAKeeper service timeout. Default is 30s
		DiscoveryTimeout toml.Duration `toml:"hakeeper-discovery-timeout"`
		// ClientConfig hakeeper client configuration
		ClientConfig logservice.HAKeeperClientConfig
	}

	// LogService log service configuration
	LogService struct {
		// ConnectTimeout timeout for connect to logservice. Default is 30s.
		ConnectTimeout toml.Duration `toml:"connect-timeout"`
		// MaxWALRecordSize bounds a complete WAL record sent to Log Service.
		// Set it at least 1 MiB below the Log Service RPC max-message-size
		// when that limit differs from the default 100 MiB. This leaves room
		// for the LogRecord and RPC envelope. Zero uses the default 99 MiB.
		MaxWALRecordSize toml.ByteSize `toml:"max-wal-record-size"`
	}

	// RPC configuration
	RPC rpc.Config `toml:"rpc"`

	// Security sets which connections between CNs and the TN use mutual TLS.
	Security morpc.SecurityConfig `toml:"security"`

	Ckp struct {
		FlushInterval          toml.Duration `toml:"flush-interval"`
		ScanInterval           toml.Duration `toml:"scan-interval"`
		MinCount               int64         `toml:"min-count"`
		IncrementalInterval    toml.Duration `toml:"incremental-interval"`
		GlobalVersionInterval  toml.Duration `toml:"global-version-interval"`
		GlobalMinCount         int64         `toml:"global-min-count"`
		ReservedWALEntryCount  uint64        `toml:"reserved-WAL-entry-count"`
		OverallFlushMemControl uint64        `toml:"overall-flush-mem-control"`
		MetadataCheckInterval  toml.Duration `toml:"metadata-check-interval"`

		// In-process override for embedded tests. Zero keeps the TAE default.
		EarlyTableFlushCheck time.Duration `toml:"-" json:"-"`
	}

	GCCfg struct {
		// Zero uses the engine's default catalog GC cadence.
		CatalogGCInterval toml.Duration `toml:"catalog-gc-interval"`
		// OpenTablesBudget is the memory for definitions and object lists of open
		// tables. Tables that are not used are unloaded above it. Default 1 GiB.
		OpenTablesBudget  toml.ByteSize `toml:"open-tables-budget"`
		GCTTL             toml.Duration `toml:"gc-ttl"`
		GCInMemoryTTL     toml.Duration `toml:"gc-in-memory-ttl"`
		ScanGCInterval    toml.Duration `toml:"scan-gc-interval"`
		DisableGC         bool          `toml:"disable-gc"`
		CheckGC           bool          `toml:"check-gc"`
		CacheSize         int           `toml:"cache-size"`
		GCMergeCount      int           `toml:"gc-merge-count"`
		GCScanCount       int           `toml:"gc-scan-count"`
		GCestimateRows    int           `toml:"gc-estimate-rows"`
		GCProbility       float64       `toml:"gc-probility"`
		GCDeleteTimeout   toml.Duration `toml:"gc-delete-timeout"`
		GCDeleteBatchSize int           `toml:"gc-delete-batch-size"`
		GCDeleteWorkerNum int           `toml:"gc-delete-worker-num"`
	}

	LogtailServer struct {
		ListenAddress              string        `toml:"listen-address"`
		ServiceAddress             string        `toml:"service-address"`
		RpcMaxMessageSize          toml.ByteSize `toml:"rpc-max-message-size"`
		RpcEnableChecksum          bool          `toml:"rpc-enable-checksum" user_setting:"advanced"`
		LogtailRPCStreamPoisonTime toml.Duration `toml:"logtail-rpc-stream-poison-time"`
		LogtailCollectInterval     toml.Duration `toml:"logtail-collect-interval"`
		LogtailResponseSendTimeout toml.Duration `toml:"logtail-response-send-timeout"`
		PullWorkerPoolSize         toml.ByteSize `toml:"pull-worker-pool-size"`
	}

	// Txn transactions configuration
	Txn struct {
		// ZombieTimeout A transaction timeout, if an active transaction has not operated for more
		// than the specified time, it will be considered a zombie transaction and the backend will
		// roll back the transaction.
		ZombieTimeout toml.Duration `toml:"zombie-timeout"`

		// Mode. [Optimistic|Pessimistic], default Pessimistic.
		Mode string `toml:"mode"`

		// If IncrementalDedup is 'true', it will enable the incremental dedup feature.
		// If incremental dedup feature is disable,
		// If empty, it will set 'false' when CN.Txn.Mode is optimistic,  set 'true' when CN.Txn.Mode is pessimistic
		// IncrementalDedup will be treated as FullSkipWorkspaceDedup.
		IncrementalDedup string `toml:"incremental-dedup"`

		// Storage txn storage config
		Storage struct {
			// dataDir data dir used to store the data
			dataDir string `toml:"-"`
			// Backend txn storage backend implementation. [TAE|MEMKV], default TAE.
			Backend StorageType `toml:"backend"`
		}
	}

	// Cluster configuration
	Cluster struct {
		// RefreshInterval refresh cluster info from hakeeper interval
		RefreshInterval toml.Duration `toml:"refresh-interval"`
	}

	// LockService lockservice config
	LockService lockservice.Config `toml:"lockservice"`

	ShardService shardservice.Config `toml:"shardservice"`

	// IsStandalone indicates whether the tn is in standalone cluster not an independent process.
	// For the tn does not boost an independent queryservice in standalone mode.
	// cn,tn shares the same queryservice in standalone mode.
	// Under distributed deploy mode, cn,tn are independent os process.
	// they have their own queryservice.
	InStandalone bool
}

func (c *Config) Validate() error {
	if c.UUID == "" {
		return moerr.NewInternalError(context.Background(), "Config.UUID not set")
	}
	if c.GCCfg.CatalogGCInterval.Duration < 0 {
		return moerr.NewBadConfigNoCtx("catalog GC interval must not be negative")
	}
	if c.DataDir == "" {
		c.DataDir = defaultDataDir
	}
	c.Txn.Storage.dataDir = filepath.Join(c.DataDir, storageDir)
	if c.ListenAddress == "" {
		c.ListenAddress = defaultListenAddress
	}
	if c.ServiceAddress == "" {
		c.ServiceAddress = defaultServiceAddress
	}
	if c.LockService.ListenAddress == "" {
		c.LockService.ListenAddress = defaultLockListenAddress
	}
	if c.LockService.ServiceAddress == "" {
		c.LockService.ServiceAddress = defaultLockServiceAddress
	}
	if c.ShardService.ListenAddress == "" {
		c.ShardService.ListenAddress = defaultShardListenAddress
	}
	if c.ShardService.ServiceAddress == "" {
		c.ShardService.ServiceAddress = defaultShardServiceAddress
	}
	if c.Txn.Storage.Backend == "" {
		c.Txn.Storage.Backend = StorageTAE
	}
	if _, ok := supportTxnStorageBackends[c.Txn.Storage.Backend]; !ok {
		return moerr.NewInternalErrorf(context.Background(), "%s txn storage backend not support", c.Txn.Storage)
	}
	if c.Txn.ZombieTimeout.Duration == 0 {
		c.Txn.ZombieTimeout.Duration = defaultZombieTimeout
	}
	if c.HAKeeper.DiscoveryTimeout.Duration == 0 {
		c.HAKeeper.DiscoveryTimeout.Duration = defaultDiscoveryTimeout
	}
	if c.HAKeeper.HeatbeatInterval.Duration == 0 {
		c.HAKeeper.HeatbeatInterval.Duration = defaultHeatbeatInterval
	}
	if c.HAKeeper.HeatbeatTimeout.Duration == 0 {
		c.HAKeeper.HeatbeatTimeout.Duration = defaultHeatbeatTimeout
	}
	if c.HAKeeper.HeatbeatInterval.Duration < 0 {
		return moerr.NewBadConfigNoCtx("hakeeper heartbeat interval must be positive")
	}
	if c.HAKeeper.HeatbeatInterval.Duration > logservice.ScheduleCommandPollInterval {
		return moerr.NewBadConfigNoCtxf(
			"hakeeper heartbeat interval %s exceeds schedule-command progress budget %s",
			c.HAKeeper.HeatbeatInterval.Duration,
			logservice.ScheduleCommandPollInterval)
	}
	if c.HAKeeper.HeatbeatTimeout.Duration < 0 {
		return moerr.NewBadConfigNoCtx("hakeeper heartbeat timeout must be positive")
	}
	if c.LogService.ConnectTimeout.Duration == 0 {
		c.LogService.ConnectTimeout.Duration = defaultConnectTimeout
	}
	if c.Ckp.ScanInterval.Duration == 0 {
		c.Ckp.ScanInterval.Duration = defaultScanInterval
	}
	if c.Ckp.FlushInterval.Duration == 0 {
		c.Ckp.FlushInterval.Duration = defaultFlushInterval
	}
	if c.Ckp.MinCount == 0 {
		c.Ckp.MinCount = defaultMinCount
	}
	if c.Ckp.IncrementalInterval.Duration == 0 {
		c.Ckp.IncrementalInterval.Duration = options.DefaultCheckpointIncrementalInterval
	}
	if c.Ckp.GlobalMinCount == 0 {
		c.Ckp.GlobalMinCount = defaultGlobalMinCount
	}
	if c.Ckp.ReservedWALEntryCount == 0 {
		c.Ckp.ReservedWALEntryCount = defaultReservedWALEntryCount
	}

	if c.LogtailServer.ListenAddress == "" {
		c.LogtailServer.ListenAddress = defaultLogtailListenAddress
	}
	if c.LogtailServer.ServiceAddress == "" {
		c.LogtailServer.ServiceAddress = defaultLogtailServiceAddress
	}
	if c.LogtailServer.RpcMaxMessageSize <= 0 {
		c.LogtailServer.RpcMaxMessageSize = toml.ByteSize(defaultRpcMaxMsgSize)
	}
	if err := logtailservice.ValidateRPCMaxMessageSize(
		int64(c.LogtailServer.RpcMaxMessageSize)); err != nil {
		return err
	}
	if c.LogtailServer.LogtailRPCStreamPoisonTime.Duration <= 0 {
		c.LogtailServer.LogtailRPCStreamPoisonTime.Duration = defaultRPCStreamPoisonTime
	}
	if c.LogtailServer.LogtailCollectInterval.Duration <= 0 {
		c.LogtailServer.LogtailCollectInterval.Duration = defaultLogtailCollectInterval
	}
	if c.LogtailServer.LogtailResponseSendTimeout.Duration <= 0 {
		c.LogtailServer.LogtailResponseSendTimeout.Duration = defaultLogtailResponseSendTimeout
	}
	if c.LogtailServer.PullWorkerPoolSize <= 0 {
		c.LogtailServer.PullWorkerPoolSize = toml.ByteSize(defaultPullWorkerPoolSize)
	}
	if c.Cluster.RefreshInterval.Duration == 0 {
		c.Cluster.RefreshInterval.Duration = time.Second * 10
	}

	if c.Txn.Mode == "" {
		c.Txn.Mode = defaultTxnMode.String()
	} else {
		if !txn.ValidTxnMode(c.Txn.Mode) {
			return moerr.NewInternalErrorf(context.Background(), "invalid txn mode %s", c.Txn.Mode)
		}
	}

	if c.Txn.IncrementalDedup == "" {
		if txn.GetTxnMode(c.Txn.Mode) == txn.TxnMode_Pessimistic {
			c.Txn.IncrementalDedup = "true"
		} else {
			c.Txn.IncrementalDedup = "false"
		}
	} else {
		c.Txn.IncrementalDedup = strings.ToLower(c.Txn.IncrementalDedup)
		if c.Txn.IncrementalDedup != "true" && c.Txn.IncrementalDedup != "false" {
			return moerr.NewBadDBNoCtx("not support txn incremental-dedup: " + c.Txn.IncrementalDedup)
		}
	}

	c.RPC.Adjust()
	c.LockService.ServiceID = c.UUID
	c.LockService.Validate()

	c.ShardService.ServiceID = c.UUID
	c.ShardService.Validate()

	if c.PortBase != 0 {
		if c.ServiceHost == "" {
			c.ServiceHost = defaultServiceHost
		}
	}
	return nil
}

func (c *Config) SetDefaultValue() {
	if c.DataDir == "" {
		c.DataDir = defaultDataDir
	}
	c.Txn.Storage.dataDir = filepath.Join(c.DataDir, storageDir)
	if c.ListenAddress == "" {
		c.ListenAddress = defaultListenAddress
	}
	if c.ServiceAddress == "" {
		c.ServiceAddress = defaultServiceAddress
	}
	if c.LockService.ListenAddress == "" {
		c.LockService.ListenAddress = defaultLockListenAddress
	}
	if c.LockService.ServiceAddress == "" {
		c.LockService.ServiceAddress = defaultLockServiceAddress
	}
	if c.Txn.Storage.Backend == "" {
		c.Txn.Storage.Backend = StorageTAE
	}

	if c.Txn.ZombieTimeout.Duration == 0 {
		c.Txn.ZombieTimeout.Duration = defaultZombieTimeout
	}
	if c.HAKeeper.DiscoveryTimeout.Duration == 0 {
		c.HAKeeper.DiscoveryTimeout.Duration = defaultDiscoveryTimeout
	}
	if c.HAKeeper.HeatbeatInterval.Duration == 0 {
		c.HAKeeper.HeatbeatInterval.Duration = defaultHeatbeatInterval
	}
	if c.HAKeeper.HeatbeatTimeout.Duration == 0 {
		c.HAKeeper.HeatbeatTimeout.Duration = defaultHeatbeatTimeout
	}
	if c.LogService.ConnectTimeout.Duration == 0 {
		c.LogService.ConnectTimeout.Duration = defaultConnectTimeout
	}
	if c.Ckp.ScanInterval.Duration == 0 {
		c.Ckp.ScanInterval.Duration = defaultScanInterval
	}
	if c.Ckp.FlushInterval.Duration == 0 {
		c.Ckp.FlushInterval.Duration = defaultFlushInterval
	}
	if c.Ckp.MinCount == 0 {
		c.Ckp.MinCount = defaultMinCount
	}
	if c.Ckp.IncrementalInterval.Duration == 0 {
		c.Ckp.IncrementalInterval.Duration = options.DefaultCheckpointIncrementalInterval
	}
	if c.Ckp.GlobalMinCount == 0 {
		c.Ckp.GlobalMinCount = defaultGlobalMinCount
	}
	if c.LogtailServer.ListenAddress == "" {
		c.LogtailServer.ListenAddress = defaultLogtailListenAddress
	}
	if c.LogtailServer.ServiceAddress == "" {
		c.LogtailServer.ServiceAddress = defaultLogtailServiceAddress
	}
	if c.LogtailServer.RpcMaxMessageSize <= 0 {
		c.LogtailServer.RpcMaxMessageSize = toml.ByteSize(defaultRpcMaxMsgSize)
	}
	if c.LogtailServer.LogtailRPCStreamPoisonTime.Duration <= 0 {
		c.LogtailServer.LogtailRPCStreamPoisonTime.Duration = defaultRPCStreamPoisonTime
	}
	if c.LogtailServer.LogtailCollectInterval.Duration <= 0 {
		c.LogtailServer.LogtailCollectInterval.Duration = defaultLogtailCollectInterval
	}
	if c.LogtailServer.LogtailResponseSendTimeout.Duration <= 0 {
		c.LogtailServer.LogtailResponseSendTimeout.Duration = defaultLogtailResponseSendTimeout
	}
	if c.LogtailServer.PullWorkerPoolSize <= 0 {
		c.LogtailServer.PullWorkerPoolSize = toml.ByteSize(defaultPullWorkerPoolSize)
	}
	if c.Cluster.RefreshInterval.Duration == 0 {
		c.Cluster.RefreshInterval.Duration = time.Second * 10
	}

	if c.Txn.Mode == "" {
		c.Txn.Mode = defaultTxnMode.String()
	}

	if c.Txn.IncrementalDedup == "" {
		if txn.GetTxnMode(c.Txn.Mode) == txn.TxnMode_Pessimistic {
			c.Txn.IncrementalDedup = "true"
		} else {
			c.Txn.IncrementalDedup = "false"
		}
	} else {
		c.Txn.IncrementalDedup = strings.ToLower(c.Txn.IncrementalDedup)
	}

	c.RPC.Adjust()
	c.LockService.ServiceID = c.UUID

	c.ShardService.RPC = c.RPC
	c.ShardService.ServiceID = c.UUID

	if c.PortBase != 0 {
		if c.ServiceHost == "" {
			c.ServiceHost = defaultServiceHost
		}
	}
}

func dumpTnConfig(cfg Config) (map[string]*logservicepb.ConfigItem, error) {
	defCfg := Config{}
	defCfg.SetDefaultValue()
	return util.DumpConfig(cfg, defCfg)
}
