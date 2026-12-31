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

package main

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	logservicepb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/util"

	"github.com/BurntSushi/toml"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/chaos"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/proxy"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	tomlutil "github.com/matrixorigin/matrixone/pkg/util/toml"
	"github.com/matrixorigin/matrixone/pkg/version"
)

var (
	defaultMaxClockOffset = time.Millisecond * 500
	defaultMemoryLimit    = 1 << 40

	supportServiceTypes = map[string]metadata.ServiceType{
		metadata.ServiceType_CN.String():         metadata.ServiceType_CN,
		metadata.ServiceType_TN.String():         metadata.ServiceType_TN,
		metadata.ServiceType_LOG.String():        metadata.ServiceType_LOG,
		metadata.ServiceType_PROXY.String():      metadata.ServiceType_PROXY,
		metadata.ServiceType_PYTHON_UDF.String(): metadata.ServiceType_PYTHON_UDF,
	}
)

// LaunchConfig Start a MO cluster with launch
type LaunchConfig struct {
	// LogServiceConfigFiles log service config files
	LogServiceConfigFiles []string `toml:"logservices"`
	// TNServiceConfigsFiles log service config files
	TNServiceConfigsFiles []string `toml:"tnservices"`
	// CNServiceConfigsFiles log service config files
	CNServiceConfigsFiles []string `toml:"cnservices"`
	// CNServiceConfigsFiles log service config files
	ProxyServiceConfigsFiles []string `toml:"proxy-services"`
	// PythonUdfServiceConfigsFiles python udf service config files
	PythonUdfServiceConfigsFiles []string `toml:"python-udf-services"`
	// Dynamic dynamic cn service config
	Dynamic Dynamic `toml:"dynamic"`
}

// Dynamic dynamic cn config
type Dynamic struct {
	// Enable enable dynamic cn config
	Enable bool `toml:"enable"`
	// CtlAddress http server port for ctl dynamic cn
	CtlAddress string `toml:"ctl-address"`
	// CNTemplate cn template file
	CNTemplate string `toml:"cn-template"`
	// ServiceCount how many cn services to start
	ServiceCount int `toml:"service-count"`
	// CpuCount how many cpu can used pr cn instance
	CpuCount int `toml:"cpu-count"`
	// Chaos chaos test config
	Chaos chaos.Config `toml:"chaos"`
}

// Config mo-service configuration
type Config struct {
	// DataDir data dir
	DataDir string `toml:"data-dir"`
	// Log log config
	Log logutil.LogConfig `toml:"log"`
	// ServiceType service type, select the corresponding configuration to start the
	// service according to the service type. [CN|TN|LOG|PROXY]
	ServiceType string `toml:"service-type"`
	// FileServices the config for file services
	FileServices []fileservice.Config `toml:"fileservice"`
	// HAKeeperClient hakeeper client config
	HAKeeperClient logservice.HAKeeperClientConfig `toml:"hakeeper-client"`
	// TN tn service config
	TN_please_use_getTNServiceConfig *tnservice.Config `toml:"tn"`
	TNCompatible                     *tnservice.Config `toml:"dn"` // for old config files compatibility
	// LogService is the config for log service
	LogService logservice.Config `toml:"logservice"`
	// CN cn service config
	CN cnservice.Config `toml:"cn"`
	// ProxyConfig is the config of proxy.
	ProxyConfig proxy.Config `toml:"proxy"`
	// PythonUdfWorkerConfig is the config of the Python UDF worker.
	PythonUdfWorkerConfig python.Config `toml:"python-udf-worker"`
	// Released manifests used this role for the retired Python server.
	legacyPythonUdfServer bool
	// Observability parameters for the metric/trace
	Observability config.ObservabilityParameters `toml:"observability"`

	// Clock txn clock type. [LOCAL|HLC]. Default is LOCAL.
	Clock struct {
		// Backend clock backend implementation. [LOCAL|HLC], default LOCAL.
		Backend string `toml:"source"`
		// MaxClockOffset is the maximum clock offset between two nodes and is
		// part of the timestamp-ordering correctness contract. Default is 500ms.
		MaxClockOffset tomlutil.Duration `toml:"max-clock-offset"`
		// EnableCheckMaxClockOffset enables the local clock-jump monitor. It does
		// not disable the MaxClockOffset uncertainty bound when false.
		EnableCheckMaxClockOffset bool `toml:"enable-check-clock-offset"`
	}

	// Limit limit configuration
	Limit struct {
		// Memory memory usage limit, see mpool for details
		Memory tomlutil.ByteSize `toml:"memory"`
	}

	// MetaCache the config for objectio metacache
	MetaCache objectio.CacheConfig `toml:"metacache"`

	// IsStandalone denotes the matrixone is running in standalone mode
	// For the tn does not boost an independent queryservice.
	// cn,tn shares the same queryservice in standalone mode.
	// Under distributed deploy mode, cn,tn are independent os process.
	// they have their own queryservice.
	IsStandalone bool

	// Goroutine goroutine config
	Goroutine goroutine.Config `toml:"goroutine"`

	// Malloc default config
	Malloc malloc.Config `toml:"malloc"`

	// XCall locates the XCall SDK, see docs/sql/xcall-sdk.md.
	XCall xcall.Config `toml:"xcall"`
}

// NewConfig return Config with default values.
func NewConfig() *Config {
	return &Config{
		HAKeeperClient: logservice.HAKeeperClientConfig{
			DiscoveryAddress: "",
			ServiceAddresses: []string{logservice.DefaultLogServiceServiceAddress},
			AllocateIDBatch:  100,
			EnableCompress:   false,
		},
		Observability: *config.NewObservabilityParameters(),
		LogService:    logservice.DefaultConfig(),
		CN: cnservice.Config{
			AutomaticUpgrade: true,
			Frontend: config.FrontendParameters{
				MongoDB:   *config.NewMongoDBParameters(),
				ArrowLoad: *config.NewArrowLoadParameters(),
			},
		},
	}
}

func parseConfigFromFile(file string, cfg any) error {
	if file == "" {
		return moerr.NewInternalError(context.Background(), "toml config file not set")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	return parseFromString(string(data), cfg)
}

func parseFromString(data string, cfg any) error {
	metadata, err := toml.Decode(data, cfg)
	if err != nil {
		return err
	}
	if err := cnservice.ValidateSiriusConfigKeys(metadata); err != nil {
		return err
	}
	if serviceConfig, ok := cfg.(*Config); ok {
		serviceConfig.legacyPythonUdfServer =
			metadata.IsDefined("python-udf-server") && !metadata.IsDefined("python-udf-worker")
	}
	return nil
}

func (c *Config) validate() error {
	// data dir
	if c.DataDir == "" ||
		c.DataDir == "./mo-data" ||
		c.DataDir == "mo-data" {
		path, err := os.Getwd()
		if err != nil {
			panic(err)
		}
		c.DataDir = filepath.Join(path, "mo-data")
	}

	// service type
	if _, err := c.getServiceType(); err != nil {
		return err
	}

	// clock
	if c.Clock.MaxClockOffset.Duration == 0 {
		c.Clock.MaxClockOffset.Duration = defaultMaxClockOffset
	}
	if c.Clock.MaxClockOffset.Duration < 0 {
		return moerr.NewBadConfigNoCtx("max-clock-offset must be positive")
	}
	if c.Clock.Backend == "" {
		c.Clock.Backend = localClockBackend
	}
	if _, ok := supportTxnClockBackends[strings.ToUpper(c.Clock.Backend)]; !ok {
		return moerr.NewInternalErrorf(context.Background(), "%s clock backend not support", c.Clock.Backend)
	}
	if err := c.validateAuthenticationClockBudget(); err != nil {
		return err
	}
	// file service
	c.setFileserviceDefaultValues()

	// limit
	if c.Limit.Memory == 0 {
		c.Limit.Memory = tomlutil.ByteSize(defaultMemoryLimit)
	}

	// log
	if c.Log.StacktraceLevel == "" {
		c.Log.StacktraceLevel = zap.PanicLevel.String()
	}

	return nil
}

func (c *Config) setDefaultValue() error {
	// data dir
	if c.DataDir == "" {
		c.DataDir = "./mo-data"
	}

	// clock
	if c.Clock.MaxClockOffset.Duration == 0 {
		c.Clock.MaxClockOffset.Duration = defaultMaxClockOffset
	}
	if c.Clock.MaxClockOffset.Duration < 0 {
		return moerr.NewBadConfigNoCtx("max-clock-offset must be positive")
	}
	if c.Clock.Backend == "" {
		c.Clock.Backend = localClockBackend
	}
	if _, ok := supportTxnClockBackends[strings.ToUpper(c.Clock.Backend)]; !ok {
		return moerr.NewInternalErrorf(context.Background(), "%s clock backend not support", c.Clock.Backend)
	}
	// file service
	c.setFileserviceDefaultValues()

	// limit
	if c.Limit.Memory == 0 {
		c.Limit.Memory = tomlutil.ByteSize(defaultMemoryLimit)
	}

	// log
	if c.Log.StacktraceLevel == "" {
		c.Log.StacktraceLevel = zap.PanicLevel.String()
	}
	c.Log = logutil.GetDefaultConfig()

	// HAKeeperClient has been set in NewConfig

	// tn
	if c.TN_please_use_getTNServiceConfig != nil {
		c.TN_please_use_getTNServiceConfig.SetDefaultValue()
	}
	if c.TNCompatible != nil {
		c.TNCompatible.SetDefaultValue()
	}

	// LogService has been set in NewConfig

	// cn
	c.CN.SetDefaultValue()
	if err := c.validateAuthenticationClockBudget(); err != nil {
		return err
	}

	//no default proxy config

	// Observability has been set in NewConfig

	// meta cache
	c.initMetaCache()

	return nil
}

func (c *Config) validateAuthenticationClockBudget() error {
	if !strings.EqualFold(c.ServiceType, metadata.ServiceType_CN.String()) {
		return nil
	}
	c.CN.Frontend.SetDefaultValues()
	// skipCheckUser bypasses catalog authentication, so no authentication
	// freshness fence can consume the connection deadline. General clock
	// validation above remains mandatory for every service mode.
	if c.CN.Frontend.SkipCheckUser {
		return nil
	}
	return config.ValidateAuthenticationFreshnessBudget(
		c.Clock.MaxClockOffset.Duration,
		c.CN.Frontend.ConnectTimeout.Duration,
	)
}

func (c *Config) initMetaCache() {
	if c.MetaCache.MemoryCapacity > 0 {
		objectio.InitMetaCache(int64(c.MetaCache.MemoryCapacity))
	}
}

func (c *Config) defaultFileServiceDataDir(name string) string {
	return filepath.Join(c.DataDir, strings.ToLower(name))
}

type fileServiceCreator func(
	context.Context,
	fileservice.Config,
	[]*perfcounter.CounterSet,
) (fileservice.FileService, error)

func (c *Config) createFileService(
	ctx context.Context,
	serviceType metadata.ServiceType,
	nodeUUID string,
) (*fileservice.FileServices, error) {
	return c.createFileServiceWithCreator(
		ctx,
		serviceType,
		nodeUUID,
		fileservice.NewFileService,
	)
}

func (c *Config) createFileServiceWithCreator(
	ctx context.Context,
	serviceType metadata.ServiceType,
	nodeUUID string,
	creator fileServiceCreator,
) (*fileservice.FileServices, error) {

	// set distributed cache callbacks
	for i := range c.FileServices {
		c.FileServices[i].Cache.SetRemoteCacheCallback()
	}

	services := make([]fileservice.FileService, 0, len(c.FileServices))
	counterSets := make([]*perfcounter.CounterSet, 0, len(c.FileServices))
	counterSetNames := make([]string, 0, len(c.FileServices)*2)
	completed := false
	defer func() {
		if completed {
			return
		}
		for _, service := range services {
			service.Close(context.Background())
		}
		for _, name := range counterSetNames {
			perfcounter.Named.Delete(name)
		}
	}()

	metricScope := fileservice.ServiceMetricScope(serviceType.String(), nodeUUID)
	for _, config := range c.FileServices {
		config.Cache.MetricScope = metricScope
		config.Cache.IndexFileCacheEnabled = serviceType == metadata.ServiceType_CN &&
			strings.EqualFold(config.Name, defines.SharedFileServiceName)
		counterSet := new(perfcounter.CounterSet)
		service, err := creator(
			ctx,
			config,
			[]*perfcounter.CounterSet{
				counterSet,
			},
		)
		if err != nil {
			return nil, err
		}
		services = append(services, service)
		counterSets = append(counterSets, counterSet)
	}

	// create FileServices
	fs, err := fileservice.NewFileServices(
		"",
		services...,
	)
	if err != nil {
		return nil, err
	}

	// ensure local exists
	_, err = fileservice.Get[fileservice.FileService](fs, defines.LocalFileServiceName)
	if err != nil {
		return nil, err
	}

	// ensure shared exists
	_, err = fileservice.Get[fileservice.FileService](fs, defines.SharedFileServiceName)
	if err != nil {
		return nil, err
	}

	// ensure etl exists and is ETL
	if !c.Observability.DisableMetric || !c.Observability.DisableTrace {
		_, err = fileservice.Get[fileservice.ETLFileService](fs, defines.ETLFileServiceName)
		if err != nil {
			return nil, moerr.ConvertPanicError(context.Background(), err)
		}
	}

	// ensure tmp exists and is TMP
	_, err = fileservice.Get[fileservice.FileService](fs, defines.TmpFileServiceName)
	if err != nil {
		return nil, err
	}

	for i, service := range services {
		counterSet := counterSets[i]
		counterSetName := perfcounter.NameForFileService(
			serviceType.String(),
			nodeUUID,
			service.Name(),
		)
		perfcounter.Named.Store(counterSetName, counterSet)
		counterSetNames = append(counterSetNames, counterSetName)

		if service.Name() == defines.SharedFileServiceName {
			nodeCounterSetName := perfcounter.NameForNode(serviceType.String(), nodeUUID)
			perfcounter.Named.Store(nodeCounterSetName, counterSet)
			counterSetNames = append(counterSetNames, nodeCounterSetName)
		}
	}

	completed = true
	return fs, nil
}

// initHAKeeperSecurity makes the HAKeeper and log service clients of the service
// use its certificate files.
func (c *Config) initHAKeeperSecurity(st metadata.ServiceType) error {
	var security *morpc.Security
	var err error
	switch st {
	case metadata.ServiceType_CN:
		security, err = morpc.NewCNSecurity(c.CN.Security, func(string) bool { return false })
	case metadata.ServiceType_TN:
		security, err = morpc.NewTNSecurity(c.getTNServiceConfig().Security)
	case metadata.ServiceType_LOG:
		security, err = morpc.NewLogSecurity(c.LogService.Security)
	case metadata.ServiceType_PROXY:
		security, err = morpc.NewProxySecurity(c.ProxyConfig.Security)
	}
	if err != nil {
		return err
	}
	c.HAKeeperClient.BackendOptions = security.ForLog().BackendOptions()
	return nil
}

func (c *Config) getLogServiceConfig() logservice.Config {
	cfg := c.LogService
	logutil.Info("logservice.get.config", zap.Any("hakeeper.client", c.HAKeeperClient))
	cfg.HAKeeperClientConfig = c.HAKeeperClient
	cfg.DataDir = filepath.Join(c.DataDir, "logservice-data", cfg.UUID)
	var hostname string
	var err error
	hostname = cfg.ExplicitHostname
	if len(hostname) == 0 {
		// Should sync directory structure with dragonboat.
		hostname, err = os.Hostname()
		if err != nil {
			panic(fmt.Sprintf("cannot get hostname: %s", err))
		}
	}
	cfg.SnapshotExportDir = filepath.Join(cfg.DataDir, hostname,
		fmt.Sprintf("%020d", cfg.DeploymentID), "exported-snapshot")
	return cfg
}

func (c *Config) getTNServiceConfig() tnservice.Config {
	if c.TN_please_use_getTNServiceConfig == nil && c.TNCompatible != nil {
		c.TN_please_use_getTNServiceConfig = c.TNCompatible
	}
	var cfg tnservice.Config
	if c.TN_please_use_getTNServiceConfig != nil {
		cfg = *c.TN_please_use_getTNServiceConfig
	}
	cfg.HAKeeper.ClientConfig = c.HAKeeperClient
	cfg.DataDir = filepath.Join(c.DataDir, "dn-data", cfg.UUID)
	return cfg
}

func (c *Config) getCNServiceConfig() cnservice.Config {
	cfg := c.CN
	cfg.HAKeeper.ClientConfig = c.HAKeeperClient
	cfg.Frontend.SetLogAndVersion(&c.Log, version.Version)
	return cfg
}

func (c *Config) getProxyConfig() proxy.Config {
	cfg := c.ProxyConfig
	cfg.HAKeeper.ClientConfig = c.HAKeeperClient
	return cfg
}

func (c *Config) getObservabilityConfig() config.ObservabilityParameters {
	c.Observability.SetDefaultValues(version.Version)
	return c.Observability
}

func (c *Config) hashNodeID() uint16 {
	st, err := c.getServiceType()
	if err != nil {
		panic(err)
	}

	uuid := ""
	switch st {
	case metadata.ServiceType_CN:
		uuid = c.CN.UUID
	case metadata.ServiceType_TN:
		uuid = c.getTNServiceConfig().UUID
	case metadata.ServiceType_LOG:
		uuid = c.LogService.UUID
	}
	if uuid == "" {
		return 0
	}

	h := fnv.New32()
	if _, err := h.Write([]byte(uuid)); err != nil {
		panic(err)
	}
	v := h.Sum32()
	return uint16(v % math.MaxUint16)
}

func (c *Config) getServiceType() (metadata.ServiceType, error) {
	if c.ServiceType == "DN" { // for old config files compatibility
		c.ServiceType = metadata.ServiceType_TN.String()
	}
	if v, ok := supportServiceTypes[strings.ToUpper(c.ServiceType)]; ok {
		return v, nil
	}
	return metadata.ServiceType(0), moerr.NewInternalErrorf(context.Background(), "service type %s not support", c.ServiceType)
}

func (c *Config) mustGetServiceType() metadata.ServiceType {
	v, err := c.getServiceType()
	if err != nil {
		panic(err)
	}
	return v
}

func (c *Config) mustGetServiceUUID() string {
	switch c.mustGetServiceType() {
	case metadata.ServiceType_CN:
		return c.CN.UUID
	case metadata.ServiceType_TN:
		return c.getTNServiceConfig().UUID
	case metadata.ServiceType_LOG:
		return c.LogService.UUID
	case metadata.ServiceType_PROXY:
		return c.ProxyConfig.UUID
	case metadata.ServiceType_PYTHON_UDF:
		return c.PythonUdfWorkerConfig.UUID
	}
	panic("impossible")
}

// dumpCommonConfig gets the common config items except cn,tn,log,proxy
func dumpCommonConfig(cfg Config) (map[string]*logservicepb.ConfigItem, error) {
	defCfg := *NewConfig()
	err := defCfg.setDefaultValue()
	if err != nil {
		return nil, err
	}
	ret, err := util.DumpConfig(cfg, defCfg)
	if err != nil {
		return nil, err
	}

	//specific config items should be remoted
	filters := []string{
		"config.tn_please_use_gettnserviceconfig",
		"config.tncompatible",
		"config.logservice",
		"config.cn",
		"config.proxyconfig",
	}

	//denote the common for cn,tn,log or proxy
	prefix := "common"

	newMap := make(map[string]*logservicepb.ConfigItem)
	for s, item := range ret {
		needDrop := false
		for _, filter := range filters {
			if strings.HasPrefix(strings.ToLower(s), strings.ToLower(filter)) {
				needDrop = true
				break
			}
		}
		if needDrop {
			continue
		}

		s = prefix + s
		item.Name = s
		newMap[s] = item
	}

	return newMap, err
}

func (c *Config) setFileserviceDefaultValues() {

	for i := 0; i < len(c.FileServices); i++ {
		config := &c.FileServices[i]

		// rename 's3' to 'shared'
		oldName := config.Name
		if strings.EqualFold(config.Name, "s3") {
			config.Name = defines.SharedFileServiceName
		}

		// set default data dir
		if config.DataDir == "" {
			// compatibility check
			// if 's3' was renamed to 'shared' but 's3' is not empty, use it
			oldDir := c.defaultFileServiceDataDir(oldName)
			_, err := os.Stat(oldDir)
			if err == nil {
				config.DataDir = oldDir
			} else {
				config.DataDir = c.defaultFileServiceDataDir(config.Name)
			}
		}

	}

	// default LOCAL fs
	ok := false
	for _, config := range c.FileServices {
		if strings.EqualFold(config.Name, defines.LocalFileServiceName) {
			ok = true
			break
		}
	}
	// default to local disk
	if !ok {
		c.FileServices = append(c.FileServices, fileservice.Config{
			Name:    defines.LocalFileServiceName,
			Backend: "DISK",
			DataDir: c.defaultFileServiceDataDir(defines.LocalFileServiceName),
		})
	}

	// default SHARED fs
	ok = false
	for _, config := range c.FileServices {
		if strings.EqualFold(config.Name, defines.SharedFileServiceName) {
			ok = true
			break
		}
	}
	// default to local disk
	if !ok {
		c.FileServices = append(c.FileServices, fileservice.Config{
			Name:    defines.SharedFileServiceName,
			Backend: "DISK",
			DataDir: c.defaultFileServiceDataDir(defines.SharedFileServiceName),
		})
	}

	// default ETL fs
	ok = false
	for _, config := range c.FileServices {
		if strings.EqualFold(config.Name, defines.ETLFileServiceName) {
			ok = true
			break
		}
	}
	// default to local disk
	if !ok {
		c.FileServices = append(c.FileServices, fileservice.Config{
			Name:    defines.ETLFileServiceName,
			Backend: "DISK-ETL", // must be ETL
			DataDir: c.defaultFileServiceDataDir(defines.ETLFileServiceName),
		})
	}
	// default TMP fs
	ok = false
	for _, config := range c.FileServices {
		if strings.EqualFold(config.Name, defines.TmpFileServiceName) {
			ok = true
			break
		}
	}
	// default to local disk
	if !ok {
		c.FileServices = append(c.FileServices, fileservice.Config{
			Name:    defines.TmpFileServiceName,
			Backend: "DISK-TMP",
			DataDir: c.defaultFileServiceDataDir(defines.TmpFileServiceName),
		})
	}

	for i := 0; i < len(c.FileServices); i++ {
		config := &c.FileServices[i]

		// cache configs
		switch config.Name {

		case defines.LocalFileServiceName:
			// memory
			if config.Cache.MemoryCapacity == nil {
				capacity := tomlutil.ByteSize(512 * (1 << 20))
				config.Cache.MemoryCapacity = &capacity
			}
			// no disk

		case defines.SharedFileServiceName:
			// memory
			if config.Cache.MemoryCapacity == nil {
				capacity := tomlutil.ByteSize(512 * (1 << 20))
				config.Cache.MemoryCapacity = &capacity
			}
			// disk
			if config.Cache.DiskPath == nil {
				path := config.DataDir + "-cache"
				config.Cache.DiskPath = &path
			}
			if config.Cache.DiskCapacity == nil {
				capacity := tomlutil.ByteSize(8 * (1 << 30))
				config.Cache.DiskCapacity = &capacity
			}

		case defines.ETLFileServiceName, defines.TmpFileServiceName:
			// no caches

		}

	}

}
