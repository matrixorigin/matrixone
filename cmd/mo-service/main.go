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
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"strings"
	"sync"
	"syscall"
	_ "time/tzdata"

	"github.com/google/uuid"
	"go.uber.org/automaxprocs/maxprocs"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/datasync"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/gossip"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/proxy"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/udf/pythonservice"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	"github.com/matrixorigin/matrixone/pkg/util/export"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/profile"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

var (
	configFile        = flag.String("cfg", "", "toml configuration used to start mo-service")
	launchFile        = flag.String("launch", "", "toml configuration used to launch mo cluster")
	versionFlag       = flag.Bool("version", false, "print version information")
	daemon            = flag.Bool("daemon", false, "run mo-service in daemon mode")
	withProxy         = flag.Bool("with-proxy", false, "run mo-service with proxy module started")
	maxProcessor      = flag.Int("max-processor", 0, "set max processor for go runtime")
	globalEtlFS       fileservice.FileService
	globalServiceType string
	globalNodeId      string
)

func init() {
	maxprocs.Set(maxprocs.Logger(func(string, ...interface{}) {}))
}

func main() {
	if *maxProcessor > 0 {
		system.SetGoMaxProcs(*maxProcessor)
	}

	flag.Parse()
	maybePrintVersion()
	maybeRunInDaemonMode()

	uuid.EnableRandPool()

	if *cpuProfilePathFlag != "" {
		stop := startCPUProfile()
		defer stop()
	}
	if *allocsProfilePathFlag != "" {
		defer writeAllocsProfile()
	}
	if *heapProfilePathFlag != "" {
		defer writeHeapProfile()
	}
	// Enable block profiling if requested
	// SetBlockProfileRate(n) records blocking events that last at least n nanoseconds.
	// Recommended values:
	//   - Production: 100-1000 (only record blocking events >= 100ns-1us)
	//   - Debugging: 1 (record all blocking events)
	if *blockProfileRate > 0 {
		goruntime.SetBlockProfileRate(*blockProfileRate)
		logutil.Infof("Block profiling enabled with rate: %d", *blockProfileRate)
	}
	// Enable mutex profiling if requested
	// SetMutexProfileFraction(n) samples 1 in every n mutex contention events.
	// Recommended values:
	//   - Production: 100-1000 (sample 1 in 100-1000 contention events)
	//   - Debugging: 1 (sample all contention events)
	if *mutexProfileFraction > 0 {
		goruntime.SetMutexProfileFraction(*mutexProfileFraction)
		logutil.Infof("Mutex profiling enabled with fraction: %d", *mutexProfileFraction)
	}
	if *httpListenAddr != "" {
		frontend.SetDebugHTTPAddr(*httpListenAddr)
		go func() {
			http.ListenAndServe(*httpListenAddr, nil)
		}()
	}

	ctx := context.Background()

	stopper := stopper.NewStopper("main", stopper.WithLogger(logutil.GetGlobalLogger()))
	if *launchFile != "" {
		if err := startCluster(ctx, stopper); err != nil {
			panic(err)
		}
	} else if *configFile != "" {
		cfg := NewConfig()
		if err := parseConfigFromFile(*configFile, cfg); err != nil {
			panic(fmt.Sprintf("failed to parse config from %s, error: %s", *configFile, err.Error()))
		}
		if err := startService(ctx, cfg, stopper); err != nil {
			panic(err)
		}
	} else {
		panic(errors.New("no configuration specified"))
	}

	waitSignalToStop(stopper)
	logutil.GetGlobalLogger().Info("Shutdown complete")
}

func waitSignalToStop(stopper *stopper.Stopper) {
	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGTERM, syscall.SIGINT)

	go saveProfilesLoop(sigchan)

	detail := "Starting shutdown..."
	sig := <-sigchan
	detail += "signal: " + sig.String()
	//dump heap profile before stopping services
	heapProfilePath := saveProfile(profile.HEAP)
	detail += ". heap profile: " + heapProfilePath
	//dump goroutine before stopping services
	routineProfilePath := saveProfile(profile.GOROUTINE)
	detail += " routine profile: " + routineProfilePath
	//dump block profile before stopping services if enabled
	if *blockProfileRate > 0 {
		blockProfilePath := saveProfile(profile.BLOCK)
		detail += " block profile: " + blockProfilePath
	}
	//dump mutex profile before stopping services if enabled
	if *mutexProfileFraction > 0 {
		mutexProfilePath := saveProfile(profile.MUTEX)
		detail += " mutex profile: " + mutexProfilePath
	}

	stopAllDynamicCNServices()

	logutil.GetGlobalLogger().Info(detail)
	stopper.Stop()
	if cnProxy != nil {
		if err := cnProxy.Stop(); err != nil {
			logutil.GetGlobalLogger().Error("shutdown cn proxy failed", zap.Error(err))
		}
	}
}

func startService(
	ctx context.Context,
	cfg *Config,
	stopper *stopper.Stopper,
) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if err := cfg.resolveGossipSeedAddresses(); err != nil {
		return err
	}
	st, err := cfg.getServiceType()
	if err != nil {
		return err
	}

	setupServiceRuntime(cfg, stopper)

	malloc.SetDefaultConfig(cfg.Malloc)
	if cfg.Malloc.MpoolProfiling != nil && *cfg.Malloc.MpoolProfiling {
		mpool.EnableProfiling()
	}

	setupStatusServer(runtime.ServiceRuntime(cfg.mustGetServiceUUID()))

	goroutine.StartLeakCheck(stopper, cfg.Goroutine)

	var gossipNode *gossip.Node
	if st == metadata.ServiceType_CN {
		gossipNode, err = gossip.NewNode(ctx, cfg.CN.UUID)
		if err != nil {
			return err
		}
		for i := range cfg.FileServices {
			cfg.FileServices[i].Cache.KeyRouterFactory = gossipNode.DistKeyCacheGetter()
			cfg.FileServices[i].Cache.QueryClient, err = qclient.NewQueryClient(
				cfg.CN.UUID, cfg.FileServices[i].Cache.RPC,
			)
			if err != nil {
				return err
			}
		}
	}

	fs, err := cfg.createFileService(ctx, st, cfg.mustGetServiceUUID())
	if err != nil {
		return err
	}

	etlFS, err := fileservice.Get[fileservice.FileService](fs, defines.ETLFileServiceName)
	if err != nil {
		return err
	}
	if err = initTraceMetric(ctx, st, cfg, stopper, etlFS, cfg.mustGetServiceUUID()); err != nil {
		return err
	}

	if err := clearSpillFiles(ctx, fs); err != nil {
		return err
	}

	if globalEtlFS == nil {
		globalEtlFS = etlFS
		globalServiceType = st.String()
		globalNodeId = cfg.mustGetServiceUUID()
	}

	switch st {
	case metadata.ServiceType_CN:
		return startCNService(cfg, stopper, fs, gossipNode)
	case metadata.ServiceType_TN:
		return startTNService(cfg, stopper, fs)
	case metadata.ServiceType_LOG:
		return startLogService(cfg, stopper, fs)
	case metadata.ServiceType_PROXY:
		return startProxyService(cfg, stopper)
	case metadata.ServiceType_PYTHON_UDF:
		return startPythonUdfService(cfg, stopper)
	default:
		panic("unknown service type")
	}
}

// The launcher registers all local services before it starts handling stop
// signals. Services in one role can drain concurrently, including on -launch.
var services serviceTasks

type serviceTasks struct {
	cn, tn, other sync.WaitGroup
}

func (s *serviceTasks) wait() {
	s.cn.Wait()
	s.tn.Wait()
	s.other.Wait()
}

func (s *serviceTasks) run(
	st *stopper.Stopper, role metadata.ServiceType, start func(context.Context) func() error,
) error {
	group := &s.other
	switch role {
	case metadata.ServiceType_CN:
		group = &s.cn
	case metadata.ServiceType_TN:
		group = &s.tn
	}

	name := strings.ReplaceAll(strings.ToLower(role.String()), "_", "-") + "-service"
	group.Add(1)
	err := st.RunNamedTask(name, func(ctx context.Context) {
		defer group.Done()
		closeService := start(ctx)
		<-ctx.Done()
		// CN cleanup can still issue transactions and subscribe to logtail.
		// TN must finish flushing WAL before its LogService closes. A
		// launcher may also have CNs using a remote TN and local HAKeeper.
		if role == metadata.ServiceType_TN || role == metadata.ServiceType_LOG {
			s.cn.Wait()
		}
		if role == metadata.ServiceType_LOG {
			s.tn.Wait()
		}
		if err := closeService(); err != nil {
			logutil.GetGlobalLogger().Error("failed to close "+name, zap.Error(err))
		}
	})
	if err != nil {
		group.Done()
	}
	return err
}

func startCNService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
	gossipNode *gossip.Node,
) error {
	// start up system module to do some calculation.
	system.Run(stopper)

	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitAnyShardReady); err != nil {
		return err
	}
	return services.run(stopper, metadata.ServiceType_CN, func(ctx context.Context) func() error {
		cfg.initMetaCache()
		c := cfg.getCNServiceConfig()
		commonConfigKVMap, _ := dumpCommonConfig(*cfg)
		s, err := cnservice.NewService(
			&c,
			ctx,
			fileService,
			gossipNode,
			cnservice.WithLogger(logutil.GetGlobalLogger().Named("cn-service").With(zap.String("uuid", cfg.CN.UUID))),
			cnservice.WithMessageHandle(compile.CnServerMessageHandler),
			cnservice.WithConfigData(commonConfigKVMap),
			cnservice.WithTxnTraceData(filepath.Join(cfg.DataDir, c.Txn.Trace.Dir)),
		)
		if err != nil {
			panic(err)
		}
		if err := s.Start(); err != nil {
			panic(err)
		}
		return func() error {
			for _, fs := range cfg.FileServices {
				if fs.Cache.QueryClient != nil {
					_ = fs.Cache.QueryClient.Close()
				}
			}
			return s.Close()
		}
	})
}

func startTNService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	return services.run(stopper, metadata.ServiceType_TN, func(ctx context.Context) func() error {
		cfg.initMetaCache()
		c := cfg.getTNServiceConfig()
		//notify the tn service it is in the standalone cluster
		c.InStandalone = cfg.IsStandalone
		commonConfigKVMap, _ := dumpCommonConfig(*cfg)
		s, err := tnservice.NewService(
			&c,
			mustGetRuntime(cfg),
			fileService,
			tnservice.WithConfigData(commonConfigKVMap))
		if err != nil {
			panic(err)
		}
		if err := s.Start(); err != nil {
			panic(err)
		}
		return s.Close
	})
}

func startLogService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
) error {
	lscfg := cfg.getLogServiceConfig()
	commonConfigKVMap, _ := dumpCommonConfig(*cfg)
	rt := runtime.ServiceRuntime(lscfg.UUID)
	options := []logservice.Option{
		logservice.WithRuntime(rt),
		logservice.WithConfigData(commonConfigKVMap),
	}
	if lscfg.BootstrapConfig.StandbyEnabled {
		ds, err := datasync.NewDataSync(
			lscfg.UUID,
			stopper,
			rt,
			lscfg.HAKeeperClientConfig,
			fileService,
		)
		if err != nil {
			panic(err)
		}
		options = append(options, logservice.WithDataSync(ds))
	}
	s, err := logservice.NewService(
		lscfg,
		fileService,
		nil,
		options...,
	)
	if err != nil {
		panic(err)
	}
	if err := s.Start(); err != nil {
		panic(err)
	}
	return services.run(stopper, metadata.ServiceType_LOG, func(ctx context.Context) func() error {
		if cfg.LogService.BootstrapConfig.BootstrapCluster {
			logutil.Infof("bootstrapping hakeeper...")
			if err := s.BootstrapHAKeeper(ctx, cfg.LogService); err != nil {
				panic(err)
			}
		}
		return s.Close
	})
}

// startProxyService starts the proxy service.
func startProxyService(cfg *Config, stopper *stopper.Stopper) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	return services.run(stopper, metadata.ServiceType_PROXY, func(ctx context.Context) func() error {
		s, err := proxy.NewServer(
			ctx,
			cfg.getProxyConfig(),
			proxy.WithRuntime(runtime.ServiceRuntime(cfg.getProxyConfig().UUID)),
		)
		if err != nil {
			panic(err)
		}
		if err := s.Start(); err != nil {
			panic(err)
		}
		return s.Close
	})
}

// startPythonUdfService starts the python udf service.
func startPythonUdfService(cfg *Config, stopper *stopper.Stopper) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	return services.run(stopper, metadata.ServiceType_PYTHON_UDF, func(ctx context.Context) func() error {
		s, err := pythonservice.NewService(cfg.PythonUdfServerConfig)
		if err != nil {
			panic(err)
		}
		if err := s.Start(); err != nil {
			panic(err)
		}
		return s.Close
	})
}

func initTraceMetric(ctx context.Context, st metadata.ServiceType, cfg *Config, stopper *stopper.Stopper, fs fileservice.FileService, UUID string) error {
	var writerFactory table.WriterFactory
	var err error
	var initWG sync.WaitGroup
	SV := cfg.getObservabilityConfig()

	nodeRole := st.String()
	if *launchFile != "" {
		nodeRole = mometric.LaunchMode
	}

	selector := clusterservice.NewSelector().SelectByLabel(SV.LabelSelector, clusterservice.Contain)
	mustGetRuntime(cfg).SetGlobalVariables(runtime.BackgroundCNSelector, selector)
	mustGetRuntime(cfg).SetGlobalVariables(motrace.MaxStatementSize, int(cfg.getCNServiceConfig().Frontend.LengthOfQueryPrinted))
	mustGetRuntime(cfg).SetGlobalVariables(mometric.MOMetricResetTaskLabel, SV.ResetTaskLabel)
	mustGetRuntime(cfg).SetGlobalVariables(mometric.MOMetricTaskLabel, SV.TaskLabel)

	if !SV.DisableTrace || !SV.DisableMetric {
		writerFactory = export.GetWriterFactory(fs, UUID, nodeRole, !SV.DisableSqlWriter)
		initWG.Add(1)
		collector := export.NewMOCollector(ctx, cfg.mustGetServiceUUID(), export.WithOBCollectorConfig(&SV.OBCollectorConfig))
		stopper.RunNamedTask("trace", func(ctx context.Context) {
			err, act := motrace.InitWithConfig(ctx,
				&SV,
				motrace.WithService(cfg.mustGetServiceUUID()),
				motrace.WithNode(UUID, nodeRole),
				motrace.WithBatchProcessor(collector),
				motrace.WithFSWriterFactory(writerFactory),
				motrace.WithSQLExecutor(nil),
			)
			initWG.Done()
			if err != nil {
				panic(err)
			}
			if !act {
				return
			}
			<-ctx.Done()
			logutil.Info("motrace receive shutdown signal, wait other services shutdown complete.")
			services.wait()
			// flush trace/log/error framework
			if err = motrace.Shutdown(ctx); err != nil {
				logutil.Warn("Shutdown trace", logutil.ErrorField(err), logutil.NoReportFiled())
			}
			logutil.Info("Shutdown motrace complete.")
		})
		initWG.Wait()
	}
	if !SV.DisableMetric || SV.EnableMetricToProm {
		stopper.RunNamedTask("metric", func(ctx context.Context) {
			if act := mometric.InitMetric(ctx, nil, &SV, UUID, nodeRole,
				mometric.WithWriterFactory(writerFactory),
				mometric.WithFrontendServerStarted(frontend.MoServerIsStarted),
			); !act {
				return
			}
			<-ctx.Done()
			mometric.StopMetricSync()
			logutil.Info("Shutdown mometric complete.")
		})
	}
	if err = export.InitMerge(ctx, &SV); err != nil {
		return err
	}
	return nil
}

func maybeRunInDaemonMode() {
	if _, isChild := os.LookupEnv("daemon"); *daemon && !isChild {
		childENV := []string{"daemon=true"}
		pwd, err := os.Getwd()
		if err != nil {
			panic(err)
		}
		cpid, err := syscall.ForkExec(os.Args[0], os.Args, &syscall.ProcAttr{
			Dir: pwd,
			Env: append(os.Environ(), childENV...),
			Sys: &syscall.SysProcAttr{
				Setsid: true,
			},
			Files: []uintptr{0, 1, 2}, // print message to the same pty
		})
		if err != nil {
			panic(err)
		}
		logutil.Infof("mo-service is running in daemon mode, child process is %d", cpid)
		os.Exit(0)
	}
}

func clearSpillFiles(ctx context.Context, fs fileservice.FileService) error {
	localFS, err := fileservice.Get[fileservice.FileService](fs, defines.LocalFileServiceName)
	if err != nil {
		return err
	}
	spillFS := fileservice.SubPath(localFS, defines.SpillFileServiceName)
	for entry := range spillFS.List(ctx, "/") {
		_ = spillFS.Delete(ctx, entry.Name)
	}
	return nil
}
