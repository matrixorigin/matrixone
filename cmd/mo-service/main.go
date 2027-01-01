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
	goruntime "runtime"
	"sync"
	"syscall"
	"time"
	_ "time/tzdata"

	"github.com/google/uuid"
	"go.uber.org/automaxprocs/maxprocs"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/bootstrap"
	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/cnservice"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/morpc"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/common/xcall"
	"github.com/matrixorigin/matrixone/pkg/datasync"
	"github.com/matrixorigin/matrixone/pkg/defines"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/gossip"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
	"github.com/matrixorigin/matrixone/pkg/proxy"
	qclient "github.com/matrixorigin/matrixone/pkg/queryservice/client"
	"github.com/matrixorigin/matrixone/pkg/sql/compile"
	"github.com/matrixorigin/matrixone/pkg/tnservice"
	"github.com/matrixorigin/matrixone/pkg/udf/python"
	"github.com/matrixorigin/matrixone/pkg/util/debug/goroutine"
	"github.com/matrixorigin/matrixone/pkg/util/export"
	"github.com/matrixorigin/matrixone/pkg/util/export/table"
	"github.com/matrixorigin/matrixone/pkg/util/metric/mometric"
	"github.com/matrixorigin/matrixone/pkg/util/trace/impl/motrace"
)

var (
	configFile           = flag.String("cfg", "", "toml configuration used to start mo-service")
	launchFile           = flag.String("launch", "", "toml configuration used to launch mo cluster")
	catalogDecisionsFile = flag.String("catalog-upgrade-decisions", "", "publish a catalog snapshot decision file using the CN -cfg; stop all CNs first")
	versionFlag          = flag.Bool("version", false, "print version information")
	daemon               = flag.Bool("daemon", false, "run mo-service in daemon mode")
	withProxy            = flag.Bool("with-proxy", false, "run mo-service with proxy module started")
	maxProcessor         = flag.Int("max-processor", 0, "set max processor for go runtime")
	globalEtlFS          fileservice.FileService
	globalServiceType    string
	globalNodeId         string
	serviceLifecycle     *serviceSupervisor
)

func init() {
	maxprocs.Set(maxprocs.Logger(func(string, ...interface{}) {}))
}

func main() {
	flag.Parse()
	applyMaxProcessor()
	maybePrintVersion()
	if *catalogDecisionsFile != "" {
		if *configFile == "" || *launchFile != "" {
			fmt.Fprintln(os.Stderr, "catalog-upgrade-decisions requires a CN -cfg and cannot be combined with -launch")
			os.Exit(1)
		}
		if err := publishCatalogUpgradeDecisions(context.Background(), *configFile, *catalogDecisionsFile); err != nil {
			fmt.Fprintln(os.Stderr, "publish catalog upgrade decisions:", err)
			os.Exit(1)
		}
		fmt.Fprintln(os.Stdout, "published catalog upgrade decisions to", bootstrap.SnapshotUpgradeDecisionPath)
		return
	}
	maybeRunInDaemonMode()
	// Connection tracking is optional debug instrumentation. Start it only
	// after command-line handling so image validation with -h does not require
	// netfilter capabilities.
	startConnectionTracking()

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
		go func() {
			http.ListenAndServe(*httpListenAddr, nil)
		}()
	}

	ctx := context.Background()
	shutdownC := make(chan struct{})

	stopper := stopper.NewStopper("main", stopper.WithLogger(logutil.GetGlobalLogger()))
	serviceLifecycle = newServiceSupervisor()
	var startErr error
	if *launchFile != "" {
		startErr = startCluster(ctx, stopper, shutdownC)
	} else if *configFile != "" {
		serviceLifecycle.pythonWorkerRequired = true
		cfg := NewConfig()
		if err := parseConfigFromFile(*configFile, cfg); err != nil {
			startErr = fmt.Errorf("failed to parse config from %s, error: %w", *configFile, err)
		} else {
			startErr = startService(ctx, cfg, stopper, shutdownC)
		}
	} else {
		startErr = errors.New("no configuration specified")
	}
	if startErr != nil {
		cleanupErr := serviceLifecycle.shutdownAfterFatal(context.Background())
		// A failed lifecycle phase deliberately leaves its dependencies alive so
		// the process can fail-stop without racing the in-flight owner.  Fatal
		// cleanup also reaps dynamic CN children after the ordered roles drain.
		// Calling the global stopper here would cancel every role concurrently
		// and undo the dependency ordering that cleanup just established.
		if cleanupErr == nil {
			stopper.Stop()
		}
		panic(errors.Join(startErr, cleanupErr))
	}

	if err := waitSignalToStop(stopper, shutdownC); err != nil {
		panic(err)
	}
	logutil.GetGlobalLogger().Info("Shutdown complete")
}

// applyMaxProcessor applies -max-processor to the Go runtime and to the
// worker budget reported by system.GoMaxProcs. It must run after
// flag.Parse: before parsing, the flag still holds its registered
// default 0 and an explicit command-line value would be silently ignored.
func applyMaxProcessor() {
	if *maxProcessor > 0 {
		system.SetGoMaxProcs(*maxProcessor)
	}
}

func serviceFailureC() <-chan error {
	if serviceLifecycle == nil {
		return nil
	}
	return serviceLifecycle.failureC()
}

func waitSignalToStop(stopper *stopper.Stopper, shutdownC chan struct{}) error {
	sigchan := make(chan os.Signal, 1)
	launchSignalNotify(sigchan, syscall.SIGTERM, syscall.SIGINT)
	defer launchSignalStop(sigchan)

	// Only this loop consumes termination signals. A profiler receiving the
	// sole SIGTERM would leave the CN running until the orchestrator kills it.
	profileCtx, stopProfiles := context.WithCancel(context.Background())
	if interval := *profileInterval; interval != 0 {
		if err := stopper.RunNamedTask("periodic-profiles", func(context.Context) {
			saveProfilesLoop(profileCtx, interval)
		}); err != nil {
			logutil.Warn("failed to start periodic profiles", zap.Error(err))
		}
	}

	detail := "Starting shutdown..."
	fatal := false
	var fatalCause error
	var sig os.Signal
	select {
	case sig = <-sigchan:
		detail += "signal: " + sig.String()
	case <-shutdownC:
		// waiting, give a chance let all log stores and tn stores to get
		// shutdown cmd from ha keeper
		launchSleep(time.Second * 5)
		detail += "ha keeper issues shutdown command"
	case fatalCause = <-serviceFailureC():
		detail += "service task failed"
		fatal = true
	}

	// Cancel independently of stopper.Stop, which only runs after a clean drain.
	stopProfiles()
	// Leave the SIGTERM grace period for service drain and CN reader
	// handoff. Keep interactive diagnostics on Ctrl-C.
	if sig == syscall.SIGINT {
		detail += saveRuntimeProfiles(context.Background())
	}

	logutil.GetGlobalLogger().Info(detail)
	var err error
	if fatal {
		err = serviceLifecycle.shutdownAfterFatal(context.Background())
	} else {
		err = serviceLifecycle.shutdown(context.Background())
	}
	if err == nil {
		// All business roles have already closed in dependency order.  The
		// stopper now only releases observability and other process-level tasks.
		stopper.Stop()
	}
	return errors.Join(fatalCause, err)
}

func startService(
	ctx context.Context,
	cfg *Config,
	stopper *stopper.Stopper,
	shutdownC chan struct{},
) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	if err := cfg.LogService.ResolveGossipSeedAddresses(); err != nil {
		return err
	}
	st, err := cfg.getServiceType()
	if err != nil {
		return err
	}
	if st == metadata.ServiceType_PYTHON_UDF && cfg.legacyPythonUdfServer {
		const migration = "retired [python-udf-server] role; use [python-udf-worker] and explicitly enable the CN Python UDF client to use Arrow Flight"
		if serviceLifecycle != nil && serviceLifecycle.pythonWorkerRequired {
			return errors.New(migration)
		}
		logutil.GetGlobalLogger().Warn("skipping " + migration)
		return nil
	}

	if err := cfg.initHAKeeperSecurity(st); err != nil {
		return err
	}

	setupServiceRuntime(cfg, stopper)

	malloc.SetDefaultConfig(cfg.Malloc)
	xcall.LoadAtStartup(cfg.XCall)
	if st == metadata.ServiceType_CN {
		if err := xcall.ConfigureUDFs(cfg.XCall); err != nil {
			return err
		}
	}
	// Filtered HNSW search runs in the SDK, so an install without it (or with
	// one that lacks the search) is broken: fail here rather than per query.
	if err := xcall.Ready(); err != nil {
		return err
	}

	setupStatusServer(runtime.ServiceRuntime(cfg.mustGetServiceUUID()))

	goroutine.StartLeakCheck(stopper, cfg.Goroutine)

	var gossipNode *gossip.Node
	if st == metadata.ServiceType_CN {
		gossipNode, err = gossip.NewNode(ctx, cfg.CN.UUID)
		if err != nil {
			return err
		}
		// These clients only connect to other CNs.
		security, err := morpc.NewCNSecurity(cfg.CN.Security, func(string) bool { return false })
		if err != nil {
			return err
		}
		for i := range cfg.FileServices {
			security.Apply(&cfg.FileServices[i].Cache.RPC)
			cfg.FileServices[i].Cache.KeyRouterFactory = gossipNode.DistKeyCacheGetter()
			cfg.FileServices[i].Cache.QueryClient, err = qclient.NewQueryClient(
				cfg.CN.UUID, cfg.FileServices[i].Cache.RPC,
			)
			if err != nil {
				return err
			}
		}
	}

	if st == metadata.ServiceType_PROXY {
		return startProxyService(cfg, stopper)
	}

	fs, err := initServiceFileServices(
		ctx,
		st,
		cfg,
		stopper,
		fileservice.NewFileService,
	)
	if err != nil {
		return err
	}

	switch st {
	case metadata.ServiceType_CN:
		return startCNService(cfg, stopper, fs, gossipNode)
	case metadata.ServiceType_TN:
		return startTNService(cfg, stopper, fs)
	case metadata.ServiceType_LOG:
		return startLogService(cfg, stopper, fs, shutdownC)
	case metadata.ServiceType_PYTHON_UDF:
		return startPythonUdfWorker(cfg, stopper)
	default:
		panic("unknown service type")
	}
}

func initServiceFileServices(
	ctx context.Context,
	st metadata.ServiceType,
	cfg *Config,
	stopper *stopper.Stopper,
	creator fileServiceCreator,
) (*fileservice.FileServices, error) {
	nodeUUID := cfg.mustGetServiceUUID()
	fs, err := cfg.createFileServiceWithCreator(
		ctx,
		st,
		nodeUUID,
		creator,
	)
	if err != nil {
		return nil, err
	}
	completed := false
	defer func() {
		if !completed {
			fs.Close(context.Background())
			for _, fsCfg := range cfg.FileServices {
				perfcounter.Named.Delete(perfcounter.NameForFileService(
					st.String(), nodeUUID, fsCfg.Name,
				))
			}
			perfcounter.Named.Delete(perfcounter.NameForNode(st.String(), nodeUUID))
		}
	}()

	etlFS, err := fileservice.Get[fileservice.FileService](fs, defines.ETLFileServiceName)
	if err != nil {
		return nil, err
	}
	if err := clearSpillFiles(ctx, fs); err != nil {
		return nil, err
	}
	if err = initTraceMetric(ctx, st, cfg, stopper, etlFS, nodeUUID); err != nil {
		return nil, err
	}

	if globalEtlFS == nil {
		globalEtlFS = etlFS
		globalServiceType = st.String()
		globalNodeId = nodeUUID
	}
	completed = true
	return fs, nil
}

// serviceWG control motrace/mometric quit as last one.
var serviceWG sync.WaitGroup

func startCNService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
	gossipNode *gossip.Node,
) error {
	c := cfg.getCNServiceConfig()
	// start up system module to do some calculation.
	system.Run(stopper)

	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitAnyShardReady); err != nil {
		return err
	}
	finish := serviceLifecycle.registerTask(serviceRoleCN)
	serviceWG.Add(1)
	var taskDone sync.Once
	finishTask := func(err error) {
		taskDone.Do(func() {
			serviceWG.Done()
			finish(err)
		})
	}
	err := stopper.RunNamedTask("cn-service", func(ctx context.Context) {
		var closeErr error
		var startupErr error
		defer func() {
			finishTask(closeErr)
			serviceLifecycle.notifyFatal(startupErr)
		}()
		roleCtx, cancelRole := serviceLifecycle.roleContext(ctx, serviceRoleCN)
		defer cancelRole()
		cfg.initMetaCache()
		commonConfigKVMap, _ := dumpCommonConfig(*cfg)
		var published cnservice.Service
		s, err := cnservice.NewService(
			&c,
			ctx,
			fileService,
			gossipNode,
			func(owner cnservice.Service) { published = owner },
			cnservice.WithLogger(logutil.GetGlobalLogger().Named("cn-service").With(zap.String("uuid", cfg.CN.UUID))),
			cnservice.WithMessageHandle(compile.CnServerMessageHandler),
			cnservice.WithConfigData(commonConfigKVMap),
		)
		if err != nil {
			startupErr = err
			if published != nil {
				closeErr = published.Close()
			}
			return
		}
		if err := s.StartContext(roleCtx); err != nil {
			closeErr = published.Close()
			if roleCtx.Err() != nil && errors.Is(err, context.Canceled) {
				return
			}
			startupErr = err
			return
		}

		<-roleCtx.Done()
		// Close the cache client which is used in file service.
		for _, fs := range cfg.FileServices {
			if fs.Cache.QueryClient != nil {
				_ = fs.Cache.QueryClient.Close()
			}
		}
		if err := s.Close(); err != nil {
			closeErr = err
			logutil.GetGlobalLogger().Error("failed to close cn service", zap.Error(err))
		}
	})
	if err != nil {
		finishTask(err)
	}
	return err
}

func startTNService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	finish := serviceLifecycle.registerTask(serviceRoleTN)
	serviceWG.Add(1)
	var taskDone sync.Once
	finishTask := func(err error) {
		taskDone.Do(func() {
			serviceWG.Done()
			finish(err)
		})
	}
	err := stopper.RunNamedTask("tn-service", func(ctx context.Context) {
		var closeErr error
		var owner tnservice.Service
		completed := false
		defer func() {
			if !completed && closeErr == nil {
				closeErr = moerr.NewInvalidStateNoCtx("TN startup task interrupted")
			}
			if owner != nil {
				err := owner.Close()
				closeErr = errors.Join(closeErr, err)
			}
			finishTask(closeErr)
			serviceLifecycle.notifyFatal(closeErr)
		}()
		roleCtx, cancelRole := serviceLifecycle.roleContext(ctx, serviceRoleTN)
		defer cancelRole()
		cfg.initMetaCache()
		c := cfg.getTNServiceConfig()
		//notify the tn service it is in the standalone cluster
		c.InStandalone = cfg.IsStandalone
		commonConfigKVMap, _ := dumpCommonConfig(*cfg)
		s, err := tnservice.NewService(
			&c,
			mustGetRuntime(cfg),
			fileService,
			func(value tnservice.Service) {
				owner = value
			},
			tnservice.WithConfigData(commonConfigKVMap))
		if err != nil {
			closeErr = err
			return
		}
		if err := s.Start(); err != nil {
			closeErr = err
			return
		}

		<-roleCtx.Done()
		completed = true
	})
	if err != nil {
		finishTask(err)
	}
	return err
}

func startLogService(
	cfg *Config,
	stopper *stopper.Stopper,
	fileService fileservice.FileService,
	shutdownC chan struct{},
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
		shutdownC,
		options...,
	)
	if err != nil {
		panic(err)
	}
	finish := serviceLifecycle.registerTask(serviceRoleLog)
	serviceWG.Add(1)
	var taskDone sync.Once
	finishTask := func(err error) {
		taskDone.Do(func() {
			serviceWG.Done()
			finish(err)
		})
	}
	if err := s.Start(); err != nil {
		closeErr := s.Close()
		finishTask(errors.Join(err, closeErr))
		return errors.Join(err, closeErr)
	}
	err = stopper.RunNamedTask("log-service", func(ctx context.Context) {
		var closeErr error
		defer func() { finishTask(closeErr) }()
		roleCtx, cancelRole := serviceLifecycle.roleContext(ctx, serviceRoleLog)
		defer cancelRole()
		if cfg.LogService.BootstrapConfig.BootstrapCluster {
			logutil.Infof("bootstrapping hakeeper...")
			if err := s.BootstrapHAKeeper(roleCtx, cfg.LogService); err != nil {
				panic(err)
			}
		}

		<-roleCtx.Done()
		if err := s.Close(); err != nil {
			closeErr = err
			logutil.GetGlobalLogger().Error("failed to close log service", zap.Error(err))
		}
	})
	if err != nil {
		finishTask(err)
	}
	return err
}

type proxyServerLifecycle interface {
	Start() error
	Close() error
}

func runProxyServerUntilCanceled(ctx context.Context, server proxyServerLifecycle) (err error) {
	defer func() {
		if closeErr := server.Close(); closeErr != nil {
			logutil.GetGlobalLogger().Error("failed to close proxy service", zap.Error(closeErr))
			err = errors.Join(err, closeErr)
		}
	}()
	if startErr := server.Start(); startErr != nil {
		if ctx.Err() != nil &&
			(errors.Is(startErr, ctx.Err()) || errors.Is(startErr, context.Cause(ctx))) {
			return nil
		}
		return startErr
	}
	<-ctx.Done()
	return nil
}

// startProxyService starts the proxy service.
func startProxyService(cfg *Config, stopper *stopper.Stopper) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	finish := serviceLifecycle.registerTask(serviceRoleProxy)
	serviceWG.Add(1)
	var taskDone sync.Once
	finishTask := func(err error) {
		taskDone.Do(func() {
			serviceWG.Done()
			finish(err)
		})
	}
	err := stopper.RunNamedTask("proxy-service", func(ctx context.Context) {
		var taskErr error
		roleCtx, cancelRole := serviceLifecycle.roleContext(ctx, serviceRoleProxy)
		defer cancelRole()
		defer func() {
			finishTask(taskErr)
			if taskErr != nil && roleCtx.Err() == nil {
				serviceLifecycle.notifyFatal(taskErr)
			}
		}()
		err := runProxyAfterFileServiceInitialization(
			roleCtx,
			func(initCtx context.Context) (*fileservice.FileServices, error) {
				return initServiceFileServices(
					initCtx,
					metadata.ServiceType_PROXY,
					cfg,
					stopper,
					func(
						ctx context.Context,
						fsCfg fileservice.Config,
						counterSets []*perfcounter.CounterSet,
					) (fileservice.FileService, error) {
						return createProxyFileServiceWithRetry(
							ctx,
							fsCfg,
							counterSets,
							fileservice.NewFileService,
							waitProxyFileServiceRetry,
						)
					},
				)
			},
			func(runCtx context.Context, fs *fileservice.FileServices) {
				s, err := proxy.NewServer(
					runCtx,
					cfg.getProxyConfig(),
					proxy.WithRuntime(runtime.ServiceRuntime(cfg.getProxyConfig().UUID)),
				)
				if err != nil {
					panic(err)
				}
				if err := runProxyServerUntilCanceled(runCtx, s); err != nil {
					taskErr = err
				}
				goruntime.KeepAlive(fs)
			},
		)
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				taskErr = err
			}
		}
	})
	if err != nil {
		finishTask(err)
	}
	return err
}

func runProxyAfterFileServiceInitialization(
	ctx context.Context,
	initialize func(context.Context) (*fileservice.FileServices, error),
	start func(context.Context, *fileservice.FileServices),
) error {
	fs, err := initialize(ctx)
	if err != nil {
		return err
	}
	start(ctx, fs)
	return nil
}

const (
	proxyFileServiceInitialRetryDelay = time.Second
	proxyFileServiceMaxRetryDelay     = 30 * time.Second
)

type proxyFileServiceRetryWaiter func(context.Context, time.Duration) error

func createProxyFileServiceWithRetry(
	ctx context.Context,
	cfg fileservice.Config,
	counterSets []*perfcounter.CounterSet,
	creator fileServiceCreator,
	wait proxyFileServiceRetryWaiter,
) (fileservice.FileService, error) {
	startedAt := time.Now()
	delay := proxyFileServiceInitialRetryDelay
	attempt := 1
	for {
		service, err := creator(ctx, cfg, counterSets)
		if err == nil {
			if attempt > 1 {
				logutil.GetGlobalLogger().Info(
					"proxy.fileservice.startup.recovered",
					zap.String("file-service", cfg.Name),
					zap.String("backend", cfg.Backend),
					zap.Int("attempts", attempt),
					zap.Duration("elapsed", time.Since(startedAt)),
				)
			}
			return service, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if !fileservice.IsRetryableStartupError(err) {
			return nil, err
		}

		logutil.GetGlobalLogger().Warn(
			"proxy.fileservice.startup.retry",
			zap.String("file-service", cfg.Name),
			zap.String("backend", cfg.Backend),
			zap.Int("attempt", attempt),
			zap.Duration("next-retry", delay),
			zap.Error(err),
		)
		if err := wait(ctx, delay); err != nil {
			return nil, err
		}
		delay = nextProxyFileServiceRetryDelay(delay)
		attempt++
	}
}

func nextProxyFileServiceRetryDelay(delay time.Duration) time.Duration {
	if delay >= proxyFileServiceMaxRetryDelay/2 {
		return proxyFileServiceMaxRetryDelay
	}
	return delay * 2
}

func waitProxyFileServiceRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// startPythonUdfWorker starts the Python UDF worker.
func startPythonUdfWorker(cfg *Config, stopper *stopper.Stopper) error {
	if err := waitClusterCondition(cfg.mustGetServiceUUID(), cfg.HAKeeperClient, waitHAKeeperRunning); err != nil {
		return err
	}
	return startManagedPythonWorker(cfg.PythonUdfWorkerConfig, stopper, serviceLifecycle)
}

func startManagedPythonWorker(cfg python.Config, stopper *stopper.Stopper, lifecycle *serviceSupervisor) error {
	finish := lifecycle.registerTask(serviceRolePython)
	serviceWG.Add(1)
	var taskDone sync.Once
	finishTask := func(err error) {
		taskDone.Do(func() {
			serviceWG.Done()
			finish(err)
		})
	}
	err := stopper.RunNamedTask("python-udf-worker", func(ctx context.Context) {
		var closeErr error
		defer func() { finishTask(closeErr) }()
		roleCtx, cancelRole := lifecycle.roleContext(ctx, serviceRolePython)
		defer cancelRole()
		reportFailure := func(message string, err error) {
			logutil.GetGlobalLogger().Error(message, zap.Error(err))
			if lifecycle != nil && lifecycle.pythonWorkerRequired && roleCtx.Err() == nil {
				lifecycle.notifyFatal(fmt.Errorf("%s: %w", message, err))
			}
		}
		s, err := python.NewSupervisor(cfg)
		if err != nil {
			reportFailure("invalid Python UDF worker configuration", err)
			return
		}
		if err := s.Start(); err != nil {
			reportFailure("failed to start Python UDF worker", err)
			return
		}
		workerDone := s.Done()
		select {
		case <-roleCtx.Done():
			if err := s.Close(); err != nil {
				closeErr = err
				logutil.GetGlobalLogger().Error("failed to close Python UDF worker", zap.Error(err))
			}
		case <-workerDone:
			// The supervisor has reaped the worker. A shutdown-driven exit
			// is already handled by the role's lifecycle.
			if roleCtx.Err() == nil {
				workerErr := s.Err()
				if workerErr == nil {
					workerErr = errors.New("process exited without an error")
				}
				reportFailure("Python UDF worker exited unexpectedly", workerErr)
			}
		}
	})
	if err != nil {
		finishTask(err)
	}
	return err
}

func runObservabilityTask(
	serviceType metadata.ServiceType,
	serviceStopper *stopper.Stopper,
	name string,
	task func(context.Context),
) error {
	err := serviceStopper.RunNamedTask(name, task)
	if serviceType == metadata.ServiceType_PROXY && errors.Is(err, stopper.ErrUnavailable) {
		return context.Canceled
	}
	return err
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
		if taskErr := runObservabilityTask(st, stopper, "trace", func(ctx context.Context) {
			traceErr, act := motrace.InitWithConfig(ctx,
				&SV,
				motrace.WithService(cfg.mustGetServiceUUID()),
				motrace.WithNode(UUID, nodeRole),
				motrace.WithBatchProcessor(collector),
				motrace.WithFSWriterFactory(writerFactory),
				motrace.WithSQLExecutor(nil),
			)
			initWG.Done()
			if traceErr != nil {
				panic(traceErr)
			}
			if !act {
				return
			}
			<-ctx.Done()
			logutil.Info("motrace receive shutdown signal, wait other services shutdown complete.")
			serviceWG.Wait()
			// flush trace/log/error framework
			if shutdownErr := motrace.Shutdown(ctx); shutdownErr != nil {
				logutil.Warn("Shutdown trace", logutil.ErrorField(shutdownErr), logutil.NoReportFiled())
			}
			logutil.Info("Shutdown motrace complete.")
		}); taskErr != nil {
			initWG.Done()
			return taskErr
		}
		initWG.Wait()
	}
	if !SV.DisableMetric || SV.EnableMetricToProm {
		if taskErr := runObservabilityTask(st, stopper, "metric", func(ctx context.Context) {
			if act := mometric.InitMetric(ctx, nil, &SV, UUID, nodeRole,
				mometric.WithWriterFactory(writerFactory),
				mometric.WithFrontendServerStarted(frontend.MoServerIsStarted),
			); !act {
				return
			}
			<-ctx.Done()
			mometric.StopMetricSync()
			logutil.Info("Shutdown mometric complete.")
		}); taskErr != nil {
			return taskErr
		}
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
	for entry, listErr := range spillFS.List(ctx, "/") {
		if listErr != nil {
			return listErr
		}
		if err := spillFS.Delete(ctx, entry.Name); err != nil && !errors.Is(err, os.ErrNotExist) {
			logutil.Warn("cannot delete stale spill file", zap.String("file", entry.Name), zap.Error(err))
		}
	}
	return nil
}
