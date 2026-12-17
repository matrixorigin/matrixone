// Copyright 2021 - 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/fagongzi/goetty/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/stopper"
	"github.com/matrixorigin/matrixone/pkg/logservice"
	logpb "github.com/matrixorigin/matrixone/pkg/pb/logservice"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
)

type testProxy struct {
	address   string
	upstreams []string
	startErr  error
	stopErr   error
	started   bool
}

type testDynamicProcess struct {
	processPID int
	waitFn     func() error
	waitedC    chan struct{}

	mu      sync.Mutex
	waited  bool
	signals []syscall.Signal
}

func (p *testDynamicProcess) pid() int {
	return p.processPID
}

func (p *testDynamicProcess) signal(signal syscall.Signal) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waited {
		return os.ErrProcessDone
	}
	p.signals = append(p.signals, signal)
	return nil
}

func (p *testDynamicProcess) wait() dynamicWaitResult {
	var err error
	if p.waitFn != nil {
		err = p.waitFn()
	}
	p.mu.Lock()
	p.waited = true
	p.mu.Unlock()
	if p.waitedC != nil {
		close(p.waitedC)
	}
	return dynamicWaitResult{reaped: true, err: err}
}

func newTestDynamicChild(pid int) *dynamicCNChild {
	return &dynamicCNChild{
		process: &testDynamicProcess{processPID: pid},
		pid:     pid,
	}
}

func setDynamicTestSlots(pids ...int) {
	dynamicCNMu.Lock()
	defer dynamicCNMu.Unlock()
	dynamicCNServicePIDs = append([]int(nil), pids...)
	dynamicCNServiceProcesses = make([]*dynamicCNChild, len(pids))
	for i, pid := range pids {
		if pid != 0 {
			dynamicCNServiceProcesses[i] = newTestDynamicChild(pid)
		}
	}
}

func (p *testProxy) Start() error {
	if p.startErr == nil {
		p.started = true
	}
	return p.startErr
}

func (p *testProxy) Stop() error {
	return p.stopErr
}

func (p *testProxy) AddUpStream(address string, _ time.Duration) {
	p.upstreams = append(p.upstreams, address)
}

type testHAKeeperClient struct {
	logservice.CNHAKeeperClient
	getState   func(context.Context) (logpb.CheckerState, error)
	getDetails func(context.Context) (logpb.ClusterDetails, error)
	closeErr   error
	closed     bool
}

func (c *testHAKeeperClient) GetClusterState(ctx context.Context) (logpb.CheckerState, error) {
	return c.getState(ctx)
}

func (c *testHAKeeperClient) GetClusterDetails(ctx context.Context) (logpb.ClusterDetails, error) {
	return c.getDetails(ctx)
}

func (c *testHAKeeperClient) Close() error {
	c.closed = true
	return c.closeErr
}

func writeLaunchTestFile(t *testing.T, name, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func setLaunchTestHooks(t *testing.T) {
	t.Helper()
	oldStartService := launchStartService
	oldStartDynamic := launchStartDynamic
	oldNewProxy := launchNewProxy
	oldNewClient := launchNewHAKeeperClient
	oldSleep := launchSleep
	oldSignalNotify := launchSignalNotify
	oldSignalStop := launchSignalStop
	oldStartDynamicCNServices := launchStartDynamicCNServices
	oldDynamicStartProcess := dynamicStartProcess
	oldDynamicKill := dynamicKill
	oldDynamicListenAndServe := dynamicListenAndServe
	oldDynamicWaitProcess := dynamicWaitProcess
	dynamicCNMu.Lock()
	oldDynamicPIDs := append([]int(nil), dynamicCNServicePIDs...)
	oldDynamicProcesses := append([]*dynamicCNChild(nil), dynamicCNServiceProcesses...)
	oldDynamicCommands := append([][]string(nil), dynamicCNServiceCommands...)
	oldDynamicChaosTester := dynamicChaosTester
	oldDynamicStopping := dynamicCNStopping
	dynamicCNMu.Unlock()
	oldLaunchFile := *launchFile
	oldWithProxy := *withProxy
	oldCNProxy := cnProxy
	oldServiceLifecycle := serviceLifecycle
	t.Cleanup(func() {
		launchStartService = oldStartService
		launchStartDynamic = oldStartDynamic
		launchNewProxy = oldNewProxy
		launchNewHAKeeperClient = oldNewClient
		launchSleep = oldSleep
		launchSignalNotify = oldSignalNotify
		launchSignalStop = oldSignalStop
		launchStartDynamicCNServices = oldStartDynamicCNServices
		dynamicStartProcess = oldDynamicStartProcess
		dynamicKill = oldDynamicKill
		dynamicListenAndServe = oldDynamicListenAndServe
		dynamicWaitProcess = oldDynamicWaitProcess
		dynamicCNMu.Lock()
		dynamicCNServicePIDs = oldDynamicPIDs
		dynamicCNServiceProcesses = oldDynamicProcesses
		dynamicCNServiceCommands = oldDynamicCommands
		dynamicChaosTester = oldDynamicChaosTester
		dynamicCNStopping = oldDynamicStopping
		dynamicCNMu.Unlock()
		*launchFile = oldLaunchFile
		*withProxy = oldWithProxy
		cnProxy = oldCNProxy
		serviceLifecycle = oldServiceLifecycle
	})
}

func TestStartDynamicClusterRegistersCleanupBeforeChildStartup(t *testing.T) {
	setLaunchTestHooks(t)
	logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
	tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n")
	cfg := &LaunchConfig{
		LogServiceConfigFiles: []string{logConfig},
		TNServiceConfigsFiles: []string{tnConfig},
		Dynamic:               Dynamic{ServiceCount: 2},
	}
	launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
		return nil
	}
	launchStartDynamicCNServices = func(string, Dynamic) error {
		return errors.New("second dynamic CN failed to start")
	}
	serviceLifecycle = newServiceSupervisor()
	err := startDynamicCluster(context.Background(), cfg, nil, nil)
	require.Error(t, err)
	require.NotNil(t, serviceLifecycle.dynamicCNStop,
		"partial dynamic startup must be owned by supervisor cleanup")
}

func TestDynamicClusterPartialStartupIsOwnedAndCleaned(t *testing.T) {
	for _, failAt := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("child-%d", failAt), func(t *testing.T) {
			setLaunchTestHooks(t)
			baseDir := t.TempDir()
			template := writeLaunchTestFile(t, "cn-template.toml", "%d\n%d\n%d\n%d\n%d\n")
			logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
			tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n")
			cfg := &LaunchConfig{
				LogServiceConfigFiles: []string{logConfig},
				TNServiceConfigsFiles: []string{tnConfig},
				Dynamic: Dynamic{
					ServiceCount: 3,
					CpuCount:     1,
					CNTemplate:   template,
				},
			}
			launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
				return nil
			}
			launchStartDynamicCNServices = func(_ string, dynamic Dynamic) error {
				return startDynamicCNServices(baseDir, dynamic)
			}

			forkCount := 0
			dynamicStartProcess = func(string, []string, *os.ProcAttr) (dynamicProcess, error) {
				if forkCount == failAt {
					return nil, errors.New("fork failed")
				}
				forkCount++
				return &testDynamicProcess{processPID: 1000 + forkCount}, nil
			}
			type killedProcess struct {
				pid    int
				signal syscall.Signal
			}
			var killed []killedProcess
			dynamicKill = func(child *dynamicCNChild, signal syscall.Signal) error {
				killed = append(killed, killedProcess{pid: child.pid, signal: signal})
				return nil
			}
			dynamicWaitProcess = func(*dynamicCNChild) dynamicWaitResult { return dynamicWaitResult{reaped: true} }
			serviceLifecycle = newServiceSupervisor()

			err := startDynamicCluster(context.Background(), cfg, nil, nil)
			require.ErrorContains(t, err, "fork failed")
			require.NotNil(t, serviceLifecycle.dynamicCNStop)
			require.NoError(t, serviceLifecycle.shutdown(context.Background()))
			require.Len(t, killed, failAt)
			for i, process := range killed {
				require.Equal(t, 1001+i, process.pid)
				require.Equal(t, syscall.SIGTERM, process.signal)
			}
			dynamicCNMu.RLock()
			defer dynamicCNMu.RUnlock()
			for i := 0; i < failAt; i++ {
				require.Zero(t, dynamicCNServicePIDs[i])
			}
		})
	}
}

func TestDynamicProxyStartFailureStillCleansStartedChildren(t *testing.T) {
	setLaunchTestHooks(t)
	baseDir := t.TempDir()
	template := writeLaunchTestFile(t, "cn-template.toml", "%d\n%d\n%d\n%d\n%d\n")
	logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
	tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n")
	cfg := &LaunchConfig{
		LogServiceConfigFiles: []string{logConfig},
		TNServiceConfigsFiles: []string{tnConfig},
		Dynamic:               Dynamic{ServiceCount: 1, CpuCount: 1, CNTemplate: template},
	}
	launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error { return nil }
	launchStartDynamicCNServices = func(_ string, dynamic Dynamic) error {
		return startDynamicCNServices(baseDir, dynamic)
	}
	dynamicStartProcess = func(string, []string, *os.ProcAttr) (dynamicProcess, error) {
		return &testDynamicProcess{processPID: 91}, nil
	}
	failedProxy := &testProxy{startErr: errors.New("listen: address already in use")}
	launchNewProxy = func(string, *zap.Logger) goetty.Proxy { return failedProxy }
	var killedPID int
	var signal syscall.Signal
	dynamicKill = func(child *dynamicCNChild, got syscall.Signal) error {
		killedPID = child.pid
		signal = got
		return nil
	}
	dynamicWaitProcess = func(*dynamicCNChild) dynamicWaitResult { return dynamicWaitResult{reaped: true} }
	serviceLifecycle = newServiceSupervisor()

	err := startDynamicCluster(context.Background(), cfg, nil, nil)
	require.ErrorContains(t, err, "address already in use")
	require.False(t, failedProxy.started)
	require.NoError(t, serviceLifecycle.shutdown(context.Background()))
	require.Equal(t, 91, killedPID)
	require.Equal(t, syscall.SIGTERM, signal)
}

func TestDynamicCNServicesStartsConfiguredChaosTester(t *testing.T) {
	setLaunchTestHooks(t)
	t.Cleanup(func() {
		dynamicCNMu.Lock()
		chaosTester := dynamicChaosTester
		dynamicCNMu.Unlock()
		if chaosTester != nil {
			_ = chaosTester.Stop()
		}
	})
	template := writeLaunchTestFile(t, "cn-template.toml", "")
	cfg := Dynamic{
		CNTemplate: template,
	}
	cfg.Chaos.Enable = true
	require.NoError(t, startDynamicCNServices(t.TempDir(), cfg))
	dynamicCNMu.RLock()
	chaosTester := dynamicChaosTester
	dynamicCNMu.RUnlock()
	require.NotNil(t, chaosTester)
	require.NoError(t, stopAllDynamicCNServicesGracefully(context.Background()))
}

func TestDynamicWaitProcessRejectsInvalidPID(t *testing.T) {
	setLaunchTestHooks(t)
	require.Error(t, dynamicWaitProcess(nil).err)
}

func TestDynamicCNStartStopLifecycleErrors(t *testing.T) {
	setLaunchTestHooks(t)
	dynamicCNMu.Lock()
	dynamicCNServiceCommands = [][]string{{"mo-service", "-cfg", "cn.toml"}}
	dynamicCNMu.Unlock()
	setDynamicTestSlots(0)

	require.ErrorContains(t, startDynamicCNByIndex(-1), "invalid")
	require.ErrorContains(t, stopDynamicCNByIndex(1), "invalid")
	require.ErrorContains(t, stopDynamicCNByIndex(0), "not running")

	dynamicStartProcess = func(string, []string, *os.ProcAttr) (dynamicProcess, error) {
		return &testDynamicProcess{processPID: 42}, nil
	}
	require.NoError(t, startDynamicCNByIndex(0))
	require.ErrorContains(t, startDynamicCNByIndex(0), "already running")

	killErr := errors.New("kill failed")
	dynamicKill = func(*dynamicCNChild, syscall.Signal) error { return killErr }
	require.ErrorIs(t, stopDynamicCNByIndex(0), killErr)
	dynamicKill = func(child *dynamicCNChild, signal syscall.Signal) error {
		require.Equal(t, 42, child.pid)
		require.Equal(t, syscall.SIGKILL, signal)
		return nil
	}
	require.NoError(t, stopDynamicCNByIndex(0))
}

func TestDynamicCNControlHTTPRoutesRequests(t *testing.T) {
	setLaunchTestHooks(t)
	oldListenAddr := *httpListenAddr
	oldMux := http.DefaultServeMux
	t.Cleanup(func() {
		*httpListenAddr = oldListenAddr
		http.DefaultServeMux = oldMux
	})
	http.DefaultServeMux = http.NewServeMux()
	*httpListenAddr = "127.0.0.1:bad"
	controlAddr := "127.0.0.1:16000"
	listenAddress := make(chan string, 1)
	dynamicListenAndServe = func(addr string, _ http.Handler) error {
		listenAddress <- addr
		return nil
	}
	require.NoError(t, startDynamicCtlHTTPServer(controlAddr))
	select {
	case got := <-listenAddress:
		require.Equal(t, controlAddr, got, "dynamic control must use ctl-address, not debug-http")
	case <-time.After(time.Second):
		t.Fatal("dynamic control server did not start")
	}

	request := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		resp := httptest.NewRecorder()
		http.DefaultServeMux.ServeHTTP(resp, req)
		return resp
	}

	resp := request("/dynamic/cn")
	require.Equal(t, http.StatusBadRequest, resp.Code)
	require.Equal(t, "invalid request", resp.Body.String())

	dynamicCNMu.Lock()
	dynamicCNServiceCommands = [][]string{{"mo-service", "-cfg", "cn.toml"}}
	dynamicCNMu.Unlock()
	setDynamicTestSlots(42)
	resp = request("/dynamic/cn?cn=9&action=start")
	require.Equal(t, http.StatusBadRequest, resp.Code)
	resp = request("/dynamic/cn?cn=0&action=start")
	require.Equal(t, http.StatusBadRequest, resp.Code)
	require.Equal(t, "already started", resp.Body.String())

	dynamicCNMu.Lock()
	dynamicCNServicePIDs[0] = 0
	dynamicCNServiceProcesses[0] = nil
	dynamicCNMu.Unlock()
	dynamicStartProcess = func(string, []string, *os.ProcAttr) (dynamicProcess, error) {
		return nil, errors.New("fork failed")
	}
	resp = request("/dynamic/cn?cn=0&action=start")
	require.Equal(t, "fork failed", resp.Body.String())
	dynamicStartProcess = func(string, []string, *os.ProcAttr) (dynamicProcess, error) {
		return &testDynamicProcess{processPID: 43}, nil
	}
	resp = request("/dynamic/cn?cn=0&action=start")
	require.Equal(t, "OK", resp.Body.String())

	dynamicKill = func(*dynamicCNChild, syscall.Signal) error { return errors.New("kill failed") }
	resp = request("/dynamic/cn?cn=0&action=stop")
	require.Equal(t, "kill failed", resp.Body.String())
	dynamicKill = func(*dynamicCNChild, syscall.Signal) error { return nil }
	resp = request("/dynamic/cn?cn=0&action=stop")
	require.Equal(t, "OK", resp.Body.String())
	resp = request("/dynamic/cn?cn=0&action=stop")
	require.Equal(t, http.StatusBadRequest, resp.Code)
	require.Equal(t, "already stopped", resp.Body.String())
	resp = request("/dynamic/cn?cn=0&action=restart")
	require.Equal(t, http.StatusBadRequest, resp.Code)
	require.Equal(t, "invalid request", resp.Body.String())
}

func TestStopAllDynamicCNServicesGracefullyWaitsAndHonorsContext(t *testing.T) {
	setLaunchTestHooks(t)
	setDynamicTestSlots(0, 41, 42)
	dynamicKill = func(*dynamicCNChild, syscall.Signal) error { return nil }
	dynamicWaitProcess = func(child *dynamicCNChild) dynamicWaitResult {
		if child.pid == 42 {
			return dynamicWaitResult{err: errors.New("wait failed")}
		}
		return dynamicWaitResult{reaped: true}
	}
	err := stopAllDynamicCNServicesGracefully(context.Background())
	require.ErrorContains(t, err, "wait failed")
	dynamicCNMu.RLock()
	require.Zero(t, dynamicCNServicePIDs[1])
	require.Equal(t, 42, dynamicCNServicePIDs[2])
	dynamicCNMu.RUnlock()

	setDynamicTestSlots(43)
	release := make(chan struct{})
	waitStarted := make(chan struct{})
	forceKill := make(chan struct{})
	waitDone := make(chan struct{})
	dynamicKill = func(_ *dynamicCNChild, signal syscall.Signal) error {
		if signal == syscall.SIGKILL {
			close(forceKill)
		}
		return nil
	}
	dynamicWaitProcess = func(*dynamicCNChild) dynamicWaitResult {
		close(waitStarted)
		<-release
		close(waitDone)
		return dynamicWaitResult{reaped: true}
	}
	ctx, cancel := context.WithCancel(context.Background())
	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- stopAllDynamicCNServicesGracefully(ctx) }()
	<-waitStarted
	cancel()
	<-forceKill
	close(release)
	<-waitDone
	require.ErrorIs(t, <-shutdownDone, context.Canceled)
	dynamicCNMu.RLock()
	require.Zero(t, dynamicCNServicePIDs[0])
	dynamicCNMu.RUnlock()
}

func TestStopAllDynamicCNServicesForceStopsAfterDeadline(t *testing.T) {
	setLaunchTestHooks(t)
	setDynamicTestSlots(100)

	waitStarted := make(chan struct{})
	forceKill := make(chan struct{})
	var signals []syscall.Signal
	dynamicKill = func(_ *dynamicCNChild, signal syscall.Signal) error {
		signals = append(signals, signal)
		if signal == syscall.SIGKILL {
			close(forceKill)
		}
		return nil
	}
	dynamicWaitProcess = func(*dynamicCNChild) dynamicWaitResult {
		close(waitStarted)
		<-forceKill
		return dynamicWaitResult{reaped: true}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- stopAllDynamicCNServicesGracefully(ctx) }()
	<-waitStarted
	<-ctx.Done()
	require.ErrorIs(t, <-done, context.DeadlineExceeded)
	require.Equal(t, []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}, signals)
	dynamicCNMu.RLock()
	require.Zero(t, dynamicCNServicePIDs[0])
	dynamicCNMu.RUnlock()
}

func TestStopAllDynamicCNServicesEscalatesAfterSIGTERMFailure(t *testing.T) {
	setLaunchTestHooks(t)
	setDynamicTestSlots(100)

	forceKill := make(chan struct{})
	termErr := errors.New("SIGTERM failed")
	var signals []syscall.Signal
	dynamicKill = func(_ *dynamicCNChild, signal syscall.Signal) error {
		signals = append(signals, signal)
		if signal == syscall.SIGTERM {
			return termErr
		}
		close(forceKill)
		return nil
	}
	dynamicWaitProcess = func(*dynamicCNChild) dynamicWaitResult {
		<-forceKill
		return dynamicWaitResult{reaped: true}
	}

	err := stopAllDynamicCNServicesGracefully(context.Background())
	require.ErrorIs(t, err, termErr)
	require.Equal(t, []syscall.Signal{syscall.SIGTERM, syscall.SIGKILL}, signals)
	dynamicCNMu.RLock()
	require.Zero(t, dynamicCNServicePIDs[0])
	dynamicCNMu.RUnlock()
}

func TestStartClusterUsesConfiguredProxy(t *testing.T) {
	setLaunchTestHooks(t)
	logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
	tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n")
	cnConfig := writeLaunchTestFile(t, "cn.toml", "service-type=\"CN\"\n")
	pythonConfig := writeLaunchTestFile(t, "python.toml", "service-type=\"PYTHON_UDF\"\n")
	proxyConfig := writeLaunchTestFile(t, "proxy.toml", "service-type=\"PROXY\"\n[proxy]\nlisten-address=\"0.0.0.0:6001\"\n")
	launch := fmt.Sprintf(
		"logservices=[%q]\ntnservices=[%q]\ncnservices=[%q,%q]\nproxy-services=[%q]\npython-udf-services=[%q]\n",
		logConfig, tnConfig, cnConfig, cnConfig, proxyConfig, pythonConfig,
	)
	*launchFile = writeLaunchTestFile(t, "launch.toml", launch)
	*withProxy = true

	var started []*Config
	launchStartService = func(
		_ context.Context,
		cfg *Config,
		_ *stopper.Stopper,
		_ chan struct{},
	) error {
		started = append(started, cfg)
		return nil
	}
	launchNewProxy = func(string, *zap.Logger) goetty.Proxy {
		t.Fatal("builtin proxy must not start with -with-proxy")
		return nil
	}

	if err := startCluster(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	if len(started) != 6 {
		t.Fatalf("started %d services, want 6", len(started))
	}
	if !started[1].IsStandalone {
		t.Fatal("TN service was not marked standalone")
	}
}

func TestStartClusterStartsBuiltinProxyWithoutProxyService(t *testing.T) {
	setLaunchTestHooks(t)
	cn1 := writeLaunchTestFile(t, "cn1.toml", "service-type=\"CN\"\n[cn.frontend]\nport=16001\n")
	cn2 := writeLaunchTestFile(t, "cn2.toml", "service-type=\"CN\"\n[cn.frontend]\nport=16002\n")
	logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
	tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n")
	launch := fmt.Sprintf(
		"logservices=[%q]\ntnservices=[%q]\ncnservices=[%q,%q]\n",
		logConfig, tnConfig, cn1, cn2,
	)
	*launchFile = writeLaunchTestFile(t, "launch.toml", launch)
	*withProxy = false
	launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
		return nil
	}
	proxy := &testProxy{}
	launchNewProxy = func(address string, _ *zap.Logger) goetty.Proxy {
		proxy.address = address
		return proxy
	}

	if err := startCluster(context.Background(), nil, nil); err != nil {
		t.Fatal(err)
	}
	if !proxy.started || proxy.address != "0.0.0.0:6001" {
		t.Fatalf("builtin proxy state = %+v", proxy)
	}
	want := []string{"127.0.0.1:16001", "127.0.0.1:16002"}
	if fmt.Sprint(proxy.upstreams) != fmt.Sprint(want) {
		t.Fatalf("upstreams = %v, want %v", proxy.upstreams, want)
	}
}

func TestStartClusterDynamicAndInvalidLaunch(t *testing.T) {
	t.Run("dynamic", func(t *testing.T) {
		setLaunchTestHooks(t)
		*launchFile = writeLaunchTestFile(t, "launch.toml", "[dynamic]\nenable=true\n")
		called := false
		launchStartDynamic = func(
			context.Context,
			*LaunchConfig,
			*stopper.Stopper,
			chan struct{},
		) error {
			called = true
			return errors.New("dynamic")
		}
		if err := startCluster(context.Background(), nil, nil); err == nil || !called {
			t.Fatalf("startCluster() = %v, dynamic called = %t", err, called)
		}
	})
	t.Run("missing launch flag", func(t *testing.T) {
		setLaunchTestHooks(t)
		*launchFile = ""
		defer func() {
			if recover() == nil {
				t.Fatal("startCluster did not panic")
			}
		}()
		_ = startCluster(context.Background(), nil, nil)
	})
	t.Run("unreadable launch", func(t *testing.T) {
		setLaunchTestHooks(t)
		*launchFile = filepath.Join(t.TempDir(), "missing.toml")
		if err := startCluster(context.Background(), nil, nil); err == nil {
			t.Fatal("startCluster unexpectedly succeeded")
		}
	})
}

func TestServiceClusterValidationAndErrors(t *testing.T) {
	setLaunchTestHooks(t)
	ctx := context.Background()
	startError := errors.New("start failed")
	invalid := filepath.Join(t.TempDir(), "missing.toml")

	tests := []struct {
		name        string
		start       func([]string) error
		emptyOK     bool
		validConfig string
	}{
		{"log", func(files []string) error { return startLogServiceCluster(ctx, files, nil, nil) }, false, "service-type=\"LOG\"\n"},
		{"tn", func(files []string) error { return startTNServiceCluster(ctx, files, nil, nil) }, false, "service-type=\"TN\"\n"},
		{"cn", func(files []string) error { return startCNServiceCluster(ctx, files, nil, nil) }, false, "service-type=\"CN\"\n"},
		{"proxy", func(files []string) error { return startProxyServiceCluster(ctx, files, nil, nil) }, false, "service-type=\"PROXY\"\n"},
		{"python", func(files []string) error { return startPythonUdfServiceCluster(ctx, files, nil, nil) }, true, "service-type=\"PYTHON_UDF\"\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			valid := writeLaunchTestFile(t, "valid-"+test.name+".toml", test.validConfig)
			err := test.start(nil)
			if test.emptyOK && err != nil {
				t.Fatalf("empty configs: %v", err)
			}
			if !test.emptyOK && err == nil {
				t.Fatal("empty configs unexpectedly succeeded")
			}
			if err := test.start([]string{invalid}); err == nil {
				t.Fatal("invalid config unexpectedly succeeded")
			}
			launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
				return startError
			}
			if err := test.start([]string{valid}); !errors.Is(err, startError) {
				t.Fatalf("start error = %v, want %v", err, startError)
			}
		})
	}
}

func TestLaunchSkipsReleasedPythonServerRole(t *testing.T) {
	setLaunchTestHooks(t)
	// v4.2.6, etc/launch-with-python-udf-server/python-udf-server.toml.
	const legacy = `service-type = "PYTHON_UDF"

[python-udf-server]
uuid = "dd1dccb4-4d3c-41f8-b482-5251dc7a41b2"
address = "127.0.0.1:50051"
path = "pkg/udf/pythonservice/pyserver"
`
	file := writeLaunchTestFile(t, "python-udf-server.toml", legacy)
	serviceLifecycle = newServiceSupervisor()
	launchStartService = startService
	require.NoError(t, startPythonUdfServiceCluster(t.Context(), []string{file}, nil, nil))
	serviceLifecycle.pythonWorkerRequired = true
	dedicated := NewConfig()
	require.NoError(t, parseConfigFromFile(file, dedicated))
	require.ErrorContains(t, startService(t.Context(), dedicated, nil, nil), "use [python-udf-worker]")

	// An explicit replacement block takes precedence in a migrated file.
	cfg := NewConfig()
	require.NoError(t, parseFromString(legacy+`
[python-udf-worker]
address = "127.0.0.1:50052"
path = "pkg/udf/python/worker"
`, cfg))
	require.False(t, cfg.legacyPythonUdfServer)
	require.Equal(t, "127.0.0.1:50052", cfg.PythonUdfWorkerConfig.Address)
}

func TestLaunchRejectsMisclassifiedServiceConfigs(t *testing.T) {
	setLaunchTestHooks(t)
	started := make([]metadata.ServiceType, 0, 2)
	launchStartService = func(_ context.Context, cfg *Config, _ *stopper.Stopper, _ chan struct{}) error {
		serviceType, err := cfg.getServiceType()
		require.NoError(t, err)
		started = append(started, serviceType)
		return nil
	}

	cnInTNServices := writeLaunchTestFile(t, "cn-in-tnservices.toml", "service-type=\"CN\"\n[tn.GCCfg]\ndisable-gc=true\n")
	err := startTNServiceCluster(context.Background(), []string{cnInTNServices}, nil, nil)
	require.ErrorContains(t, err, "expected TN")
	require.Empty(t, started)

	tnInCNServices := writeLaunchTestFile(t, "tn-in-cnservices.toml", "service-type=\"TN\"\n[tn.GCCfg]\ndisable-gc=false\n")
	validCN := writeLaunchTestFile(t, "cn.toml", "service-type=\"CN\"\n")
	started = started[:0]
	err = startCNServiceCluster(context.Background(), []string{tnInCNServices, validCN}, nil, nil)
	require.ErrorContains(t, err, "expected CN")
	require.Empty(t, started)
}

func TestStartClusterRejectsMisclassifiedManifestBeforeAnyService(t *testing.T) {
	tests := []struct {
		name  string
		field string
	}{
		{name: "log", field: "logservices"},
		{name: "proxy", field: "proxy-services"},
		{name: "python", field: "python-udf-services"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			setLaunchTestHooks(t)
			*withProxy = true
			wrongTN := writeLaunchTestFile(t, "wrong-tn.toml", "service-type=\"TN\"\n[tn.GCCfg]\ndisable-gc=false\n")
			logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
			tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n[tn.GCCfg]\ndisable-gc=true\n")
			cnConfig := writeLaunchTestFile(t, "cn.toml", "service-type=\"CN\"\n")
			proxyConfig := writeLaunchTestFile(t, "proxy.toml", "service-type=\"PROXY\"\n")
			pythonConfig := writeLaunchTestFile(t, "python.toml", "service-type=\"PYTHON_UDF\"\n")
			entries := map[string]string{
				"logservices":         fmt.Sprintf("logservices=[%q]", logConfig),
				"tnservices":          fmt.Sprintf("tnservices=[%q]", tnConfig),
				"cnservices":          fmt.Sprintf("cnservices=[%q]", cnConfig),
				"proxy-services":      fmt.Sprintf("proxy-services=[%q]", proxyConfig),
				"python-udf-services": fmt.Sprintf("python-udf-services=[%q]", pythonConfig),
			}
			entries[test.field] = fmt.Sprintf("%s=[%q]", test.field, wrongTN)
			launch := fmt.Sprintf("%s\n%s\n%s\n%s\n%s\n", entries["logservices"], entries["tnservices"], entries["cnservices"], entries["proxy-services"], entries["python-udf-services"])
			*launchFile = writeLaunchTestFile(t, "launch.toml", launch)

			started := 0
			launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
				started++
				return nil
			}
			err := startCluster(context.Background(), nil, nil)
			require.ErrorContains(t, err, "expected")
			require.Zero(t, started)
		})
	}
}

// The CNs of one process share the C UDF settings: a launch whose CNs differ
// is refused before any service starts.
func TestStartClusterRejectsDifferentCUDFSettingsBeforeAnyService(t *testing.T) {
	setLaunchTestHooks(t)
	*withProxy = false
	logConfig := writeLaunchTestFile(t, "log.toml", "service-type=\"LOG\"\n")
	tnConfig := writeLaunchTestFile(t, "tn.toml", "service-type=\"TN\"\n[tn.GCCfg]\ndisable-gc=true\n")
	off := writeLaunchTestFile(t, "cn-off.toml", "service-type=\"CN\"\n[xcall]\nc-udf = false\n")
	def := writeLaunchTestFile(t, "cn-default.toml", "service-type=\"CN\"\n")
	started := 0
	launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
		started++
		return nil
	}
	*launchFile = writeLaunchTestFile(t, "launch.toml", fmt.Sprintf("logservices=[%q]\ntnservices=[%q]\ncnservices=[%q, %q]\n", logConfig, tnConfig, off, def))
	require.ErrorContains(t, startCluster(context.Background(), nil, nil), "must have the same [xcall]")
	require.Zero(t, started)

	*launchFile = writeLaunchTestFile(t, "launch-same.toml", fmt.Sprintf("logservices=[%q]\ntnservices=[%q]\ncnservices=[%q, %q]\n", logConfig, tnConfig, off, off))
	require.NoError(t, validateLaunchManifest(mustParseLaunchConfig(t, *launchFile)))
}

func mustParseLaunchConfig(t *testing.T, file string) *LaunchConfig {
	t.Helper()
	cfg := &LaunchConfig{}
	require.NoError(t, parseConfigFromFile(file, cfg))
	return cfg
}

func TestCNProxyStartErrorAndSingleCN(t *testing.T) {
	setLaunchTestHooks(t)
	valid := writeLaunchTestFile(t, "cn.toml", "service-type=\"CN\"\n")
	launchStartService = func(context.Context, *Config, *stopper.Stopper, chan struct{}) error {
		return nil
	}
	*withProxy = false
	if err := startCNServiceCluster(context.Background(), []string{valid}, nil, nil); err != nil {
		t.Fatal(err)
	}

	startError := errors.New("proxy start failed")
	launchNewProxy = func(string, *zap.Logger) goetty.Proxy {
		return &testProxy{startErr: startError}
	}
	if err := startCNServiceCluster(context.Background(), []string{valid, valid}, nil, nil); !errors.Is(err, startError) {
		t.Fatalf("startCNServiceCluster() = %v, want %v", err, startError)
	}
}

func TestShouldStartBuiltinCNProxy(t *testing.T) {
	tests := []struct {
		name                string
		upstreamCount       int
		proxyServiceEnabled bool
		proxyOwns6001       bool
		want                bool
	}{
		{"multiple CNs without proxy service", 2, false, false, true},
		{"real proxy service owns SQL entrypoint", 2, true, true, false},
		{"proxy service uses another port", 2, true, false, true},
		{"single CN needs no builtin proxy", 1, false, false, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := shouldStartBuiltinCNProxy(test.upstreamCount, test.proxyServiceEnabled, test.proxyOwns6001); got != test.want {
				t.Fatalf("shouldStartBuiltinCNProxy(%d, %t) = %t, want %t",
					test.upstreamCount, test.proxyServiceEnabled, got, test.want)
			}
		})
	}
}

func TestProxyServiceOwnsPort(t *testing.T) {
	defaultConfig := writeLaunchTestFile(t, "proxy-default.toml", "[proxy]\nuuid=\"proxy\"\n")
	port6001 := writeLaunchTestFile(t, "proxy-6001.toml", "[proxy]\nlisten-address=\"0.0.0.0:6001\"\n")
	port6009 := writeLaunchTestFile(t, "proxy-6009.toml", "[proxy]\nlisten-address=\"127.0.0.1:6009\"\n")
	tcpURL := writeLaunchTestFile(t, "proxy-tcp-url.toml", "[proxy]\nlisten-address=\"tcp://0.0.0.0:6001\"\n")
	unixURL := writeLaunchTestFile(t, "proxy-unix-url.toml", "[proxy]\nlisten-address=\"unix:///tmp/matrixone-proxy.sock\"\n")
	missing := filepath.Join(t.TempDir(), "missing.toml")

	owned, err := proxyServiceOwnsPort([]string{defaultConfig}, 6001)
	require.NoError(t, err)
	require.False(t, owned, "default Proxy endpoint is 6009")
	owned, err = proxyServiceOwnsPort([]string{port6001}, 6001)
	require.NoError(t, err)
	require.True(t, owned)
	owned, err = proxyServiceOwnsPort([]string{port6009}, 6001)
	require.NoError(t, err)
	require.False(t, owned)
	owned, err = proxyServiceOwnsPort([]string{tcpURL}, 6001)
	require.NoError(t, err)
	require.True(t, owned)
	owned, err = proxyServiceOwnsPort([]string{unixURL}, 6001)
	require.NoError(t, err)
	require.False(t, owned, "Unix Proxy listener has no TCP port")
	_, err = proxyServiceOwnsPort([]string{missing}, 6001)
	require.Error(t, err)
}

func TestProxyListenPort(t *testing.T) {
	tests := []struct {
		address string
		port    string
	}{
		{address: "127.0.0.1:6001", port: "6001"},
		{address: "tcp://0.0.0.0:6001", port: "6001"},
		{address: "unix:///tmp/proxy.sock", port: ""},
	}
	for _, tc := range tests {
		t.Run(tc.address, func(t *testing.T) {
			port, err := proxyListenPort(tc.address)
			require.NoError(t, err)
			require.Equal(t, tc.port, port)
		})
	}
}

func TestStartDynamicBuiltinProxyOwnership(t *testing.T) {
	setLaunchTestHooks(t)
	*withProxy = true
	proxy := &testProxy{}
	launchNewProxy = func(address string, _ *zap.Logger) goetty.Proxy {
		proxy.address = address
		return proxy
	}

	require.NoError(t, startDynamicBuiltinProxy(2, true))
	require.False(t, proxy.started, "dynamic Proxy on 6001 owns the endpoint")
	require.NoError(t, startDynamicBuiltinProxy(1, false))
	require.True(t, proxy.started, "single dynamic CN still needs the legacy 6001 endpoint")
	proxy.started = false
	proxy.upstreams = nil
	require.NoError(t, startDynamicBuiltinProxy(2, false))
	require.True(t, proxy.started)
	require.Equal(t, []string{"127.0.0.1:16001", "127.0.0.1:16002"}, proxy.upstreams)
}

func TestStartDynamicBuiltinProxyDoesNotPublishFailedProxy(t *testing.T) {
	setLaunchTestHooks(t)
	old := &testProxy{}
	cnProxy = old
	failed := &testProxy{startErr: errors.New("listen: address already in use")}
	launchNewProxy = func(string, *zap.Logger) goetty.Proxy { return failed }

	err := startDynamicBuiltinProxy(1, false)
	require.Error(t, err)
	require.Same(t, old, cnProxy,
		"a proxy that failed Start must not replace the published proxy")
	require.False(t, failed.started,
		"failed proxy must not be visible to lifecycle cleanup")
}

func TestV1LaunchWithProxyOwnsLegacyPort(t *testing.T) {
	path, err := filepath.Abs("../../etc/v1/launch-with-proxy/proxy.toml")
	require.NoError(t, err)
	owned, err := proxyServiceOwnsPort([]string{path}, 6001)
	require.NoError(t, err)
	require.True(t, owned, "v1 launch topology must route 6001 through pkg/proxy")
}

func TestShouldStartDynamicBuiltinProxy(t *testing.T) {
	tests := []struct {
		name      string
		count     int
		owns6001  bool
		wantStart bool
	}{
		{name: "single CN without real Proxy", count: 1, wantStart: true},
		{name: "single CN with real Proxy on 6001", count: 1, owns6001: true},
		{name: "multiple CN without real Proxy", count: 2, wantStart: true},
		{name: "zero CN", count: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantStart, shouldStartDynamicBuiltinProxy(tc.count, tc.owns6001))
		})
	}
}

func TestWaitHAKeeperReadyRetries(t *testing.T) {
	setLaunchTestHooks(t)
	client := &testHAKeeperClient{}
	attempts := 0
	launchNewHAKeeperClient = func(
		context.Context,
		string,
		logservice.HAKeeperClientConfig,
	) (logservice.CNHAKeeperClient, error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("not ready")
		}
		return client, nil
	}
	sleeps := 0
	launchSleep = func(time.Duration) { sleeps++ }

	got, err := waitHAKeeperReady("service", logservice.HAKeeperClientConfig{})
	if err != nil || got != client || attempts != 2 || sleeps != 1 {
		t.Fatalf("client=%v err=%v attempts=%d sleeps=%d", got, err, attempts, sleeps)
	}
}

func TestWaitHAKeeperRunning(t *testing.T) {
	setLaunchTestHooks(t)
	launchSleep = func(time.Duration) {}
	t.Run("retries until running", func(t *testing.T) {
		calls := 0
		client := &testHAKeeperClient{
			getState: func(context.Context) (logpb.CheckerState, error) {
				calls++
				if calls == 1 {
					return logpb.CheckerState{}, moerr.NewNoHAKeeper(context.Background())
				}
				return logpb.CheckerState{State: logpb.HAKeeperRunning}, nil
			},
		}
		if err := waitHAKeeperRunning(client); err != nil || calls != 2 {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		client := &testHAKeeperClient{
			getState: func(context.Context) (logpb.CheckerState, error) {
				return logpb.CheckerState{}, context.DeadlineExceeded
			},
		}
		if err := waitHAKeeperRunning(client); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waitHAKeeperRunning() = %v", err)
		}
	})
	t.Run("running returns client error", func(t *testing.T) {
		want := errors.New("state error")
		client := &testHAKeeperClient{
			getState: func(context.Context) (logpb.CheckerState, error) {
				return logpb.CheckerState{State: logpb.HAKeeperRunning}, want
			},
		}
		if err := waitHAKeeperRunning(client); !errors.Is(err, want) {
			t.Fatalf("waitHAKeeperRunning() = %v, want %v", err, want)
		}
	})
}

func TestWaitAnyShardReady(t *testing.T) {
	setLaunchTestHooks(t)
	launchSleep = func(time.Duration) {}
	t.Run("retries errors and empty stores", func(t *testing.T) {
		calls := 0
		client := &testHAKeeperClient{
			getDetails: func(context.Context) (logpb.ClusterDetails, error) {
				calls++
				switch calls {
				case 1:
					return logpb.ClusterDetails{}, errors.New("temporary")
				case 2:
					return logpb.ClusterDetails{TNStores: []logpb.TNStore{{}}}, nil
				default:
					return logpb.ClusterDetails{
						TNStores: []logpb.TNStore{{Shards: []logpb.TNShardInfo{{ShardID: 1}}}},
					}, nil
				}
			},
		}
		if err := waitAnyShardReady(client); err != nil || calls != 3 {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
	})
	t.Run("deadline", func(t *testing.T) {
		client := &testHAKeeperClient{
			getDetails: func(context.Context) (logpb.ClusterDetails, error) {
				return logpb.ClusterDetails{}, context.DeadlineExceeded
			},
		}
		if err := waitAnyShardReady(client); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waitAnyShardReady() = %v", err)
		}
	})
}

func TestWaitClusterCondition(t *testing.T) {
	setLaunchTestHooks(t)
	client := &testHAKeeperClient{closeErr: errors.New("ignored close error")}
	launchNewHAKeeperClient = func(
		context.Context,
		string,
		logservice.HAKeeperClientConfig,
	) (logservice.CNHAKeeperClient, error) {
		return client, nil
	}
	if err := waitClusterCondition(
		"service",
		logservice.HAKeeperClientConfig{},
		func(logservice.CNHAKeeperClient) error { return nil },
	); err != nil {
		t.Fatal(err)
	}
	if !client.closed {
		t.Fatal("HAKeeper client was not closed")
	}

	waitErr := errors.New("wait failed")
	client.closed = false
	if err := waitClusterCondition(
		"service",
		logservice.HAKeeperClientConfig{},
		func(logservice.CNHAKeeperClient) error { return waitErr },
	); !errors.Is(err, waitErr) {
		t.Fatalf("waitClusterCondition() = %v, want %v", err, waitErr)
	}
	if client.closed {
		t.Fatal("client unexpectedly closed after wait error")
	}
}

func TestDynamicCNTemplatesPreserveAddressBindings(t *testing.T) {
	for _, name := range []string{"launch-dynamic-cn", "launch-dynamic-with-proxy", "v1/launch-dynamic-cn", "v1/launch-dynamic-with-proxy"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, genDynamicCNConfigs(dir, Dynamic{ServiceCount: 2, CNTemplate: filepath.Join("../../etc", name, "cn.toml.base")}))
			cachePaths := make(map[string]int)
			for i := 0; i < 2; i++ {
				var cfg Config
				_, err := toml.DecodeFile(filepath.Join(dir, fmt.Sprintf("cn-%d.toml", i)), &cfg)
				require.NoError(t, err)
				require.Equal(t, fmt.Sprintf("dd1dccb%d-4d3c-41f8-b482-5251dc7a41bf", baseUUID+i), cfg.CN.UUID)
				require.Equal(t, basePort+i*100, cfg.CN.PortBase)
				require.Equal(t, fmt.Sprintf("cn%d", i), cfg.CN.ServiceHost)
				require.EqualValues(t, baseFrontendPort+i, cfg.CN.Frontend.Port)
				require.Empty(t, cfg.CN.Txn.Trace.Dir)
				for _, fs := range cfg.FileServices {
					if fs.Cache.DiskPath != nil {
						prev, ok := cachePaths[*fs.Cache.DiskPath]
						require.False(t, ok, "cn %d shares cache directory %s with cn %d: each CN is its own process", i, *fs.Cache.DiskPath, prev)
						cachePaths[*fs.Cache.DiskPath] = i
					}
				}
			}
		})
	}
}
