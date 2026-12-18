// Copyright 2021 - 2023 Matrix Origin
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

package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/lni/goutils/leaktest"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/clusterservice"
	"github.com/matrixorigin/matrixone/pkg/common/runtime"
	"github.com/matrixorigin/matrixone/pkg/frontend"
	"github.com/matrixorigin/matrixone/pkg/pb/metadata"
	v2 "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

func TestTunnelClientToServer(t *testing.T) {
	defer leaktest.AfterTest(t)()

	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	baseCtx := context.Background()
	rt := runtime.DefaultRuntime()
	logger := rt.Logger()

	tu := newTunnel(baseCtx, logger, nil)
	defer func() { _ = tu.Close() }()

	clientProxy, client := net.Pipe()
	serverProxy, server := net.Pipe()

	cc := newMockClientConn(clientProxy, "t1", clientInfo{}, nil, tu)
	require.NotNil(t, cc)

	sc := newMockServerConn(serverProxy)
	require.NotNil(t, sc)

	err := tu.run(cc, sc)
	require.NoError(t, err)
	require.Nil(t, tu.ctx.Err())

	func() {
		tu.mu.Lock()
		defer tu.mu.Unlock()
		require.True(t, tu.mu.started)
	}()

	tu.mu.Lock()
	csp := tu.mu.csp
	scp := tu.mu.scp
	tu.mu.Unlock()

	barrierStart, barrierEnd := make(chan struct{}), make(chan struct{})
	csp.testHelper.beforeSend = func() {
		<-barrierStart
		<-barrierEnd
	}

	csp.mu.Lock()
	require.True(t, csp.mu.started)
	csp.mu.Unlock()

	scp.mu.Lock()
	require.True(t, scp.mu.started)
	scp.mu.Unlock()

	// Client writes some MySQL packets.
	sendEventCh := make(chan struct{}, 1)
	errChan := make(chan error, 1)
	go func() {
		<-sendEventCh
		if _, err := client.Write(makeSimplePacket("select 1")); err != nil {
			errChan <- err
			return
		}

		<-sendEventCh
		if _, err := client.Write(makeSimplePacket("begin")); err != nil {
			errChan <- err
			return
		}

		<-sendEventCh
		if _, err := client.Write(makeSimplePacket("select 1")); err != nil {
			errChan <- err
			return
		}

		<-sendEventCh
		if _, err := client.Write(makeSimplePacket("commit")); err != nil {
			errChan <- err
			return
		}
	}()

	sendEventCh <- struct{}{}
	barrierStart <- struct{}{}
	scp.mu.Lock()
	require.Equal(t, true, scp.safeToTransferLocked())
	scp.mu.Unlock()
	barrierEnd <- struct{}{}

	ret := make([]byte, 30)
	n, err := server.Read(ret)
	require.NoError(t, err)
	require.Equal(t, 13, n)
	l, err := packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 9, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "select 1", string(ret[5:13]))

	sendEventCh <- struct{}{}
	barrierStart <- struct{}{}
	scp.mu.Lock()
	require.Equal(t, true, scp.safeToTransferLocked())
	scp.mu.Unlock()
	barrierEnd <- struct{}{}

	ret = make([]byte, 30)
	n, err = server.Read(ret)
	require.NoError(t, err)
	require.Equal(t, 10, n)
	l, err = packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 6, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "begin", string(ret[5:10]))

	sendEventCh <- struct{}{}
	barrierStart <- struct{}{}
	scp.mu.Lock()
	// in txn
	require.Equal(t, true, scp.safeToTransferLocked())
	scp.mu.Unlock()
	barrierEnd <- struct{}{}

	ret = make([]byte, 30)
	n, err = server.Read(ret)
	require.NoError(t, err)
	require.Equal(t, 13, n)
	l, err = packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 9, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "select 1", string(ret[5:13]))

	sendEventCh <- struct{}{}
	barrierStart <- struct{}{}
	scp.mu.Lock()
	// out of txn
	require.Equal(t, true, scp.safeToTransferLocked())
	scp.mu.Unlock()
	barrierEnd <- struct{}{}

	ret = make([]byte, 30)
	n, err = server.Read(ret)
	require.NoError(t, err)
	require.Equal(t, 11, n)
	l, err = packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 7, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "commit", string(ret[5:11]))
	select {
	case err = <-errChan:
		t.Fatalf("require no error, but got %v", err)
	default:
	}
}

func TestWrapPipeSendError(t *testing.T) {
	err := wrapPipeSendError(pipeServerToClient, net.ErrClosed)
	require.Equal(t, codeClientDisconnect, getErrorCode(err))
	require.True(t, errors.Is(err, net.ErrClosed))
	require.True(t, isConnEndErr(err))

	err = wrapPipeSendError(pipeClientToServer, net.ErrClosed)
	require.Equal(t, codeNone, getErrorCode(err))
	require.True(t, errors.Is(err, net.ErrClosed))
}

func TestTunnelServerClient(t *testing.T) {
	defer leaktest.AfterTest(t)()

	runtime.SetupServiceBasedRuntime("", runtime.DefaultRuntime())
	baseCtx := context.Background()

	rt := runtime.DefaultRuntime()
	logger := rt.Logger()

	tu := newTunnel(baseCtx, logger, nil)
	defer func() { _ = tu.Close() }()

	clientProxy, client := net.Pipe()
	serverProxy, server := net.Pipe()

	cc := newMockClientConn(clientProxy, "t1", clientInfo{}, nil, tu)
	require.NotNil(t, cc)

	sc := newMockServerConn(serverProxy)
	require.NotNil(t, sc)

	err := tu.run(cc, sc)
	require.NoError(t, err)
	require.Nil(t, tu.ctx.Err())

	func() {
		tu.mu.Lock()
		defer tu.mu.Unlock()
		require.True(t, tu.mu.started)
	}()

	tu.mu.Lock()
	csp := tu.mu.csp
	scp := tu.mu.scp
	tu.mu.Unlock()

	csp.mu.Lock()
	require.True(t, csp.mu.started)
	csp.mu.Unlock()

	scp.mu.Lock()
	require.True(t, scp.mu.started)
	scp.mu.Unlock()

	// Client writes some MySQL packets.
	recvEventCh := make(chan struct{}, 1)
	errChan := make(chan error, 1)
	go func() {
		<-recvEventCh
		if _, err := server.Write(makeSimplePacket("123456")); err != nil {
			errChan <- err
			return
		}
	}()

	recvEventCh <- struct{}{}
	ret := make([]byte, 30)
	n, err := client.Read(ret)
	require.NoError(t, err)
	require.Equal(t, 11, n)
	l, err := packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 7, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "123456", string(ret[5:11]))
	select {
	case err = <-errChan:
		t.Fatalf("require no error, but got %v", err)
	default:
	}
}

func TestTunnelClose(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx := context.Background()
	rt := runtime.DefaultRuntime()
	for _, withRun := range []bool{true, false} {
		t.Run(fmt.Sprintf("withRun=%t", withRun), func(t *testing.T) {
			f := newTunnel(ctx, rt.Logger(), nil)
			defer f.Close()

			if withRun {
				p1, p2 := net.Pipe()

				cc := newMockClientConn(p1, "t1", clientInfo{}, nil, nil)
				require.NotNil(t, cc)

				sc := newMockServerConn(p2)
				require.NotNil(t, sc)

				err := f.run(cc, sc)
				require.NoError(t, err)
			}

			require.Nil(t, f.ctx.Err())
			f.Close()
			require.EqualError(t, f.ctx.Err(), context.Canceled.Error())
		})
	}
}

func TestTunnelReplaceConn(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	ctx := context.Background()
	clientProxy, client := net.Pipe()
	serverProxy, server := net.Pipe()

	tu := newTunnel(ctx, rt.Logger(), nil)
	defer tu.Close()

	cc := newMockClientConn(clientProxy, "t1", clientInfo{}, nil, tu)
	require.NotNil(t, cc)

	sc := newMockServerConn(serverProxy)
	require.NotNil(t, sc)

	err := tu.run(cc, sc)
	require.NoError(t, err)

	c, s := tu.getConns()
	require.Equal(t, clientProxy, c.Conn)
	require.Equal(t, serverProxy, s.Conn)
	require.NotNil(t, s.msgBuf.bufDst)
	require.Equal(t, proxyTunnelBufferSize,
		cap(c.msgBuf.buf)+cap(s.msgBuf.buf)+s.msgBuf.bufDst.Size(),
		"the budget constant must match concrete tunnel buffer capacities")
	oldWriter := s.msgBuf.bufDst

	csp, scp := tu.getPipes()
	require.NoError(t, csp.pause(ctx))
	require.NoError(t, scp.pause(ctx))

	newServerProxy, newServer := net.Pipe()
	newServerConn := newMySQLConn(
		"server",
		newServerProxy,
		0,
		nil,
		nil,
		false, 0,
	)
	tu.replaceServerConn(
		newServerConn,
		nil,
		false,
	)
	require.Same(t, oldWriter, newServerConn.msgBuf.bufDst,
		"non-sync migration must reuse the writer whose client destination is unchanged")
	require.NoError(t, tu.kickoff())

	go func() {
		_, _ = newServer.Write(makeSimplePacket("123456"))
	}()
	ret := make([]byte, 30)
	n, err := client.Read(ret)
	require.NoError(t, err)
	l, err := packetLen(ret)
	require.NoError(t, err)
	require.Equal(t, 11, n)
	require.Equal(t, 7, int(l))
	require.Equal(t, comQuery, int(ret[4]))
	require.Equal(t, "123456", string(ret[5:11]))

	_, err = server.Write([]byte("closed error"))
	require.Regexp(t, "closed pipe", err)
}

func TestPipeCancelError(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx, cancel := context.WithCancel(context.Background())
	// cancel the context immediately
	cancel()

	clientProxy, serverProxy := net.Pipe()
	defer clientProxy.Close()
	defer serverProxy.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(ctx, logger, newCounterSet())

	cc := newMySQLConn("client", clientProxy, 0, nil, nil, false, 0)
	sc := newMySQLConn("server", serverProxy, 0, nil, nil, false, 0)
	p := tun.newPipe(pipeClientToServer, cc, sc)
	err := p.kickoff(ctx, nil)
	require.EqualError(t, err, context.Canceled.Error())
	p.mu.Lock()
	require.True(t, p.mu.closed)
	p.mu.Unlock()

	p.mu.Lock()
	p.mu.started = true
	p.mu.Unlock()
	require.EqualError(t, p.pause(ctx), errPipeClosed.Error())
}

func TestPipeStart(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientProxy, serverProxy := net.Pipe()
	defer clientProxy.Close()
	defer serverProxy.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(ctx, logger, newCounterSet())

	cc := newMySQLConn("client", clientProxy, 0, nil, nil, false, 0)
	sc := newMySQLConn("server", serverProxy, 0, nil, nil, false, 0)
	p := tun.newPipe(pipeClientToServer, cc, sc)

	errCh := make(chan error)
	go func() {
		errCh <- p.waitReady(ctx)
	}()

	select {
	case <-errCh:
		t.Fatal("expected not started")
	default:
	}

	go func() { _ = p.kickoff(ctx, nil) }()

	var lastErr error
	require.Eventually(t, func() bool {
		select {
		case lastErr = <-errCh:
			return true
		default:
			return false
		}
	}, 10*time.Second, 100*time.Millisecond)
	require.NoError(t, lastErr)
}

func TestPipePauseTimeout(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	clientProxy, serverProxy := net.Pipe()
	defer clientProxy.Close()
	defer serverProxy.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(context.Background(), logger, newCounterSet())

	cc := newMySQLConn("client", clientProxy, 0, nil, nil, false, 0)
	sc := newMySQLConn("server", serverProxy, 0, nil, nil, false, 0)
	p := tun.newPipe(pipeClientToServer, cc, sc)

	p.mu.Lock()
	p.mu.started = true
	p.mu.Unlock()

	start := time.Now()
	err := p.pause(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, time.Since(start), time.Second)
}

func TestPipeStartAndPause(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientProxy, serverProxy := net.Pipe()
	defer clientProxy.Close()
	defer serverProxy.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(ctx, logger, newCounterSet())

	cc := newMySQLConn("client", clientProxy, 0, nil, nil, false, 0)
	sc := newMySQLConn("server", serverProxy, 0, nil, nil, false, 0)
	p := tun.newPipe(pipeClientToServer, cc, sc)

	errCh := make(chan error, 2)
	go func() { errCh <- p.kickoff(ctx, nil) }()
	go func() { errCh <- p.kickoff(ctx, nil) }()
	go func() { errCh <- p.kickoff(ctx, nil) }()
	err := <-errCh
	require.NoError(t, err)
	err = <-errCh
	require.NoError(t, err)

	err = p.waitReady(ctx)
	require.NoError(t, err)
	err = p.pause(ctx)
	require.NoError(t, err)

	err = <-errCh
	require.NoError(t, err)
	p.mu.Lock()
	require.False(t, p.mu.started)
	require.False(t, p.mu.inPreRecv)
	require.False(t, p.mu.paused)
	p.mu.Unlock()

	err = p.pause(ctx)
	require.NoError(t, err)

	p.mu.Lock()
	require.False(t, p.mu.started)
	require.False(t, p.mu.inPreRecv)
	require.False(t, p.mu.paused)
	p.mu.Unlock()
}

func TestCacheQuitDoesNotLeakPostQuitCommandIntoReusedBackend(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientProxy, client := net.Pipe()
	defer clientProxy.Close()
	defer client.Close()
	backendProxy, backend := net.Pipe()
	defer backendProxy.Close()
	defer backend.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	tun := newTunnel(ctx, rt.Logger(), newCounterSet(), withConnCacheEnabled(true))
	clientMySQLConn := newMySQLConn(
		connClientName, clientProxy, 0, tun.reqC, tun.respC, true, 1,
	)
	serverConn := newMySQLConn(
		connServerName, backendProxy, 0, tun.reqC, tun.respC, true, 2,
	)
	csp := tun.newPipe(pipeClientToServer, clientMySQLConn, serverConn)
	scp := tun.newPipe(pipeServerToClient, serverConn, clientMySQLConn)
	tun.mu.Lock()
	tun.mu.clientConn = clientMySQLConn
	tun.mu.serverConn = serverConn
	tun.mu.csp = csp
	tun.mu.scp = scp
	tun.mu.Unlock()

	cached := &killCurrentServerConn{cn: &CNServer{connID: 2, uuid: "cn1"}}
	pushed := make(chan struct{})
	var pushOnce sync.Once
	var sealedAtPush atomic.Bool
	cache := &mockConnCache{
		pushFn: func(cacheKey, ServerConn) bool {
			csp.mu.Lock()
			sealedAtPush.Store(csp.mu.closed && csp.mu.paused)
			csp.mu.Unlock()
			pushOnce.Do(func() { close(pushed) })
			return true
		},
		popFn: func(cacheKey, uint32, []byte, []byte) ServerConn {
			return cached
		},
	}
	cc := &clientConn{
		log:       rt.Logger(),
		tun:       tun,
		sc:        cached,
		connCache: cache,
	}

	eventDone := make(chan error, 1)
	go func() {
		select {
		case event, ok := <-tun.reqC:
			if !ok {
				eventDone <- io.EOF
				return
			}
			eventDone <- cc.HandleEvent(ctx, event, tun.respC)
		case <-ctx.Done():
			eventDone <- context.Cause(ctx)
		}
	}()

	// Force the vulnerable ordering deterministically: if c2s attempts a
	// second send, it cannot forward it until the backend has been published.
	var sendCount atomic.Int32
	csp.testHelper.beforeSend = func() {
		if sendCount.Add(1) == 2 {
			<-pushed
		}
	}
	pipeDone := make(chan error, 1)
	go func() { pipeDone <- csp.kickoff(ctx, scp) }()
	require.NoError(t, csp.waitReady(ctx))

	postQuitCommand := makeSimplePacket("post quit command")
	setConnectionID := makeSimplePacket("set connection id 3")
	staleResponse := makeErrPacket(8)
	freshResponse := makeOKPacket(8)
	backendDone := make(chan error, 1)
	go func() {
		receiver := newMySQLConn("backend", backend, 0, nil, nil, false, 0)
		first, err := receiver.receive()
		if err != nil {
			backendDone <- err
			return
		}
		if bytes.Equal(first, postQuitCommand) {
			staleWritten := make(chan error, 1)
			go func() {
				_, err := backend.Write(staleResponse)
				staleWritten <- err
			}()
			second, err := receiver.receive()
			if err != nil {
				backendDone <- err
				return
			}
			if !bytes.Equal(second, setConnectionID) {
				backendDone <- fmt.Errorf("unexpected command after stale response: %v", second)
				return
			}
			if err := <-staleWritten; err != nil {
				backendDone <- err
				return
			}
		} else if !bytes.Equal(first, setConnectionID) {
			backendDone <- fmt.Errorf("unexpected first backend command: %v", first)
			return
		}
		_, err = backend.Write(freshResponse)
		backendDone <- err
	}()

	combined := append(append([]byte{}, makeQuitPacket()...), postQuitCommand...)
	clientWriteDone := make(chan error, 1)
	go func() {
		// Split immediately before the COM_QUIT command byte. The second write
		// also coalesces the post-QUIT command, covering both fragmentation and
		// the cached-buffer generation race in one deterministic schedule.
		_, err := client.Write(combined[:mysqlHeadLen])
		if err == nil {
			_, err = client.Write(combined[mysqlHeadLen:])
		}
		clientWriteDone <- err
	}()
	select {
	case <-pushed:
	case <-time.After(time.Second):
		t.Fatal("backend was not published after COM_QUIT")
	}
	require.True(t, sealedAtPush.Load(),
		"the old client pipe must be terminal before cache publication")
	require.NoError(t, client.Close())
	select {
	case pipeErr := <-pipeDone:
		require.ErrorIs(t, pipeErr, io.EOF)
		require.Equal(t, codeClientDisconnect, getErrorCode(pipeErr))
	case <-time.After(time.Second):
		t.Fatal("old client pipe did not terminate")
	}
	require.NoError(t, <-clientWriteDone)
	require.NoError(t, <-eventDone)

	reused := cache.Pop(context.Background(), "", 3, nil, nil, clientInfo{})
	require.Same(t, cached, reused)
	_, err := backendProxy.Write(setConnectionID)
	require.NoError(t, err)
	reusedConn := newMySQLConn("reused", backendProxy, 0, nil, nil, false, 0)
	response, err := reusedConn.receive()
	require.NoError(t, err)
	require.Equal(t, freshResponse, response,
		"the reused session must not read a response generated by the old client")
	require.NoError(t, <-backendDone)
}

func TestPipeMultipleStartAndPause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	clientProxy, client := net.Pipe()
	defer clientProxy.Close()
	defer client.Close()
	serverProxy, server := net.Pipe()
	defer serverProxy.Close()
	defer server.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(ctx, logger, newCounterSet())

	cc := newMySQLConn("client", clientProxy, 0, nil, nil, false, 0)
	sc := newMySQLConn("server", serverProxy, 0, nil, nil, false, 0)
	p := tun.newPipe(pipeClientToServer, cc, sc)

	const (
		queryCount  = 100
		concurrency = 200
	)

	buf := new(bytes.Buffer)
	pack := makeSimplePacket("select 1")

	for i := 0; i < queryCount; i++ {
		if i%2 == 0 {
			pack[12] = '1'
		} else {
			pack[12] = '2'
		}
		_, _ = buf.Write(pack)
	}
	go func() {
		_, _ = io.Copy(client, iotest.OneByteReader(buf))
	}()

	packetCh := make(chan []byte, queryCount)
	go func() {
		receiver := newMySQLConn("receiver", server, 0, nil, nil, false, 0)
		for {
			ret, err := receiver.receive()
			if err != nil {
				return
			}
			packetCh <- ret
		}
	}()

	errKickoffCh := make(chan error, concurrency)
	errPauseCh := make(chan error, concurrency)
	for i := 1; i <= concurrency; i++ {
		go func(p *pipe, i int) {
			time.Sleep(jitteredInterval(time.Duration((i*2)+500) * time.Millisecond))
			errKickoffCh <- p.kickoff(ctx, nil)
		}(p, i)
		go func(p *pipe, i int) {
			time.Sleep(jitteredInterval(time.Duration((i*2)+500) * time.Millisecond))
			errPauseCh <- p.pause(ctx)
		}(p, i)
	}

	for i := 0; i < concurrency-1; i++ {
		err := <-errKickoffCh
		require.NoError(t, err)
	}

	var lastErr error
	require.Eventually(t, func() bool {
		select {
		case lastErr = <-errKickoffCh:
			return true
		default:
			_ = p.pause(ctx)
			return false
		}
	}, 10*time.Second, 100*time.Millisecond)
	if lastErr != nil {
		require.EqualError(t, lastErr, errPipeClosed.Error())
	}

	for i := 0; i < concurrency; i++ {
		err := <-errPauseCh
		require.NoError(t, err)
	}

	go func(p *pipe) { _ = p.kickoff(ctx, nil) }(p)

	err := p.waitReady(ctx)
	require.NoError(t, err)

	for i := 0; i < queryCount; i++ {
		p := <-packetCh

		expectedStr := "select 1"
		if i%2 == 1 {
			expectedStr = "select 2"
		}
		require.Equal(t, expectedStr, string(p[5:]))
	}

	err = p.pause(ctx)
	require.NoError(t, err)
}

func jitteredInterval(interval time.Duration) time.Duration {
	return time.Duration(float64(interval) * (0.5 + 0.5*rand.Float64()))
}

func TestCanStartTransfer(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()

	t.Run("not_started", func(t *testing.T) {
		tu := &tunnel{
			logger: logger,
		}
		can := tu.canStartTransfer(false)
		require.False(t, can)
	})

	t.Run("inTransfer", func(t *testing.T) {
		tu := &tunnel{
			logger: logger,
		}
		tu.mu.inTransfer = true
		can := tu.canStartTransfer(false)
		require.False(t, can)
	})

	t.Run("lastCmd", func(t *testing.T) {
		tu := &tunnel{
			logger: logger,
		}
		tu.mu.csp = &pipe{}
		tu.mu.scp = &pipe{}
		tu.mu.started = true
		csp, scp := tu.getPipes()
		now := time.Now()
		csp.mu.lastCmdTime = now.Add(time.Second)
		scp.mu.lastCmdTime = now
		can := tu.canStartTransfer(false)
		require.False(t, can)
	})

	t.Run("inTxn", func(t *testing.T) {
		tu := &tunnel{
			logger: logger,
		}
		tu.mu.scp = &pipe{}
		tu.mu.scp.src = newMySQLConn("", nil, 0, nil, nil, false, 0)
		tu.mu.scp.mu.inTxn = true
		can := tu.canStartTransfer(false)
		require.False(t, can)
	})

	t.Run("ok", func(t *testing.T) {
		tu := &tunnel{
			logger: logger,
		}
		tu.mu.csp = &pipe{}
		tu.mu.scp = &pipe{}
		tu.mu.scp.src = newMySQLConn("", nil, 0, nil, nil, false, 0)
		tu.mu.started = true
		csp, scp := tu.getPipes()
		now := time.Now()
		csp.mu.lastCmdTime = now
		scp.mu.lastCmdTime = now.Add(time.Second)
		can := tu.canStartTransfer(false)
		require.True(t, can)
	})
}

func TestCOMStatisticsPreservesTransferEligibility(t *testing.T) {
	statsRequest := []byte{1, 0, 0, 0, byte(frontend.COM_STATISTICS)}
	closeKnown := []byte{5, 0, 0, 0, byte(frontend.COM_STMT_CLOSE), 1, 0, 0, 0}
	closeUnknown := []byte{5, 0, 0, 0, byte(frontend.COM_STMT_CLOSE), 2, 0, 0, 0}
	pingRequest := []byte{1, 0, 0, 0, byte(frontend.COM_PING)}
	payload := "Uptime: 2  Threads: 1  Questions: 1"
	statsResponse := append([]byte{byte(len(payload)), 0, 0, 1}, payload...)
	errResponse := makeErrPacket(8)
	idleStatus := uint16(frontend.SERVER_QUERY_WAS_SLOW | frontend.SERVER_STATUS_NO_GOOD_INDEX_USED)
	idleOK, activeOK := makeOKPacket(8), makeOKPacket(8)
	binary.LittleEndian.PutUint16(idleOK[7:9], idleStatus)
	binary.LittleEndian.PutUint16(activeOK[7:9], idleStatus|frontend.SERVER_STATUS_IN_TRANS)

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	type exchange struct {
		request, response func([]byte)
		checkState        func(inTxn, inFlight bool)
		checkCache        func(cacheable bool)
		localEvent        func([]byte) IEvent
		tun               *tunnel
	}
	run := func(name string, test func(t *testing.T, wire exchange)) {
		t.Run(name, func(t *testing.T) {
			defer leaktest.AfterTest(t)()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			tun := newTunnel(ctx, rt.Logger(), newCounterSet(), withConnCacheEnabled(true))
			defer tun.Close()

			clientProxy, client := net.Pipe()
			defer client.Close()
			defer clientProxy.Close()
			serverProxy, server := net.Pipe()
			defer server.Close()
			defer serverProxy.Close()
			deadline, _ := ctx.Deadline()
			require.NoError(t, client.SetDeadline(deadline))
			require.NoError(t, server.SetDeadline(deadline))

			cc := newMockClientConn(clientProxy, "t1", clientInfo{}, nil, tun)
			sc := newMockServerConn(serverProxy)
			require.NoError(t, tun.run(cc, sc))
			_, scp := tun.getPipes()

			forward := func(from, to net.Conn, packet []byte) {
				t.Helper()
				_, err := from.Write(packet)
				require.NoError(t, err)
				forwarded := make([]byte, len(packet))
				_, err = io.ReadFull(to, forwarded)
				require.NoError(t, err)
				require.Equal(t, packet, forwarded)
			}
			localEvent := func(packet []byte) IEvent {
				t.Helper()
				_, err := client.Write(packet)
				require.NoError(t, err)
				select {
				case event := <-tun.reqC:
					return event
				case <-ctx.Done():
					t.Fatal("proxy did not intercept the command")
					return nil
				}
			}
			wire := exchange{
				request:  func(packet []byte) { forward(client, server, packet) },
				response: func(packet []byte) { forward(server, client, packet) },
				checkState: func(inTxn, inFlight bool) {
					t.Helper()
					scp.mu.Lock()
					safe := scp.safeToTransferLocked()
					scp.mu.Unlock()
					require.Equal(t, !inTxn, safe, "pipe transaction status")
					require.Equal(t, inFlight, tun.hasInFlightClientRequest(), "request boundary")
					require.Equal(t, !inTxn && !inFlight, tun.canStartTransfer(true), "transfer eligibility")
				},
				checkCache: func(cacheable bool) {
					t.Helper()
					var published ServerConn
					quitHandler := &clientConn{
						log: rt.Logger(),
						tun: tun,
						sc:  sc,
						connCache: &mockConnCache{pushFn: func(_ cacheKey, backend ServerConn) bool {
							published = backend
							return true
						}},
					}
					event := localEvent(makeQuitPacket())
					require.NoError(t, quitHandler.HandleEvent(ctx, event, tun.respC))
					require.Equal(t, cacheable, quitHandler.isConnCached())
					if cacheable {
						require.Same(t, sc, published)
					} else {
						require.Nil(t, published)
					}
				},
				localEvent: localEvent,
				tun:        tun,
			}
			test(t, wire)
		})
	}

	run("silent close then query error, statistics and ping", func(t *testing.T, wire exchange) {
		wire.request(closeKnown)
		wire.request(makeSimplePacket("select invalid"))
		wire.response(errResponse)
		wire.checkState(false, false)
		wire.request(statsRequest)
		wire.response(statsResponse)
		wire.checkState(false, false)
		wire.request(pingRequest)
		wire.response(idleOK)
		wire.checkState(false, false)
	})

	run("silent close then statistics and ping remain cacheable", func(t *testing.T, wire exchange) {
		wire.request(closeKnown)
		wire.request(statsRequest)
		wire.response(statsResponse)
		wire.checkState(false, false)
		wire.request(pingRequest)
		wire.response(idleOK)
		wire.checkState(false, false)
		wire.checkCache(true)
	})

	run("unknown close error before statistics text recovers on ping", func(t *testing.T, wire exchange) {
		wire.request(closeUnknown)
		wire.request(statsRequest)
		// Deliver the unsolicited CLOSE error after STATISTICS was forwarded.
		wire.response(errResponse)
		wire.response(statsResponse)
		wire.checkState(true, false)
		wire.tun.requestBoundary.Lock()
		phase := wire.tun.requestBoundary.phase
		wire.tun.requestBoundary.Unlock()
		require.Equal(t, responsePhaseFirst, phase)
		wire.request(pingRequest)
		wire.response(idleOK)
		wire.checkState(false, false)
	})

	run("pipelined statistics disable transfer and cache reuse", func(t *testing.T, wire exchange) {
		wire.request(statsRequest)
		wire.request(statsRequest)
		wire.response(statsResponse)
		wire.response(statsResponse)
		wire.checkState(true, true)

		// Even a later OK proving the session is idle cannot restore ownership.
		wire.request(pingRequest)
		wire.response(idleOK)
		wire.checkState(false, true)
		wire.tun.requestBoundary.Lock()
		ambiguous := wire.tun.requestBoundary.ambiguous
		wire.tun.requestBoundary.Unlock()
		require.True(t, ambiguous)
		wire.checkCache(false)
	})

	run("statistics preserve an active transaction", func(t *testing.T, wire exchange) {
		wire.request(makeSimplePacket("begin"))
		wire.response(activeOK)
		wire.checkState(true, false)
		wire.request(statsRequest)
		wire.response(statsResponse)
		wire.checkState(true, false)
		wire.request(makeSimplePacket("rollback"))
		wire.response(idleOK)
		wire.checkState(false, false)
	})

	run("proxy consumed command releases its reservation", func(t *testing.T, wire exchange) {
		event := wire.localEvent(makeSimplePacket("kill query 123"))
		event.notify()
		require.IsType(t, &killEvent{}, event)
		wire.request(statsRequest)
		wire.response(statsResponse)
		wire.checkState(false, false)
	})
}

func TestTransferCannotStartClearsInTransferForRetry(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()

	ctx := context.Background()
	cluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{
			{ServiceID: "draining", WorkState: metadata.WorkState_Draining},
		}, nil))
	t.Cleanup(cluster.Close)
	tun := newTunnel(ctx, logger, newCounterSet(), withRebalancer(&rebalancer{mc: cluster}))
	tun.cc = &clientConn{connID: 1}
	tun.mu.started = true
	tun.mu.csp = &pipe{}
	tun.mu.scp = &pipe{}
	tun.mu.scp.src = newMySQLConn("", nil, 0, nil, nil, false, 0)
	tun.mu.scp.mu.inTxn = true

	tun.mu.sc = &mockServerConn{cn: &CNServer{uuid: "draining"}}
	queue := make(chan transferRequest, 1)
	deliver := newTunnelDeliver(queue, logger, nil)
	request := transferRequest{tunnel: tun, source: "draining", typ: transferByScaling}
	deliver.deliver(request)
	require.Len(t, queue, 1)

	queued := <-queue
	require.Equal(t, request, queued)
	require.Error(t, queued.tunnel.transfer(ctx, queued.typ))
	require.True(t, tun.hasTransferIntent())
	defer tun.setTransferIntent(noTransferIntent)

	tun.mu.Lock()
	require.False(t, tun.mu.inTransfer)
	tun.mu.Unlock()

	deliver.deliver(request)
	require.Len(t, queue, 1)
}

func TestTransferSyncInTransferLatch(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	ctx := context.Background()

	t.Run("skip_when_async_transfer_in_progress", func(t *testing.T) {
		tun := newTunnel(ctx, logger, newCounterSet())
		tun.mu.inTransfer = true
		tun.setTransferIntent(transferByRebalance)
		t.Cleanup(func() { tun.setTransferIntent(noTransferIntent) })

		require.NoError(t, tun.transferSync(ctx))

		tun.mu.Lock()
		require.True(t, tun.mu.inTransfer)
		tun.mu.Unlock()
	})

	t.Run("release_when_cannot_start", func(t *testing.T) {
		tun := newTunnel(ctx, logger, newCounterSet())
		tun.mu.started = true
		tun.mu.csp = &pipe{}
		tun.mu.scp = &pipe{}
		tun.mu.scp.src = newMySQLConn("", nil, 0, nil, nil, false, 0)
		tun.mu.scp.mu.inTxn = true
		tun.setTransferIntent(transferByRebalance)
		defer tun.setTransferIntent(noTransferIntent)

		require.Error(t, tun.transferSync(ctx))
		require.True(t, tun.hasTransferIntent())

		tun.mu.Lock()
		require.False(t, tun.mu.inTransfer)
		tun.mu.Unlock()
	})
}

func TestSetTransferIntentUpdatesGaugeOnStateChange(t *testing.T) {
	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()

	tun := newTunnel(context.Background(), logger, newCounterSet())
	before := testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge)

	tun.setTransferIntent(transferByRebalance)
	require.Equal(t, before+1, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))

	tun.setTransferIntent(transferByRebalance)
	require.Equal(t, before+1, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))

	tun.setTransferIntent(noTransferIntent)
	require.Equal(t, before, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))

	tun.setTransferIntent(noTransferIntent)
	require.Equal(t, before, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))
}

func TestPassiveTransferIntentAndClose(t *testing.T) {
	tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet(),
		withRebalancePolicy(RebalancePolicyPassive))
	t.Cleanup(func() { require.NoError(t, tun.Close()) })
	before := testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge)

	tun.setTransferIntent(transferByRebalance)
	require.False(t, tun.hasTransferIntent())
	tun.setTransferIntent(transferByScaling)
	require.True(t, tun.hasTransferIntent())
	require.Equal(t, before+1, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))

	require.NoError(t, tun.Close())
	require.False(t, tun.hasTransferIntent())
	require.Equal(t, before, testutil.ToFloat64(v2.ProxyConnectionsTransferIntentGauge))
}

func TestReplaceServerConn(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx := context.TODO()
	clientProxy, client := net.Pipe()
	serverProxy, _ := net.Pipe()

	rt := runtime.DefaultRuntime()
	tu := newTunnel(ctx, rt.Logger(), nil)
	defer func() {
		require.NoError(t, tu.Close())
	}()

	cc := newMockClientConn(clientProxy, "t1", clientInfo{}, nil, tu)
	require.NotNil(t, cc)

	sc := newMockServerConn(serverProxy)
	require.NotNil(t, sc)

	err := tu.run(cc, sc)
	require.NoError(t, err)

	mysqlCC, mysqlSC := tu.getConns()
	require.Equal(t, clientProxy, mysqlCC.src)
	require.Equal(t, serverProxy, mysqlSC.src)

	csp, scp := tu.getPipes()
	require.NoError(t, csp.pause(ctx))
	require.NoError(t, scp.pause(ctx))

	newServerProxy, newServer := net.Pipe()
	backendSC := newMockServerConn(newServerProxy)
	require.NotNil(t, backendSC)
	limiter := newProtocolMemoryLimiterWithBudget(protocolMemoryBudget{headroomBytes: 1})
	lease, err := limiter.acquire(context.Background(), 1)
	require.NoError(t, err)
	newSC := &protocolMemoryServerConn{ServerConn: backendSC, lease: lease}
	newServerC := newMySQLConn("new-server", newSC.RawConn(), 0, nil, nil, false, 0)
	tu.replaceServerConn(newServerC, newSC, false)
	require.Zero(t, limiter.used.Load(), "replacement must become steady only after tunnel switch")
	_, newMysqlSC := tu.getConns()
	require.Equal(t, newServerC, newMysqlSC)
	require.NoError(t, tu.kickoff())

	go func() {
		_, err := client.Write(makeSimplePacket("select 1"))
		require.NoError(t, err)
	}()

	buf := make([]byte, 30)
	n, err := newServer.Read(buf)
	require.NoError(t, err)
	require.Equal(t, "select 1", string(buf[5:n]))
}

type closeCountingServerConn struct {
	ServerConn
	closes atomic.Int64
}

func (c *closeCountingServerConn) Close() error {
	c.closes.Add(1)
	return c.ServerConn.Close()
}

func TestReplaceServerConnRejectsAfterTunnelClose(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	tu := newTunnel(context.Background(), rt.Logger(), nil)
	require.NoError(t, tu.Close())

	proxySide, peerSide := net.Pipe()
	defer peerSide.Close()
	backend := &closeCountingServerConn{ServerConn: newMockServerConn(proxySide)}
	limiter := newProtocolMemoryLimiterWithBudget(protocolMemoryBudget{headroomBytes: 1})
	lease, err := limiter.acquire(context.Background(), 1)
	require.NoError(t, err)
	newSC := &protocolMemoryServerConn{ServerConn: backend, lease: lease}
	newServerConn := newMySQLConn(
		connServerName,
		newSC.RawConn(),
		0,
		nil,
		nil,
		false,
		0,
	)

	err = tu.replaceServerConn(newServerConn, newSC, false)
	require.ErrorIs(t, err, errPipeClosed)
	require.Equal(t, int64(1), backend.closes.Load(),
		"the unpublished backend must have exactly one terminal cleanup owner")
	require.Zero(t, limiter.used.Load(),
		"rejected publication must release transient protocol memory")
	require.Nil(t, tu.getServerConn())
	_, installed := tu.getConns()
	require.Nil(t, installed, "a closed generation must never publish the replacement wrapper")
}

func TestReplaceServerConnTransfersBufferedWriterWithoutBlockingFlush(t *testing.T) {
	defer leaktest.AfterTest(t)()

	clientProxy, clientPeer := net.Pipe()
	defer clientPeer.Close()
	oldProxy, oldPeer := net.Pipe()
	defer oldPeer.Close()
	newProxy, newPeer := net.Pipe()
	defer newPeer.Close()

	rt := runtime.DefaultRuntime()
	tu := newTunnel(context.Background(), rt.Logger(), nil)
	oldServerConn := newMySQLConn(connServerName, oldProxy, 0, nil, nil, false, 0)
	writer := bufio.NewWriterSize(clientProxy, 64)
	_, err := writer.Write([]byte("pending"))
	require.NoError(t, err)
	oldServerConn.msgBuf.bufDst = writer
	tu.mu.clientConn = newMySQLConn(connClientName, clientProxy, 0, nil, nil, false, 0)
	tu.mu.serverConn = oldServerConn
	tu.mu.sc = newMockServerConn(oldProxy)

	newSC := newMockServerConn(newProxy)
	newServerConn := newMySQLConn(connServerName, newProxy, 0, nil, nil, false, 0)
	result := make(chan error, 1)
	go func() {
		result <- tu.replaceServerConn(newServerConn, newSC, false)
	}()

	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(250 * time.Millisecond):
		// Releasing the socket makes cleanup deterministic even if a future
		// regression reintroduces a blocking Flush under t.mu.
		_ = clientPeer.Close()
		<-result
		t.Fatal("replacement blocked flushing the client data path")
	}
	require.Same(t, writer, newServerConn.msgBuf.bufDst)
	require.Equal(t, len("pending"), writer.Buffered(),
		"ordered buffered bytes must move to the new backend wrapper intact")
	require.NoError(t, tu.Close())
}

func TestCheckTxnStatus(t *testing.T) {
	t.Run("mustOK false", func(t *testing.T) {
		inTxn, ok := checkTxnStatus(nil, false)
		require.True(t, ok)
		require.True(t, inTxn)

		inTxn, ok = checkTxnStatus(makeErrPacket(8), false)
		require.False(t, ok)
		require.True(t, inTxn)

		p1 := makeOKPacket(5)
		value := frontend.SERVER_QUERY_WAS_SLOW | frontend.SERVER_STATUS_NO_GOOD_INDEX_USED
		binary.LittleEndian.PutUint16(p1[7:], value)
		inTxn, ok = checkTxnStatus(p1, false)
		require.True(t, ok)
		require.False(t, inTxn)

		value |= frontend.SERVER_STATUS_IN_TRANS
		binary.LittleEndian.PutUint16(p1[7:], value)
		inTxn, ok = checkTxnStatus(p1, false)
		require.True(t, ok)
		require.True(t, inTxn)
	})

	t.Run("mustOK true", func(t *testing.T) {
		inTxn, ok := checkTxnStatus(nil, true)
		require.True(t, ok)
		require.True(t, inTxn)

		inTxn, ok = checkTxnStatus(makeErrPacket(8), true)
		require.False(t, ok)
		require.True(t, inTxn)

		p1 := makeOKPacket(5)
		value := frontend.SERVER_QUERY_WAS_SLOW | frontend.SERVER_STATUS_NO_GOOD_INDEX_USED
		binary.LittleEndian.PutUint16(p1[7:], value)
		inTxn, ok = checkTxnStatus(p1, true)
		require.True(t, ok)
		require.False(t, inTxn)

		value |= frontend.SERVER_STATUS_IN_TRANS
		binary.LittleEndian.PutUint16(p1[7:], value)
		inTxn, ok = checkTxnStatus(p1, true)
		require.True(t, ok)
		require.True(t, inTxn)

		value ^= frontend.SERVER_STATUS_IN_TRANS
		binary.LittleEndian.PutUint16(p1[7:], value)
		inTxn, ok = checkTxnStatus(p1, true)
		require.True(t, ok)
		require.False(t, inTxn)

		p1[3] = 4
		inTxn, ok = checkTxnStatus(p1, false)
		require.True(t, ok)
		require.True(t, inTxn)

		inTxn, ok = checkTxnStatus(p1, true)
		require.True(t, ok)
		require.False(t, inTxn)
	})
}

func makeLegacyEOFPacket(status uint16) []byte {
	msg := make([]byte, 9)
	msg[0] = 5
	msg[3] = 1
	msg[4] = 0xfe
	binary.LittleEndian.PutUint16(msg[7:9], status)
	return msg
}

func makeDeprecatedEOFPacket(status uint16) []byte {
	msg := make([]byte, 12)
	msg[0] = 8
	msg[3] = 1
	msg[4] = 0xfe
	// affected rows and last insert ID are both zero-length-encoded integers.
	binary.LittleEndian.PutUint16(msg[7:9], status)
	return msg
}

func makePrepareOKPacket(columns, params uint16) []byte {
	msg := make([]byte, 16)
	msg[0] = 12
	msg[3] = 1
	msg[4] = 0
	binary.LittleEndian.PutUint32(msg[5:9], 1)
	binary.LittleEndian.PutUint16(msg[9:11], columns)
	binary.LittleEndian.PutUint16(msg[11:13], params)
	return msg
}

func TestTunnelRequestBoundaryTracker(t *testing.T) {
	t.Run("invalid and response-free packets", func(t *testing.T) {
		var nilTunnel *tunnel
		nilTunnel.trackClientRequest(nil)
		nilTunnel.trackServerResponse(nil)

		tun := &tunnel{}
		tun.trackClientRequest(nil)
		nonCommand := makeSimplePacket("continuation")
		nonCommand[3] = 1
		tun.trackClientRequest(nonCommand)
		for _, cmd := range []frontend.CommandType{
			frontend.COM_QUIT,
			frontend.COM_STMT_SEND_LONG_DATA,
			frontend.COM_STMT_CLOSE,
		} {
			packet := makeSimplePacket("no response")
			packet[4] = byte(cmd)
			tun.trackClientRequest(packet)
		}
		blocked, pending := tun.cacheReuseStatus()
		require.False(t, blocked)
		require.True(t, pending)
		tun.trackClientRequest(makeSimplePacket("select 1"))
		tun.trackServerResponse(makeOKPacket(8))
		blocked, pending = tun.cacheReuseStatus()
		require.False(t, blocked)
		require.False(t, pending, "a later CN response confirms the silent commands")
	})

	t.Run("error response", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("select invalid"))
		tun.trackServerResponse(makeErrPacket(8))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("simple OK", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("insert into t values (1)"))
		require.True(t, tun.hasInFlightClientRequest())
		tun.trackServerResponse(makeOKPacket(8))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("multi-result OK", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("call p()"))
		intermediate := makeOKPacket(8)
		binary.LittleEndian.PutUint16(intermediate[7:9], frontend.SERVER_MORE_RESULTS_EXISTS)
		tun.trackServerResponse(intermediate)
		require.True(t, tun.hasInFlightClientRequest())
		tun.trackServerResponse(makeOKPacket(8))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("legacy result EOF", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("select 1"))
		tun.trackServerResponse(makeSimplePacket("column count"))
		tun.trackServerResponse(makeLegacyEOFPacket(0))
		require.True(t, tun.hasInFlightClientRequest(), "the column EOF is not terminal")
		tun.trackServerResponse(makeSimplePacket("row"))
		tun.trackServerResponse(makeLegacyEOFPacket(0))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("deprecated EOF result", func(t *testing.T) {
		tun := &tunnel{clientDeprecatesEOF: true}
		tun.trackClientRequest(makeSimplePacket("select 1"))
		tun.trackServerResponse(makeSimplePacket("column count"))
		tun.trackServerResponse(makeSimplePacket("row"))
		tun.trackServerResponse(makeDeprecatedEOFPacket(0))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("prepared statement metadata", func(t *testing.T) {
		tun := &tunnel{}
		prepare := makeSimplePacket("select ?")
		prepare[4] = byte(frontend.COM_STMT_PREPARE)
		tun.trackClientRequest(prepare)
		tun.trackServerResponse(makePrepareOKPacket(1, 1))
		for i := 0; i < 3; i++ {
			tun.trackServerResponse(makeSimplePacket("metadata"))
			require.True(t, tun.hasInFlightClientRequest())
		}
		tun.trackServerResponse(makeSimplePacket("metadata"))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("prepared statement without metadata", func(t *testing.T) {
		tun := &tunnel{}
		prepare := makeSimplePacket("do 1")
		prepare[4] = byte(frontend.COM_STMT_PREPARE)
		tun.trackClientRequest(prepare)
		tun.trackServerResponse(makePrepareOKPacket(0, 0))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("deprecated prepared metadata", func(t *testing.T) {
		tun := &tunnel{clientDeprecatesEOF: true}
		prepare := makeSimplePacket("select ?")
		prepare[4] = byte(frontend.COM_STMT_PREPARE)
		tun.trackClientRequest(prepare)
		tun.trackServerResponse(makePrepareOKPacket(1, 1))
		tun.trackServerResponse(makeSimplePacket("parameter"))
		require.True(t, tun.hasInFlightClientRequest())
		tun.trackServerResponse(makeSimplePacket("column"))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("local infile", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("load data local infile"))
		request := makeSimplePacket("file name")
		request[4] = 0xfb
		tun.trackServerResponse(request)
		tun.trackServerResponse(makeSimplePacket("not terminal"))
		require.True(t, tun.hasInFlightClientRequest())
		tun.trackServerResponse(makeOKPacket(8))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("single-packet and EOF commands", func(t *testing.T) {
		statistics := makeSimplePacket("statistics")
		statistics[4] = byte(frontend.COM_STATISTICS)
		tun := &tunnel{}
		tun.trackClientRequest(statistics)
		tun.trackServerResponse(makeSimplePacket("uptime"))
		require.False(t, tun.hasInFlightClientRequest())

		fieldList := makeSimplePacket("fields")
		fieldList[4] = byte(frontend.COM_FIELD_LIST)
		tun.trackClientRequest(fieldList)
		tun.trackServerResponse(makeLegacyEOFPacket(0))
		require.False(t, tun.hasInFlightClientRequest())

		tun.clientDeprecatesEOF = true
		tun.trackClientRequest(fieldList)
		tun.trackServerResponse(makeDeprecatedEOFPacket(0))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("statistics error releases its reservation and preserves status", func(t *testing.T) {
		tun := &tunnel{}
		statistics := []byte{1, 0, 0, 0, byte(frontend.COM_STATISTICS)}
		require.True(t, tun.trackClientRequest(statistics))
		require.True(t, tun.trackServerResponse(makeErrPacket(8)))
		require.False(t, tun.hasInFlightClientRequest())
	})

	t.Run("discard locally consumed request", func(t *testing.T) {
		tun := &tunnel{}
		kill := makeSimplePacket("kill query 123")
		require.True(t, tun.trackClientRequest(kill))
		tun.discardConsumedRequest()
		require.False(t, tun.hasInFlightClientRequest())
		require.Zero(t, tun.requestBoundary.command)
		require.Equal(t, responsePhaseFirst, tun.requestBoundary.phase)

		require.True(t, tun.trackClientRequest(kill))
		require.False(t, tun.trackClientRequest(makeSimplePacket("select 1")))
		tun.discardConsumedRequest()
		require.True(t, tun.requestBoundary.ambiguous)
		require.True(t, tun.requestBoundary.inFlight)
		require.True(t, tun.hasInFlightClientRequest())
	})

	t.Run("pipelined commands stay non-cacheable", func(t *testing.T) {
		tun := &tunnel{}
		require.True(t, tun.trackClientRequest(makeSimplePacket("select 1")))
		require.False(t, tun.trackClientRequest(makeSimplePacket("select 2")))
		require.False(t, tun.trackServerResponse(makeOKPacket(8)))
		require.False(t, tun.trackServerResponse(makeOKPacket(8)))
		require.True(t, tun.requestBoundary.ambiguous)
		require.True(t, tun.hasInFlightClientRequest())
	})

	t.Run("malformed OK stays conservative", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("insert"))
		tun.trackServerResponse(makeOKPacket(1))
		require.True(t, tun.hasInFlightClientRequest())
	})

	t.Run("coalesced packets cannot borrow framing", func(t *testing.T) {
		tun := &tunnel{}
		tun.trackClientRequest(makeSimplePacket("insert"))
		coalesced := append([]byte{0, 0, 0, 1}, makeErrPacket(8)...)
		tun.trackServerResponse(coalesced)
		require.True(t, tun.hasInFlightClientRequest(),
			"an empty first packet must not borrow the next packet's type byte")

		coalesced = append(makeOKPacket(8), makeErrPacket(8)...)
		tun.trackServerResponse(coalesced)
		require.False(t, tun.hasInFlightClientRequest())
	})
}

func TestStatisticsWriteFailureReleasesQueuedQuit(t *testing.T) {
	t.Run("write failure", func(t *testing.T) { testStatisticsTransferFailure(t, false) })
	t.Run("cancel before transfer", func(t *testing.T) { testStatisticsTransferFailure(t, true) })
}

func testStatisticsTransferFailure(t *testing.T, cancelAfterWrite bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		tun := newTunnel(t.Context(), runtime.DefaultRuntime().Logger(), newCounterSet())
		defer tun.Close()
		proxy, client := net.Pipe()
		defer proxy.Close()
		defer client.Close()
		sink := &migrationPacketSink{}
		downstream := newMySQLConn(connClientName, proxy, 0, nil, nil, false, 1)
		upstream := newMySQLConn(connServerName, sink, 0, nil, nil, false, 2)
		response := append([]byte{9, 0, 0, 1}, "Uptime: 2"...)
		upstream.src = bytes.NewReader(response)
		downstream.src = bytes.NewReader([]byte{1, 0, 0, 0, byte(frontend.COM_QUIT)})
		csp := tun.newPipe(pipeClientToServer, downstream, upstream)
		scp := tun.newPipe(pipeServerToClient, upstream, downstream)
		require.True(t, tun.trackClientRequest([]byte{1, 0, 0, 0, byte(frontend.COM_STATISTICS)}))
		tun.setTransferIntent(transferByRebalance)
		reply := make(chan error, 1)
		ctx, cancel := context.WithCancel(tun.ctx)
		defer cancel()
		go func() { reply <- scp.kickoff(ctx, csp) }()
		synctest.Wait() // The response owns the transfer barrier and is blocked writing to the client.
		require.False(t, tun.hasInFlightClientRequest())
		require.Empty(t, reply)
		quit := make(chan error, 1)
		go func() { quit <- csp.kickoff(tun.ctx, scp) }()
		synctest.Wait()
		require.True(t, tun.hasExpectedClientQuit())
		require.Empty(t, quit, "QUIT bypassed the transfer barrier")

		want := io.ErrClosedPipe
		if cancelAfterWrite {
			// Cancel just the response pipe while the write is blocked. Let
			// the write succeed so cancellation wins before transferSync.
			cancel()
			buf := make([]byte, len(response))
			_, err := io.ReadFull(client, buf)
			require.NoError(t, err)
			require.Equal(t, response, buf)
			want = context.Canceled
		} else {
			require.NoError(t, client.Close())
		}
		synctest.Wait()
		require.ErrorIs(t, <-reply, want)
		require.Len(t, quit, 1, "failed response stranded QUIT at the transfer barrier")
		require.NoError(t, <-quit)
		require.Empty(t, sink.data.Bytes(), "QUIT reached the backend after a failed response")
	})
}

func TestPipeTracksFragmentedTerminalResponse(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backendProxy, backend := net.Pipe()
	defer backendProxy.Close()
	defer backend.Close()
	clientProxy, client := net.Pipe()
	defer clientProxy.Close()
	defer client.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	tun := newTunnel(ctx, rt.Logger(), newCounterSet())
	backendConn := newMySQLConn(connServerName, backendProxy, 0, nil, nil, false, 1)
	clientConn := newMySQLConn(connClientName, clientProxy, 0, nil, nil, false, 2)
	scp := tun.newPipe(pipeServerToClient, backendConn, clientConn)
	csp := tun.newPipe(pipeClientToServer, clientConn, backendConn)
	tun.trackClientRequest(makeSimplePacket("insert"))

	pipeDone := make(chan error, 1)
	go func() { pipeDone <- scp.kickoff(ctx, csp) }()
	require.NoError(t, scp.waitReady(ctx))

	ok := makeOKPacket(8)
	writeDone := make(chan error, 1)
	go func() {
		if _, err := backend.Write(ok[:mysqlHeadLen]); err != nil {
			writeDone <- err
			return
		}
		_, err := backend.Write(ok[mysqlHeadLen:])
		writeDone <- err
	}()
	got := make([]byte, len(ok))
	_, err := io.ReadFull(client, got)
	require.NoError(t, err)
	require.Equal(t, ok, got)
	require.NoError(t, <-writeDone)
	require.False(t, tun.hasInFlightClientRequest(),
		"a response split immediately after its header must still close the request boundary")

	require.NoError(t, backend.Close())
	select {
	case err := <-pipeDone:
		require.ErrorIs(t, err, io.EOF)
	case <-time.After(time.Second):
		t.Fatal("server-to-client pipe did not stop")
	}
}

func Test_transfer(t *testing.T) {
	defer leaktest.AfterTest(t)()

	ctx, cancel := context.WithCancel(context.Background())
	// cancel the context immediately
	cancel()

	clientProxy, serverProxy := net.Pipe()
	defer clientProxy.Close()
	defer serverProxy.Close()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)
	logger := rt.Logger()
	tun := newTunnel(ctx, logger, newCounterSet())

	tun.mu.Lock()
	tun.mu.started = true
	tun.mu.Unlock()

	p1 := &pipe{}
	p1.src = &MySQLConn{
		Conn: clientProxy,
	}
	p1.mu.cond = sync.NewCond(&p1.mu)
	p1.mu.started = true

	tun.mu.Lock()
	tun.mu.scp = p1
	tun.mu.Unlock()

	p2 := &pipe{}
	p2.src = &MySQLConn{
		Conn: serverProxy,
	}
	p2.mu.cond = sync.NewCond(&p2.mu)
	p2.mu.started = true

	tun.mu.Lock()
	tun.mu.csp = p2
	tun.mu.Unlock()

	///test 1
	err := tun.transfer(ctx, transferByRebalance)
	assert.Error(t, err)

	///test 2
	p2.mu.Lock()
	p2.mu.started = false
	p2.mu.Unlock()
	err = tun.transfer(ctx, transferByRebalance)
	assert.Error(t, err)

	///test 3
	p2.mu.Lock()
	p2.mu.started = false
	p2.mu.Unlock()
	p1.mu.Lock()
	p1.mu.started = false
	p1.mu.Unlock()
	err = tun.transfer(ctx, transferByRebalance)
	assert.NoError(t, err)

	// The restarted pipes report cancellation and may close the tunnel
	// after transfer returns.
	require.Eventually(t, func() bool {
		tun.mu.Lock()
		defer tun.mu.Unlock()
		return tun.mu.closed
	}, time.Second, time.Millisecond)
	require.NoError(t, tun.transferSync(ctx))
	tun.mu.Lock()
	inTransfer := tun.mu.inTransfer
	tun.mu.Unlock()
	require.False(t, inTransfer)
}

func TestTransferSync_SkipCachePopOnMigration(t *testing.T) {
	defer leaktest.AfterTest(t)()

	rt := runtime.DefaultRuntime()
	runtime.SetupServiceBasedRuntime("", rt)

	ctx := context.Background()
	tun := newTunnel(ctx, rt.Logger(), newCounterSet())
	cache := &popCountConnCache{}

	cc := &clientConn{
		ctx:        ctx,
		log:        rt.Logger(),
		router:     &routeErrRouter{errMsg: "route failed in transfer"},
		mysqlProto: &frontend.MysqlProtocolImpl{},
		connCache:  cache,
	}

	serverProxy, server := net.Pipe()
	defer serverProxy.Close()
	defer server.Close()
	source := &migrationUserLockQueryClient{
		userLevelLockReleaseSupported: true,
		userDefinedVars:               []byte{1},
	}
	cluster := clusterservice.NewMOCluster("", nil, 0, clusterservice.WithDisableRefresh(),
		clusterservice.WithServices([]metadata.CNService{
			{ServiceID: "source", SQLAddress: serverProxy.RemoteAddr().String(), QueryAddress: "query"},
		}, nil))
	defer cluster.Close()
	cc.queryClient, cc.moCluster = source, cluster

	tun.cc = cc
	tun.mu.started = true
	tun.mu.serverConn = newMySQLConn(
		connServerName,
		serverProxy,
		0,
		tun.reqC,
		tun.respC,
		false,
		0,
	)
	tun.mu.scp = &pipe{}
	tun.mu.csp = &pipe{}
	now := time.Now()
	tun.mu.csp.mu.lastCmdTime = now
	tun.mu.scp.mu.lastCmdTime = now.Add(time.Second)

	tun.setTransferIntent(transferByRebalance)
	err := tun.transferSync(ctx)
	require.ErrorContains(t, err, "route failed in transfer")
	require.Equal(t, 1, source.sourceCalls)
	require.Equal(t, 0, cache.popCount)
}
