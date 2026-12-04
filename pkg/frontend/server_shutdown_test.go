// Copyright 2024 Matrix Origin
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

package frontend

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/config"
	"github.com/matrixorigin/matrixone/pkg/queryservice"
	"github.com/stretchr/testify/require"
)

type shutdownTestBase struct {
	MockBaseService
	id       string
	sessions *queryservice.SessionManager
}

func (b *shutdownTestBase) ID() string                               { return b.id }
func (b *shutdownTestBase) SessionMgr() *queryservice.SessionManager { return b.sessions }

type shutdownTestListener struct {
	net.Listener
	entered, release, finished chan struct{}
	once                       sync.Once
}
type shutdownTestConn struct {
	net.Conn
	listener *shutdownTestListener
}

func (l *shutdownTestListener) Accept() (net.Conn, error) {
	c, e := l.Listener.Accept()
	if e != nil {
		return nil, e
	}
	return &shutdownTestConn{Conn: c, listener: l}, nil
}
func (c *shutdownTestConn) Write(p []byte) (int, error) {
	c.listener.once.Do(func() { close(c.listener.entered) })
	<-c.listener.release
	n, e := c.Conn.Write(p)
	close(c.listener.finished)
	return n, e
}

type preRegistrationListener struct {
	net.Listener
	reading chan struct{}
}

func (l *preRegistrationListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &preRegistrationConn{Conn: conn, reading: l.reading}, nil
}

type preRegistrationConn struct {
	net.Conn
	reading chan struct{}
	once    sync.Once
}

func (c *preRegistrationConn) Read(p []byte) (int, error) {
	c.once.Do(func() { close(c.reading) })
	return c.Conn.Read(p)
}

func TestMOServerStopClosesPreRegistrationConnection(t *testing.T) {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	pu.SV.ProxyEnabled = true
	base := &shutdownTestBase{id: t.Name(), sessions: queryservice.NewSessionManager()}
	mo := NewMOServer(context.Background(), "127.0.0.1:0", pu, nil, base)
	listener := &preRegistrationListener{Listener: mo.listeners[0], reading: make(chan struct{})}
	mo.listeners[0] = listener
	require.NoError(t, mo.Start())
	conn, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer conn.Close()
	select {
	case <-listener.reading:
	case <-time.After(3 * time.Second):
		t.Fatal("proxy setup did not read the accepted connection")
	}
	mo.rm.mu.RLock()
	registered := len(mo.rm.clients)
	mo.rm.mu.RUnlock()
	require.Zero(t, registered)
	stopped := make(chan error, 1)
	go func() { stopped <- mo.Stop() }()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("stop did not close the pre-registration socket")
	}
}

func TestMOServerStopDrainsManualSQLTaskBeforeClosingListener(t *testing.T) {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	base := &shutdownTestBase{id: t.Name(), sessions: queryservice.NewSessionManager()}
	mo := NewMOServer(context.Background(), "127.0.0.1:0", pu, nil, base)
	address := mo.listeners[0].Addr().String()
	require.NoError(t, mo.Start())
	taskCtx, finish, err := mo.rm.startSQLTask(context.Background())
	require.NoError(t, err)
	var finishOnce sync.Once
	finishTask := func() { finishOnce.Do(finish) }
	defer finishTask()

	stopped := make(chan error, 1)
	go func() { stopped <- mo.Stop() }()
	select {
	case <-taskCtx.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("manual task was not canceled")
	}
	_, _, err = mo.rm.startSQLTask(context.Background())
	require.Error(t, err)

	// A task's storage may open a new SQL connection to this same frontend.
	// The handshake must still succeed while the task records its outcome.
	conn, err := net.DialTimeout("tcp", address, 3*time.Second)
	require.NoError(t, err)
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	var greeting [128]byte
	n, err := conn.Read(greeting[:])
	require.NoError(t, err)
	require.Positive(t, n)
	require.NoError(t, conn.Close())
	select {
	case <-stopped:
		t.Fatal("frontend stopped before the task finalized")
	default:
	}
	finishTask()
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(3 * time.Second):
		t.Fatal("frontend did not stop after task finalization")
	}
}

// The gate represents code in an admitted handler that has not yet reached its cleanup.
func TestMOServerStopJoinsConnectionHandler(t *testing.T) {
	pu := config.NewParameterUnit(&config.FrontendParameters{}, nil, nil, nil)
	pu.SV.SetDefaultValues()
	base := &shutdownTestBase{id: t.Name(), sessions: queryservice.NewSessionManager()}
	mo := NewMOServer(context.Background(), "127.0.0.1:0", pu, nil, base)
	listener := &shutdownTestListener{Listener: mo.listeners[0], entered: make(chan struct{}), release: make(chan struct{}), finished: make(chan struct{})}
	mo.listeners[0] = listener
	require.NoError(t, mo.Start())
	c, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	defer c.Close()
	select {
	case <-listener.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("connection handler did not enter")
	}
	result := make(chan error, 2)
	go func() { result <- mo.Stop() }()
	early := 0
	select {
	case <-result:
		early++
	case <-time.After(200 * time.Millisecond):
	}
	go func() { result <- mo.Stop() }()
	select {
	case <-result:
		early++
	case <-time.After(200 * time.Millisecond):
	}
	close(listener.release)
	for i := early; i < 2; i++ {
		select {
		case <-result:
		case <-time.After(3 * time.Second):
			t.Fatal("stop did not finish after handler released")
		}
	}
	select {
	case <-listener.finished:
	case <-time.After(3 * time.Second):
		t.Fatal("connection handler did not finish")
	}
	if early != 0 {
		t.Errorf("%d Stop calls returned before the connection handler left", early)
	}
}
