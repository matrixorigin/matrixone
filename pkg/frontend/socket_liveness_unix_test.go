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

//go:build darwin || linux

package frontend

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/matrixorigin/matrixone/pkg/config"
)

func TestMigrationFallbackPeerDisconnectMonitor(t *testing.T) {
	for _, disconnected := range []bool{false, true} {
		name := "connected peer resumes after cleanup"
		if disconnected {
			name = "disconnected peer cancels pending request"
		}
		t.Run(name, func(t *testing.T) {
			server, client := tcpConnectionPair(t)
			t.Cleanup(func() { _ = server.Close(); _ = client.Close() })
			ses := newTestSession(t, gomock.NewController(t))
			routine := NewRoutine(context.Background(), ses.GetResponser().MysqlRrWr(), getPu("").SV)
			routine.setSession(ses)
			conn := &Conn{id: 34317, conn: server, remoteAddr: "loopback", livenessProbe: newSocketLivenessProbe(server)}
			rm := &RoutineManager{ctx: context.Background(), clients: map[*Conn]*Routine{conn: routine},
				routinesByConnID: map[uint32]*Routine{34317: routine}}
			ses.setRoutineManager(rm)
			ses.setRoutine(routine)
			_, ok := routine.mc.beginExportWithContext(context.Background())
			require.True(t, ok)
			var finish sync.Once
			done := make(chan error, 1)
			t.Cleanup(func() {
				finish.Do(routine.mc.endOperation)
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("handler did not finish")
				}
				ses.Close()
				routine.cancelRoutineFunc()
			})
			waiting := make(chan struct{})
			routine.mc.exportRequestWaitHook = func(context.Context) { close(waiting) }
			go func() { done <- rm.Handler(conn, []byte{byte(COM_PING)}) }()
			select {
			case <-waiting:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not reach export admission wait")
			}
			require.Zero(t, routine.requestStartedAt.Load(), "waiting must not claim an executing request")
			require.NotZero(t, routine.mc.exportRequestStartedAt.Load())
			if disconnected {
				require.NoError(t, client.(*net.TCPConn).SetLinger(0))
				require.NoError(t, client.Close())
				require.Eventually(t, func() bool {
					closed, err := connectionPeerClosed(conn)
					return err == nil && closed
				}, 3*time.Second, time.Millisecond)
			}
			rm.cancelDisconnectedRequests(time.Now(), 0, connectionPeerClosed)
			if disconnected {
				select {
				case err := <-done:
					require.Error(t, err)
					require.Zero(t, routine.mc.exportRequestStartedAt.Load())
					done <- err // leave the completion for cleanup
				case <-time.After(3 * time.Second):
					t.Fatal("disconnect monitor did not wake the pending handler")
				}
				routine.mc.Lock()
				inProgress, requestInProgress := routine.mc.inProgress, routine.mc.requestInProgress
				routine.mc.Unlock()
				require.True(t, inProgress, "disconnect must not release export ownership")
				require.False(t, requestInProgress, "disconnected request must not own the session")
			} else {
				select {
				case err := <-done:
					t.Fatalf("live request returned before export cleanup: %v", err)
				default:
				}
				finish.Do(routine.mc.endOperation)
				select {
				case err := <-done:
					require.NoError(t, err)
					done <- err
				case <-time.After(3 * time.Second):
					t.Fatal("live request did not resume after export cleanup")
				}
			}
		})
	}
}

func tcpConnectionPair(t testing.TB) (net.Conn, net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	accepted := make(chan net.Conn, 1)
	acceptErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			acceptErr <- err
			return
		}
		accepted <- conn
	}()

	client, err := net.Dial("tcp", listener.Addr().String())
	require.NoError(t, err)
	select {
	case server := <-accepted:
		return server, client
	case err := <-acceptErr:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("timed out accepting test TCP connection")
	}
	return nil, nil
}

func tcpConnectionPairs(t testing.TB, count int) ([]net.Conn, []net.Conn) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	servers := make([]net.Conn, 0, count)
	clients := make([]net.Conn, 0, count)
	t.Cleanup(func() {
		for _, conn := range servers {
			_ = conn.Close()
		}
		for _, conn := range clients {
			_ = conn.Close()
		}
	})

	accepted := make(chan net.Conn, count)
	acceptErr := make(chan error, 1)
	go func() {
		for range count {
			conn, err := listener.Accept()
			if err != nil {
				acceptErr <- err
				return
			}
			accepted <- conn
		}
	}()

	for range count {
		client, err := net.Dial("tcp", listener.Addr().String())
		require.NoError(t, err)
		clients = append(clients, client)
	}
	for range count {
		select {
		case server := <-accepted:
			servers = append(servers, server)
		case err := <-acceptErr:
			require.NoError(t, err)
		}
	}
	return servers, clients
}

func TestConnectionPeerClosedDoesNotConsumeProtocolBytes(t *testing.T) {
	server, client := tcpConnectionPair(t)
	t.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})

	closed, err := rawConnectionPeerClosed(server)
	require.NoError(t, err)
	require.False(t, closed)

	_, err = client.Write([]byte{0x2a})
	require.NoError(t, err)
	closed, err = rawConnectionPeerClosed(server)
	require.NoError(t, err)
	require.False(t, closed)

	require.NoError(t, server.SetReadDeadline(time.Now().Add(time.Second)))
	var payload [1]byte
	_, err = server.Read(payload[:])
	require.NoError(t, err)
	require.Equal(t, byte(0x2a), payload[0], "socket probe consumed a protocol byte")
}

func TestConnectionPeerClosedDetectsDisconnect(t *testing.T) {
	server, client := tcpConnectionPair(t)
	t.Cleanup(func() { _ = server.Close() })

	require.NoError(t, client.Close())
	require.Eventually(t, func() bool {
		closed, err := rawConnectionPeerClosed(server)
		return err == nil && closed
	}, time.Second, time.Millisecond)
}

func TestConnectionPeerClosedDetectsDisconnectBehindUnreadBytes(t *testing.T) {
	server, client := tcpConnectionPair(t)
	t.Cleanup(func() { _ = server.Close() })

	_, err := client.Write([]byte{0x2a})
	require.NoError(t, err)
	require.NoError(t, client.Close())
	require.Eventually(t, func() bool {
		closed, err := rawConnectionPeerClosed(server)
		return err == nil && closed
	}, time.Second, time.Millisecond)
}

func TestConnectionPeerClosedUnwrapsTLS(t *testing.T) {
	server, client := tcpConnectionPair(t)
	t.Cleanup(func() { _ = server.Close() })
	tlsServer := tls.Server(server, &tls.Config{})

	require.NoError(t, client.Close())
	require.Eventually(t, func() bool {
		closed, err := rawConnectionPeerClosed(tlsServer)
		return err == nil && closed
	}, time.Second, time.Millisecond)
}

func TestConnectionPeerClosedNilConnection(t *testing.T) {
	closed, err := rawConnectionPeerClosed(nil)
	require.NoError(t, err)
	require.True(t, closed)
}

func TestConnectionPeerClosedRefreshesProbeWhenConnChanges(t *testing.T) {
	firstServer, firstClient := tcpConnectionPair(t)
	secondServer, secondClient := tcpConnectionPair(t)
	t.Cleanup(func() {
		_ = firstServer.Close()
		_ = firstClient.Close()
		_ = secondServer.Close()
	})

	conn := &Conn{
		conn:          firstServer,
		livenessProbe: newSocketLivenessProbe(firstServer),
	}
	conn.UseConn(secondServer)
	require.NoError(t, secondClient.Close())
	require.Eventually(t, func() bool {
		closed, err := connectionPeerClosed(conn)
		return err == nil && closed
	}, time.Second, time.Millisecond)
}

func TestConnectionPeerClosedAfterBufferedTLSUpgrade(t *testing.T) {
	serverRaw, clientRaw := tcpConnectionPair(t)
	t.Cleanup(func() {
		_ = serverRaw.Close()
		_ = clientRaw.Close()
	})

	sv, err := getSystemVariables("test/system_vars_config.toml")
	require.NoError(t, err)
	pu := config.NewParameterUnit(sv, nil, nil, nil)
	allocator := NewLeakCheckAllocator()
	conn, err := NewIOSessionWithOptions(
		serverRaw,
		pu,
		"",
		WithIOSessionAllocator(allocator),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		require.True(t, allocator.CheckBalance())
	})

	certificate := newTestTLSCertificate(t)
	clientTLS := tls.Client(&prefixWriteConn{
		Conn:   clientRaw,
		prefix: makePacket(bytes.Repeat([]byte{0x01}, 32), 1),
	}, &tls.Config{
		InsecureSkipVerify: true, // test certificate is intentionally self-signed
		MinVersion:         tls.VersionTLS12,
	})
	serverRaw.SetDeadline(time.Now().Add(5 * time.Second))
	clientRaw.SetDeadline(time.Now().Add(5 * time.Second))
	clientHandshake := make(chan error, 1)
	go func() {
		clientHandshake <- clientTLS.Handshake()
	}()

	payload, err := conn.Read()
	require.NoError(t, err)
	require.Equal(t, bytes.Repeat([]byte{0x01}, 32), payload)
	tlsConn := tls.Server(conn.connForTLS(), &tls.Config{
		Certificates: []tls.Certificate{certificate},
		MinVersion:   tls.VersionTLS12,
	})
	require.NotSame(t, serverRaw, tlsConn.NetConn())
	require.NoError(t, tlsConn.Handshake())
	require.NoError(t, <-clientHandshake)
	conn.UseConn(tlsConn)

	// Close the raw client socket instead of sending TLS close_notify. The
	// liveness probe must still reach the TCP socket through both TLS and the
	// buffered handshake wrapper and observe the peer FIN.
	require.NoError(t, clientRaw.Close())
	require.Eventually(t, func() bool {
		closed, err := connectionPeerClosed(conn)
		return err == nil && closed
	}, time.Second, time.Millisecond)
}

func BenchmarkRoutineManagerClientDisconnectProbe(b *testing.B) {
	server, client := tcpConnectionPair(b)
	b.Cleanup(func() {
		_ = server.Close()
		_ = client.Close()
	})
	now := time.Now()

	for _, population := range []struct {
		name        string
		connections int
		distinctFDs bool
	}{
		{name: "10k-distinct-fds", connections: 10_000, distinctFDs: true},
		{name: "10k-shared-fd", connections: 10_000},
		{name: "100k-shared-fd", connections: 100_000},
	} {
		connections := population.connections
		probeConnections := []net.Conn{server}
		if population.distinctFDs {
			// Use distinct live TCP sockets for the realistic population. The
			// shared-fd cases isolate the bounded scan and exact syscall count; the
			// 100k upper bound cannot use one loopback destination because it does
			// not supply 100k distinct ephemeral client ports.
			probeConnections, _ = tcpConnectionPairs(b, connections)
		}
		for _, activePercent := range []int{0, 1, 10, 100} {
			b.Run(fmt.Sprintf("%s/active=%d%%", population.name, activePercent), func(b *testing.B) {
				active := connections * activePercent / 100
				rm := &RoutineManager{clients: make(map[*Conn]*Routine, connections)}
				for i := 0; i < connections; i++ {
					routine := &Routine{}
					if i < active {
						routine.requestStartedAt.Store(clientRequestClockValue(now))
					}
					rawConn := probeConnections[i%len(probeConnections)]
					rm.clients[&Conn{
						conn:          rawConn,
						livenessProbe: newSocketLivenessProbe(rawConn),
					}] = routine
				}

				b.ReportMetric(float64(connections), "connections")
				b.ReportMetric(float64(active), "active_connections")
				b.ReportAllocs()
				// Production reuses the manager-owned request snapshot after the
				// first tick. Keep setup growth outside the steady-state budget.
				rm.cancelDisconnectedRequests(now, clientDisconnectProbeGrace, connectionPeerClosed)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rm.cancelDisconnectedRequests(now, clientDisconnectProbeGrace, connectionPeerClosed)
				}
			})
		}
	}
}
