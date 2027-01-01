// Copyright 2026 Matrix Origin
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

package morpc

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/morpc/testcert"
	"github.com/stretchr/testify/require"
)

func nodeConfig(t *testing.T, ca *testcert.CA, name string, options ...func(*x509.Certificate)) SecurityConfig {
	cert, key := ca.Issue(t, name, options...)
	return SecurityConfig{CAFile: ca.File, CertFile: cert, KeyFile: key}
}

func trust(cfg SecurityConfig, networks ...string) SecurityConfig {
	cfg.TrustedNetworks = networks
	return cfg
}

func tnSecurity(t *testing.T, cfg SecurityConfig) *Security {
	s, err := NewTNSecurity(cfg)
	require.NoError(t, err)
	return s
}

// cnSecurity is the Security of a CN that connects to a TN.
func cnSecurity(t *testing.T, cfg SecurityConfig) *Security {
	s, err := NewCNSecurity(cfg, func(string) bool { return true })
	require.NoError(t, err)
	return s
}

func startSecureServer(t testing.TB, security *Security) string {
	return startSecureServerWith(t, security, func(ctx context.Context, request RPCMessage, _ uint64, cs ClientSession) error {
		return cs.Write(ctx, request.Message)
	})
}

func startSecureServerWith(
	t testing.TB, security *Security, handler func(context.Context, RPCMessage, uint64, ClientSession) error,
) string {
	reserved, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	address := reserved.Addr().String()
	require.NoError(t, reserved.Close())
	s, err := NewRPCServer("test", address, newTestCodec(), WithServerSecurity(security))
	require.NoError(t, err)
	s.RegisterRequestHandler(handler)
	require.NoError(t, s.Start())
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	return address
}

// echo sends a message on a new connection.
func echo(t *testing.T, address string, security *Security) error {
	c, err := NewClient("test", NewGoettyBasedBackendFactory(newTestCodec(), WithBackendSecurity(security)))
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	request := newTestMessage(1)
	f, err := c.Send(ctx, address, request)
	if err != nil {
		return err
	}
	defer f.Close()
	resp, err := f.Get()
	if err == nil {
		require.Equal(t, request.GetID(), resp.GetID())
	}
	return err
}

func TestSecurityAcceptedConnections(t *testing.T) {
	ca := testcert.NewCA(t)
	tn, cn := nodeConfig(t, ca, tnCertName), nodeConfig(t, ca, cnCertName)
	none := SecurityConfig{}
	const here, elsewhere = "127.0.0.0/8", "10.0.0.0/8"
	for _, c := range []struct {
		name       string
		tn         SecurityConfig
		plain, tls bool // whether the TN accepts them
	}{
		{"nothing configured", none, true, false},
		{"trusted, no certificate", trust(none, elsewhere, here), true, false},
		{"not trusted, no certificate", trust(none, elsewhere), false, false},
		{"certificate only", tn, false, true},
		{"trusted", trust(tn, here), true, true},
		{"not trusted", trust(tn, elsewhere), false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			address := startSecureServer(t, tnSecurity(t, c.tn))
			require.Equal(t, c.plain, echo(t, address, nil) == nil)
			require.Equal(t, c.tls, echo(t, address, cnSecurity(t, cn)) == nil)
		})
	}
}

func TestSecurityCertificates(t *testing.T) {
	ca, other := testcert.NewCA(t), testcert.NewCA(t)
	expired := func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) }
	serverOnly := func(c *x509.Certificate) { c.ExtKeyUsage = c.ExtKeyUsage[:1] }
	clientOnly := func(c *x509.Certificate) { c.ExtKeyUsage = c.ExtKeyUsage[1:] }
	foreign := nodeConfig(t, other, cnCertName)
	foreign.CAFile = ca.File // it accepts the TN, but the TN must not accept it
	goodTN, goodCN := nodeConfig(t, ca, tnCertName), nodeConfig(t, ca, cnCertName)
	for _, c := range []struct {
		name   string
		tn, cn SecurityConfig
		ok     bool
	}{
		{"good", goodTN, goodCN, true},
		{"TN connects to a TN", goodTN, nodeConfig(t, ca, tnCertName), true},
		{"client expired", goodTN, nodeConfig(t, ca, cnCertName, expired), false},
		{"client of another CA", goodTN, foreign, false},
		{"client with another name", goodTN, nodeConfig(t, ca, "web.example.com"), false},
		{"client without client usage", goodTN, nodeConfig(t, ca, cnCertName, serverOnly), false},
		{"server expired", nodeConfig(t, ca, tnCertName, expired), goodCN, false},
		{"server of another CA", nodeConfig(t, other, tnCertName), goodCN, false},
		{"CN poses as the TN", nodeConfig(t, ca, cnCertName), goodCN, false},
		{"server without server usage", nodeConfig(t, ca, tnCertName, clientOnly), goodCN, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			address := startSecureServer(t, tnSecurity(t, c.tn))
			err := echo(t, address, cnSecurity(t, c.cn))
			require.Equal(t, c.ok, err == nil, "%v", err)
		})
	}
}

// The TN connects to a CN by the same rule.
func TestSecurityFromTNToCN(t *testing.T) {
	ca := testcert.NewCA(t)
	tn := nodeConfig(t, ca, tnCertName)
	cn := nodeConfig(t, ca, cnCertName)
	address := startSecureServer(t, cnSecurity(t, cn))
	require.Error(t, echo(t, address, nil))
	require.NoError(t, echo(t, address, tnSecurity(t, tn)))
	// The TN uses a plain connection, which the CN does not trust.
	require.Error(t, echo(t, address, tnSecurity(t, trust(tn, "127.0.0.1"))))

	address = startSecureServer(t, cnSecurity(t, trust(cn, "127.0.0.1")))
	require.NoError(t, echo(t, address, nil))
	require.NoError(t, echo(t, address, tnSecurity(t, tn)))
	require.NoError(t, echo(t, address, tnSecurity(t, trust(tn, "127.0.0.1"))))
	// A client that only connects to a TN does not accept a CN.
	require.Error(t, echo(t, address, tnSecurity(t, tn).ForTN()))

	// A CN without certificate files only gets plain connections.
	address = startSecureServer(t, nil)
	require.NoError(t, echo(t, address, tnSecurity(t, trust(tn, "127.0.0.1"))))
	require.Error(t, echo(t, address, tnSecurity(t, tn)))
	_, err := NewRemoteBackend(address, newTestCodec(), WithBackendMetrics(newMetrics("test")),
		WithBackendSecurity(tnSecurity(t, trust(SecurityConfig{}, "10.0.0.1"))))
	require.ErrorContains(t, err, "no certificate files")
}

// The log service accepts every kind of node. The TN does not accept a proxy.
func TestSecurityLogService(t *testing.T) {
	ca := testcert.NewCA(t)
	security := func(create func(SecurityConfig) (*Security, error), name string) *Security {
		s, err := create(nodeConfig(t, ca, name))
		require.NoError(t, err)
		return s
	}
	log, tn := security(NewLogSecurity, logCertName), security(NewTNSecurity, tnCertName)
	proxy, cn := security(NewProxySecurity, proxyCertName), cnSecurity(t, nodeConfig(t, ca, cnCertName))
	address, tnAddress := startSecureServer(t, log), startSecureServer(t, tn)
	for _, client := range []*Security{log, tn, cn, proxy} {
		require.NoError(t, echo(t, address, client.ForLog()))
		// The TN is not the log service.
		require.Error(t, echo(t, tnAddress, client.ForLog()))
	}
	require.Error(t, echo(t, address, nil))
	require.Error(t, echo(t, address, cnSecurity(t, nodeConfig(t, ca, "web.example.com")).ForLog()))
	require.Error(t, echo(t, tnAddress, proxy.ForTN()))

	require.Len(t, proxy.BackendOptions(), 1)
	require.Empty(t, (*Security)(nil).ForLog().BackendOptions())
}

func TestSecurityPeer(t *testing.T) {
	ca := testcert.NewCA(t)
	tn := tnSecurity(t, trust(nodeConfig(t, ca, tnCertName), "10.1.0.0/16", "127.0.0.1"))
	require.Equal(t, "", tn.peer("10.1.2.3:1"))
	require.Equal(t, "", tn.peer("localhost:1"))
	require.Equal(t, cnCertName, tn.peer("10.2.0.1:1"))
	require.Equal(t, cnCertName, tn.peer("no-such-host.invalid:1"))
	require.Equal(t, "", tn.ForTN().peer("10.1.2.3:1"))
	require.Equal(t, tnCertName, tn.ForTN().peer("10.2.0.1:1"))

	cn, err := NewCNSecurity(nodeConfig(t, ca, cnCertName), func(a string) bool { return a == "tn:1" })
	require.NoError(t, err)
	require.Equal(t, tnCertName, cn.peer("tn:1"))
	require.Equal(t, cnCertName, cn.peer("cn:1"))
	require.Equal(t, tnCertName, cn.ForTN().peer("cn:1"))

	// Trusted networks do not change how a CN connects to the TN.
	isTN := func(a string) bool { return a == "10.1.0.1:1" }
	cn, err = NewCNSecurity(trust(nodeConfig(t, ca, cnCertName), "10.1.0.0/16"), isTN)
	require.NoError(t, err)
	for address, want := range map[string]bool{"10.1.0.1:1": false, "10.1.0.2:1": true, "10.2.0.1:1": false} {
		option, fallback, err := cn.clientOption(address)
		require.NoError(t, err)
		require.NotNil(t, option)
		require.Equal(t, want, fallback, address)
		_, fallback, err = cn.ForLog().clientOption(address)
		require.NoError(t, err)
		require.False(t, fallback)
	}
	noFiles, err := NewCNSecurity(trust(SecurityConfig{}, "10.1.0.0/16"), isTN)
	require.NoError(t, err)
	require.Equal(t, "", noFiles.peer("10.1.0.1:1"))
	require.Equal(t, "", noFiles.peer("10.1.0.2:1"))
	require.Equal(t, cnCertName, noFiles.peer("10.2.0.1:1"))
	require.Equal(t, "", noFiles.ForTN().peer("10.2.0.1:1"))

	option, _, err := cn.ForTN().clientOption("unix:///tmp/tn.sock")
	require.NoError(t, err)
	require.Nil(t, option)
	require.Nil(t, (*Security)(nil).ForTN())
}

func TestSecurityConfig(t *testing.T) {
	ca := testcert.NewCA(t)
	good := nodeConfig(t, ca, tnCertName)
	partial, missing, mismatch, empty := good, good, good, good
	partial.KeyFile = ""
	missing.CAFile = "/no/such/file"
	_, mismatch.KeyFile = ca.Issue(t, tnCertName)
	empty.CAFile = good.KeyFile // it has no certificate
	for _, cfg := range []SecurityConfig{
		partial, missing, mismatch, empty,
		trust(good, "10.0.0.0/33"), trust(good, "host"), trust(good, ""), trust(good, "::ffff:10.0.0.0/112"),
	} {
		_, err := NewTNSecurity(cfg)
		require.Error(t, err, "%+v", cfg)
	}
	require.Nil(t, tnSecurity(t, SecurityConfig{}))
	require.Nil(t, cnSecurity(t, SecurityConfig{}))

	s := tnSecurity(t, trust(good, "10.1.2.3/16", "192.168.5.7", "fd00::/8"))
	for address, want := range map[string]bool{
		"10.1.255.1": true, "::ffff:10.1.0.1": true, "10.2.0.1": false,
		"192.168.5.7": true, "192.168.5.8": false,
		"fd00::1": true, "fe80::1%eth0": false, "127.0.0.1": false,
	} {
		require.Equal(t, want, s.trusts(netip.MustParseAddr(address)), address)
	}
}

// A client that sends nothing, or stops in the handshake, does not block the
// others and is closed.
func TestSecurityHandshakeTimeout(t *testing.T) {
	ca := testcert.NewCA(t)
	listener, err := newSecureListener("test", "127.0.0.1:0", tnSecurity(t, nodeConfig(t, ca, tnCertName)))
	require.NoError(t, err)
	defer listener.Close()
	listener.(*secureListener).handshakeTimeout = 100 * time.Millisecond
	for _, sent := range []string{"", "\x16", "\x16\x03\x01\x00"} {
		client, err := net.Dial("tcp4", listener.Addr().String())
		require.NoError(t, err)
		defer client.Close()
		_, err = client.Write([]byte(sent))
		require.NoError(t, err)

		conn, err := listener.Accept()
		require.NoError(t, err)
		defer conn.Close()
		// As goetty does before each read.
		require.NoError(t, conn.SetReadDeadline(time.Time{}))
		_, err = conn.Read(make([]byte, 1))
		require.ErrorContains(t, err, "no TLS handshake within")
		_, err = conn.Write([]byte{1})
		require.Error(t, err)
		_ = conn.Close()

		require.NoError(t, client.SetReadDeadline(time.Now().Add(10*time.Second)))
		_, err = io.ReadAll(client)
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded)
	}
}

// A trusted client can stay idle before its first message.
func TestSecurityIdleTrustedConnection(t *testing.T) {
	listener, err := newSecureListener("test", "127.0.0.1:0", tnSecurity(t, trust(SecurityConfig{}, "127.0.0.1")))
	require.NoError(t, err)
	defer listener.Close()
	listener.(*secureListener).handshakeTimeout = time.Millisecond
	client, err := net.Dial("tcp4", listener.Addr().String())
	require.NoError(t, err)
	defer client.Close()
	conn, err := listener.Accept()
	require.NoError(t, err)
	defer conn.Close()
	require.Nil(t, conn.(*secureConn).timer)
	time.Sleep(10 * time.Millisecond)
	_, err = client.Write([]byte("hello"))
	require.NoError(t, err)
	got := make([]byte, 5)
	_, err = io.ReadFull(conn, got)
	require.NoError(t, err)
	require.Equal(t, "hello", string(got))
}

// A running service keeps the files that it read when it started.
func TestSecurityFilesReadOnce(t *testing.T) {
	ca := testcert.NewCA(t)
	tnConfig, cnConfig := nodeConfig(t, ca, tnCertName), nodeConfig(t, ca, cnCertName)
	address, cn := startSecureServer(t, tnSecurity(t, tnConfig)), cnSecurity(t, cnConfig)
	for _, file := range []string{ca.File, tnConfig.CertFile, tnConfig.KeyFile, cnConfig.CertFile, cnConfig.KeyFile} {
		require.NoError(t, os.WriteFile(file, []byte("not a certificate"), 0600))
	}
	require.NoError(t, echo(t, address, cn))
	_, err := NewTNSecurity(tnConfig)
	require.Error(t, err)
}

// The clients and the server of a service use the same content of the files, even
// if the files change while the service starts.
func TestSecurityConfigLoad(t *testing.T) {
	old, next := testcert.NewCA(t), testcert.NewCA(t)
	oldServer := startSecureServer(t, tnSecurity(t, nodeConfig(t, old, tnCertName)))
	newServer := startSecureServer(t, tnSecurity(t, nodeConfig(t, next, tnCertName)))
	cfg, replacement := nodeConfig(t, old, cnCertName), nodeConfig(t, next, cnCertName)

	require.NoError(t, cfg.Load())
	first := cnSecurity(t, cfg)
	for from, to := range map[string]string{
		replacement.CAFile: cfg.CAFile, replacement.CertFile: cfg.CertFile, replacement.KeyFile: cfg.KeyFile,
	} {
		data, err := os.ReadFile(from)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(to, data, 0600))
	}
	serviceConfig := cfg
	for _, security := range []*Security{first, cnSecurity(t, serviceConfig)} {
		require.NoError(t, echo(t, oldServer, security))
		require.Error(t, echo(t, newServer, security))
	}

	// The next start.
	require.NoError(t, cfg.Load())
	require.NoError(t, echo(t, newServer, cnSecurity(t, cfg)))
	require.Error(t, echo(t, oldServer, cnSecurity(t, cfg)))

	// A failed start does not leave the old content.
	require.NoError(t, os.WriteFile(cfg.KeyFile, []byte("not a key"), 0600))
	require.Error(t, cfg.Load())
	_, err := NewTNSecurity(cfg)
	require.Error(t, err)
}

// A planned change of the CA restarts the nodes one after the other in each step.
// So nodes of two neighboring steps must connect in both directions.
func TestSecurityChangeCA(t *testing.T) {
	old, next := testcert.NewCA(t), testcert.NewCA(t)
	oldCA, err := os.ReadFile(old.File)
	require.NoError(t, err)
	newCA, err := os.ReadFile(next.File)
	require.NoError(t, err)
	both := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(both, append(newCA, oldCA...), 0600))

	node := func(ca *testcert.CA, caFile, name string) SecurityConfig {
		cfg := nodeConfig(t, ca, name)
		cfg.CAFile = caFile
		return cfg
	}
	addresses := make([]string, 0, 4)
	clients := make([]*Security, 0, 4)
	for _, step := range []struct {
		ca     *testcert.CA
		caFile string
	}{{old, old.File}, {old, both}, {next, both}, {next, next.File}} {
		addresses = append(addresses, startSecureServer(t, tnSecurity(t, node(step.ca, step.caFile, tnCertName))))
		clients = append(clients, cnSecurity(t, node(step.ca, step.caFile, cnCertName)))
	}
	for i, address := range addresses {
		for j, client := range clients {
			err := echo(t, address, client)
			switch {
			case i-j <= 1 && j-i <= 1:
				require.NoError(t, err, "server in step %d, client in step %d", i, j)
			case i+j == 3:
				// The old state and the final state.
				require.Error(t, err, "server in step %d, client in step %d", i, j)
			}
		}
	}
}

func BenchmarkSecurity(b *testing.B) {
	ca := testcert.NewCA(b)
	config := func(name string) SecurityConfig {
		cert, key := ca.Issue(b, name)
		return SecurityConfig{CAFile: ca.File, CertFile: cert, KeyFile: key}
	}
	tn, err := NewTNSecurity(config(tnCertName))
	require.NoError(b, err)
	cn, err := NewCNSecurity(config(cnCertName), func(string) bool { return true })
	require.NoError(b, err)
	for _, c := range []struct {
		name   string
		tn, cn *Security
	}{{"plain", nil, nil}, {"tls", tn, cn}} {
		for _, size := range []int{128, 1 << 20} {
			b.Run(fmt.Sprintf("%s/%d", c.name, size), func(b *testing.B) {
				address := startSecureServer(b, c.tn)
				client, err := NewClient("test", NewGoettyBasedBackendFactory(newTestCodec(), WithBackendSecurity(c.cn)))
				require.NoError(b, err)
				defer client.Close()
				ctx, cancel := context.WithTimeout(b.Context(), time.Minute)
				defer cancel()
				b.SetBytes(int64(2 * size))
				for b.Loop() {
					f, err := client.Send(ctx, address, &testMessage{payload: make([]byte, size)})
					require.NoError(b, err)
					_, err = f.Get()
					f.Close()
					require.NoError(b, err)
				}
			})
		}
	}
}
