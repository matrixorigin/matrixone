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
	"io"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/morpc/testcert"
	"github.com/stretchr/testify/require"
)

func withURIs(t *testing.T, uris ...string) func(*x509.Certificate) {
	return func(c *x509.Certificate) {
		for _, s := range uris {
			uri, err := url.Parse(s)
			require.NoError(t, err)
			c.URIs = append(c.URIs, uri)
		}
	}
}

// peerCN is the Security of a CN that connects to other CNs.
func peerCN(t *testing.T, cfg SecurityConfig) *Security {
	s, err := NewCNSecurity(cfg, func(string) bool { return false })
	require.NoError(t, err)
	return s
}

// Each pair of states that two CNs can have while a cluster changes to TLS, and
// some that must not work.
func TestSecurityBetweenCNs(t *testing.T) {
	ca := testcert.NewCA(t)
	files, none := nodeConfig(t, ca, cnCertName), SecurityConfig{}
	const here, elsewhere = "127.0.0.0/8", "10.0.0.0/8"
	states := []struct {
		name string
		cfg  SecurityConfig
		// The numbers of the servers that it can connect to.
		servers string
	}{
		{"0 nothing", none, "014"},
		{"1 files, trusted", trust(files, here), "01234"},
		{"2 files, not trusted", trust(files, elsewhere), "123"},
		{"3 files only", files, "123"},
		{"4 no files, trusted", trust(none, here), "014"},
		{"5 no files, not trusted", trust(none, elsewhere), ""},
	}
	for _, client := range states[:5] {
		for _, server := range states {
			t.Run(client.name+" to "+server.name, func(t *testing.T) {
				err := echo(t, startSecureServer(t, peerCN(t, server.cfg)), peerCN(t, client.cfg))
				require.Equal(t, strings.Contains(client.servers, server.name[:1]), err == nil, "%v", err)
			})
		}
	}
	// A client without files and trust fails before it connects.
	_, _, err := peerCN(t, states[5].cfg).clientOption("127.0.0.1:1")
	require.ErrorContains(t, err, "no certificate files")
}

// A trusted address allows a plain connection only to a server without TLS, not to
// one with a wrong certificate.
func TestSecurityPlainFallback(t *testing.T) {
	ca, other := testcert.NewCA(t), testcert.NewCA(t)
	client := peerCN(t, trust(nodeConfig(t, ca, cnCertName), "127.0.0.1"))
	expired := func(c *x509.Certificate) { c.NotAfter = time.Now().Add(-time.Minute) }
	for _, cfg := range []SecurityConfig{
		nodeConfig(t, other, cnCertName),
		nodeConfig(t, ca, proxyCertName),
		nodeConfig(t, ca, cnCertName, expired),
	} {
		// The server would accept a plain connection.
		address := startSecureServer(t, peerCN(t, trust(cfg, "127.0.0.1")))
		require.NoError(t, echo(t, address, nil))
		require.Error(t, echo(t, address, client))
	}
	// No fallback to the TN and the log service.
	require.Error(t, echo(t, startSecureServer(t, nil), client.ForTN()))
	require.Error(t, echo(t, startSecureServer(t, nil), client.ForLog()))
}

func TestSecurityGroupOfCertificate(t *testing.T) {
	for _, g := range []CertGroup{{"acc1", "analytics"}, {"", "shared"}, {"a/b ü%?#", "g_1-x"}} {
		uri, err := url.Parse(g.String())
		require.NoError(t, err)
		got, err := certGroup(&x509.Certificate{URIs: []*url.URL{uri}})
		require.NoError(t, err)
		require.Equal(t, g, got)
	}
	require.Equal(t, "matrixone://compute-group/acc1/analytics", CertGroup{"acc1", "analytics"}.String())
	require.Equal(t, "matrixone://compute-group/shared", CertGroup{"", "shared"}.String())

	for _, c := range []struct {
		uris []string
		want CertGroup
		ok   bool
	}{
		{nil, CertGroup{}, true},
		{[]string{"spiffe://example.com/cn"}, CertGroup{}, true},
		{[]string{"spiffe://example.com/cn", "matrixone://compute-group/Acc1/Analytics"}, CertGroup{"Acc1", "analytics"}, true},
		{[]string{"matrixone://compute-group/a", "matrixone://compute-group/b"}, CertGroup{}, false},
		{[]string{"matrixone://compute-group"}, CertGroup{}, false},
		{[]string{"matrixone://compute-group//g"}, CertGroup{}, false},
		{[]string{"matrixone://compute-group/acc1/"}, CertGroup{}, false},
		{[]string{"matrixone://compute-group/a/b/c"}, CertGroup{}, false},
		{[]string{"matrixone://compute-group/g?x=1"}, CertGroup{}, false},
		{[]string{"matrixone://group/g"}, CertGroup{}, false},
	} {
		cert := &x509.Certificate{}
		withURIs(t, c.uris...)(cert)
		got, err := certGroup(cert)
		require.Equal(t, c.ok, err == nil, "%v: %v", c.uris, err)
		require.Equal(t, c.want, got)
	}
}

func TestSecurityForQueries(t *testing.T) {
	ca := testcert.NewCA(t)
	groups := []CertGroup{{}, {"", "g"}, {"acc1", "g"}, {"acc2", "g"}}
	cns := make([]*Security, 0, len(groups))
	for _, g := range groups {
		var options []func(*x509.Certificate)
		if g != (CertGroup{}) {
			options = append(options, withURIs(t, g.String()))
		}
		cn := peerCN(t, nodeConfig(t, ca, cnCertName, options...))
		for _, other := range groups {
			require.Equal(t, g == other, cn.CheckOwnGroup(other) == nil)
		}
		cns = append(cns, cn)
	}
	for i, server := range cns {
		queries := startSecureServer(t, server.ForQueries(groups[i]))
		others := startSecureServer(t, server)
		for j, client := range cns {
			// The client checks the server.
			require.Equal(t, i == j, echo(t, queries, client.ForQueries(groups[j])) == nil)
			// The server checks the client, even if the client does not check.
			require.Equal(t, i == j, echo(t, queries, client) == nil)
			// Locks and commands cross groups.
			require.NoError(t, echo(t, others, client))
			require.Equal(t, i == j, echo(t, others, client.ForQueries(groups[j])) == nil)
		}
	}
	// Only CNs send parts of queries.
	queries := startSecureServer(t, cns[0].ForQueries(CertGroup{}))
	require.Error(t, echo(t, queries, peerCN(t, nodeConfig(t, ca, proxyCertName))))

	// A wrong group does not cause a plain connection to a trusted address.
	trusting := func(uri string) *Security {
		return peerCN(t, trust(nodeConfig(t, ca, cnCertName, withURIs(t, uri)), "127.0.0.1"))
	}
	a, b := CertGroup{"", "a"}, CertGroup{"", "b"}
	queries = startSecureServer(t, trusting(a.String()).ForQueries(a))
	require.NoError(t, echo(t, queries, trusting(a.String()).ForQueries(a)))
	require.Error(t, echo(t, queries, trusting(b.String()).ForQueries(b)))

	require.Nil(t, (*Security)(nil).ForQueries(a))
	require.NoError(t, (*Security)(nil).CheckOwnGroup(a))
	require.NoError(t, peerCN(t, trust(SecurityConfig{}, "127.0.0.1")).CheckOwnGroup(a))
}

// The handler of a server checks the group that a client claims.
func TestSecurityCheckPeerGroup(t *testing.T) {
	ca := testcert.NewCA(t)
	log, err := NewLogSecurity(trust(nodeConfig(t, ca, logCertName), "127.0.0.1"))
	require.NoError(t, err)
	group := CertGroup{"acc1", "g"}
	address := startSecureServerWith(t, log, func(ctx context.Context, request RPCMessage, _ uint64, cs ClientSession) error {
		if err := log.CheckPeerGroup(cs, group); err != nil {
			return err // closes the connection
		}
		return cs.Write(ctx, request.Message)
	})
	member := peerCN(t, nodeConfig(t, ca, cnCertName, withURIs(t, group.String())))
	require.NoError(t, echo(t, address, member.ForLog()))
	for _, options := range [][]func(*x509.Certificate){
		nil,
		{withURIs(t, CertGroup{"acc2", "g"}.String())},
		{withURIs(t, CertGroup{"", "g"}.String())},
	} {
		require.Error(t, echo(t, address, peerCN(t, nodeConfig(t, ca, cnCertName, options...)).ForLog()))
	}
	// A plain connection from a trusted address has no certificate.
	require.NoError(t, echo(t, address, nil))

	require.NoError(t, (*Security)(nil).CheckPeerGroup(nil, group))
	require.Error(t, log.CheckPeerGroup(nil, group))
}

// noTLSSession is a connection whose handshake fails because the server has no TLS.
type noTLSSession struct {
	*testIOSession
	handshake func()
}

func (s *noTLSSession) Connect(string, time.Duration) error {
	s.handshake()
	return io.EOF
}

// The plain connection after a failed handshake does not extend the time limit.
func TestSecurityPlainFallbackDeadline(t *testing.T) {
	address := startSecureServer(t, nil)
	for _, c := range []struct {
		handshake time.Duration
		ok        bool
	}{{100 * time.Millisecond, true}, {time.Second, false}, {2 * time.Second, false}} {
		rb, fake, clock := newConnectTimeoutTestBackend(t, time.Second, 0)
		rb.remote = address
		t.Cleanup(func() { rb.closeConn(true) })
		rb.conn = &noTLSSession{fake.testIOSession, func() { clock.Advance(c.handshake) }}
		rb.plainOptions = []goetty.Option{goetty.WithSessionCodec(newTestCodec())}
		err := rb.resetConn(initialConnect)
		require.Equal(t, c.ok, err == nil, "%s: %v", c.handshake, err)
		require.Equal(t, c.ok, rb.conn.Connected())
	}
}
