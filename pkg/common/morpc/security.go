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
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"go.uber.org/zap"
)

const (
	// The DNS names in the certificates. They name the role of a node, not its
	// host: a CN certificate cannot be used to pose as the TN.
	tnCertName = "tn.matrixone.internal"
	cnCertName = "cn.matrixone.internal"

	resolvePeerTimeout = 2 * time.Second
)

// SecurityConfig is the security section in the config of the TN and of a CN. The
// zero value keeps plain connections.
type SecurityConfig struct {
	// TrustedNetworks are the addresses and CIDR ranges that connect to the TN
	// without TLS. Only for the TN.
	TrustedNetworks []string `toml:"trusted-networks"`
	// CAFile has the certificates of the CAs that issue the certificates of the
	// other nodes.
	CAFile string `toml:"ca-file"`
	// CertFile and KeyFile have the certificate and the key of this node.
	CertFile string `toml:"cert-file"`
	KeyFile  string `toml:"key-file"`
}

// Security decides which connections between CNs and the TN use mutual TLS. See
// docs/design/tn_connection_security.md. A nil Security keeps plain connections.
type Security struct {
	trusted []netip.Prefix
	certs   *certFiles // nil without certificate files
	// refusePlain refuses plain connections that are not from a trusted address.
	refusePlain bool
	// peer returns the name to expect in the certificate of the server at the
	// address, or "" for a plain connection.
	peer func(address string) string
}

// NewTNSecurity returns the Security of a TN, or nil if nothing is configured.
func NewTNSecurity(cfg SecurityConfig) (*Security, error) {
	certs, err := newCertFiles(cfg)
	if err != nil {
		return nil, err
	}
	if certs == nil && len(cfg.TrustedNetworks) == 0 {
		return nil, nil
	}
	s := &Security{certs: certs, refusePlain: true}
	for _, entry := range cfg.TrustedNetworks {
		prefix, err := parseNetwork(entry)
		if err != nil {
			return nil, moerr.NewBadConfigNoCtxf("trusted-networks: %v", err)
		}
		s.trusted = append(s.trusted, prefix)
	}
	s.peer = s.peerOfTN(cnCertName)
	return s, nil
}

// NewCNSecurity returns the Security of a CN, or nil if nothing is configured.
// isTN tells whether an address belongs to a TN.
func NewCNSecurity(cfg SecurityConfig, isTN func(address string) bool) (*Security, error) {
	if len(cfg.TrustedNetworks) != 0 {
		return nil, moerr.NewBadConfigNoCtx("trusted-networks is a setting of the TN, not of a CN")
	}
	certs, err := newCertFiles(cfg)
	if err != nil || certs == nil {
		return nil, err
	}
	return &Security{certs: certs, peer: func(address string) string {
		if isTN(address) {
			return tnCertName
		}
		return ""
	}}, nil
}

// ForTN returns the Security for clients that only connect to a TN.
func (s *Security) ForTN() *Security {
	if s == nil {
		return nil
	}
	c := *s
	if s.refusePlain {
		c.peer = s.peerOfTN(tnCertName)
	} else {
		c.peer = func(string) string { return tnCertName }
	}
	return &c
}

// Apply sets the Security for the clients and servers that are built from cfg.
func (s *Security) Apply(cfg *Config) {
	if s == nil {
		return
	}
	cfg.BackendOptions = append(cfg.BackendOptions, WithBackendSecurity(s))
	cfg.ServerOptions = append(cfg.ServerOptions, WithServerSecurity(s))
}

func parseNetwork(entry string) (netip.Prefix, error) {
	if !strings.Contains(entry, "/") {
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			return netip.Prefix{}, err
		}
		addr = addr.Unmap().WithZone("")
		return netip.PrefixFrom(addr, addr.BitLen()), nil
	}
	prefix, err := netip.ParsePrefix(entry)
	if err != nil {
		return netip.Prefix{}, err
	}
	if prefix.Addr().Is4In6() {
		return netip.Prefix{}, moerr.NewBadConfigNoCtxf("write %q as an IPv4 range", entry)
	}
	return prefix.Masked(), nil
}

func (s *Security) trusts(addr netip.Addr) bool {
	addr = addr.Unmap().WithZone("")
	for _, prefix := range s.trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

// peerOfTN returns the peer function of a TN: plain to a trusted address, and a
// server with the name elsewhere.
func (s *Security) peerOfTN(name string) func(string) string {
	return func(address string) string {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			return name
		}
		addrs := make([]netip.Addr, 0, 1)
		if addr, err := netip.ParseAddr(host); err == nil {
			addrs = append(addrs, addr)
		} else {
			ctx, cancel := context.WithTimeout(context.Background(), resolvePeerTimeout)
			defer cancel()
			// goetty connects with IPv4 unless the address has another scheme.
			if addrs, err = net.DefaultResolver.LookupNetIP(ctx, "ip4", host); err != nil {
				return name
			}
		}
		for _, addr := range addrs {
			if !s.trusts(addr) {
				return name
			}
		}
		if len(addrs) == 0 {
			return name
		}
		return ""
	}
}

// clientOption returns the option that makes a connection to the address use TLS,
// or nil for a plain connection.
func (s *Security) clientOption(address string) (goetty.Option, error) {
	if s == nil || isUnixAddress(address) {
		return nil, nil
	}
	if _, after, ok := strings.Cut(address, "://"); ok {
		address = after
	}
	name := s.peer(address)
	if name == "" {
		return nil, nil
	}
	if s.certs == nil {
		return nil, moerr.NewInternalErrorNoCtxf(
			"cannot connect to %s: the address is not in trusted-networks, and there are no certificate files", address)
	}
	_, pool := s.certs.get()
	return goetty.WithSessionTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		// A backend can connect again after the certificate was renewed.
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, _ := s.certs.get()
			return cert, nil
		},
		RootCAs:    pool,
		ServerName: name,
	}), nil
}

func (s *Security) serverConfig(*tls.ClientHelloInfo) (*tls.Config, error) {
	cert, pool := s.certs.get()
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{*cert},
		ClientCAs:              pool,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			client := state.PeerCertificates[0]
			err := client.VerifyHostname(cnCertName)
			if err != nil && client.VerifyHostname(tnCertName) == nil {
				err = nil
			}
			return err
		},
	}, nil
}

func isUnixAddress(address string) bool {
	return len(address) >= 5 && strings.EqualFold(address[:5], "unix:")
}

// certFiles reads the certificate files again when they change.
type certFiles struct {
	names [3]string // CA, certificate, key

	mu    sync.Mutex
	stamp [3]fileStamp
	cert  *tls.Certificate
	pool  *x509.CertPool
}

type fileStamp struct {
	modified time.Time
	size     int64
}

func newCertFiles(cfg SecurityConfig) (*certFiles, error) {
	f := &certFiles{names: [3]string{cfg.CAFile, cfg.CertFile, cfg.KeyFile}}
	if f.names == [3]string{} {
		return nil, nil
	}
	for _, name := range f.names {
		if name == "" {
			return nil, moerr.NewBadConfigNoCtx("ca-file, cert-file and key-file must be set together")
		}
	}
	stamp, err := f.stat()
	if err != nil {
		return nil, err
	}
	return f, f.load(stamp)
}

func (f *certFiles) stat() (stamp [3]fileStamp, err error) {
	for i, name := range f.names {
		info, err := os.Stat(name)
		if err != nil {
			return stamp, err
		}
		stamp[i] = fileStamp{modified: info.ModTime(), size: info.Size()}
	}
	return stamp, nil
}

// load keeps the old values if it fails.
func (f *certFiles) load(stamp [3]fileStamp) error {
	ca, err := os.ReadFile(f.names[0])
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return moerr.NewBadConfigNoCtxf("no certificate in ca-file %s", f.names[0])
	}
	cert, err := tls.LoadX509KeyPair(f.names[1], f.names[2])
	if err != nil {
		return moerr.NewBadConfigNoCtxf("cannot load cert-file %s and key-file %s: %v", f.names[1], f.names[2], err)
	}
	f.stamp, f.cert, f.pool = stamp, &cert, pool
	getLogger("").RawLogger().Info("certificate loaded",
		zap.String("file", f.names[1]),
		zap.Stringer("subject", cert.Leaf.Subject),
		zap.Time("not-after", cert.Leaf.NotAfter))
	return nil
}

func (f *certFiles) get() (*tls.Certificate, *x509.CertPool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	stamp, err := f.stat()
	if err == nil && stamp != f.stamp {
		err = f.load(stamp)
	}
	if err != nil {
		getLogger("").RawLogger().Error("cannot load the new certificate files, keep the old ones", zap.Error(err))
	}
	return f.cert, f.pool
}
