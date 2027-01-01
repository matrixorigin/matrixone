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
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/fagongzi/goetty/v2"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"go.uber.org/zap"
)

const (
	// The DNS names in the certificates. They name the role of a node, not its
	// host: a CN certificate cannot be used to pose as the TN.
	tnCertName    = "tn.matrixone.internal"
	cnCertName    = "cn.matrixone.internal"
	logCertName   = "log.matrixone.internal"
	proxyCertName = "proxy.matrixone.internal"

	resolvePeerTimeout = 2 * time.Second
	// certExpiryWarning is the remaining time that causes a warning at startup.
	certExpiryWarning = 30 * 24 * time.Hour
)

// SecurityConfig is the security section in the config of a service. The zero
// value keeps plain connections.
//
// A service calls Load once when it starts. Without Load, each Security reads the
// files when it is made.
type SecurityConfig struct {
	// TrustedNetworks are the addresses and CIDR ranges that connect without TLS.
	// A CN or proxy also uses it as a client: a CN at such an address may have no
	// TLS.
	TrustedNetworks []string `toml:"trusted-networks"`
	// CAFile has the certificates of the CAs that issue the certificates of the
	// other nodes.
	CAFile string `toml:"ca-file"`
	// CertFile and KeyFile have the certificate and the key of this node.
	CertFile string `toml:"cert-file"`
	KeyFile  string `toml:"key-file"`

	loaded *certificates
}

// Load reads the files. Each Security that is made from this config or a copy of
// it then uses this content, even if the files change in the meantime.
func (c *SecurityConfig) Load() error {
	c.loaded = nil
	certs, err := loadCertificates(*c)
	if err != nil {
		return err
	}
	c.loaded = certs
	return nil
}

// Security decides which connections between the nodes of a cluster use mutual
// TLS. See docs/design/tn_connection_security.md. A nil Security keeps plain
// connections.
type Security struct {
	trusted []netip.Prefix
	certs   *certificates // nil without certificate files
	// clients are the names to accept in the certificate of a client.
	clients []string
	// peer returns the name to expect in the certificate of the server at the
	// address, or "" for a plain connection.
	peer func(address string) string
	// plainFallback tells whether a server at the address may have no TLS although
	// peer returns a name. It is nil if there is no such server.
	plainFallback func(address string) bool
	// tlsToServices makes the clients of the TN and the log service use TLS exactly
	// if there are certificate files, whatever the address is.
	tlsToServices bool
	// group is the compute group that the certificate of the other side must have.
	// It is nil if every group is accepted.
	group *CertGroup
}

// NewTNSecurity returns the Security of a TN, or nil if nothing is configured.
func NewTNSecurity(cfg SecurityConfig) (*Security, error) {
	return newServerSecurity(cfg, cnCertName, tnCertName)
}

// NewLogSecurity returns the Security of a log service node, or nil if nothing is
// configured.
func NewLogSecurity(cfg SecurityConfig) (*Security, error) {
	return newServerSecurity(cfg, cnCertName, tnCertName, logCertName, proxyCertName)
}

func newServerSecurity(cfg SecurityConfig, clients ...string) (*Security, error) {
	certs, err := loadCertificates(cfg)
	if err != nil {
		return nil, err
	}
	if certs == nil && len(cfg.TrustedNetworks) == 0 {
		return nil, nil
	}
	s := &Security{certs: certs, clients: clients}
	for _, entry := range cfg.TrustedNetworks {
		prefix, err := parseNetwork(entry)
		if err != nil {
			return nil, moerr.NewBadConfigNoCtxf("trusted-networks: %v", err)
		}
		s.trusted = append(s.trusted, prefix)
	}
	s.peer = s.peerOutside(cnCertName)
	return s, nil
}

// NewCNSecurity returns the Security of a CN, or nil if nothing is configured.
// isTN tells whether an address belongs to a TN.
func NewCNSecurity(cfg SecurityConfig, isTN func(address string) bool) (*Security, error) {
	s, err := newServerSecurity(cfg, cnCertName, tnCertName, proxyCertName)
	if s == nil || err != nil {
		return nil, err
	}
	s.tlsToServices = true
	outside := s.peer
	s.peer = func(address string) string {
		switch {
		case isTN(address):
			return s.serviceName(tnCertName)
		case s.certs == nil:
			return outside(address)
		default:
			return cnCertName
		}
	}
	if s.certs != nil && len(s.trusted) != 0 {
		// While a cluster changes to TLS, the other CN can still be without it.
		s.plainFallback = func(address string) bool {
			return !isTN(address) && s.trustsAddress(address)
		}
	}
	return s, nil
}

// NewProxySecurity returns the Security of a proxy, or nil if nothing is
// configured. The proxy only uses it as a client, of CNs and of HAKeeper.
func NewProxySecurity(cfg SecurityConfig) (*Security, error) {
	return NewCNSecurity(cfg, func(string) bool { return false })
}

// ForTN returns the Security for clients that only connect to a TN.
func (s *Security) ForTN() *Security { return s.forPeer(tnCertName) }

// ForLog returns the Security for clients that only connect to the log service.
func (s *Security) ForLog() *Security { return s.forPeer(logCertName) }

func (s *Security) forPeer(name string) *Security {
	if s == nil {
		return nil
	}
	c := *s
	c.plainFallback = nil
	if s.tlsToServices {
		c.peer = func(string) string { return s.serviceName(name) }
	} else {
		c.peer = s.peerOutside(name)
	}
	return &c
}

func (s *Security) serviceName(name string) string {
	if s.certs == nil {
		return ""
	}
	return name
}

// ForQueries returns the Security for the connections that carry the parts of a
// query. Both sides must be CNs of the group.
func (s *Security) ForQueries(group CertGroup) *Security {
	if s == nil {
		return nil
	}
	c := *s
	c.clients = []string{cnCertName}
	c.group = &group
	return &c
}

// BackendOptions returns the options for a client with this Security.
func (s *Security) BackendOptions() []BackendOption {
	if s == nil {
		return nil
	}
	return []BackendOption{WithBackendSecurity(s)}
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

// peerOutside returns the peer function of a node with trusted networks: plain to
// a trusted address, and a server with the name elsewhere.
func (s *Security) peerOutside(name string) func(string) string {
	return func(address string) string {
		if s.trustsAddress(address) {
			return ""
		}
		return name
	}
}

// trustsAddress resolves the host. All of its addresses must be trusted.
func (s *Security) trustsAddress(address string) bool {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return false
	}
	addrs := make([]netip.Addr, 0, 1)
	if addr, err := netip.ParseAddr(host); err == nil {
		addrs = append(addrs, addr)
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), resolvePeerTimeout)
		defer cancel()
		// goetty connects with IPv4 unless the address has another scheme.
		if addrs, err = net.DefaultResolver.LookupNetIP(ctx, "ip4", host); err != nil {
			return false
		}
	}
	for _, addr := range addrs {
		if !s.trusts(addr) {
			return false
		}
	}
	return len(addrs) != 0
}

// clientOption returns the option that makes a connection to the address use TLS,
// or nil for a plain connection. With plainFallback, the client connects without
// the option if the server has no TLS, see hasNoTLS.
func (s *Security) clientOption(address string) (option goetty.Option, plainFallback bool, err error) {
	if s == nil || isUnixAddress(address) {
		return nil, false, nil
	}
	if _, after, ok := strings.Cut(address, "://"); ok {
		address = after
	}
	name := s.peer(address)
	if name == "" {
		return nil, false, nil
	}
	if s.certs == nil {
		return nil, false, moerr.NewInternalErrorNoCtxf(
			"cannot connect to %s: the address is not in trusted-networks, and there are no certificate files", address)
	}
	plainFallback = s.plainFallback != nil && s.plainFallback(address)
	return goetty.WithSessionTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		// Unlike Certificates, this also sends a certificate that the server will
		// refuse, so that the server logs the reason.
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return &s.certs.cert, nil
		},
		RootCAs:    s.certs.pool,
		ServerName: name,
		VerifyConnection: func(state tls.ConnectionState) error {
			return s.verifyGroup(state.PeerCertificates[0])
		},
	}), plainFallback, nil
}

// hasNoTLS tells whether the error of a handshake means that the server does not
// know TLS or has no certificate files: it closes the connection or sends
// something else. Every problem with a certificate is another error.
func hasNoTLS(err error) bool {
	var header tls.RecordHeaderError
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.As(err, &header)
}

func (s *Security) serverConfig() *tls.Config {
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		Certificates:           []tls.Certificate{s.certs.cert},
		ClientCAs:              s.certs.pool,
		ClientAuth:             tls.RequireAndVerifyClientCert,
		SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			var err error
			for _, name := range s.clients {
				if err = state.PeerCertificates[0].VerifyHostname(name); err == nil {
					return s.verifyGroup(state.PeerCertificates[0])
				}
			}
			return err
		},
	}
}

func isUnixAddress(address string) bool {
	return len(address) >= 5 && strings.EqualFold(address[:5], "unix:")
}

// certificates has the content of the certificate files.
type certificates struct {
	cert tls.Certificate
	pool *x509.CertPool
}

// loadCertificates returns nil if no file is configured.
func loadCertificates(cfg SecurityConfig) (*certificates, error) {
	if cfg.loaded != nil {
		return cfg.loaded, nil
	}
	if cfg.CAFile == "" && cfg.CertFile == "" && cfg.KeyFile == "" {
		return nil, nil
	}
	if cfg.CAFile == "" || cfg.CertFile == "" || cfg.KeyFile == "" {
		return nil, moerr.NewBadConfigNoCtx("ca-file, cert-file and key-file must be set together")
	}
	ca, err := os.ReadFile(cfg.CAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, moerr.NewBadConfigNoCtxf("no certificate in ca-file %s", cfg.CAFile)
	}
	cert, err := tls.LoadX509KeyPair(cfg.CertFile, cfg.KeyFile)
	if err != nil {
		return nil, moerr.NewBadConfigNoCtxf("cannot load cert-file %s and key-file %s: %v", cfg.CertFile, cfg.KeyFile, err)
	}
	fields := []zap.Field{
		zap.String("file", cfg.CertFile),
		zap.Stringer("subject", cert.Leaf.Subject),
		zap.Stringer("issuer", cert.Leaf.Issuer),
		zap.Time("not-after", cert.Leaf.NotAfter),
	}
	logger := getLogger("").RawLogger()
	logger.Info("certificate loaded", fields...)
	if time.Until(cert.Leaf.NotAfter) < certExpiryWarning {
		logger.Warn("certificate expires soon: replace it and restart the service", fields...)
	}
	return &certificates{cert: cert, pool: pool}, nil
}
