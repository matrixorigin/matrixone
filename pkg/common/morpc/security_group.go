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
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/url"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

const (
	groupURIScheme = "matrixone"
	groupURIHost   = "compute-group"
)

// CertGroup is the compute group in the certificate of a CN, see
// clusterservice.ComputeGroup. The zero value stands for no group.
type CertGroup struct {
	Account string
	Name    string
}

// String returns the URI that a certificate has for the group:
// matrixone://compute-group/<account>/<name>, or without the account for a shared
// group.
func (g CertGroup) String() string {
	if g == (CertGroup{}) {
		return "no compute group"
	}
	uri := groupURIScheme + "://" + groupURIHost + "/"
	if g.Account != "" {
		uri += url.PathEscape(g.Account) + "/"
	}
	return uri + url.PathEscape(g.Name)
}

// certGroup returns the group in the certificate. URIs for other uses are ignored.
func certGroup(cert *x509.Certificate) (CertGroup, error) {
	var group CertGroup
	for _, uri := range cert.URIs {
		if uri.Scheme != groupURIScheme {
			continue
		}
		g, ok := parseGroup(uri)
		if !ok {
			return CertGroup{}, moerr.NewInternalErrorNoCtxf("invalid compute group %q in the certificate", uri)
		}
		if group != (CertGroup{}) {
			return CertGroup{}, moerr.NewInternalErrorNoCtx("more than one compute group in the certificate")
		}
		group = g
	}
	return group, nil
}

func parseGroup(uri *url.URL) (CertGroup, bool) {
	if uri.Host != groupURIHost || uri.User != nil || uri.RawQuery != "" || uri.Fragment != "" {
		return CertGroup{}, false
	}
	parts := strings.Split(strings.TrimPrefix(uri.EscapedPath(), "/"), "/")
	if len(parts) > 2 {
		return CertGroup{}, false
	}
	for i, part := range parts {
		value, err := url.PathUnescape(part)
		if err != nil || value == "" {
			return CertGroup{}, false
		}
		parts[i] = value
	}
	// Names of groups are compared without case, names of accounts with it.
	group := CertGroup{Name: strings.ToLower(parts[len(parts)-1])}
	if len(parts) == 2 {
		group.Account = parts[0]
	}
	return group, true
}

func checkGroup(cert *x509.Certificate, want CertGroup) error {
	got, err := certGroup(cert)
	if err != nil {
		return err
	}
	if got != want {
		return moerr.NewInternalErrorNoCtxf("the certificate is for %s, not for %s", got, want)
	}
	return nil
}

// verifyGroup checks the certificate of the other side.
func (s *Security) verifyGroup(cert *x509.Certificate) error {
	if s.group == nil {
		return nil
	}
	return checkGroup(cert, *s.group)
}

// CheckOwnGroup returns an error if the certificate of this node is not for the
// group. Without certificate files there is nothing to check.
func (s *Security) CheckOwnGroup(group CertGroup) error {
	if s == nil || s.certs == nil {
		return nil
	}
	if err := checkGroup(s.certs.cert.Leaf, group); err != nil {
		return moerr.NewBadConfigNoCtxf("cert-file does not match the compute group of this CN: %v", err)
	}
	return nil
}

// CheckPeerGroup returns an error if the client of a server with this Security
// uses TLS and its certificate is not for the group. A plain connection is from a
// trusted address and has no certificate.
func (s *Security) CheckPeerGroup(cs ClientSession, group CertGroup) error {
	if s == nil {
		return nil
	}
	var raw net.Conn
	if session, ok := cs.(*clientSession); ok {
		raw = session.conn.RawConn()
	}
	if _, ok := raw.(*net.UnixConn); ok {
		return nil
	}
	conn, ok := raw.(*secureConn)
	if !ok {
		return moerr.NewInternalErrorNoCtx("the connection is closed")
	}
	stream := conn.stream.Load()
	if stream == nil {
		return moerr.NewInternalErrorNoCtx("the connection is closed")
	}
	tlsConn, ok := stream.Conn.(*tls.Conn)
	if !ok {
		return nil
	}
	return checkGroup(tlsConn.ConnectionState().PeerCertificates[0], group)
}
