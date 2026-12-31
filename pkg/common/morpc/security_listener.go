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
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	"go.uber.org/zap"
)

const defaultHandshakeTimeout = 10 * time.Second

// secureListener applies a Security to the connections of a listener.
type secureListener struct {
	net.Listener
	security         *Security
	logger           *zap.Logger
	refusals         *logutil.RateLimitedLogger
	handshakeTimeout time.Duration
}

func newSecureListener(name, address string, security *Security) (net.Listener, error) {
	network := "tcp4" // as goetty does
	if before, after, ok := strings.Cut(address, "://"); ok {
		network, address = before, after
	}
	listener, err := net.Listen(network, address)
	if err != nil {
		return nil, err
	}
	// The logger of a server only has fatal messages.
	logger := getLogger("").RawLogger().Named(name)
	return &secureListener{
		Listener:         listener,
		security:         security,
		logger:           logger,
		refusals:         logutil.NewRateLimitedLogger(logger),
		handshakeTimeout: defaultHandshakeTimeout,
	}, nil
}

// Accept does not wait for data of the client. The first Read or Write of the
// connection decides between plain and TLS.
func (l *secureListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	c := &secureConn{Conn: raw, listener: l}
	if addr, ok := raw.RemoteAddr().(*net.TCPAddr); ok {
		c.trusted = l.security.trusts(addr.AddrPort().Addr())
	}
	if c.plainAllowed() {
		// It may stay idle before its first message, as without Security.
		return c, nil
	}
	c.limitHandshake()
	return c, nil
}

// secureConn is an accepted connection. The embedded Conn is the TCP connection,
// also with TLS, so deadlines apply to it.
type secureConn struct {
	net.Conn
	listener *secureListener
	trusted  bool

	// goetty clears the read deadline before each read, so a timer that closes
	// the connection limits the handshake.
	timer    *time.Timer
	timedOut atomic.Bool

	once   sync.Once
	err    error
	stream atomic.Pointer[streamConn] // set when plain or TLS is decided
}

type streamConn struct {
	net.Conn
}

func (c *secureConn) plainAllowed() bool {
	return c.trusted || !c.listener.security.refusePlain
}

func (c *secureConn) limitHandshake() {
	c.timer = time.AfterFunc(c.listener.handshakeTimeout, func() {
		c.timedOut.Store(true)
		_ = c.Conn.Close()
	})
}

func (c *secureConn) Read(b []byte) (int, error) {
	s, err := c.negotiated()
	if err != nil {
		return 0, err
	}
	return s.Read(b)
}

func (c *secureConn) Write(b []byte) (int, error) {
	s, err := c.negotiated()
	if err != nil {
		return 0, err
	}
	return s.Write(b)
}

func (c *secureConn) Close() error {
	if s := c.stream.Load(); s != nil {
		return s.Close()
	}
	return c.Conn.Close()
}

func (c *secureConn) negotiated() (*streamConn, error) {
	if s := c.stream.Load(); s != nil {
		return s, nil
	}
	c.once.Do(func() {
		s, err := c.negotiate()
		if c.timer != nil && !c.timer.Stop() && err == nil {
			err = net.ErrClosed // the timer has closed or is closing it
		}
		if err != nil {
			if c.timedOut.Load() {
				err = moerr.NewInternalErrorNoCtxf("no TLS handshake within %s", c.listener.handshakeTimeout)
			}
			c.err = err
			if err != io.EOF && !errors.Is(err, net.ErrClosed) {
				c.listener.refusals.Error("refuse-conn", "rpc connection refused",
					zap.Stringer("remote", c.RemoteAddr()), zap.Error(err))
			}
			return
		}
		c.stream.Store(&streamConn{Conn: s})
	})
	if c.err != nil {
		return nil, c.err
	}
	return c.stream.Load(), nil
}

func (c *secureConn) negotiate() (net.Conn, error) {
	// Each message starts with its length in 4 bytes. The first 3 bytes of a TLS
	// connection would be the length of a message of about 369 MB.
	first := make([]byte, 3)
	if n, err := io.ReadFull(c.Conn, first); err != nil {
		if n > 0 && errors.Is(err, io.ErrUnexpectedEOF) {
			err = io.EOF
		}
		return nil, err
	}
	conn := &prefixConn{Conn: c.Conn, prefix: first}
	remote := zap.Stringer("remote", c.RemoteAddr())
	if first[0] != 0x16 || first[1] != 0x03 || first[2] > 0x04 {
		if !c.plainAllowed() {
			return nil, moerr.NewInternalErrorNoCtx("plain connection from an address that is not in trusted-networks")
		}
		c.listener.logger.Info("rpc connection accepted", remote, zap.Bool("tls", false))
		return conn, nil
	}
	if c.listener.security.certs == nil {
		return nil, moerr.NewInternalErrorNoCtx("TLS connection, but this node has no certificate files")
	}
	if c.timer == nil {
		c.limitHandshake()
	}
	tlsConn := tls.Server(conn, &tls.Config{
		MinVersion:         tls.VersionTLS13,
		GetConfigForClient: c.listener.security.serverConfig,
	})
	if err := tlsConn.HandshakeContext(context.Background()); err != nil {
		return nil, err
	}
	c.listener.logger.Info("rpc connection accepted", remote, zap.Bool("tls", true),
		zap.Stringer("subject", tlsConn.ConnectionState().PeerCertificates[0].Subject))
	return tlsConn, nil
}

// prefixConn returns the bytes that were already read again. Only one goroutine
// reads.
type prefixConn struct {
	net.Conn
	prefix []byte
}

func (c *prefixConn) Read(b []byte) (int, error) {
	if len(c.prefix) > 0 {
		n := copy(b, c.prefix)
		c.prefix = c.prefix[n:]
		return n, nil
	}
	return c.Conn.Read(b)
}
