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

package fileservice

import (
	"context"
	"crypto/tls"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/net/idna"
)

// Count demand for HTTP/1 slots, including requests waiting for a
// connection. A decoder can outlive its socket or fail before the socket
// is free, so response bodies cannot tell us when a slot becomes available.
type httpConnPool struct {
	*http.Transport
	mu    sync.Mutex
	busy  map[httpOrigin]int
	plain sync.Pool
}

type httpOrigin struct {
	scheme, host, port, proxy string
	onlyH1                    bool
}

func newHTTPTransport(t *http.Transport) *profilerRoundTripper[*http.Transport] {
	pool := &httpConnPool{Transport: t, busy: make(map[httpOrigin]int)}
	pool.plain.New = func() any {
		h := &plainHTTPTrace{httpConnLease: httpConnLease{pool: pool}}
		h.trace.GotConn = h.gotConn
		h.trace.PutIdleConn = h.returned
		h.hooks = httptrace.WithClientTrace(context.Background(), &h.trace)
		return h
	}
	// Observe the proxy decision made by Transport itself. A second call
	// could select a different proxy, and would penalize every request.
	selectProxy := t.Proxy
	t.Proxy = func(req *http.Request) (*url.URL, error) {
		var proxy *url.URL
		var err error
		if selectProxy != nil {
			proxy, err = selectProxy(req)
		}
		if err == nil {
			if lease, _ := req.Context().Value(ctxKeyHTTPLease{}).(*httpConnLease); lease != nil {
				lease.acquire(connectionOrigin(req, proxy))
			}
		}
		return proxy, err
	}
	dial := t.DialContext
	if dial == nil {
		dial = httpDialer.DialContext
	}
	t.DialContext = wrapDialContext(dial, pool)
	transport := wrapRoundTripper(t)
	transport.pool = pool
	return transport
}

// Match net/http's connectMethod.key and canonicalAddr. Keeping the port
// separate avoids building another host:port string on each request.
func connectionOrigin(req *http.Request, proxy *url.URL) httpOrigin {
	u := req.URL
	key := httpOrigin{scheme: u.Scheme}
	if strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
		for token := range strings.SplitSeq(req.Header.Get("Connection"), ",") {
			if strings.EqualFold(strings.TrimSpace(token), "upgrade") {
				key.onlyH1 = true
				break
			}
		}
	}
	if proxy != nil {
		key.proxy = proxy.String()
		// A forward proxy can reuse a socket across plain HTTP targets.
		if u.Scheme == "http" && (proxy.Scheme == "http" || proxy.Scheme == "https") {
			return key
		}
	}
	key.port = u.Port()
	if key.port == "" {
		if u.Scheme == "https" {
			key.port = "443"
		} else {
			key.port = "80"
		}
	}
	key.host = u.Hostname()
	// As in net/http, preserve ASCII spelling and invalid IDNs verbatim.
	for _, r := range key.host {
		if r >= utf8.RuneSelf {
			if ascii, err := idna.Lookup.ToASCII(key.host); err == nil {
				key.host = ascii
			}
			break
		}
	}
	return key
}

// A lease starts at transport route selection, before dialing or TLS.
// A retry replaces the previous attempt. An idle callback can arrive
// after the same socket has been handed to another request.
type httpConnLease struct {
	pool *httpConnPool

	// Protected by pool.mu. An active lease without a socket is pending.
	origin httpOrigin
	conn   *profilerConn
	active bool
}

func (l *httpConnLease) acquire(origin httpOrigin) {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	l.releaseLocked()
	l.origin = origin
	l.active = true
	p.busy[origin]++
}

func (l *httpConnLease) gotConn(info httptrace.GotConnInfo) {
	conn := info.Conn
	for {
		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			break
		}
		if tlsConn.ConnectionState().NegotiatedProtocol == "h2" {
			l.release()
			return
		}
		conn = tlsConn.NetConn()
	}
	c, ok := conn.(*profilerConn)
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if !ok || c.pool != p || c.closed {
		l.releaseLocked()
		return
	}
	if !l.active || c.owner == l {
		return
	}
	if c.owner != nil {
		c.owner.releaseLocked()
	}
	c.owner = l
	l.conn = c
}

func (l *httpConnLease) putIdle(err error) {
	// If the pool rejected the connection, Close will retire it.
	if err == nil {
		l.release()
	}
}

func (l *httpConnLease) release() {
	l.pool.mu.Lock()
	l.releaseLocked()
	l.pool.mu.Unlock()
}

func (l *httpConnLease) releaseLocked() {
	if !l.active {
		return
	}
	if l.conn != nil {
		l.conn.owner = nil
		l.conn = nil
	}
	p := l.pool
	p.busy[l.origin]--
	if p.busy[l.origin] == 0 {
		delete(p.busy, l.origin)
	}
	l.active = false
	l.origin = httpOrigin{}
}

func (l *httpConnLease) full() bool {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	return l.conn != nil && p.MaxConnsPerHost > 0 && p.busy[l.origin] >= p.MaxConnsPerHost
}

// A response with no body can return its connection before RoundTrip
// returns. Reuse the two private hooks only after both operations succeed.
// Errors, early close and multiplexed requests need no special cleanup.
type plainHTTPTrace struct {
	httpConnLease
	trace    httptrace.ClientTrace
	hooks    context.Context
	finished atomic.Bool
}

func (h *plainHTTPTrace) returned(err error) {
	h.putIdle(err)
	if err == nil {
		h.done()
	}
}

func (h *plainHTTPTrace) done() {
	if h.finished.Swap(true) {
		h.finished.Store(false)
		h.pool.plain.Put(h)
	}
}
