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

// HTTP/1 connection ownership ends on return to the idle pool or socket
// close. A decoder can have unread buffered output after either event, or
// fail before either event. Keep response bodies out of the accounting.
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
		h.hooks = httptrace.WithClientTrace(context.Background(), &httptrace.ClientTrace{
			GotConn: h.gotConn, PutIdleConn: h.returned,
		})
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
		if lease, ok := req.Context().Value(ctxKeyHTTPLease{}).(*httpConnLease); ok && err == nil {
			lease.origin = connectionOrigin(req, proxy)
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

// A lease belongs to one HTTP request. A just-returned connection can
// already be in use by another request when PutIdleConn runs.
type httpConnLease struct {
	pool   *httpConnPool
	origin httpOrigin
	conn   *profilerConn // protected by pool.mu
}

func (l *httpConnLease) gotConn(info httptrace.GotConnInfo) {
	conn := info.Conn
	for {
		tlsConn, ok := conn.(*tls.Conn)
		if !ok {
			break
		}
		if tlsConn.ConnectionState().NegotiatedProtocol == "h2" {
			return
		}
		conn = tlsConn.NetConn()
	}
	c, ok := conn.(*profilerConn)
	if !ok || c.pool != l.pool {
		return
	}
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if c.closed {
		return
	}
	// Transport retries may move this request to another socket.
	l.releaseLocked()
	if c.owner != nil {
		c.owner.releaseLocked()
	}
	c.owner = l
	c.origin = l.origin
	l.conn = c
	p.busy[c.origin]++
}

func (l *httpConnLease) putIdle(err error) {
	if err != nil {
		// The idle pool rejected this socket. Close will retire it.
		return
	}
	l.pool.mu.Lock()
	l.releaseLocked()
	l.pool.mu.Unlock()
}

func (l *httpConnLease) releaseLocked() {
	if l.conn == nil {
		return
	}
	key := l.conn.origin
	l.conn.owner = nil
	l.conn.origin = httpOrigin{}
	l.conn = nil
	p := l.pool
	p.busy[key]--
	if p.busy[key] == 0 {
		delete(p.busy, key)
	}
}

// A response with no body can return its connection before RoundTrip
// returns. Reuse the two private hooks only after both operations succeed.
// Errors, early close and multiplexed requests need no special cleanup.
type plainHTTPTrace struct {
	httpConnLease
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
		h.origin = httpOrigin{}
		h.pool.plain.Put(h)
	}
}

func (l *httpConnLease) full() bool {
	p := l.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	return l.conn != nil && p.MaxConnsPerHost > 0 && p.busy[l.conn.origin] >= p.MaxConnsPerHost
}
