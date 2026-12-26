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
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

// HTTP/1 keeps a connection busy until its response body reaches EOF or
// closes. Count open bodies on the transport that owns the limit, including
// clients outside FileService. Multiplexed responses do not pin a connection.
type httpResponseSlots struct {
	*http.Transport
	mu   sync.Mutex
	open map[httpOrigin]int
}

type httpOrigin struct {
	scheme, host string
}

func newHTTPTransport(t *http.Transport) http.RoundTripper {
	return wrapRoundTripper(&httpResponseSlots{Transport: t, open: make(map[httpOrigin]int)})
}

func (t *httpResponseSlots) origin(req *http.Request) httpOrigin {
	u := req.URL
	// A forward proxy shares plain HTTP connections across destinations.
	// CONNECT tunnels remain specific to the destination.
	if u.Scheme == "http" && t.Proxy != nil {
		if proxy, err := t.Proxy(req); err == nil && proxy != nil && (proxy.Scheme == "http" || proxy.Scheme == "https") {
			return httpOrigin{host: proxy.Host, scheme: "proxy+" + proxy.Scheme}
		}
	}
	// Explicit and implicit default ports share a connection pool.
	host := u.Host
	if u.Scheme == "https" {
		host = strings.TrimSuffix(host, ":443")
	} else {
		host = strings.TrimSuffix(host, ":80")
	}
	return httpOrigin{scheme: u.Scheme, host: host}
}

func (t *httpResponseSlots) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := t.Transport.RoundTrip(req)
	if err != nil || t.MaxConnsPerHost <= 0 || resp.ProtoMajor != 1 || resp.Body == http.NoBody || resp.StatusCode == http.StatusSwitchingProtocols {
		return resp, err
	}
	key := t.origin(req)
	t.mu.Lock()
	t.open[key]++
	full := t.open[key] >= t.MaxConnsPerHost
	t.mu.Unlock()
	if stats, ok := req.Context().Value(httpTraceKey{}).(*s3ReadStats); ok {
		stats.httpFull.Store(full)
	}
	resp.Body = &httpSlotBody{ReadCloser: resp.Body, slots: t, key: key}
	return resp, nil
}

type httpSlotBody struct {
	io.ReadCloser
	slots    *httpResponseSlots
	key      httpOrigin
	released atomic.Bool
}

func (b *httpSlotBody) release() {
	if b.released.Swap(true) {
		return
	}
	t := b.slots
	t.mu.Lock()
	if t.open[b.key] == 1 {
		delete(t.open, b.key)
	} else {
		t.open[b.key]--
	}
	t.mu.Unlock()
}

func (b *httpSlotBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.release()
	}
	return n, err
}

func (b *httpSlotBody) Close() error {
	err := b.ReadCloser.Close()
	b.release()
	return err
}
