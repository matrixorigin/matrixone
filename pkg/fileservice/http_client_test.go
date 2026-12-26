// Copyright 2024 Matrix Origin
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
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewHTTPClient(t *testing.T) {

	curve := elliptic.P384()
	privateKey, err := ecdsa.GenerateKey(curve, rand.Reader)
	assert.Nil(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"foo"},
		},
		KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, &privateKey.PublicKey, privateKey)
	assert.Nil(t, err)
	f, err := os.CreateTemp(t.TempDir(), "*")
	assert.Nil(t, err)
	err = pem.Encode(f, &pem.Block{
		Type:  "CERTIFICATE",
		Bytes: cert,
	})
	assert.Nil(t, err)
	err = f.Close()
	assert.Nil(t, err)

	client := newHTTPClient(ObjectStorageArguments{
		CertFiles: []string{
			"/file-does-not-exist",
			f.Name(),
		},
	})
	_ = client
}

func TestHTTPConnectionOrigins(t *testing.T) {
	var proxy *url.URL
	origin := func(raw string) httpOrigin {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, raw, nil)
		require.NoError(t, err)
		return connectionOrigin(req, proxy)
	}
	require.Equal(t, origin("http://a"), origin("http://a:80/path"))
	require.Equal(t, origin("https://[::1]"), origin("https://[::1]:443"))
	require.NotEqual(t, origin("http://a"), origin("https://a"))
	require.NotEqual(t, origin("http://a"), origin("http://a:8080"))
	require.Equal(t, origin("http://a"), origin("http://a:"))
	require.Equal(t, origin("https://bücher.example"), origin("https://xn--bcher-kva.example:443"))
	require.NotEqual(t, origin("https://bücher.example"), origin("https://bucher.example"))
	direct := origin("https://a")
	proxy = &url.URL{Scheme: "http", Host: "proxy:3128"}
	require.Equal(t, origin("http://a"), origin("http://b"))
	require.NotEqual(t, origin("https://a"), origin("https://b"))
	tunnel := origin("https://a")
	require.NotEqual(t, direct, tunnel)
	proxy.Host = "other:3128"
	require.NotEqual(t, tunnel, origin("https://a"))
	proxy.Scheme = "socks5"
	require.NotEqual(t, origin("http://a"), origin("http://b"))
}

// The transport must see the same pool pressure for an IDN and its
// ASCII form, even when the first response belongs to an ordinary client.
func TestHTTPConnectionOriginReuse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "hello")
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	transport := newHTTPTransport(&http.Transport{
		MaxConnsPerHost:     2,
		MaxIdleConnsPerHost: 2,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return httpDialer.DialContext(ctx, network, srv.Listener.Addr().String())
		},
	})
	defer transport.upstream.CloseIdleConnections()
	get := func(ctx context.Context, target string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		require.NoError(t, err)
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		return resp
	}
	peer := get(ctx, "http://bücher.example")
	defer peer.Body.Close()
	stats := new(s3ReadStats)
	marked := context.WithValue(ctx, httpTraceKey{}, stats)
	same := get(marked, "http://xn--bcher-kva.example:80")
	defer same.Body.Close()
	require.True(t, stats.httpFull.Load())
	other := get(marked, "http://xn--bcher-kva.example:8080")
	defer other.Body.Close()
	require.False(t, stats.httpFull.Load())

	_, err := io.Copy(io.Discard, peer.Body)
	require.NoError(t, err)
	var reused bool
	traced := httptrace.WithClientTrace(marked, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { reused = info.Reused },
	})
	again := get(traced, "http://xn--bcher-kva.example")
	defer again.Body.Close()
	require.True(t, reused)
	require.True(t, stats.httpFull.Load())
}

func TestHTTPConnectionCloseAfterReadError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "5")
		_, _ = io.WriteString(w, "abc")
	}))
	defer srv.Close()
	transport := &http.Transport{MaxConnsPerHost: 1}
	slots := newHTTPTransport(transport)
	count := func() int {
		slots.pool.mu.Lock()
		defer slots.pool.mu.Unlock()
		return len(slots.pool.busy)
	}
	defer transport.CloseIdleConnections()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := slots.RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, 1, count())
	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NoError(t, resp.Body.Close())
	// On a truncated response net/http can unblock Body.Close just
	// before its read loop physically closes the connection.
	require.Eventually(t, func() bool { return count() == 0 }, 5*time.Second, time.Millisecond)
}

// PutIdleConn may run after net/http has handed the same socket to another
// request. Neither the old hook nor a retry's abandoned connection owns it.
func TestHTTPConnectionHandoff(t *testing.T) {
	pool := &httpConnPool{
		Transport: &http.Transport{MaxConnsPerHost: 1},
		busy:      make(map[httpOrigin]int),
	}
	socket := func() *profilerConn {
		left, right := net.Pipe()
		t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
		sample := new(connectionsProfileSample)
		sample.Init()
		sample.Alive.Add(1)
		return &profilerConn{Conn: left, pool: pool, sample: sample}
	}
	a, b := socket(), socket()
	old, next := &httpConnLease{pool: pool}, &httpConnLease{pool: pool}
	old.gotConn(httptrace.GotConnInfo{Conn: a})
	next.gotConn(httptrace.GotConnInfo{Conn: a, Reused: true})
	old.putIdle(nil)
	require.False(t, old.full())
	require.True(t, next.full())
	require.Equal(t, 1, pool.busy[next.origin])
	next.gotConn(httptrace.GotConnInfo{Conn: b})
	require.NoError(t, a.Close())
	require.True(t, next.full())
	next.putIdle(io.ErrClosedPipe)
	require.True(t, next.full())
	require.NoError(t, b.Close())
	next.putIdle(nil)
	require.Empty(t, pool.busy)
	require.Zero(t, b.sample.Alive.Load())
}

func TestHTTPConnectionLifetime(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789abcdef"), 8192)
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	_, err := z.Write(data)
	require.NoError(t, err)
	require.NoError(t, z.Close())
	canceled := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gzip":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(compressed.Len()))
			_, _ = w.Write(compressed.Bytes())
		case "/invalid":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			_, _ = w.Write(data)
		case "/cancel":
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			close(canceled)
		}
	}))
	defer srv.Close()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	transport := newHTTPTransport(&http.Transport{MaxConnsPerHost: 1})
	defer transport.upstream.CloseIdleConnections()
	busy := func() int {
		transport.pool.mu.Lock()
		defer transport.pool.mu.Unlock()
		return len(transport.pool.busy)
	}
	open := func(ctx context.Context, path string) io.ReadCloser {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
		require.NoError(t, err)
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		require.Same(t, req, resp.Request)
		require.Equal(t, 1, busy())
		return resp.Body
	}

	// The compressed message fits in one transport read. Most of the
	// decoded output is still unread when the socket is available again.
	r := open(ctx, "/gzip")
	defer r.Close()
	var buf [1]byte
	_, err = r.Read(buf[:])
	require.NoError(t, err)
	require.Zero(t, busy())
	tail, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data[1:], tail)

	// A decoder error does not return a connection with unread wire data.
	bad := open(ctx, "/invalid")
	defer bad.Close()
	_, err = bad.Read(buf[:])
	require.ErrorIs(t, err, gzip.ErrHeader)
	require.Equal(t, 1, busy())
	require.NoError(t, bad.Close())
	require.Eventually(t, func() bool { return busy() == 0 }, 5*time.Second, time.Millisecond)

	// Cancellation closes the socket even with a deferred Body.Close.
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	pending := open(readCtx, "/cancel")
	defer pending.Close()
	cancel()
	select {
	case <-canceled:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.Zero(t, busy())
}
