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
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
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
	key := httpOrigin{scheme: "https", host: "example.org", port: "443"}
	old.acquire(key)
	old.gotConn(httptrace.GotConnInfo{Conn: a})
	next.acquire(key)
	next.gotConn(httptrace.GotConnInfo{Conn: a, Reused: true})
	old.putIdle(nil)
	require.False(t, old.full())
	require.True(t, next.full())
	require.Equal(t, 1, pool.busy[next.origin])
	next.acquire(key)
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

// A transparent retry may select another proxy while the old dial is
// still running. A late callback must never free the new proxy's socket.
func TestHTTPConnectionSetupRetry(t *testing.T) {
	for _, change := range []bool{false, true} {
		t.Run("change-proxy-"+strconv.FormatBool(change), func(t *testing.T) {
			p := &httpConnPool{Transport: &http.Transport{MaxConnsPerHost: 2}, busy: make(map[httpOrigin]int)}
			a := httpOrigin{scheme: "https", host: "example.org", proxy: "http://first"}
			b := a
			if change {
				b.proxy = "http://second"
			}
			l := &httpConnLease{pool: p}
			l.acquire(a)
			l.startSetup()
			require.Equal(t, 1, p.busy[a])
			l.release()
			require.Equal(t, 1, p.busy[a])
			l.acquire(b)
			l.startSetup()
			if change {
				require.Equal(t, map[httpOrigin]int{a: 1, b: 1}, p.busy)
			} else {
				require.Equal(t, map[httpOrigin]int{a: 2}, p.busy)
			}
			l.finishSetup()
			conn := &profilerConn{pool: p}
			l.gotConn(httptrace.GotConnInfo{Conn: conn})
			require.Equal(t, !change, l.full())
			l.finishSetup()
			require.Equal(t, map[httpOrigin]int{b: 1}, p.busy)
			l.putIdle(nil)
			require.Empty(t, p.busy)
		})
	}
}

// A blocked dial already occupies one MaxConnsPerHost slot. Its failure
// must restore capacity even though GotConn and PutIdleConn never run.
func TestHTTPConnectionPendingDial(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	blocked := make(chan struct{})
	resume := make(chan struct{})
	var attempts atomic.Int32
	dialErr := errors.New("dial failed")
	tr := newHTTPTransport(&http.Transport{
		MaxConnsPerHost: 2,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if attempts.Add(1) == 1 {
				close(blocked)
				select {
				case <-resume:
				case <-ctx.Done():
				}
				return nil, dialErr
			}
			return httpDialer.DialContext(ctx, network, addr)
		},
	})
	defer tr.upstream.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	failed := make(chan error, 1)
	go func() {
		resp, err := tr.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
		}
		failed <- err
	}()
	select {
	case <-blocked:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	open := func(full bool) io.ReadCloser {
		t.Helper()
		stats := new(s3ReadStats)
		resp, err := tr.RoundTrip(req.WithContext(context.WithValue(ctx, httpTraceKey{}, stats)))
		require.NoError(t, err)
		t.Cleanup(func() { _ = resp.Body.Close() })
		require.Equal(t, full, stats.httpFull.Load())
		return resp.Body
	}
	// Keep the second connection busy until the blocked dial fails.
	// Otherwise Transport can satisfy the first request with that connection.
	body := open(true)
	close(resume)
	select {
	case err := <-failed:
		require.ErrorIs(t, err, dialErr)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = io.Copy(io.Discard, body)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, open(false))
	require.NoError(t, err)
}

// Transport can continue dialing after a request is cancelled or when an
// existing connection becomes available first. Hold the ClientHello until
// we observe the next request's pressure, without relying on a timeout.
func TestHTTPConnectionDetachedHandshake(t *testing.T) {
	for _, mode := range []string{"cancel", "handoff", "handoff-with-trace"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			entered, resume := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, "response")
			}))
			var pause atomic.Bool
			srv.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
				if pause.CompareAndSwap(true, false) {
					close(entered)
					select {
					case <-resume:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				return nil, nil
			}}
			srv.StartTLS()
			defer srv.Close()
			tr := newHTTPTransport(&http.Transport{
				MaxConnsPerHost: 2,
				TLSClientConfig: srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone(),
			})
			defer tr.upstream.CloseIdleConnections()
			defer unblock()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
			require.NoError(t, err)
			drain := func(body io.ReadCloser) error {
				defer body.Close()
				_, err := io.Copy(io.Discard, body)
				return err
			}
			var seed *http.Response
			if mode != "cancel" {
				seed, err = tr.RoundTrip(req)
				require.NoError(t, err)
				defer seed.Body.Close()
			}
			var starts, finishes atomic.Int32
			peer, stop := context.WithCancel(ctx)
			defer stop()
			if mode == "handoff-with-trace" {
				peer = httptrace.WithClientTrace(peer, &httptrace.ClientTrace{
					TLSHandshakeStart: func() { starts.Add(1) },
					TLSHandshakeDone:  func(tls.ConnectionState, error) { finishes.Add(1) },
				})
			}
			pause.Store(true)
			result := make(chan error, 1)
			go func() {
				resp, err := tr.RoundTrip(req.WithContext(peer))
				if err == nil {
					err = drain(resp.Body)
				}
				result <- err
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if seed == nil {
				stop()
			} else {
				require.NoError(t, drain(seed.Body))
			}
			select {
			case err := <-result:
				if seed == nil {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}

			check := func(full bool) {
				t.Helper()
				stats := new(s3ReadStats)
				resp, err := tr.RoundTrip(req.WithContext(context.WithValue(ctx, httpTraceKey{}, stats)))
				require.NoError(t, err)
				require.NoError(t, drain(resp.Body))
				require.Equal(t, full, stats.httpFull.Load())
			}
			check(true)
			unblock()
			require.Eventually(t, func() bool {
				tr.pool.mu.Lock()
				defer tr.pool.mu.Unlock()
				return len(tr.pool.busy) == 0 && (mode != "handoff-with-trace" || finishes.Load() == 1)
			}, 5*time.Second, time.Millisecond)
			require.Equal(t, starts.Load(), finishes.Load())
			check(false)
		})
	}
}

func TestHTTPConnectionUpgradeTransfersOwnership(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") == "" {
			_, _ = io.WriteString(w, "ok")
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: chat/1\r\n\r\n")
		_ = rw.Flush()
		_, _ = io.Copy(conn, rw.Reader)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tr := newHTTPTransport(&http.Transport{MaxConnsPerHost: 2})
	defer tr.upstream.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Upgrade", "chat/1")
	peer, err := tr.RoundTrip(req)
	require.NoError(t, err)
	defer peer.Body.Close()
	require.Equal(t, http.StatusSwitchingProtocols, peer.StatusCode)
	stats := new(s3ReadStats)
	get, err := http.NewRequestWithContext(context.WithValue(ctx, httpTraceKey{}, stats), http.MethodGet, srv.URL, nil)
	require.NoError(t, err)
	resp, err := tr.RoundTrip(get)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.False(t, stats.httpFull.Load())
	_, err = peer.Body.(io.Writer).Write([]byte("x"))
	require.NoError(t, err)
	var buf [1]byte
	_, err = io.ReadFull(peer.Body, buf[:])
	require.NoError(t, err)
	require.Equal(t, byte('x'), buf[0])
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
