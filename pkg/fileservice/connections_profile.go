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
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"runtime"
	"sync/atomic"

	"github.com/google/pprof/profile"
	"github.com/matrixorigin/matrixone/pkg/common/malloc"
)

var connectionsProfiler = malloc.NewProfiler[connectionsProfileSample]("http-conns")

func init() {
	http.HandleFunc("/debug/http_conns", func(w http.ResponseWriter, req *http.Request) {
		connectionsProfiler.Write(w)
	})
}

func WriteHTTPConnsProfile(w io.Writer) error {
	return connectionsProfiler.Write(w)
}

type connectionsProfileSample struct {
	All   malloc.ShardedCounter[uint64, atomic.Uint64, *atomic.Uint64]
	Alive malloc.ShardedCounter[int64, atomic.Int64, *atomic.Int64]
}

var _ malloc.SampleValues[connectionsProfileSample] = new(connectionsProfileSample)

func (c *connectionsProfileSample) DefaultSampleType() string {
	return "all"
}

func (c *connectionsProfileSample) Init() {
	c.All = *malloc.NewShardedCounter[uint64, atomic.Uint64](runtime.GOMAXPROCS(0))
	c.Alive = *malloc.NewShardedCounter[int64, atomic.Int64](runtime.GOMAXPROCS(0))
}

func (c *connectionsProfileSample) SampleTypes() []*profile.ValueType {
	return []*profile.ValueType{
		{
			Type: "all",
			Unit: "conn",
		},
		{
			Type: "alive",
			Unit: "conn",
		},
	}
}

func (c *connectionsProfileSample) Values() []int64 {
	return []int64{
		int64(c.All.Load()),
		c.Alive.Load(),
	}
}

type dialContextFunc = func(ctx context.Context, network, addr string) (net.Conn, error)

func wrapDialContext(upstream dialContextFunc, pool *httpConnPool) dialContextFunc {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := upstream(ctx, network, addr)
		if err != nil {
			return conn, err
		}
		v := ctx.Value(CtxKeyConnsProfileSample)
		if v == nil {
			return conn, err
		}
		sample := v.(*connectionsProfileSample)
		sample.All.Add(1)
		sample.Alive.Add(1)
		return &profilerConn{
			Conn:   conn,
			sample: sample,
			pool:   pool,
		}, nil
	}
}

type profilerConn struct {
	net.Conn
	sample *connectionsProfileSample
	pool   *httpConnPool
	owner  *httpConnLease // protected by pool.mu
	closed bool
}

func (p *profilerConn) Close() error {
	p.pool.mu.Lock()
	if !p.closed {
		p.closed = true
		if p.owner != nil {
			p.owner.releaseLocked()
		}
		p.sample.Alive.Add(-1)
	}
	p.pool.mu.Unlock()
	return p.Conn.Close()
}

func wrapRoundTripper[T http.RoundTripper](upstream T) *profilerRoundTripper[T] {
	return &profilerRoundTripper[T]{
		upstream: upstream,
	}
}

type profilerRoundTripper[T http.RoundTripper] struct {
	upstream T
	pool     *httpConnPool
}

type ctxKeyConnsProfileSample struct{}

var CtxKeyConnsProfileSample ctxKeyConnsProfileSample

type ctxKeyHTTPLease struct{}

// Keep the caller's cancellation, deadlines and values. Only plain HTTP
// requests share reusable callback contexts, which contain no caller data.
type httpRequestContext struct {
	context.Context
	sample *connectionsProfileSample
	lease  *httpConnLease
	hooks  context.Context
}

func (c *httpRequestContext) Value(k any) any {
	if k == CtxKeyConnsProfileSample {
		return c.sample
	}
	if k == (ctxKeyHTTPLease{}) {
		return c.lease
	}
	if c.hooks != nil {
		if v := c.hooks.Value(k); v != nil {
			return v
		}
	}
	return c.Context.Value(k)
}

// Clone a caller's trace and chain only our two hooks. Attaching a second
// trace to the parent would compose those callbacks using reflection.
// The clone belongs to this request, including any late callbacks.
func (c *httpRequestContext) withCallerTrace(parent *httptrace.ClientTrace) {
	h := &struct {
		httpConnLease
		httptrace.ClientTrace
	}{ClientTrace: *parent}
	gotConn, putIdle := parent.GotConn, parent.PutIdleConn
	h.GotConn = func(info httptrace.GotConnInfo) {
		h.gotConn(info)
		if gotConn != nil {
			gotConn(info)
		}
	}
	h.PutIdleConn = func(err error) {
		h.putIdle(err)
		if putIdle != nil {
			putIdle(err)
		}
	}
	c.lease = &h.httpConnLease
	c.hooks = httptrace.WithClientTrace(context.Background(), &h.ClientTrace)
}

func (p *profilerRoundTripper[T]) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx := &httpRequestContext{Context: req.Context(), sample: connectionsProfiler.Sample(1, 1)}
	marker := req.Context().Value(httpTraceKey{})
	var plain *plainHTTPTrace
	if marker != nil {
		info := newTraceInfo()
		ctx.lease = &info.lease
		ctx.lease.pool = p.pool
		ctx.Context = httptrace.WithClientTrace(ctx.Context, info.trace)
	} else if p.pool != nil {
		if caller := httptrace.ContextClientTrace(ctx.Context); caller != nil {
			ctx.withCallerTrace(caller)
			ctx.lease.pool = p.pool
		} else {
			plain = p.pool.plain.Get().(*plainHTTPTrace)
			ctx.lease, ctx.hooks = &plain.httpConnLease, plain.hooks
		}
	}

	resp, err := p.upstream.RoundTrip(req.WithContext(ctx))
	if p.pool == nil {
		return resp, err
	}
	if err != nil {
		// A failed dial or handshake has no idle or close callback.
		ctx.lease.release()
		return resp, err
	}
	resp.Request = req
	if _, switched := resp.Body.(io.Writer); switched {
		// net/http hands a writable upgraded socket to the caller and
		// removes it from MaxConnsPerHost without closing it.
		ctx.lease.release()
	}
	if stats, ok := marker.(*s3ReadStats); ok {
		stats.httpFull.Store(ctx.lease.full())
	}
	if plain != nil {
		plain.done()
	}
	return resp, nil
}
