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
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"errors"
	"io"
	"iter"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/system"
	"github.com/matrixorigin/matrixone/pkg/defines"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"github.com/prometheus/client_golang/prometheus"
)

// requestClass is the priority class of a request to object storage.
type requestClass uint8

const (
	foregroundRequest requestClass = iota
	backgroundRequest
)

type backgroundRequestKey struct{}

// withBackgroundRequests returns ctx under which requests to object storage are background.
func withBackgroundRequests(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundRequestKey{}, true)
}

type promotionKey struct{}

// withPromotion returns ctx under which requests to object storage are background until
// promoted is closed.
func withPromotion(ctx context.Context, promoted <-chan struct{}) context.Context {
	return context.WithValue(ctx, promotionKey{}, promoted)
}

func promotionOf(ctx context.Context) <-chan struct{} {
	ch, _ := ctx.Value(promotionKey{}).(<-chan struct{})
	return ch
}

func requestClassOf(ctx context.Context) requestClass {
	if promoted := promotionOf(ctx); promoted != nil {
		select {
		case <-promoted:
			return foregroundRequest
		default:
			return backgroundRequest
		}
	}
	if ctx.Value(backgroundRequestKey{}) == true {
		return backgroundRequest
	}
	return foregroundRequest
}

type requestOrderKey struct{}

// requestOrder is where a request waits among those of its class: a larger share first,
// then a sooner due time, in Unix nanoseconds.
type requestOrder struct {
	share int
	due   int64
}

// withRequestOrder returns ctx under which requests wait in order o.
func withRequestOrder(ctx context.Context, o requestOrder) context.Context {
	return context.WithValue(ctx, requestOrderKey{}, o)
}

// requestOrderOf returns the order of a request under ctx: the order ctx carries, or the
// whole share and the time now.
func requestOrderOf(ctx context.Context) requestOrder {
	if o, ok := ctx.Value(requestOrderKey{}).(requestOrder); ok {
		return o
	}
	return requestOrder{share: 10, due: time.Now().UnixNano()}
}

var errServerClosed = moerr.NewInternalErrorNoCtx("fileservice: object storage server closed")

// minRequestRoom is the least room of a server.
const minRequestRoom = 8

// configuredConns is the largest max-conns-per-host of the configured file services of
// the process; 0 when none is configured.
var configuredConns atomic.Int64

// noteConfiguredMaxConnsPerHost records the max-conns-per-host of a configured file
// service, maxConnsPerHost when it is 0.
func noteConfiguredMaxConnsPerHost(conns int) {
	n := int64(cmp.Or(conns, maxConnsPerHost))
	for {
		old := configuredConns.Load()
		if old >= n || configuredConns.CompareAndSwap(old, n) {
			return
		}
	}
}

// configuredMaxConnsPerHost returns the largest configured max-conns-per-host of the
// process, maxConnsPerHost when no file service is configured.
func configuredMaxConnsPerHost() int {
	return int(cmp.Or(configuredConns.Load(), int64(maxConnsPerHost)))
}

// processServices is the number of services in the process that make file services.
var processServices atomic.Int32

// SetProcessServices sets the number of services in the process that make file services;
// the room of each object storage server is the configured room divided by it.
func SetProcessServices(n int) {
	processServices.Store(int32(n))
}

const (
	// serverMemoryDefault is the memory budget of a server when the memory available on
	// the node cannot be measured.
	serverMemoryDefault = 256 << 20
	// serverMemoryPercent is the share, in percent, of the memory available on the node
	// that a server's memory budget is when no budget is configured.
	serverMemoryPercent = 5
	// serverMemoryRefresh is how often the memory available on the node is measured.
	serverMemoryRefresh = time.Second
	// serverMemoryFloor is the least memory budget of a server: a configured budget below
	// it is an error, a measured one is raised to it.
	serverMemoryFloor = 128 << 20
)

// memoryAvailable measures the memory available on the node.
var memoryAvailable = system.MemoryAvailableIncludingCache

// objectStorageServer makes every request to the object storage raw, at most capacity
// at once, and holds the memory budget of the file service. Waiting requests are
// admitted foreground first, then background, each by a larger share, a sooner due time,
// then arrival; background requests run at most backgroundMax at once, as do background
// fills. A running request is never stopped. Memory is taken only when it fits at once: a foreground take within
// the budget, a background one also within half of it.
type objectStorageServer struct {
	raw    ObjectStorage
	shared bool

	rangeRecovery   rangeRecoveryConfig
	rangeRecoveries chan struct{}
	ops             [opCount]prometheus.Gauge
	memory          [2]prometheus.Gauge

	// memoryLimit, when set, is the memory budget; otherwise it is measured.
	memoryLimit int64
	measured    atomic.Int64
	measuredAt  atomic.Int64 // in Unix nanoseconds

	mu            sync.Mutex
	capacity      int
	backgroundMax int
	running       [2]int
	fills         int
	roomQueue
	memoryUsed [2]int64
	closed     bool
	closedCh   chan struct{}
}

// roomQueue is shared by the server and the startup allowance. Each
// owner serializes admission, promotion and withdrawal under its own lock.
type roomQueue struct {
	waiting [2]roomWaiters
	seq     uint64
}

type roomWaiter struct {
	class   requestClass
	order   requestOrder
	seq     uint64
	granted chan struct{}
	// promoted, when set, closes when the background request becomes foreground.
	promoted <-chan struct{}
	// pos is the index in the waiters of its class, -1 once it does not wait.
	pos int
}

// roomWaiters is a heap of the waiters of a class in their order.
type roomWaiters []*roomWaiter

func (h roomWaiters) Len() int { return len(h) }
func (h roomWaiters) Less(i, j int) bool {
	a, b := h[i], h[j]
	if a.order.share != b.order.share {
		return a.order.share > b.order.share
	}
	if a.order.due != b.order.due {
		return a.order.due < b.order.due
	}
	return a.seq < b.seq
}
func (h roomWaiters) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pos, h[j].pos = i, j
}
func (h *roomWaiters) Push(x any) {
	w := x.(*roomWaiter)
	w.pos = len(*h)
	*h = append(*h, w)
}
func (h *roomWaiters) Pop() any {
	old := *h
	w := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	w.pos = -1
	return w
}

// newObjectStorageServer returns a server of raw with room for capacity requests, at
// least 1, half of it, rounded down, for background requests.
func newObjectStorageServer(raw ObjectStorage, capacity int) *objectStorageServer {
	g := &objectStorageServer{raw: raw, closedCh: make(chan struct{})}
	for op, name := range opNames {
		g.ops[op] = metric.FSObjectStorageOperations.WithLabelValues("s3", name)
	}
	g.capacity = max(capacity, 1)
	g.backgroundMax = g.capacity / 2
	g.rangeRecovery = defaultRangeRecovery()
	g.rangeRecoveries = make(chan struct{}, min(8, max(1, g.capacity/4)))
	g.setName("")
	return g
}

// setName identifies the service and labels its memory gauges before use.
func (g *objectStorageServer) setName(name string) {
	g.shared = strings.EqualFold(name, defines.SharedFileServiceName)
	g.memory[foregroundRequest] = metric.FSObjectStorageMemoryGauge.WithLabelValues(name, "foreground")
	g.memory[backgroundRequest] = metric.FSObjectStorageMemoryGauge.WithLabelValues(name, "background")
}

func (g *objectStorageServer) canRunLocked(c requestClass) bool {
	if g.running[foregroundRequest]+g.running[backgroundRequest] >= g.capacity {
		return false
	}
	return c == foregroundRequest || g.running[backgroundRequest] < g.backgroundMax
}

// wait waits for room for a request of class c, in the order of ctx, until ctx ends or g
// closes, and returns the class of the room granted. A background request whose
// promotion of ctx closes waits as a foreground one from then; on a server with no
// background share it is a foreground one.
func (g *objectStorageServer) wait(ctx context.Context, c requestClass) (requestClass, error) {
	if err := ctx.Err(); err != nil {
		return c, err
	}
	if g.backgroundMax == 0 {
		c = foregroundRequest
	}
	var promoted <-chan struct{}
	if c == backgroundRequest {
		if promoted = promotionOf(ctx); promoted != nil {
			select {
			case <-promoted:
				c, promoted = foregroundRequest, nil
			default:
			}
		}
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return c, errServerClosed
	}
	if g.waiting[foregroundRequest].Len() == 0 &&
		(c == foregroundRequest || g.waiting[backgroundRequest].Len() == 0) && g.canRunLocked(c) {
		g.startLocked(c)
		g.mu.Unlock()
		return c, nil
	}
	w := g.enqueue(ctx, c, promoted)
	g.mu.Unlock()
	for {
		select {
		case <-w.granted:
			return w.class, nil
		case <-promoted:
			promoted = nil
			g.promote(w)
		case <-ctx.Done():
			return g.abandon(w, ctx.Err())
		case <-g.closedCh:
			return g.abandon(w, errServerClosed)
		}
	}
}

func (q *roomQueue) enqueue(ctx context.Context, c requestClass, promoted <-chan struct{}) *roomWaiter {
	q.seq++
	w := &roomWaiter{class: c, order: requestOrderOf(ctx), seq: q.seq, granted: make(chan struct{}), promoted: promoted}
	heap.Push(&q.waiting[c], w)
	waitingGauge(c).Inc()
	return w
}

func (q *roomQueue) remove(w *roomWaiter) {
	heap.Remove(&q.waiting[w.class], w.pos)
	waitingGauge(w.class).Dec()
}

func (q *roomQueue) promoteLocked(w *roomWaiter) {
	q.remove(w)
	w.class = foregroundRequest
	heap.Push(&q.waiting[foregroundRequest], w)
	waitingGauge(foregroundRequest).Inc()
}

// promote moves w, while it waits as a background request, to the foreground waiters.
func (g *objectStorageServer) promote(w *roomWaiter) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if w.pos < 0 || w.class == foregroundRequest {
		return
	}
	g.promoteLocked(w)
	g.grantLocked()
}

// movePromotedLocked moves the background waiters whose promotion closed to the
// foreground waiters.
func (q *roomQueue) movePromotedLocked() {
	var moved []*roomWaiter
	for _, w := range q.waiting[backgroundRequest] {
		if w.promoted == nil {
			continue
		}
		select {
		case <-w.promoted:
			moved = append(moved, w)
		default:
		}
	}
	for _, w := range moved {
		q.promoteLocked(w)
	}
}

// abandon ends the wait of w with err, freeing the room it was granted meanwhile.
func (g *objectStorageServer) abandon(w *roomWaiter, err error) (requestClass, error) {
	g.mu.Lock()
	c := w.class
	if w.pos < 0 {
		g.mu.Unlock()
		g.done(c)
		return c, err
	}
	g.remove(w)
	g.grantLocked()
	g.mu.Unlock()
	return c, err
}

func (g *objectStorageServer) startLocked(c requestClass) {
	g.running[c]++
	runningGauge(c).Inc()
}

func (g *objectStorageServer) done(c requestClass) {
	g.mu.Lock()
	g.running[c]--
	runningGauge(c).Dec()
	g.grantLocked()
	g.mu.Unlock()
}

// grantLocked admits the first waiter of each class in order while it can run, the
// background ones only once no foreground request waits. A closed server admits none.
// A background waiter whose promotion closed waits as a foreground one first.
func (g *objectStorageServer) grantLocked() {
	if g.closed {
		return
	}
	g.movePromotedLocked()
	for _, c := range []requestClass{foregroundRequest, backgroundRequest} {
		for g.waiting[c].Len() > 0 && g.canRunLocked(c) {
			w := g.waiting[c][0]
			g.remove(w)
			g.startLocked(c)
			close(w.granted)
		}
		if g.waiting[foregroundRequest].Len() > 0 {
			return
		}
	}
}

// takeFill counts a background fill when fewer than limit run, or fewer than
// backgroundMax, at least 1, when limit is 0, and reports whether it did.
func (g *objectStorageServer) takeFill(limit int) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if limit <= 0 {
		limit = max(g.backgroundMax, 1)
	}
	if g.fills >= limit {
		return false
	}
	g.fills++
	return true
}

// endFill ends a background fill counted by takeFill.
func (g *objectStorageServer) endFill() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.fills--
}

// close ends the waits for room and admits no request from then; running requests run
// on.
func (g *objectStorageServer) close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.closed {
		g.closed = true
		close(g.closedCh)
	}
}

// counts returns the requests running and waiting of each class.
func (g *objectStorageServer) counts() (running, waiting [2]int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for c := range running {
		running[c], waiting[c] = g.running[c], g.waiting[c].Len()
	}
	return
}

func runningGauge(c requestClass) prometheus.Gauge {
	if c == backgroundRequest {
		return metric.FSObjectStorageRequestsBackgroundRunning
	}
	return metric.FSObjectStorageRequestsForegroundRunning
}

func waitingGauge(c requestClass) prometheus.Gauge {
	if c == backgroundRequest {
		return metric.FSObjectStorageRequestsBackgroundWaiting
	}
	return metric.FSObjectStorageRequestsForegroundWaiting
}

// memoryBudget returns the memory budget of g: memoryLimit when set, otherwise
// serverMemoryPercent of the memory available on the node, measured at most once a
// serverMemoryRefresh, or serverMemoryDefault when it cannot be measured, at least
// serverMemoryFloor; 0 for a nil g.
func (g *objectStorageServer) memoryBudget() int64 {
	if g == nil {
		return 0
	}
	if g.memoryLimit > 0 {
		return g.memoryLimit
	}
	now := time.Now().UnixNano()
	at := g.measuredAt.Load()
	// One caller measures once the last measurement is stale; the others keep it meanwhile.
	if at != 0 && (now-at < int64(serverMemoryRefresh) || !g.measuredAt.CompareAndSwap(at, now)) {
		return g.measured.Load()
	}
	bytes := int64(serverMemoryDefault)
	if avail, ok := memoryAvailable(); ok {
		bytes = int64(min(avail/100*serverMemoryPercent, math.MaxInt64))
	}
	bytes = max(bytes, serverMemoryFloor)
	g.measured.Store(bytes)
	g.measuredAt.Store(now)
	return bytes
}

// takeMemory takes n bytes of the memory budget for class c when they fit now: within
// the budget, and, for background, with the background memory within half of it. It never
// waits.
func (g *objectStorageServer) takeMemory(n int64, c requestClass) bool {
	if g == nil {
		return false
	}
	budget := g.memoryBudget()
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.memoryFitsLocked(n, c, budget) {
		return false
	}
	g.memoryUsed[c] += n
	g.memory[c].Add(float64(n))
	return true
}

// memoryFits reports whether n bytes of memory for class c fit now, as takeMemory takes
// them.
func (g *objectStorageServer) memoryFits(n int64, c requestClass) bool {
	if g == nil {
		return false
	}
	budget := g.memoryBudget()
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.memoryFitsLocked(n, c, budget)
}

func (g *objectStorageServer) memoryFitsLocked(n int64, c requestClass, budget int64) bool {
	used := g.memoryUsed[foregroundRequest] + g.memoryUsed[backgroundRequest]
	if n < 0 || used > budget || n > budget-used {
		return false
	}
	return c == foregroundRequest || n <= budget/2-g.memoryUsed[backgroundRequest]
}

// freeMemory frees n bytes of the memory of class c.
func (g *objectStorageServer) freeMemory(n int64, c requestClass) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.memoryUsed[c] -= n
	g.memory[c].Sub(float64(n))
}

// memoryInUse returns the memory taken of each class.
func (g *objectStorageServer) memoryInUse() [2]int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.memoryUsed
}

// requestRoom is the room of a request: held while the request runs and while a retry of
// it does not wait.
type requestRoom struct {
	g       *objectStorageServer
	startup *ReadStartup
	class   requestClass
	// perPage, for a listing, has each page request take the room and free it when it
	// returns.
	perPage bool

	mu      sync.Mutex
	held    bool
	hasSlot bool
	// unroomed is set for a request a closed server makes without room; it and its
	// retries take no room.
	unroomed bool
}

// pageRequest takes the room of the listing ctx runs under, when it takes room per page,
// and returns the function that frees it.
func pageRequest(ctx context.Context) (func(), error) {
	r, _ := ctx.Value(requestKey{}).(*requestRoom)
	if r == nil || !r.perPage {
		return func() {}, nil
	}
	if err := r.resume(ctx); err != nil {
		return nil, err
	}
	return r.end, nil
}

// pagedLister is object storage whose List takes the room of each page request through
// pageRequest.
type pagedLister interface {
	listsPagesWithRoom()
}

type requestKey struct{}

// resume waits for room for r, unless r holds room.
func (r *requestRoom) resume(ctx context.Context) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	held, unroomed, class := r.held, r.unroomed, r.class
	r.mu.Unlock()
	if held || unroomed {
		return nil
	}
	c, hasSlot, err := r.take(ctx, class)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held {
		r.give(c, hasSlot)
		return nil
	}
	r.class, r.held, r.hasSlot = c, true, hasSlot
	return nil
}

// take acquires the query's allowance before waiting for server room.
func (r *requestRoom) take(ctx context.Context, class requestClass) (requestClass, bool, error) {
	hasSlot, err := r.startup.acquire(ctx, class, r.g.closedCh)
	if err != nil {
		return class, false, err
	}
	c, err := r.g.wait(ctx, class)
	if err != nil {
		r.startup.release(hasSlot)
		return c, false, err
	}
	return c, hasSlot, nil
}

func (r *requestRoom) give(c requestClass, hasSlot bool) {
	r.g.done(c)
	r.startup.release(hasSlot)
}

// end frees the room r holds.
func (r *requestRoom) end() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held {
		r.held = false
		r.give(r.class, r.hasSlot)
		r.hasSlot = false
	}
}

func (g *objectStorageServer) readStartup(ctx context.Context) *ReadStartup {
	if !g.shared || g.capacity <= minRequestRoom {
		return nil
	}
	return ReadStartupFromContext(ctx)
}

// acquire waits for room for a request under ctx, in the class and order of ctx, and
// returns it held, for doHeld.
func (g *objectStorageServer) acquire(ctx context.Context) (*requestRoom, error) {
	r := &requestRoom{g: g, startup: g.readStartup(ctx)}
	c, hasSlot, err := r.take(ctx, requestClassOf(ctx))
	if err != nil {
		return nil, err
	}
	r.class, r.held, r.hasSlot = c, true, hasSlot
	return r, nil
}

// pauseRequest frees the room of the request ctx runs under, for a retry to wait, and
// returns the room to resume, or nil.
func pauseRequest(ctx context.Context) *requestRoom {
	r, _ := ctx.Value(requestKey{}).(*requestRoom)
	r.end()
	return r
}

type objectStorageOp int

const (
	opRead objectStorageOp = iota
	opWrite
	opDelete
	opList
	opExists
	opStat
	opCount
)

var opNames = [opCount]string{"read", "write", "delete", "list", "exists", "stat"}

// request is a request Do makes; its unexported method closes it to other packages.
type request interface {
	op() objectStorageOp
}

var requestTypes = []request{statRequest{}, existsRequest{}, deleteRequest{}, copyRequest{}, statIdentityRequest{},
	listRequest{}, rangeRead{}, putRequest{}, publishRequest{}, createMultipartRequest{},
	uploadPartRequest{}, completeMultipartRequest{}, abortMultipartRequest{}}

type (
	statRequest   struct{ key string }
	existsRequest struct{ key string }
	deleteRequest struct{ keys []string }
	// copyRequest copies srcKey of src into dstKey of raw on the provider.
	copyRequest struct {
		src            ObjectStorage
		srcKey, dstKey string
	}
	statIdentityRequest struct{ key string }
	// listRequest takes the next entry of l.
	listRequest struct{ l *listing }
	// putRequest writes the size bytes of body as key.
	putRequest struct {
		key    string
		body   io.ReaderAt
		size   int64
		expire *time.Time
	}
	// publishRequest publishes the file a disk object storage staged at tempPath as key.
	publishRequest         struct{ key, tempPath string }
	createMultipartRequest struct {
		key    string
		expire *time.Time
	}
	// uploadPartRequest writes the size bytes of body as the part num.
	uploadPartRequest struct {
		key, uploadID string
		num           int32
		body          io.ReaderAt
		size          int64
	}
	completeMultipartRequest struct {
		key, uploadID string
		parts         []multipartPart
	}
	abortMultipartRequest struct{ key, uploadID string }
)

func (statRequest) op() objectStorageOp              { return opStat }
func (existsRequest) op() objectStorageOp            { return opExists }
func (deleteRequest) op() objectStorageOp            { return opDelete }
func (copyRequest) op() objectStorageOp              { return opWrite }
func (statIdentityRequest) op() objectStorageOp      { return opStat }
func (listRequest) op() objectStorageOp              { return opCount }
func (rangeRead) op() objectStorageOp                { return opRead }
func (putRequest) op() objectStorageOp               { return opWrite }
func (publishRequest) op() objectStorageOp           { return opWrite }
func (createMultipartRequest) op() objectStorageOp   { return opWrite }
func (uploadPartRequest) op() objectStorageOp        { return opWrite }
func (completeMultipartRequest) op() objectStorageOp { return opWrite }
func (abortMultipartRequest) op() objectStorageOp    { return opWrite }

// result is what a request returns.
type result struct {
	n        int64          // the size of a stat; the bytes a read read
	ok       bool           // whether a key exists; whether raw copied; false at a listing's end
	identity ObjectIdentity // of a statIdentity
	entry    *DirEntry      // of a list
	data     []byte         // of a read into neither buf nor file
	id       string         // the upload of a createMultipart; the etag of an uploadPart
}

// Do waits for room for req in the class and order of ctx, makes req on raw, and frees
// the room.
func (g *objectStorageServer) Do(ctx context.Context, req request) (result, error) {
	r := &requestRoom{g: g, class: requestClassOf(ctx)}
	if req.op() == opRead {
		r.startup = g.readStartup(ctx)
	}
	if q, ok := req.(listRequest); ok {
		r = q.l.room
	}
	return g.doHeld(ctx, r, req)
}

// doHeld makes req on raw with the room r, waiting for it unless r holds it, and frees
// the room once req ends.
func (g *objectStorageServer) doHeld(ctx context.Context, r *requestRoom, req request) (result, error) {
	defer r.end()
	switch req.(type) {
	case copyRequest:
		if _, ok := g.raw.(objectStorageCopier); !ok {
			return result{}, nil
		}
	case statIdentityRequest:
		if _, ok := g.raw.(objectStorageIdentityReader); !ok {
			return result{}, moerr.NewNotSupported(ctx, "object storage identity")
		}
	}
	if err := r.resume(ctx); err != nil {
		// A closed server still makes an abort of a multipart upload, without room.
		if _, abort := req.(abortMultipartRequest); !abort || err != errServerClosed {
			return result{}, err
		}
		r.mu.Lock()
		r.unroomed = true
		r.mu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		return result{}, err
	}
	if op := req.op(); op < opCount {
		g.ops[op].Inc()
	}
	return makeRequest(context.WithValue(withHTTPTrace(ctx), requestKey{}, r), g.raw, req)
}

// makeRequest makes req on raw.
func makeRequest(ctx context.Context, raw ObjectStorage, req request) (res result, err error) {
	switch q := req.(type) {
	case statRequest:
		res.n, err = raw.Stat(ctx, q.key)
	case existsRequest:
		res.ok, err = raw.Exists(ctx, q.key)
	case deleteRequest:
		err = raw.Delete(ctx, q.keys...)
	case copyRequest:
		res.ok, err = raw.(objectStorageCopier).CopyObject(ctx, q.src, q.srcKey, q.dstKey)
	case statIdentityRequest:
		res.identity, err = raw.(objectStorageIdentityReader).StatObjectIdentity(ctx, q.key)
	case listRequest:
		res.entry, err, res.ok = q.l.next()
	case rangeRead:
		res.data, res.n, err = readRangeBody(ctx, raw, q)
	case putRequest:
		err = raw.Write(ctx, q.key, io.NewSectionReader(q.body, 0, q.size), &q.size, q.expire)
	case publishRequest:
		res.ok = true // publish takes ownership of the staged name even on failure.
		err = raw.(*diskObjectStorage).publish(ctx, q.key, q.tempPath)
	case createMultipartRequest:
		res.id, err = raw.(multipartStorage).createMultipart(ctx, q.key, q.expire)
	case uploadPartRequest:
		res.id, err = raw.(multipartStorage).uploadPart(ctx, q.key, q.uploadID, q.num, q.body, q.size)
	case completeMultipartRequest:
		err = raw.(multipartStorage).completeMultipart(ctx, q.key, q.uploadID, q.parts)
	case abortMultipartRequest:
		err = raw.(multipartStorage).abortMultipart(ctx, q.key, q.uploadID)
	}
	return res, err
}

// listing is a listing of raw whose entries listRequests take under room.
type listing struct {
	room *requestRoom
	next func() (*DirEntry, error, bool)
}

// list lists prefix. Object storage that takes room per page request lists with each
// page request holding room while it runs; otherwise each entry is taken by a
// listRequest under room. Entries are yielded with no room held.
func (g *objectStorageServer) list(ctx context.Context, prefix string) iter.Seq2[*DirEntry, error] {
	return func(yield func(*DirEntry, error) bool) {
		_, paged := g.raw.(pagedLister)
		l := &listing{room: &requestRoom{g: g, class: requestClassOf(ctx), perPage: paged}}
		next, stop := iter.Pull2(g.raw.List(context.WithValue(withHTTPTrace(ctx), requestKey{}, l.room), prefix))
		defer stop()
		l.next = next
		g.ops[opList].Inc()
		if paged {
			for {
				entry, err, ok := next()
				if err == nil && !ok || !yield(entry, err) || err != nil {
					return
				}
			}
		}
		for {
			res, err := g.Do(ctx, listRequest{l: l})
			if err == nil && !res.ok || !yield(res.entry, err) || err != nil {
				return
			}
		}
	}
}

// rangeRead is a read of the bytes [start, end) of key, to the end of the object when end
// is negative: into buf, filled as far as the bytes go; or into file at offset, a source
// error then wrapped as a diskCacheSourceError; or, with neither, into the bytes returned.
// Each write into buf or file is recorded in progress; idle, when set, times the source.
type rangeRead struct {
	key        string
	start, end int64
	identity   *ObjectIdentity
	// objectSize, when set, is where the provider notes the size of the object, -1 until
	// its response tells it.
	objectSize *objectSizeNote
	// firstPart marks the first part of a read of a whole object of unknown size.
	firstPart bool
	// rest marks the read to the end of a whole object of unknown size after a first part
	// that read all its bytes.
	rest     bool
	buf      []byte
	file     io.WriterAt
	offset   int64
	progress fillProgress
	idle     *idleReader
}

// readRangeBody makes rr and returns the bytes it read into neither buf nor file, and how
// many it read.
func readRangeBody(ctx context.Context, raw ObjectStorage, rr rangeRead) ([]byte, int64, error) {
	rr.progress.began()
	t0 := time.Now()
	body, err := open(ctx, raw, rr)
	if emptyObject(rr, err) {
		noteObjectSize(withObjectSize(ctx, rr.objectSize), 0)
		return nil, 0, nil
	}
	if err != nil {
		if rr.file != nil {
			err = &diskCacheSourceError{err: err}
		}
		return nil, 0, err
	}
	activeReads.Inc()
	defer activeReads.Dec()
	var data []byte
	var n int64
	switch {
	case rr.buf != nil:
		n, err = readIntoBuffer(body, rr)
	case rr.file != nil:
		n, err = readIntoFile(body, rr)
	default:
		data, err = readRangeContent(ctx, body, rr)
		n = int64(len(data))
	}
	if n == 0 && emptyObject(rr, err) {
		noteObjectSize(withObjectSize(ctx, rr.objectSize), 0)
		data, err = nil, nil
	}
	_ = body.Close()
	metric.S3ReadIOBytesHistogram.Observe(float64(n))
	if err == nil && rr.end >= 0 && n == rr.end-rr.start {
		rangeReadCosts.observe(n, time.Since(t0))
	}
	return data, n, err
}

const (
	maxRangePrealloc          = int64(16 << 20)
	rangePreallocProcessLimit = int64(64 << 20)
	maxRangeReadAheadFactor   = 4
)

// Like upload part buffers, speculative range buffers share a process cap
// in addition to each server's foreground and background memory limits.
var rangePreallocBytes atomic.Int64

// takeRangeMemory never waits for memory while holding a request slot.
// Keep the class at admission so a retry promotion cannot change the refund.
func (r *requestRoom) takeRangeMemory(size int64) (requestClass, bool) {
	if rangePreallocBytes.Add(size) > rangePreallocProcessLimit {
		rangePreallocBytes.Add(-size)
		return 0, false
	}
	r.mu.Lock()
	class := r.class
	r.mu.Unlock()
	if !r.g.takeMemory(size, class) {
		rangePreallocBytes.Add(-size)
		return 0, false
	}
	return class, true
}

func readRangeContent(ctx context.Context, body io.Reader, rr rangeRead) ([]byte, error) {
	if rr.start < 0 || rr.end <= rr.start || rr.firstPart || rr.rest {
		return io.ReadAll(body)
	}
	expected := rr.end - rr.start
	if expected <= bytes.MinRead || expected > maxRangePrealloc {
		return io.ReadAll(body)
	}
	room, _ := ctx.Value(requestKey{}).(*requestRoom)
	if room == nil {
		return io.ReadAll(body)
	}

	// Let ReadAll grow with the response. Try once, after receiving at
	// least a quarter of the hint. A stalled prefix holds no reservation and a
	// denied request continues in the same ReadAll without replaying bytes.
	size := expected + bytes.MinRead // ReadFrom needs room to probe EOF.
	remaining := (expected + maxRangeReadAheadFactor - 1) / maxRangeReadAheadFactor
	var class requestClass
	var reserved bool
	prefix, err := io.ReadAll(readerFunc(func(p []byte) (int, error) {
		n, err := body.Read(p)
		if err != nil || remaining <= 0 {
			return n, err
		}
		remaining -= int64(n)
		if remaining <= 0 && ctx.Err() == nil {
			class, reserved = room.takeRangeMemory(size)
			if reserved {
				// Stop ReadAll at this chunk boundary and resume on body below.
				return n, io.EOF
			}
		}
		return n, nil
	}))
	if !reserved {
		return prefix, err
	}
	defer rangePreallocBytes.Add(-size)
	defer room.g.freeMemory(size, class)
	buf := bytes.NewBuffer(make([]byte, 0, int(size)))
	buf.Write(prefix)
	_, err = buf.ReadFrom(body)
	return buf.Bytes(), err
}

// emptyObject reports whether err answers rr as a read of no bytes past its start: "range
// not satisfiable" to the first part of a read of a whole object or to the read of its
// rest, or an end of file to a read to the end from the object's start or of its rest.
func emptyObject(rr rangeRead, err error) bool {
	if err == nil || rr.start != 0 && !rr.rest {
		return false
	}
	if rr.end < 0 && errors.Is(err, io.EOF) {
		return true
	}
	status, ok := objectStorageStatusCode(err)
	return (rr.firstPart || rr.rest) && ok && status == http.StatusRequestedRangeNotSatisfiable
}

func open(ctx context.Context, raw ObjectStorage, rr rangeRead) (io.ReadCloser, error) {
	min, max := &rr.start, (*int64)(nil)
	if rr.end >= 0 {
		max = &rr.end
	}
	if rr.idle != nil {
		rr.idle.begin()
	}
	var body io.ReadCloser
	var err error
	ctx = withObjectSize(ctx, rr.objectSize)
	if rr.identity != nil {
		reader, ok := raw.(objectStorageIdentityReader)
		if !ok {
			return nil, moerr.NewNotSupported(ctx, "conditional object storage read")
		}
		body, err = reader.ReadObjectWithIdentity(ctx, rr.key, min, max, *rr.identity)
	} else {
		body, err = raw.Read(ctx, rr.key, min, max)
	}
	if rr.idle == nil {
		return body, err
	}
	if err = rr.idle.end(err); err != nil {
		if body != nil {
			_ = body.Close()
		}
		return nil, err
	}
	rr.idle.r = body
	return &readCloser{r: rr.idle, closeFunc: body.Close}, nil
}

func readIntoBuffer(body io.Reader, rr rangeRead) (int64, error) {
	pos := 0
	for pos < len(rr.buf) {
		n, err := body.Read(rr.buf[pos:min(pos+prefetchChunk, len(rr.buf))])
		if n > 0 {
			pos += n
			rr.progress.wrote(int64(n))
		}
		if err == io.EOF {
			return int64(pos), nil
		}
		if err != nil {
			return int64(pos), err
		}
	}
	_, err := io.Copy(io.Discard, body)
	return int64(pos), err
}

func readIntoFile(body io.Reader, rr rangeRead) (int64, error) {
	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	var n int64
	for {
		m, err := body.Read(buf)
		if m > 0 {
			if _, werr := rr.file.WriteAt(buf[:m], rr.offset+n); werr != nil {
				return n, werr
			}
			n += int64(m)
			rr.progress.wrote(int64(m))
		}
		if err == io.EOF {
			return n, nil
		}
		if err != nil {
			return n, &diskCacheSourceError{err: err}
		}
	}
}

// activeReads counts the reads whose body is open.
var activeReads = metric.FSObjectStorageOperations.WithLabelValues("s3", "active-read")

// fillProgress is where a read records the bytes it writes into a part of a download.
// Recording takes only the download's own short lock and never waits.
type fillProgress struct {
	download *objectDownload
	part     int
}

// began records that the read holds room.
func (p fillProgress) began() {
	if p.download != nil {
		p.download.begin(p.part)
	}
}

func (p fillProgress) wrote(n int64) {
	if p.download != nil {
		p.download.advance(p.part, n)
	}
}

// httpTraceKey marks the context of a request; its HTTP requests are traced at RoundTrip.
type httpTraceKey struct{}

func withHTTPTrace(ctx context.Context) context.Context {
	return context.WithValue(ctx, httpTraceKey{}, true)
}

func (*AwsSDKv2) listsPagesWithRoom()          {}
func (*MinioSDK) listsPagesWithRoom()          {}
func (*QCloudSDK) listsPagesWithRoom()         {}
func (*AliyunSDK) listsPagesWithRoom()         {}
func (*diskObjectStorage) listsPagesWithRoom() {}
