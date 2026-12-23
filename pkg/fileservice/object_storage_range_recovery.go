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
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/logutil"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
	"go.uber.org/zap"
)

var errAttemptStalled = moerr.NewInternalErrorNoCtx("fileservice: range attempt stalled")

// rangeAttemptStorage is used only by buffered fills. The implementation binds
// both the request and its body to ctx and makes one SDK attempt.
type rangeAttemptStorage interface {
	openRangeAttempt(ctx context.Context, key string, start, end int64, expected *ObjectIdentity) (io.ReadCloser, rangeAttemptResponse, error)
	rangeBackend() string
	// The predicate owns the SDK's retry allowance for one open; the caller
	// resets it after accepting a valid 206 while preserving the fill's total
	// retry budget.
	rangeRetryable() func(error, int) bool
}

var errRangeOpenTimeout = moerr.NewInternalErrorNoCtx("fileservice: range response stalled during open")

// Auxiliary requests share the open timeout but use the SDK's retry policy.
type rangeAuxiliaryTimeout struct{}

func (rangeAuxiliaryTimeout) Error() string {
	return "auxiliary response: " + errRangeOpenTimeout.Error()
}

func (rangeAuxiliaryTimeout) Unwrap() error { return errRangeOpenTimeout }

var errRangeAuxiliaryTimeout = rangeAuxiliaryTimeout{}

type rangeOpenKey struct{}

// rangeOpen tracks SDK work between HTTP response headers and the handoff
// to the shared writer. Each response gets its own timer, including auxiliary
// requests whose bodies the SDK consumes before issuing the object GET.
type rangeOpen struct {
	config  *rangeRecoveryConfig
	cancel  context.CancelCauseFunc
	mu      sync.Mutex
	active  *rangeOpeningBody
	stopped bool

	// Target request metadata is only accessed by the synchronous open.
	status         int
	headers        time.Time
	handleResponse func(*http.Request, bool, *http.Response, error) (*http.Response, error)
}

func capturedRangeStatus(ctx context.Context) int {
	if open, ok := ctx.Value(rangeOpenKey{}).(*rangeOpen); ok {
		return open.status
	}
	return 0
}

func (o *rangeOpen) roundTrip(req *http.Request, transport http.RoundTripper) (*http.Response, error) {
	target := req.Method == http.MethodGet && req.Header.Get("Range") != ""
	if target {
		o.status = 0
		o.headers = time.Time{}
	}
	resp, err := transport.RoundTrip(req)
	if resp != nil {
		if target {
			o.status = resp.StatusCode
			o.headers = o.config.now()
		}
		if resp.Body != nil {
			o.mu.Lock()
			b := &rangeOpeningBody{ReadCloser: resp.Body, open: o}
			o.active = b
			resp.Body = b
			var timeout error = errRangeOpenTimeout
			if !target && resp.StatusCode == http.StatusOK {
				timeout = errRangeAuxiliaryTimeout
			}
			b.timer = o.config.after(o.config.noBytes, func() {
				o.mu.Lock()
				defer o.mu.Unlock()
				if !o.stopped && o.active == b {
					o.cancel(timeout)
				}
			})
			o.mu.Unlock()
		}
	}
	if o.handleResponse != nil {
		return o.handleResponse(req, target, resp, err)
	}
	return resp, err
}

// handoff resolves the timeout race before a body becomes visible to the
// writer; a callback queued for an earlier response cannot cancel it later.
func (o *rangeOpen) handoff(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stopped = true
	if o.active != nil {
		o.active.timer.Stop()
		o.active = nil
	}
	return context.Cause(ctx)
}

type rangeOpeningBody struct {
	io.ReadCloser
	open  *rangeOpen
	timer rangeRecoveryTimer
}

func (b *rangeOpeningBody) Close() error {
	err := b.ReadCloser.Close()
	b.open.mu.Lock()
	if b.open.active == b {
		b.timer.Stop()
		b.open.active = nil
	}
	b.open.mu.Unlock()
	return err
}

type rangeAttemptResponse struct {
	status            int
	contentRange      string
	contentLength     int64 // negative when unknown
	etag, versionID   string
	providerRequestID string
}

func responseRange(status int, header http.Header, versionHeader, requestHeader string) rangeAttemptResponse {
	return rangeAttemptResponse{
		status: status, contentRange: header.Get("Content-Range"), contentLength: headerContentLength(header),
		etag: header.Get("ETag"), versionID: header.Get(versionHeader), providerRequestID: header.Get(requestHeader),
	}
}

func rangeHeader(start, end int64) string {
	return fmt.Sprintf("bytes=%d-%d", start, end-1)
}

func conditionalRangeConflict(status int) bool {
	return status == http.StatusNotFound || status == http.StatusPreconditionFailed
}

// A wildcard total (-1) gives no evidence of EOF, so the response must
// cover the entire requested interval.
func rangeResponseEnd(end, total int64) int64 {
	if total < 0 {
		return end
	}
	return min(end, total)
}

// validate checks the actual range before any bytes become visible. A provider
// may clip the end to EOF, but cannot return a shorter interval within the object.
func (r rangeAttemptResponse) validate(start, end int64, expected *ObjectIdentity) (ObjectIdentity, error) {
	if expected != nil && conditionalRangeConflict(r.status) {
		return ObjectIdentity{}, ErrObjectChanged
	}
	if r.status != http.StatusPartialContent {
		return ObjectIdentity{}, moerr.NewInternalErrorNoCtxf("fileservice: bounded GET returned HTTP %d, expected 206", r.status)
	}
	unit, value, hasUnit := strings.Cut(r.contentRange, " ")
	span, size, slash := strings.Cut(value, "/")
	lo, hi, dash := strings.Cut(span, "-")
	first, firstErr := strconv.ParseUint(lo, 10, 63)
	last, lastErr := strconv.ParseUint(hi, 10, 63)
	total := int64(-1)
	var sizeErr error
	if size != "*" {
		var n uint64
		n, sizeErr = strconv.ParseUint(size, 10, 63)
		total = int64(n)
	}
	if !hasUnit || len(unit) != len("bytes") || !strings.EqualFold(unit, "bytes") || !slash || !dash ||
		firstErr != nil || lastErr != nil || sizeErr != nil ||
		int64(first) != start || last < first || total >= 0 && int64(last) >= total {
		return ObjectIdentity{}, moerr.NewInternalErrorNoCtxf("fileservice: invalid Content-Range %q for [%d,%d)", r.contentRange, start, end)
	}

	version := r.versionID
	if version == "null" {
		// A null version can be overwritten when bucket versioning is suspended.
		version = ""
	}
	// A conditional resume may omit the total. Keep the EOF pinned by
	// the earlier response and verify the same identity below.
	if total < 0 && expected != nil && strongRangeIdentity(*expected) {
		total = expected.Size
	}
	identity := ObjectIdentity{ETag: r.etag, VersionID: version, Size: total}
	if expected != nil && (total >= 0 && expected.Size >= 0 && total != expected.Size ||
		rangeResponseEnd(end, expected.Size) != rangeResponseEnd(end, total) ||
		expected.VersionID != identity.VersionID ||
		expected.ETag != "" && (expected.VersionID == "" || identity.ETag != "") && expected.ETag != identity.ETag) {
		return ObjectIdentity{}, ErrObjectChanged
	}
	if int64(last)+1 != rangeResponseEnd(end, total) || r.contentLength >= 0 && r.contentLength != int64(last-first)+1 {
		return ObjectIdentity{}, moerr.NewInternalErrorNoCtxf("fileservice: inconsistent Content-Range %q or Content-Length %d for [%d,%d)",
			r.contentRange, r.contentLength, start, end)
	}
	return identity, nil
}

func strongETag(tag string) bool {
	// Only one quoted entity tag (including "") can pin a Conditional GET. In
	// particular, weak tags, wildcards and comma-separated tag lists cannot.
	if len(tag) < 2 || tag[0] != '"' || tag[len(tag)-1] != '"' {
		return false
	}
	for i := 1; i < len(tag)-1; i++ {
		if tag[i] <= ' ' || tag[i] == '"' || tag[i] == 0x7f {
			return false
		}
	}
	return true
}

func strongRangeIdentity(i ObjectIdentity) bool {
	return i.VersionID != "" || strongETag(i.ETag)
}

// rangeAttemptCondition chooses the request validator for a range retry or
// recovery attempt. Prefer a strong ETag via If-Match so ordinary retries on
// versioned buckets stay within GetObject permissions; fall back to VersionID
// only when no strong ETag is available (for example, version-only or weak-ETag
// responses). Response validation still checks VersionID, ETag, and Size before
// publishing resumed bytes.
func rangeAttemptCondition(expected *ObjectIdentity) (ifMatch, versionID string) {
	if expected == nil {
		return "", ""
	}
	if strongETag(expected.ETag) {
		return expected.ETag, ""
	}
	return "", expected.VersionID
}

type rangeRecoveryTimer interface{ Stop() bool }

type rangeRecoveryConfig struct {
	noBytes, lowWindow, logInterval, backoff time.Duration
	lowBytes, maxRecoveries                  int
	now                                      func() time.Time
	after                                    func(time.Duration, func()) rangeRecoveryTimer
	wait                                     func(context.Context, time.Duration) error
}

func defaultRangeRecovery() rangeRecoveryConfig {
	return rangeRecoveryConfig{
		noBytes: 5 * time.Second, lowWindow: 8 * time.Second, lowBytes: 64 << 10,
		logInterval: 15 * time.Second, backoff: 75 * time.Millisecond, maxRecoveries: 2,
		now: time.Now, after: func(d time.Duration, fn func()) rangeRecoveryTimer { return time.AfterFunc(d, fn) },
		wait: waitRetry,
	}
}

var rangeFillID atomic.Uint64

// The server owns admission for all attempts. The fill owns the one buffer,
// its publication and its lifetime, including between attempts.
func (g *objectStorageServer) readBufferedRange(ctx, closing context.Context, room *requestRoom, path string, rr rangeRead) error {
	storage, ok := g.raw.(rangeAttemptStorage)
	ctx, idle := newIdleReader(ctx)
	if ok {
		idle.continuous = &g.rangeRecovery
	}
	defer idle.Close()
	defer rr.progress.download.idle.add(idle)()
	if !ok {
		rr.idle = idle
		_, err := g.doHeld(ctx, room, rr)
		return err
	}

	idle.begin()

	// Backoff and room admission share the same lifetime as the active attempt.
	defer context.AfterFunc(closing, func() { idle.cancel(context.Canceled) })()
	fill := bufferedRangeRead{
		room: room, request: rr, path: path, backend: storage.rangeBackend(), id: rangeFillID.Add(1),
	}
	defer fill.finishRecovery(ctx, errRangeAttemptAborted)
	started := time.Now()
	defer func() { metric.FSFillAttempts.Observe(float64(fill.attempt)) }()
	retries, retryDelay := 0, initialRetryInterval
	for {
		err, transient := fill.readAttempt(ctx, closing, idle, storage)
		backoff := g.rangeRecovery.backoff
		if fill.pending == "" {
			if err == nil {
				if fill.attempt == 1 && fill.written == len(rr.buf) {
					rangeReadCosts.observe(int64(fill.written), time.Since(started))
				}
				return nil
			}
			pinned := fill.expected != nil && strongRangeIdentity(*fill.expected)
			if !transient || retries == maxRetryAttemps-1 || ctx.Err() != nil || closing.Err() != nil ||
				fill.written > 0 && !pinned {
				return rangeLifetimeError(ctx, err)
			}
			if fill.written == 0 && !pinned {
				// A response without a strong identity can be discarded before
				// any bytes are shared. Keep an identity pinned across all retries.
				fill.expected = nil
			}
			retries++
			backoff = retryDelay
			retryDelay = min(maxRetryInterval, time.Duration(float64(retryDelay)*retryIntervalFactor))
		}
		// readAttempt has already closed the body and returned room.
		if err := g.rangeRecovery.wait(ctx, backoff); err != nil {
			fill.finishRecovery(ctx, err)
			return rangeLifetimeError(ctx, err)
		}
		next, err := acquireUntil(ctx, g, closing)
		if err != nil {
			fill.finishRecovery(ctx, err)
			return rangeLifetimeError(ctx, err)
		}
		fill.room = next
	}
}

func rangeLifetimeError(ctx context.Context, err error) error {
	if errors.Is(context.Cause(ctx), errSourceIdle) {
		return errSourceIdle
	}
	return err
}

type bufferedRangeRead struct {
	room          *requestRoom
	request       rangeRead
	path, backend string
	id            uint64
	attempt       int
	recoveries    int
	written       int
	expected      *ObjectIdentity
	retryable     func(error, int) bool
	pending       string // owns a recovery permit until the next open succeeds or fails
}

func (f *bufferedRangeRead) finishRecovery(ctx context.Context, err error) {
	if f.pending == "" {
		return
	}
	result := "resumed"
	if err != nil {
		result = "failed"
		if ctx.Err() != nil || errors.Is(err, errServerClosed) || isSingleSourceError(err, context.Canceled) {
			result = "canceled"
		}
	}
	<-f.room.g.rangeRecoveries
	metric.FSFillRecovery.WithLabelValues(f.pending, result).Inc()
	f.pending = ""
}

var errRangeAttemptAborted = moerr.NewInternalErrorNoCtx("fileservice: range attempt aborted")

func (f *bufferedRangeRead) readAttempt(ctx, closing context.Context, idle *idleReader, storage rangeAttemptStorage) (error, bool) {
	defer f.room.end()
	var carryRecovery bool
	defer func() {
		if !carryRecovery {
			f.finishRecovery(ctx, errRangeAttemptAborted)
		}
	}()
	if err := closing.Err(); err != nil {
		f.finishRecovery(ctx, err)
		return err, false
	}
	if err := ctx.Err(); err != nil {
		f.finishRecovery(ctx, err)
		return rangeLifetimeError(ctx, err), false
	}

	f.attempt++
	g := f.room.g
	g.ops[opRead].Inc()
	var gotConn, ttfb atomic.Int64
	ctx = httptrace.WithClientTrace(withHTTPTrace(ctx), &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) { gotConn.Store(time.Now().UnixNano()) },
		GotFirstResponseByte: func() {
			if start := gotConn.Load(); start != 0 {
				ttfb.Store(time.Since(time.Unix(0, start)).Nanoseconds())
			}
		},
	})
	attemptCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	rr := f.request
	rr.progress.began()
	start := rr.start + int64(f.written)
	open := &rangeOpen{config: &g.rangeRecovery, cancel: cancel}
	body, response, err := storage.openRangeAttempt(context.WithValue(attemptCtx, rangeOpenKey{}, open), rr.key, start, rr.end, f.expected)
	headerAt := open.headers
	if headerAt.IsZero() {
		headerAt = g.rangeRecovery.now()
	}
	if response.status == 0 {
		response.status = open.status
	}
	cause := open.handoff(attemptCtx)
	switch {
	case ctx.Err() != nil:
		err = rangeLifetimeError(ctx, ctx.Err())
	case f.expected != nil && conditionalRangeConflict(response.status):
		if !errors.Is(err, ErrObjectChanged) {
			err = errors.Join(ErrObjectChanged, err)
		}
	case errors.Is(cause, errRangeOpenTimeout) &&
		!moerr.IsMoErrCode(err, moerr.ErrFileNotFound) && !errors.Is(err, ErrObjectChanged):
		// MinIO can recover the provider code from headers even when
		// the watchdog interrupts the error body. Keep it for the SDK budget.
		if !isRetryableMinioRangeError(err) {
			err = cause
		}
	}
	openErr := err
	var identity ObjectIdentity
	if err == nil {
		identity, err = response.validate(start, rr.end, f.expected)
	}
	if err == nil && body == nil {
		err = moerr.NewInternalErrorNoCtx("fileservice: bounded GET returned no body")
	}
	if err != nil {
		cancel(nil)
		if body != nil {
			_ = body.Close()
		}
		// An open error returned after receiving HTTP 206 is a deterministic local
		// SDK metadata/response parsing failure, never a retryable server error.
		transient := openErr != nil && response.status != http.StatusPartialContent &&
			f.canRetry(ctx, closing, storage, openErr, response.status)
		if correction, ok := err.(minioRegionCorrection); ok {
			err = correction.ErrorResponse
		}
		f.finishRecovery(ctx, err)
		return err, transient
	}
	f.finishRecovery(ctx, nil)
	// Accepting a valid 206 completes this open request. Reset any per-open
	// SDK retry allowance (such as AWS/MinIO SlowDown retries) for subsequent
	// conditional reopens while preserving the fill's total retry budget.
	f.retryable = nil
	if f.expected == nil {
		f.expected = &identity
	} else if f.expected.Size < 0 {
		f.expected.Size = identity.Size
	}
	a := &rangeBodyAttempt{
		o: rr.progress.download, config: &g.rangeRecovery, permits: g.rangeRecoveries,
		ctx: attemptCtx, cancel: cancel, headers: headerAt, ttfb: time.Duration(ttfb.Load()),
		fillID: f.id, attempt: f.attempt, recoveries: f.recoveries, class: f.room.class, written: f.written,
		path: f.path, backend: f.backend, start: start, end: rr.end, requestID: response.providerRequestID,
		hasIdentity: strongRangeIdentity(*f.expected),
	}
	a.o.mu.Lock()
	a.o.rangeAttempt = a
	a.o.mu.Unlock()

	activeReads.Inc()
	defer activeReads.Dec()
	before := f.written
	target := int(rangeResponseEnd(rr.end, identity.Size) - rr.start)
	bodyClosed := false
	closeBody := func() {
		// Own the permit before calling Close, which may fail unexpectedly.
		f.pending = a.retire()
		closeStart := time.Now()
		if attemptCtx.Err() != nil || f.written < target {
			cancel(nil)
		}
		bodyClosed = true
		_ = body.Close()
		if f.pending != "" {
			metric.FSFillCloseDuration.Observe(time.Since(closeStart).Seconds())
		}
	}
	defer func() {
		if !bodyClosed {
			cancel(nil)
			closeBody()
		}
	}()
	var finalReadFailed, stalledRead, transientRead bool
	for f.written < target {
		dst := rr.buf[f.written:min(f.written+prefetchChunk, target)]
		a.beginRead()
		n, readErr := body.Read(dst)
		a.readReturned.Store(true)
		if n < 0 || n > len(dst) {
			n, readErr = 0, moerr.NewInternalErrorNoCtx("fileservice: invalid range body read count")
		}
		err = readErr
		confirmEnd := response.contentLength < 0 && f.written+n == target
		probed := confirmEnd && err == nil
		if probed {
			// Keep the tail private until the HTTP body has consumed its
			// framing. A stalled probe can replay it at the same offset.
			a.endRead(rr.progress.part, n, 0)
			idle.progress()
			a.beginRead()
			var extra [1]byte
			var extraN int
			extraN, err = body.Read(extra[:])
			a.readReturned.Store(true)
			switch {
			case extraN != 0:
				err = moerr.NewInternalErrorNoCtx("fileservice: response body exceeds Content-Range")
			case err == nil:
				err = moerr.NewInternalErrorNoCtx("fileservice: expected EOF after Content-Range")
			}
		}
		stalledRead = errors.Is(context.Cause(attemptCtx), errAttemptStalled) &&
			(isSingleSourceError(err, context.Canceled) || isSingleSourceError(err, errAttemptStalled))
		if confirmEnd && !isSingleSourceError(err, io.EOF) {
			n = 0
			finalReadFailed = !stalledRead
		} else if err != nil && !stalledRead && !isSingleSourceError(err, io.EOF) {
			finalReadFailed = f.written+n == target
			transientRead = !finalReadFailed && !isJoinedSourceError(err) &&
				f.canRetry(ctx, closing, storage, err, http.StatusPartialContent)
			// Keep a partial prefix from a retryable read such as a
			// truncated response. Never publish bytes from a terminal read.
			if !transientRead {
				n = 0
			}
		}
		f.written += n
		if probed {
			a.endRead(rr.progress.part, 0, n)
		} else {
			a.endRead(rr.progress.part, n, n)
		}
		if n > 0 {
			idle.progress()
		}
		if err != nil || attemptCtx.Err() != nil {
			break
		}
	}
	closeBody()
	metric.S3ReadIOBytesHistogram.Observe(float64(f.written - before))

	if f.pending != "" {
		if ctx.Err() == nil && closing.Err() == nil && f.written < target && (err == nil || stalledRead) {
			f.recoveries++
			carryRecovery = true
			return nil, false // keep the download live while the next attempt is admitted.
		}
		if err == nil || stalledRead {
			f.finishRecovery(ctx, context.Canceled)
		} else {
			f.finishRecovery(ctx, err)
		}
	}
	if ctx.Err() != nil {
		return rangeLifetimeError(ctx, ctx.Err()), false
	}
	if err := closing.Err(); err != nil {
		return err, false
	}
	if finalReadFailed {
		return err, false
	}
	if f.written == target {
		return nil, false
	}
	if err == nil || isSingleSourceError(err, io.EOF) {
		err = io.ErrUnexpectedEOF
		transientRead = f.canRetry(ctx, closing, storage, err, http.StatusPartialContent)
	}
	return err, transientRead
}

// canRetry applies only to provider errors. Range validation failures never
// enter the retry classifier, even if a diagnostic contains a network error string.
func (f *bufferedRangeRead) canRetry(ctx, closing context.Context, storage rangeAttemptStorage, err error, status int) bool {
	if ctx.Err() != nil || closing.Err() != nil || errors.Is(err, context.Canceled) ||
		errors.Is(err, errSourceIdle) || errors.Is(err, ErrObjectChanged) || moerr.IsMoErrCode(err, moerr.ErrFileNotFound) {
		return false
	}
	// Bucket location lookups only report status through the provider error.
	if status == 0 {
		status, _ = objectStorageStatusCode(err)
	}
	// A stalled error body still has a usable HTTP status. Only the
	// attempt was canceled, so let the provider apply its retry budget.
	if errors.Is(err, errRangeOpenTimeout) && status < 400 && !errors.Is(err, errRangeAuxiliaryTimeout) {
		return false
	}
	if status > 0 && status < 400 && status != http.StatusPartialContent {
		return false
	}
	if conditionalRangeConflict(status) || status == http.StatusRequestedRangeNotSatisfiable {
		return false
	}
	if f.retryable == nil {
		f.retryable = storage.rangeRetryable()
	}
	return f.retryable(err, status)
}

// rangeBodyAttempt's mutable state is protected by the download lock. The
// download's writer owns the body and retires this generation before closing it.
type rangeBodyAttempt struct {
	o                        *objectDownload
	config                   *rangeRecoveryConfig
	permits                  chan struct{}
	ctx                      context.Context
	cancel                   context.CancelCauseFunc
	fillID                   uint64
	attempt                  int
	recoveries               int
	class                    requestClass
	path, backend, requestID string
	start, end               int64
	headers                  time.Time
	ttfb                     time.Duration
	hasIdentity              bool
	readReturned             atomic.Bool // set before taking the download lock on return from Read

	timer       rangeRecoveryTimer
	reading     bool
	readSince   time.Time
	activeTime  time.Duration
	activeBytes int
	written     int
	lastByte    time.Time
	lastWarn    time.Time
	stall       string // set only when a permit was acquired and the attempt canceled
	disabled    string // the reason this attempt keeps reading after a stall
}

func (a *rangeBodyAttempt) waitersChangedLocked() {
	if a.o.foregroundWaiters == 0 {
		a.readSince = time.Time{}
		a.activeTime, a.activeBytes = 0, 0
	} else if a.reading && !a.readReturned.Load() {
		a.startTimingLocked(a.config.now())
	}
}

func (a *rangeBodyAttempt) startTimingLocked(now time.Time) {
	a.readSince = now
	if a.timer == nil && a.stall == "" {
		a.timer = a.config.after(max(0, min(a.config.noBytes, a.config.lowWindow-a.activeTime)), a.checkStall)
	}
}

func (a *rangeBodyAttempt) beginRead() {
	a.o.mu.Lock()
	a.reading = true
	a.readReturned.Store(false)
	if a.o.foregroundWaiters > 0 {
		a.startTimingLocked(a.config.now())
	}
	a.o.mu.Unlock()
}

func (a *rangeBodyAttempt) endRead(part, received, verified int) {
	now := a.config.now()
	a.o.mu.Lock()
	a.reading = false
	if !a.readSince.IsZero() {
		if !now.Before(a.readSince) {
			a.activeTime += now.Sub(a.readSince)
			a.activeBytes += received
			if a.activeBytes >= a.config.lowBytes {
				a.activeTime, a.activeBytes = 0, 0
			}
		}
		a.readSince = time.Time{}
	}
	last := a.lastByte
	if received > 0 {
		a.lastByte = now
	}
	if verified > 0 {
		a.written += verified
		a.o.advanceLocked(part, int64(verified))
	}
	a.o.mu.Unlock()
	if received > 0 {
		if last.IsZero() {
			metric.FSFillBodyFirstByte.Observe(now.Sub(a.headers).Seconds())
		} else {
			metric.FSFillBodyGap.Observe(now.Sub(last).Seconds())
		}
	}
}

func (a *rangeBodyAttempt) retire() string {
	a.o.mu.Lock()
	defer a.o.mu.Unlock()
	a.o.rangeAttempt = nil
	if a.timer != nil {
		a.timer.Stop()
	}
	return a.stall
}

func (a *rangeBodyAttempt) checkStall() {
	a.o.mu.Lock()
	if a.o.rangeAttempt != a {
		a.o.mu.Unlock()
		return // stale callback from an already retired attempt.
	}
	a.timer = nil
	if a.readSince.IsZero() || a.readReturned.Load() || a.ctx.Err() != nil {
		a.o.mu.Unlock()
		return
	}
	now := a.config.now()
	blocked := now.Sub(a.readSince)
	window := a.activeTime + blocked
	reason := ""
	switch {
	case blocked >= a.config.noBytes:
		reason = "no_bytes"
	case window >= a.config.lowWindow:
		reason = "low_progress"
	}
	if reason == "" {
		a.timer = a.config.after(min(a.config.noBytes-blocked, a.config.lowWindow-window), a.checkStall)
		a.o.mu.Unlock()
		return
	}

	result := ""
	if a.disabled == "" {
		switch {
		case a.recoveries >= a.config.maxRecoveries:
			a.disabled = "budget_exhausted"
		case !a.hasIdentity:
			a.disabled = "no_identity"
		default:
			select {
			case a.permits <- struct{}{}:
				a.stall = reason
				a.cancel(errAttemptStalled)
			default:
				a.disabled = "guard_limited"
			}
		}
		result = a.disabled
	}
	if a.stall == "" {
		next := a.config.logInterval
		if !a.lastWarn.IsZero() && now.Sub(a.lastWarn) < next {
			a.timer = a.config.after(next-now.Sub(a.lastWarn), a.checkStall)
			a.o.mu.Unlock()
			return
		}
		a.timer = a.config.after(next, a.checkStall)
	}
	a.lastWarn = now
	waiters, written := len(a.o.waiters), a.written
	// Waiter registrations use the real clock, even when the watchdog clock is injected.
	oldestWait := a.o.oldestForegroundWaitLocked(time.Now())
	lastByte := a.lastByte
	if lastByte.IsZero() {
		lastByte = a.headers
	}
	outcome := a.disabled
	a.o.mu.Unlock()
	if result != "" {
		metric.FSFillRecovery.WithLabelValues(reason, result).Inc()
	}
	if outcome == "" {
		outcome = "recovering"
	}
	class := "foreground"
	if a.class == backgroundRequest {
		class = "background"
	}
	logutil.Warn("fileservice shared range body stalled",
		zap.Uint64("fill_id", a.fillID), zap.Int("attempt", a.attempt),
		zap.String("backend", a.backend), zap.String("backing", "memory"), zap.String("class", class),
		zap.String("path", a.path), zap.Int64("range_start", a.start), zap.Int64("range_end", a.end),
		zap.Int("written", written), zap.Int("waiters", waiters), zap.Int64("oldest_wait_ms", oldestWait.Milliseconds()),
		zap.Int64("ttfb_ms", a.ttfb.Milliseconds()), zap.Int64("last_body_byte_ms_ago", now.Sub(lastByte).Milliseconds()),
		zap.Int("recovery_count", a.recoveries), zap.String("reason", reason), zap.String("result", outcome),
		zap.String("provider_request_id", a.requestID))
}
