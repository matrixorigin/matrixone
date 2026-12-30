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
	"context"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/refs"
	metric "github.com/matrixorigin/matrixone/pkg/util/metric/v2"
)

// objectDownload is the bytes a fill writes: into its cache file, or into buf. Readers
// read the bytes already written through the download's own handle on the file, which
// keeps them readable after the file is published or removed, or from buf, which is kept
// until it is retired and no reader holds it.
type objectDownload struct {
	mu                sync.Mutex
	parts             []downloadPart // the ranges of the object written at once, in order
	lastWrite         time.Time      // last progress in any part of a file-backed download
	began             chan struct{}  // closed once a part began
	ended             bool           // no more bytes will be written
	complete          bool           // every byte of the object was written
	err               error          // the failed read of object storage that ended it, or nil
	waiters           []byteWaiter
	foregroundWaiters int
	rangeAttempt      *rangeBodyAttempt // guarded by mu
	idle              idleReaders       // the readers of the download's source
	file              *os.File          // closed once the download is retired and no reader holds it
	// buf, when set, holds the bytes instead of file; charge bytes of the memory of class
	// of server g are freed with it.
	buf         []byte
	memory      bool
	g           *objectStorageServer
	charge      int64
	class       requestClass
	readers     refs.LockedCount
	onReadsDone []func() // eviction accounting deferred until active readers finish
	// writebackRelease returns the dirty-page reservation of a discarded file
	// when its last read handle closes. Only the file writer installs it.
	writebackRelease func()
	retired          bool
	finished         bool          // finishDownload ended it
	served           int64         // bytes readers took from the download before credited
	credited         bool          // the cached file counts the bytes readers take
	credit           func(n int64) // counts n bytes read toward the published file

	// failedStart and failedEnd, when failedEnd is set, are the bytes of the part whose
	// read failed with err.
	failedStart, failedEnd int64
}

// downloadPart is a range of the object a download writes from its start.
type downloadPart struct {
	start, end int64 // end is -1 for the end of the object
	written    int64
	begun      bool // the read of the part began
}

// serve records n bytes a reader took from the download, which count toward the cached
// file once it is published.
func (o *objectDownload) serve(n int64) {
	o.mu.Lock()
	if !o.credited {
		o.served += n
		o.mu.Unlock()
		return
	}
	credit := o.credit
	o.mu.Unlock()
	if credit != nil {
		credit(n)
	}
}

// creditTo has credit count the bytes readers take from now, and returns the bytes they
// took so far.
func (o *objectDownload) creditTo(credit func(n int64)) int64 {
	o.mu.Lock()
	o.credit = credit
	o.mu.Unlock()
	return o.takeServed()
}

// takeServed returns the bytes readers took so far; readers count later bytes
// themselves.
func (o *objectDownload) takeServed() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.credited = true
	n := o.served
	o.served = 0
	return n
}

// newObjectDownload returns a download that writes the ranges between bounds at once, or
// the object as one range when bounds is nil.
func newObjectDownload(tempPath string, bounds []int64) *objectDownload {
	o := &objectDownload{
		parts: []downloadPart{{end: -1}},
		began: make(chan struct{}),
	}
	if bounds != nil {
		o.parts = o.parts[:0]
		for i := 0; i+1 < len(bounds); i++ {
			o.parts = append(o.parts, downloadPart{start: bounds[i], end: bounds[i+1]})
		}
	}
	if f, err := os.Open(tempPath); err == nil {
		o.file = f
	}
	return o
}

// newBufferDownload returns a download into buf, of charge bytes of the memory of class c
// of g.
func newBufferDownload(buf []byte, g *objectStorageServer, charge int64, c requestClass) *objectDownload {
	return &objectDownload{parts: []downloadPart{{end: int64(len(buf))}}, began: make(chan struct{}), buf: buf, memory: true, g: g, charge: charge, class: c}
}

// setParts makes parts the parts of o from the part at, before any of those began.
func (o *objectDownload) setParts(at int, parts []downloadPart) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.parts = append(o.parts[:at:at], parts...)
}

// writtenFrom returns the bytes written from off on.
func (o *objectDownload) writtenFrom(off int64) int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.availableLocked(off) - off
}

// acquire returns the download's bytes for reading, which the reader gives back with
// release, or false once they are released.
func (o *objectDownload) acquire() (io.ReaderAt, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.retired || o.file == nil && o.buf == nil {
		return nil, false
	}
	o.readers.Retain()
	if o.buf != nil {
		return bytes.NewReader(o.buf), true
	}
	return o.file, true
}

// with calls fn with the download's bytes while it holds them, reporting false once they
// are released.
func (o *objectDownload) with(fn func(io.ReaderAt) error) (bool, error) {
	f, ok := o.acquire()
	if !ok {
		return false, nil
	}
	defer o.release()
	return true, fn(f)
}

// hold holds the download as a reader, as acquire does, without taking its file.
func (o *objectDownload) hold() bool {
	_, ok := o.acquire()
	return ok
}

func (o *objectDownload) release() {
	var onReadsDone []func()
	o.mu.Lock()
	if o.readers.TryRelease() {
		onReadsDone = o.onReadsDone
		o.onReadsDone = nil
	}
	o.closeIfUnusedLocked()
	o.mu.Unlock()
	for _, fn := range onReadsDone {
		fn()
	}
}

// afterReads seals the download against new readers and runs fn after the
// readers currently holding it release it. It runs fn immediately when idle.
func (o *objectDownload) afterReads(fn func()) {
	o.mu.Lock()
	o.retired = true
	if o.readers > 0 {
		o.onReadsDone = append(o.onReadsDone, fn)
		o.mu.Unlock()
		return
	}
	o.closeIfUnusedLocked()
	o.mu.Unlock()
	fn()
}

// retire closes the file once no reader holds it; no new reader finds the download.
func (o *objectDownload) retire() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.retired = true
	o.closeIfUnusedLocked()
}

func (o *objectDownload) releaseWritebackWhenClosed(release func()) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.file == nil {
		release()
		return
	}
	o.writebackRelease = release
}

func (o *objectDownload) closeIfUnusedLocked() {
	if !o.retired || o.readers > 0 {
		return
	}
	if o.file != nil {
		_ = o.file.Close()
		o.file = nil
		if o.writebackRelease != nil {
			o.writebackRelease()
			o.writebackRelease = nil
		}
	}
	if o.buf != nil {
		putFlightBuf(o.buf)
		o.buf = nil
		if o.charge > 0 {
			o.g.freeMemory(o.charge, o.class)
		}
	}
}

func (o *objectDownload) isComplete() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.complete
}

// byteWaiter waits for the bytes [off, end) of a download, or for its whole object when
// end is negative.
type byteWaiter struct {
	off, end   int64
	ch         chan time.Duration
	started    time.Time
	foreground bool
}

func (o *objectDownload) addWaiterLocked(ctx context.Context, off, end int64) chan time.Duration {
	w := byteWaiter{
		off: off, end: end, ch: make(chan time.Duration, 1),
		started: time.Now(), foreground: requestClassOf(ctx) == foregroundRequest,
	}
	o.waiters = append(o.waiters, w)
	metric.FSFillWaiters.Inc()
	if w.foreground {
		o.foregroundWaiters++
		if o.foregroundWaiters == 1 && o.rangeAttempt != nil {
			o.rangeAttempt.waitersChangedLocked()
		}
	}
	return w.ch
}

func (o *objectDownload) oldestForegroundWaitLocked(now time.Time) time.Duration {
	var oldest time.Time
	for _, waiter := range o.waiters {
		if waiter.foreground && (oldest.IsZero() || waiter.started.Before(oldest)) {
			oldest = waiter.started
		}
	}
	if oldest.IsZero() {
		return 0
	}
	return max(0, now.Sub(oldest))
}

func (o *objectDownload) finishWaiterLocked(w byteWaiter) {
	metric.FSFillWaiters.Dec()
	w.ch <- time.Since(w.started)
	if w.foreground {
		o.foregroundWaiters--
		if o.foregroundWaiters == 0 && o.rangeAttempt != nil {
			o.rangeAttempt.waitersChangedLocked()
		}
	}
}

func (o *objectDownload) removeWaiterLocked(ch chan time.Duration) {
	for i, w := range o.waiters {
		if w.ch == ch {
			o.finishWaiterLocked(w)
			o.waiters = slices.Delete(o.waiters, i, i+1)
			return
		}
	}
}

// wakeLocked wakes the readers whose bytes are written.
func (o *objectDownload) wakeLocked() {
	keep := o.waiters[:0]
	for _, w := range o.waiters {
		if w.end >= 0 && o.availableLocked(w.off) >= w.end {
			o.finishWaiterLocked(w)
		} else {
			keep = append(keep, w)
		}
	}
	clear(o.waiters[len(keep):])
	o.waiters = keep
}

// hasBegun reports whether a part began.
func (o *objectDownload) hasBegun() bool {
	if o.began == nil {
		return true
	}
	select {
	case <-o.began:
		return true
	default:
		return false
	}
}

// begin records that the read of the part began.
func (o *objectDownload) begin(part int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if !o.parts[part].begun {
		o.parts[part].begun = true
		if o.began != nil {
			select {
			case <-o.began:
			default:
				close(o.began)
			}
		}
	}
}

func (o *objectDownload) advance(part int, n int64) {
	o.mu.Lock()
	o.advanceLocked(part, n)
	o.mu.Unlock()
}

func (o *objectDownload) advanceLocked(part int, n int64) {
	o.parts[part].written += n
	if !o.memory && n > 0 {
		o.lastWrite = time.Now()
	}
	if len(o.waiters) > 0 {
		o.wakeLocked()
	}
}

// availableLocked returns the end of the written bytes from off, or off when the byte at
// off is not written.
func (o *objectDownload) availableLocked(off int64) int64 {
	pos := off
	for _, p := range o.parts {
		if p.end >= 0 && p.end <= pos {
			continue
		}
		if p.start > pos {
			break
		}
		pos = max(pos, p.start+p.written)
		if p.end < 0 || pos < p.end {
			break
		}
	}
	return pos
}

func (o *objectDownload) end(complete bool) {
	o.endWith(complete, nil)
}

// endWith ends the download; err is the failed read of object storage that ended it, which
// fails the reads waiting for its bytes, or nil.
func (o *objectDownload) endWith(complete bool, err error) {
	o.mu.Lock()
	if !o.ended {
		o.ended, o.complete, o.err = true, complete, err
		for _, w := range o.waiters {
			o.finishWaiterLocked(w)
		}
		o.waiters = nil
	}
	o.mu.Unlock()
}

// failingReadError is an error of a read of the disk cache that, unlike an error of the
// cache itself, fails the read, with err: the failed read of object storage by a download
// it joined, or an error of its entry.
type failingReadError struct{ err error }

func (e *failingReadError) Error() string { return e.err.Error() }
func (e *failingReadError) Unwrap() error { return e.err }

// readEntryFrom fills entry from r, read from a cache file. It returns the error of r,
// which leaves the read to take the bytes elsewhere, with err, or a failingReadError of
// the entry's own error.
func (d *DiskCache) readEntryFrom(ctx context.Context, entry *IOEntry, r io.Reader) (local, err error) {
	from := &sourceErrReader{Reader: r}
	if err := entry.readFrom(ctx, from, d.cacheDataAllocator); err != nil {
		if from.err != nil {
			return err, err
		}
		return nil, &failingReadError{err: err}
	}
	return nil, nil
}

// objectReadError returns err as a read of the object at filePath of its own reports it:
// a short object is an unexpected end of the file.
func objectReadError(err error, filePath string) error {
	if !errors.Is(err, ErrObjectChanged) && isSingleSourceError(err, io.ErrUnexpectedEOF) {
		return moerr.NewUnexpectedEOFNoCtx(filePath)
	}
	return err
}

// errOrigin is where an error a read gets from a source of its bytes comes from.
type errOrigin int

const (
	// fromSource is an error of a shared source of the bytes, or of object storage.
	fromSource errOrigin = iota
	// fromLocalCache is an error of a cache file.
	fromLocalCache
	// fromConsumer is an error of the read's entry: its decode, allocation or writer.
	fromConsumer
)

// readFailure returns the error that fails a read of the object at filePath for err from
// origin, or nil when the read takes its bytes elsewhere.
func readFailure(ctx context.Context, filePath string, origin errOrigin, err error) error {
	if err == nil {
		return nil
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	switch {
	case origin == fromConsumer:
		return err
	case origin == fromLocalCache, errors.Is(err, errPrefetchMissed), errors.Is(err, errPrefetchClosed):
		return nil
	}
	return objectReadError(err, filePath)
}

// failure returns the failed read of object storage that ended the download, when it
// was a read of the bytes [off, end), or nil.
func (o *objectDownload) failure(off, end int64) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failedEnd > 0 && (end <= o.failedStart || off >= o.failedEnd) {
		return nil
	}
	return o.err
}

// failedOutside reports whether a failed read of object storage ended the download, of a
// part that does not hold the bytes [off, end).
func (o *objectDownload) failedOutside(off, end int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.err != nil && o.failedEnd > 0 && (end <= o.failedStart || off >= o.failedEnd)
}

// failPart records that the read of the part with the bytes [start, end) failed.
func (o *objectDownload) failPart(start, end int64) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failedEnd == 0 {
		o.failedStart, o.failedEnd = start, end
	}
}

// hasBytes reports whether the download wrote the bytes in [off, end), or may still.
func (o *objectDownload) hasBytes(off, end int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return !o.ended || o.availableLocked(off) >= end
}

// writtenTo reports whether the bytes in [off, end) are written.
func (o *objectDownload) writtenTo(off, end int64) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.availableLocked(off) >= end
}

// waitFor waits until the bytes in [off, end) are written, or until the whole object is
// when end is negative, or ctx ends. It returns the end of the written bytes from off, and
// false when they do not cover end.
func (o *objectDownload) waitFor(ctx context.Context, off, end int64) (int64, bool) {
	return o.waitForRead(ctx, nil, off, end)
}

// waitForRead starts a foreground budget only when bytes are missing.
// Only the byte wait inherits the deadline, never the caller or worker.
func (o *objectDownload) waitForRead(ctx context.Context, v *IOVector, off, end int64) (int64, bool) {
	o.mu.Lock()
	covered := func() bool { return end >= 0 && o.availableLocked(off) >= end || end < 0 && o.complete }
	if covered() || o.ended {
		pos, ok := o.availableLocked(off), covered()
		o.mu.Unlock()
		return pos, ok
	}

	var deadline time.Time
	if v != nil {
		deadline = v.downloadDeadline(o, end-off)
		if !time.Now().Before(deadline) {
			pos := o.availableLocked(off)
			o.mu.Unlock()
			v.downloadTimedOut = true
			return pos, false
		}
	}
	done := o.idle.wait()
	ch := o.addWaiterLocked(ctx, off, end)
	o.mu.Unlock()
	waitCtx := ctx
	if v != nil {
		var cancel context.CancelFunc
		waitCtx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}
	wait := ReadWaitTrackerFromContext(ctx)
	start := wait.Start()
	promoted := promotionOf(ctx)
	var duration time.Duration
waiting:
	for {
		select {
		case duration = <-ch:
			break waiting
		case <-waitCtx.Done():
			o.mu.Lock()
			o.removeWaiterLocked(ch)
			o.mu.Unlock()
			// Either removal or the writer has recorded this wait's end.
			duration = <-ch
			break waiting
		case <-promoted:
			promoted = nil
			o.mu.Lock()
			for i := range o.waiters {
				w := &o.waiters[i]
				if w.ch == ch && !w.foreground {
					w.foreground = true
					o.foregroundWaiters++
					if o.foregroundWaiters == 1 && o.rangeAttempt != nil {
						o.rangeAttempt.waitersChangedLocked()
					}
					break
				}
			}
			o.mu.Unlock()
		}
	}
	done()
	wait.Stop(start)
	metric.FSFillWaiterDuration.Observe(duration.Seconds())
	o.mu.Lock()
	pos, ok := o.availableLocked(off), covered()
	live := !o.ended
	o.mu.Unlock()
	if v != nil && !ok && live && waitCtx.Err() != nil && ctx.Err() == nil {
		metric.FSDiskCacheDownloadReadTimedOutCounter.Inc()
		v.downloadTimedOut = true
	}
	return pos, ok
}

// sourceIdleTimeout is how long a read of a cache fill's source may wait for bytes, while
// no read waits for the fill, before the fill stops.
var sourceIdleTimeout = readWriteTimeout

var errSourceIdle = moerr.NewInternalErrorNoCtx("fileservice: no bytes from the source within the idle timeout")

// errSourceShort is the error of a source that ended before the range it was read for.
var errSourceShort = moerr.NewInternalErrorNoCtx("fileservice: source ended before its range")

// idleReader reads r, which reads through ctx, and cancels ctx when a Read waits for
// bytes past sourceIdleTimeout while it is not attached. While attached, a Read is
// bounded by ctx only.
type idleReader struct {
	r      io.Reader
	ctx    context.Context
	cancel context.CancelCauseFunc

	mu       sync.Mutex
	attached int
	reading  bool
	timer    *time.Timer
	deadline time.Time

	// Buffered range attempts keep one deadline through room admission and
	// retry backoff. Stream readers still time each individual source read.
	continuous      *rangeRecoveryConfig
	continuousTimer rangeRecoveryTimer
}

// newIdleReader returns a context to open the source through and the reader that guards
// it once open opens it. Close releases the context.
func newIdleReader(ctx context.Context) (context.Context, *idleReader) {
	ctx, cancel := context.WithCancelCause(ctx)
	return ctx, &idleReader{ctx: ctx, cancel: cancel}
}

// open opens the source through fn, timed as a Read is, and reads it from then.
func (r *idleReader) open(fn func() (io.ReadCloser, error)) (io.ReadCloser, error) {
	r.begin()
	rc, err := fn()
	err = r.end(err)
	if err != nil {
		return nil, err
	}
	r.r = rc
	return rc, nil
}

func (r *idleReader) Read(b []byte) (int, error) {
	r.begin()
	n, err := r.r.Read(b)
	return n, r.end(err)
}

func (r *idleReader) begin() {
	r.mu.Lock()
	r.reading = true
	r.armLocked()
	r.mu.Unlock()
}

func (r *idleReader) end(err error) error {
	r.mu.Lock()
	r.reading = false
	r.stopLocked()
	r.mu.Unlock()
	if err != nil && err != io.EOF && errors.Is(context.Cause(r.ctx), errSourceIdle) {
		err = errSourceIdle
	}
	return err
}

// attach stops timing reads until the matching detach.
func (r *idleReader) attach() {
	r.mu.Lock()
	r.attached++
	r.stopLocked()
	r.mu.Unlock()
}

// detach ends an attach; a Read under way is timed from then once none remain.
func (r *idleReader) detach() {
	r.mu.Lock()
	r.attached--
	r.armLocked()
	r.mu.Unlock()
}

func (r *idleReader) armLocked() {
	if !r.reading || r.attached > 0 {
		return
	}
	if r.continuous != nil {
		r.deadline = r.continuous.now().Add(sourceIdleTimeout)
		if r.continuousTimer == nil {
			r.continuousTimer = r.continuous.after(sourceIdleTimeout, r.checkContinuous)
		}
		return
	}
	r.deadline = time.Now().Add(sourceIdleTimeout)
	if r.timer == nil {
		r.timer = time.AfterFunc(sourceIdleTimeout, func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			if !r.deadline.IsZero() && !time.Now().Before(r.deadline) {
				r.cancel(errSourceIdle)
			}
		})
		return
	}
	r.timer.Reset(sourceIdleTimeout)
}

func (r *idleReader) progress() {
	r.mu.Lock()
	r.armLocked()
	r.mu.Unlock()
}

func (r *idleReader) checkContinuous() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.continuousTimer = nil
	if r.deadline.IsZero() {
		return
	}
	if left := r.deadline.Sub(r.continuous.now()); left > 0 {
		r.continuousTimer = r.continuous.after(left, r.checkContinuous)
		return
	}
	r.cancel(errSourceIdle)
}

func (r *idleReader) stopLocked() {
	r.deadline = time.Time{}
	if r.timer != nil {
		r.timer.Stop()
	}
}

func (r *idleReader) Close() {
	r.mu.Lock()
	r.stopLocked()
	if r.continuousTimer != nil {
		r.continuousTimer.Stop()
	}
	r.mu.Unlock()
	r.cancel(nil)
}

// idleReaders are the idle readers of the source of a download, attached while a read
// waits for the download.
type idleReaders struct {
	mu      sync.Mutex
	waiting int
	readers []*idleReader
}

// add registers r, attached when a read waits, until the returned function removes it.
func (w *idleReaders) add(r *idleReader) (remove func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.readers = append(w.readers, r)
	if w.waiting > 0 {
		r.attach()
	}
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if i := slices.Index(w.readers, r); i >= 0 {
			w.readers = slices.Delete(w.readers, i, i+1)
		}
	}
}

// wait attaches the readers until done is called.
func (w *idleReaders) wait() (done func()) {
	w.mu.Lock()
	w.waiting++
	if w.waiting == 1 {
		for _, r := range w.readers {
			r.attach()
		}
	}
	w.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.mu.Lock()
			w.waiting--
			if w.waiting == 0 {
				for _, r := range w.readers {
					r.detach()
				}
			}
			w.mu.Unlock()
		})
	}
}

type downloadProgressWriter struct {
	w        io.Writer
	download *objectDownload
	part     int
}

func (p downloadProgressWriter) Write(b []byte) (int, error) {
	n, err := p.w.Write(b)
	if n > 0 {
		p.download.advance(p.part, int64(n))
	}
	return n, err
}

// objectSplitConfig sets the parts a whole-object download reads at once.
type objectSplitConfig struct {
	// parts is how many ranges the download of an object of at least min bytes reads.
	parts int
	min   int64
}

// objectLayout returns the size of an object to download, and the offset, or 0, a read
// needs its bytes from first.
type objectLayout func(context.Context) (size, splitAt int64, err error)

// bounds returns the 64KiB-aligned bounds of the parts the download of an object of size
// bytes reads at once, or nil to read it as one range. With splitAt inside the object, a
// part starts there, in place of the inner bound nearest to it, so the bytes a read needs
// from there come first.
func (c objectSplitConfig) bounds(size, splitAt int64) []int64 {
	if c.parts <= 1 || size < c.min {
		return nil
	}
	part := (size + int64(c.parts) - 1) / int64(c.parts)
	part = (part + prefetchBlockMax - 1) / prefetchBlockMax * prefetchBlockMax
	bounds := []int64{0}
	for pos := part; pos < size; pos += part {
		bounds = append(bounds, pos)
	}
	bounds = append(bounds, size)
	at := splitAt / prefetchBlockMax * prefetchBlockMax
	if at <= 0 || at >= size {
		return bounds
	}
	i, found := slices.BinarySearch(bounds, at)
	switch {
	case found:
	case len(bounds) == 2:
		bounds = []int64{0, at, size}
	case i == len(bounds)-1 || (i > 1 && at-bounds[i-1] <= bounds[i]-at):
		bounds[i-1] = at
	default:
		bounds[i] = at
	}
	return bounds
}

// objectSource is the object key that fills read through the server g: its bytes from
// start to end, or to the end of the object when end is negative. When a read of it ends
// short, ended, when set, is called with where the object ended.
type objectSource struct {
	g          *objectStorageServer
	key        string
	start, end int64
	ended      func(size int64)
}

var errObjectSourceRead = moerr.NewInternalErrorNoCtx("fileservice: an object source is read by its fill")

// Read fails: a fill reads an objectSource through its server.
func (*objectSource) Read([]byte) (int, error) { return 0, errObjectSourceRead }

func (*objectSource) Close() error { return nil }

// firstLen returns the bytes the first part of a download of an object of unknown size
// reads, whose response tells the size, or 0 when the object is read as one range.
func (c objectSplitConfig) firstLen() int64 {
	if c.parts <= 1 {
		return 0
	}
	return max(c.min, prefetchBlockMax)
}

// wholePiece is a run of the bytes of a whole-object fill, [start, end): taken from its
// cached ranges when cached is set, from the running fill o when set, otherwise read from
// object storage.
type wholePiece struct {
	start, end int64
	cached     bool
	o          *cacheFill
}

// cachedRuns returns the runs of [lo, hi) that ranges hold, in order.
func cachedRuns(ranges []cachedRange, lo, hi int64) [][2]int64 {
	var runs [][2]int64
	for _, r := range ranges {
		if a, b := max(r.offset, lo), min(r.offset+r.size, hi); a < b {
			runs = append(runs, [2]int64{a, b})
		}
	}
	slices.SortFunc(runs, func(x, y [2]int64) int { return cmp.Compare(x[0], y[0]) })
	var out [][2]int64
	for _, r := range runs {
		if n := len(out); n > 0 && r[0] <= out[n-1][1] {
			out[n-1][1] = max(out[n-1][1], r[1])
			continue
		}
		out = append(out, r)
	}
	return out
}

// planWhole returns the pieces of the bytes [lo, hi) of p, a whole-object fill of an
// object of size bytes: the runs its cached ranges hold, then the runs a running fill of
// its cache holds, which p holds and joins, promoted when p is foreground, then the runs
// none holds, cut at the bounds of the parts of the object's split.
func (d *DiskCache) planWhole(p *cacheFill, lo, hi, size, splitAt int64) []wholePiece {
	var cached [][2]int64
	if !p.index {
		cached = cachedRuns(d.ranges.of(p.diskPath), lo, hi)
	}
	bounds := d.objectSplit.bounds(size, splitAt)
	var pieces []wholePiece
	stored := func(a, b int64) {
		for _, at := range bounds {
			if a < at && at < b {
				pieces = append(pieces, wholePiece{start: a, end: at})
				a = at
			}
		}
		pieces = append(pieces, wholePiece{start: a, end: b})
	}
	f := &d.prefetchObjects
	f.mu.Lock()
	defer f.mu.Unlock()
	foreground := requestClassOf(p.ctx) != backgroundRequest || p.isPromoted()
	uncached := func(a, b int64) {
		for _, c := range f.coverLocked(p.diskPath, p.index, a, b, false, p) {
			if c.o != nil {
				c.o.hold()
				p.joined = append(p.joined, c.o)
				if foreground {
					d.promoteObjectLocked(c.o)
				}
				pieces = append(pieces, wholePiece{start: c.start, end: c.end, o: c.o})
				continue
			}
			stored(c.start, c.end)
		}
	}
	pos := lo
	for _, r := range cached {
		if pos < r[0] {
			uncached(pos, r[0])
		}
		pieces = append(pieces, wholePiece{start: r[0], end: r[1], cached: true})
		pos = r[1]
	}
	if pos < hi {
		uncached(pos, hi)
	}
	return pieces
}

// copyWhole writes the object of p, a whole-object fill, into f through download: the
// bytes its cached ranges hold from them, the bytes a running fill of its cache holds from
// that fill, and the others from src, the pieces at once, the others once the one holding
// splitAt began. When the size of the object is not known, it first reads one part, whose
// response tells the size; the other pieces start once it does, while that part's bytes
// still arrive. sized is called with the size once known. It returns the bytes written; a
// failed piece fails the copy.
func (d *DiskCache) copyWhole(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, p *cacheFill, splitAt int64, sized func(int64)) (int64, error) {
	size := p.objectEnd()
	if size != math.MaxInt64 {
		return d.copyPieces(ctx, f, download, src, p, 0, size, splitAt, nil)
	}
	first := d.objectSplit.firstLen()
	if first == 0 {
		return copyPart(ctx, f, download, src, 0, 0, -1)
	}
	download.setParts(0, []downloadPart{{start: 0, end: first}})
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type partResult struct {
		n   int64
		err error
	}
	note := newObjectSizeNote()
	firstDone := make(chan partResult, 1)
	go func() {
		n, err := copyFirstPart(ctx, f, download, src, first, note)
		if err != nil {
			// The pieces started for the rest stop with it.
			cancel()
		}
		firstDone <- partResult{n, err}
	}()
	var head partResult
	headDone := false
	select {
	case <-note.known:
	case head = <-firstDone:
		headDone = true
	}
	if headDone && head.err != nil {
		return head.n, head.err
	}
	// The size is the one the response told, or, for a first part that ended before its
	// end, where it ended.
	size = note.size()
	if headDone && head.n < first {
		size = head.n
	}
	if size < 0 {
		// The response did not tell the size: the rest is read as one range once the
		// first part ends.
		download.setParts(1, []downloadPart{{start: first, end: -1}})
		m, err := copyRest(ctx, f, download, src, first)
		return first + m, err
	}
	p.endAt(size)
	if sized != nil {
		sized(size)
	}
	var rest partResult
	if size > first {
		rest.n, rest.err = d.copyPieces(ctx, f, download, src, p, first, size, splitAt, cancel)
	}
	if !headDone {
		head = <-firstDone
	}
	// The error of the piece that failed first is returned, not the cancel it caused.
	for _, err := range []error{head.err, rest.err} {
		if err != nil && !errors.Is(err, context.Canceled) {
			return 0, err
		}
	}
	for _, err := range []error{head.err, rest.err} {
		if err != nil {
			return 0, err
		}
	}
	if head.n != min(first, size) {
		// The first part ended before the size its response told: the source ended short.
		return 0, &diskCacheSourceError{err: errSourceShort}
	}
	return size, nil
}

// copyPieces writes the bytes [lo, size) of the object of p, of size bytes, into f
// through download as copyWhole does, the parts after the one at lo recorded from 1 when lo
// is not 0. A failed piece cancels the others, and stop, when set.
func (d *DiskCache) copyPieces(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, p *cacheFill, lo, size, splitAt int64, stop func()) (int64, error) {
	pieces := d.planWhole(p, lo, size, size, splitAt)
	defer func() {
		for _, piece := range pieces {
			if piece.o != nil {
				piece.o.release()
			}
		}
	}()
	base := 0
	if lo > 0 {
		base = 1
	}
	parts := make([]downloadPart, len(pieces))
	lead := 0
	for i, piece := range pieces {
		parts[i] = downloadPart{start: piece.start, end: piece.end}
		if piece.start <= splitAt && splitAt < piece.end {
			lead = i
		}
	}
	download.setParts(base, parts)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make([]error, len(pieces))
	var wg sync.WaitGroup
	leadDone := make(chan struct{})
	for k := range pieces {
		i := (lead + k) % len(pieces)
		if k == 1 {
			select {
			case <-download.began:
			case <-leadDone:
			}
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i == lead {
				defer close(leadDone)
			}
			piece := pieces[i]
			if errs[i] = d.copyPiece(ctx, f, download, src, p, base+i, piece); errs[i] != nil {
				if !errors.Is(errs[i], context.Canceled) {
					download.failPart(piece.start, piece.end)
				}
				cancel()
				if stop != nil {
					stop()
				}
			}
		}()
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil && !errors.Is(err, context.Canceled) {
			return 0, err
		}
	}
	for _, err := range errs {
		if err != nil {
			return 0, err
		}
	}
	return size, nil
}

// copyPiece writes piece, the part part of download, into f: from the cached ranges of
// p's object or from the fill it holds, as far as they have its bytes, and the rest from
// src.
func (d *DiskCache) copyPiece(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, p *cacheFill, part int, piece wholePiece) error {
	pos := piece.start
	if piece.cached || piece.o != nil {
		download.begin(part)
		var buf []byte
		put := ioBufferPool.Get(&buf)
		defer put.Put()
		for pos < piece.end {
			chunk := buf[:min(int64(len(buf)), piece.end-pos)]
			if piece.cached {
				if !d.readCachedBytesOf(ctx, p.diskPath, pos, chunk) {
					break
				}
			} else if err := piece.o.readAt(ctx, pos, chunk); err != nil {
				if !errors.Is(err, errPrefetchMissed) {
					return err
				}
				break
			}
			if _, err := f.WriteAt(chunk, pos); err != nil {
				return err
			}
			download.advance(part, int64(len(chunk)))
			pos += int64(len(chunk))
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if pos == piece.end {
		return nil
	}
	_, err := copyPart(ctx, f, download, src, part, pos, piece.end)
	return err
}

// copyFirstPart writes the bytes [0, first) of src, or as many as the object has, into f
// in one request, recorded as the first part of download, noting the object's size into
// objectSize as the response tells it.
func copyFirstPart(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, first int64, objectSize *objectSizeNote) (int64, error) {
	ctx, idle := newIdleReader(ctx)
	defer idle.Close()
	defer download.idle.add(idle)()
	res, err := src.g.Do(ctx, rangeRead{
		key: src.key, start: src.start, end: src.start + first, objectSize: objectSize, firstPart: true,
		file: f, offset: 0, progress: fillProgress{download: download}, idle: idle,
	})
	return res.n, err
}

// copyRest writes the bytes of src from start, where a first part that read all its bytes
// ended, to the object's end into f at start, recorded as the second part of download. An
// object that ends at start gives no bytes.
func copyRest(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, start int64) (int64, error) {
	ctx, idle := newIdleReader(ctx)
	defer idle.Close()
	defer download.idle.add(idle)()
	res, err := src.g.Do(ctx, rangeRead{
		key: src.key, start: src.start + start, end: src.end, rest: true,
		file: f, offset: start, progress: fillProgress{download: download, part: 1}, idle: idle,
	})
	return res.n, err
}

// copyPart writes the bytes [start, end) of src, to its end when end is negative, into f
// at start in one request, recorded as the part of download. The last part of a whole
// object reads to its end, so an object of another size fails the copy.
func copyPart(ctx context.Context, f io.WriterAt, download *objectDownload, src *objectSource, part int, start, end int64) (int64, error) {
	readEnd := src.start + end
	if src.end < 0 && part == len(download.parts)-1 || end < 0 {
		readEnd = src.end
	}
	ctx, idle := newIdleReader(ctx)
	defer idle.Close()
	defer download.idle.add(idle)()
	res, err := src.g.Do(ctx, rangeRead{
		key: src.key, start: src.start + start, end: readEnd,
		file: f, offset: start, progress: fillProgress{download: download, part: part}, idle: idle,
	})
	n := res.n
	if err != nil {
		return n, err
	}
	if end >= 0 && n != end-start {
		if src.ended != nil {
			src.ended(src.start + start + n)
		}
		return n, &diskCacheSourceError{err: errSourceShort}
	}
	return n, nil
}

// startDownload registers p, the fill of the download o, when it is a fill of bytes the
// write path holds.
// It reports false, registering nothing, when fc is tripped: a delete trips fc before it
// stops the fills it finds.
func (d *DiskCache) startDownload(p *cacheFill, o *objectDownload, fc *fence) bool {
	if p.content {
		f := &d.prefetchObjects
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.registerLocked(p, fc)
	}
	return true
}

// finishDownload ends the download o of the fill p, once its file is published or
// dropped: p is forgotten, and a fill of bytes the write path
// holds ends. Only the first call takes effect.
func (d *DiskCache) finishDownload(o *objectDownload, p *cacheFill) {
	o.mu.Lock()
	finished := o.finished
	o.finished = true
	o.mu.Unlock()
	if finished {
		return
	}
	o.end(false)
	if p != nil {
		f := &d.prefetchObjects
		f.mu.Lock()
		f.forgetLocked(p)
		f.mu.Unlock()
		p.stopContext()
		if p.content {
			close(p.endedCh)
			p.markReady()
		}
		p.retireDownload()
		return
	}
	o.retire()
}

// downloadReadWait lives for one foreground read. A new download gets a
// fresh budget, but a new entry or a second cache probe does not.
type downloadReadWait struct {
	download *objectDownload
	started  time.Time
}

func (i *IOVector) downloadDeadline(o *objectDownload, size int64) time.Time {
	if i.downloadWait == nil || i.downloadWait.download != o {
		i.downloadWait = &downloadReadWait{download: o, started: time.Now()}
	}
	c := rangeReadCosts.get()
	// A read to EOF has no known transfer size.
	cost := time.Duration((c.latency + float64(max(size, 0))/c.bytesPerS) * float64(time.Second))
	// Give slow fills time to serve their readers even on low-latency storage.
	return i.downloadWait.started.Add(max(time.Second, cost+200*time.Millisecond))
}

// Only foreground readers of an ordinary, file-backed whole-object fill
// may switch to their own storage request.
func (p *cacheFill) boundsReadWait(ctx context.Context, o *objectDownload) bool {
	return p != nil && p.whole && !p.index && !p.content && !o.memory && requestClassOf(ctx) == foregroundRequest
}

// waitForDownload is shared by disk probes, the first reader of a fill
// and range reads joining it later. A nil vector is an internal copy.
func (i *IOVector) waitForDownload(ctx context.Context, p *cacheFill, o *objectDownload, off, end int64) (written int64, ok bool, err error) {
	if i != nil && p.boundsReadWait(ctx, o) {
		written, ok = o.waitForRead(ctx, i, off, end)
	} else {
		written, ok = o.waitFor(ctx, off, end)
	}
	if ok {
		return written, true, nil
	}
	if end < 0 {
		end = math.MaxInt64
	}
	return written, false, cmp.Or(ctx.Err(), o.failure(off, end))
}

// readFromDownload tries the file fill of the requested tier at diskPath.
// It reports a miss if the caller should recheck published files and fall
// back to a range read after the wait expires.
func (d *DiskCache) readFromDownload(ctx context.Context, diskPath string, entry *IOEntry, vector *IOVector, fill *readDecodeFill) (downloading, filled bool, err error) {
	p, o := d.fileFill(diskPath, vector.indexTier, entry.Offset, entry.Offset+entry.Size)
	if p == nil {
		if err := joinedFailure(ctx, vector, entry); err != nil {
			return true, false, &failingReadError{err: err}
		}
		return false, false, nil
	}
	return d.readDownloadEntry(ctx, p, o, entry, vector, fill)
}

// joinedFailure returns the storage error a fill vector joined ended with for the bytes of
// entry, or nil.
func joinedFailure(ctx context.Context, vector *IOVector, entry *IOEntry) error {
	for _, p := range vector.joined {
		if entry.Offset < p.start || entry.Offset+entry.Size > p.end {
			continue
		}
		select {
		case <-p.endedCh:
		default:
			continue
		}
		o := p.joinableDownload()
		if o == nil {
			continue
		}
		if err := readFailure(ctx, vector.FilePath, fromSource, o.failure(entry.Offset-p.start, entry.Offset+entry.Size-p.start)); err != nil {
			return err
		}
	}
	return nil
}

// readDownloadEntry is readFromDownload of entry from the fill p, whose download is o. A
// read whose bytes are not written yet promotes p and waits for them. The caller
// reads any bytes still missing when the wait ends.
func (d *DiskCache) readDownloadEntry(ctx context.Context, p *cacheFill, o *objectDownload, entry *IOEntry, vector *IOVector, fill *readDecodeFill) (downloading, filled bool, err error) {
	base := p.start
	end := entry.Offset + entry.Size
	if o.writtenTo(entry.Offset-base, end-base) {
		metric.FSDiskCacheDownloadReadWrittenCounter.Inc()
	} else {
		d.promoteObject(p)
		if _, ok, waitErr := vector.waitForDownload(ctx, p, o, entry.Offset-base, end-base); !ok {
			if err := readFailure(ctx, vector.FilePath, fromSource, waitErr); err != nil {
				return true, false, &failingReadError{err: err}
			}
			if vector.downloadTimedOut {
				return false, false, nil
			}
			metric.FSDiskCacheDownloadReadStoppedCounter.Inc()
			return true, false, nil
		}
		metric.FSDiskCacheDownloadReadWaitedCounter.Inc()
	}
	if done, err := fill.beforeRead(ctx, vector, entry); err != nil || done {
		return true, false, err
	}
	held, err := o.with(func(f io.ReaderAt) error {
		if _, err := d.readEntryFrom(ctx, entry, io.NewSectionReader(f, entry.Offset-base, entry.Size)); err != nil {
			return err
		}
		// Only bytes delivered successfully count toward read share. Eviction accounting
		// waits for active readers, so publication and eviction cannot lose this read.
		o.serve(entry.Size)
		return nil
	})
	if !held {
		return false, false, nil
	}
	return true, err == nil, err
}

const (
	// rangeReadSmall is the largest range read whose time counts as latency.
	rangeReadSmall = 256 << 10
	costWeight     = 0.1
)

// rangeReadCost is a latency and a bandwidth of range reads.
type rangeReadCost struct {
	latency   float64 // seconds
	bytesPerS float64
}

// rangeReadCostModel is the latency and bandwidth of range reads, averaged from the range
// reads observed.
type rangeReadCostModel struct {
	p atomic.Pointer[rangeReadCost]
}

func newRangeReadCostModel(latency, bytesPerS float64) *rangeReadCostModel {
	m := &rangeReadCostModel{}
	m.set(latency, bytesPerS)
	return m
}

var rangeReadCosts = newRangeReadCostModel(0.02, 100<<20)

func (m *rangeReadCostModel) get() rangeReadCost {
	return *m.p.Load()
}

func (m *rangeReadCostModel) set(latency, bytesPerS float64) {
	m.p.Store(&rangeReadCost{latency: latency, bytesPerS: bytesPerS})
}

// update replaces the cost with what next returns for it, unless next reports no change.
func (m *rangeReadCostModel) update(next func(c rangeReadCost) (rangeReadCost, bool)) {
	for {
		old := m.p.Load()
		c, ok := next(*old)
		if !ok || m.p.CompareAndSwap(old, &c) {
			return
		}
	}
}

func (m *rangeReadCostModel) observe(n int64, d time.Duration) {
	if n <= 0 || d <= 0 {
		return
	}
	m.update(func(c rangeReadCost) (rangeReadCost, bool) {
		if n <= rangeReadSmall {
			c.latency = (1-costWeight)*c.latency + costWeight*d.Seconds()
			return c, true
		}
		transfer := d.Seconds() - c.latency
		if transfer <= 0 {
			return c, false
		}
		c.bytesPerS = (1-costWeight)*c.bytesPerS + costWeight*float64(n)/transfer
		return c, true
	})
}

// bandwidthDelay returns the bytes a range read could take in the time of its latency.
func (m *rangeReadCostModel) bandwidthDelay() int64 {
	c := m.get()
	return int64(c.latency * c.bytesPerS)
}
