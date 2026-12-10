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

package external

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/sql/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/pipeline"
	"github.com/matrixorigin/matrixone/pkg/vm/process"
)

const jsonLineRangeSize = 4 << 20

type jsonLineReadEvent struct {
	seq, worker  int64
	offset, size int64
	begin        bool
}

// jsonLineInput owns the ETL service, all open handles and the raw window.
// Only the framer (or the synchronous reader) advances the delivery cursor.
type jsonLineInput struct {
	ctx       context.Context
	cancel    context.CancelFunc
	stopAbort func() bool
	abortDone chan struct{}
	fs        fileservice.ETLFileService
	owned     bool
	path      string
	size      int64
	start     int64
	reason    string

	mu           sync.Mutex
	handles      map[*jsonLineHandle]struct{}
	aborting     bool
	stream       *jsonLineHandle
	streamOffset int64
	fixed        fileservice.FixedETLFile
	descriptor   *jsonLineHandle
	identity     fileservice.ObjectIdentity
	remote       fileservice.ObjectIdentityFileService

	rangeSize         int64
	ranges            []jsonLineRawSlot
	reads             sync.WaitGroup
	observe           func(context.Context, jsonLineReadEvent)
	seq               int64
	at                int
	result            jsonLineRawResult
	readErr, closeErr error
}

type jsonLineHandle struct {
	reader io.Reader
	close  func() error
}

type jsonLineRawSlot struct {
	free  chan struct{}
	ready chan jsonLineRawResult
}

type jsonLineRawResult struct {
	data     []byte
	err      error
	closeErr error
}

func newJSONLineInput(proc *process.Process) *jsonLineInput {
	ctx, cancel := context.WithCancel(process.SQLFileAccessContext(proc.Ctx, proc))
	in := &jsonLineInput{
		ctx: ctx, cancel: cancel, handles: make(map[*jsonLineHandle]struct{}),
		abortDone: make(chan struct{}),
	}
	in.stopAbort = context.AfterFunc(ctx, func() {
		defer close(in.abortDone)
		in.abort()
	})
	return in
}

func (in *jsonLineInput) open(param *ExternalParam, workers int) error {
	extern := *param.Extern
	extern.Ctx = in.ctx
	path := param.Fileparam.Filepath
	in.start = extern.FileStartOff
	var err error
	in.fs, in.path, err = plan.GetForETLWithType(&extern, path)
	if err != nil {
		return err
	}
	in.owned = plan.OwnsETLWithType(&extern, path)

	if workers >= 2 {
		if err := in.bindRanges(); err != nil {
			return err
		}
		if in.fixed != nil || in.remote != nil {
			return nil
		}
		in.reason = "source_single_stream"
	}
	info, err := in.fs.StatFile(in.ctx, in.path)
	if err != nil {
		return err
	}
	in.size = info.Size
	if in.start >= in.size {
		return nil
	}

	var body io.ReadCloser
	vec := fileservice.IOVector{
		FilePath: in.path,
		Policy:   fileservice.SkipAllCache,
		Entries:  []fileservice.IOEntry{{Offset: in.start, Size: -1, ReadCloserForRead: &body}},
	}
	err = in.fs.Read(in.ctx, &vec)
	if body != nil {
		in.stream = in.register(body, body)
	}
	if err != nil {
		return err
	}
	if in.stream == nil {
		return moerr.NewInternalError(in.ctx, "ETL service returned no input stream")
	}
	return in.ctx.Err()
}

func (in *jsonLineInput) bindRanges() error {
	switch fs := in.fs.(type) {
	case interface {
		OpenFixedETLFile(context.Context, string) (fileservice.FixedETLFile, error)
	}:
		file, err := fs.OpenFixedETLFile(in.ctx, in.path)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
				return nil
			}
			return err
		}
		in.fixed, in.size = file, file.Size()
		in.descriptor = in.register(nil, file)
	case fileservice.ObjectIdentityFileService:
		identity, err := fs.StatFileIdentity(in.ctx, in.path)
		if err != nil {
			if moerr.IsMoErrCode(err, moerr.ErrNotSupported) {
				return nil
			}
			return err
		}
		if err := identity.Validate(); err != nil {
			return err
		}
		in.remote, in.identity, in.size = fs, identity, identity.Size
	}
	return in.ctx.Err()
}

// Closing a handle is idempotent and records the actual close result. If
// abort has already taken its snapshot, a late opener closes its own handle.
func (in *jsonLineInput) register(reader io.Reader, closer io.Closer) *jsonLineHandle {
	h := &jsonLineHandle{
		reader: reader,
		close: sync.OnceValue(func() error {
			return pipeline.RunWithPanicRecovery(in.ctx, closer.Close)
		}),
	}
	in.mu.Lock()
	aborting := in.aborting
	if !aborting {
		in.handles[h] = struct{}{}
	}
	in.mu.Unlock()
	if aborting {
		_ = h.close()
	}
	return h
}

func (in *jsonLineInput) release(h *jsonLineHandle) error {
	err := h.close()
	in.mu.Lock()
	delete(in.handles, h)
	in.mu.Unlock()
	return err
}

func (in *jsonLineInput) abort() {
	in.mu.Lock()
	in.aborting = true
	active := make([]*jsonLineHandle, 0, len(in.handles))
	for h := range in.handles {
		active = append(active, h)
	}
	in.mu.Unlock()
	for _, h := range active {
		_ = in.release(h)
	}
}

func (in *jsonLineInput) close() {
	in.cancel()
	if in.stopAbort() {
		in.abort()
	} else {
		<-in.abortDone
	}
	in.reads.Wait()
	if in.owned {
		in.fs.Close(context.WithoutCancel(in.ctx))
	}
}

func (in *jsonLineInput) startRanges(workers int, rangeSize int64) {
	if in.fixed == nil && in.remote == nil {
		return
	}
	in.rangeSize = rangeSize
	remaining := in.size - in.start
	count := int64(1) + (remaining-1)/rangeSize
	in.ranges = make([]jsonLineRawSlot, min(int64(workers), count))
	for i := range in.ranges {
		s := &in.ranges[i]
		s.free = make(chan struct{}, 1)
		s.ready = make(chan jsonLineRawResult, 1)
		s.free <- struct{}{}
		in.reads.Go(func() { in.readRanges(int64(i), count, s) })
	}
}

func (in *jsonLineInput) readRanges(worker, count int64, slot *jsonLineRawSlot) {
	var buf []byte
	for seq := worker; seq < count; seq += int64(len(in.ranges)) {
		select {
		case <-in.ctx.Done():
			return
		case <-slot.free:
		}
		if in.ctx.Err() != nil {
			return
		}
		offset := in.start + seq*in.rangeSize
		n := min(in.rangeSize, in.size-offset)
		if cap(buf) < int(n) {
			buf = make([]byte, n)
		}
		var result jsonLineRawResult
		if err := pipeline.RunWithPanicRecovery(in.ctx, func() error {
			result = in.readRange(buf[:n], jsonLineReadEvent{
				seq: seq, worker: worker, offset: offset, size: n,
			})
			return nil
		}); err != nil {
			result.err = err
		}
		slot.ready <- result
		if result.err != nil || result.closeErr != nil {
			return
		}
	}
}

func (in *jsonLineInput) readRange(dst []byte, event jsonLineReadEvent) (res jsonLineRawResult) {
	if in.observe != nil {
		event.begin = true
		in.observe(in.ctx, event)
		defer func() {
			event.begin = false
			in.observe(in.ctx, event)
		}()
	}
	var n int
	var err error
	if in.fixed != nil {
		n, err = in.fixed.ReadAt(dst, event.offset)
	} else {
		body, openErr := in.remote.OpenReadWithIdentity(in.ctx, in.path, event.offset, event.size, in.identity)
		if body != nil {
			h := in.register(body, body)
			defer func() {
				closeErr := in.release(h)
				if closeErr == nil {
					return
				}
				if errors.Is(closeErr, fileservice.ErrObjectChanged) {
					res.data = nil
					if res.err == nil {
						res.err = jsonLineRangeError(event.offset, closeErr)
					}
					return
				}
				if res.err != nil {
					return
				}
				if event.offset+event.size == in.size {
					res.closeErr = closeErr
				} else {
					res.err = jsonLineRangeError(event.offset+int64(n), closeErr)
				}
			}()
		}
		if openErr != nil {
			return jsonLineRawResult{err: jsonLineRangeError(event.offset, openErr)}
		}
		if body == nil {
			return jsonLineRawResult{err: moerr.NewInternalError(in.ctx, "ETL service returned no range stream")}
		}
		n, err = readJSONLineRange(in.ctx, body, dst)
	}
	if errors.Is(err, fileservice.ErrObjectChanged) {
		return jsonLineRawResult{err: jsonLineRangeError(event.offset, err)}
	}
	if n < len(dst) || (err != nil && err != io.EOF) {
		err = jsonLineRangeError(event.offset+int64(n), err)
	} else {
		err = nil
	}
	return jsonLineRawResult{data: dst[:n], err: err}
}

// Unlike io.ReadFull this preserves errors returned with the last byte.
func readJSONLineRange(ctx context.Context, src io.Reader, dst []byte) (int, error) {
	n := 0
	for n < len(dst) {
		if err := ctx.Err(); err != nil {
			return n, err
		}
		m, err := src.Read(dst[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func jsonLineRangeError(offset int64, err error) error {
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		// CSV treats io.ErrUnexpectedEOF as an ordinary partial final block.
		return moerr.NewUnexpectedEOFNoCtx(fmt.Sprintf("JSONLINE range at byte %d", offset))
	}
	// Keep the native SQL error classification for FileService errors. The
	// identity sentinel is recognized by errors.Is through the range error.
	if native, ok := err.(*moerr.Error); ok && native != fileservice.ErrObjectChanged {
		annotated := *native
		position := fmt.Sprintf("JSONLINE range at byte %d", offset)
		if native.Detail() != "" {
			position = native.Detail() + " (" + position + ")"
		}
		annotated.SetDetail(position)
		return &annotated
	}
	return &jsonLineRangeReadError{offset: offset, cause: err}
}

type jsonLineRangeReadError struct {
	offset int64
	cause  error
}

func (e *jsonLineRangeReadError) Error() string {
	return fmt.Sprintf("read JSONLINE range at byte %d: %v", e.offset, e.cause)
}

func (e *jsonLineRangeReadError) Unwrap() error {
	return e.cause
}

func (in *jsonLineInput) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if err := in.ctx.Err(); err != nil {
		return 0, err
	}
	if in.readErr != nil {
		return 0, in.readErr
	}
	if in.stream != nil {
		n, err := in.stream.reader.Read(dst)
		if err != nil && err != io.EOF {
			in.readErr = jsonLineRangeError(in.start+in.streamOffset+int64(n), err)
			err = in.readErr
		}
		in.streamOffset += int64(n)
		return n, err
	}
	if in.result.data == nil {
		if in.seq > (in.size-in.start-1)/in.rangeSize {
			return 0, io.EOF
		}
		slot := &in.ranges[in.seq%int64(len(in.ranges))]
		select {
		case <-in.ctx.Done():
			return 0, in.ctx.Err()
		case result := <-slot.ready:
			in.result = result
		}
		if in.start+in.seq*in.rangeSize+int64(len(in.result.data)) == in.size && in.result.err == nil {
			if in.fixed != nil {
				if err := in.fixed.Verify(); err != nil {
					in.result.data = nil
					in.result.err = jsonLineRangeError(in.size, err)
				}
				in.result.closeErr = in.release(in.descriptor)
			}
			in.closeErr = in.result.closeErr
		}
	}
	n := copy(dst, in.result.data[in.at:])
	in.at += n
	if in.at == len(in.result.data) {
		in.readErr = in.result.err
		if in.readErr == nil {
			in.ranges[in.seq%int64(len(in.ranges))].free <- struct{}{}
		}
		in.seq++
		in.at, in.result = 0, jsonLineRawResult{}
	}
	return n, in.readErr
}

// Close is the parser's normal EOF boundary. The generation's cleanup waits
// for the framer and workers and releases everything on both terminal paths.
func (in *jsonLineInput) Close() error {
	if in.stream != nil {
		return in.release(in.stream)
	}
	return in.closeErr
}
