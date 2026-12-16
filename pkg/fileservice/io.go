// Copyright 2022 Matrix Origin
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
	"io"
	"sync/atomic"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/perfcounter"
)

type readCloser struct {
	r         io.Reader
	closeFunc func() error
}

var _ io.ReadCloser = new(readCloser)

func (r *readCloser) Read(data []byte) (int, error) {
	return r.r.Read(data)
}

func (r *readCloser) Close() error {
	return r.closeFunc()
}

type countingReader struct {
	R     io.Reader
	C     *atomic.Int64
	reads *perfcounter.ScanReadStats
}

var _ io.Reader = new(countingReader)

func (c *countingReader) Read(data []byte) (int, error) {
	start := c.reads.Start()
	n, err := c.R.Read(data)
	c.reads.End(perfcounter.S3ReadNS, start)
	c.C.Add(int64(n))
	return n, err
}

// Consumers such as io.ReadFull may discard an error accompanying the last byte.
type errorRecordingReader struct {
	io.Reader
	err error
}

func (r *errorRecordingReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	n, err := r.Reader.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		r.err = err
	}
	return n, err
}

type errorRecordingWriter struct {
	io.Writer
	err error
}

func (w *errorRecordingWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	n, err := w.Writer.Write(p)
	if n != len(p) && err == nil {
		err = io.ErrShortWrite
	}
	w.err = err
	return n, err
}

func recordS3PutRequest(ctx context.Context, extraCounterSets ...*perfcounter.CounterSet) {
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3.Put.Add(1)
	}, extraCounterSets...)
}

func recordS3AcceptedBytes(ctx context.Context, bytes int64, extraCounterSets ...*perfcounter.CounterSet) {
	if bytes <= 0 {
		return
	}
	perfcounter.Update(ctx, func(counter *perfcounter.CounterSet) {
		counter.FileService.S3WriteSize.Add(bytes)
	}, extraCounterSets...)
}

type exactSizeReader struct {
	R        io.Reader
	Expected int64
	Key      string
}

var _ io.Reader = new(exactSizeReader)

func (r *exactSizeReader) Read(data []byte) (int, error) {
	if len(data) == 0 {
		return 0, nil
	}
	if r.Expected == 0 {
		n, err := r.R.Read(data[:1])
		if n > 0 {
			return 0, moerr.NewSizeNotMatchNoCtx(r.Key)
		}
		return 0, err
	}
	if int64(len(data)) > r.Expected {
		data = data[:r.Expected]
	}
	n, err := r.R.Read(data)
	r.Expected -= int64(n)
	if err == io.EOF && r.Expected > 0 {
		return n, moerr.NewSizeNotMatchNoCtx(r.Key)
	}
	return n, err
}

type writeCloser struct {
	w         io.Writer
	closeFunc func() error
}

var _ io.WriteCloser = new(writeCloser)

func (r *writeCloser) Write(data []byte) (int, error) {
	return r.w.Write(data)
}

func (r *writeCloser) Close() error {
	return r.closeFunc()
}

var ioBufferPool = NewPool(
	256,
	func() []byte {
		return make([]byte, 32*1024)
	},
	nil,
	nil,
)

type readerFunc func([]byte) (int, error)

var _ io.Reader = readerFunc(nil)

func (r readerFunc) Read(p []byte) (n int, err error) {
	return r(p)
}
