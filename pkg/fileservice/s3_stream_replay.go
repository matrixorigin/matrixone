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
	"io"
	"os"
	"sync/atomic"
)

// A vector appends sequentially while obtaining its readers. Each large
// replay has an independent section and may be read or closed in any order.
type s3StreamReplays struct {
	file *s3ReplayFile
	end  int64
}

type s3ReplayFile struct {
	*os.File
	refs atomic.Int64 // one writer plus one reference per live section
}

func (f *s3ReplayFile) release() error {
	if f.refs.Add(-1) == 0 {
		return f.Close()
	}
	return nil
}

func (r *s3StreamReplays) close() {
	if r.file != nil {
		_ = r.file.release()
	}
}

// Save the opened object version before releasing its transport and storage
// slots. Leave short-range validation to extentReadCloser, just as for a
// stream delivered directly to the caller.
func (r *s3StreamReplays) save(ctx context.Context, src io.ReadCloser, size int64) (out io.ReadCloser, err error) {
	defer func() {
		if err = cmp.Or(err, src.Close(), ctx.Err()); err != nil && out != nil {
			_ = out.Close()
			out = nil
		}
	}()
	read := readerFunc(func(p []byte) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		return src.Read(p)
	})
	if size >= 0 && size <= rangeReadSmall {
		// bytes.Buffer.ReadFrom grows again just to probe for EOF when
		// the extent exactly fills the buffer.
		data := make([]byte, size)
		n := 0
		for n < len(data) {
			m, err := read(data[n:])
			n += m
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
		}
		// A short ReadAtMost near EOF should not pin the whole hint.
		if n < len(data)/maxS3ReadAheadFactor {
			data = bytes.Clone(data[:n])
		}
		return newBytesReadCloser(data[:n:n]), nil
	}

	if r.file == nil {
		file, err := newReplayFile()
		if err != nil {
			return nil, err
		}
		r.file = &s3ReplayFile{File: file}
		r.file.refs.Store(1)
	}
	var input io.Reader = read
	if size >= 0 {
		input = io.LimitReader(input, size)
	}
	var buf []byte
	put := ioBufferPool.Get(&buf)
	defer put.Put()
	// Hide File.ReadFrom so the streamed copy uses the pooled buffer.
	n, err := io.CopyBuffer(struct{ io.Writer }{r.file.File}, input, buf)
	if err != nil {
		return nil, err
	}
	section := io.NewSectionReader(r.file.File, r.end, n)
	r.end += n
	r.file.refs.Add(1)
	// The enclosing extentReadCloser already serializes Close with sync.Once.
	return &readCloser{r: section, closeFunc: r.file.release}, nil
}
