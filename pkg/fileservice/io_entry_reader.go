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
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// writeEntry snapshots the write sources and range. Reads advance this
// private copy without retaining cache data or changing the caller's entries.
type writeEntry struct {
	Offset, Size   int64
	Data           []byte
	ReaderForWrite io.Reader
}

// Fill a bounded chunk without dropping an error returned with its last
// byte, as io.ReadFull would. A short source must fail here since an
// unknown-length prefix can prevent the backend from checking total size.
func (e *writeEntry) readSource(dst []byte) (int, error) {
	if e.Size < 0 {
		return e.ReaderForWrite.Read(dst)
	}
	dst = dst[:min(int64(len(dst)), e.Size)]
	n := 0
	for n < len(dst) {
		m, err := e.ReaderForWrite.Read(dst[n:])
		n += m
		if err != nil || m == 0 {
			if err == io.EOF && int64(n) < e.Size {
				return n, moerr.NewSizeNotMatchNoCtx("")
			}
			return n, err
		}
	}
	return n, nil
}

type ioEntriesReader struct {
	ctx     context.Context
	entries []writeEntry
	offset  int64
}

var _ io.Reader = new(ioEntriesReader)

func newIOEntriesReader(ctx context.Context, entries []IOEntry) *ioEntriesReader {
	es := make([]writeEntry, len(entries))
	for j := range entries {
		e := &entries[j]
		es[j] = writeEntry{
			Offset:         e.Offset,
			Size:           e.Size,
			Data:           e.Data,
			ReaderForWrite: e.ReaderForWrite,
		}
	}
	return &ioEntriesReader{
		ctx:     ctx,
		entries: es,
	}
}

func (i *ioEntriesReader) Read(buf []byte) (n int, err error) {
	for {

		select {
		case <-i.ctx.Done():
			return n, i.ctx.Err()
		default:
		}

		// no more data
		if len(i.entries) == 0 {
			if n > 0 {
				// although the io.Reader docs says io.EOF may return with n > 0
				// but to ensure buggy callers can handle this correctly, we will not do this
				// the next Read call will return 0, io.EOF
				return
			}
			err = io.EOF
			return
		}

		entry := &i.entries[0]

		// gap
		if i.offset < entry.Offset {
			numBytes := entry.Offset - i.offset
			if l := int64(len(buf)); l < numBytes {
				numBytes = l
			}
			clear(buf[:numBytes])
			buf = buf[numBytes:]
			n += int(numBytes)
			i.offset += numBytes
		}

		// buffer full
		if len(buf) == 0 {
			return
		}

		// copy data
		var bytesRead int

		if entry.ReaderForWrite != nil {
			bytesRead, err = entry.readSource(buf)
			if err != nil && err != io.EOF {
				return n, err
			}
			entry.Offset += int64(bytesRead)
			if entry.Size > 0 {
				entry.Size -= int64(bytesRead)
			}
			if err == io.EOF || entry.Size == 0 {
				// Only this source ended. Later entries may fill the buffer.
				i.entries = i.entries[1:]
				err = nil
			}

		} else {
			bytesToRead := entry.Size
			if l := int64(len(buf)); bytesToRead > l {
				bytesToRead = l
			}
			if int64(len(entry.Data)) != entry.Size {
				err = moerr.NewSizeNotMatchNoCtx("")
				return
			}
			bytesRead = copy(buf, entry.Data[:bytesToRead])
			if int64(bytesRead) != bytesToRead {
				err = moerr.NewSizeNotMatchNoCtx("")
				return
			}
			entry.Data = entry.Data[bytesRead:]
			entry.Offset += int64(bytesRead)
			entry.Size -= int64(bytesRead)
			if entry.Size == 0 {
				i.entries = i.entries[1:]
			}
		}

		buf = buf[bytesRead:]
		i.offset += int64(bytesRead)
		n += int(bytesRead)

	}
}
