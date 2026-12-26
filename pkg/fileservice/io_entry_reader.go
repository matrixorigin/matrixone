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

		if entry.ReaderForWrite != nil && entry.Size < 0 {
			// read from size unknown reader
			bytesRead, err = entry.ReaderForWrite.Read(buf)
			entry.Offset += int64(bytesRead)
			if err == io.EOF {
				i.entries = i.entries[1:]
				// Only this source ended. A later entry may fill the buffer.
				err = nil
			} else if err != nil {
				return
			}

		} else if entry.ReaderForWrite != nil {
			bytesToRead := entry.Size
			if l := int64(len(buf)); bytesToRead > l {
				bytesToRead = l
			}
			r := io.LimitReader(entry.ReaderForWrite, int64(bytesToRead))
			bytesRead, err = io.ReadFull(r, buf[:bytesToRead])
			if err != nil {
				return
			}
			if int64(bytesRead) != bytesToRead {
				err = moerr.NewSizeNotMatchNoCtx("")
				return
			}
			entry.Offset += int64(bytesRead)
			entry.Size -= int64(bytesRead)
			if entry.Size == 0 {
				i.entries = i.entries[1:]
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
