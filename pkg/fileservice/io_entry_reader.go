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

type ioEntriesReader struct {
	ctx     context.Context
	entries []IOEntry
	offset  int64
}

var _ io.Reader = new(ioEntriesReader)

func newIOEntriesReader(ctx context.Context, entries []IOEntry) *ioEntriesReader {
	es := make([]IOEntry, len(entries))
	copy(es, entries)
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

		entry := i.entries[0]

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
			// Read the source directly. ReadFull would discard a non-EOF
			// error returned with the last byte of a chunk.
			dst := buf
			if entry.Size >= 0 {
				dst = buf[:min(int64(len(buf)), entry.Size)]
			}
			if len(dst) > 0 {
				bytesRead, err = entry.ReaderForWrite.Read(dst)
			}
			if err != nil && err != io.EOF {
				return n, err
			}
			i.entries[0].Offset += int64(bytesRead)
			if entry.Size >= 0 {
				i.entries[0].Size -= int64(bytesRead)
				// An unknown-size entry elsewhere can disable the backend's
				// total length check. Enforce this entry's size here.
				if err == io.EOF && i.entries[0].Size != 0 {
					return n, moerr.NewSizeNotMatchNoCtx("")
				}
			}
			if err == io.EOF || i.entries[0].Size == 0 {
				i.entries = i.entries[1:]
				err = nil // Only this entry ended.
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
			i.entries[0].Data = entry.Data[bytesRead:]
			i.entries[0].Offset += int64(bytesRead)
			i.entries[0].Size -= int64(bytesRead)
			if i.entries[0].Size == 0 {
				i.entries = i.entries[1:]
			}
		}

		buf = buf[bytesRead:]
		i.offset += int64(bytesRead)
		n += int(bytesRead)

	}
}
