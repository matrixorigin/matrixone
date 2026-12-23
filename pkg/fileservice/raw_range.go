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
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
)

// A range cached by another read may predate a completed peer delete.
// Validate the bytes of plain buffered ranges before handing them out.
// Decoded object reads have their own immutable object lifetime.
func (i *IOVector) plainRanges() bool {
	if !i.Policy.Any(SkipFullFilePreloads) || i.Policy.Any(ColumnPrefetch, IndexFileObject) || i.Policy&SkipDiskCache == SkipDiskCache || len(i.Caches) != 0 || len(i.Entries) == 0 {
		return false
	}
	for j := range i.Entries {
		e := &i.Entries[j]
		if e.ToCacheData.Decode != nil || e.hasStreamDestination() {
			return false
		}
	}
	return true
}

// Prefetch can assemble a range from several cache files, even ones
// published before this instance started. Check all disk hits against
// one open file so a second rename cannot change the validation source.
func (d *diskObjectStorage) checkRawRanges(ctx context.Context, v *IOVector, file string, cache *DiskCache) error {
	var source *os.File
	for i := range v.Entries {
		e := &v.Entries[i]
		if (e.fromCache != cache && !e.reusedRange) || len(e.Data) == 0 {
			continue
		}
		if source == nil {
			var err error
			source, err = os.Open(filepath.Join(d.path, file))
			if os.IsNotExist(err) {
				return moerr.NewFileNotFoundNoCtx(file)
			}
			if err != nil {
				return err
			}
			defer source.Close()
		}
		if err := compareRange(ctx, source, e, file); err != nil {
			return err
		}
	}
	return nil
}

func compareRange(ctx context.Context, source *os.File, e *IOEntry, file string) error {
	// A partial hit can retain a caller's larger destination. Only the
	// requested bytes belong to this read, even when the file continues.
	data := e.Data
	if e.Size >= 0 && e.Size < int64(len(data)) {
		data = data[:e.Size]
	}
	var scratch [8192]byte
	for pos := 0; pos < len(data); {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(len(scratch), len(data)-pos)
		if _, err := source.ReadAt(scratch[:n], e.Offset+int64(pos)); err != nil {
			if err == io.EOF {
				return moerr.NewUnexpectedEOFNoCtx(file)
			}
			return err
		}
		piece := data[pos : pos+n]
		if !bytes.Equal(piece, scratch[:n]) {
			copy(piece, scratch[:n])
			e.fromCache = nil
		}
		pos += n
	}
	return nil
}
