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
	"bytes"
	"io"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/bloom"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
)

const (
	hiveMinIndexedGroupBytes     = 256 << 10
	hiveSmallObjectPrefetchBytes = 8 << 20
	hiveMaxPageIndexBytes        = 64 << 10
	hiveMaxIndexPages            = 4096
)

type hiveParquetDataReader struct{ io.ReaderAt }

var errHiveOptionalIndex = moerr.NewInternalError(moerr.NoReportContext(), "unusable optional parquet index")

// Index sections are optional hints. Constrain both file ranges and Thrift's
// collection/field sizes before allowing allocations based on producer values.
type compactIndexReader = thrift.Reader

type hiveIndexReader struct {
	compactIndexReader
	data   *bytes.Reader
	fields int
}

// Apache's compact protocol writes boolean collection elements as 1/2.
// parquet-go v0.25 also writes 0 for false. Reading 2 as true would mark
// ordinary Spark pages NULL, invalidating otherwise valid page statistics.
func (r *hiveIndexReader) ReadBool() (bool, error) {
	v, err := r.data.ReadByte()
	if err != nil || v > 2 {
		return false, errHiveOptionalIndex
	}
	return v == 1, nil
}

func (r *hiveIndexReader) ReadList() (thrift.List, error) {
	l, err := r.compactIndexReader.ReadList()
	if err != nil || l.Size < 0 || int(l.Size) > min(r.data.Len(), hiveMaxIndexPages) {
		return thrift.List{}, errHiveOptionalIndex
	}
	return l, nil
}
func (r *hiveIndexReader) ReadSet() (thrift.Set, error) { return thrift.Set{}, errHiveOptionalIndex }
func (r *hiveIndexReader) ReadMap() (thrift.Map, error) { return thrift.Map{}, errHiveOptionalIndex }
func (r *hiveIndexReader) ReadLength() (int, error) {
	n, err := r.compactIndexReader.ReadLength()
	if err != nil || n < 0 || n > r.data.Len() {
		return 0, errHiveOptionalIndex
	}
	return n, nil
}
func (r *hiveIndexReader) ReadBytes() ([]byte, error) {
	n, err := r.ReadLength()
	if err != nil {
		return nil, err
	}
	data := make([]byte, n)
	_, err = io.ReadFull(r.data, data)
	return data, err
}
func (r *hiveIndexReader) ReadField() (thrift.Field, error) {
	r.fields++
	if r.fields > hiveMaxIndexPages*5 {
		return thrift.Field{}, errHiveOptionalIndex
	}
	return r.compactIndexReader.ReadField()
}

func decodeHiveIndex(data []byte, out any) (int, bool) {
	src := bytes.NewReader(data)
	protocol := thrift.CompactProtocol{}
	r := &hiveIndexReader{compactIndexReader: protocol.NewReader(src), data: src}
	d := thrift.NewDecoder(r)
	d.SetStrict(true)
	err := d.Decode(out)
	return len(data) - src.Len(), err == nil
}
func hiveIndexBytes(f *parquet.File, off int64, n int32) ([]byte, bool) {
	if off < 4 || n <= 0 || n > hiveMaxPageIndexBytes || off > f.Size()-8-int64(n) {
		return nil, false
	}
	data := make([]byte, n)
	got, err := f.ReadAt(data, off)
	return data, err == nil && got == len(data)
}

// Read only a bounded compact header and the one split block selected by the
// physical PLAIN value's hash. The bitset starts just after the decoded header.
func (b hiveParquetBound) bloomExcludes(f *parquet.File, group *format.RowGroup) bool {
	if b.op != PartOpEq || group.NumRows <= 0 || b.index >= len(group.Columns) {
		return false
	}
	switch b.typ.Kind() {
	case parquet.Int32, parquet.Int64:
	default:
		return false // SQL floating equality also equates +0 and -0.
	}
	chunk := &group.Columns[b.index]
	md := &chunk.MetaData
	if chunk.FilePath != "" || len(md.PathInSchema) != 1 || md.PathInSchema[0] != b.name || md.Type != format.Type(b.typ.Kind()) || md.NumValues != group.NumRows {
		return false
	}
	offset := md.BloomFilterOffset
	if offset < 4 || offset >= f.Size()-8 {
		return false
	}
	remaining := f.Size() - 8 - offset
	if md.BloomFilterLength != nil {
		n := int64(*md.BloomFilterLength)
		if n <= 0 || n > remaining {
			return false
		}
		remaining = n
	}
	raw, ok := hiveIndexBytes(f, offset, int32(min(remaining, 128)))
	if !ok {
		return false
	}
	var header format.BloomFilterHeader
	n, ok := decodeHiveIndex(raw, &header)
	if !ok || header.Hash.XxHash == nil || header.Algorithm.Block == nil || header.Compression.Uncompressed == nil ||
		header.NumBytes < 32 || header.NumBytes%32 != 0 || int64(header.NumBytes) > remaining-int64(n) {
		return false
	}
	if md.BloomFilterLength != nil && int64(header.NumBytes)+int64(n) != remaining {
		return false
	}
	bitset := io.NewSectionReader(f, offset+int64(n), int64(header.NumBytes))
	hash := bloom.XXH64{}.Sum64(b.value.Bytes())
	found, err := bloom.CheckSplitBlock(bitset, int64(header.NumBytes), hash)
	return err == nil && !found
}

// Return the last row potentially matching this single column (exclusive).
// A zero boundary proves every page disjoint. Every other projected column
// reads the same row prefix, regardless of its own page boundaries.
func (b hiveParquetBound) pagePrefix(f *parquet.File, g *format.RowGroup) (int64, bool) {
	if g.NumRows <= 0 || b.index >= len(g.Columns) {
		return 0, false
	}
	chunk := &g.Columns[b.index]
	md := &chunk.MetaData
	if chunk.FilePath != "" || len(md.PathInSchema) != 1 || md.PathInSchema[0] != b.name || md.Type != format.Type(b.typ.Kind()) || md.NumValues != g.NumRows {
		return 0, false
	}
	data, ok := hiveIndexBytes(f, chunk.ColumnIndexOffset, chunk.ColumnIndexLength)
	if !ok {
		return 0, false
	}
	var ci format.ColumnIndex
	n, ok := decodeHiveIndex(data, &ci)
	pages := len(ci.NullPages)
	if !ok || n != len(data) || pages < 2 || pages > hiveMaxIndexPages || len(ci.MinValues) != pages || len(ci.MaxValues) != pages {
		return 0, false
	}
	if !validHivePageNullCounts(&ci, g.NumRows, &md.Statistics) {
		return 0, false
	}
	if ci.BoundaryOrder != format.Ascending && ci.BoundaryOrder != format.Descending {
		return 0, false
	}
	last := -1
	for i := 0; i < pages; i++ {
		if ci.NullPages[i] {
			if len(ci.MinValues[i]) != 0 || len(ci.MaxValues[i]) != 0 {
				return 0, false
			}
			continue
		}
		if !b.rangeExcludes(ci.MinValues[i], ci.MaxValues[i]) {
			last = i
		}
	}
	if last < 0 {
		return 0, true
	}
	if last == pages-1 {
		return 0, false
	}
	data, ok = hiveIndexBytes(f, chunk.OffsetIndexOffset, chunk.OffsetIndexLength)
	if !ok {
		return 0, false
	}
	var oi format.OffsetIndex
	n, ok = decodeHiveIndex(data, &oi)
	if !ok || n != len(data) || len(oi.PageLocations) != pages {
		return 0, false
	}
	chunkStart := md.DataPageOffset
	if md.DictionaryPageOffset != 0 {
		if md.DictionaryPageOffset < 4 || md.DictionaryPageOffset >= md.DataPageOffset {
			return 0, false
		}
		chunkStart = md.DictionaryPageOffset
	}
	if chunkStart < 4 || md.TotalCompressedSize <= 0 || chunkStart > f.Size()-8-md.TotalCompressedSize {
		return 0, false
	}
	chunkEnd := chunkStart + md.TotalCompressedSize
	var prevRow int64 = -1
	var prevEnd int64 = md.DataPageOffset
	for i, loc := range oi.PageLocations {
		if loc.FirstRowIndex <= prevRow || loc.FirstRowIndex >= g.NumRows || i == 0 && (loc.FirstRowIndex != 0 || loc.Offset != md.DataPageOffset) ||
			loc.Offset < prevEnd || loc.CompressedPageSize <= 0 || loc.Offset > chunkEnd-int64(loc.CompressedPageSize) {
			return 0, false
		}
		if len(ci.NullCounts) != 0 {
			endRow := g.NumRows
			if i+1 < len(oi.PageLocations) {
				endRow = oi.PageLocations[i+1].FirstRowIndex
			}
			if endRow <= loc.FirstRowIndex || endRow > g.NumRows {
				return 0, false
			}
			rows := endRow - loc.FirstRowIndex
			nulls := ci.NullCounts[i]
			if nulls > rows || ci.NullPages[i] != (nulls == rows) {
				return 0, false
			}
		}
		prevRow, prevEnd = loc.FirstRowIndex, loc.Offset+int64(loc.CompressedPageSize)
	}
	return oi.PageLocations[last+1].FirstRowIndex, true
}

// NULL counts are optional. When present, they must agree with the page flags
// and the nonzero group count (zero also represents an absent footer count).
func validHivePageNullCounts(ci *format.ColumnIndex, rows int64, stats *format.Statistics) bool {
	var nonNullPages int64
	for _, allNull := range ci.NullPages {
		if !allNull {
			nonNullPages++
		}
	}
	// Every page marked as containing values must account for at least
	// one non-NULL row. Every all-NULL page contributes at least one NULL.
	nullPages := int64(len(ci.NullPages)) - nonNullPages
	maxNulls := rows - nonNullPages
	if maxNulls < nullPages || stats.NullCount < 0 || stats.NullCount > maxNulls ||
		stats.NullCount > 0 && stats.NullCount < nullPages {
		return false
	}
	if nonNullPages == 0 && (stats.NullCount > 0 && stats.NullCount != rows ||
		len(stats.MinValue) > 0 || len(stats.MaxValue) > 0 || len(stats.Min) > 0 || len(stats.Max) > 0) {
		return false
	}
	if len(ci.NullCounts) == 0 {
		return true
	}
	if len(ci.NullCounts) != len(ci.NullPages) {
		return false
	}
	var total int64
	for i, n := range ci.NullCounts {
		if n < 0 || n > maxNulls-total || ci.NullPages[i] && n == 0 {
			return false
		}
		total += n
	}
	return (nonNullPages != 0 || total == rows) && (stats.NullCount == 0 || stats.NullCount == total)
}

// Limit pages by row count, not page number. The data reader can therefore
// keep its ordinary EOF validation and vectorized scalar mapping.
type hivePrefixPages struct {
	parquet.Pages
	limit, remaining int64
}

func (p *hivePrefixPages) ReadPage() (parquet.Page, error) {
	if p.remaining == 0 {
		return nil, io.EOF
	}
	page, err := p.Pages.ReadPage()
	if err != nil {
		return nil, err
	}
	if page.NumRows() > p.remaining {
		prefix := page.Slice(0, p.remaining)
		parquet.Release(page)
		page = prefix
	}
	p.remaining -= page.NumRows()
	return page, nil
}
func (p *hivePrefixPages) SeekToRow(i int64) error {
	if i < 0 || i > p.limit {
		return parquet.ErrSeekOutOfRange
	}
	if err := p.Pages.SeekToRow(i); err != nil {
		return err
	}
	p.remaining = p.limit - i
	return nil
}
