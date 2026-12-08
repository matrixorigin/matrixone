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
	"fmt"
	"io"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func TestHiveParquetOptionalIndexes(t *testing.T) {
	type record struct {
		Amount  int64  `parquet:"amount"`
		Payload string `parquet:"payload"`
	}
	var data bytes.Buffer
	w := parquet.NewGenericWriter[record](&data, parquet.PageBufferSize(1024), parquet.DataPageStatistics(true),
		parquet.BloomFilters(parquet.SplitBlockFilter(12, "amount")))
	for i := 0; i < 4096; i += 48 {
		rows := make([]record, min(48, 4096-i))
		for j := range rows {
			rows[j] = record{int64(i+j) * 4, fmt.Sprintf("%0100d", i+j)}
		}
		_, err := w.Write(rows)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	f, err := parquet.OpenFile(bytes.NewReader(data.Bytes()), int64(data.Len()), parquet.SkipBloomFilters(true), parquet.SkipPageIndex(true))
	require.NoError(t, err)
	group := &f.Metadata().RowGroups[0]
	b := hiveParquetBound{hiveParquetComparison: hiveParquetComparison{name: "amount", hiveType: "bigint", op: PartOpEq}, typ: parquet.Int64Type}
	for i := int64(0); i < 4096; i += 21 {
		b.value = parquet.Int64Value(i * 4)
		require.False(t, b.bloomExcludes(f, group), "present value %d", i*4)
	}
	missed := false
	for i := int64(1); i < 100; i += 4 {
		b.value = parquet.Int64Value(i)
		missed = missed || b.bloomExcludes(f, group)
	}
	require.True(t, missed)
	length := int32(1)
	md := &group.Columns[0].MetaData
	oldLength := md.BloomFilterLength
	md.BloomFilterLength = &length
	require.False(t, b.bloomExcludes(f, group))
	md.BloomFilterLength = oldLength
	b.op = PartOpLt
	b.value = parquet.Int64Value(500)
	end, ok := b.pagePrefix(f, group)
	require.True(t, ok)
	require.GreaterOrEqual(t, end, int64(125))
	require.Less(t, end, int64(2048))
	p := &hivePrefixPages{Pages: f.RowGroups()[0].ColumnChunks()[1].Pages(), limit: end, remaining: end}
	counted := int64(0)
	for {
		page, err := p.ReadPage()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		counted += page.NumRows()
	}
	require.Equal(t, end, counted)
	require.NoError(t, p.SeekToRow(end-2))
	pg, err := p.ReadPage()
	require.NoError(t, err)
	require.Equal(t, int64(2), pg.NumRows())
	require.NoError(t, p.Close())
	oldOffset := group.Columns[0].OffsetIndexOffset
	group.Columns[0].OffsetIndexOffset = f.Size() + 1
	_, ok = b.pagePrefix(f, group)
	require.False(t, ok)
	group.Columns[0].OffsetIndexOffset = oldOffset
	old := group.Columns[0].ColumnIndexLength
	group.Columns[0].ColumnIndexLength = hiveMaxPageIndexBytes + 1
	_, ok = b.pagePrefix(f, group)
	require.False(t, ok)
	group.Columns[0].ColumnIndexLength = old
	_, ok = decodeHiveIndex([]byte{0xff}, &format.ColumnIndex{})
	require.False(t, ok)
	// An honest null-only page has no min/max payload, and a malformed
	// optional index must never expose unbounded collection allocations.
	ci := format.ColumnIndex{NullPages: make([]bool, hiveMaxIndexPages+1)}
	large, err := thrift.Marshal(&thrift.CompactProtocol{}, &ci)
	require.NoError(t, err)
	_, ok = decodeHiveIndex(large, &format.ColumnIndex{})
	require.False(t, ok)
}

func TestHiveCompactIndexBooleanEncodings(t *testing.T) {
	r := &hiveIndexReader{data: bytes.NewReader([]byte{0, 1, 2, 3})}
	for _, want := range []bool{false, true, false} {
		got, err := r.ReadBool()
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err := r.ReadBool()
	require.Error(t, err)
}
