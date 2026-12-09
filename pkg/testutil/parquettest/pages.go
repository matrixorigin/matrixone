// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package parquettest contains assertions for Parquet output fixtures.
package parquettest

import (
	"bytes"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/require"
)

// Keep the statistics field optional so presence is distinguishable from a
// present, zero-valued statistics struct.
type dataPageHeader struct {
	Statistics *format.Statistics `thrift:"5,optional"`
}

type dataPageHeaderV2 struct {
	// Decode this known bool directly. Older Thrift decoders can lose
	// alignment when skipping a bool coalesced into the field header.
	IsCompressed *bool              `thrift:"7,optional"`
	Statistics   *format.Statistics `thrift:"8,optional"`
}

type pageHeader struct {
	Type                 format.PageType              `thrift:"1,required"`
	CompressedPageSize   int32                        `thrift:"3,required"`
	DataPageHeader       *dataPageHeader              `thrift:"5,optional"`
	DictionaryPageHeader *format.DictionaryPageHeader `thrift:"7,optional"`
	DataPageHeaderV2     *dataPageHeaderV2            `thrift:"8,optional"`
}

// RequireNoDataPageStatistics checks each data page in the serialized file.
// The footer of file provides the chunk boundaries in data.
func RequireNoDataPageStatistics(t *testing.T, data []byte, file *parquet.File) {
	t.Helper()
	require.NotEmpty(t, file.Metadata().RowGroups)
	for _, group := range file.Metadata().RowGroups {
		require.NotEmpty(t, group.Columns)
		for _, column := range group.Columns {
			meta := column.MetaData
			offset := meta.DataPageOffset
			if meta.DictionaryPageOffset > 0 && meta.DictionaryPageOffset < offset {
				offset = meta.DictionaryPageOffset
			}
			require.Greater(t, offset, int64(0))
			require.Less(t, offset, int64(len(data)))
			require.Positive(t, meta.TotalCompressedSize)
			require.LessOrEqual(t, meta.TotalCompressedSize, int64(len(data))-offset)
			end := offset + meta.TotalCompressedSize
			pages := 0
			for offset < end {
				input := bytes.NewReader(data[offset:end])
				var header pageHeader
				require.NoError(t, thrift.NewDecoder((&thrift.CompactProtocol{}).NewReader(input)).Decode(&header),
					"column %v page at %d", meta.PathInSchema, offset)
				headerSize := end - offset - int64(input.Len())
				require.Positive(t, headerSize)
				require.GreaterOrEqual(t, header.CompressedPageSize, int32(0))
				offset += headerSize + int64(header.CompressedPageSize)
				require.LessOrEqual(t, offset, end)
				switch header.Type {
				case format.DataPage:
					pages++
					require.NotNil(t, header.DataPageHeader)
					require.Nil(t, header.DataPageHeader.Statistics, "column %v V1 page %d", meta.PathInSchema, pages)
				case format.DataPageV2:
					pages++
					require.NotNil(t, header.DataPageHeaderV2)
					require.Nil(t, header.DataPageHeaderV2.Statistics, "column %v V2 page %d", meta.PathInSchema, pages)
				case format.DictionaryPage:
					require.NotNil(t, header.DictionaryPageHeader)
				case format.IndexPage:
				default:
					t.Fatalf("unexpected page type %d for column %v", header.Type, meta.PathInSchema)
				}
			}
			require.Positive(t, pages)
		}
	}
}
