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

package logtail

import (
	"context"
	"math"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/common"
)

// ExportLegacyTableInfo coalesces the table pages of an offline .acct copy.
// Keep the special blocks verbatim at their original positions. Rebuilding
// from maps here would discard row order and could collapse distinct rows.
func ExportLegacyTableInfo(ctx context.Context, src, dst fileservice.FileService, name string) error {
	reader, err := ioutil.NewFileReaderNoCache(src, name)
	if err != nil {
		return err
	}
	mp := common.DebugAllocator
	header, err := reader.LoadFileHeader(ctx, mp)
	if err != nil {
		return err
	}
	if header.SchemaVersion() != 0 {
		return moerr.NewInvalidInputf(ctx, "unsupported account metadata version %d", header.SchemaVersion())
	}
	blocks, err := reader.LoadAllBlocks(ctx, mp)
	if err != nil {
		return err
	}
	if len(blocks) == 0 {
		return moerr.NewInvalidInputf(ctx, "missing account table block")
	}
	tables := batch.NewWithSchema(false, tableInfoSchemaAttr, tableInfoSchemaTypes)
	defer tables.Clean(mp)
	out := []*batch.Batch{tables}
	var size uint64
	for i, block := range blocks {
		schema := tableInfoSchemaTypes
		if i == int(AObjectDelIdx) {
			schema = aObjectDelSchemaTypes
		}
		if int(block.GetColumnCount()) != len(schema) {
			return moerr.NewInvalidInputf(ctx, "invalid account metadata column count in block %d", i)
		}
		cols := make([]uint16, len(schema))
		for j, typ := range schema {
			cols[j] = uint16(j)
			col := block.ColumnMeta(uint16(j))
			if col.DataType() != uint8(typ.Oid) {
				return moerr.NewInvalidInputf(ctx, "invalid account metadata type in block %d column %d", i, j)
			}
			size += uint64(col.Location().OriginSize())
		}
		if size > math.MaxUint32 {
			return moerr.NewInvalidInputf(ctx, "account metadata exceeds legacy object size limit")
		}
		b, release, err := reader.LoadColumns(ctx, cols, nil, block.GetID(), mp)
		if err != nil {
			return err
		}
		for j, v := range b.Vecs {
			if v.GetType().Oid != schema[j].Oid || v.Length() != int(block.GetRows()) {
				release()
				return moerr.NewInvalidInputf(ctx, "invalid account metadata vector in block %d column %d", i, j)
			}
		}
		if i > int(TableInfoTypeIdx) && i <= int(IscpTidIdx) {
			defer release()
			out = append(out, b)
			continue
		}
		_, err = tables.AppendWithCopy(ctx, mp, b)
		release()
		if err != nil {
			return err
		}
	}
	writer, err := objectio.NewObjectWriterSpecial(objectio.WriterGC, name, dst)
	if err != nil {
		return err
	}
	for _, b := range out {
		if _, err = writer.WriteWithoutSeqnum(b); err != nil {
			return err
		}
	}
	_, err = writer.WriteEnd(ctx)
	return err
}
