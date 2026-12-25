// Copyright 2026 Matrix Origin
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package blockio

import (
	"context"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/bitmap"
	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/fileservice"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
)

func blockDataReadExactFilter(ctx context.Context, info *objectio.BlockInfo, ds engine.DataSource,
	columns []uint16, typs []types.Type, storageRows *bitmap.Bitmap, policy fileservice.Policy,
	output *batch.Batch, mp *mpool.MPool, fs fileservice.FileService,
	filter *engine.ReaderFilterRequest, preFilterRows *int) error {
	if ds == nil {
		return moerr.NewInvalidInputNoCtx("nil source for exact residual read")
	}
	if err := validateLateMaterializationOutput(columns, typs, output); err != nil {
		return err
	}
	rows := storageRows
	var liveRows bitmap.Bitmap
	defer liveRows.Free()
	if rows == nil {
		tombstones, err := ds.GetTombstones(ctx, &info.BlockID)
		if err != nil {
			tombstones.Release()
			return err
		}
		defer tombstones.Release()
		// nil means that no storage selection was supplied to exact
		// materialization; every row tombstoned is an empty selection.
		if rows, err = buildTopInputRows(int(info.MetaLocation().Rows()), tombstones, &liveRows, mp); err != nil {
			return err
		}
	}
	return readExactRows(ctx, info, columns, typs, rows, policy, output, mp, fs, filter, preFilterRows)
}

// exactWholeBlocks reports whether filter's exact program reads the blocks
// whose rows are all live and asked for. A read that publishes selections
// leaves strings to the ordinary read, which borrows them from the cache or
// copies a block's strings whole. The exact read copies only the kept ones,
// so their storage could grow again, old and new at once, where that does not.
func exactWholeBlocks(filter *engine.ReaderFilterRequest, typs []types.Type) bool {
	return filter.Exact != nil && filter.ExactWholeBlocks &&
		!(filter.PublishSelection && slices.ContainsFunc(typs, types.Type.IsVarlen))
}

// readExactRows runs the exact filter on the given rows of a block, or on all
// of them when rows is nil.
func readExactRows(ctx context.Context, info *objectio.BlockInfo,
	columns []uint16, typs []types.Type, rows *bitmap.Bitmap, policy fileservice.Policy,
	output *batch.Batch, mp *mpool.MPool, fs fileservice.FileService,
	filter *engine.ReaderFilterRequest, preFilterRows *int) error {
	out := exactScanOutput(filter, len(columns), len(output.Vecs))
	if filter.ExactWholeBlocks && !out.Publish {
		// The ordinary read of such a block decodes the fixed-width columns
		// whole before it filters. Give them that room from the first block:
		// growing them later would need the old and the new storage at once,
		// which a budget that fits the ordinary read may not have.
		for i, vec := range output.Vecs[:len(columns)] {
			if !out.Skip[i] && !vec.IsReadOnly() && vec.GetType().IsFixedLen() {
				if err := vec.PreExtend(int(info.MetaLocation().Rows()), vec.MPool()); err != nil {
					return err
				}
			}
		}
	}
	stats, err := ioutil.LoadColumnsDataByExactFilter(ctx, columns, typs, fs, info.MetaLocation(), output.Vecs[:len(columns)], rows, filter.Exact, out, mp, policy)
	if stats.Applied && filter.Observe != nil {
		filter.Observe(stats)
	}
	if preFilterRows != nil {
		*preFilterRows = stats.InputRows
	}
	if err != nil {
		return err
	}
	if stats.Published {
		// The columns keep the block's physical rows: the kept rows are every
		// row, or a dense selection the batch carries as its own.
		output.SetRowCount(stats.OutputRows)
		if stats.Selection != nil {
			physical := int(stats.Selection.Len())
			output.SetRowCount(physical)
			res := engine.ReaderFilterResult{Mask: stats.Selection}
			if err = publishBatchSelection(output, nil, res, physical, filter, mp); err != nil {
				return err
			}
		}
		return checkExactOutput(output, len(columns), output.PhysicalRowCount(), out)
	}
	output.SetRowCount(stats.OutputRows)
	if !stats.Applied && !output.IsEmpty() {
		result, filterErr := filter.Apply(output, nil)
		if filterErr != nil {
			return filterErr
		}
		// Eager callbacks do not return a row mapping. They still cannot
		// expand the input or claim All after changing its row count.
		if output.RowCount() > stats.InputRows || (result.All && output.RowCount() != stats.InputRows) {
			return moerr.NewInvalidInputNoCtx("invalid exact-read generic fallback row count")
		}
	}
	if !stats.Applied {
		out = nil
	}
	return checkExactOutput(output, len(columns), output.RowCount(), out)
}

// exactScanOutput tells the exact scan what the request reads: columns it
// marks unused are skipped, and a consumer that reads selected batches
// (PublishSelection) gets a dense result with its physical rows, borrowing
// the columns the request lends.
func exactScanOutput(filter *engine.ReaderFilterRequest, columns, width int) *objectio.ExactScanOutput {
	out := filter.ExactScanOutput(columns)
	for i := range out.Skip {
		out.Skip[i] = filter.ColumnUse(i, width) == engine.ReaderColumnUnused
	}
	out.Publish = filter.PublishSelection && filter.OutputAllocation != nil
	out.Pins, out.Borrow = nil, nil
	if out.Publish {
		out.Pins, out.Borrow = filter.Pins(), filter.ExactBorrowColumns(columns, width)
	}
	return out
}

// checkExactOutput checks that every column the exact read materialized has
// rows rows; a column out skipped is empty.
func checkExactOutput(output *batch.Batch, columns, rows int, out *objectio.ExactScanOutput) error {
	for i := 0; i < columns; i++ {
		length := output.Vecs[i].Length()
		if out != nil && i < len(out.Skip) && out.Skip[i] && length == 0 {
			continue
		}
		if length != rows {
			return moerr.NewInvalidInputNoCtx("exact read left inconsistent output rows")
		}
	}
	return nil
}
