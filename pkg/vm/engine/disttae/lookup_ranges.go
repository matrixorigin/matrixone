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

package disttae

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/pb/plan"
	"github.com/matrixorigin/matrixone/pkg/vm/engine"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/readutil"
)

// LookupWidths counts decoded bytes per row in the ordinary and filtered scans.
type LookupWidths struct {
	Full, Filtered uint64
}

// BlockBudget charges a full block for each candidate, including repeated reads.
func (w LookupWidths) BlockBudget(rows uint64) int {
	if w.Filtered == 0 {
		return 0
	}
	return int(min(512, rows*w.Full/(8*objectio.BlockMaxRows*w.Filtered)))
}

// TryLookupRanges returns nil before opening a reader if the ordinary
// full build should be used. Restrict this shortcut to immutable local
// snapshots. In particular, a single memory marker can cover many rows.
func TryLookupRanges(ctx context.Context, rel engine.Relation, filters []*plan.Expr, widths LookupWidths, scanned int) (engine.RelData, error) {
	delegate, ok := rel.(*txnTableDelegate)
	if !ok || delegate.combined.is || delegate.shard.is {
		return nil, nil
	}
	tbl := delegate.origin
	if tbl.db.op.IsSnapOp() || !tbl.getTxn().ReadOnly() {
		return nil, nil
	}
	part, err := tbl.getPartitionState(ctx)
	if err != nil {
		return nil, err
	}
	ts := tbl.db.op.SnapshotTS()
	left := lookupBudget(part, types.TimestampToTS(ts), widths) - scanned
	if left <= 0 {
		return nil, nil
	}
	fs := tbl.getTxn().engine.fs
	fast, load, obj, block, seek, ok, hint := readutil.CompileFilterExprs(filters, tbl.GetTableDef(ctx), fs)
	if !ok || block == nil {
		return nil, nil
	}
	blocks := objectio.PreAllocBlockInfoSlice(min(left+1, 64))
	blocks.AppendBlockInfo(&objectio.EmptyBlockInfo)
	err = readutil.FilterTxnObjects(ctx, engine.RangesParam{BlockFilters: filters}, ts, fast, load, obj,
		limitLookupBlocks(block, left), seek, part, nil, nil, &blocks, nil, fs, hint)
	if err == errLookupBudget {
		return nil, context.Cause(ctx)
	}
	if err != nil {
		return nil, err
	}
	data := readutil.NewBlockListRelationData(0, readutil.WithPartitionState(part))
	data.SetBlockList(blocks)
	return data, nil
}

var errLookupBudget = moerr.NewInternalErrorNoCtx("lookup block budget exhausted")

// Stop as soon as another block would exceed the budget. No partial
// range list is used, even when all earlier blocks matched.
func limitLookupBlocks(filter readutil.BlockFilterOp, left int) readutil.BlockFilterOp {
	return func(i int, meta objectio.BlockObject, bf objectio.BloomFilter) (bool, bool, error) {
		stop, match, err := filter(i, meta, bf)
		if err == nil && !stop && match {
			if left == 0 {
				return false, false, errLookupBudget
			}
			left--
		}
		return stop, match, err
	}
}

// All speculative reads together decode at most one eighth of the bytes
// the ordinary build reads. Only visible persisted rows fund this budget.
func lookupBudget(part *logtailreplay.PartitionState, ts types.TS, widths LookupWidths) int {
	if part == nil || part.ApproxInMemRows() != 0 || part.ApproxInMemTombstones() != 0 ||
		part.ApproxTombstoneObjectsNum() != 0 || part.ApproxDataObjectsNum() > 128 {
		return 0
	}
	iter, err := part.NewObjectsIter(ts, true, false)
	if err != nil {
		return 0
	}
	defer iter.Close()
	var rows, blocks uint64
	for iter.Next() {
		obj := iter.Entry()
		blocks += uint64(obj.BlkCnt())
		if !obj.GetAppendable() {
			rows += uint64(obj.Rows())
		}
	}
	if blocks > 16384 || rows < 32*objectio.BlockMaxRows {
		return 0
	}
	return widths.BlockBudget(rows)
}
