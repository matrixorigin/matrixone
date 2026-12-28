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

package disttae

import (
	"context"

	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
)

// NonNullRowBounds counts rows in sealed objects at the current read.
// It is a costing hint only. Count an unsealed row against the upper
// bound but never toward the lower bound. An update can remove rows
// without changing the table size, so decline in the presence of deletes.
// Spend at most one cached header per object, with no I/O on a miss.
func (txn *Transaction) NonNullRowBounds(ctx context.Context, db, table uint64, seq uint32, typ types.Type) (nonNull, total uint64, snapshot types.TS) {
	if txn == nil || txn.engine == nil || txn.op == nil || txn.op.IsSnapOp() ||
		!txn.Readonly() || txn.haveDDL.Load() || seq >= objectio.SEQNUM_UPPER {
		return 0, 0, types.TS{}
	}
	read, ok := client.TryCatalogReadStamp(txn.op)
	if !ok || read.Workspace != txn || read.Snapshot.IsEmpty() {
		return 0, 0, types.TS{}
	}
	push := txn.engine.PushClient()
	state, sub, ok := push.planningInputSnapshot(db, table, read)
	if !ok || state.ApproxInMemTombstones() != 0 || state.ApproxTombstoneObjectsNum() != 0 {
		return 0, 0, types.TS{}
	}
	snapshot = types.TimestampToTS(read.Snapshot)
	iter, err := state.NewObjectsIter(snapshot, false, false)
	if err != nil {
		return 0, 0, types.TS{}
	}
	defer iter.Close()
	total = uint64(state.ApproxInMemRows())
	// Charge even invisible entries. The visible-only iterator skips
	// obsolete versions internally and would leave that walk unbounded.
	budget := 256
	for iter.Next() {
		if !spendIndexInputWork(ctx, &budget, 1) {
			return 0, 0, types.TS{}
		}
		obj := iter.Entry()
		if !obj.Visible(snapshot) {
			continue
		}
		total += uint64(obj.Rows())
		if obj.GetAppendable() {
			continue
		}
		meta, ok := objectio.TryCachedColumnMeta(ctx, obj.Location(), uint16(seq), int(obj.BlkCnt()))
		if !ok || meta.BlockCount() != obj.BlkCnt() {
			return 0, 0, types.TS{}
		}
		header, ok := meta.Object()
		if !ok || header.Rows != obj.Rows() || !objectio.ZoneMap(header.ZoneMap[:]).HasType(typ) {
			return 0, 0, types.TS{}
		}
		nulls, ok := meta.ObjectNullCount()
		if !ok || nulls > header.Rows {
			return 0, 0, types.TS{}
		}
		nonNull += uint64(header.Rows - nulls)
	}
	current, ok := client.TryCatalogReadStamp(txn.op)
	latest, entry, valid := push.planningInputSnapshot(db, table, read)
	if !ok || !read.MatchesRead(current, client.CatalogSnapshotSemantic) || !valid ||
		latest != state || entry != sub || !txn.Readonly() || txn.haveDDL.Load() || context.Cause(ctx) != nil {
		return 0, 0, types.TS{}
	}
	return nonNull, total, snapshot
}
