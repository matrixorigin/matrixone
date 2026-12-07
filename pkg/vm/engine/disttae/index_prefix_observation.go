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
	"bytes"
	"context"
	"slices"
	"strings"

	"github.com/matrixorigin/matrixone/pkg/catalog"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/txn/client"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
)

const (
	maxCachedIndexPrefixes     = 32
	maxCachedIndexPrefixObjs   = 128
	maxCachedIndexPrefixWork   = 512
	indexPrefixZoneMapBoundLen = 30
)

// CachedIndexPrefixExceeds proves overflow from already cached metadata. False
// is inconclusive. The caller must supply the serialized prefixes of the actual
// plain secondary-index probe for this transaction, without further filters.
func (tbl *txnTableDelegate) CachedIndexPrefixExceeds(ctx context.Context, prefixes *vector.Vector, limit int) bool {
	if ctx == nil || context.Cause(ctx) != nil || limit < 0 || tbl == nil || tbl.origin == nil || tbl.origin.db == nil {
		return false
	}
	op := tbl.origin.db.op
	read, ok := client.TryCatalogReadStamp(op)
	if !ok {
		return false
	}
	t, txn, ok := tbl.planningRead(ctx, read)
	if !ok {
		return false
	}
	seqnum, keyType, ok := cachedIndexPrefixKey(t)
	if !ok {
		return false
	}
	var scratch [maxCachedIndexPrefixes][]byte
	keys := cachedIndexPrefixes(prefixes, &scratch)
	if len(keys) == 0 {
		return false
	}
	push := txn.engine.PushClient()
	if push == nil || push.subscriber == nil {
		return false
	}
	subscriber := push.subscriber
	source := subscriber.tryClient()
	if source == nil {
		return false
	}
	state, sub, ok := push.planningInputSnapshot(t.db.databaseId, t.tableId, read)
	// Appends cannot subtract from the sealed, visible rows counted below.
	// Deletes can, so retain both the in-memory and persisted tombstone guards.
	if !ok || state.ApproxInMemTombstones() != 0 ||
		state.ApproxTombstoneObjectsNum() != 0 || state.ApproxDataObjectsNum() > maxCachedIndexPrefixObjs {
		return false
	}
	snapshot := types.TimestampToTS(read.Snapshot)
	// Visit and charge invisible objects too; Next on a visible-only iterator
	// can internally walk objects that never reach the caller.
	iter, err := state.NewObjectsIter(snapshot, false, false)
	if err != nil {
		return false
	}
	defer iter.Close()
	budget := maxCachedIndexPrefixWork
	remaining := uint64(limit)
	for iter.Next() {
		if !spendIndexInputWork(ctx, &budget, 1) {
			return false
		}
		obj := iter.Entry()
		if !obj.Visible(snapshot) || obj.GetAppendable() || !obj.GetSorted() || obj.BlkCnt() == 0 {
			continue
		}
		var meta objectio.CachedColumnMeta
		for _, prefix := range keys {
			if !spendIndexInputWork(ctx, &budget, 1) {
				return false
			}
			if index.PrefixEqByValue(obj.SortKeyZoneMap(), prefix, keyType.Oid).Excludes() {
				continue
			}
			if meta.BlockCount() == 0 {
				meta, ok = objectio.TryCachedColumnMeta(ctx, obj.Location(), seqnum, int(obj.BlkCnt()))
				if !ok || meta.BlockCount() != obj.BlkCnt() {
					break
				}
				header, ok := meta.Object()
				if !ok || header.Rows != obj.Rows() || !index.ZM(header.ZoneMap[:]).HasType(keyType) {
					break
				}
			}
			rows := cachedIndexPrefixRows(ctx, meta.BlockCount(), meta.Block, keyType, prefix, remaining, &budget)
			if rows > remaining {
				latest, latestSub, valid := push.planningInputSnapshot(t.db.databaseId, t.tableId, read)
				return valid && latest == state && latestSub == sub && source == subscriber.tryClient() &&
					planningReadStillCurrent(tbl, ctx, read, t, txn)
			}
			remaining -= rows
		}
	}
	return false
}

func cachedIndexPrefixKey(t *txnTable) (uint16, types.Type, bool) {
	def := t.tableDef
	if t.relKind != catalog.SystemIndexRel || !strings.HasPrefix(t.tableName, catalog.SecondaryIndexTableNamePrefix) ||
		t.extraInfo.GetParentTableID() == 0 || t.extraInfo.GetParentTableID() == t.tableId ||
		def.KeyFormat != 0 || def.ClusterBy != nil || !indexPlanningHiddenLayout(def) || def.Pkey == nil ||
		def.Pkey.PkeyColName != catalog.IndexTableIndexColName || len(def.Pkey.Names) != 1 || def.Pkey.Names[0] != catalog.IndexTableIndexColName {
		return 0, types.Type{}, false
	}
	// First scope: the legacy serialized key plus uint64 hidden base PK. In
	// particular, a raw single-column key cannot pass these two type checks.
	key := def.Cols[0]
	if !key.Primary || key.Seqnum >= objectio.SEQNUM_UPPER || key.Typ.Id != int32(types.T_varchar) ||
		key.Typ.Width != types.MaxVarcharLen || key.Typ.Charset != uint32(types.CharsetBinary) || def.Cols[1].Typ.Id != int32(types.T_uint64) {
		return 0, types.Type{}, false
	}
	return uint16(key.Seqnum), types.NewWithCharset(types.T_varchar, key.Typ.Width, key.Typ.Scale, types.CharsetBinary), true
}

func cachedIndexPrefixes(vec *vector.Vector, scratch *[maxCachedIndexPrefixes][]byte) [][]byte {
	if vec == nil || vec.Length() <= 0 || vec.Length() > len(scratch) || vec.HasNull() {
		return nil
	}
	typ := vec.GetType()
	if (typ.Oid != types.T_varchar && typ.Oid != types.T_varbinary) || types.IsUnicodeCollation(typ.Charset) {
		return nil
	}
	keys := scratch[:vec.Length()]
	for i := range keys {
		key, err := vec.GetBytesAtChecked(i)
		if err != nil || len(key) == 0 || len(key) >= indexPrefixZoneMapBoundLen {
			return nil
		}
		keys[i] = key
	}
	slices.SortFunc(keys, bytes.Compare)
	// Disjoint prefix intervals prevent counting a block twice.
	distinct := keys[:0]
	for _, key := range keys {
		if len(distinct) == 0 || !bytes.HasPrefix(key, distinct[len(distinct)-1]) {
			distinct = append(distinct, key)
		}
	}
	return distinct
}

func cachedIndexPrefixRows(ctx context.Context, blocks uint32, blockAt func(uint32) (objectio.ColumnBlockMeta, bool),
	keyType types.Type, prefix []byte, remaining uint64, budget *int,
) uint64 {
	readBlock := func(i uint32) (objectio.ColumnBlockMeta, bool) {
		if !spendIndexInputWork(ctx, budget, 1) {
			return objectio.ColumnBlockMeta{}, false
		}
		block, ok := blockAt(i)
		zm := index.ZM(block.ZoneMap[:])
		return block, ok && zm.IsInited() && zm.HasType(keyType)
	}
	// Seek by sorted block minima. A block starting below the prefix cannot
	// be counted in full. A truncated minimum is long enough for this seek.
	lo, hi := uint32(0), blocks
	for lo < hi {
		mid := lo + (hi-lo)/2
		block, ok := readBlock(mid)
		if !ok {
			return 0
		}
		if bytes.Compare(index.ZM(block.ZoneMap[:]).GetMinBuf(), prefix) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	var rows uint64
	for i := lo; i < blocks; i++ {
		block, ok := readBlock(i)
		if !ok {
			break
		}
		zm := index.ZM(block.ZoneMap[:])
		lower, upper := zm.GetMinBuf(), zm.GetMaxBuf()
		if !bytes.HasPrefix(lower, prefix) || !bytes.HasPrefix(upper, prefix) {
			break
		}
		// At 30 bytes the max may have been rounded up without a flag,
		// and the min has no truncation flag at all.
		if len(lower) >= indexPrefixZoneMapBoundLen || len(upper) >= indexPrefixZoneMapBoundLen ||
			zm.MaxTruncated() || bytes.Compare(lower, upper) > 0 {
			continue
		}
		rows += uint64(block.Rows)
		if rows > remaining {
			break
		}
	}
	return rows
}
