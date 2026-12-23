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
	"cmp"
	"math"
	"slices"

	"github.com/matrixorigin/matrixone/pkg/common/moerr"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/disttae/logtailreplay"
)

const (
	// keyRunMinBlocks is the smallest scan worth the look at all objects.
	keyRunMinBlocks = 64
	// keyRunMaxObjects bounds that look to about 1 ms. It counts all objects of
	// the table, also those the snapshot does not see: the look passes them too.
	keyRunMaxObjects = 16384
	// keyRunObjectsPerBlock keeps the look short next to a small scan.
	keyRunObjectsPerBlock = 16
)

// errKeyRunsUnknown ends the look at the objects early.
var errKeyRunsUnknown = moerr.NewInternalErrorNoCtx("key runs unknown")

// keyRange is the range of leading primary key values of one object.
type keyRange struct {
	id     types.Objectid
	lo, hi int64
	sorted bool
}

// objectsWithKeyRuns returns the objects that share no leading primary key
// value with any other row the transaction can see, except their smallest and
// largest one. Their rows are in key order, so all rows of any other value lie
// next to each other. It uses only what is visible at the snapshot, never an
// estimate, and returns nil when it cannot be sure.
func (tbl *txnTable) objectsWithKeyRuns(part *logtailreplay.PartitionState, scanBlocks int) map[types.Objectid]struct{} {
	if part == nil || part.ApproxInMemRows() != 0 || !keyRunsWorthLook(scanBlocks, part.ApproxDataObjectsNum()) {
		return nil
	}
	def := tbl.tableDef
	if def == nil || def.Pkey == nil || len(def.Pkey.Names) < 2 {
		return nil
	}
	keyType := types.T_any
	for _, col := range def.Cols {
		if col.Name == def.Pkey.Names[0] {
			keyType = types.T(col.Typ.Id)
			break
		}
	}
	if !keyType.IsInteger() {
		return nil
	}
	// Rows this transaction inserted, in memory or as objects, are one more
	// source. All statements count, also those this one does not see.
	inserted := false
	txn := tbl.getTxn()
	txn.ForEachTableWrites(tbl.db.databaseId, tbl.tableId, math.MaxInt, func(e Entry) {
		inserted = inserted || e.typ == INSERT
	})
	if inserted {
		return nil
	}

	var ranges []keyRange
	err := ForeachSnapshotObjects(tbl.db.op.SnapshotTS(), func(obj objectio.ObjectEntry, _ bool) error {
		// With more objects than blocks to read, the look could cost more than
		// it saves.
		zm := obj.SortKeyZoneMap()
		if len(ranges) >= scanBlocks || !zm.IsInited() {
			return errKeyRunsUnknown
		}
		// A zone map cut to its fixed size only gets wider.
		lo, okLo := leadingInteger(zm.GetMinBuf(), keyType)
		hi, okHi := leadingInteger(zm.GetMaxBuf(), keyType)
		if !okLo || !okHi || lo > hi {
			return errKeyRunsUnknown
		}
		ranges = append(ranges, keyRange{
			id: *obj.ObjectName().ObjectId(), lo: lo, hi: hi,
			sorted: obj.GetSorted() && !obj.GetAppendable(),
		})
		return nil
	}, part, nil)
	if err != nil {
		return nil
	}
	return exclusiveKeyRanges(ranges)
}

// keyRunsWorthLook reports whether a look at all objects of the table is short
// next to the scan of so many blocks.
func keyRunsWorthLook(scanBlocks, objects int) bool {
	return scanBlocks >= keyRunMinBlocks && objects <= min(scanBlocks*keyRunObjectsPerBlock, keyRunMaxObjects)
}

// exclusiveKeyRanges returns the sorted objects into whose range no other
// range reaches. Two ranges may share an end. It reorders ranges.
func exclusiveKeyRanges(ranges []keyRange) map[types.Objectid]struct{} {
	slices.SortFunc(ranges, func(a, b keyRange) int {
		return cmp.Or(cmp.Compare(a.lo, b.lo), cmp.Compare(a.hi, b.hi))
	})
	whole := make(map[types.Objectid]struct{})
	before := int64(math.MinInt64) // largest key of the ranges before i
	for i, r := range ranges {
		// The ranges are ordered by lo, so the next one starts first.
		if r.sorted && r.lo < r.hi && before <= r.lo && (i+1 == len(ranges) || ranges[i+1].lo >= r.hi) {
			whole[r.id] = struct{}{}
		}
		before = max(before, r.hi)
	}
	return whole
}

// leadingInteger decodes the first value of a packed key into an int64 that
// keeps the order of the values.
func leadingInteger(key []byte, want types.T) (int64, bool) {
	value, typ, err := types.UnpackNthElement(key, 0)
	if err != nil || typ != want {
		return 0, false
	}
	switch v := value.(type) {
	case int8:
		return int64(v), true
	case int16:
		return int64(v), true
	case int32:
		return int64(v), true
	case int64:
		return v, true
	case uint8:
		return int64(v), true
	case uint16:
		return int64(v), true
	case uint32:
		return int64(v), true
	case uint64:
		return int64(v ^ 1<<63), true
	}
	return 0, false
}
