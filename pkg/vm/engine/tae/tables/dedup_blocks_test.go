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

package tables

import (
	"context"
	"fmt"
	"testing"

	"github.com/matrixorigin/matrixone/pkg/common/mpool"
	"github.com/matrixorigin/matrixone/pkg/container/batch"
	"github.com/matrixorigin/matrixone/pkg/container/types"
	"github.com/matrixorigin/matrixone/pkg/container/vector"
	"github.com/matrixorigin/matrixone/pkg/objectio"
	"github.com/matrixorigin/matrixone/pkg/objectio/ioutil"
	"github.com/matrixorigin/matrixone/pkg/testutil"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/catalog"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/db/dbutils"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/index"
	"github.com/matrixorigin/matrixone/pkg/vm/engine/tae/txn/txnbase"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The duplicate check of a few keys must only look at the blocks of a large
// object that can have them, and find every duplicate.
func TestDedupSkipsBlocksByZoneMap(t *testing.T) {
	const blocks, rows = 20, 50
	ctx := context.Background()
	mp := mpool.MustNewZero()
	defer func() {
		assert.Zero(t, mp.CurrNB())
		mpool.DeleteMPool(mp)
	}()
	small := vector.NewVectorPool("dedup-small", 4, vector.WithMPool(mp))
	defer small.Close()
	transient := vector.NewVectorPool("dedup-transient", 4, vector.WithMPool(mp))
	defer transient.Close()
	fs := testutil.NewSharedFS()
	rt := dbutils.NewRuntime(dbutils.WithRuntimeObjectFS(fs),
		dbutils.WithRuntimeSmallPool(small), dbutils.WithRuntimeTransientPool(transient))
	c := catalog.MockCatalog(NewDataFactory(rt, ""))
	defer c.Close()
	db, err := c.CreateDBEntry("db", "", "", nil)
	require.NoError(t, err)
	schema := catalog.NewEmptySchema("t")
	require.NoError(t, schema.AppendPKCol("k", types.T_varchar.ToType(), 0))
	schema.Extra.BlockMaxRows = rows
	require.NoError(t, schema.Finalize(false))
	table, err := db.CreateTableEntry(schema, nil, nil)
	require.NoError(t, err)

	// A key has 40 bytes, so that the zone maps have truncated bounds. Only even
	// numbers are in the table.
	key := func(n int) []byte { return fmt.Appendf(nil, "%08d%032d", n, 0) }
	target := objectio.NewObjectid()
	rowID := func(n int) types.Rowid {
		return types.NewRowIDWithObjectIDBlkNumAndRowID(target, uint16(n/rows), uint32(n%rows))
	}
	write := func(typ types.Type, tombstone bool, value func(n int) any) *baseObject {
		seqnums, objectType := []uint16{0}, ioutil.ObjectType_Data
		if tombstone {
			seqnums, objectType = objectio.TombstoneSeqnums_CN_Created, ioutil.ObjectType_Tombstone
		}
		name := objectio.BuildObjectName(objectio.NewSegmentid(), 0)
		writer, err := ioutil.NewBlockWriterNew(fs, name, 0, seqnums, tombstone)
		require.NoError(t, err)
		if tombstone {
			writer.SetPrimaryKeyWithType(uint16(objectio.TombstonePrimaryKeyIdx), index.HBF, index.ObjectPrefixFn, index.BlockPrefixFn)
		} else {
			writer.SetPrimaryKey(0)
		}
		writeBlock := func(block int) {
			bat := batch.NewWithSize(len(seqnums))
			defer bat.Clean(mp)
			bat.Vecs[0] = vector.NewVec(typ, mp)
			for row := range rows {
				bat.Vecs[0].MustAppendValue(value(2*(block*rows+row)), false)
			}
			if tombstone {
				bat.Vecs[1] = vector.NewVec(types.T_varchar.ToType(), mp)
				for row := range rows {
					bat.Vecs[1].MustAppendValue(key(row), false)
				}
			}
			bat.SetRowCount(rows)
			_, err := writer.WriteBatch(bat)
			require.NoError(t, err)
		}
		for block := range blocks {
			writeBlock(block)
		}
		_, _, err = writer.Sync(ctx)
		require.NoError(t, err)
		stats := writer.GetObjectStats(objectio.WithSorted())
		c.OnReplayObjectBatch_V2(db.GetID(), table.GetID(), objectType, stats, types.BuildTS(10, 0), types.TS{})
		entry, err := table.GetObjectByID(stats.ObjectName().ObjectId(), tombstone)
		require.NoError(t, err)
		require.Equal(t, blocks, entry.BlockCnt())
		return entry.GetObjectData().(*object).baseObject
	}
	data := write(types.T_varchar.ToType(), false, func(n int) any { return key(n) })
	tombstones := write(types.T_Rowid.ToType(), true, func(n int) any { return rowID(n) })
	txn := txnbase.MockTxnReaderWithStartTS(types.BuildTS(20, 0))

	candidates := func(obj *baseObject, keys *vector.Vector, zm index.ZM) (ret []int) {
		mayHaveKeys, err := obj.blocksByKeys(ctx, keys, zm)
		require.NoError(t, err)
		for block := range blocks {
			if mayHaveKeys(block) {
				ret = append(ret, block)
			}
		}
		return
	}
	findDuplicate := func(keys *vector.Vector, n int) {
		found := vector.NewVec(types.T_Rowid.ToType(), mp)
		defer vector.ReleaseVector(found)
		found.MustAppendValue(nil, true)
		require.NoError(t, data.persistedGetDuplicatedRows(ctx, txn, types.TS{}, types.MaxTs(), keys, nil, found, false, mp))
		exists := n%2 == 0 && n < 2*blocks*rows
		require.Equal(t, exists, !found.IsNull(0), n)
		if exists {
			id := vector.GetFixedAtNoTypeCheck[types.Rowid](found, 0)
			require.Equal(t, uint16(n/2/rows), id.GetBlockOffset())
			require.Equal(t, uint32(n/2%rows), id.GetRowOffset())
		}
	}
	check := func(obj *baseObject, typ types.Type, value any, n int) {
		keys := vector.NewVec(typ, mp)
		defer vector.ReleaseVector(keys)
		keys.MustAppendValue(value, false)
		zm := index.NewZM(typ.Oid, 0)
		require.NoError(t, index.BatchUpdateZM(zm, keys))
		exists := n%2 == 0 && n < 2*blocks*rows
		for _, keysZM := range []index.ZM{nil, zm} {
			found := candidates(obj, keys, keysZM)
			require.LessOrEqual(t, len(found), 1)
			if exists {
				require.Equal(t, []int{n / 2 / rows}, found)
			}
		}
		if obj == data {
			findDuplicate(keys, n)
			return
		}
		require.NoError(t, obj.persistedContains(ctx, txn, keys, zm, false, mp))
		require.Equal(t, exists, keys.IsNull(0), n)
	}
	for n := range 2*blocks*rows + 2 {
		check(data, types.T_varchar.ToType(), key(n), n)
		check(tombstones, types.T_Rowid.ToType(), rowID(n), n)
	}

	// Keys in several blocks, and a null among them.
	keys := vector.NewVec(types.T_varchar.ToType(), mp)
	defer vector.ReleaseVector(keys)
	keys.MustAppendValue(key(0), false)
	keys.MustAppendValue(key(2*(5*rows+3)), false)
	require.Equal(t, []int{0, 5}, candidates(data, keys, nil))
	keys.MustAppendValue(nil, true)
	require.Len(t, candidates(data, keys, nil), blocks)
}
